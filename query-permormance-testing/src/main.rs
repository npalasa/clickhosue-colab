mod config;
mod metrics;
mod report;
mod runner;
mod workload;

use crate::config::BenchmarkConfig;
use crate::report::{build_report, fetch_server_stats, print_report, write_json_report};
use crate::runner::{run_benchmark, ClickHouseSdkExecutor};
use crate::workload::{ParameterPool, SamplePoint, Workload};
use chrono::{TimeZone, Utc};
use clickhouse::{Client, Row};
use rand::rngs::StdRng;
use rand::SeedableRng;
use serde::Deserialize;
use std::io::Write;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Benchmark failed: {e}");
        std::process::exit(1);
    }
}

fn flush_stdout() {
    let _ = std::io::stdout().flush();
}

async fn run() -> Result<(), String> {
    let cfg = BenchmarkConfig::from_env()?;
    let workload = Workload::load(&cfg)?;
    let executor = Arc::new(ClickHouseSdkExecutor::from_config(&cfg));

    println!(
        "Connecting to ClickHouse at {} (database={})...",
        cfg.clickhouse_url, cfg.database
    );
    flush_stdout();

    verify_connectivity(executor.client()).await?;
    let detected_cluster = resolve_cluster(executor.client(), &cfg).await;
    match &detected_cluster {
        Some(c) => println!("Connected. ClickHouse cluster='{c}' (multi-node query_log verification enabled)."),
        None => println!("Connected. Single-node ClickHouse mode (local system.query_log verification)."),
    }
    println!("Seeding query parameter pool...");
    flush_stdout();

    let pool = seed_parameter_pool(executor.client(), &cfg).await;

    validate_and_preview_workload(&cfg, &workload, &pool)?;
    flush_stdout();

    let result = run_benchmark(&cfg, &workload, &pool, executor.clone()).await?;

    let server_stats = if cfg.collect_server_metrics {
        let client_success = result.metrics.overall.success_count;
        fetch_server_stats(
            executor.client(),
            &cfg.run_id,
            detected_cluster.as_deref(),
            client_success,
        )
        .await
    } else {
        None
    };

    let report = build_report(&cfg, detected_cluster, &result, server_stats);
    print_report(&report, &result);

    if let Some(path) = &cfg.report_path {
        write_json_report(path, &report)?;
    }

    Ok(())
}

async fn resolve_cluster(client: &Client, cfg: &BenchmarkConfig) -> Option<String> {
    if let Some(c) = &cfg.clickhouse_cluster {
        return Some(c.clone());
    }

    let sql = "
        SELECT cluster
        FROM system.clusters
        WHERE cluster IN (SELECT DISTINCT cluster FROM system.clusters WHERE is_local = 1)
          AND cluster NOT IN ('default')
        GROUP BY cluster
        HAVING count() > 1
        ORDER BY count() DESC, cluster ASC
        LIMIT 1
    ";
    match client.query(sql).fetch_optional::<String>().await {
        Ok(Some(cluster)) if !cluster.trim().is_empty() => Some(cluster.trim().to_string()),
        _ => None,
    }
}

fn validate_and_preview_workload(
    cfg: &BenchmarkConfig,
    workload: &Workload,
    pool: &ParameterPool,
) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(42);
    if cfg.print_sample_queries {
        println!("\n--- Runtime-Formatted Query Samples ---");
    }
    for spec in workload.specs() {
        let rendered = workload.render_sql(spec, pool, &mut rng);
        if rendered.contains("{{") || rendered.contains("}}") {
            return Err(format!(
                "Query '{}' contains unresolved template placeholder(s):\n{}",
                spec.name, rendered
            ));
        }
        if cfg.print_sample_queries {
            let fmt = spec.format.as_deref().unwrap_or(&cfg.query_format);
            println!(
                "[{} | weight={} | intensity={} | format={}]\n{}\n",
                spec.name, spec.weight, spec.intensity, fmt, rendered
            );
        }
    }
    Ok(())
}

async fn verify_connectivity(client: &Client) -> Result<(), String> {
    let pong: u8 = client
        .query("SELECT 1")
        .fetch_one::<u8>()
        .await
        .map_err(|e| format!("Failed to reach ClickHouse HTTP endpoint: {e}"))?;
    if pong != 1 {
        return Err(format!("Unexpected healthcheck value: {pong}"));
    }
    Ok(())
}

async fn seed_parameter_pool(client: &Client, cfg: &BenchmarkConfig) -> ParameterPool {
    let mut pool = ParameterPool {
        database: cfg.database.clone(),
        window_minutes: cfg.window_minutes,
        default_limit: cfg.default_limit,
        default_tag_batch_size: cfg.tag_batch_size,
        default_bucket_ms: cfg.bucket_ms,
        ..ParameterPool::default()
    };

    let Some(table) = &cfg.seed_tags_table else {
        return pool;
    };

    if !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        eprintln!("Skipping parameter seeding: invalid table name '{table}'");
        return pool;
    }

    #[derive(Row, Deserialize)]
    struct BoundsRow {
        min_ms: i64,
        max_ms: i64,
    }

    let bounds_sql = format!(
        "SELECT toInt64(toUnixTimestamp64Milli(min(t))) AS min_ms, toInt64(toUnixTimestamp64Milli(max(t))) AS max_ms FROM {table}"
    );
    if let Ok(Some(b)) = client.query(&bounds_sql).fetch_optional::<BoundsRow>().await {
        if b.max_ms > 0 && b.max_ms >= b.min_ms {
            if let (Some(min_dt), Some(max_dt)) = (
                Utc.timestamp_millis_opt(b.min_ms).single(),
                Utc.timestamp_millis_opt(b.max_ms).single(),
            ) {
                pool.min_ts = min_dt;
                pool.max_ts = max_dt;
            }
        }
    }

    #[derive(Row, Deserialize)]
    struct SeedRow {
        tag: String,
        asset_id: i64,
        form_item_id: i64,
        org_id: i64,
        condition_data_id: i64,
        ts_ms: i64,
    }

    // Sample correlated rows across distinct tags (LIMIT 3 BY tag keeps startup fast even on large tables).
    let correlated_sql = format!(
        "SELECT tag,
                toInt64(ifNull(assetId, 0)) AS asset_id,
                toInt64(ifNull(formItemId, 0)) AS form_item_id,
                toInt64(ifNull(orgId, 0)) AS org_id,
                toInt64(ifNull(conditionDataId, 0)) AS condition_data_id,
                toInt64(toUnixTimestamp64Milli(t)) AS ts_ms
         FROM {table}
         LIMIT 3 BY tag
         LIMIT 1500"
    );
    if let Ok(rows) = client.query(&correlated_sql).fetch_all::<SeedRow>().await {
        if !rows.is_empty() {
            let mut tags = Vec::new();
            let mut seen_tags = std::collections::HashSet::new();
            let mut samples = Vec::with_capacity(rows.len());
            for r in rows {
                if seen_tags.insert(r.tag.clone()) {
                    tags.push(r.tag.clone());
                }
                samples.push(SamplePoint {
                    tag: r.tag,
                    asset_id: r.asset_id,
                    form_item_id: r.form_item_id,
                    org_id: r.org_id,
                    condition_data_id: r.condition_data_id,
                    ts_ms: r.ts_ms,
                });
            }
            if !tags.is_empty() {
                pool.tags = tags;
            }
            pool.samples = samples;
        }
    }

    // Fallback distinct pools for tags/IDs if correlated sampling wasn't sufficient.
    if pool.samples.is_empty() {
        let tags_sql =
            format!("SELECT DISTINCT tag FROM (SELECT tag FROM {table} LIMIT 200000) LIMIT 500");
        if let Ok(tags) = client.query(&tags_sql).fetch_all::<String>().await {
            if !tags.is_empty() {
                pool.tags = tags;
            }
        }
    }

    println!(
        "Seeded parameter pool from {}.{}: {} correlated samples across {} distinct tags, range [{} .. {}]",
        cfg.database,
        table,
        pool.samples.len(),
        pool.tags.len(),
        pool.min_ts.format("%Y-%m-%d %H:%M:%S"),
        pool.max_ts.format("%Y-%m-%d %H:%M:%S"),
    );
    flush_stdout();

    pool
}
