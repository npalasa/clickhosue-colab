use crate::config::BenchmarkConfig;
use crate::metrics::LatencySummary;
use crate::runner::BenchmarkResult;
use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};
use std::fs;
use std::time::Duration;

#[derive(Debug, Clone, Row, Deserialize, Serialize)]
pub struct HostQueryCount {
    pub host: String,
    pub queries: u64,
}

#[derive(Debug, Clone, Row, Deserialize)]
struct ServerAggRow {
    server_queries: u64,
    server_avg_ms: f64,
    server_p50_ms: f64,
    server_p95_ms: f64,
    server_p99_ms: f64,
    server_max_ms: f64,
    total_read_rows: u64,
    total_read_bytes: u64,
    peak_memory_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ServerQueryStats {
    pub cluster: Option<String>,
    pub verification_status: String,
    pub client_success_queries: u64,
    pub server_queries: u64,
    pub missing_delta: i64,
    pub per_host: Vec<HostQueryCount>,
    pub server_avg_ms: f64,
    pub server_p50_ms: f64,
    pub server_p95_ms: f64,
    pub server_p99_ms: f64,
    pub server_max_ms: f64,
    pub total_read_rows: u64,
    pub total_read_bytes: u64,
    pub peak_memory_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct BenchmarkReport {
    pub run_id: String,
    pub clickhouse_urls: Vec<String>,
    pub database: String,
    pub clickhouse_cluster: Option<String>,
    pub concurrency: usize,
    pub target_qps: Option<u64>,
    pub target_qps_saturated: bool,
    pub query_format: String,
    pub avg_qps: f64,
    pub peak_qps: f64,
    pub min_qps: f64,
    pub overall: LatencySummary,
    pub per_query: Vec<LatencySummary>,
    pub server_stats: Option<ServerQueryStats>,
}

pub async fn fetch_server_stats(
    client: &Client,
    run_id: &str,
    cluster: Option<&str>,
    client_success_queries: u64,
) -> Option<ServerQueryStats> {
    let flush_sql = match cluster {
        Some(c) => format!("SYSTEM FLUSH LOGS ON CLUSTER `{c}`"),
        None => "SYSTEM FLUSH LOGS".to_string(),
    };
    let source_table = match cluster {
        Some(c) => format!("clusterAllReplicas('{c}', system.query_log)"),
        None => "system.query_log".to_string(),
    };

    let agg_sql = format!(
        "
        SELECT
            toUInt64(count()) AS server_queries,
            toFloat64(ifNull(avg(query_duration_ms), 0)) AS server_avg_ms,
            toFloat64(ifNull(quantile(0.50)(query_duration_ms), 0)) AS server_p50_ms,
            toFloat64(ifNull(quantile(0.95)(query_duration_ms), 0)) AS server_p95_ms,
            toFloat64(ifNull(quantile(0.99)(query_duration_ms), 0)) AS server_p99_ms,
            toFloat64(ifNull(max(query_duration_ms), 0)) AS server_max_ms,
            toUInt64(ifNull(sum(read_rows), 0)) AS total_read_rows,
            toUInt64(ifNull(sum(read_bytes), 0)) AS total_read_bytes,
            toUInt64(ifNull(max(memory_usage), 0)) AS peak_memory_bytes
        FROM {source_table}
        WHERE type = 'QueryFinish'
          AND is_initial_query = 1
          AND log_comment = ?
          AND event_time >= now() - INTERVAL 1 HOUR
        "
    );

    let host_sql = format!(
        "
        SELECT
            hostName() AS host,
            toUInt64(count()) AS queries
        FROM {source_table}
        WHERE type = 'QueryFinish'
          AND is_initial_query = 1
          AND log_comment = ?
          AND event_time >= now() - INTERVAL 1 HOUR
        GROUP BY host
        ORDER BY queries DESC
        "
    );

    // Retry briefly after flushing so late async log entries settle on all replicas.
    let mut latest_agg: Option<ServerAggRow> = None;
    for attempt in 0..3 {
        if let Err(e) = client.query(&flush_sql).execute().await {
            if attempt == 0 {
                eprintln!(
                    "Warning: '{flush_sql}' failed ({e}); waiting for async query_log flush..."
                );
            }
        }
        match client
            .query(&agg_sql)
            .bind(run_id)
            .fetch_optional::<ServerAggRow>()
            .await
        {
            Ok(Some(row)) => {
                let matched = row.server_queries >= client_success_queries;
                latest_agg = Some(row);
                if matched {
                    break;
                }
            }
            Ok(None) => {}
            Err(e) => {
                eprintln!("Note: skipped {source_table} server stats ({e})");
                return None;
            }
        }
        if attempt < 2 {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    let agg = latest_agg.filter(|a| a.server_queries > 0)?;
    let per_host = client
        .query(&host_sql)
        .bind(run_id)
        .fetch_all::<HostQueryCount>()
        .await
        .unwrap_or_default();

    let missing_delta = client_success_queries as i64 - agg.server_queries as i64;
    let verification_status = if missing_delta == 0 {
        "MATCHED".to_string()
    } else {
        "MISMATCH".to_string()
    };

    Some(ServerQueryStats {
        cluster: cluster.map(str::to_string),
        verification_status,
        client_success_queries,
        server_queries: agg.server_queries,
        missing_delta,
        per_host,
        server_avg_ms: agg.server_avg_ms,
        server_p50_ms: agg.server_p50_ms,
        server_p95_ms: agg.server_p95_ms,
        server_p99_ms: agg.server_p99_ms,
        server_max_ms: agg.server_max_ms,
        total_read_rows: agg.total_read_rows,
        total_read_bytes: agg.total_read_bytes,
        peak_memory_bytes: agg.peak_memory_bytes,
    })
}

pub fn build_report(
    cfg: &BenchmarkConfig,
    detected_cluster: Option<String>,
    result: &BenchmarkResult,
    server_stats: Option<ServerQueryStats>,
) -> BenchmarkReport {
    let overall = result.metrics.overall.summarize(result.elapsed);
    let per_query = result
        .metrics
        .per_query
        .iter()
        .map(|q| q.summarize(result.elapsed))
        .collect();

    let target_qps_saturated = cfg
        .target_qps
        .map(|target| overall.success_qps < (target as f64 * 0.95))
        .unwrap_or(false);

    BenchmarkReport {
        run_id: cfg.run_id.clone(),
        clickhouse_urls: cfg.clickhouse_urls.clone(),
        database: cfg.database.clone(),
        clickhouse_cluster: detected_cluster,
        concurrency: cfg.concurrency,
        target_qps: cfg.target_qps,
        target_qps_saturated,
        query_format: cfg.query_format.clone(),
        avg_qps: overall.success_qps,
        peak_qps: result.peak_qps,
        min_qps: result.min_qps,
        overall,
        per_query,
        server_stats,
    }
}

pub fn print_report(report: &BenchmarkReport, result: &BenchmarkResult) {
    println!();
    println!("==================== ClickHouse HTTP Query Benchmark ====================");
    println!(
        "Run ID: {} | Targets: {} | DB: {} | Concurrency: {} | Format: {}",
        report.run_id,
        report.clickhouse_urls.join(","),
        report.database,
        report.concurrency,
        report.query_format
    );
    println!(
        "Elapsed: {:.2}s | Total: {} | Success: {} | Empty(0B): {} | Errors: {} | Throughput: {:.2} MiB/s",
        report.overall.duration_secs,
        report.overall.total_queries,
        report.overall.success_count,
        report.overall.empty_count,
        report.overall.error_count,
        report.overall.mb_per_sec,
    );
    println!(
        "QPS Summary -> Avg QPS: {:.2} | Max (Peak 1s) QPS: {:.2} | Min (1s) QPS: {:.2} | Attempted QPS: {:.2}",
        report.avg_qps,
        report.peak_qps,
        report.min_qps,
        report.overall.qps,
    );
    if report.target_qps_saturated {
        if let Some(target) = report.target_qps {
            println!(
                "WARNING: Target QPS ({target}) saturated — achieved {:.2} QPS (increase CONCURRENCY or reduce TARGET_QPS).",
                report.avg_qps
            );
        }
    }
    println!("-------------------------------------------------------------------------");
    println!(
        "{:<24} {:>8} {:>7} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "Query", "QPS", "Empty", "Min(ms)", "Avg(ms)", "P50(ms)", "P95(ms)", "P99(ms)", "Max(ms)"
    );
    println!("-------------------------------------------------------------------------");
    print_row(&report.overall);
    for q in &report.per_query {
        print_row(q);
    }
    println!("-------------------------------------------------------------------------");
    println!(
        "Tail detail ({}): P90 = {:.3} ms | P99.9 = {:.3} ms | Stddev = {:.3} ms",
        report.overall.name, report.overall.p90_ms, report.overall.p999_ms, report.overall.stddev_ms
    );

    if let Some(last_err) = &result.metrics.overall.last_error {
        println!("Last query error observed: {last_err}");
    }

    if let Some(srv) = &report.server_stats {
        println!();
        println!(
            "--- ClickHouse Server-Side Verification ({}) ---",
            srv.cluster
                .as_deref()
                .map(|c| format!("cluster={c}"))
                .unwrap_or_else(|| "single-node".to_string())
        );
        println!(
            "Status: {} | Client Success: {} | Server Logged: {} | Delta: {}",
            srv.verification_status,
            srv.client_success_queries,
            srv.server_queries,
            srv.missing_delta
        );
        for h in &srv.per_host {
            println!("  Host {:<42} -> {} queries", h.host, h.queries);
        }
        println!(
            "Server Exec -> Avg: {:.2} ms | P50: {:.2} ms | P95: {:.2} ms | P99: {:.2} ms | Max: {:.2} ms",
            srv.server_avg_ms,
            srv.server_p50_ms,
            srv.server_p95_ms,
            srv.server_p99_ms,
            srv.server_max_ms
        );
        println!(
            "Network/Client Overhead -> P50: {:.2} ms | Avg: {:.2} ms",
            (report.overall.p50_ms - srv.server_p50_ms).max(0.0),
            (report.overall.avg_ms - srv.server_avg_ms).max(0.0),
        );
        println!(
            "Rows Read: {} | Bytes Read: {:.2} MiB | Peak Query Memory: {:.2} MiB",
            srv.total_read_rows,
            srv.total_read_bytes as f64 / (1024.0 * 1024.0),
            srv.peak_memory_bytes as f64 / (1024.0 * 1024.0),
        );
    }
    println!("=========================================================================");
}

fn print_row(s: &LatencySummary) {
    println!(
        "{:<24} {:>8.1} {:>7} {:>8.2} {:>8.2} {:>8.2} {:>8.2} {:>8.2} {:>8.2}",
        truncate_name(&s.name, 24),
        s.success_qps,
        s.empty_count,
        s.min_ms,
        s.avg_ms,
        s.p50_ms,
        s.p95_ms,
        s.p99_ms,
        s.max_ms
    );
}

fn truncate_name(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}...", &s[..max.saturating_sub(3)])
    }
}

pub fn write_json_report(path: &str, report: &BenchmarkReport) -> Result<(), String> {
    let json = serde_json::to_string_pretty(report)
        .map_err(|e| format!("Failed to serialize benchmark report: {e}"))?;
    fs::write(path, json).map_err(|e| format!("Failed to write report to '{path}': {e}"))?;
    println!("Saved JSON report to {path}");
    Ok(())
}
