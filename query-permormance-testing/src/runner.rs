use crate::config::{BenchmarkConfig, SdkCompression};
use crate::metrics::{LiveCounters, WorkerMetrics};
use crate::workload::{ParameterPool, Workload};
use clickhouse::{Client, Compression};
use rand::rngs::StdRng;
use rand::SeedableRng;
use std::future::Future;
use std::io::Write;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait QueryExecutor: Send + Sync {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        format: &'a str,
        log_comment: &'a str,
        query_id: &'a str,
    ) -> BoxFuture<'a, Result<u64, String>>;
}

pub struct ClickHouseSdkExecutor {
    clients: Vec<Client>,
    rr_cursor: AtomicUsize,
    query_timeout: Duration,
    disable_query_cache: bool,
    optimize_skip_unused_shards: bool,
}

impl ClickHouseSdkExecutor {
    pub fn from_config(cfg: &BenchmarkConfig) -> Self {
        let clients = cfg
            .clickhouse_urls
            .iter()
            .map(|url| {
                let mut client = Client::default()
                    .with_url(url)
                    .with_database(&cfg.database)
                    .with_user(&cfg.user)
                    .with_password(&cfg.password);

                client = match cfg.compression {
                    SdkCompression::Lz4 => client.with_compression(Compression::Lz4),
                    SdkCompression::None => client.with_compression(Compression::None),
                };
                client
            })
            .collect();

        Self {
            clients,
            rr_cursor: AtomicUsize::new(0),
            query_timeout: cfg.query_timeout,
            disable_query_cache: cfg.disable_query_cache,
            optimize_skip_unused_shards: cfg.optimize_skip_unused_shards,
        }
    }

    pub fn client(&self) -> &Client {
        &self.clients[0]
    }

    fn next_client(&self) -> &Client {
        if self.clients.len() == 1 {
            return &self.clients[0];
        }
        let idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed);
        &self.clients[idx % self.clients.len()]
    }
}

impl QueryExecutor for ClickHouseSdkExecutor {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        format: &'a str,
        log_comment: &'a str,
        query_id: &'a str,
    ) -> BoxFuture<'a, Result<u64, String>> {
        Box::pin(async move {
            let client = self.next_client();
            let timeout_secs_str = self.query_timeout.as_secs().max(1).to_string();
            let mut query = client
                .query(sql)
                .with_option("log_comment", log_comment)
                .with_option("query_id", query_id)
                .with_option("max_execution_time", timeout_secs_str.as_str());

            if self.disable_query_cache {
                query = query.with_option("use_query_cache", "0");
            }
            if self.optimize_skip_unused_shards {
                query = query.with_option("optimize_skip_unused_shards", "1");
            }

            let fut = async {
                let mut cursor = query
                    .fetch_bytes(format)
                    .map_err(|e| format!("ClickHouse query init error: {e}"))?;

                let mut total_bytes = 0u64;
                let mut scratch = [0u8; 32 * 1024];
                loop {
                    let n = cursor
                        .read(&mut scratch)
                        .await
                        .map_err(|e| format!("ClickHouse stream read error: {e}"))?;
                    if n == 0 {
                        break;
                    }
                    total_bytes += n as u64;
                }
                Ok(total_bytes)
            };

            match tokio::time::timeout(self.query_timeout, fut).await {
                Ok(res) => res,
                Err(_) => Err(format!(
                    "ClickHouse query timeout after {}s (query_id={query_id})",
                    self.query_timeout.as_secs()
                )),
            }
        })
    }
}

pub struct BenchmarkResult {
    pub elapsed: Duration,
    pub metrics: WorkerMetrics,
    pub peak_qps: f64,
    pub min_qps: f64,
}

pub async fn run_benchmark(
    cfg: &BenchmarkConfig,
    workload: &Workload,
    pool: &ParameterPool,
    executor: Arc<dyn QueryExecutor>,
) -> Result<BenchmarkResult, String> {
    let query_names = workload.query_names();

    if !cfg.warmup.is_zero() {
        println!(
            "Warmup phase: {}s at concurrency={}...",
            cfg.warmup.as_secs(),
            cfg.concurrency
        );
        let _ = std::io::stdout().flush();
        let warmup_comment = format!("{}-warmup", cfg.run_id);
        let _ = run_phase(
            cfg,
            workload,
            pool,
            Arc::clone(&executor),
            Some(cfg.warmup),
            None,
            None,
            &query_names,
            "warmup",
            &warmup_comment,
            false,
        )
        .await?;
    }

    let duration_desc = cfg
        .duration
        .map(|d| format!("{}s", d.as_secs()))
        .unwrap_or_else(|| "continuous (press Ctrl+C to stop & print report)".to_string());

    println!(
        "Benchmark phase: duration={} concurrency={} target_qps={} format={}...",
        duration_desc,
        cfg.concurrency,
        cfg.target_qps
            .map(|q| q.to_string())
            .unwrap_or_else(|| "max (closed-loop continuous)".to_string()),
        cfg.query_format
    );
    let _ = std::io::stdout().flush();

    run_phase(
        cfg,
        workload,
        pool,
        executor,
        cfg.duration,
        cfg.total_queries,
        cfg.target_qps,
        &query_names,
        "bench",
        &cfg.run_id,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_phase(
    cfg: &BenchmarkConfig,
    workload: &Workload,
    pool: &ParameterPool,
    executor: Arc<dyn QueryExecutor>,
    duration: Option<Duration>,
    total_queries_limit: Option<u64>,
    target_qps: Option<u64>,
    query_names: &[String],
    phase_label: &'static str,
    log_comment: &str,
    listen_ctrl_c: bool,
) -> Result<BenchmarkResult, String> {
    let start = Instant::now();
    let deadline = duration.map(|d| start + d);
    let stop_flag = Arc::new(AtomicBool::new(false));
    let remaining_budget = total_queries_limit.map(|n| Arc::new(AtomicU64::new(n)));
    let pace_seq = Arc::new(AtomicU64::new(0));
    let logged_errors = Arc::new(AtomicU64::new(0));
    let live = LiveCounters::new();

    let ctrl_c_handle = if listen_ctrl_c {
        let stop_ref = Arc::clone(&stop_flag);
        Some(tokio::spawn(async move {
            let sig = wait_for_shutdown_signal().await;
            println!("\n{sig} received — finishing in-flight queries and generating report...");
            let _ = std::io::stdout().flush();
            stop_ref.store(true, Ordering::Relaxed);
        }))
    } else {
        None
    };

    // Sample 1-second QPS windows accurately for Max (Peak) and Min QPS, while printing at progress_interval.
    let progress_handle = {
        let live_ref = Arc::clone(&live);
        let stop_ref = Arc::clone(&stop_flag);
        let print_every = cfg.progress_interval;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.tick().await; // skip immediate tick at t=0

            let mut prev_1s_ok = 0u64;
            let mut last_1s_tick = Instant::now();

            let mut prev_print_ok = 0u64;
            let mut prev_print_err = 0u64;
            let mut prev_print_us = 0u64;
            let mut prev_print_bytes = 0u64;
            let mut last_print_tick = Instant::now();

            let mut peak_qps = 0.0_f64;
            let mut min_qps = f64::MAX;
            let mut has_1s_sample = false;

            while !stop_ref.load(Ordering::Relaxed) {
                ticker.tick().await;
                if stop_ref.load(Ordering::Relaxed) {
                    break;
                }
                let now = Instant::now();
                let dt_1s = now.duration_since(last_1s_tick).as_secs_f64().max(1e-6);
                last_1s_tick = now;

                let ok = live_ref.success_count.load(Ordering::Relaxed);
                let d_ok_1s = ok.saturating_sub(prev_1s_ok);
                prev_1s_ok = ok;

                let qps_1s = d_ok_1s as f64 / dt_1s;
                if qps_1s > peak_qps {
                    peak_qps = qps_1s;
                }
                if qps_1s < min_qps {
                    min_qps = qps_1s;
                }
                has_1s_sample = true;

                if now.duration_since(last_print_tick) >= print_every {
                    let dt = now.duration_since(last_print_tick).as_secs_f64().max(1e-6);
                    last_print_tick = now;

                    let err = live_ref.error_count.load(Ordering::Relaxed);
                    let us = live_ref.latency_us_total.load(Ordering::Relaxed);
                    let bytes = live_ref.bytes_total.load(Ordering::Relaxed);

                    let d_ok = ok.saturating_sub(prev_print_ok);
                    let d_err = err.saturating_sub(prev_print_err);
                    let d_us = us.saturating_sub(prev_print_us);
                    let d_bytes = bytes.saturating_sub(prev_print_bytes);

                    prev_print_ok = ok;
                    prev_print_err = err;
                    prev_print_us = us;
                    prev_print_bytes = bytes;

                    let avg_ms = if d_ok > 0 {
                        (d_us as f64 / d_ok as f64) / 1_000.0
                    } else {
                        0.0
                    };
                    let interval_qps = d_ok as f64 / dt;
                    let mb_s = (d_bytes as f64 / (1024.0 * 1024.0)) / dt;

                    println!(
                        "[{:<6} {:>5.1}s] qps={:>8.1} peak_qps={:>8.1} avg={:>7.2}ms throughput={:>6.2} MiB/s total_ok={} errs=+{} ({})",
                        phase_label,
                        now.duration_since(start).as_secs_f64(),
                        interval_qps,
                        peak_qps,
                        avg_ms,
                        mb_s,
                        ok,
                        d_err,
                        err
                    );
                    let _ = std::io::stdout().flush();
                }
            }

            (peak_qps, if has_1s_sample { min_qps } else { 0.0 })
        })
    };

    let mut handles = Vec::with_capacity(cfg.concurrency);
    for worker_id in 0..cfg.concurrency {
        let executor = Arc::clone(&executor);
        let workload = workload.clone();
        let pool = pool.clone();
        let live = Arc::clone(&live);
        let stop_flag = Arc::clone(&stop_flag);
        let remaining_budget = remaining_budget.clone();
        let pace_seq = Arc::clone(&pace_seq);
        let logged_errors = Arc::clone(&logged_errors);
        let default_format = cfg.query_format.clone();
        let worker_log_comment = log_comment.to_string();
        let names = query_names.to_vec();

        handles.push(tokio::spawn(async move {
            let mut metrics = WorkerMetrics::new(&names)?;
            let mut rng = StdRng::seed_from_u64(0x9E37_79B9_7F4A_7C15 ^ (worker_id as u64));
            let mut local_seq: u64 = 0;

            loop {
                if stop_flag.load(Ordering::Relaxed)
                    || deadline.map(|d| Instant::now() >= d).unwrap_or(false)
                {
                    break;
                }

                if let Some(qps) = target_qps {
                    let seq = pace_seq.fetch_add(1, Ordering::Relaxed);
                    let target_offset = Duration::from_secs_f64(seq as f64 / qps as f64);
                    let scheduled = start + target_offset;
                    if deadline.map(|d| scheduled >= d).unwrap_or(false) {
                        break;
                    }
                    let now = Instant::now();
                    if scheduled > now {
                        let sleep_dur = scheduled - now;
                        if sleep_dur > Duration::from_millis(50) {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            // Re-check stop_flag while waiting if sleep is long.
                            if stop_flag.load(Ordering::Relaxed) {
                                break;
                            }
                            let rem = scheduled.saturating_duration_since(Instant::now());
                            if !rem.is_zero() {
                                tokio::time::sleep(rem).await;
                            }
                        } else {
                            tokio::time::sleep(sleep_dur).await;
                        }
                    }
                    if stop_flag.load(Ordering::Relaxed) {
                        break;
                    }
                }

                if let Some(budget) = &remaining_budget {
                    if !claim_budget(budget) {
                        break;
                    }
                }

                let (q_idx, spec) = workload.pick_query(&mut rng);
                let sql = workload.render_sql(spec, &pool, &mut rng);
                let format = spec.format.as_deref().unwrap_or(&default_format);
                local_seq += 1;
                let query_id = format!("{worker_log_comment}-w{worker_id}-{local_seq}");

                let q_start = Instant::now();
                match executor
                    .execute(&sql, format, &worker_log_comment, &query_id)
                    .await
                {
                    Ok(bytes) => {
                        let us = q_start.elapsed().as_micros().max(1) as u64;
                        metrics.record_success(q_idx, us, bytes);
                        live.record_success(us, bytes);
                    }
                    Err(err) => {
                        if logged_errors.fetch_add(1, Ordering::Relaxed) < 5 {
                            eprintln!("[{phase_label}] Query '{}' error: {err}", spec.name);
                        }
                        metrics.record_error(q_idx, &err);
                        live.record_error();
                    }
                }
            }

            Ok::<WorkerMetrics, String>(metrics)
        }));
    }

    let mut merged = WorkerMetrics::new(query_names)?;
    for h in handles {
        let worker_metrics = h
            .await
            .map_err(|e| format!("Worker task panicked: {e}"))??;
        merged.merge_from(&worker_metrics)?;
    }

    let elapsed = start.elapsed();
    stop_flag.store(true, Ordering::Relaxed);
    if let Some(ch) = ctrl_c_handle {
        ch.abort();
    }

    let (mut peak_qps, mut min_qps) = progress_handle.await.unwrap_or((0.0, 0.0));
    let avg_qps = merged.overall.summarize(elapsed).success_qps;
    if peak_qps == 0.0 && avg_qps > 0.0 {
        // Short runs (< 1s) fall back to overall avg QPS.
        peak_qps = avg_qps;
        min_qps = avg_qps;
    }

    Ok(BenchmarkResult {
        elapsed,
        metrics: merged,
        peak_qps,
        min_qps,
    })
}

fn claim_budget(remaining: &AtomicU64) -> bool {
    let mut cur = remaining.load(Ordering::Relaxed);
    loop {
        if cur == 0 {
            return false;
        }
        match remaining.compare_exchange_weak(cur, cur - 1, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
}

async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => "SIGTERM",
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BenchmarkConfig;
    use crate::workload::QuerySpec;

    struct MockExecutor;

    impl QueryExecutor for MockExecutor {
        fn execute<'a>(
            &'a self,
            _sql: &'a str,
            _format: &'a str,
            _log_comment: &'a str,
            _query_id: &'a str,
        ) -> BoxFuture<'a, Result<u64, String>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(2)).await;
                Ok(512)
            })
        }
    }

    #[tokio::test]
    async fn runner_respects_total_queries_and_records_metrics() {
        let cfg = BenchmarkConfig {
            clickhouse_url: "http://127.0.0.1:8123".to_string(),
            clickhouse_urls: vec!["http://127.0.0.1:8123".to_string()],
            database: "default".to_string(),
            clickhouse_cluster: None,
            user: "default".to_string(),
            password: String::new(),
            compression: SdkCompression::Lz4,
            query_format: "RowBinary".to_string(),
            query_timeout: Duration::from_secs(60),
            concurrency: 4,
            duration: Some(Duration::from_secs(10)),
            warmup: Duration::from_secs(0),
            total_queries: Some(24),
            target_qps: None,
            progress_interval: Duration::from_secs(5),
            queries_file: "queries.toml".to_string(),
            single_query: None,
            seed_tags_table: None,
            window_minutes: 10,
            default_limit: 10,
            tag_batch_size: 50,
            bucket_ms: 60_000,
            print_sample_queries: false,
            disable_query_cache: true,
            optimize_skip_unused_shards: true,
            collect_server_metrics: false,
            report_path: None,
            run_id: "test-run".to_string(),
        };

        let workload = Workload::from_specs(vec![QuerySpec {
            name: "mock_q".to_string(),
            weight: 1,
            intensity: "low".to_string(),
            sql: "SELECT 1".to_string(),
            format: None,
            window_minutes: None,
            tag_batch_size: None,
            bucket_ms: None,
            limit: None,
        }])
        .unwrap();

        let res = run_benchmark(
            &cfg,
            &workload,
            &ParameterPool::default(),
            Arc::new(MockExecutor),
        )
        .await
        .unwrap();
        let summary = res.metrics.overall.summarize(res.elapsed);
        assert_eq!(summary.success_count, 24);
        assert_eq!(summary.error_count, 0);
        assert_eq!(summary.bytes_total, 24 * 512);
        assert!(summary.p50_ms >= 1.0);
        assert!(res.peak_qps > 0.0);
    }
}
