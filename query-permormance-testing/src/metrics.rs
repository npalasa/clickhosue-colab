use hdrhistogram::Histogram;
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

const MAX_TRACKABLE_MICROS: u64 = 600_000_000; // 10 minutes
const HIST_SIGFIG: u8 = 3;

#[derive(Debug, Clone, Serialize)]
pub struct LatencySummary {
    pub name: String,
    pub total_queries: u64,
    pub success_count: u64,
    pub empty_count: u64,
    pub error_count: u64,
    pub duration_secs: f64,
    pub qps: f64,
    pub success_qps: f64,
    pub bytes_total: u64,
    pub mb_per_sec: f64,
    pub min_ms: f64,
    pub avg_ms: f64,
    pub stddev_ms: f64,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub p999_ms: f64,
    pub max_ms: f64,
}

/// Lock-free atomic counters for real-time progress reporting during the measured window.
#[derive(Default)]
pub struct LiveCounters {
    pub success_count: AtomicU64,
    pub error_count: AtomicU64,
    pub bytes_total: AtomicU64,
    pub latency_us_total: AtomicU64,
}

impl LiveCounters {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn reset(&self) {
        self.success_count.store(0, Ordering::Relaxed);
        self.error_count.store(0, Ordering::Relaxed);
        self.bytes_total.store(0, Ordering::Relaxed);
        self.latency_us_total.store(0, Ordering::Relaxed);
    }

    pub fn record_success(&self, latency_us: u64, bytes: u64) {
        self.success_count.fetch_add(1, Ordering::Relaxed);
        self.bytes_total.fetch_add(bytes, Ordering::Relaxed);
        self.latency_us_total
            .fetch_add(latency_us, Ordering::Relaxed);
    }

    pub fn record_error(&self) {
        self.error_count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Thread-local worker metrics collector (zero mutex contention on the hot path).
pub struct WorkerMetrics {
    pub overall: QueryHistogram,
    pub per_query: Vec<QueryHistogram>,
}

impl WorkerMetrics {
    pub fn new(query_names: &[String]) -> Result<Self, String> {
        let mut per_query = Vec::with_capacity(query_names.len());
        for name in query_names {
            per_query.push(QueryHistogram::new(name.clone())?);
        }
        Ok(Self {
            overall: QueryHistogram::new("ALL_QUERIES".to_string())?,
            per_query,
        })
    }

    pub fn record_success(&mut self, query_idx: usize, latency_us: u64, bytes: u64) {
        self.overall.record_success(latency_us, bytes);
        if let Some(q) = self.per_query.get_mut(query_idx) {
            q.record_success(latency_us, bytes);
        }
    }

    pub fn record_error(&mut self, query_idx: usize, error_msg: &str) {
        self.overall.record_error(error_msg);
        if let Some(q) = self.per_query.get_mut(query_idx) {
            q.record_error(error_msg);
        }
    }

    pub fn reset(&mut self) {
        self.overall.reset();
        for q in &mut self.per_query {
            q.reset();
        }
    }

    pub fn merge_from(&mut self, other: &WorkerMetrics) -> Result<(), String> {
        self.overall.merge_from(&other.overall)?;
        for (dst, src) in self.per_query.iter_mut().zip(other.per_query.iter()) {
            dst.merge_from(src)?;
        }
        Ok(())
    }
}

pub struct QueryHistogram {
    pub name: String,
    hist: Histogram<u64>,
    pub success_count: u64,
    pub empty_count: u64,
    pub error_count: u64,
    pub bytes_total: u64,
    pub last_error: Option<String>,
}

impl QueryHistogram {
    pub fn new(name: String) -> Result<Self, String> {
        let hist = Histogram::<u64>::new_with_bounds(1, MAX_TRACKABLE_MICROS, HIST_SIGFIG)
            .map_err(|e| format!("Failed to create histogram for '{name}': {e}"))?;
        Ok(Self {
            name,
            hist,
            success_count: 0,
            empty_count: 0,
            error_count: 0,
            bytes_total: 0,
            last_error: None,
        })
    }

    pub fn record_success(&mut self, latency_us: u64, bytes: u64) {
        self.success_count += 1;
        if bytes == 0 {
            self.empty_count += 1;
        }
        self.bytes_total += bytes;
        let clamped = latency_us.clamp(1, MAX_TRACKABLE_MICROS);
        let _ = self.hist.record(clamped);
    }

    pub fn record_error(&mut self, error_msg: &str) {
        self.error_count += 1;
        self.last_error = Some(error_msg.to_string());
    }

    pub fn reset(&mut self) {
        self.hist.reset();
        self.success_count = 0;
        self.empty_count = 0;
        self.error_count = 0;
        self.bytes_total = 0;
        self.last_error = None;
    }

    pub fn merge_from(&mut self, other: &QueryHistogram) -> Result<(), String> {
        self.hist
            .add(&other.hist)
            .map_err(|e| format!("Histogram merge error for '{}': {e}", self.name))?;
        self.success_count += other.success_count;
        self.empty_count += other.empty_count;
        self.error_count += other.error_count;
        self.bytes_total += other.bytes_total;
        if self.last_error.is_none() {
            self.last_error = other.last_error.clone();
        }
        Ok(())
    }

    pub fn summarize(&self, elapsed: Duration) -> LatencySummary {
        let secs = elapsed.as_secs_f64().max(1e-6);
        let total_queries = self.success_count + self.error_count;

        let (min_ms, avg_ms, stddev_ms, p50_ms, p90_ms, p95_ms, p99_ms, p999_ms, max_ms) =
            if self.hist.is_empty() {
                (0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
            } else {
                (
                    self.hist.min() as f64 / 1_000.0,
                    self.hist.mean() / 1_000.0,
                    self.hist.stdev() / 1_000.0,
                    self.hist.value_at_quantile(0.50) as f64 / 1_000.0,
                    self.hist.value_at_quantile(0.90) as f64 / 1_000.0,
                    self.hist.value_at_quantile(0.95) as f64 / 1_000.0,
                    self.hist.value_at_quantile(0.99) as f64 / 1_000.0,
                    self.hist.value_at_quantile(0.999) as f64 / 1_000.0,
                    self.hist.max() as f64 / 1_000.0,
                )
            };

        LatencySummary {
            name: self.name.clone(),
            total_queries,
            success_count: self.success_count,
            empty_count: self.empty_count,
            error_count: self.error_count,
            duration_secs: secs,
            qps: total_queries as f64 / secs,
            success_qps: self.success_count as f64 / secs,
            bytes_total: self.bytes_total,
            mb_per_sec: (self.bytes_total as f64 / (1024.0 * 1024.0)) / secs,
            min_ms,
            avg_ms,
            stddev_ms,
            p50_ms,
            p90_ms,
            p95_ms,
            p99_ms,
            p999_ms,
            max_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_percentiles_min_max_avg_and_qps() {
        let names = vec!["q1".to_string(), "q2".to_string()];
        let mut w1 = WorkerMetrics::new(&names).unwrap();
        let mut w2 = WorkerMetrics::new(&names).unwrap();

        for ms in 1..=50 {
            w1.record_success(0, ms * 1_000, 100);
        }
        for ms in 51..=100 {
            w2.record_success(1, ms * 1_000, 200);
        }
        w2.record_error(1, "timeout");

        let mut merged = WorkerMetrics::new(&names).unwrap();
        merged.merge_from(&w1).unwrap();
        merged.merge_from(&w2).unwrap();

        let summary = merged.overall.summarize(Duration::from_secs(10));
        assert_eq!(summary.success_count, 100);
        assert_eq!(summary.error_count, 1);
        assert!((summary.success_qps - 10.0).abs() < 1e-6);
        assert!((summary.min_ms - 1.0).abs() < 0.05);
        assert!((summary.max_ms - 100.0).abs() < 0.2);
        assert!((summary.avg_ms - 50.5).abs() < 0.5);
        assert!((summary.p50_ms - 50.0).abs() < 0.5);
        assert!((summary.p95_ms - 95.0).abs() < 0.5);
        assert!((summary.p99_ms - 99.0).abs() < 0.5);
    }
}
