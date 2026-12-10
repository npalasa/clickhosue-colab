use std::env;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SdkCompression {
    None,
    Lz4,
}

impl SdkCompression {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" | "false" | "off" => Ok(Self::None),
            "lz4" | "true" | "on" | "" => Ok(Self::Lz4),
            other => Err(format!(
                "Unsupported CLICKHOUSE_COMPRESSION '{other}' (expected lz4 or none)"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchmarkConfig {
    pub clickhouse_url: String,
    pub clickhouse_urls: Vec<String>,
    pub database: String,
    pub clickhouse_cluster: Option<String>,
    pub user: String,
    pub password: String,
    pub compression: SdkCompression,
    pub query_format: String,
    pub query_timeout: Duration,
    pub concurrency: usize,
    pub duration: Option<Duration>,
    pub warmup: Duration,
    pub total_queries: Option<u64>,
    pub target_qps: Option<u64>,
    pub progress_interval: Duration,
    pub queries_file: String,
    pub single_query: Option<String>,
    pub seed_tags_table: Option<String>,
    pub window_minutes: i64,
    pub default_limit: usize,
    pub tag_batch_size: usize,
    pub bucket_ms: i64,
    pub print_sample_queries: bool,
    pub disable_query_cache: bool,
    pub optimize_skip_unused_shards: bool,
    pub collect_server_metrics: bool,
    pub report_path: Option<String>,
    pub run_id: String,
}

impl BenchmarkConfig {
    pub fn from_env() -> Result<Self, String> {
        if let Ok(path) = env::var("DOTENV_PATH") {
            let trimmed = path.trim();
            if !trimmed.is_empty() {
                dotenvy::from_path(trimmed)
                    .map_err(|e| format!("Failed to load DOTENV_PATH '{trimmed}': {e}"))?;
            }
        } else {
            // Loads .env if present without overriding variables already set in the environment.
            let _ = dotenvy::dotenv();
        }

        let concurrency = env_usize("CONCURRENCY", 16)?.max(1);
        let continuous = env_bool("CONTINUOUS", false)?;
        let duration_secs = env_u64("DURATION_SECS", 30)?;
        let duration = if continuous || duration_secs == 0 {
            None
        } else {
            Some(Duration::from_secs(duration_secs))
        };
        let warmup_secs = env_u64("WARMUP_SECS", 5)?;
        let target_qps = match env_u64("TARGET_QPS", 0)? {
            0 => None,
            v => Some(v),
        };
        let total_queries = match env::var("TOTAL_QUERIES") {
            Ok(v) if !v.trim().is_empty() => {
                let parsed = v
                    .trim()
                    .parse::<u64>()
                    .map_err(|e| format!("Invalid TOTAL_QUERIES '{v}': {e}"))?;
                if parsed == 0 {
                    None
                } else {
                    Some(parsed)
                }
            }
            _ => None,
        };

        let single_query = env::var("BENCH_QUERY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let seed_tags_table = env::var("SEED_TAGS_TABLE")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let report_path = env::var("REPORT_PATH")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let clickhouse_cluster = match env::var("CLICKHOUSE_CLUSTER") {
            Ok(v) if !v.trim().is_empty() => {
                let c = v.trim().to_string();
                if !c.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-') {
                    return Err(format!("Invalid CLICKHOUSE_CLUSTER '{c}'"));
                }
                Some(c)
            }
            _ => None,
        };

        let clickhouse_url = env_or("CLICKHOUSE_URL", "http://127.0.0.1:8123");
        let clickhouse_urls: Vec<String> = clickhouse_url
            .split(',')
            .map(|u| u.trim().to_string())
            .filter(|u| !u.is_empty())
            .collect();
        if clickhouse_urls.is_empty() {
            return Err("CLICKHOUSE_URL must contain at least one URL".to_string());
        }

        let run_id = format!("qbench-{}", chrono::Utc::now().timestamp_millis());

        Ok(Self {
            clickhouse_url,
            clickhouse_urls,
            database: env_or("CLICKHOUSE_DATABASE", "default"),
            clickhouse_cluster,
            user: env_or("CLICKHOUSE_USER", "default"),
            password: env_or("CLICKHOUSE_PASSWORD", ""),
            compression: SdkCompression::parse(&env_or("CLICKHOUSE_COMPRESSION", "lz4"))?,
            query_format: env_or("QUERY_FORMAT", "RowBinary"),
            query_timeout: Duration::from_secs(env_u64("QUERY_TIMEOUT_SECS", 60)?.max(1)),
            concurrency,
            duration,
            warmup: Duration::from_secs(warmup_secs),
            total_queries,
            target_qps,
            progress_interval: Duration::from_secs(env_u64("PROGRESS_INTERVAL_SECS", 2)?.max(1)),
            queries_file: env_or("QUERIES_FILE", "queries.toml"),
            single_query,
            seed_tags_table,
            window_minutes: env_i64("WINDOW_MINUTES", 60)?.max(1),
            default_limit: env_usize("QUERY_LIMIT", 100)?.max(1),
            tag_batch_size: env_usize("TAG_BATCH_SIZE", 50)?.max(1),
            bucket_ms: env_i64("BUCKET_MS", 60_000)?.max(1_000),
            print_sample_queries: env_bool("PRINT_SAMPLE_QUERIES", true)?,
            disable_query_cache: env_bool("DISABLE_QUERY_CACHE", true)?,
            optimize_skip_unused_shards: env_bool("OPTIMIZE_SKIP_UNUSED_SHARDS", true)?,
            collect_server_metrics: env_bool("COLLECT_SERVER_METRICS", true)?,
            report_path,
            run_id,
        })
    }
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_usize(key: &str, default: usize) -> Result<usize, String> {
    match env::var(key) {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse::<usize>()
            .map_err(|e| format!("Invalid {key}='{v}': {e}")),
        _ => Ok(default),
    }
}

fn env_u64(key: &str, default: u64) -> Result<u64, String> {
    match env::var(key) {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("Invalid {key}='{v}': {e}")),
        _ => Ok(default),
    }
}

fn env_i64(key: &str, default: i64) -> Result<i64, String> {
    match env::var(key) {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse::<i64>()
            .map_err(|e| format!("Invalid {key}='{v}': {e}")),
        _ => Ok(default),
    }
}

fn env_bool(key: &str, default: bool) -> Result<bool, String> {
    match env::var(key) {
        Ok(v) if !v.trim().is_empty() => match v.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            _ => Err(format!("Invalid boolean {key}='{v}'")),
        },
        _ => Ok(default),
    }
}
