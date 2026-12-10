use crate::config::BenchmarkConfig;
use chrono::{DateTime, Duration, TimeZone, Utc};
use rand::seq::SliceRandom;
use rand::Rng;
use serde::Deserialize;
use std::fs;

#[derive(Debug, Clone, Deserialize)]
pub struct QuerySpec {
    pub name: String,
    #[serde(default = "default_weight")]
    pub weight: u32,
    #[serde(default = "default_intensity")]
    pub intensity: String,
    pub sql: String,
    pub format: Option<String>,
    pub window_minutes: Option<i64>,
    pub tag_batch_size: Option<usize>,
    pub bucket_ms: Option<i64>,
    pub limit: Option<usize>,
}

fn default_weight() -> u32 {
    1
}

fn default_intensity() -> String {
    "medium".to_string()
}

#[derive(Debug, Deserialize)]
struct QueriesFile {
    queries: Vec<QuerySpec>,
}

#[derive(Debug, Clone)]
pub struct SamplePoint {
    pub tag: String,
    pub asset_id: i64,
    pub form_item_id: i64,
    pub org_id: i64,
    pub condition_data_id: i64,
    pub ts_ms: i64,
}

#[derive(Debug, Clone)]
pub struct ParameterPool {
    pub database: String,
    pub samples: Vec<SamplePoint>,
    pub tags: Vec<String>,
    pub asset_ids: Vec<i64>,
    pub form_item_ids: Vec<i64>,
    pub org_ids: Vec<i64>,
    pub condition_data_ids: Vec<i64>,
    pub min_ts: DateTime<Utc>,
    pub max_ts: DateTime<Utc>,
    pub window_minutes: i64,
    pub default_limit: usize,
    pub default_tag_batch_size: usize,
    pub default_bucket_ms: i64,
}

impl Default for ParameterPool {
    fn default() -> Self {
        let now = Utc::now();
        Self {
            database: "default".to_string(),
            samples: Vec::new(),
            tags: vec!["U1-KPI-POWR-0000-100000".to_string()],
            asset_ids: vec![100],
            form_item_ids: vec![1],
            org_ids: vec![100],
            condition_data_ids: vec![1],
            min_ts: now - Duration::hours(1),
            max_ts: now,
            window_minutes: 60,
            default_limit: 100,
            default_tag_batch_size: 50,
            default_bucket_ms: 60_000,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Workload {
    queries: Vec<QuerySpec>,
    cumulative_weights: Vec<u32>,
    total_weight: u32,
}

impl Workload {
    pub fn load(cfg: &BenchmarkConfig) -> Result<Self, String> {
        if let Some(sql) = &cfg.single_query {
            return Self::from_specs(vec![QuerySpec {
                name: "adhoc_query".to_string(),
                weight: 1,
                intensity: "custom".to_string(),
                sql: sql.clone(),
                format: None,
                window_minutes: None,
                tag_batch_size: None,
                bucket_ms: None,
                limit: None,
            }]);
        }

        let raw = fs::read_to_string(&cfg.queries_file)
            .map_err(|e| format!("Failed to read QUERIES_FILE '{}': {e}", cfg.queries_file))?;
        let parsed: QueriesFile = toml::from_str(&raw)
            .map_err(|e| format!("Failed to parse '{}': {e}", cfg.queries_file))?;
        Self::from_specs(parsed.queries)
    }

    pub fn from_specs(queries: Vec<QuerySpec>) -> Result<Self, String> {
        if queries.is_empty() {
            return Err("Workload must contain at least one query".to_string());
        }
        let mut cumulative_weights = Vec::with_capacity(queries.len());
        let mut total_weight = 0u32;
        for q in &queries {
            let w = q.weight.max(1);
            total_weight = total_weight
                .checked_add(w)
                .ok_or_else(|| "Total query weight overflow".to_string())?;
            cumulative_weights.push(total_weight);
        }
        Ok(Self {
            queries,
            cumulative_weights,
            total_weight,
        })
    }

    pub fn specs(&self) -> &[QuerySpec] {
        &self.queries
    }

    pub fn query_names(&self) -> Vec<String> {
        self.queries.iter().map(|q| q.name.clone()).collect()
    }

    pub fn pick_query(&self, rng: &mut impl Rng) -> (usize, &QuerySpec) {
        if self.queries.len() == 1 {
            return (0, &self.queries[0]);
        }
        let roll = rng.gen_range(0..self.total_weight);
        let idx = self
            .cumulative_weights
            .partition_point(|&cum| cum <= roll)
            .min(self.queries.len() - 1);
        (idx, &self.queries[idx])
    }

    pub fn render_sql(&self, spec: &QuerySpec, pool: &ParameterPool, rng: &mut impl Rng) -> String {
        let mut sql = spec.sql.clone();
        let sample = if !pool.samples.is_empty() {
            Some(&pool.samples[rng.gen_range(0..pool.samples.len())])
        } else {
            None
        };

        if sql.contains("{{db}}") {
            let safe_db = sanitize_ident(&pool.database);
            sql = sql.replace("{{db}}", &format!("`{safe_db}`"));
        }
        if sql.contains("{{tag}}") {
            let tag = sample
                .map(|s| &s.tag)
                .unwrap_or_else(|| &pool.tags[rng.gen_range(0..pool.tags.len())]);
            sql = sql.replace("{{tag}}", &escape_sql_literal(tag));
        }
        if sql.contains("{{tags}}") {
            let batch_size = spec
                .tag_batch_size
                .unwrap_or(pool.default_tag_batch_size)
                .max(1)
                .min(pool.tags.len());
            let selected = sample_tags(&pool.tags, batch_size, rng);
            sql = sql.replace("{{tags}}", &format_sql_string_list(&selected));
        }
        if sql.contains("{{asset_id}}") {
            let asset_id = sample
                .map(|s| s.asset_id)
                .unwrap_or_else(|| pool.asset_ids[rng.gen_range(0..pool.asset_ids.len())]);
            sql = sql.replace("{{asset_id}}", &asset_id.to_string());
        }
        if sql.contains("{{form_item_id}}") {
            let form_item_id = sample
                .map(|s| s.form_item_id)
                .unwrap_or_else(|| pool.form_item_ids[rng.gen_range(0..pool.form_item_ids.len())]);
            sql = sql.replace("{{form_item_id}}", &form_item_id.to_string());
        }
        if sql.contains("{{org_id}}") {
            let org_id = sample
                .map(|s| s.org_id)
                .unwrap_or_else(|| pool.org_ids[rng.gen_range(0..pool.org_ids.len())]);
            sql = sql.replace("{{org_id}}", &org_id.to_string());
        }
        if sql.contains("{{condition_data_id}}") {
            let id = sample.map(|s| s.condition_data_id).unwrap_or_else(|| {
                pool.condition_data_ids[rng.gen_range(0..pool.condition_data_ids.len())]
            });
            sql = sql.replace("{{condition_data_id}}", &id.to_string());
        }
        if sql.contains("{{start_ts}}")
            || sql.contains("{{end_ts}}")
            || sql.contains("{{from_ms}}")
            || sql.contains("{{to_ms}}")
        {
            let window_mins = spec.window_minutes.unwrap_or(pool.window_minutes).max(1);
            let anchor_ms = sample.map(|s| s.ts_ms).filter(|&ts| ts > 0);
            let (start, end) = pick_time_window(pool, window_mins, anchor_ms, rng);
            sql = sql.replace(
                "{{start_ts}}",
                &start.format("%Y-%m-%d %H:%M:%S").to_string(),
            );
            sql = sql.replace("{{end_ts}}", &end.format("%Y-%m-%d %H:%M:%S").to_string());
            sql = sql.replace("{{from_ms}}", &start.timestamp_millis().to_string());
            sql = sql.replace("{{to_ms}}", &end.timestamp_millis().to_string());
        }
        if sql.contains("{{duration_ms}}") {
            let duration_ms = spec.bucket_ms.unwrap_or(pool.default_bucket_ms).max(1_000);
            sql = sql.replace("{{duration_ms}}", &duration_ms.to_string());
        }
        if sql.contains("{{limit}}") {
            let limit = spec.limit.unwrap_or(pool.default_limit).max(1);
            sql = sql.replace("{{limit}}", &limit.to_string());
        }
        if sql.contains("{{offset}}") {
            sql = sql.replace("{{offset}}", "0");
        }

        sql.trim().to_string()
    }
}

fn pick_time_window(
    pool: &ParameterPool,
    window_minutes: i64,
    anchor_ms: Option<i64>,
    rng: &mut impl Rng,
) -> (DateTime<Utc>, DateTime<Utc>) {
    let window = Duration::minutes(window_minutes);
    let window_secs = window.num_seconds().max(60);

    let max_end = pool.max_ts + Duration::minutes(1);
    let min_end = (pool.min_ts + window).min(max_end);
    let end = if let Some(ts_ms) = anchor_ms.and_then(|m| Utc.timestamp_millis_opt(m).single()) {
        // Jitter around the real data point's timestamp so the window overlaps real data
        // while keeping large windows (e.g. 90d/365d) inside [pool.min_ts, pool.max_ts].
        let jitter_secs = rng.gen_range(60..=window_secs);
        let candidate_end = ts_ms + Duration::seconds(jitter_secs);
        candidate_end.max(min_end).min(max_end)
    } else {
        let span_secs = (pool.max_ts - pool.min_ts).num_seconds().max(0);
        if span_secs > window_secs {
            let offset = rng.gen_range(0..=(span_secs - window_secs));
            pool.min_ts + window + Duration::seconds(offset)
        } else {
            pool.max_ts
        }
    };
    let start = end - window;
    // Align to whole minutes so minute/hour rollup queries align cleanly when applicable.
    let aligned_start_ms = (start.timestamp_millis() / 60_000) * 60_000;
    let aligned_end_ms = (end.timestamp_millis() / 60_000) * 60_000;
    let start_aligned = Utc
        .timestamp_millis_opt(aligned_start_ms)
        .single()
        .unwrap_or(start);
    let end_aligned = Utc
        .timestamp_millis_opt(aligned_end_ms.max(aligned_start_ms + 60_000))
        .single()
        .unwrap_or(end);
    (start_aligned, end_aligned)
}

fn sample_tags<'a>(tags: &'a [String], count: usize, rng: &mut impl Rng) -> Vec<&'a str> {
    if count >= tags.len() {
        return tags.iter().map(String::as_str).collect();
    }
    tags.choose_multiple(rng, count)
        .map(String::as_str)
        .collect()
}

fn format_sql_string_list(values: &[&str]) -> String {
    let mut out = String::with_capacity(values.len() * 24);
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('\'');
        out.push_str(&escape_sql_literal(v));
        out.push('\'');
    }
    out
}

fn escape_sql_literal(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

fn sanitize_ident(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    #[test]
    fn renders_all_placeholders_from_reference_patterns() {
        let workload = Workload::from_specs(vec![QuerySpec {
            name: "full_pattern".to_string(),
            weight: 10,
            intensity: "high".to_string(),
            sql: "SELECT tag, ({{from_ms}} + intDiv(toUnixTimestamp64Milli(t) - {{from_ms}}, {{duration_ms}}) * {{duration_ms}}) AS b FROM {{db}}.condition_data WHERE tag IN ({{tags}}) AND assetId={{asset_id}} AND formItemId={{form_item_id}} AND orgId={{org_id}} AND conditionDataId={{condition_data_id}} AND t >= toDateTime('{{start_ts}}', 'UTC') AND t < toDateTime('{{end_ts}}', 'UTC') LIMIT {{limit}} OFFSET {{offset}}".to_string(),
            format: None,
            window_minutes: Some(30),
            tag_batch_size: Some(2),
            bucket_ms: Some(300_000),
            limit: Some(50),
        }])
        .unwrap();

        let now = Utc::now();
        let pool = ParameterPool {
            database: "qa_historian".to_string(),
            samples: Vec::new(),
            tags: vec![
                "TAG'1".to_string(),
                "TAG_2".to_string(),
                "TAG_3".to_string(),
            ],
            asset_ids: vec![42],
            form_item_ids: vec![99],
            org_ids: vec![7],
            condition_data_ids: vec![555],
            min_ts: now - Duration::hours(2),
            max_ts: now,
            window_minutes: 15,
            default_limit: 100,
            default_tag_batch_size: 50,
            default_bucket_ms: 60_000,
        };

        let mut rng = StdRng::seed_from_u64(7);
        let (_, spec) = workload.pick_query(&mut rng);
        let sql = workload.render_sql(spec, &pool, &mut rng);

        assert!(sql.contains("FROM `qa_historian`.condition_data"));
        assert!(sql.contains("assetId=42"));
        assert!(sql.contains("formItemId=99"));
        assert!(sql.contains("orgId=7"));
        assert!(sql.contains("conditionDataId=555"));
        assert!(sql.contains("300000"));
        assert!(sql.contains("toDateTime('"));
        assert!(!sql.contains("fromUnixTimestamp64Milli"));
        assert!(sql.contains("LIMIT 50 OFFSET 0"));
        assert!(!sql.contains("{{"));
    }

    #[test]
    fn workload_files_use_todatetime_without_fromunixtimestamp64milli() {
        for path in ["queries.toml", "queries-with-rollups.toml"] {
            let raw = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {path}: {e}"));
            let parsed: QueriesFile =
                toml::from_str(&raw).unwrap_or_else(|e| panic!("parse {path}: {e}"));
            for q in &parsed.queries {
                assert!(
                    !q.sql.contains("fromUnixTimestamp64Milli"),
                    "{path} query '{}' still uses fromUnixTimestamp64Milli",
                    q.name
                );
            }
        }
    }

    #[test]
    fn large_window_stays_within_pool_bounds_when_anchored() {
        let min_ts = Utc.with_ymd_and_hms(2021, 1, 10, 0, 0, 0).unwrap();
        let max_ts = Utc.with_ymd_and_hms(2025, 3, 31, 0, 0, 0).unwrap();
        let pool = ParameterPool {
            min_ts,
            max_ts,
            ..ParameterPool::default()
        };
        let mut rng = StdRng::seed_from_u64(99);
        let anchor_ms = min_ts.timestamp_millis() + 3_600_000;
        let (start, end) = pick_time_window(&pool, 525_600, Some(anchor_ms), &mut rng);
        assert!(start >= min_ts - Duration::minutes(1));
        assert!(end <= max_ts + Duration::minutes(1));
        assert_eq!((end - start).num_minutes(), 525_600);
    }
}
