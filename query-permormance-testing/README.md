# ClickHouse HTTP Query Performance Testing (Rust)

High-throughput query benchmarking tool built with the official **ClickHouse Rust HTTP SDK** (`clickhouse` crate) and **HDR Histogram** (`hdrhistogram`), with production query patterns modeled after `ClickHouseConditionDataServiceImpl.java`.

## Measured Metrics

- **Throughput:** Queries per second (`QPS`, successful QPS), total/error query counts, response `MiB/s`
- **Client End-to-End HTTP Latencies:** `Min`, `Avg`, `Stddev`, `P50`, `P90`, `P95`, `P99`, `P99.9`, `Max` (overall + per-query breakdown)
- **Server-Side Metrics (`system.query_log`):** Server `avg`, `P50`, `P95`, `P99`, `max` execution duration, rows read, bytes read, and peak query memory
- **JSON Export:** Optional machine-readable report (`REPORT_PATH=benchmark-report.json`)

---

## Predefined Query Pattern Files

- **`queries.toml`** (default): Historian dashboard workload across `condition_data_dist`, `condition_data_minute_dist`, `condition_data_hour_dist`, and `condition_data_day_dist` (97% tag + time queries, 3% rare asset/form rollup, low/medium intensity only):
  - **Low intensity:** `latest_tag_value`, `minute_rollup_by_tag`, `hour_rollup_by_tag`, `day_rollup_by_tag` (uses `(tag, t)` / `(tag, bucket)` primary-key prefixes)
  - **Medium intensity:** `latest_multi_tag_values`, `minute_rollup_multi_tag_chart`, `raw_tag_zoom_window`, `tag_kpi_summary_24h`, `hour_rollup_by_asset_form`
- **`queries-with-rollups.toml`**: Heavy CPU stress mix across the distributed tables (`QUERIES_FILE=queries-with-rollups.toml`).

### Supported Runtime Template Placeholders

At startup, the benchmark samples real values from `SEED_TAGS_TABLE` (falling back safely if empty) and formats a full concrete SQL query per execution:

| Placeholder | Meaning |
|---|---|
| `{{db}}` | Backtick-quoted ClickHouse database (`CLICKHOUSE_DATABASE`) |
| `{{tag}}` | Random sampled `tag` |
| `{{tags}}` | Comma-separated quoted list of `TAG_BATCH_SIZE` tags for `IN ({{tags}})` |
| `{{asset_id}}` | Random sampled `assetId` |
| `{{form_item_id}}` | Random sampled `formItemId` |
| `{{org_id}}` | Random sampled `orgId` |
| `{{condition_data_id}}` | Random sampled `conditionDataId` |
| `{{from_ms}}` / `{{to_ms}}` | Randomized minute-aligned UTC epoch range in milliseconds |
| `{{start_ts}}` / `{{end_ts}}` | Randomized UTC `'YYYY-MM-DD HH:MM:SS'` range |
| `{{duration_ms}}` | Bucket width in ms (`BUCKET_MS` or per-query `bucket_ms`) |
| `{{limit}}` / `{{offset}}` | Query `LIMIT` / `OFFSET` |

---

## Configuration

Copy `.env.example` to `.env` (loaded automatically on startup) or set environment variables directly:

| Variable | Default | Description |
|---|---|---|
| `CLICKHOUSE_URL` | `http://127.0.0.1:8123` | ClickHouse HTTP endpoint (or comma-separated list of node URLs for client-side round-robin) |
| `CLICKHOUSE_DATABASE` | `default` | Target database |
| `CLICKHOUSE_CLUSTER` | *(auto-detected)* | Optional ClickHouse cluster name; auto-detected from `system.clusters` if >1 replica, and used for `SYSTEM FLUSH LOGS ON CLUSTER` + `clusterAllReplicas(..., system.query_log)` |
| `CLICKHOUSE_USER` | `default` | Username |
| `CLICKHOUSE_PASSWORD` | `""` | Password |
| `CLICKHOUSE_COMPRESSION` | `lz4` | SDK HTTP compression (`lz4` or `none`) |
| `QUERY_FORMAT` | `RowBinary` | Output format streamed over HTTP (`RowBinary`, `JSONEachRow`, `TabSeparated`, etc.) |
| `QUERY_TIMEOUT_SECS` | `60` | Per-query client + server (`max_execution_time`) timeout in seconds |
| `CONCURRENCY` | `16` | Number of concurrent Tokio query workers |
| `DURATION_SECS` | `30` | Measured duration in seconds (`0` = run continuously until `Ctrl+C`) |
| `CONTINUOUS` | `false` | If `true`, ignores `DURATION_SECS` and runs until `Ctrl+C` (prints full report on exit) |
| `WARMUP_SECS` | `5` | Warmup phase duration before measurements start |
| `TOTAL_QUERIES` | *(unset)* | Optional cap on total queries in the measured phase |
| `TARGET_QPS` | `0` | `0` = closed-loop continuous max QPS; `>0` = open-loop paced QPS |
| `QUERIES_FILE` | `queries.toml` | Weighted SQL workload file |
| `BENCH_QUERY` | *(unset)* | Optional single SQL string overriding `QUERIES_FILE` |
| `SEED_TAGS_TABLE` | *(unset)* | Table name (e.g. `condition_data_dist`) to sample `tag`, `assetId`, `formItemId`, `orgId`, `conditionDataId`, and `t` bounds |
| `TAG_BATCH_SIZE` | `50` | Default number of tags expanded into `{{tags}}` |
| `BUCKET_MS` | `60000` | Default bucket duration expanded into `{{duration_ms}}` |
| `PRINT_SAMPLE_QUERIES` | `true` | Prints 1 runtime-formatted SQL preview per template before starting |
| `DISABLE_QUERY_CACHE` | `true` | Sends `use_query_cache=0` so ClickHouse executes queries instead of returning cached results |
| `OPTIMIZE_SKIP_UNUSED_SHARDS` | `true` | Sends `optimize_skip_unused_shards=1` on each query so shard-key queries skip unrelated shards |
| `COLLECT_SERVER_METRICS` | `true` | Queries `system.query_log` after run using `log_comment` |
| `REPORT_PATH` | *(unset)* | Writes JSON report to this path (e.g. `benchmark-report.json`) |

---

## Run

```powershell
cd d:\Assetsense\Rust\ClickHouse\query-permormance-testing
Copy-Item .env.example .env
# Edit .env with your ClickHouse URL/database
cargo test
cargo run --release
```

### Single ad-hoc query example

```powershell
$env:CLICKHOUSE_URL = "http://10.10.10.21:8123"
$env:CLICKHOUSE_DATABASE = "cluster_test"
$env:CONCURRENCY = "32"
$env:DURATION_SECS = "20"
$env:BENCH_QUERY = "SELECT count() FROM condition_data_dist"
cargo run --release
```
