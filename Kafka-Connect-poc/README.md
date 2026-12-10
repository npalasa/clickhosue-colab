# ClickHouse Kafka Connect POC

Setup for benchmarking the official `clickhouse/clickhouse-kafka-connect` sink (`com.clickhouse.kafka.connect.ClickHouseSinkConnector`) locally with Docker Compose and in Kubernetes.

## Files

- `Dockerfile`: `confluentinc/cp-kafka-connect:7.7.1` with `clickhouse/clickhouse-kafka-connect:latest` pre-installed.
- `docker-compose.yml`: Local KRaft Kafka (`12` partitions), topic init, Kafka Connect worker (`8083`), and auto-registration container (`connector-init`).
- `connector-config.json`: High-throughput sink config (`tasks.max=12`, `consumer.override.max.poll.records=50000`, `RegexRouter` SMT, `best_effort` DateTime64 parsing, DLQ).
- `k8s-kafka-connect.yaml`: Kubernetes `ConfigMap`, `Deployment`, and `Service` for the `clickhouse` namespace.

---

## Run Locally (Docker Compose)

1. Start Kafka, Kafka Connect, and register the sink connector automatically:
   ```powershell
   cd d:\Assetsense\Rust\ClickHouse\Kafka-Connect-poc
   docker compose up -d --build
   ```

2. Verify connector registration and task status:
   ```powershell
   curl http://localhost:8083/connectors/clickhouse-loadtest-sink/status
   ```

3. Send test traffic (for example with `telemetrey-producer` targeting `loadtest_db.condition_data_click_house` on `localhost:9092`), then watch logs:
   ```powershell
   docker compose logs -f kafka-connect
   ```

---

## Run in Kubernetes

1. Build and push the image from `Dockerfile` as `kafka-connect-clickhouse:latest` (or update `image:` in `k8s-kafka-connect.yaml`), then apply:
   ```bash
   kubectl apply -f k8s-kafka-connect.yaml
   ```

2. Wait for pods to become Ready, then register the connector via the Kafka Connect REST API inside the cluster:
   ```bash
   kubectl exec -n clickhouse deploy/kafka-connect-clickhouse -- \
     curl -sf -X PUT http://localhost:8083/connectors/clickhouse-qa-historian-sink/config \
       -H "Content-Type: application/json" \
       -d @/etc/connect-configs/connector-loadtest.json
   ```

3. Check connector & task status:
   ```bash
   kubectl exec -n clickhouse deploy/kafka-connect-clickhouse -- \
     curl -sf http://localhost:8083/connectors/clickhouse-qa-historian-sink/status
   ```

---

## Multi-Tenant Separate Databases Note

`ClickHouseSinkConnector` targets a single `database` per connector configuration. To isolate separate tenant databases (e.g., `qa_historian`, `tenant_2`) on the same Kafka Connect worker cluster:
- Register one connector JSON per tenant DB using `topics.regex: "^<tenant_db>\\..+_click_house$"` and `"database": "<tenant_db>"`.
- The included `RegexRouter` SMT (`^[^.]+\\.(.+)_click_house$` -> `$1`) automatically extracts `<table_name>` for any table under that tenant database.
