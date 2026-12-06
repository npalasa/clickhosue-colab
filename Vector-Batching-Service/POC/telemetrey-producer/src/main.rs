use chrono::Utc;
use futures::stream::{FuturesUnordered, StreamExt};
use rand::Rng;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use serde::Serialize;
use std::collections::HashSet;
use std::time::{Duration, Instant};
use tokio::time::{self, MissedTickBehavior};

// ===================== LOAD TEST CONFIG =====================
const KAFKA_BOOTSTRAP_SERVERS: &str = "localhost:9092";
const KAFKA_TOPICS: &[&str] = &[
    "loadtest_db.condition_data_click_house",
    // "loadtest_db.digitalset_data_click_house",
];
const EVENTS_PER_SECOND: u64 = 1000_000;
const MAX_IN_FLIGHT: usize = 1000_000;
const NUM_TAGS: usize = 500;
const NUM_ASSETS: usize = 100;
const ORG_ID: u32 = 100;
// ============================================================

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct TelemetryEvent {
    asset_id: u32,
    condition_data_id: u32,
    org_id: u32,
    created_by: u32,
    form_item_id: u32,
    asset_type: u32,
    tag: String,
    t: String,
    v: f64,
}

fn generate_random_tags(count: usize, rng: &mut impl Rng) -> Vec<String> {
    let categories = ["POWR", "FREQ", "VOLT", "TEMP", "PRES", "FLOW", "VIBR"];
    let mut tags = Vec::with_capacity(count);
    for i in 0..count {
        let unit = rng.gen_range(1..=10);
        let category = categories[rng.gen_range(0..categories.len())];
        let suffix: u32 = rng.gen_range(100_000..999_999);
        tags.push(format!("U{}-KPI-{}-{:04}-{}", unit, category, i, suffix));
    }
    tags
}

fn generate_random_asset_ids(count: usize, rng: &mut impl Rng) -> Vec<u32> {
    let mut seen = HashSet::with_capacity(count);
    let mut ids = Vec::with_capacity(count);
    while ids.len() < count {
        let id = rng.gen_range(100..1_000_000);
        if seen.insert(id) {
            ids.push(id);
        }
    }
    ids
}

fn generate_event(
    rng: &mut impl Rng,
    asset_ids: &[u32],
    tags: &[String],
    timestamp_str: &str,
) -> TelemetryEvent {
    let asset_id = asset_ids[rng.gen_range(0..asset_ids.len())];
    let tag = &tags[rng.gen_range(0..tags.len())];

    TelemetryEvent {
        asset_id,
        condition_data_id: 0,
        org_id: ORG_ID,
        created_by: 0,
        form_item_id: 0,
        asset_type: 4500,
        tag: tag.clone(),
        t: timestamp_str.to_string(),
        v: rng.gen_range(0.00001..0.0001),
    }
}

fn create_producer(bootstrap_servers: &str) -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .set("message.timeout.ms", "30000")
        .set("queue.buffering.max.ms", "10")
        .set("queue.buffering.max.messages", "500000")
        .set("batch.num.messages", "10000")
        .set("compression.type", "lz4")
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .create()
        .expect("Failed to create Kafka producer")
}

#[tokio::main]
async fn main() {
    assert!(!KAFKA_TOPICS.is_empty(), "At least one Kafka topic is required");
    assert!(NUM_TAGS > 0, "NUM_TAGS must be > 0");
    assert!(NUM_ASSETS > 0, "NUM_ASSETS must be > 0");

    let producer = create_producer(KAFKA_BOOTSTRAP_SERVERS);
    let topics = KAFKA_TOPICS;
    let events_per_second = EVENTS_PER_SECOND;
    let max_in_flight = MAX_IN_FLIGHT;

    // Emit in 10ms micro-batches (100 ticks/sec) so high target rates are not capped by OS timer resolution.
    let ticks_per_sec: u64 = 100;
    let mut ticker = time::interval(Duration::from_millis(10));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Burst);

    let mut pending = FuturesUnordered::new();
    let mut rng = rand::thread_rng();

    let tags = generate_random_tags(NUM_TAGS, &mut rng);
    let asset_ids = generate_random_asset_ids(NUM_ASSETS, &mut rng);

    let mut total_events: u64 = 0;
    let mut failed_events: u64 = 0;
    let mut topic_idx: usize = 0;
    let mut carry: u64 = 0;

    let start_time = Instant::now();
    let mut last_report = Instant::now();
    let mut last_report_events: u64 = 0;

    println!(
        "Starting load-test producer -> brokers: {}, topics: {:?}, target rate: {} events/sec, max_in_flight: {}, tags: {} (sample: {:?}), asset_ids: {} (sample: {:?})",
        KAFKA_BOOTSTRAP_SERVERS,
        topics,
        events_per_second,
        max_in_flight,
        tags.len(),
        &tags[..tags.len().min(3)],
        asset_ids.len(),
        &asset_ids[..asset_ids.len().min(5)]
    );

    loop {
        ticker.tick().await;

        let total_units = events_per_second + carry;
        let batch_count = total_units / ticks_per_sec;
        carry = total_units % ticks_per_sec;

        let now_str = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

        for _ in 0..batch_count {
            let event = generate_event(&mut rng, &asset_ids, &tags, &now_str);
            let key = format!("{}:{}", event.asset_id, event.tag);

            let payload = match serde_json::to_string(&event) {
                Ok(value) => value,
                Err(error) => {
                    eprintln!("Serialization error: {}", error);
                    continue;
                }
            };

            let target_topic = topics[topic_idx % topics.len()];
            topic_idx = topic_idx.wrapping_add(1);
            let producer = producer.clone();

            pending.push(async move {
                let record = FutureRecord::to(target_topic)
                    .key(&key)
                    .payload(&payload);
                producer
                    .send(record, Timeout::After(Duration::from_secs(10)))
                    .await
            });

            total_events += 1;

            while pending.len() >= max_in_flight {
                if let Some(result) = pending.next().await {
                    if let Err((error, _)) = result {
                        failed_events += 1;
                        eprintln!("Kafka delivery error: {}", error);
                    }
                }
            }
        }

        // Drain already-completed futures without blocking.
        while let std::task::Poll::Ready(Some(result)) = futures::poll!(pending.next()) {
            if let Err((error, _)) = result {
                failed_events += 1;
                eprintln!("Kafka delivery error: {}", error);
            }
        }

        if last_report.elapsed() >= Duration::from_secs(2) {
            let elapsed_secs = last_report.elapsed().as_secs_f64();
            let delta = total_events - last_report_events;
            let current_rate = delta as f64 / elapsed_secs;
            println!(
                "[{:.1}s] Total: {} | Rate: {:.0} ev/s | In-flight: {} | Failures: {}",
                start_time.elapsed().as_secs_f64(),
                total_events,
                current_rate,
                pending.len(),
                failed_events
            );
            last_report = Instant::now();
            last_report_events = total_events;
        }
    }
}
