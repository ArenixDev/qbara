//! Mode 1 Positive Verification: Telemetry integration tests (tests 109-112).
//!
//! These tests verify that OperationalTelemetry and DataTelemetry trait
//! implementations receive the expected callbacks when events are processed,
//! encode is called, and classify is called. Mock telemetry structs record
//! calls via Arc<Mutex<Vec<String>>> for assertion.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::traits::{DataTelemetry, OperationalTelemetry};
use qbara::{ExecutionModel, QBaraBuilder};

use common::{inline_contract, HashMapPersistenceConfig, MockEncoderConfig, TestEvent};

// ── Mock Telemetry Implementations ──────────────────────────

struct MockOperationalTelemetry {
    calls: Arc<Mutex<Vec<String>>>,
}

impl MockOperationalTelemetry {
    fn new(calls: Arc<Mutex<Vec<String>>>) -> Self {
        Self { calls }
    }
}

impl OperationalTelemetry for MockOperationalTelemetry {
    fn report_event_count(&self, topic: &str, count: u64) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("event_count:{}:{}", topic, count));
    }

    fn report_event_dropped(&self, topic: &str, count: u64) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("event_dropped:{}:{}", topic, count));
    }

    fn report_memory_usage(&self, bytes: u64) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("memory_usage:{}", bytes));
    }

    fn report_store_size(&self, bytes: u64) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("store_size:{}", bytes));
    }

    fn report_graph_nodes(&self, count: usize) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("graph_nodes:{}", count));
    }

    fn report_query_latency(&self, query_type: &str, _duration: Duration) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("query_latency:{}", query_type));
    }

    fn report_bridge_sent(&self, bridge: &str, count: u64) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("bridge_sent:{}:{}", bridge, count));
    }

    fn report_bridge_failed(&self, bridge: &str, count: u64) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("bridge_failed:{}:{}", bridge, count));
    }
}

struct MockDataTelemetry {
    calls: Arc<Mutex<Vec<String>>>,
}

impl MockDataTelemetry {
    fn new(calls: Arc<Mutex<Vec<String>>>) -> Self {
        Self { calls }
    }
}

impl DataTelemetry for MockDataTelemetry {
    fn report_result(&self, topic: &str, result_summary: &str) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("result:{}:{}", topic, result_summary));
    }

    fn report_judgment_used(&self, query_type: &str, was_needed: bool) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!("judgment_used:{}:{}", query_type, was_needed));
    }

    fn report_classification(&self, label: &str, confidence: f32, judgment: bool) {
        let mut c = self.calls.lock().unwrap();
        c.push(format!(
            "classification:{}:{:.2}:{}",
            label, confidence, judgment
        ));
    }
}

// ── 109. report_event_count_called_on_publish ───────────────

#[test]
fn report_event_count_called_on_publish() {
    let op_calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let op_calls_clone = Arc::clone(&op_calls);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .telemetry(|t| {
            t.operational(MockOperationalTelemetry::new(op_calls_clone));
        })
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("sensor.reading", "temp=22"))
        .expect("process");

    let calls = op_calls.lock().unwrap();
    let event_count_calls: Vec<&String> = calls
        .iter()
        .filter(|c| c.starts_with("event_count:"))
        .collect();

    assert!(
        !event_count_calls.is_empty(),
        "report_event_count should have been called on publish"
    );
    assert!(
        event_count_calls
            .iter()
            .any(|c| c.contains("sensor.reading")),
        "report_event_count should include the topic 'sensor.reading', got: {:?}",
        event_count_calls
    );
}

// ── 110. report_query_latency_called_on_encode ──────────────

#[test]
fn report_query_latency_called_on_encode() {
    let op_calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let op_calls_clone = Arc::clone(&op_calls);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .telemetry(|t| {
            t.operational(MockOperationalTelemetry::new(op_calls_clone));
        })
        .processor("*", |event, ctx| {
            let _embedding = ctx.encode(&event.data)?;
            Ok(vec![])
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("encode.test", "hello world"))
        .expect("process");

    let calls = op_calls.lock().unwrap();
    let latency_calls: Vec<&String> = calls
        .iter()
        .filter(|c| c.starts_with("query_latency:"))
        .collect();

    assert!(
        !latency_calls.is_empty(),
        "report_query_latency should have been called"
    );
    assert!(
        latency_calls.iter().any(|c| c.contains("encode")),
        "report_query_latency should have been called with 'encode', got: {:?}",
        latency_calls
    );
}

// ── 111. report_classification_called_on_classify ───────────

#[test]
fn report_classification_called_on_classify() {
    let data_calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let data_calls_clone = Arc::clone(&data_calls);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.5);
        })
        .telemetry(|t| {
            t.data(MockDataTelemetry::new(data_calls_clone));
        })
        .processor("seed.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![])
        })
        .processor("classify.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let _classification = ctx.classify(&embedding)?;
            Ok(vec![])
        });

    let ark = builder.build().expect("build");

    // Seed an entity so classify has something to match against.
    ark.process(TestEvent::new("seed.entity", "known-pattern"))
        .expect("seed");

    // Classify against a vector derived from encoded text.
    ark.process(TestEvent::new("classify.check", "known-pattern"))
        .expect("classify");

    let calls = data_calls.lock().unwrap();
    let classification_calls: Vec<&String> = calls
        .iter()
        .filter(|c| c.starts_with("classification:"))
        .collect();

    assert!(
        !classification_calls.is_empty(),
        "report_classification should have been called on classify()"
    );
}

// ── 112. no_telemetry_no_overhead ───────────────────────────

#[test]
fn no_telemetry_no_overhead() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.5);
        })
        .processor("*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding("test-id", &embedding)?;
            let _classification = ctx.classify(&embedding)?;
            Ok(vec![TestEvent::new("out.done", "ok")])
        });

    let ark = builder
        .build()
        .expect("build should succeed without telemetry");

    let result = ark
        .process(TestEvent::new("input.event", "data"))
        .expect("process should succeed without telemetry configured");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "ok");
}

// ── v0.3.1 forge fix: threaded modes also fire report_event_count ──
//
// Per qbara/docs/forge_sessions/v031_telemetry_event_count.md:
// SingleThread / WorkerPool publishers fire report_event_count on
// PublishResult::Enqueued; bridge inbound recv threads fire on
// successful inbound channel delivery.

#[test]
fn report_event_count_called_on_threaded_publisher_enqueued() {
    use qbara::contract::{Contract, IdlePolicy};

    let op_calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let op_calls_clone = Arc::clone(&op_calls);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .telemetry(|t| {
            t.operational(MockOperationalTelemetry::new(op_calls_clone));
        })
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");
    control
        .wait_ready(Duration::from_secs(2))
        .expect("ark ready");

    // Drive 5 events. publisher.publish() returns Enqueued for each
    // (channel has plenty of room), so each fires report_event_count.
    for i in 0..5 {
        let r = publisher.publish(TestEvent::new("threaded.evt", &format!("e{i}")));
        assert!(matches!(r, qbara::types::PublishResult::Enqueued));
    }

    // Settle: the runtime worker is asynchronous to publish, but
    // report_event_count fires from publish() itself, not from the
    // runtime worker. So we should already see 5 callbacks even
    // before the worker drains.
    std::thread::sleep(Duration::from_millis(50));

    let calls = op_calls.lock().unwrap();
    let event_count_calls: Vec<&String> = calls
        .iter()
        .filter(|c| c.starts_with("event_count:threaded.evt:"))
        .collect();

    assert_eq!(
        event_count_calls.len(),
        5,
        "expected 5 event_count callbacks on Enqueued publishes; got {} (all calls: {:?})",
        event_count_calls.len(),
        calls
    );

    control.kill();
    drop(publisher);
    drop(ark);
}
