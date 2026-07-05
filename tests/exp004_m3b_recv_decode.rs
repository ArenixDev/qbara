//! Experiment 004 / M3-B: Bridge recv decode failures.
//!
//! An inbound transport delivers some bytes the codec can't decode.
//! Per Chain 17 ("Bridge Error Handling"): the recv thread catches
//! codec.decode() errors, calls `report_bridge_failed`, and
//! continues looping. The thread does NOT exit on these errors.
//!
//! Two variants:
//! 1. 10% of inbound bytes are malformed. Expect ~10
//!    `report_bridge_failed` per 100 events; the rest reach a
//!    subscriber.
//! 2. First 50 events are malformed, rest succeed. Confirms the
//!    recv thread doesn't get stuck on a streak of failures.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::config::BridgeDirection;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::traits::{BridgeCodec, BridgeTransport, OperationalTelemetry};
use qbara::{ExecutionModel, QBaraBuilder};

use common::TestEvent;

// ── Inbound-only transport with scripted byte stream ───────

struct ScriptedTransport {
    queue: Mutex<std::collections::VecDeque<Vec<u8>>>,
}

impl ScriptedTransport {
    fn new(items: Vec<Vec<u8>>) -> Self {
        Self {
            queue: Mutex::new(items.into()),
        }
    }
}

impl BridgeTransport for ScriptedTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        Ok(())
    }
    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        let mut q = self.queue.lock().unwrap();
        if let Some(b) = q.pop_front() {
            Ok(b)
        } else {
            // Once the queue is empty, return a benign timeout so the
            // recv thread keeps looping without surfacing more events.
            Err("would block".into())
        }
    }
}

// Codec that fails to decode any bytes that don't start with 'V'.
struct PickyCodec;
impl BridgeCodec<TestEvent> for PickyCodec {
    fn encode(&self, _event: &TestEvent) -> Result<Vec<u8>, BoxError> {
        Ok(vec![])
    }
    fn decode(&self, bytes: &[u8]) -> Result<TestEvent, BoxError> {
        if bytes.first() == Some(&b'V') {
            // Valid: rest of the bytes are the data.
            let data = std::str::from_utf8(&bytes[1..])?.to_string();
            Ok(TestEvent::new("inbound.evt", &data))
        } else {
            Err("malformed: expected 'V' prefix".into())
        }
    }
}

// Track failure callbacks and successful subscriber deliveries.

struct FailureRecorder {
    failed: Arc<AtomicU64>,
}

impl OperationalTelemetry for FailureRecorder {
    fn report_event_count(&self, _topic: &str, _count: u64) {}
    fn report_event_dropped(&self, _topic: &str, _count: u64) {}
    fn report_memory_usage(&self, _bytes: u64) {}
    fn report_store_size(&self, _bytes: u64) {}
    fn report_graph_nodes(&self, _count: usize) {}
    fn report_query_latency(&self, _query_type: &str, _duration: Duration) {}
    fn report_bridge_sent(&self, _bridge: &str, _count: u64) {}
    fn report_bridge_failed(&self, _bridge: &str, count: u64) {
        self.failed.fetch_add(count, Ordering::Relaxed);
    }
}

// Helper: build a SingleThread ark with an Inbound bridge and a
// subscriber. Returns the per-test result counts.

struct RecvResult {
    bridge_failed_telemetry: u64,
    subscriber_received: u64,
}

fn run_recv_scenario(byte_stream: Vec<Vec<u8>>) -> RecvResult {
    let transport = ScriptedTransport::new(byte_stream);
    let transport_holder = Arc::new(Mutex::new(Some(transport)));
    let transport_for_factory = Arc::clone(&transport_holder);

    let bridge_failed = Arc::new(AtomicU64::new(0));
    let recorder = FailureRecorder {
        failed: Arc::clone(&bridge_failed),
    };

    let subscriber_count = Arc::new(AtomicU64::new(0));
    let subscriber_count_for_processor = Arc::clone(&subscriber_count);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("inbound.*", move |_event, _ctx| {
            subscriber_count_for_processor.fetch_add(1, Ordering::Relaxed);
            Ok(vec![])
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .bridge("inbound", move |cfg| {
            let t = Arc::clone(&transport_for_factory);
            cfg.transport_factory(Arc::new(move || {
                let inner = t
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(inner) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(PickyCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Inbound);
        });

    let ark = builder.build().expect("build");
    let control = ark.spawn().expect("spawn");
    control.wait_ready(Duration::from_secs(5)).expect("ready");

    // Give the recv thread time to drain the scripted queue.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let total_messages =
        bridge_failed.load(Ordering::Relaxed) + subscriber_count.load(Ordering::Relaxed);
    while std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        let now_total =
            bridge_failed.load(Ordering::Relaxed) + subscriber_count.load(Ordering::Relaxed);
        if now_total == total_messages && now_total > 0 {
            // No new activity for one quiescence cycle.
            std::thread::sleep(Duration::from_millis(100));
            let final_total =
                bridge_failed.load(Ordering::Relaxed) + subscriber_count.load(Ordering::Relaxed);
            if final_total == now_total {
                break;
            }
        }
    }

    control.kill();
    drop(ark);

    RecvResult {
        bridge_failed_telemetry: bridge_failed.load(Ordering::Relaxed),
        subscriber_received: subscriber_count.load(Ordering::Relaxed),
    }
}

// ── Variant 1: 10% malformed ──────────────────────────────

#[test]
fn variant1_ten_percent_malformed_streamed() {
    // Build 100 messages: 90 valid (V prefix) + 10 malformed (X prefix), interleaved.
    let mut stream = Vec::new();
    for i in 0..100 {
        if i % 10 == 0 {
            stream.push(format!("X{i}").into_bytes());
        } else {
            stream.push(format!("V{i}").into_bytes());
        }
    }

    let r = run_recv_scenario(stream);

    assert_eq!(
        r.bridge_failed_telemetry, 10,
        "10 malformed entries should trigger 10 bridge_failed callbacks"
    );
    assert_eq!(
        r.subscriber_received, 90,
        "90 valid entries should reach the subscriber"
    );
}

// ── Variant 2: first 50 malformed, then 50 valid ──────────

#[test]
fn variant2_prefix_streak_of_failures_does_not_kill_recv_thread() {
    let mut stream = Vec::new();
    for i in 0..50 {
        stream.push(format!("X{i}").into_bytes());
    }
    for i in 50..100 {
        stream.push(format!("V{i}").into_bytes());
    }

    let r = run_recv_scenario(stream);

    assert_eq!(
        r.bridge_failed_telemetry, 50,
        "50 prefix failures must surface as 50 bridge_failed callbacks"
    );
    assert_eq!(
        r.subscriber_received, 50,
        "50 valid entries (after the streak) must reach the subscriber; \
         the recv thread did NOT exit on the streak"
    );
}
