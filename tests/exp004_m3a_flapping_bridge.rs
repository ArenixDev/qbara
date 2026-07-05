//! Experiment 004 / M3-A: Flapping bridge transport.
//!
//! N-out-of-M failure patterns. The substrate's bridge runtime
//! reports each failure via `OperationalTelemetry::report_bridge_failed`
//! and continues. Per Chain 17: "bridge errors are non-fatal."
//! There is no circuit-breaker that permanently disables a flapping
//! bridge; the substrate trusts the deployer's transport policy.
//!
//! Three variants:
//! 1. Steady 9-success / 1-failure over 1,000 events.
//! 2. Bursty: 200 successes, then 50 failures in a row, then 250 successes.
//! 3. Recovery: failures stop after event 500; subsequent 500 succeed.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::config::BridgeDirection;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::event::Priority;
use qbara::traits::{BridgeCodec, BridgeTransport, OperationalTelemetry};
use qbara::{ExecutionModel, QBaraBuilder};

mod common;
use common::TestEvent;

// ── Programmable transport ────────────────────────────────
//
// Each call to send() consults a closure `should_fail(n)` to decide
// whether to return Ok(()) or Err(...). The closure is held in an
// Arc<Mutex<...>> so the test fixture can mutate it (recovery
// scenario) and the transport sees the change atomically.

type FailDecider = Box<dyn Fn(u64) -> bool + Send + Sync>;

struct ProgrammableTransport {
    attempts: Arc<AtomicU64>,
    successes: Arc<AtomicU64>,
    decider: Arc<Mutex<FailDecider>>,
}

impl BridgeTransport for ProgrammableTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        let n = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        let fail = (self.decider.lock().unwrap())(n);
        if fail {
            Err(format!("simulated failure #{n}").into())
        } else {
            self.successes.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }
    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        Err("would block".into())
    }
}

struct TestCodec;
impl BridgeCodec<TestEvent> for TestCodec {
    fn encode(&self, event: &TestEvent) -> Result<Vec<u8>, BoxError> {
        let priority_byte = match event.priority {
            Priority::Low => 0u8,
            Priority::Normal => 1u8,
            Priority::High => 2u8,
            Priority::Critical => 3u8,
        };
        let mut buf = Vec::new();
        buf.extend_from_slice(event.topic.as_bytes());
        buf.push(0);
        buf.extend_from_slice(event.data.as_bytes());
        buf.push(0);
        buf.push(priority_byte);
        Ok(buf)
    }
    fn decode(&self, _bytes: &[u8]) -> Result<TestEvent, BoxError> {
        unreachable!()
    }
}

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

struct FlapResult {
    attempts: u64,
    successes: u64,
    bridge_failed_telemetry: u64,
}

fn run_flapping(decider: FailDecider, event_count: u64) -> FlapResult {
    let attempts = Arc::new(AtomicU64::new(0));
    let successes = Arc::new(AtomicU64::new(0));
    let decider = Arc::new(Mutex::new(decider));

    let transport = ProgrammableTransport {
        attempts: Arc::clone(&attempts),
        successes: Arc::clone(&successes),
        decider: Arc::clone(&decider),
    };
    let transport_holder = Arc::new(Mutex::new(Some(transport)));
    let transport_for_factory = Arc::clone(&transport_holder);

    let bridge_failed = Arc::new(AtomicU64::new(0));
    let telemetry = FailureRecorder {
        failed: Arc::clone(&bridge_failed),
    };

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result", &event.data)])
        })
        .telemetry(|t| {
            t.operational(telemetry);
        })
        .bridge("flap", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        });

    let ark = builder.build().expect("build");

    for i in 0..event_count {
        let _ = ark.process(TestEvent::new("sensor.t", &format!("{i}")));
    }

    FlapResult {
        attempts: attempts.load(Ordering::Relaxed),
        successes: successes.load(Ordering::Relaxed),
        bridge_failed_telemetry: bridge_failed.load(Ordering::Relaxed),
    }
}

// ── Variant 1: steady 9 success / 1 failure ────────────

#[test]
fn variant1_steady_nine_one_pattern_over_1000_events() {
    let r = run_flapping(Box::new(|n| n % 10 == 0), 1_000);

    assert_eq!(r.attempts, 1_000, "every event should reach the transport");
    assert_eq!(r.successes, 900, "9-of-10 succeed: expect 900");
    assert_eq!(
        r.bridge_failed_telemetry, 100,
        "1-of-10 fail: expect 100 report_bridge_failed callbacks"
    );
}

// ── Variant 2: bursty (200 ok, then 50 fail, then 250 ok) ──

#[test]
fn variant2_bursty_failure_burst_resumes_after() {
    // Total: 500 events. 1-200 ok, 201-250 fail, 251-500 ok.
    let r = run_flapping(Box::new(|n| (201..=250).contains(&n)), 500);

    assert_eq!(r.attempts, 500);
    assert_eq!(r.successes, 450, "200 + 250 = 450 successful");
    assert_eq!(r.bridge_failed_telemetry, 50, "events 201-250 all fail");
}

// ── Variant 3: recovery (fail through 500, then 500 ok) ──

#[test]
fn variant3_recovery_after_500_failures() {
    let r = run_flapping(Box::new(|n| n <= 500), 1_000);

    assert_eq!(r.attempts, 1_000);
    assert_eq!(r.successes, 500, "events 501-1000 succeed");
    assert_eq!(
        r.bridge_failed_telemetry, 500,
        "events 1-500 all fail; the substrate must NOT 'mark the bridge dead' \
         after a streak of failures"
    );
}
