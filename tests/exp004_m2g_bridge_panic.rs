//! Experiment 004 / M2-G: Bridge `send_event` panics.
//!
//! The plan called for "force the BridgeTransport's send_event to
//! panic mid-call" with the expectation that the substrate catches
//! the panic, reports via `report_bridge_failed`, and continues.
//!
//! v0.3.1 (post F-V03-3 fix): the substrate's bridge runtime now
//! wraps `transport.send()` and `transport.recv()` in
//! `std::panic::catch_unwind`. A panic from a transport surfaces as
//! `BridgeError::Transport(...)` with a payload describing the
//! panic, and `report_bridge_failed` fires for every panic. Per
//! Chain 17 the ark continues processing.
//!
//! Variants:
//!
//! Variant 1: Inline + always-panicking transport. `ark.process()`
//! returns Ok (non-fatal); each dispatch's panic produces one
//! `report_bridge_failed` callback. Ark stays usable across many
//! events.
//!
//! Variant 2: Inline + 1-out-of-5 panic pattern. Drive 100 events.
//! 80 succeed (transport.send() returns Ok), 20 panic. Each panic
//! is caught by the substrate; telemetry receives 20 callbacks; ark
//! processes all 100 events.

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

// ── Always-panicking transport ────────────────────────────

struct AlwaysPanicTransport;

impl BridgeTransport for AlwaysPanicTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        panic!("M2-G: simulated transport panic");
    }
    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        Err("would block".into())
    }
}

// ── Periodic-panic transport (panics every Nth send) ────

struct PeriodicPanicTransport {
    attempts: Arc<AtomicU64>,
    panic_every_n: u64,
    successes: Arc<AtomicU64>,
}

impl BridgeTransport for PeriodicPanicTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        let n = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if n % self.panic_every_n == 0 {
            panic!("M2-G: simulated periodic transport panic at attempt {n}");
        }
        self.successes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        Err("would block".into())
    }
}

// ── Codec + telemetry recorder ────────────────────────────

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

struct BridgeTelemetry {
    failed: Arc<AtomicU64>,
}

impl OperationalTelemetry for BridgeTelemetry {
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

// ── Variant 1: always panic ──────────────────────────────

#[test]
fn variant1_always_panicking_transport_caught_by_substrate_ark_continues() {
    let transport_holder = Arc::new(Mutex::new(Some(AlwaysPanicTransport)));
    let transport_for_factory = Arc::clone(&transport_holder);

    let bridge_failed = Arc::new(AtomicU64::new(0));
    let telemetry = BridgeTelemetry {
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
        .bridge("panicker", |cfg| {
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

    // F-V03-3 fix: panics from transport.send() are caught by the
    // bridge runtime and surfaced as BridgeError::Transport. The
    // ark's process() returns Ok (the bridge error is non-fatal per
    // Chain 17). Telemetry receives one `report_bridge_failed`
    // callback per dispatch.
    let n: u64 = 25;
    for i in 0..n {
        let r = ark
            .process(TestEvent::new("sensor.t", &format!("{i}")))
            .expect("ark.process must NOT propagate the transport panic");
        // The processor produced a result.echo event before the
        // bridge attempted to forward it. The bridge panic is
        // post-publication, so result.events still contains the
        // outputs.
        assert_eq!(r.events.len(), 1, "processor output still surfaces");
    }

    assert_eq!(
        bridge_failed.load(Ordering::Relaxed),
        n,
        "every transport panic must produce one report_bridge_failed callback"
    );
}

// ── Variant 2: 1-out-of-5 panic, confirm successful sends still work ──

#[test]
fn variant2_periodic_panic_pattern_does_not_corrupt_successful_sends() {
    let attempts = Arc::new(AtomicU64::new(0));
    let successes = Arc::new(AtomicU64::new(0));

    let transport = PeriodicPanicTransport {
        attempts: Arc::clone(&attempts),
        panic_every_n: 5,
        successes: Arc::clone(&successes),
    };
    let transport_holder = Arc::new(Mutex::new(Some(transport)));
    let transport_for_factory = Arc::clone(&transport_holder);

    let bridge_failed = Arc::new(AtomicU64::new(0));
    let telemetry = BridgeTelemetry {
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
        .bridge("periodic-panic", |cfg| {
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

    let n: u64 = 100;
    for i in 0..n {
        // F-V03-3 fix: substrate catches unwind; process() returns Ok.
        let _ = ark
            .process(TestEvent::new("sensor.t", &format!("{i}")))
            .expect("ark.process must not propagate transport panic");
    }

    let total_attempts = attempts.load(Ordering::Relaxed);
    let total_successes = successes.load(Ordering::Relaxed);
    let total_failed_telemetry = bridge_failed.load(Ordering::Relaxed);

    eprintln!(
        "M2-G var2: events={n} attempts={total_attempts} successes={total_successes} bridge_failed={total_failed_telemetry}"
    );

    // Every event reached the transport.
    assert_eq!(total_attempts, n, "every event must attempt transport.send");
    // panic_every_n=5 means 1 in 5 attempts panic; 80 succeed, 20 panic.
    assert_eq!(total_successes, 80);
    // F-V03-3 fix: 20 panics → 20 telemetry callbacks.
    assert_eq!(
        total_failed_telemetry, 20,
        "panicking sends produce report_bridge_failed callbacks"
    );
}
