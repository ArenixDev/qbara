//! Experiment 004 / M1-A: Bridge runtime ramp 1K → 100K events.
//!
//! Drives an event ramp through all three execution models with an
//! outbound bridge attached, capturing per-ramp the bridge send count,
//! processing latency, and telemetry callback counts. Confirms Chain
//! 17 (bridge runtime activation) under realistic load.
//!
//! 12 sub-tests total: 3 execution models × 4 ramp levels.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use qbara::config::BridgeDirection;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::event::Priority;
use qbara::traits::{BridgeCodec, BridgeTransport, OperationalTelemetry};
use qbara::{ExecutionModel, QBaraBuilder};

use common::TestEvent;

// ── A counting bridge transport ─────────────────────────────
//
// Counts every send call. Drains payloads to /dev/null. Used to
// measure how many events actually reach the bridge transport from
// the ark.

struct CountingTransport {
    sent_count: Arc<AtomicU64>,
}

impl BridgeTransport for CountingTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        self.sent_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        // For Both-direction bridges the runtime spawns a recv thread.
        // Always-block-until-shutdown semantics: return a benign timeout
        // so the recv thread loops without producing events.
        std::thread::sleep(Duration::from_millis(50));
        Err("would block".into())
    }
}

// ── Test codec ─────────────────────────────────────────────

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
    fn decode(&self, bytes: &[u8]) -> Result<TestEvent, BoxError> {
        let mut parts = bytes.splitn(3, |b| *b == 0);
        let topic_bytes = parts.next().ok_or("topic")?;
        let data_bytes = parts.next().ok_or("data")?;
        let topic_str = std::str::from_utf8(topic_bytes)?;
        let data = std::str::from_utf8(data_bytes)?.to_string();
        let topic: &'static str = Box::leak(topic_str.to_string().into_boxed_str());
        Ok(TestEvent {
            topic,
            data,
            priority: Priority::Normal,
        })
    }
}

// ── Telemetry recorder ─────────────────────────────────────

struct CountingTelemetry {
    event_count: Arc<AtomicU64>,
    event_dropped: Arc<AtomicU64>,
    bridge_sent: Arc<AtomicU64>,
    bridge_failed: Arc<AtomicU64>,
}

impl OperationalTelemetry for CountingTelemetry {
    fn report_event_count(&self, _topic: &str, count: u64) {
        self.event_count.fetch_add(count, Ordering::Relaxed);
    }
    fn report_event_dropped(&self, _topic: &str, count: u64) {
        self.event_dropped.fetch_add(count, Ordering::Relaxed);
    }
    fn report_memory_usage(&self, _bytes: u64) {}
    fn report_store_size(&self, _bytes: u64) {}
    fn report_graph_nodes(&self, _count: usize) {}
    fn report_query_latency(&self, _query_type: &str, _duration: Duration) {}
    fn report_bridge_sent(&self, _bridge: &str, count: u64) {
        self.bridge_sent.fetch_add(count, Ordering::Relaxed);
    }
    fn report_bridge_failed(&self, _bridge: &str, count: u64) {
        self.bridge_failed.fetch_add(count, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct RampResult {
    events_published_telemetry: u64,
    bridge_sent_count: u64,
    bridge_failed_count: u64,
    transport_send_count: u64,
    publisher_enqueued: u64,
    publisher_dropped: u64,
    elapsed_ms: u128,
}

impl RampResult {
    /// Inline mode: every process() is synchronous and fires telemetry.
    fn assert_inline_clean(&self, expected_events: u64) {
        assert_eq!(
            self.events_published_telemetry, expected_events,
            "Inline: expected exactly {expected_events} event_count callbacks, got {}",
            self.events_published_telemetry
        );
        assert_eq!(
            self.bridge_failed_count, 0,
            "Inline: no bridge failures expected, got {}",
            self.bridge_failed_count
        );
        // Inline forwards every processor output to outbound bridges.
        // Our processor produces 1 output per input, so transport
        // sees exactly expected_events sends.
        assert_eq!(
            self.transport_send_count, expected_events,
            "Inline: expected exactly {expected_events} transport sends, got {}",
            self.transport_send_count
        );
    }

    /// Threaded mode: publisher returns Enqueued/Dropped because the
    /// inbound channel has bounded backpressure. We assert that:
    /// (a) every Enqueued event eventually reaches the transport,
    /// (b) bridge_failed == 0,
    /// (c) Enqueued + Dropped == driven count,
    /// (d) telemetry fires once per Enqueued (v0.3.1 forge fix).
    fn assert_threaded_clean(&self, driven_events: u64) {
        assert_eq!(
            self.publisher_enqueued + self.publisher_dropped,
            driven_events,
            "threaded: every publish call must return Enqueued or Dropped"
        );
        assert_eq!(
            self.bridge_failed_count, 0,
            "threaded: no bridge failures expected, got {}",
            self.bridge_failed_count
        );
        // Every Enqueued event yields one processor output that
        // forwards to the bridge.
        assert!(
            self.transport_send_count >= self.publisher_enqueued,
            "threaded: transport saw {} sends, but {} were enqueued",
            self.transport_send_count,
            self.publisher_enqueued
        );
        // v0.3.1 forge fix: report_event_count fires once per
        // Enqueued publish. Dropped publishes do NOT fire.
        assert_eq!(
            self.events_published_telemetry, self.publisher_enqueued,
            "threaded: report_event_count must equal Enqueued count \
             (got {} telemetry callbacks for {} enqueued)",
            self.events_published_telemetry, self.publisher_enqueued
        );
    }
}

fn run_inline_ramp(event_count: u64) -> RampResult {
    let sent = Arc::new(AtomicU64::new(0));
    let event_count_t = Arc::new(AtomicU64::new(0));
    let event_dropped_t = Arc::new(AtomicU64::new(0));
    let bridge_sent_t = Arc::new(AtomicU64::new(0));
    let bridge_failed_t = Arc::new(AtomicU64::new(0));

    let transport = CountingTransport {
        sent_count: Arc::clone(&sent),
    };
    let transport_holder = Arc::new(Mutex::new(Some(transport)));
    let transport_for_factory = Arc::clone(&transport_holder);

    let telemetry = CountingTelemetry {
        event_count: Arc::clone(&event_count_t),
        event_dropped: Arc::clone(&event_dropped_t),
        bridge_sent: Arc::clone(&bridge_sent_t),
        bridge_failed: Arc::clone(&bridge_failed_t),
    };

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        })
        .telemetry(|t| {
            t.operational(telemetry);
        })
        .bridge("counting-out", |cfg| {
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

    let ark = builder.build().expect("Inline ark with outbound bridge");

    let t0 = Instant::now();
    for i in 0..event_count {
        ark.process(TestEvent::new("sensor.t", &format!("{i}")))
            .expect("process");
    }
    let elapsed = t0.elapsed();

    RampResult {
        events_published_telemetry: event_count_t.load(Ordering::Relaxed),
        bridge_sent_count: bridge_sent_t.load(Ordering::Relaxed),
        bridge_failed_count: bridge_failed_t.load(Ordering::Relaxed),
        transport_send_count: sent.load(Ordering::Relaxed),
        publisher_enqueued: 0,
        publisher_dropped: 0,
        elapsed_ms: elapsed.as_millis(),
    }
}

fn run_threaded_ramp(model: ExecutionModel, event_count: u64) -> RampResult {
    let sent = Arc::new(AtomicU64::new(0));
    let event_count_t = Arc::new(AtomicU64::new(0));
    let event_dropped_t = Arc::new(AtomicU64::new(0));
    let bridge_sent_t = Arc::new(AtomicU64::new(0));
    let bridge_failed_t = Arc::new(AtomicU64::new(0));

    let transport = CountingTransport {
        sent_count: Arc::clone(&sent),
    };
    let transport_holder = Arc::new(Mutex::new(Some(transport)));
    let transport_for_factory = Arc::clone(&transport_holder);

    let telemetry = CountingTelemetry {
        event_count: Arc::clone(&event_count_t),
        event_dropped: Arc::clone(&event_dropped_t),
        bridge_sent: Arc::clone(&bridge_sent_t),
        bridge_failed: Arc::clone(&bridge_failed_t),
    };

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(model)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        })
        .telemetry(|t| {
            t.operational(telemetry);
        })
        .bridge("counting", |cfg| {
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
            cfg.direction(BridgeDirection::Both);
        });

    let ark = builder.build().expect("threaded ark with bridge");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");
    control
        .wait_ready(Duration::from_secs(5))
        .expect("ark ready");

    let t0 = Instant::now();
    let mut enqueued = 0u64;
    let mut dropped = 0u64;
    for i in 0..event_count {
        match publisher.publish(TestEvent::new("sensor.t", &format!("{i}"))) {
            qbara::types::PublishResult::Enqueued => enqueued += 1,
            qbara::types::PublishResult::Dropped => dropped += 1,
        }
        // Mild backpressure relief: yield every 1000 events so the
        // runtime worker has a chance to drain.
        if i % 1000 == 999 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    // Wait for the ark to drain — only the Enqueued events; Dropped
    // never reach the transport.
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline {
        if sent.load(Ordering::Relaxed) >= enqueued {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let elapsed = t0.elapsed();

    control.kill();
    drop(publisher);
    drop(ark);

    RampResult {
        events_published_telemetry: event_count_t.load(Ordering::Relaxed),
        bridge_sent_count: bridge_sent_t.load(Ordering::Relaxed),
        bridge_failed_count: bridge_failed_t.load(Ordering::Relaxed),
        transport_send_count: sent.load(Ordering::Relaxed),
        publisher_enqueued: enqueued,
        publisher_dropped: dropped,
        elapsed_ms: elapsed.as_millis(),
    }
}

// ── Inline + Outbound bridge ─────────────────────────────────

#[test]
fn inline_outbound_1k() {
    let r = run_inline_ramp(1_000);
    eprintln!(
        "inline_outbound 1K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_inline_clean(1_000);
}

#[test]
fn inline_outbound_10k() {
    let r = run_inline_ramp(10_000);
    eprintln!(
        "inline_outbound 10K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_inline_clean(10_000);
}

#[test]
fn inline_outbound_50k() {
    let r = run_inline_ramp(50_000);
    eprintln!(
        "inline_outbound 50K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_inline_clean(50_000);
}

#[test]
fn inline_outbound_100k() {
    let r = run_inline_ramp(100_000);
    eprintln!(
        "inline_outbound 100K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_inline_clean(100_000);
}

// ── SingleThread + Both bridge ───────────────────────────────

#[test]
fn single_thread_both_1k() {
    let r = run_threaded_ramp(ExecutionModel::SingleThread, 1_000);
    eprintln!(
        "single_thread_both 1K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(1_000);
}

#[test]
fn single_thread_both_10k() {
    let r = run_threaded_ramp(ExecutionModel::SingleThread, 10_000);
    eprintln!(
        "single_thread_both 10K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(10_000);
}

#[test]
fn single_thread_both_50k() {
    let r = run_threaded_ramp(ExecutionModel::SingleThread, 50_000);
    eprintln!(
        "single_thread_both 50K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(50_000);
}

#[test]
fn single_thread_both_100k() {
    let r = run_threaded_ramp(ExecutionModel::SingleThread, 100_000);
    eprintln!(
        "single_thread_both 100K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(100_000);
}

// ── WorkerPool + Both bridge ─────────────────────────────────

#[test]
fn worker_pool_both_1k() {
    let r = run_threaded_ramp(ExecutionModel::WorkerPool(4), 1_000);
    eprintln!(
        "worker_pool_both 1K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(1_000);
}

#[test]
fn worker_pool_both_10k() {
    let r = run_threaded_ramp(ExecutionModel::WorkerPool(4), 10_000);
    eprintln!(
        "worker_pool_both 10K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(10_000);
}

#[test]
fn worker_pool_both_50k() {
    let r = run_threaded_ramp(ExecutionModel::WorkerPool(4), 50_000);
    eprintln!(
        "worker_pool_both 50K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(50_000);
}

#[test]
fn worker_pool_both_100k() {
    let r = run_threaded_ramp(ExecutionModel::WorkerPool(4), 100_000);
    eprintln!(
        "worker_pool_both 100K: sent={} latency={}ms",
        r.transport_send_count, r.elapsed_ms
    );
    r.assert_threaded_clean(100_000);
}
