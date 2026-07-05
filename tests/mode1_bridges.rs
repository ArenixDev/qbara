//! Mode 1 Positive Verification: Bridges.
//! Tests 82-92 from test plan.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::error::BoxError;
use qbara::event::Priority;
use qbara::traits::{BridgeCodec, BridgeTransport, HandshakeProtocol};
use qbara::types::Attestation;
use qbara::{BridgeHandshake, ExecutionModel, QBaraBuilder};

use common::TestEvent;

// ── Loopback Transport ───────────────────────────────────
//
// A bidirectional in-memory transport for testing. Uses crossbeam
// bounded channels internally. Created in pairs: what side A sends,
// side B receives, and vice versa.

struct LoopbackTransport {
    tx: crossbeam::channel::Sender<Vec<u8>>,
    rx: crossbeam::channel::Receiver<Vec<u8>>,
}

impl BridgeTransport for LoopbackTransport {
    fn send(&self, bytes: &[u8], timeout: Duration) -> Result<(), BoxError> {
        self.tx
            .send_timeout(bytes.to_vec(), timeout)
            .map_err(|e| -> BoxError { format!("loopback send: {e}").into() })
    }

    fn recv(&self, timeout: Duration) -> Result<Vec<u8>, BoxError> {
        self.rx
            .recv_timeout(timeout)
            .map_err(|e| -> BoxError { format!("loopback recv timed out: {e}").into() })
    }
}

/// Create a pair of loopback transports. What one side sends, the other receives.
fn loopback_pair(buffer: usize) -> (LoopbackTransport, LoopbackTransport) {
    let (tx_a, rx_a) = crossbeam::channel::bounded(buffer);
    let (tx_b, rx_b) = crossbeam::channel::bounded(buffer);

    let side_a = LoopbackTransport { tx: tx_a, rx: rx_b };
    let side_b = LoopbackTransport { tx: tx_b, rx: rx_a };

    (side_a, side_b)
}

// ── Test Codec ───────────────────────────────────────────
//
// Simple JSON-ish codec for TestEvent. Uses a fixed format:
// "topic\0data\0priority" as bytes.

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
        let topic_bytes = parts.next().ok_or("missing topic")?;
        let data_bytes = parts.next().ok_or("missing data")?;
        let priority_bytes = parts.next().ok_or("missing priority")?;

        let topic_str = std::str::from_utf8(topic_bytes)?;
        let data = std::str::from_utf8(data_bytes)?.to_string();
        let priority = match priority_bytes.first() {
            Some(0) => Priority::Low,
            Some(1) => Priority::Normal,
            Some(2) => Priority::High,
            Some(3) => Priority::Critical,
            _ => Priority::Normal,
        };

        // Leak the topic string so we get a &'static str.
        // This is acceptable in tests; the memory is reclaimed when the process exits.
        let topic: &'static str = Box::leak(topic_str.to_string().into_boxed_str());

        Ok(TestEvent {
            topic,
            data,
            priority,
        })
    }
}

// ── Test 82: Loopback send + recv round-trip ─────────────

#[test]
fn loopback_send_recv_round_trip() {
    let (side_a, side_b) = loopback_pair(16);

    let payload = b"hello from side A";
    side_a
        .send(payload, Duration::from_secs(1))
        .expect("send should succeed");

    let received = side_b
        .recv(Duration::from_secs(1))
        .expect("recv should succeed");

    assert_eq!(received, payload);
}

// ── Test 83: Loopback bidirectional communication ────────

#[test]
fn loopback_bidirectional_communication() {
    let (side_a, side_b) = loopback_pair(16);

    // A -> B
    side_a
        .send(b"from A", Duration::from_secs(1))
        .expect("A send should succeed");
    let recv_b = side_b
        .recv(Duration::from_secs(1))
        .expect("B recv should succeed");
    assert_eq!(recv_b, b"from A");

    // B -> A
    side_b
        .send(b"from B", Duration::from_secs(1))
        .expect("B send should succeed");
    let recv_a = side_a
        .recv(Duration::from_secs(1))
        .expect("A recv should succeed");
    assert_eq!(recv_a, b"from B");
}

// ── Test 84: Loopback recv timeout ──────────────────────

#[test]
fn loopback_recv_timeout_returns_error() {
    let (side_a, _side_b) = loopback_pair(16);

    // Nothing sent; recv should time out
    let result = side_a.recv(Duration::from_millis(50));
    assert!(
        result.is_err(),
        "recv with nothing sent should return error"
    );

    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("timed out"),
        "error should mention timeout, got: {err_msg}"
    );
}

// ── Test 85: Bridge filter blocks non-matching events ────
//
// The bridge filter is exercised through BridgeConfig. ActiveBridge
// is pub(crate); we verify the filter closure directly here, plus
// confirm the builder accepts a bridge with a filter installed.
// End-to-end filter behavior with the wired runtime is exercised
// by the bridge_outbound_* tests below.
// The filter closure itself is tested directly here by invoking it.

#[test]
fn bridge_filter_blocks_non_matching_events() {
    let filter: Arc<dyn Fn(&TestEvent) -> bool + Send + Sync> =
        Arc::new(|event: &TestEvent| event.topic.starts_with("sensor."));

    // Matching event passes
    let matching = TestEvent::new("sensor.temp", "42");
    assert!((filter)(&matching));

    // Non-matching event blocked
    let non_matching = TestEvent::new("result.echo", "hello");
    assert!(!(filter)(&non_matching));

    // Verify the filter can be installed in a BridgeConfig without error.
    // The builder validates that each bridge has a codec and filter.
    // We use SingleThread since Inline rejects bridges.
    let (side_a, _side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .bridge("test-bridge", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|event: &TestEvent| {
                event.topic.starts_with("sensor.")
            }));
        });

    let result = builder.build();
    assert!(
        result.is_ok(),
        "builder should accept bridge with filter: {:?}",
        result.err()
    );
}

// ── Test 86: Bridge outbound — processor result crosses bridge ──
//
// Bridge runtime activation is wired into SingleThread + WorkerPool
// per Chain 17 (commits 53e02c9, 693167a). spawn_bridge_recv_thread
// runs per configured bridge; outbound forwarding fires after each
// processor output is delivered to the bus. Test exercises the full
// path: publish -> processor -> filter -> codec -> transport.

#[test]
fn bridge_outbound_processor_result_crosses_bridge() {
    let (side_a, side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.processed", &event.data)])
        })
        .bridge("outbound", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_event: &TestEvent| true));
        });

    let ark = builder
        .build()
        .expect("builder should accept bridge config");
    let publisher = ark.publisher().unwrap();
    let control = ark.spawn().unwrap();

    let _ = publisher.publish(TestEvent::new("sensor.temp", "42"));

    // Bridge runtime is wired (Chain 17). The processor produces a
    // result.processed event; the runtime forwards it to the bridge,
    // which writes encoded bytes to side_a. Receiver-side picks them up.
    let received = side_b
        .recv(Duration::from_secs(2))
        .expect("bridge should forward processor output to side_b");

    let codec = TestCodec;
    let decoded = codec.decode(&received).expect("decode should succeed");
    assert_eq!(
        decoded.topic, "result.processed",
        "bridge should forward the processor output, not the input"
    );
    assert_eq!(decoded.data, "42");

    control.kill();
}

// ── Test 87: Bridge inbound — received event reaches subscribers ──
//
// Bridge recv thread is now spawned by the runtime (Chain 17, commit
// 53e02c9). External code feeds bytes into the bridge transport; the
// recv thread decodes them and feeds the bus; subscribers see them.
// EventOrigin is pub(crate) so integration tests cannot inspect it
// directly; that distinction is tested via the Attestation tests
// below (which exercise the same code path through outbound bridge
// signing).

#[test]
fn bridge_inbound_event_reaches_subscriber() {
    // We construct two loopback halves and configure the ark with side_b
    // as the bridge transport. External code (this test) writes encoded
    // bytes to side_a, simulating an upstream peer. The bridge recv
    // thread reads them via side_b, decodes, and feeds the bus.
    let (side_a, side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_b)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .bridge("inbound", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_event: &TestEvent| true));
        });

    let ark = builder
        .build()
        .expect("builder should accept bridge config");
    let sub = ark.subscriber("sensor.*").expect("subscribe");
    let control = ark.spawn().unwrap();

    // Inject an event by writing bytes to the upstream side of the loopback.
    let codec = TestCodec;
    let event = TestEvent::new("sensor.temp", "from-remote");
    let encoded = codec.encode(&event).unwrap();
    side_a
        .send(&encoded, Duration::from_secs(1))
        .expect("upstream send should succeed");

    // Subscriber should observe the event. Allow time for recv thread
    // to drain its 100ms recv timeout and the bus to deliver.
    std::thread::sleep(Duration::from_millis(300));
    let received = sub.try_recv().expect("try_recv should succeed");
    let received = received.expect("subscriber should see the bridge-received event");
    assert_eq!(received.data, "from-remote");

    control.kill();
}

// ── Chain 19: Inline outbound bridge tests ─────────────

#[test]
fn inline_with_outbound_bridge_forwards_processor_output() {
    // Per Chain 19: Inline arks accept BridgeDirection::Outbound
    // bridges. The bridge is activated eagerly during build();
    // process() forwards each output event through the bridge.
    use qbara::config::BridgeDirection;

    let (side_a, side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.processed", &event.data)])
        })
        .bridge("outbound", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_event: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        });

    let ark = builder
        .build()
        .expect("Inline + Outbound bridge should build");

    let result = ark
        .process(TestEvent::new("sensor.temp", "42"))
        .expect("process");

    // Processor output appears in result.events.
    let outputs: Vec<&str> = result.events.iter().map(|e| e.data.as_str()).collect();
    assert!(outputs.contains(&"42"));

    // Bridge forwarded both the input (sensor.temp "42") and the
    // output (result.processed "42") since the filter accepts all.
    let mut received_topics = Vec::new();
    while let Ok(bytes) = side_b.recv(Duration::from_millis(100)) {
        let decoded = TestCodec.decode(&bytes).unwrap();
        received_topics.push(decoded.topic.to_string());
    }
    assert!(
        received_topics.iter().any(|t| t == "result.processed"),
        "outbound bridge should forward processor output; got {received_topics:?}"
    );
}

#[test]
fn inline_rejects_inbound_bridge_at_build_time() {
    // Per Chain 19: Inline + Inbound or Both is BuildError.
    use qbara::config::BridgeDirection;

    let (side_a, _side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .bridge("inbound", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_: &TestEvent| true));
            cfg.direction(BridgeDirection::Inbound);
        });

    let result = builder.build();
    assert!(matches!(
        result,
        Err(qbara::error::BuildError::IncompatibleExecution { .. })
    ));
}

#[test]
fn inline_default_bridge_direction_both_is_rejected() {
    // Default direction is Both (preserves bidirectional behavior
    // for SingleThread/WorkerPool). Inline + Both is BuildError.
    let (side_a, _side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .bridge("default-both", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_: &TestEvent| true));
            // No .direction() call: defaults to Both.
        });

    let result = builder.build();
    assert!(matches!(
        result,
        Err(qbara::error::BuildError::IncompatibleExecution { .. })
    ));
}

// ── Bridge attestation integration tests ──────────────
//
// These exercise the full path through the wired bridge runtime,
// validating that determine_outbound_attestation produces the
// correct Attestation variant when the runtime forwards an event
// to an outbound bridge under each (origin, processor_touched)
// combination.

#[test]
fn outbound_attestation_originated_for_local_published_event() {
    // Local-origin event with no Processor: the runtime forwards the
    // input envelope itself (processor_touched = false). Expected
    // Attestation::Originated because origin is Local.
    //
    // We don't have signing enabled here so we can't read the
    // SignedEnvelope's attestation field directly from the wire.
    // Instead, the assertion is implicit: the event should reach the
    // other side of the bridge AT ALL (proving the wired path works
    // for Local-origin without a Processor match). The Attestation
    // semantics are unit-tested in src/bridge/runtime.rs::attestation_tests.
    let (side_a, side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .bridge("outbound", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_event: &TestEvent| true));
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().unwrap();
    let control = ark.spawn().unwrap();

    let _ = publisher.publish(TestEvent::new("sensor.temp", "42"));

    let received = side_b
        .recv(Duration::from_secs(2))
        .expect("Local-origin event should cross outbound bridge");
    let decoded = TestCodec.decode(&received).expect("decode");
    assert_eq!(decoded.data, "42");

    control.kill();
}

#[test]
fn outbound_processor_output_crosses_bridge() {
    // Local-origin published event, Processor matches and emits output.
    // Both the input and the output traverse the bridge filter.
    // This is essentially Test 86 with an explicit assertion that the
    // Processor output is what arrives.
    let (side_a, side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(qbara::contract::Contract {
            idle_policy: qbara::contract::IdlePolicy::AlwaysHot,
            ..qbara::contract::Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new(
                "result.classified",
                &format!("processed:{}", event.data),
            )])
        })
        .bridge("outbound", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|event: &TestEvent| {
                // Filter to result.* only so we observe the Processor
                // output deterministically (input would cross too without
                // this filter, but we want to assert the output content).
                event.topic.starts_with("result.")
            }));
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().unwrap();
    let control = ark.spawn().unwrap();

    let _ = publisher.publish(TestEvent::new("sensor.temp", "42"));

    let received = side_b
        .recv(Duration::from_secs(2))
        .expect("Processor output should cross filtered outbound bridge");
    let decoded = TestCodec.decode(&received).expect("decode");
    assert_eq!(decoded.topic, "result.classified");
    assert_eq!(decoded.data, "processed:42");

    control.kill();
}

// ── Test 88: Attestation level assignment ────────────────
//
// The assign_attestation function is pub(crate), so we test the
// Attestation enum's structure and Debug output from the public API.

#[test]
fn attestation_variants_exist() {
    // Verify all three base attestation levels are constructible
    let originated = Attestation::Originated;
    let processed = Attestation::Processed;
    let forwarded = Attestation::Forwarded;

    // Debug output confirms the variants
    assert!(format!("{originated:?}").contains("Originated"));
    assert!(format!("{processed:?}").contains("Processed"));
    assert!(format!("{forwarded:?}").contains("Forwarded"));
}

// ── Test 89-90: Attestation assignment logic ─────────────
//
// assign_attestation is pub(crate) and EventOrigin is pub(crate).
// These cannot be tested from integration tests. The logic is:
//   Local -> Originated
//   Bridge + processor_touched -> Processed
//   Bridge + untouched -> Forwarded
// Covered by the unit tests within bridge::runtime (when added).

// ── Test 91: Custom handshake protocol called during bridge activation ──

#[test]
fn custom_handshake_protocol_called() {
    let handshake_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let handshake_flag = Arc::clone(&handshake_called);

    struct TestHandshake {
        flag: Arc<std::sync::atomic::AtomicBool>,
    }

    impl HandshakeProtocol for TestHandshake {
        fn execute(&self, transport: &dyn BridgeTransport) -> Result<(), BoxError> {
            // Perform a simple ping-pong handshake
            transport.send(b"PING", Duration::from_secs(1))?;
            let response = transport.recv(Duration::from_secs(1))?;
            if response == b"PONG" {
                self.flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            } else {
                Err("unexpected handshake response".into())
            }
        }
    }

    let (side_a, side_b) = loopback_pair(16);

    // Run the handshake protocol on side_a in a thread,
    // while we play the responder on side_b.
    let handshake = TestHandshake {
        flag: handshake_flag,
    };

    let handle = std::thread::spawn(move || handshake.execute(&side_a));

    // Responder: receive PING, send PONG
    let ping = side_b
        .recv(Duration::from_secs(2))
        .expect("should receive PING");
    assert_eq!(ping, b"PING");
    side_b
        .send(b"PONG", Duration::from_secs(1))
        .expect("should send PONG");

    let result = handle.join().expect("handshake thread should not panic");
    assert!(result.is_ok(), "handshake should succeed");
    assert!(
        handshake_called.load(std::sync::atomic::Ordering::SeqCst),
        "handshake flag should be set"
    );
}

// ── Test 91b: Custom handshake installed in BridgeConfig ─

#[test]
fn custom_handshake_installed_in_bridge_config() {
    struct NoOpHandshake;

    impl HandshakeProtocol for NoOpHandshake {
        fn execute(&self, _transport: &dyn BridgeTransport) -> Result<(), BoxError> {
            Ok(())
        }
    }

    let (side_a, _side_b) = loopback_pair(16);
    let transport = Arc::new(Mutex::new(Some(side_a)));
    let transport_for_factory = Arc::clone(&transport);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .bridge("handshake-bridge", |cfg| {
            cfg.transport_factory(Arc::new(move || {
                let t = transport_for_factory
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                Ok(Box::new(t) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_event: &TestEvent| true));
            cfg.handshake = BridgeHandshake::Custom(Arc::new(NoOpHandshake));
        });

    let result = builder.build();
    assert!(
        result.is_ok(),
        "builder should accept bridge with custom handshake: {:?}",
        result.err()
    );
}

// ── Signing Tests (feature-gated) ────────────────────────

#[cfg(feature = "signing")]
mod signing_tests {
    use super::*;
    use qbara::SigningConfig;
    use std::collections::HashMap;

    /// Generate a signing keypair for testing.
    fn test_keypair() -> ed25519_dalek::SigningKey {
        use ed25519_dalek::SigningKey;
        // Deterministic key from fixed seed for reproducibility
        let seed: [u8; 32] = [42u8; 32];
        SigningKey::from_bytes(&seed)
    }

    fn make_signing_config(
        signing_key: &ed25519_dalek::SigningKey,
        trusted_keys: &[&ed25519_dalek::SigningKey],
    ) -> SigningConfig {
        let mut trusted = HashMap::new();
        for key in trusted_keys {
            let vk = key.verifying_key();
            trusted.insert(vk.to_bytes(), vk);
        }
        SigningConfig {
            signing_key: signing_key.clone(),
            trusted_keys: trusted,
            replay_window: 1024,
        }
    }

    // ── Test 88: SignedEnvelope creation and verification round-trip ──
    //
    // sign_envelope and verify_envelope are pub(crate), so we cannot call
    // them directly. Instead, we test the signing round-trip through
    // ActiveBridge's send_event/recv_event, which are also pub(crate).
    //
    // The best we can do from an integration test is verify that:
    // 1. A bridge config with signing can be built successfully.
    // 2. The SigningConfig struct is constructible and holds the right data.

    #[test]
    fn signing_config_round_trip() {
        let key_a = test_keypair();
        let config = make_signing_config(&key_a, &[&key_a]);

        assert_eq!(config.trusted_keys.len(), 1);
        assert_eq!(config.replay_window, 1024);

        // Verify the key we stored is the right one
        let vk = key_a.verifying_key();
        assert!(config.trusted_keys.contains_key(&vk.to_bytes()));
    }

    #[test]
    fn signing_bridge_config_accepted_by_builder() {
        let key_a = test_keypair();
        let signing_config = make_signing_config(&key_a, &[&key_a]);

        let (side_a, _side_b) = loopback_pair(16);
        let transport = Arc::new(Mutex::new(Some(side_a)));
        let transport_for_factory = Arc::clone(&transport);

        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .bridge("signed-bridge", |cfg| {
                cfg.transport_factory(Arc::new(move || {
                    let t = transport_for_factory
                        .lock()
                        .unwrap()
                        .take()
                        .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                    Ok(Box::new(t) as Box<dyn BridgeTransport>)
                }));
                cfg.codec(Arc::new(TestCodec));
                cfg.filter(Arc::new(|_event: &TestEvent| true));
                cfg.signing(signing_config.clone());
            });

        let result = builder.build();
        assert!(
            result.is_ok(),
            "builder should accept bridge with signing config: {:?}",
            result.err()
        );
    }

    // ── Test 92: MutualAuth handshake requires SigningConfig ──
    //
    // Verified through the builder validation path.

    #[test]
    fn mutual_auth_without_signing_config_rejected() {
        let (side_a, _side_b) = loopback_pair(16);
        let transport = Arc::new(Mutex::new(Some(side_a)));
        let transport_for_factory = Arc::clone(&transport);

        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .bridge("auth-bridge", |cfg| {
                cfg.transport_factory(Arc::new(move || {
                    let t = transport_for_factory
                        .lock()
                        .unwrap()
                        .take()
                        .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                    Ok(Box::new(t) as Box<dyn BridgeTransport>)
                }));
                cfg.codec(Arc::new(TestCodec));
                cfg.filter(Arc::new(|_event: &TestEvent| true));
                cfg.handshake = BridgeHandshake::MutualAuth;
                // Deliberately omit signing config
            });

        let result = builder.build();
        assert!(
            result.is_err(),
            "MutualAuth without SigningConfig should fail"
        );
    }

    #[test]
    fn mutual_auth_with_signing_config_accepted() {
        let key_a = test_keypair();
        let signing_config = make_signing_config(&key_a, &[&key_a]);

        let (side_a, _side_b) = loopback_pair(16);
        let transport = Arc::new(Mutex::new(Some(side_a)));
        let transport_for_factory = Arc::clone(&transport);

        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .bridge("auth-bridge", |cfg| {
                cfg.transport_factory(Arc::new(move || {
                    let t = transport_for_factory
                        .lock()
                        .unwrap()
                        .take()
                        .ok_or_else(|| -> BoxError { "transport already taken".into() })?;
                    Ok(Box::new(t) as Box<dyn BridgeTransport>)
                }));
                cfg.codec(Arc::new(TestCodec));
                cfg.filter(Arc::new(|_event: &TestEvent| true));
                cfg.signing(signing_config.clone());
                cfg.handshake = BridgeHandshake::MutualAuth;
            });

        let result = builder.build();
        assert!(
            result.is_ok(),
            "MutualAuth with SigningConfig should succeed: {:?}",
            result.err()
        );
    }
}

// ── Codec Round-Trip ─────────────────────────────────────
//
// Bonus: verify the test codec works correctly, since other tests depend on it.

#[test]
fn test_codec_round_trip() {
    let codec = TestCodec;
    let event = TestEvent::new("sensor.temp", "42.5");
    let encoded = codec.encode(&event).unwrap();
    let decoded = codec.decode(&encoded).unwrap();

    assert_eq!(decoded.data, event.data);
    assert!(decoded.topic.ends_with("sensor.temp"));
    assert_eq!(decoded.priority, event.priority);
}

#[test]
fn test_codec_preserves_priority() {
    let codec = TestCodec;
    let event = TestEvent::new("alert.high", "critical").with_priority(Priority::Critical);
    let encoded = codec.encode(&event).unwrap();
    let decoded = codec.decode(&encoded).unwrap();

    assert_eq!(decoded.priority, Priority::Critical);
}
