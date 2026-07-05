//! Experiment 004 / M2-E: Inline + Inbound smuggling — multi-bridge.
//!
//! Variants 1 and 2 (single explicit Inbound, default Both) are
//! already covered by `mode1_bridges.rs::inline_rejects_inbound_*`
//! and `inline_default_bridge_direction_both_is_rejected`. This
//! file covers the variant the mode1 file doesn't:
//!
//! Variant 3: multi-bridge mixed legal+illegal. The builder must
//! report the illegal one and abort, and the legal Outbound bridge
//! must NOT have been activated (no transport_factory call).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::config::BridgeDirection;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::traits::{BridgeCodec, BridgeTransport};
use qbara::{ExecutionModel, QBaraBuilder};

mod common;
use common::TestEvent;

// Counts every transport_factory invocation. We assert the legal
// outbound bridge's factory was NOT called when build() rejected
// because of the illegal inbound bridge.
struct CountingFactory {
    invocation_count: Arc<AtomicU64>,
}

struct EmptyTransport;
impl BridgeTransport for EmptyTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        Ok(())
    }
    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        Err("would block".into())
    }
}

struct TestCodec;
impl BridgeCodec<TestEvent> for TestCodec {
    fn encode(&self, _event: &TestEvent) -> Result<Vec<u8>, BoxError> {
        Ok(vec![])
    }
    fn decode(&self, _bytes: &[u8]) -> Result<TestEvent, BoxError> {
        Ok(TestEvent::new("dummy", "dummy"))
    }
}

#[test]
fn variant3_multi_bridge_legal_plus_illegal_aborts_without_activating_legal() {
    let outbound_factory_calls = Arc::new(AtomicU64::new(0));
    let inbound_factory_calls = Arc::new(AtomicU64::new(0));

    let outbound_calls_clone = Arc::clone(&outbound_factory_calls);
    let inbound_calls_clone = Arc::clone(&inbound_factory_calls);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        // Legal: Outbound bridge.
        .bridge("legal-outbound", move |cfg| {
            let calls = Arc::clone(&outbound_calls_clone);
            cfg.transport_factory(Arc::new(move || {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(EmptyTransport) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        })
        // Illegal: Inbound bridge (Inline mode rejects Inbound).
        .bridge("illegal-inbound", move |cfg| {
            let calls = Arc::clone(&inbound_calls_clone);
            cfg.transport_factory(Arc::new(move || {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(EmptyTransport) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Inbound);
        });

    let result = builder.build();

    // Builder rejects the illegal one.
    let err_kind = match &result {
        Ok(_) => "Ok(<built>)".to_string(),
        Err(e) => format!("{e:?}"),
    };
    assert!(
        matches!(
            result,
            Err(qbara::error::BuildError::IncompatibleExecution { .. })
        ),
        "build() must reject Inline + Inbound; got {err_kind}"
    );

    // Critical: NEITHER factory should have been invoked. Inline +
    // Outbound activates eagerly during build() per Chain 19, but the
    // builder must check incompatibility BEFORE activating any bridge.
    // Otherwise an Inline ark with one good and one bad bridge would
    // open a transport (potentially blocking, potentially leaking
    // resources) before realizing the build is invalid.
    assert_eq!(
        outbound_factory_calls.load(Ordering::Relaxed),
        0,
        "legal Outbound bridge factory must NOT be called when a sibling Inbound is rejected"
    );
    assert_eq!(
        inbound_factory_calls.load(Ordering::Relaxed),
        0,
        "illegal Inbound bridge factory must not be called either"
    );
}

#[test]
fn variant3b_two_outbound_bridges_both_activate_eagerly() {
    // Sanity companion: two LEGAL outbound bridges in Inline mode.
    // Both must activate eagerly. Confirms the absence-of-activation
    // in variant3 is specifically due to the illegal sibling, not a
    // generic "Inline never activates."
    let factory_calls_a = Arc::new(AtomicU64::new(0));
    let factory_calls_b = Arc::new(AtomicU64::new(0));

    let calls_a_clone = Arc::clone(&factory_calls_a);
    let calls_b_clone = Arc::clone(&factory_calls_b);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |_e, _ctx| Ok(vec![]))
        .bridge("out-a", move |cfg| {
            let c = Arc::clone(&calls_a_clone);
            cfg.transport_factory(Arc::new(move || {
                c.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(EmptyTransport) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        })
        .bridge("out-b", move |cfg| {
            let c = Arc::clone(&calls_b_clone);
            cfg.transport_factory(Arc::new(move || {
                c.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(EmptyTransport) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(TestCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        });

    let _ark = builder.build().expect("two outbound bridges build OK");
    assert_eq!(factory_calls_a.load(Ordering::Relaxed), 1);
    assert_eq!(factory_calls_b.load(Ordering::Relaxed), 1);
}
// Hold a reference to Mutex<()> so `use std::sync::Mutex` isn't unused.
#[allow(dead_code)]
fn _unused_anchor() -> Option<Mutex<()>> {
    None
}
