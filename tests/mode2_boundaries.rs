//! Mode 2: Builder boundary validation (negative tests).
//!
//! Each test constructs an invalid configuration and asserts that
//! `QBaraBuilder::build()` returns the expected `BuildError`.

mod common;

use std::sync::Arc;
use std::time::Duration;

use qbara::contract::{Contract, DataResidency, ExfilPolicy, IdlePolicy, SigningRequirement};
use qbara::error::BuildError;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{inline_contract, HashMapPersistenceConfig, MockEncoderConfig, TestEvent};

// ── Helpers ──────────────────────────────────────────────────

struct DummyCodec;

impl qbara::BridgeCodec<TestEvent> for DummyCodec {
    fn encode(&self, event: &TestEvent) -> Result<Vec<u8>, qbara::BoxError> {
        Ok(event.data.as_bytes().to_vec())
    }
    fn decode(&self, bytes: &[u8]) -> Result<TestEvent, qbara::BoxError> {
        Ok(TestEvent::new("decoded", &String::from_utf8_lossy(bytes)))
    }
}

/// Attach a minimal valid bridge (codec + filter) to a builder.
fn add_dummy_bridge(builder: &mut QBaraBuilder<TestEvent>) {
    builder.bridge("test-bridge", |b| {
        b.codec(Arc::new(DummyCodec));
        b.filter(Arc::new(|_: &TestEvent| true));
    });
}

// ── Tests ────────────────────────────────────────────────────

#[test]
fn inline_plus_bridge_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());
    add_dummy_bridge(&mut builder);

    let result = builder.build();
    assert!(result.is_err(), "Inline + bridge should fail to build");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::IncompatibleExecution { .. }),
        "expected IncompatibleExecution, got: {err:?}"
    );
}

#[test]
fn inline_plus_idle_policy_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(60)),
            ..Contract::defaults()
        });

    let result = builder.build();
    assert!(result.is_err(), "Inline + KillAfter should fail to build");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::IncompatibleExecution { .. }),
        "expected IncompatibleExecution for Inline + KillAfter, got: {err:?}"
    );
}

#[test]
fn exfil_nothing_plus_bridge_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            exfil_policy: ExfilPolicy::Nothing,
            ..Contract::defaults()
        });
    add_dummy_bridge(&mut builder);

    let result = builder.build();
    assert!(result.is_err(), "ExfilPolicy::Nothing + bridge should fail");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::IncompatibleBridge { .. }),
        "expected IncompatibleBridge for ExfilPolicy::Nothing + bridge, got: {err:?}"
    );
}

#[test]
fn local_only_plus_bridge_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            data_residency: DataResidency::LocalOnly,
            ..Contract::defaults()
        });
    add_dummy_bridge(&mut builder);

    let result = builder.build();
    assert!(result.is_err(), "LocalOnly + bridge should fail");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::IncompatibleBridge { .. }),
        "expected IncompatibleBridge for DataResidency::LocalOnly + bridge, got: {err:?}"
    );
}

#[test]
fn judgment_without_analysis_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        // Judgment configured, but no .analysis() call
        .judgment(|_j| {});

    let result = builder.build();
    assert!(result.is_err(), "judgment without analysis should fail");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::MissingDependency { ref capability, .. } if capability == "judgment"),
        "expected MissingDependency for judgment without analysis, got: {err:?}"
    );
}

#[test]
fn analysis_without_persistence_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            // No persistence configured
        })
        .analysis(|a| {
            a.similarity_threshold(0.8);
        });

    let result = builder.build();
    assert!(result.is_err(), "analysis without persistence should fail");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::MissingDependency { ref capability, .. } if capability == "analysis"),
        "expected MissingDependency for analysis without persistence, got: {err:?}"
    );
}

#[test]
fn memory_with_no_components_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        // Empty memory config: no encoder, no persistence, no graph
        .memory(|_m| {});

    let result = builder.build();
    assert!(result.is_err(), "empty memory config should fail");
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::MissingDependency { ref capability, .. } if capability == "memory"),
        "expected MissingDependency for empty memory config, got: {err:?}"
    );
}

#[test]
fn signing_custom_without_verifier_rejected() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            seed_signing: SigningRequirement::Custom,
            ..Contract::defaults()
        });
    // No .seed_verifier() call

    let result = builder.build();
    assert!(
        result.is_err(),
        "Custom signing without verifier should fail"
    );
    let err = result.err().unwrap();
    assert!(
        matches!(err, BuildError::MissingDependency { ref capability, .. } if capability == "SigningRequirement::Custom"),
        "expected MissingDependency for Custom signing without verifier, got: {err:?}"
    );
}

// ── WorkerPool(0) rejected ────────────────────────────────

#[test]
fn worker_pool_zero_rejected() {
    let mut builder = QBaraBuilder::<common::TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(0))
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(10)),
            ..Contract::defaults()
        });

    let result = builder.build();
    assert!(result.is_err(), "WorkerPool(0) should be rejected");
    assert!(
        matches!(
            result.err().unwrap(),
            BuildError::IncompatibleExecution { .. }
        ),
        "expected IncompatibleExecution for WorkerPool(0)"
    );
}

// ── BridgeEvent + PageAfter rejected ──────────────────────

#[test]
fn bridge_event_plus_page_after_rejected() {
    use qbara::config::{BridgeConfig, BridgeHandshake};
    use qbara::contract::WakeTrigger;

    let mut builder = QBaraBuilder::<common::TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::PageAfter(Duration::from_secs(60)),
            wake_triggers: vec![WakeTrigger::BridgeEvent],
            ..Contract::defaults()
        });

    // Add a minimal bridge config to trigger the check
    builder.bridge("test-bridge", |b| {
        b.filter(Arc::new(|_: &common::TestEvent| true));
        b.codec(Arc::new(common::DummyCodec));
    });

    let result = builder.build();
    assert!(
        result.is_err(),
        "BridgeEvent + PageAfter should be rejected"
    );
    assert!(
        matches!(
            result.err().unwrap(),
            BuildError::IncompatibleIdlePolicy { .. }
        ),
        "expected IncompatibleIdlePolicy"
    );
}
