//! Shared test infrastructure: event type, mock encoder, mock persistence config,
//! mock graph factory, and mock judgment model.

use std::sync::Arc;

use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{BoxError, EncoderError, JudgmentError};
use qbara::event::{Event, Priority};
use qbara::traits::{
    Encoder, EncoderConfig, GraphEngine, JudgmentModel, JudgmentModelConfig, PersistenceBackend,
    PersistenceConfig,
};
use qbara::types::{JudgmentContext, Verdict};

/// Contract suitable for Inline execution mode. Contract::defaults() uses
/// KillAfter which the builder rejects in Inline mode, so we override to
/// AlwaysHot.
pub fn inline_contract() -> Contract {
    Contract {
        idle_policy: IdlePolicy::AlwaysHot,
        ..Contract::defaults()
    }
}

// ── Test Event ─────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq)]
pub struct TestEvent {
    pub topic: &'static str,
    pub data: String,
    pub priority: Priority,
}

impl TestEvent {
    pub fn new(topic: &'static str, data: &str) -> Self {
        Self {
            topic,
            data: data.to_string(),
            priority: Priority::Normal,
        }
    }

    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }
}

impl Event for TestEvent {
    fn topic(&self) -> &'static str {
        self.topic
    }

    fn priority(&self) -> Priority {
        self.priority
    }
}

// ── Mock Encoder ───────────────────────────────────────────

/// Deterministic 3-dimensional encoder. Produces a normalized vector from the
/// byte values of the input text. Two identical strings always produce the same
/// embedding, and similar strings produce similar (but not identical) embeddings.
pub struct MockEncoder;

impl Encoder for MockEncoder {
    fn encode(&self, text: &str) -> Result<Vec<f32>, EncoderError> {
        let bytes = text.as_bytes();
        let x: f32 = bytes.iter().map(|b| (*b as f32) * 0.013).sum::<f32>() % 1.0;
        let y: f32 = bytes
            .iter()
            .enumerate()
            .map(|(i, b)| (*b as f32) * (i as f32 + 1.0) * 0.007)
            .sum::<f32>()
            % 1.0;
        let z: f32 = bytes.iter().rev().map(|b| (*b as f32) * 0.011).sum::<f32>() % 1.0;
        let norm = (x * x + y * y + z * z).sqrt().max(1e-10);
        Ok(vec![x / norm, y / norm, z / norm])
    }

    fn dimensions(&self) -> usize {
        3
    }

    fn encoder_id(&self) -> &str {
        "mock-3d"
    }

    fn weights_hash(&self) -> [u8; 32] {
        [0u8; 32]
    }
}

// ── Mock Encoder Config ────────────────────────────────────

pub struct MockEncoderConfig;

impl EncoderConfig for MockEncoderConfig {
    fn build(&self) -> Result<Arc<dyn Encoder>, BoxError> {
        Ok(Arc::new(MockEncoder))
    }
    fn encoder_id(&self) -> &str {
        "mock-3d"
    }
    fn dimensions(&self) -> usize {
        3
    }
}

// ── HashMap Persistence Config ─────────────────────────────

pub struct HashMapPersistenceConfig;

impl PersistenceConfig for HashMapPersistenceConfig {
    fn build(&self) -> Result<Arc<dyn PersistenceBackend>, BoxError> {
        Ok(Arc::new(
            qbara::memory::hashmap_backend::HashMapBackend::new(),
        ))
    }
}

// ── Petgraph Factory ───────────────────────────────────────

pub fn petgraph_factory(
) -> Arc<dyn Fn(Option<&[u8]>) -> Result<Arc<dyn GraphEngine>, BoxError> + Send + Sync> {
    Arc::new(
        |_serialized: Option<&[u8]>| -> Result<Arc<dyn GraphEngine>, BoxError> {
            Ok(Arc::new(qbara::memory::graph::PetgraphEngine::new()))
        },
    )
}

// ── Mock Judgment Model ────────────────────────────────────

/// A mock judgment model that always returns a verdict with the analysis label
/// and a configurable confidence level.
pub struct MockJudgmentModel {
    pub confidence: f32,
}

impl JudgmentModel for MockJudgmentModel {
    fn decide(&self, context: JudgmentContext) -> Result<Verdict, JudgmentError> {
        Ok(Verdict {
            label: context.analysis_label,
            confidence: self.confidence,
            reasoning: Some("mock judgment".to_string()),
        })
    }

    fn decide_unknown(&self, _embedding: &[f32]) -> Result<Verdict, JudgmentError> {
        Ok(Verdict {
            label: "unknown-resolved".to_string(),
            confidence: self.confidence,
            reasoning: Some("mock unknown resolution".to_string()),
        })
    }
}

pub struct MockJudgmentModelConfig {
    pub confidence: f32,
}

impl JudgmentModelConfig for MockJudgmentModelConfig {
    fn build(&self) -> Result<Arc<dyn JudgmentModel>, BoxError> {
        Ok(Arc::new(MockJudgmentModel {
            confidence: self.confidence,
        }))
    }
}

// ── Dummy Codec (for bridge validation tests) ─────────────

pub struct DummyCodec;

impl qbara::BridgeCodec<TestEvent> for DummyCodec {
    fn encode(&self, _event: &TestEvent) -> Result<Vec<u8>, BoxError> {
        Ok(vec![])
    }
    fn decode(&self, _bytes: &[u8]) -> Result<TestEvent, BoxError> {
        Ok(TestEvent::new("dummy", "dummy"))
    }
}
