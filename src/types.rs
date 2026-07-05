use std::collections::HashMap;

use crate::event::Event;

/// Result of a `publish()` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum PublishResult {
    Enqueued,
    Dropped,
}

/// Result of Inline `process()` call.
pub struct ProcessResult<T: Event> {
    pub events: Vec<T>,
}

/// Classification result from `ctx.classify()`.
#[derive(Debug, Clone)]
pub enum Classification {
    Confident { label: String, score: f32 },
    Uncertain { label: String, score: f32 },
    Unknown,
}

/// A query result: entity ID + similarity score.
#[derive(Debug, Clone)]
pub struct Match {
    pub id: String,
    pub score: f32,
}

/// Result from `ctx.lookup()`: exact indexed fact retrieval.
#[derive(Debug, Clone)]
pub struct IndexedResult {
    pub id: String,
    pub fields: Vec<(String, String)>,
    pub valid_from: Option<u64>,
    pub valid_to: Option<u64>,
    pub source_id: Option<String>,
}

/// Enriched entity: entity + its embedding + neighbors + their embeddings.
#[derive(Debug, Clone)]
pub struct EnrichedEntity {
    pub id: String,
    pub embedding: Option<Vec<f32>>,
    pub blob: Option<Vec<u8>>,
    pub neighbors: Vec<String>,
    pub neighbor_embeddings: Vec<(String, Vec<f32>)>,
}

/// Judgment output.
#[derive(Debug, Clone)]
pub struct Verdict {
    pub label: String,
    pub confidence: f32,
    pub reasoning: Option<String>,
}

/// Context provided to the `JudgmentModel` for escalation.
#[derive(Debug, Clone)]
pub struct JudgmentContext {
    pub analysis_label: String,
    pub analysis_score: f32,
    pub query_embedding: Vec<f32>,
    pub neighbors: Vec<String>,
    /// Distance from query embedding to nearest stored embedding (Chain 13).
    /// Computed by the classifier closure. Used by `max_embedding_distance` validation.
    pub nearest_distance: Option<f32>,
}

/// Lifecycle state of an ark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleState {
    Ready,
    Active,
    Paused,
    Warm,
    Paged,
    ShuttingDown,
    Dead,
}

/// Snapshot of bus health.
#[derive(Debug, Clone)]
pub struct BusStats {
    pub total_published: u64,
    pub total_delivered: u64,
    pub total_dropped: u64,
    pub subscriber_count: usize,
    pub per_topic: HashMap<String, TopicStats>,
}

/// Per-topic stats.
#[derive(Debug, Clone, Default)]
pub struct TopicStats {
    pub published: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub buffer_depth: usize,
    pub buffer_capacity: usize,
}

/// Graduated attestation levels on signed envelopes.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum Attestation {
    /// A: this ark produced this result from its own Analysis/seed data.
    Originated,
    /// B: this ark processed data received from a verified bridge source.
    Processed,
    /// C: this ark is forwarding a result it didn't produce.
    Forwarded,
    /// D: hardware-backed attestation (post-v1).
    #[cfg(feature = "signing")]
    HardwareAttested(Vec<u8>),
}
