use std::sync::Arc;
use std::time::Duration;

use crate::error::{BoxError, EncoderError, JudgmentError, SeedError};
use crate::event::Event;
use crate::types::{IndexedResult, JudgmentContext, Verdict};

// ── Persistence ──────────────────────────────────────────

/// All methods return `BoxError` rather than an associated Error type.
/// All mutation methods take `&self`, not `&mut self` (Decision Chain 1).
/// Implementations use interior mutability (Mutex or RwLock).
/// All write methods use upsert semantics.
pub trait PersistenceBackend: Send + Sync {
    // ── Blob storage ──
    fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), BoxError>;
    fn load_blob(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError>;

    // ── Embedding storage ──
    fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), BoxError>;
    fn load_embedding(&self, id: &str) -> Result<Option<Vec<f32>>, BoxError>;
    fn nearest(
        &self,
        vector: &[f32],
        k: usize,
        prefix: Option<&str>,
    ) -> Result<Vec<(String, f32)>, BoxError>;

    // ── Indexed fields ──
    fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), BoxError>;
    fn query_indexed(&self, field: &str, value: &str) -> Result<Vec<String>, BoxError>;
    fn load_indexed(&self, id: &str) -> Result<Option<Vec<(String, String)>>, BoxError>;

    // ── Temporal indexed fields (optional extension) ──
    fn store_indexed_temporal(
        &self,
        id: &str,
        fields: &[(&str, &str)],
        valid_from: Option<u64>,
        valid_to: Option<u64>,
        source_id: Option<&str>,
    ) -> Result<(), BoxError> {
        let _ = (id, fields, valid_from, valid_to, source_id);
        Err("temporal indexing not supported by this backend".into())
    }

    fn query_indexed_at(
        &self,
        field: &str,
        value: &str,
        as_of: Option<u64>,
    ) -> Result<Vec<IndexedResult>, BoxError> {
        let _ = (field, value, as_of);
        Err("temporal queries not supported by this backend".into())
    }

    // ── TTL ──

    /// Store an embedding with an expiration timestamp. `nearest()` automatically
    /// excludes expired entries. Default delegates to `store_embedding` (ignoring TTL)
    /// for backends that don't support expiration.
    fn store_embedding_with_ttl(
        &self,
        id: &str,
        vector: &[f32],
        _expires_at: u64,
    ) -> Result<(), BoxError> {
        self.store_embedding(id, vector)
    }

    // ── Lifecycle ──
    fn delete(&self, id: &str) -> Result<(), BoxError>;
    /// Returns size of the HOT tier only (in bytes).
    fn size_bytes(&self) -> u64;
    fn entity_count(&self) -> usize;

    // ── WASM module storage (Chain 14, Chain 18) ─────────────
    /// Look up the bytecode for a WASM module by name. Backends
    /// that hold seed-format data (SQLite seeds via SeedForge)
    /// query the `wasm_modules` table. Backends with no WASM
    /// concept (in-memory HashMap) return `Ok(None)`.
    ///
    /// Used by `QBaraBuilder::wasm_processor()` at build/spawn
    /// time to fetch the bytecode and compile via Wasmtime.
    fn load_wasm_module(&self, name: &str) -> Result<Option<Vec<u8>>, BoxError> {
        let _ = name;
        Ok(None)
    }
}

// ── Graph ────────────────────────────────────────────────

/// Graph engine trait. NodeId is fixed to `String`.
/// All mutation methods take `&self` (interior mutability).
pub trait GraphEngine: Send + Sync {
    /// Idempotent: if node already exists, succeeds silently without overwriting data.
    fn add_node(&self, id: String, data: Vec<u8>) -> Result<(), BoxError>;
    /// Returns error if either node doesn't exist (no auto-creation).
    fn add_edge(&self, from: String, to: String, weight: f32) -> Result<(), BoxError>;
    fn neighbors(&self, id: &str) -> Result<Vec<String>, BoxError>;
    fn weighted_neighbors(&self, id: &str) -> Result<Vec<(String, f32)>, BoxError>;
    fn load_node_data(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError>;
    fn shortest_path(&self, from: &str, to: &str) -> Result<Option<(Vec<String>, f32)>, BoxError>;
    fn node_count(&self) -> usize;
    fn edge_count(&self) -> usize;
    fn delete_node(&self, id: &str) -> Result<(), BoxError>;
    fn serialize(&self) -> Result<Vec<u8>, BoxError>;
}

// ── Encoder ──────────────────────────────────────────────

pub trait Encoder: Send + Sync {
    fn encode(&self, text: &str) -> Result<Vec<f32>, EncoderError>;
    fn dimensions(&self) -> usize;
    fn encoder_id(&self) -> &str;
    /// SHA-256 hash of model weights.
    fn weights_hash(&self) -> [u8; 32];
    /// Batch encoding. Default falls back to per-item encode().
    fn encode_batch(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, EncoderError> {
        texts.iter().map(|t| self.encode(t)).collect()
    }
}

// ── Builder config traits ────────────────────────────────

pub trait EncoderConfig: Send + Sync {
    fn build(&self) -> Result<Arc<dyn Encoder>, BoxError>;
    fn encoder_id(&self) -> &str;
    fn dimensions(&self) -> usize;
}

pub trait PersistenceConfig: Send + Sync {
    fn build(&self) -> Result<Arc<dyn PersistenceBackend>, BoxError>;
}

pub trait JudgmentModelConfig: Send + Sync {
    fn build(&self) -> Result<Arc<dyn JudgmentModel>, BoxError>;
}

// ── Bridge ───────────────────────────────────────────────

pub trait BridgeTransport: Send + Sync {
    fn send(&self, bytes: &[u8], timeout: Duration) -> Result<(), BoxError>;
    fn recv(&self, timeout: Duration) -> Result<Vec<u8>, BoxError>;
}

pub trait BridgeCodec<T: Event>: Send + Sync {
    fn encode(&self, event: &T) -> Result<Vec<u8>, BoxError>;
    fn decode(&self, bytes: &[u8]) -> Result<T, BoxError>;
}

pub trait HandshakeProtocol: Send + Sync {
    fn execute(&self, transport: &dyn BridgeTransport) -> Result<(), BoxError>;
}

// ── Seed ─────────────────────────────────────────────────

pub trait SeedVerifier: Send + Sync {
    fn verify(
        &self,
        content_hash: &[u8],
        signature: &[u8],
        signer_id: &[u8],
    ) -> Result<(), SeedError>;
}

// ── Judgment ─────────────────────────────────────────────

pub trait JudgmentModel: Send + Sync {
    fn decide(&self, context: JudgmentContext) -> Result<Verdict, JudgmentError>;
    fn decide_unknown(&self, embedding: &[f32]) -> Result<Verdict, JudgmentError>;
}

// ── Telemetry ────────────────────────────────────────────

pub trait OperationalTelemetry: Send + Sync {
    fn report_event_count(&self, topic: &str, count: u64);
    fn report_event_dropped(&self, topic: &str, count: u64);
    fn report_memory_usage(&self, bytes: u64);
    fn report_store_size(&self, bytes: u64);
    fn report_graph_nodes(&self, count: usize);
    fn report_query_latency(&self, query_type: &str, duration: Duration);
    fn report_bridge_sent(&self, bridge: &str, count: u64);
    fn report_bridge_failed(&self, bridge: &str, count: u64);
}

pub trait DataTelemetry: Send + Sync {
    fn report_result(&self, topic: &str, result_summary: &str);
    fn report_judgment_used(&self, query_type: &str, was_needed: bool);
    fn report_classification(&self, label: &str, confidence: f32, judgment: bool);
    /// Report a cache hit at the specified tier (0 = hot/memory, 1 = warm/disk).
    fn report_cache_hit(&self, _tier: u8) {}
    /// Report a cache miss (entity not found in any tier).
    fn report_cache_miss(&self) {}
}

// ── Contract Enforcer (deployer-side) ────────────────────

pub trait ContractEnforcer: Send + Sync {
    fn on_breach(&self, ark_id: uuid::Uuid, breach: ContractBreach);
}

#[derive(Debug, Clone)]
pub enum ContractBreach {
    MemoryExceeded { usage: u64, limit: u64 },
    CpuExceeded { usage: f32, limit: f32 },
    GpuExceeded { usage_ms: u32, limit_ms: u32 },
}

// ── Interceptor ──────────────────────────────────────────

pub trait Interceptor<T: Event>: Send + Sync {
    fn on_publish(&self, event: &T) -> InterceptAction<T> {
        let _ = event;
        InterceptAction::Continue
    }

    fn on_bridge_out(&self, event: &T) -> InterceptAction<T> {
        let _ = event;
        InterceptAction::Continue
    }
}

pub enum InterceptAction<T: Event> {
    Continue,
    Drop,
    Transform(T),
}

// ── TEE Provider ─────────────────────────────────────────

#[cfg(feature = "signing")]
pub trait TeeProvider: Send + Sync {
    fn attest(&self) -> Result<Vec<u8>, BoxError>;
}
