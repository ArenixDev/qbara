use std::time::Duration;
use uuid::Uuid;

use crate::util::mb;

/// Immutable Contract governing an ark's resource ceiling, lifecycle, trust, and data sovereignty.
/// Formed at spawn via the builder. Never renegotiated during the ark's lifetime.
#[derive(Debug, Clone)]
pub struct Contract {
    /// UUIDv7, assigned inside `.build()`, NOT at Contract construction.
    pub ark_id: Uuid,

    // ── Resource ceiling ──────────────────────
    pub max_memory: u64,
    pub max_cpu_percent: f32,
    pub max_gpu_time_ms_per_sec: u32,
    /// Hot tier write budget in bytes. Runtime checks via `size_bytes()` on each write.
    pub max_store_size: u64,
    /// Warm tier size limit. `.build()` rejects oversized seeds. None = no limit.
    pub max_seed_size: Option<u64>,
    pub max_graph_nodes: usize,
    pub max_graph_edges: usize,

    // ── WASM execution limits (Chain 14, Chain 18) ────
    /// WASM instruction limit per processor invocation, where one
    /// invocation is one handler call (one event delivered to one
    /// WASM processor). The runtime calls `Store::set_fuel(this)`
    /// at the start of every dispatch and resets between events.
    ///
    /// - `Some(n > 0)`: per-invocation cap of `n` instructions.
    /// - `Some(0)`: unlimited fuel; requires `features = ["unlimited-fuel"]`,
    ///   else `BuildError::IncompatibleExecution`.
    /// - `None`: no fuel limit enforced (Wasmtime default unlimited).
    ///   For trusted seeds in private deployments.
    ///
    /// Native processors are exempt regardless of this field.
    pub max_cpu_fuel: Option<u64>,

    /// WASM linear-memory cap per processor instance, in bytes. The
    /// runtime attaches a `wasmtime::StoreLimits` to every Store with
    /// this `memory_size` set. A WASM module that calls `memory.grow`
    /// past this cap traps; the substrate's trap path drops the event
    /// and continues per Chain 18.
    ///
    /// - `Some(n)`: per-instance memory cap of `n` bytes.
    /// - `None`: no cap enforced. Linear memory can grow up to the
    ///   4GB WASM 32-bit address space ceiling. Reserved for trusted
    ///   seeds in private deployments where fuel metering and
    ///   process isolation are sufficient.
    ///
    /// Closes finding F-V03-4 from Experiment 004. Native processors
    /// are exempt regardless of this field.
    pub max_wasm_memory: Option<usize>,

    // ── Lifecycle ─────────────────────────────
    pub ttl: Ttl,
    pub idle_policy: IdlePolicy,
    pub wake_triggers: Vec<WakeTrigger>,

    // ── Trust ─────────────────────────────────
    pub seed_signing: SigningRequirement,
    pub bridge_permissions: Vec<BridgePermission>,
    pub escalation_targets: Vec<EscalationTarget>,

    // ── Data sovereignty ──────────────────────
    pub data_residency: DataResidency,
    pub exfil_policy: ExfilPolicy,
    pub storage_encryption: StorageEncryption,
}

impl Contract {
    pub fn defaults() -> Self {
        Self {
            ark_id: Uuid::nil(),
            max_memory: mb(256),
            max_cpu_percent: 50.0,
            max_gpu_time_ms_per_sec: 0,
            max_store_size: mb(100),
            max_seed_size: None,
            max_graph_nodes: 10_000,
            max_graph_edges: 100_000,
            max_cpu_fuel: None,
            // 64 MB WASM linear memory cap by default. Sufficient
            // for typical domain logic; bounds memory pressure from
            // a runaway `memory.grow` loop. Deployers needing more
            // (e.g., model-loading WASM) override per-ark.
            max_wasm_memory: Some(64 * 1024 * 1024),
            ttl: Ttl::Manual,
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(30 * 60)),
            wake_triggers: vec![],
            seed_signing: SigningRequirement::None,
            bridge_permissions: vec![],
            escalation_targets: vec![],
            data_residency: DataResidency::Ephemeral,
            exfil_policy: ExfilPolicy::FindingsOnly,
            storage_encryption: StorageEncryption::None,
        }
    }

    pub fn ephemeral(memory: u64, ttl: Duration) -> Self {
        Self {
            max_memory: memory,
            ttl: Ttl::Duration {
                limit: ttl,
                mode: TtlMode::HardDeadline,
            },
            data_residency: DataResidency::Ephemeral,
            ..Self::defaults()
        }
    }
}

#[derive(Debug, Clone)]
pub enum StorageEncryption {
    None,
    Ephemeral,
}

#[derive(Debug, Clone)]
pub enum Ttl {
    Duration { limit: Duration, mode: TtlMode },
    Manual,
    Permanent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlMode {
    HardDeadline,
    SoftDeadline,
}

#[derive(Debug, Clone)]
pub enum IdlePolicy {
    AlwaysHot,
    WarmAfter(Duration),
    PageAfter(Duration),
    KillAfter(Duration),
}

#[derive(Debug, Clone)]
pub enum WakeTrigger {
    BridgeEvent,
    Schedule(String),
    Manual,
}

#[derive(Debug, Clone)]
pub enum SigningRequirement {
    None,
    Ed25519(Vec<u8>),
    Custom,
}

#[derive(Debug, Clone)]
pub struct BridgePermission(pub String);

#[derive(Debug, Clone)]
pub struct EscalationTarget(pub String);

#[derive(Debug, Clone)]
pub enum DataResidency {
    Ephemeral,
    LocalOnly,
    UpstreamDeltasOnly { delta_topic_prefix: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExfilPolicy {
    FindingsOnly,
    EmbeddingsOk,
    Nothing,
}
