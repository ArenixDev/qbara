use std::fmt;
use std::sync::Arc;

/// Convenience alias used throughout qBara traits.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

// ── Top-level error ────────────��─────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum QBaraError {
    Signal(SignalError),
    Storage(StorageError),
    Graph(GraphError),
    Encoder(EncoderError),
    Query(QueryError),
    Bridge(BridgeError),
    Lifecycle(LifecycleError),
    Processor(ProcessorError),
    Judgment(JudgmentError),
    Seed(SeedError),
}

impl fmt::Display for QBaraError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Signal(e) => write!(f, "signal: {e}"),
            Self::Storage(e) => write!(f, "storage: {e}"),
            Self::Graph(e) => write!(f, "graph: {e}"),
            Self::Encoder(e) => write!(f, "encoder: {e}"),
            Self::Query(e) => write!(f, "query: {e}"),
            Self::Bridge(e) => write!(f, "bridge: {e}"),
            Self::Lifecycle(e) => write!(f, "lifecycle: {e}"),
            Self::Processor(e) => write!(f, "processor: {e}"),
            Self::Judgment(e) => write!(f, "judgment: {e}"),
            Self::Seed(e) => write!(f, "seed: {e}"),
        }
    }
}

impl std::error::Error for QBaraError {}

// ── Signal ───────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum SignalError {
    BusClosed,
    BackpressureDropped { topic: String },
    GroupNotFound { group: String },
    ChainDepthExceeded { depth: usize, max: usize },
    BatchTopicMismatch,
}

impl fmt::Display for SignalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BusClosed => write!(f, "bus is closed"),
            Self::BackpressureDropped { topic } => {
                write!(f, "event dropped (backpressure) on topic '{topic}'")
            }
            Self::GroupNotFound { group } => write!(f, "consumer group '{group}' not found"),
            Self::ChainDepthExceeded { depth, max } => {
                write!(f, "chain depth {depth} exceeds max {max}")
            }
            Self::BatchTopicMismatch => write!(f, "batch contains events with different topics"),
        }
    }
}

impl std::error::Error for SignalError {}

// ── Storage ──────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum StorageError {
    Backend(BoxError),
    StoreLimitExceeded { current: u64, limit: u64 },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Backend(e) => write!(f, "backend error: {e}"),
            Self::StoreLimitExceeded { current, limit } => {
                write!(f, "store size {current} exceeds limit {limit}")
            }
        }
    }
}

impl std::error::Error for StorageError {}

// ── Graph ────────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum GraphError {
    NodeNotFound { id: String },
    NodeLimitExceeded { current: usize, limit: usize },
    EdgeLimitExceeded { current: usize, limit: usize },
    DeserializationFailed(BoxError),
}

impl fmt::Display for GraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NodeNotFound { id } => write!(f, "node '{id}' not found"),
            Self::NodeLimitExceeded { current, limit } => {
                write!(f, "node count {current} exceeds limit {limit}")
            }
            Self::EdgeLimitExceeded { current, limit } => {
                write!(f, "edge count {current} exceeds limit {limit}")
            }
            Self::DeserializationFailed(e) => write!(f, "graph deserialization failed: {e}"),
        }
    }
}

impl std::error::Error for GraphError {}

// ── Encoder ──────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum EncoderError {
    EncodingFailed(BoxError),
    DimensionMismatch { expected: usize, got: usize },
}

impl fmt::Display for EncoderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EncodingFailed(e) => write!(f, "encoding failed: {e}"),
            Self::DimensionMismatch { expected, got } => {
                write!(f, "dimension mismatch: expected {expected}, got {got}")
            }
        }
    }
}

impl std::error::Error for EncoderError {}

// ── Query ─────────────────────────────────��──────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum QueryError {
    Storage(StorageError),
    Graph(GraphError),
    Empty,
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "query storage: {e}"),
            Self::Graph(e) => write!(f, "query graph: {e}"),
            Self::Empty => write!(f, "query returned no results"),
        }
    }
}

impl std::error::Error for QueryError {}

// ── Bridge ───────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum BridgeError {
    Transport(BoxError),
    Timeout,
    FilterRejected,
    SignatureInvalid,
    SequenceGap { expected: u64, got: u64 },
    PolicyBlocked { policy: String },
}

impl fmt::Display for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(e) => write!(f, "transport: {e}"),
            Self::Timeout => write!(f, "bridge timeout"),
            Self::FilterRejected => write!(f, "event rejected by trust filter"),
            Self::SignatureInvalid => write!(f, "signature invalid"),
            Self::SequenceGap { expected, got } => {
                write!(f, "sequence gap: expected {expected}, got {got}")
            }
            Self::PolicyBlocked { policy } => write!(f, "blocked by policy '{policy}'"),
        }
    }
}

impl std::error::Error for BridgeError {}

// ── Lifecycle ────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum LifecycleError {
    ContractBreach {
        limit: String,
        value: u64,
        ceiling: u64,
    },
    PoolExhausted,
    AlreadyTerminated,
    Build(BuildError),
    NotAvailableInInlineMode,
    NotReady,
    /// A bridge configured on the ark failed to activate during spawn().
    /// `name` identifies which bridge; `source` is the underlying error
    /// from the transport factory or handshake. Per Chain 17, an ark
    /// in this state has already torn down any previously-activated
    /// bridges and cannot be re-spawned; the deployer should drop it.
    BridgeActivationFailed {
        name: String,
        source: BridgeError,
    },
}

impl fmt::Display for LifecycleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ContractBreach {
                limit,
                value,
                ceiling,
            } => {
                write!(f, "contract breach: {limit} ({value} > {ceiling})")
            }
            Self::PoolExhausted => write!(f, "pool exhausted"),
            Self::AlreadyTerminated => write!(f, "ark already terminated"),
            Self::Build(e) => write!(f, "build: {e}"),
            Self::NotAvailableInInlineMode => write!(f, "operation not available in Inline mode"),
            Self::NotReady => write!(f, "ark not ready"),
            Self::BridgeActivationFailed { name, source } => {
                write!(f, "bridge '{name}' failed to activate: {source}")
            }
        }
    }
}

impl std::error::Error for LifecycleError {}

// ── Build ─────────────────────────────���──────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum BuildError {
    IncompatibleExecution {
        reason: String,
    },
    IncompatibleResidency {
        reason: String,
    },
    IncompatibleIdlePolicy {
        reason: String,
    },
    IncompatibleBridge {
        reason: String,
    },
    MissingDependency {
        capability: String,
        requires: String,
    },
    SeedLoadFailed(SeedError),
    EncoderLoadFailed(BoxError),
    JudgmentModelLoadFailed(BoxError),
    GraphLoadFailed(BoxError),
    ContractViolation {
        reason: String,
    },
    /// `.wasm_processor()` was called but no `.wasm_codec()` was set.
    /// Per Chain 18 / 04_runtime.md "WASM Processor Activation
    /// Lifecycle", the runtime needs a codec to marshal `T` events
    /// across the WASM boundary.
    WasmCodecMissing,
    /// `.wasm_processor(pattern, module_name)` referenced a module
    /// that was not present in the loaded seed's `wasm_modules`
    /// table. Per Chain 18 / 04_runtime.md.
    WasmModuleNotFound {
        name: String,
    },
    /// The WASM module's bytecode failed to compile under Wasmtime.
    /// Wraps the underlying compilation error from the engine.
    WasmCompilationFailed {
        module_name: String,
        source: BoxError,
    },
    /// The seed's capability manifest declared a method whose host
    /// binding has not yet shipped in this version of qBara. Per
    /// Chain 18 / 04_runtime.md the v0.3 host binding scope is
    /// `encode`, `classify`, `publish`, `lookup`; remaining methods
    /// land incrementally.
    WasmHostBindingMissing {
        capability: String,
    },
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IncompatibleExecution { reason } => write!(f, "incompatible execution: {reason}"),
            Self::IncompatibleResidency { reason } => write!(f, "incompatible residency: {reason}"),
            Self::IncompatibleIdlePolicy { reason } => {
                write!(f, "incompatible idle policy: {reason}")
            }
            Self::IncompatibleBridge { reason } => write!(f, "incompatible bridge: {reason}"),
            Self::MissingDependency {
                capability,
                requires,
            } => {
                write!(f, "{capability} requires {requires}")
            }
            Self::SeedLoadFailed(e) => write!(f, "seed load failed: {e}"),
            Self::EncoderLoadFailed(e) => write!(f, "encoder load failed: {e}"),
            Self::JudgmentModelLoadFailed(e) => write!(f, "judgment model load failed: {e}"),
            Self::GraphLoadFailed(e) => write!(f, "graph load failed: {e}"),
            Self::ContractViolation { reason } => write!(f, "contract violation: {reason}"),
            Self::WasmCodecMissing => {
                write!(f, ".wasm_processor() requires a prior .wasm_codec() call")
            }
            Self::WasmModuleNotFound { name } => {
                write!(f, "WASM module '{name}' not found in loaded seed")
            }
            Self::WasmCompilationFailed {
                module_name,
                source,
            } => {
                write!(
                    f,
                    "WASM module '{module_name}' compilation failed: {source}"
                )
            }
            Self::WasmHostBindingMissing { capability } => {
                write!(
                    f,
                    "capability '{capability}' declared in seed manifest but host binding not yet implemented in this qBara version"
                )
            }
        }
    }
}

impl std::error::Error for BuildError {}

// ── Judgment ─────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum JudgmentError {
    ModelUnavailable,
    InferenceFailed(BoxError),
    ValidationFailed { reason: String },
}

impl fmt::Display for JudgmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ModelUnavailable => write!(f, "judgment model unavailable"),
            Self::InferenceFailed(e) => write!(f, "inference failed: {e}"),
            Self::ValidationFailed { reason } => write!(f, "validation failed: {reason}"),
        }
    }
}

impl std::error::Error for JudgmentError {}

// ── Seed ─────────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum SeedError {
    VerificationFailed,
    MissingSignature,
    EncoderIncompatible { expected: String, found: String },
    DimensionMismatch { expected: usize, found: usize },
    WeightsHashMismatch,
    SeedExceedsNodeLimit { seed_nodes: usize, max_nodes: usize },
    SeedExceedsEdgeLimit { seed_edges: usize, max_edges: usize },
    SeedExceedsSizeLimit { seed_size: u64, max_size: u64 },
    CorruptedData(BoxError),
    IoError(BoxError),
}

impl fmt::Display for SeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::VerificationFailed => write!(f, "seed verification failed"),
            Self::MissingSignature => write!(f, "seed signature missing"),
            Self::EncoderIncompatible { expected, found } => {
                write!(
                    f,
                    "encoder mismatch: expected '{expected}', found '{found}'"
                )
            }
            Self::DimensionMismatch { expected, found } => {
                write!(f, "dimension mismatch: expected {expected}, found {found}")
            }
            Self::WeightsHashMismatch => write!(f, "encoder weights hash mismatch"),
            Self::SeedExceedsNodeLimit {
                seed_nodes,
                max_nodes,
            } => {
                write!(f, "seed has {seed_nodes} nodes, max is {max_nodes}")
            }
            Self::SeedExceedsEdgeLimit {
                seed_edges,
                max_edges,
            } => {
                write!(f, "seed has {seed_edges} edges, max is {max_edges}")
            }
            Self::SeedExceedsSizeLimit {
                seed_size,
                max_size,
            } => {
                write!(f, "seed size {seed_size} exceeds limit {max_size}")
            }
            Self::CorruptedData(e) => write!(f, "corrupted data: {e}"),
            Self::IoError(e) => write!(f, "I/O error: {e}"),
        }
    }
}

impl std::error::Error for SeedError {}

// ── Processor ────────────────────────────────────────────

#[non_exhaustive]
#[derive(Debug)]
pub enum ProcessorError {
    MemoryNotEnabled,
    AnalysisNotEnabled,
    ProcessingFailed(BoxError),
    ContractLimitExceeded(String),
}

impl fmt::Display for ProcessorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MemoryNotEnabled => write!(f, "memory not enabled"),
            Self::AnalysisNotEnabled => write!(f, "analysis not enabled"),
            Self::ProcessingFailed(e) => write!(f, "processing failed: {e}"),
            Self::ContractLimitExceeded(msg) => write!(f, "contract limit exceeded: {msg}"),
        }
    }
}

impl std::error::Error for ProcessorError {}

// ── Error Policy ─────────────────────────────────────────

pub enum ErrorPolicy {
    Ignore,
    Log,
    Kill,
    Restart,
    Custom(Arc<dyn Fn(QBaraError) -> ErrorAction + Send + Sync>),
}

impl ErrorPolicy {
    pub fn custom(f: impl Fn(QBaraError) -> ErrorAction + Send + Sync + 'static) -> Self {
        Self::Custom(Arc::new(f))
    }
}

impl fmt::Debug for ErrorPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ignore => write!(f, "Ignore"),
            Self::Log => write!(f, "Log"),
            Self::Kill => write!(f, "Kill"),
            Self::Restart => write!(f, "Restart"),
            Self::Custom(_) => write!(f, "Custom(...)"),
        }
    }
}

impl Clone for ErrorPolicy {
    fn clone(&self) -> Self {
        match self {
            Self::Ignore => Self::Ignore,
            Self::Log => Self::Log,
            Self::Kill => Self::Kill,
            Self::Restart => Self::Restart,
            Self::Custom(f) => Self::Custom(Arc::clone(f)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorAction {
    Continue,
    Kill,
    Restart,
}

/// Per-category error policy configuration.
pub struct ErrorConfig {
    pub default: ErrorPolicy,
    pub on_signal_error: Option<ErrorPolicy>,
    pub on_storage_error: Option<ErrorPolicy>,
    pub on_graph_error: Option<ErrorPolicy>,
    pub on_encoder_error: Option<ErrorPolicy>,
    pub on_query_error: Option<ErrorPolicy>,
    pub on_bridge_error: Option<ErrorPolicy>,
    pub on_contract_breach: Option<ErrorPolicy>,
    pub on_seed_error: Option<ErrorPolicy>,
    pub on_processor_error: Option<ErrorPolicy>,
    pub on_judgment_error: Option<ErrorPolicy>,
}

impl ErrorConfig {
    pub fn default_policy(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.default = policy;
        self
    }
    pub fn on_signal_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_signal_error = Some(policy);
        self
    }
    pub fn on_storage_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_storage_error = Some(policy);
        self
    }
    pub fn on_graph_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_graph_error = Some(policy);
        self
    }
    pub fn on_encoder_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_encoder_error = Some(policy);
        self
    }
    pub fn on_query_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_query_error = Some(policy);
        self
    }
    pub fn on_bridge_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_bridge_error = Some(policy);
        self
    }
    pub fn on_contract_breach(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_contract_breach = Some(policy);
        self
    }
    pub fn on_seed_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_seed_error = Some(policy);
        self
    }
    pub fn on_processor_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_processor_error = Some(policy);
        self
    }
    pub fn on_judgment_error(&mut self, policy: ErrorPolicy) -> &mut Self {
        self.on_judgment_error = Some(policy);
        self
    }

    /// Resolve which policy applies for a given error.
    pub fn resolve(&self, error: &QBaraError) -> &ErrorPolicy {
        let specific = match error {
            QBaraError::Signal(_) => &self.on_signal_error,
            QBaraError::Storage(_) => &self.on_storage_error,
            QBaraError::Graph(_) => &self.on_graph_error,
            QBaraError::Encoder(_) => &self.on_encoder_error,
            QBaraError::Query(_) => &self.on_query_error,
            QBaraError::Bridge(_) => &self.on_bridge_error,
            QBaraError::Lifecycle(LifecycleError::ContractBreach { .. }) => {
                &self.on_contract_breach
            }
            QBaraError::Lifecycle(_) => &None,
            QBaraError::Processor(_) => &self.on_processor_error,
            QBaraError::Judgment(_) => &self.on_judgment_error,
            QBaraError::Seed(_) => &self.on_seed_error,
        };
        specific.as_ref().unwrap_or(&self.default)
    }
}

impl Default for ErrorConfig {
    fn default() -> Self {
        Self {
            default: ErrorPolicy::Log,
            on_signal_error: None,
            on_storage_error: None,
            on_graph_error: None,
            on_encoder_error: None,
            on_query_error: None,
            on_bridge_error: None,
            on_contract_breach: None,
            on_seed_error: None,
            on_processor_error: None,
            on_judgment_error: None,
        }
    }
}

impl Clone for ErrorConfig {
    fn clone(&self) -> Self {
        Self {
            default: self.default.clone(),
            on_signal_error: self.on_signal_error.clone(),
            on_storage_error: self.on_storage_error.clone(),
            on_graph_error: self.on_graph_error.clone(),
            on_encoder_error: self.on_encoder_error.clone(),
            on_query_error: self.on_query_error.clone(),
            on_bridge_error: self.on_bridge_error.clone(),
            on_contract_breach: self.on_contract_breach.clone(),
            on_seed_error: self.on_seed_error.clone(),
            on_processor_error: self.on_processor_error.clone(),
            on_judgment_error: self.on_judgment_error.clone(),
        }
    }
}
