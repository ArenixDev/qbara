#![forbid(unsafe_code)]
#![warn(clippy::pedantic)]

pub mod capability;
pub mod config;
pub mod contract;
pub mod error;
pub mod event;
pub mod traits;
pub mod types;
pub mod util;

pub(crate) mod envelope;

pub mod builder;
pub mod memory;
pub mod processor;
pub mod runtime;
pub mod signal;

#[cfg(any(feature = "persistence", feature = "encryption"))]
pub mod seed;

pub mod bridge;
pub mod judgment;
pub mod pool;
pub mod telemetry;

#[cfg(feature = "policy")]
pub mod policy;

// Re-exports for public API
pub use builder::{QBara, QBaraBuilder};
pub use capability::{Capability, CapabilityPolicy, EffectiveCapabilities, MethodCapability};
#[cfg(feature = "policy")]
pub use config::PolicyConfig;
#[cfg(feature = "signing")]
pub use config::SigningConfig;
pub use config::{
    AnalysisConfig, BridgeConfig, BridgeHandshake, DropPolicy, DualTierConfig, ExecutionModel,
    GraphConfig, HotConfig, JudgmentConfig, JudgmentFallback, JudgmentValidation, MemoryConfig,
    SeedConfig, SignalConfig, TelemetryConfig, TopicConfig, WarmConfig, WarmSource,
};
pub use contract::Contract;
pub use contract::{
    BridgePermission, DataResidency, EscalationTarget, ExfilPolicy, IdlePolicy, SigningRequirement,
    StorageEncryption, Ttl, TtlMode, WakeTrigger,
};
pub use error::{
    BoxError, BridgeError, BuildError, EncoderError, ErrorAction, ErrorConfig, ErrorPolicy,
    GraphError, JudgmentError, LifecycleError, ProcessorError, QBaraError, QueryError, SeedError,
    SignalError, StorageError,
};
pub use event::{Event, Priority};
pub use pool::ark_pool::QBaraPool;
pub use runtime::lifecycle::ControlHandle;
#[cfg(feature = "signing")]
pub use traits::TeeProvider;
pub use traits::{
    BridgeCodec, BridgeTransport, ContractBreach, ContractEnforcer, DataTelemetry, Encoder,
    EncoderConfig, GraphEngine, HandshakeProtocol, InterceptAction, Interceptor, JudgmentModel,
    JudgmentModelConfig, OperationalTelemetry, PersistenceBackend, PersistenceConfig, SeedVerifier,
};
pub use types::{
    Attestation, BusStats, Classification, EnrichedEntity, IndexedResult, JudgmentContext,
    LifecycleState, Match, ProcessResult, PublishResult, TopicStats, Verdict,
};
pub use util::{cosine_similarity, gb, mb};
