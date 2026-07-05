use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "signing")]
use std::collections::HashMap;

use crate::error::BoxError;
use crate::event::Event;
use crate::traits::{
    BridgeCodec, BridgeTransport, EncoderConfig, HandshakeProtocol, JudgmentModelConfig,
    PersistenceConfig,
};
use crate::types::{Classification, JudgmentContext, Verdict};

// ── Execution Model ──────────────��───────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionModel {
    Inline,
    SingleThread,
    WorkerPool(usize),
}

impl ExecutionModel {
    /// `true` for SingleThread and WorkerPool; `false` for Inline.
    /// Used by code paths that diverge between the threaded
    /// runtimes (where bridge activation lives in `spawn()`) and
    /// Inline (where it lives in `build()` per Chain 19).
    pub fn is_threaded(self) -> bool {
        matches!(self, Self::SingleThread | Self::WorkerPool(_))
    }
}

// ── Signal Config ──────────────────────────────���─────────

pub struct SignalConfig<T: Event> {
    pub default_buffer_size: usize,
    pub default_drop_policy: DropPolicy<T>,
    pub topic_configs: Vec<(String, TopicConfig<T>)>,
    pub max_chain_depth: u8,
}

impl<T: Event> SignalConfig<T> {
    pub fn topic_config(&mut self, pattern: &str, config: TopicConfig<T>) -> &mut Self {
        self.topic_configs.push((pattern.to_string(), config));
        self
    }
    pub fn max_chain_depth(&mut self, depth: u8) -> &mut Self {
        self.max_chain_depth = depth;
        self
    }
}

impl<T: Event> Default for SignalConfig<T> {
    fn default() -> Self {
        Self {
            default_buffer_size: 1024,
            default_drop_policy: DropPolicy::DropOldest,
            topic_configs: Vec::new(),
            max_chain_depth: 8,
        }
    }
}

impl<T: Event> Clone for SignalConfig<T> {
    fn clone(&self) -> Self {
        Self {
            default_buffer_size: self.default_buffer_size,
            default_drop_policy: self.default_drop_policy.clone(),
            topic_configs: self.topic_configs.clone(),
            max_chain_depth: self.max_chain_depth,
        }
    }
}

pub struct TopicConfig<T: Event> {
    pub buffer_size: usize,
    pub drop_policy: DropPolicy<T>,
}

impl<T: Event> TopicConfig<T> {
    pub fn new(buffer_size: usize, drop_policy: DropPolicy<T>) -> Self {
        Self {
            buffer_size,
            drop_policy,
        }
    }
}

impl<T: Event> Clone for TopicConfig<T> {
    fn clone(&self) -> Self {
        Self {
            buffer_size: self.buffer_size,
            drop_policy: self.drop_policy.clone(),
        }
    }
}

pub enum DropPolicy<T: Event> {
    DropOldest,
    DropNewest,
    BlockProducer,
    Overflow(Arc<dyn Fn(T) + Send + Sync>),
}

impl<T: Event> Clone for DropPolicy<T> {
    fn clone(&self) -> Self {
        match self {
            Self::DropOldest => Self::DropOldest,
            Self::DropNewest => Self::DropNewest,
            Self::BlockProducer => Self::BlockProducer,
            Self::Overflow(f) => Self::Overflow(Arc::clone(f)),
        }
    }
}

impl<T: Event> std::fmt::Debug for DropPolicy<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DropOldest => write!(f, "DropOldest"),
            Self::DropNewest => write!(f, "DropNewest"),
            Self::BlockProducer => write!(f, "BlockProducer"),
            Self::Overflow(_) => write!(f, "Overflow(...)"),
        }
    }
}

// ── Bus Config (internal) ─────────────────���──────────────

pub(crate) struct BusConfig<T: Event> {
    pub default_buffer_size: usize,
    pub default_drop_policy: DropPolicy<T>,
    pub topic_configs: Vec<(String, TopicConfig<T>)>,
}

impl<T: Event> From<&SignalConfig<T>> for BusConfig<T> {
    fn from(sc: &SignalConfig<T>) -> Self {
        Self {
            default_buffer_size: sc.default_buffer_size,
            default_drop_policy: sc.default_drop_policy.clone(),
            topic_configs: sc.topic_configs.clone(),
        }
    }
}

// ── Analysis Config ────────────────��─────────────────────

#[derive(Debug, Clone)]
pub struct AnalysisConfig {
    pub similarity_threshold: f32,
    pub max_graph_depth: usize,
    pub search_prefix: Option<String>,
}

impl AnalysisConfig {
    pub fn similarity_threshold(&mut self, threshold: f32) -> &mut Self {
        self.similarity_threshold = threshold;
        self
    }
    pub fn max_graph_depth(&mut self, depth: usize) -> &mut Self {
        self.max_graph_depth = depth;
        self
    }
    pub fn search_prefix(&mut self, prefix: &str) -> &mut Self {
        self.search_prefix = Some(prefix.to_string());
        self
    }
}

impl Default for AnalysisConfig {
    fn default() -> Self {
        Self {
            similarity_threshold: 0.75,
            max_graph_depth: 5,
            search_prefix: None,
        }
    }
}

// ── Graph Config ───────────────────���─────────────────────

pub struct GraphConfig {
    pub max_nodes: usize,
    pub max_edges: usize,
    pub factory: Option<
        Arc<
            dyn Fn(Option<&[u8]>) -> Result<Arc<dyn crate::traits::GraphEngine>, BoxError>
                + Send
                + Sync,
        >,
    >,
}

impl Default for GraphConfig {
    fn default() -> Self {
        Self {
            max_nodes: 10_000,
            max_edges: 100_000,
            factory: None,
        }
    }
}

impl Clone for GraphConfig {
    fn clone(&self) -> Self {
        Self {
            max_nodes: self.max_nodes,
            max_edges: self.max_edges,
            factory: self.factory.as_ref().map(Arc::clone),
        }
    }
}

impl std::fmt::Debug for GraphConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphConfig")
            .field("max_nodes", &self.max_nodes)
            .field("max_edges", &self.max_edges)
            .field("factory", &self.factory.as_ref().map(|_| "..."))
            .finish()
    }
}

// ── Hot/Warm Config ─────────────────────��────────────────

#[derive(Debug, Clone)]
pub struct HotConfig {
    pub max_size: Option<u64>,
}

impl HotConfig {
    pub fn memory() -> Self {
        Self { max_size: None }
    }
    pub fn max_size(mut self, size: u64) -> Self {
        self.max_size = Some(size);
        self
    }
}

impl Default for HotConfig {
    fn default() -> Self {
        Self::memory()
    }
}

#[derive(Debug, Clone)]
pub struct WarmConfig {
    pub source: WarmSource,
}

impl WarmConfig {
    pub fn memory() -> Self {
        Self {
            source: WarmSource::Memory,
        }
    }
    pub fn file(path: &str) -> Self {
        Self {
            source: WarmSource::File(path.to_string()),
        }
    }
}

#[derive(Debug, Clone)]
pub enum WarmSource {
    Memory,
    File(String),
}

// ── Seed Config ────────────────��─────────────────────────

#[derive(Debug, Clone)]
pub struct SeedConfig {
    pub encoder_id: String,
    pub dimensions: usize,
    pub schema_version: u32,
}

// ── Memory Config ────────────────────────────────────────

pub struct MemoryConfig {
    pub encoder: Option<Arc<dyn EncoderConfig>>,
    pub persistence: Option<Arc<dyn PersistenceConfig>>,
    pub graph: Option<GraphConfig>,
}

impl MemoryConfig {
    pub fn encoder(&mut self, config: Arc<dyn EncoderConfig>) -> &mut Self {
        self.encoder = Some(config);
        self
    }
    pub fn persistence(&mut self, config: Arc<dyn PersistenceConfig>) -> &mut Self {
        self.persistence = Some(config);
        self
    }
    pub fn graph(&mut self, config: GraphConfig) -> &mut Self {
        self.graph = Some(config);
        self
    }
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            encoder: None,
            persistence: None,
            graph: None,
        }
    }
}

impl Clone for MemoryConfig {
    fn clone(&self) -> Self {
        Self {
            encoder: self.encoder.as_ref().map(Arc::clone),
            persistence: self.persistence.as_ref().map(Arc::clone),
            graph: self.graph.clone(),
        }
    }
}

// ── Dual Tier Config ──────────────���──────────────────────

#[derive(Debug, Clone)]
pub struct DualTierConfig {
    pub fallthrough: bool,
}

impl Default for DualTierConfig {
    fn default() -> Self {
        Self { fallthrough: true }
    }
}

// ── Pool Config ─────────────────��────────────────────────

// Forward declaration; the actual QBaraBuilder is in builder.rs.
// PoolConfig needs a generic builder, but to avoid circular deps,
// we define it here as a trait-object-free struct. The builder field
// is set in the pool module.

// ── Bridge Config ────────────────────────────────────────

pub struct BridgeConfig<T: Event> {
    pub transport_factory:
        Option<Arc<dyn Fn() -> Result<Box<dyn BridgeTransport>, BoxError> + Send + Sync>>,
    pub codec: Option<Arc<dyn BridgeCodec<T>>>,
    pub filter: Option<Arc<dyn Fn(&T) -> bool + Send + Sync>>,
    #[cfg(feature = "signing")]
    pub signing: Option<SigningConfig>,
    pub buffer_size: usize,
    pub drop_policy: DropPolicy<T>,
    pub handshake: BridgeHandshake,
    /// Per Chain 19: explicit direction declaration. Default Both
    /// preserves bidirectional behavior. Inline arks reject Both
    /// and Inbound at build time (no runtime thread to recv);
    /// Outbound is permitted and lazy-activates per Chain 17.
    pub direction: BridgeDirection,
}

/// Bridge direction declaration per Chain 19.
///
/// - `Both` (default): the bridge sends outbound (filter-matching
///   processor output via `bridge.send_event`) AND receives inbound
///   (recv thread spawned by the runtime). Requires a runtime
///   thread; rejected by Inline at build time.
/// - `Outbound`: the bridge only sends. No recv thread is spawned.
///   Compatible with all execution models including Inline.
/// - `Inbound`: the bridge only receives. The send path is not
///   exercised. Rejected by Inline at build time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BridgeDirection {
    #[default]
    Both,
    Outbound,
    Inbound,
}

impl<T: Event> BridgeConfig<T> {
    pub fn transport_factory(
        &mut self,
        factory: Arc<dyn Fn() -> Result<Box<dyn BridgeTransport>, BoxError> + Send + Sync>,
    ) -> &mut Self {
        self.transport_factory = Some(factory);
        self
    }
    pub fn codec(&mut self, codec: Arc<dyn BridgeCodec<T>>) -> &mut Self {
        self.codec = Some(codec);
        self
    }
    pub fn filter(&mut self, filter: Arc<dyn Fn(&T) -> bool + Send + Sync>) -> &mut Self {
        self.filter = Some(filter);
        self
    }
    #[cfg(feature = "signing")]
    pub fn signing(&mut self, config: SigningConfig) -> &mut Self {
        self.signing = Some(config);
        self
    }
    /// Per Chain 19: declare the bridge's direction. Default is
    /// `BridgeDirection::Both`; call this with `Outbound` to make
    /// the bridge compatible with Inline arks (no recv thread).
    pub fn direction(&mut self, direction: BridgeDirection) -> &mut Self {
        self.direction = direction;
        self
    }
}

impl<T: Event> Default for BridgeConfig<T> {
    fn default() -> Self {
        Self {
            transport_factory: None,
            codec: None,
            filter: None,
            #[cfg(feature = "signing")]
            signing: None,
            buffer_size: 1024,
            drop_policy: DropPolicy::DropOldest,
            handshake: BridgeHandshake::None,
            direction: BridgeDirection::Both,
        }
    }
}

impl<T: Event> Clone for BridgeConfig<T> {
    fn clone(&self) -> Self {
        Self {
            transport_factory: self.transport_factory.as_ref().map(Arc::clone),
            codec: self.codec.as_ref().map(Arc::clone),
            filter: self.filter.as_ref().map(Arc::clone),
            #[cfg(feature = "signing")]
            signing: self.signing.clone(),
            buffer_size: self.buffer_size,
            drop_policy: self.drop_policy.clone(),
            handshake: self.handshake.clone(),
            direction: self.direction,
        }
    }
}

// ── Bridge Handshake ───────────────��─────────────────────

pub enum BridgeHandshake {
    None,
    #[cfg(feature = "signing")]
    MutualAuth,
    Custom(Arc<dyn HandshakeProtocol>),
}

impl Clone for BridgeHandshake {
    fn clone(&self) -> Self {
        match self {
            Self::None => Self::None,
            #[cfg(feature = "signing")]
            Self::MutualAuth => Self::MutualAuth,
            Self::Custom(p) => Self::Custom(Arc::clone(p)),
        }
    }
}

impl std::fmt::Debug for BridgeHandshake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "None"),
            #[cfg(feature = "signing")]
            Self::MutualAuth => write!(f, "MutualAuth"),
            Self::Custom(_) => write!(f, "Custom(...)"),
        }
    }
}

// ── Signing Config ──────────────────────��────────────────

#[cfg(feature = "signing")]
#[derive(Clone)]
pub struct SigningConfig {
    pub signing_key: ed25519_dalek::SigningKey,
    pub trusted_keys: HashMap<[u8; 32], ed25519_dalek::VerifyingKey>,
    pub replay_window: usize,
}

#[cfg(feature = "signing")]
impl std::fmt::Debug for SigningConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigningConfig")
            .field("trusted_keys_count", &self.trusted_keys.len())
            .field("replay_window", &self.replay_window)
            .finish_non_exhaustive()
    }
}

// ── Judgment Config ──────────────────────────���───────────

pub struct JudgmentConfig<T: Event> {
    pub model: Option<Arc<dyn JudgmentModelConfig>>,
    pub confidence_threshold: f32,
    pub classifier:
        Option<Arc<dyn Fn(&T) -> Option<(Classification, JudgmentContext)> + Send + Sync>>,
    pub verdict_mapper: Option<Arc<dyn Fn(Verdict, &T) -> T + Send + Sync>>,
    pub fallback: JudgmentFallback,
    pub validation: Option<JudgmentValidation>,
}

impl<T: Event> JudgmentConfig<T> {
    pub fn model(&mut self, config: Arc<dyn JudgmentModelConfig>) -> &mut Self {
        self.model = Some(config);
        self
    }
    pub fn confidence_threshold(&mut self, threshold: f32) -> &mut Self {
        self.confidence_threshold = threshold;
        self
    }
    pub fn classifier(
        &mut self,
        f: impl Fn(&T) -> Option<(Classification, JudgmentContext)> + Send + Sync + 'static,
    ) -> &mut Self {
        self.classifier = Some(Arc::new(f));
        self
    }
    pub fn verdict_mapper(
        &mut self,
        f: impl Fn(Verdict, &T) -> T + Send + Sync + 'static,
    ) -> &mut Self {
        self.verdict_mapper = Some(Arc::new(f));
        self
    }
    pub fn fallback(&mut self, fallback: JudgmentFallback) -> &mut Self {
        self.fallback = fallback;
        self
    }
}

impl<T: Event> Default for JudgmentConfig<T> {
    fn default() -> Self {
        Self {
            model: None,
            confidence_threshold: 0.85,
            classifier: None,
            verdict_mapper: None,
            fallback: JudgmentFallback::ReturnUncertain,
            validation: None,
        }
    }
}

impl<T: Event> Clone for JudgmentConfig<T> {
    fn clone(&self) -> Self {
        Self {
            model: self.model.as_ref().map(Arc::clone),
            confidence_threshold: self.confidence_threshold,
            classifier: self.classifier.as_ref().map(Arc::clone),
            verdict_mapper: self.verdict_mapper.as_ref().map(Arc::clone),
            fallback: self.fallback.clone(),
            validation: self.validation.clone(),
        }
    }
}

pub enum JudgmentFallback {
    ReturnUncertain,
    EscalateViaBridge {
        bridge_name: String,
    },
    Kill,
    Custom(
        Arc<dyn Fn(JudgmentContext) -> Result<Verdict, crate::error::JudgmentError> + Send + Sync>,
    ),
}

impl Clone for JudgmentFallback {
    fn clone(&self) -> Self {
        match self {
            Self::ReturnUncertain => Self::ReturnUncertain,
            Self::EscalateViaBridge { bridge_name } => Self::EscalateViaBridge {
                bridge_name: bridge_name.clone(),
            },
            Self::Kill => Self::Kill,
            Self::Custom(f) => Self::Custom(Arc::clone(f)),
        }
    }
}

impl std::fmt::Debug for JudgmentFallback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReturnUncertain => write!(f, "ReturnUncertain"),
            Self::EscalateViaBridge { bridge_name } => {
                write!(f, "EscalateViaBridge({bridge_name})")
            }
            Self::Kill => write!(f, "Kill"),
            Self::Custom(_) => write!(f, "Custom(...)"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct JudgmentValidation {
    pub check_label_in_graph: bool,
    pub max_embedding_distance: Option<f32>,
}

// ── Telemetry Config ─────────────────────────────────────

pub struct TelemetryConfig {
    pub operational: Option<Arc<dyn crate::traits::OperationalTelemetry>>,
    pub data: Option<Arc<dyn crate::traits::DataTelemetry>>,
    pub operational_cadence: Duration,
}

impl TelemetryConfig {
    pub fn operational(
        &mut self,
        t: impl crate::traits::OperationalTelemetry + 'static,
    ) -> &mut Self {
        self.operational = Some(Arc::new(t));
        self
    }
    pub fn data(&mut self, t: impl crate::traits::DataTelemetry + 'static) -> &mut Self {
        self.data = Some(Arc::new(t));
        self
    }
    pub fn operational_cadence(&mut self, cadence: Duration) -> &mut Self {
        self.operational_cadence = cadence;
        self
    }
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            operational: None,
            data: None,
            operational_cadence: Duration::from_secs(10),
        }
    }
}

impl Clone for TelemetryConfig {
    fn clone(&self) -> Self {
        Self {
            operational: self.operational.as_ref().map(Arc::clone),
            data: self.data.as_ref().map(Arc::clone),
            operational_cadence: self.operational_cadence,
        }
    }
}

// ── Policy Config ────────────────────���───────────────────

#[cfg(feature = "policy")]
pub struct PolicyConfig<T: Event> {
    pub publish_check: Arc<dyn Fn(&str, &T) -> bool + Send + Sync>,
    pub subscribe_check: Arc<dyn Fn(&str, &str) -> bool + Send + Sync>,
}

#[cfg(feature = "policy")]
impl<T: Event> PolicyConfig<T> {
    pub fn publish_check(
        &mut self,
        f: impl Fn(&str, &T) -> bool + Send + Sync + 'static,
    ) -> &mut Self {
        self.publish_check = Arc::new(f);
        self
    }
    pub fn subscribe_check(
        &mut self,
        f: impl Fn(&str, &str) -> bool + Send + Sync + 'static,
    ) -> &mut Self {
        self.subscribe_check = Arc::new(f);
        self
    }
}

#[cfg(feature = "policy")]
impl<T: Event> Clone for PolicyConfig<T> {
    fn clone(&self) -> Self {
        Self {
            publish_check: Arc::clone(&self.publish_check),
            subscribe_check: Arc::clone(&self.subscribe_check),
        }
    }
}
