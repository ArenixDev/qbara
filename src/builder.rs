use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::config::{
    AnalysisConfig, BridgeConfig, BusConfig, ExecutionModel, JudgmentConfig, MemoryConfig,
    SignalConfig, TelemetryConfig,
};
use crate::contract::{
    Contract, DataResidency, ExfilPolicy, IdlePolicy, SigningRequirement, StorageEncryption,
    WakeTrigger,
};
use crate::envelope::{Envelope, EventOrigin};
use crate::error::{BuildError, ErrorConfig, LifecycleError, ProcessorError, QBaraError};
use crate::event::Event;
use crate::processor::context::{ChainSender, ProcessorContext};
use crate::processor::entry::ProcessorEntry;
use crate::runtime::lifecycle::{ControlHandle, LifecycleManager};
use crate::runtime::state::RuntimeState;
use crate::signal::bus::Bus;
use crate::signal::pattern::compile_pattern;
use crate::signal::publisher::PublishSender;
use crate::signal::{Publisher, Subscription};
use crate::traits::{InterceptAction, Interceptor, SeedVerifier};
use crate::types::{BusStats, LifecycleState, ProcessResult};

/// Builder for constructing a `QBara<T>` runtime. Stores all config as Options.
/// `.build()` validates all constraints and returns `Result<QBara<T>, BuildError>`.
pub struct QBaraBuilder<T: Event> {
    execution: Option<ExecutionModel>,
    signal_config: Option<SignalConfig<T>>,
    memory_config: Option<MemoryConfig>,
    analysis_config: Option<AnalysisConfig>,
    judgment_config: Option<JudgmentConfig<T>>,
    processors: Vec<ProcessorEntry<T>>,
    interceptors: Vec<Arc<dyn Interceptor<T>>>,
    contract: Option<Contract>,
    error_config: Option<ErrorConfig>,
    bridges: Vec<(String, BridgeConfig<T>)>,
    telemetry: Option<TelemetryConfig>,
    seed_verifier: Option<Arc<dyn SeedVerifier>>,
    /// Per Chain 18 / 04_runtime.md "Event marshaling": the codec
    /// used by WASM processors to marshal `T` events across the
    /// WASM boundary. Set via `.wasm_codec()`. `.wasm_processor()`
    /// without a prior `.wasm_codec()` is `BuildError::WasmCodecMissing`.
    #[cfg(feature = "wasm")]
    wasm_codec: Option<Arc<dyn crate::traits::BridgeCodec<T>>>,
    /// WASM processor entries registered via `.wasm_processor(pattern,
    /// module_name)`. Compiled eagerly during `.build()` (Inline) or
    /// `.spawn()` (SingleThread/WorkerPool); module bytecode is
    /// fetched from the loaded seed by name.
    #[cfg(feature = "wasm")]
    wasm_processors: Vec<(String, String, Vec<crate::capability::Capability>)>,
    /// Deployer's CapabilityPolicy. Intersected with each WASM
    /// processor's seed manifest at compilation time per Chain 18.
    /// Default: empty (grants nothing). Set via `.capability_policy()`.
    #[cfg(feature = "wasm")]
    capability_policy: crate::capability::CapabilityPolicy,
}

impl<T: Event> QBaraBuilder<T> {
    /// Create a new builder with all fields defaulted to None/empty.
    pub fn new() -> Self {
        Self {
            execution: None,
            signal_config: None,
            memory_config: None,
            analysis_config: None,
            judgment_config: None,
            processors: Vec::new(),
            interceptors: Vec::new(),
            contract: None,
            error_config: None,
            bridges: Vec::new(),
            telemetry: None,
            seed_verifier: None,
            #[cfg(feature = "wasm")]
            wasm_codec: None,
            #[cfg(feature = "wasm")]
            wasm_processors: Vec::new(),
            #[cfg(feature = "wasm")]
            capability_policy: crate::capability::CapabilityPolicy::default(),
        }
    }

    /// Set the execution model (Inline, SingleThread, or WorkerPool).
    pub fn execution(&mut self, model: ExecutionModel) -> &mut Self {
        self.execution = Some(model);
        self
    }

    /// Configure signal routing via closure. The closure receives a mutable
    /// reference to `SignalConfig<T>` for in-place configuration.
    pub fn signal(&mut self, f: impl FnOnce(&mut SignalConfig<T>)) -> &mut Self {
        let mut config = self.signal_config.take().unwrap_or_default();
        f(&mut config);
        self.signal_config = Some(config);
        self
    }

    /// Configure the memory subsystem (encoder, persistence, graph) via closure.
    pub fn memory(&mut self, f: impl FnOnce(&mut MemoryConfig)) -> &mut Self {
        let mut config = self.memory_config.take().unwrap_or_default();
        f(&mut config);
        self.memory_config = Some(config);
        self
    }

    /// Configure analysis thresholds and behavior via closure.
    pub fn analysis(&mut self, f: impl FnOnce(&mut AnalysisConfig)) -> &mut Self {
        let mut config = self.analysis_config.take().unwrap_or_default();
        f(&mut config);
        self.analysis_config = Some(config);
        self
    }

    /// Configure the judgment layer via closure.
    pub fn judgment(&mut self, f: impl FnOnce(&mut JudgmentConfig<T>)) -> &mut Self {
        let mut config = self.judgment_config.take().unwrap_or_default();
        f(&mut config);
        self.judgment_config = Some(config);
        self
    }

    /// Configure per-category error policies via closure.
    pub fn errors(&mut self, f: impl FnOnce(&mut ErrorConfig)) -> &mut Self {
        let mut config = self.error_config.take().unwrap_or_default();
        f(&mut config);
        self.error_config = Some(config);
        self
    }

    /// Set the contract governing this ark's resource ceiling and policies.
    pub fn contract(&mut self, contract: Contract) -> &mut Self {
        self.contract = Some(contract);
        self
    }

    /// Register a native processor closure with a topic pattern.
    /// The pattern is compiled to a filter closure using the topic pattern syntax:
    /// `"*"` matches all, `"foo.*"` is prefix match, otherwise exact match.
    ///
    /// Per Chain 18 / D-Wasm-4: native and WASM processors coexist
    /// in registration order. This call wraps the closure as a
    /// `ProcessorHandler::Native` variant.
    pub fn processor(
        &mut self,
        pattern: &str,
        handler: impl Fn(&T, &ProcessorContext<T>) -> Result<Vec<T>, ProcessorError>
            + Send
            + Sync
            + 'static,
    ) -> &mut Self {
        let filter_fn = compile_pattern(pattern);
        let filter = Arc::from(move |event: &T| -> bool { filter_fn(event.topic()) });
        self.processors.push(ProcessorEntry {
            filter,
            handler: crate::processor::entry::ProcessorHandler::Native(Arc::new(handler)),
        });
        self
    }

    /// Set the codec used to marshal events across the WASM boundary.
    /// Per Chain 18 / 04_runtime.md "Event marshaling," this reuses
    /// the existing `BridgeCodec<T>` trait so deployers do not need
    /// to provide a second codec for WASM. The same codec instance
    /// can be shared with bridge configurations (BridgeCodec is
    /// `Send + Sync`).
    #[cfg(feature = "wasm")]
    pub fn wasm_codec(&mut self, codec: Arc<dyn crate::traits::BridgeCodec<T>>) -> &mut Self {
        self.wasm_codec = Some(codec);
        self
    }

    /// Register a WASM processor that resolves to a module stored in
    /// the loaded seed by `module_name`. The `manifest` is the seed-
    /// declared capability set for this processor; it is intersected
    /// with the deployer's `CapabilityPolicy` at compile time. Per
    /// Chain 18 / D-Wasm-5.
    ///
    /// Validation at `build()` / `spawn()`:
    /// - A `BridgeCodec<T>` must have been registered via `.wasm_codec()`,
    ///   else `BuildError::WasmCodecMissing`.
    /// - The named module must exist in the loaded seed's `wasm_modules`
    ///   table, else `BuildError::WasmModuleNotFound { name }`.
    /// - The bytecode must compile cleanly under Wasmtime, else
    ///   `BuildError::WasmCompilationFailed { module_name, source }`.
    /// - Every method capability in the intersected effective set
    ///   must have a host binding shipped in this qBara version,
    ///   else `BuildError::WasmHostBindingMissing { capability }`.
    ///   v0.3 ships encode + classify + publish + lookup; remaining
    ///   methods land in subsequent commits per D-Wasm-9.
    #[cfg(feature = "wasm")]
    pub fn wasm_processor(
        &mut self,
        pattern: &str,
        module_name: &str,
        manifest: Vec<crate::capability::Capability>,
    ) -> &mut Self {
        let _ = pattern; // pattern compilation happens at build time
        self.wasm_processors
            .push((pattern.to_string(), module_name.to_string(), manifest));
        self
    }

    /// Set the deployer's CapabilityPolicy for WASM processors. Per
    /// Chain 18 / D-Wasm-6: granted capabilities are stored as
    /// supplied; category shortcuts (Read/Write/Graph) expand at
    /// intersection time, not at construction.
    #[cfg(feature = "wasm")]
    pub fn capability_policy(&mut self, policy: crate::capability::CapabilityPolicy) -> &mut Self {
        self.capability_policy = policy;
        self
    }

    /// Register an interceptor for event interception on publish and bridge out.
    pub fn interceptor(&mut self, interceptor: Arc<dyn Interceptor<T>>) -> &mut Self {
        self.interceptors.push(interceptor);
        self
    }

    /// Configure a named bridge via closure.
    pub fn bridge(&mut self, name: &str, f: impl FnOnce(&mut BridgeConfig<T>)) -> &mut Self {
        let mut config = BridgeConfig::default();
        f(&mut config);
        self.bridges.push((name.to_string(), config));
        self
    }

    /// Configure telemetry via closure.
    pub fn telemetry(&mut self, f: impl FnOnce(&mut TelemetryConfig)) -> &mut Self {
        let mut config = self.telemetry.take().unwrap_or_default();
        f(&mut config);
        self.telemetry = Some(config);
        self
    }

    /// Set a custom seed verifier for signed seed verification.
    pub fn seed_verifier(&mut self, verifier: Arc<dyn SeedVerifier>) -> &mut Self {
        self.seed_verifier = Some(verifier);
        self
    }

    /// Validate all constraints and construct the `QBara<T>` runtime.
    pub fn build(&mut self) -> Result<QBara<T>, BuildError> {
        let execution = self.execution.unwrap_or(ExecutionModel::Inline);
        let mut contract = self.contract.take().unwrap_or_else(Contract::defaults);

        // Assign a unique ark_id via UUIDv7.
        contract.ark_id = uuid::Uuid::now_v7();

        let signal_config = self.signal_config.take().unwrap_or_default();
        let error_config = self.error_config.take().unwrap_or_default();
        let memory_config = self.memory_config.take();
        let analysis_config = self.analysis_config.take();
        let judgment_config = self.judgment_config.take();
        let telemetry_config = self.telemetry.take();

        // ── Execution Model Constraints ─────────────────────

        // Per Chain 19: Inline mode rejects bridges declared as
        // Inbound or Both (both imply a recv thread which Inline
        // cannot provide). Outbound-only bridges are accepted; they
        // lazy-activate on first forwarded event per Chain 17.
        if execution == ExecutionModel::Inline {
            for (name, cfg) in &self.bridges {
                use crate::config::BridgeDirection;
                if !matches!(cfg.direction, BridgeDirection::Outbound) {
                    return Err(BuildError::IncompatibleExecution {
                        reason: format!(
                            "Inline mode bridge '{name}' has direction {:?}; only \
                             BridgeDirection::Outbound is permitted (Inline has no \
                             runtime thread to poll BridgeTransport::recv). Set \
                             cfg.direction(BridgeDirection::Outbound) to make this \
                             bridge Inline-compatible.",
                            cfg.direction
                        ),
                    });
                }
            }
        }

        // Inline + IdlePolicy other than AlwaysHot is not supported.
        if execution == ExecutionModel::Inline {
            if !matches!(contract.idle_policy, IdlePolicy::AlwaysHot) {
                return Err(BuildError::IncompatibleExecution {
                    reason: "Inline mode requires IdlePolicy::AlwaysHot (no timer loop for idle detection)".to_string(),
                });
            }
        }

        // ExfilPolicy::Nothing + any bridge is contradictory.
        if contract.exfil_policy == ExfilPolicy::Nothing && !self.bridges.is_empty() {
            return Err(BuildError::IncompatibleBridge {
                reason: "ExfilPolicy::Nothing prohibits all bridges".to_string(),
            });
        }

        // DataResidency::Ephemeral + WarmConfig::file() is contradictory.
        // We cannot inspect the trait object to determine if a file-backed warm
        // tier is configured; that validation is deferred to the PersistenceConfig
        // implementation's build() method.

        // DataResidency::LocalOnly + any bridge is contradictory.
        if matches!(contract.data_residency, DataResidency::LocalOnly) && !self.bridges.is_empty() {
            return Err(BuildError::IncompatibleBridge {
                reason: "DataResidency::LocalOnly prohibits bridges".to_string(),
            });
        }

        // Judgment requires Analysis.
        if judgment_config.is_some() && analysis_config.is_none() {
            return Err(BuildError::MissingDependency {
                capability: "judgment".to_string(),
                requires: "analysis".to_string(),
            });
        }

        // Analysis requires Persistence.
        if analysis_config.is_some() {
            let has_persistence = memory_config
                .as_ref()
                .map_or(false, |m| m.persistence.is_some());
            if !has_persistence {
                return Err(BuildError::MissingDependency {
                    capability: "analysis".to_string(),
                    requires: "memory with persistence".to_string(),
                });
            }
        }

        // SigningRequirement::Custom requires a SeedVerifier.
        if matches!(contract.seed_signing, SigningRequirement::Custom)
            && self.seed_verifier.is_none()
        {
            return Err(BuildError::MissingDependency {
                capability: "SigningRequirement::Custom".to_string(),
                requires: "seed_verifier".to_string(),
            });
        }

        // Memory with no sub-components is a configuration error.
        if let Some(ref mem) = memory_config {
            if mem.encoder.is_none() && mem.persistence.is_none() && mem.graph.is_none() {
                return Err(BuildError::MissingDependency {
                    capability: "memory".to_string(),
                    requires: "at least one sub-component (encoder, persistence, or graph)"
                        .to_string(),
                });
            }
        }

        // StorageEncryption::Ephemeral checks.
        if matches!(contract.storage_encryption, StorageEncryption::Ephemeral) {
            #[cfg(not(feature = "persistence"))]
            {
                return Err(BuildError::ContractViolation {
                    reason: "StorageEncryption::Ephemeral requires the 'persistence' feature"
                        .to_string(),
                });
            }
        }

        // Validate bridge configs: each bridge needs a codec and filter.
        for (name, bridge_cfg) in &self.bridges {
            if bridge_cfg.codec.is_none() {
                return Err(BuildError::IncompatibleBridge {
                    reason: format!("bridge '{name}' requires a codec"),
                });
            }
            if bridge_cfg.filter.is_none() {
                return Err(BuildError::IncompatibleBridge {
                    reason: format!("bridge '{name}' requires an explicit filter"),
                });
            }
            // MutualAuth requires signing feature and SigningConfig.
            #[cfg(feature = "signing")]
            {
                if matches!(
                    bridge_cfg.handshake,
                    crate::config::BridgeHandshake::MutualAuth
                ) {
                    if bridge_cfg.signing.is_none() {
                        return Err(BuildError::IncompatibleBridge {
                            reason: format!(
                                "bridge '{name}' uses MutualAuth but has no SigningConfig"
                            ),
                        });
                    }
                }
            }
        }

        // ── Feature Flag Contradiction Checks ──────────────────

        // WorkerPool(0) is meaningless.
        if matches!(execution, ExecutionModel::WorkerPool(0)) {
            return Err(BuildError::IncompatibleExecution {
                reason: "WorkerPool(0) has zero workers; use SingleThread or a positive count"
                    .to_string(),
            });
        }

        // BridgeEvent wake trigger + PageAfter is contradictory: paged arks tear
        // down the bus, so bridge events can't wake them.
        if !self.bridges.is_empty() {
            for trigger in &contract.wake_triggers {
                if matches!(trigger, WakeTrigger::BridgeEvent) {
                    if matches!(contract.idle_policy, IdlePolicy::PageAfter(_)) {
                        return Err(BuildError::IncompatibleIdlePolicy {
                            reason:
                                "BridgeEvent wake trigger is incompatible with PageAfter \
                                     (paged arks tear down the bus; bridge events cannot wake them)"
                                    .to_string(),
                        });
                    }
                }
            }
        }

        // no-signing + TrustPolicy requiring signatures is contradictory.
        // When the signing feature is disabled, signed seeds cannot be verified.
        #[cfg(feature = "no-signing")]
        {
            if matches!(
                contract.seed_signing,
                SigningRequirement::Required | SigningRequirement::Custom
            ) {
                return Err(BuildError::ContractViolation {
                    reason: "seed signing requirement is Required or Custom but the \
                             'no-signing' feature is enabled; signatures cannot be verified"
                        .to_string(),
                });
            }
        }

        // Per Chain 18 / 04_runtime.md "CPU Fuel Metering":
        // max_cpu_fuel = Some(0) means "unlimited" and requires the
        // unlimited-fuel feature flag as a deliberate safety gate.
        #[cfg(not(feature = "unlimited-fuel"))]
        {
            if matches!(contract.max_cpu_fuel, Some(0)) {
                return Err(BuildError::IncompatibleExecution {
                    reason: "max_cpu_fuel = Some(0) means unlimited and requires \
                             features = [\"unlimited-fuel\"]; configure a finite \
                             limit or enable the feature"
                        .to_string(),
                });
            }
        }

        // ── Construct encoder, persistence, graph from configs ──

        let encoder = if let Some(ref mem) = memory_config {
            if let Some(ref enc_config) = mem.encoder {
                Some(enc_config.build().map_err(BuildError::EncoderLoadFailed)?)
            } else {
                None
            }
        } else {
            None
        };

        let store = if let Some(ref mem) = memory_config {
            if let Some(ref persist_config) = mem.persistence {
                Some(
                    persist_config
                        .build()
                        .map_err(|e| BuildError::ContractViolation {
                            reason: format!("persistence backend build failed: {e}"),
                        })?,
                )
            } else {
                None
            }
        } else {
            None
        };

        let graph = if let Some(ref mem) = memory_config {
            if let Some(ref graph_config) = mem.graph {
                if let Some(ref factory) = graph_config.factory {
                    Some(factory(None).map_err(BuildError::GraphLoadFailed)?)
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        // ── Compile + register WASM processors (Chain 18) ────
        //
        // For each .wasm_processor() registration: look up the
        // module bytecode in the seed via store.load_wasm_module();
        // intersect the seed manifest with the deployer's
        // CapabilityPolicy; verify the effective set's methods are
        // all covered by v0.3 host bindings; compile via
        // WasmProcessor::compile; push as ProcessorHandler::Wasm
        // into self.processors so the existing dispatch path picks
        // it up alongside native handlers.
        #[cfg(feature = "wasm")]
        {
            if !self.wasm_processors.is_empty() {
                let codec = self
                    .wasm_codec
                    .as_ref()
                    .cloned()
                    .ok_or(BuildError::WasmCodecMissing)?;
                let store_ref = store
                    .as_ref()
                    .ok_or_else(|| BuildError::ContractViolation {
                        reason: ".wasm_processor() requires a memory persistence backend \
                                 to load module bytecode from the seed"
                            .to_string(),
                    })?;
                let policy = self.capability_policy.clone();
                // Per Chain 18 fuel metering: Wasmtime requires
                // `consume_fuel(true)` on the Engine config for
                // `Store::set_fuel` and instruction-counting to work.
                // Without it, set_fuel returns an error and the fuel
                // ceiling becomes a no-op. Always enable; the
                // `unlimited-fuel` feature flag still gates whether
                // the deployer can opt into max_cpu_fuel = Some(0).
                let mut engine_cfg = wasmtime::Config::new();
                engine_cfg.consume_fuel(true);
                let engine = wasmtime::Engine::new(&engine_cfg).map_err(|e| {
                    BuildError::WasmCompilationFailed {
                        module_name: "<engine init>".to_string(),
                        source: format!("engine init: {e}").into(),
                    }
                })?;
                let registrations = std::mem::take(&mut self.wasm_processors);
                for (pattern, module_name, manifest) in registrations {
                    let bytecode = store_ref
                        .load_wasm_module(&module_name)
                        .map_err(|e| BuildError::ContractViolation {
                            reason: format!("WASM module '{module_name}' lookup failed: {e}"),
                        })?
                        .ok_or_else(|| BuildError::WasmModuleNotFound {
                            name: module_name.clone(),
                        })?;
                    let effective = crate::capability::intersect(&manifest, &policy);
                    // v0.3 host binding scope check (Chain 18 / D-Wasm-9):
                    // every method in the effective set must have a host
                    // binding shipped in this version. Surface unknowns
                    // as WasmHostBindingMissing so deployers know up
                    // front whether the seed is shippable.
                    let supported = [
                        crate::capability::MethodCapability::Encode,
                        crate::capability::MethodCapability::EncodeBatch,
                        crate::capability::MethodCapability::Classify,
                        crate::capability::MethodCapability::Publish,
                        crate::capability::MethodCapability::Lookup,
                        crate::capability::MethodCapability::LookupAt,
                        crate::capability::MethodCapability::StoreBlob,
                        crate::capability::MethodCapability::StoreEmbedding,
                        crate::capability::MethodCapability::StoreEmbeddingWithTtl,
                        crate::capability::MethodCapability::StoreIndexed,
                        crate::capability::MethodCapability::StoreIndexedTemporal,
                        crate::capability::MethodCapability::Similar,
                        crate::capability::MethodCapability::Related,
                        crate::capability::MethodCapability::SemanticWalk,
                        crate::capability::MethodCapability::Enriched,
                        crate::capability::MethodCapability::StorePair,
                        crate::capability::MethodCapability::LookupNearestPair,
                        crate::capability::MethodCapability::InvalidateSubgraph,
                        crate::capability::MethodCapability::RetroactiveFlag,
                        crate::capability::MethodCapability::Delete,
                        crate::capability::MethodCapability::AddNode,
                        crate::capability::MethodCapability::AddEdge,
                        crate::capability::MethodCapability::DeleteNode,
                        crate::capability::MethodCapability::Neighbors,
                        crate::capability::MethodCapability::WeightedNeighbors,
                        crate::capability::MethodCapability::LoadNodeData,
                        crate::capability::MethodCapability::SetBaggage,
                        crate::capability::MethodCapability::GetBaggage,
                    ];
                    for m in &effective.methods {
                        if !supported.contains(m) {
                            return Err(BuildError::WasmHostBindingMissing {
                                capability: format!("{m:?}"),
                            });
                        }
                    }
                    let processor = crate::processor::wasm::WasmProcessor::compile(
                        module_name.clone(),
                        engine.clone(),
                        &bytecode,
                        effective,
                        contract.max_cpu_fuel,
                        // Per F-V03-4 fix: every WASM Store is built
                        // with StoreLimits memory_size = this cap.
                        contract.max_wasm_memory,
                        Arc::clone(&codec),
                        // Per Chain 18 LEAF: trap path reports dropped events
                        // via OperationalTelemetry. Pass the configured
                        // telemetry sink (if any) so the WASM processor can
                        // emit `report_event_dropped` on every trap.
                        telemetry_config
                            .as_ref()
                            .and_then(|t| t.operational.as_ref().map(Arc::clone)),
                    )
                    .map_err(|e| BuildError::WasmCompilationFailed {
                        module_name: module_name.clone(),
                        source: e,
                    })?;
                    let filter_fn = compile_pattern(&pattern);
                    let filter = Arc::from(move |event: &T| -> bool { filter_fn(event.topic()) });
                    self.processors.push(ProcessorEntry {
                        filter,
                        handler: crate::processor::entry::ProcessorHandler::Wasm(Arc::new(
                            processor,
                        )),
                    });
                }
            }
        }

        // ── Assemble Bus ────────────────────────────────────

        let bus_config = BusConfig::from(&signal_config);
        let bus = Bus::with_config(bus_config);

        // ── Inbound channel for threaded modes ──────────────

        let origin_counter = bus.origin_counter();

        let (inbound_tx, inbound_rx) = match execution {
            ExecutionModel::SingleThread | ExecutionModel::WorkerPool(_) => {
                let (tx, rx) =
                    crossbeam::channel::bounded::<Envelope<T>>(signal_config.default_buffer_size);
                (Some(tx), Some(rx))
            }
            ExecutionModel::Inline => (None, None),
        };

        // ── Assemble Publisher (for RuntimeState) ───────────

        let publish_sender = match &inbound_tx {
            Some(tx) => PublishSender::Channel(tx.clone()),
            None => PublishSender::Bus(bus.sender()),
        };

        let publisher = Publisher {
            sender: publish_sender,
            topic_configs: Arc::new(signal_config.topic_configs.clone()),
            default_buffer_size: signal_config.default_buffer_size,
            default_drop_policy: signal_config.default_drop_policy.clone(),
            origin_counter: Arc::clone(&origin_counter),
            // This Publisher is the substrate-internal one used by the
            // policy layer's Publisher::publish_as. Telemetry is wired
            // via the .publisher() entry point on QBara<T>; this internal
            // construction predates the v0.3.1 forge decision and is left
            // None for now to avoid double-counting through the policy
            // layer. Only the public `qbara.publisher()` Publisher fires
            // report_event_count.
            telemetry: None,
        };

        // ── RuntimeState ────────────────────────────────────

        let state = Arc::new(RuntimeState {
            encoder,
            store,
            graph,
            analysis_config: analysis_config.clone(),
            publisher,
        });

        // ── LifecycleManager ────────────────────────────────

        let lifecycle = Arc::new(LifecycleManager::new());

        lifecycle.transition(LifecycleState::Ready, LifecycleState::Ready);

        // ── Wrap shared fields in Arc ───────────────────────

        let processors = Arc::new(std::mem::take(&mut self.processors));
        let interceptors: Arc<Vec<Arc<dyn Interceptor<T>>>> =
            Arc::new(std::mem::take(&mut self.interceptors));
        let error_config = Arc::new(error_config);
        let signal_config = Arc::new(signal_config);
        let contract = Arc::new(contract);

        // Per Chain 19: Inline arks activate outbound bridges
        // eagerly during build() because there is no spawn()
        // lifecycle stage. Only Outbound direction is permitted
        // here (Both and Inbound were rejected upstream).
        let initial_active_bridges: Vec<Arc<crate::bridge::runtime::ActiveBridge<T>>> = {
            let mut activated = Vec::new();
            if execution == ExecutionModel::Inline {
                let bridge_telemetry: Option<Arc<crate::config::TelemetryConfig>> =
                    telemetry_config.as_ref().map(|t| Arc::new(t.clone()));
                for (name, cfg) in &self.bridges {
                    use crate::config::BridgeDirection;
                    if !matches!(cfg.direction, BridgeDirection::Outbound) {
                        // Already filtered upstream, but defensive.
                        continue;
                    }
                    let bridge = crate::bridge::runtime::activate_bridge(
                        name.clone(),
                        cfg,
                        bridge_telemetry.clone(),
                    )
                    .map_err(|source| BuildError::IncompatibleBridge {
                        reason: format!("bridge '{name}' activation failed: {source}"),
                    })?;
                    activated.push(Arc::new(bridge));
                }
            }
            activated
        };

        Ok(QBara {
            bus,
            state,
            contract,
            execution,
            processors,
            interceptors,
            error_config,
            judgment_config,
            telemetry: telemetry_config,
            bridges: Mutex::new(std::mem::take(&mut self.bridges)),
            active_bridges: Arc::new(Mutex::new(initial_active_bridges)),
            lifecycle,
            signal_config,
            inbound_tx,
            inbound_rx: Mutex::new(inbound_rx),
            thread_handles: Mutex::new(Vec::new()),
            origin_counter,
        })
    }
}

impl<T: Event> Clone for QBaraBuilder<T> {
    fn clone(&self) -> Self {
        Self {
            execution: self.execution,
            signal_config: self.signal_config.clone(),
            memory_config: self.memory_config.clone(),
            analysis_config: self.analysis_config.clone(),
            judgment_config: self.judgment_config.clone(),
            processors: self.processors.clone(),
            interceptors: self.interceptors.iter().map(Arc::clone).collect(),
            contract: self.contract.clone(),
            error_config: self.error_config.clone(),
            bridges: self.bridges.clone(),
            telemetry: self.telemetry.clone(),
            seed_verifier: self.seed_verifier.as_ref().map(Arc::clone),
            #[cfg(feature = "wasm")]
            wasm_codec: self.wasm_codec.as_ref().map(Arc::clone),
            #[cfg(feature = "wasm")]
            wasm_processors: self.wasm_processors.clone(),
            #[cfg(feature = "wasm")]
            capability_policy: self.capability_policy.clone(),
        }
    }
}

impl<T: Event> Default for QBaraBuilder<T> {
    fn default() -> Self {
        Self::new()
    }
}

pub struct QBara<T: Event> {
    bus: Bus<T>,
    state: Arc<RuntimeState<T>>,
    contract: Arc<Contract>,
    execution: ExecutionModel,
    processors: Arc<Vec<ProcessorEntry<T>>>,
    interceptors: Arc<Vec<Arc<dyn Interceptor<T>>>>,
    error_config: Arc<ErrorConfig>,
    judgment_config: Option<JudgmentConfig<T>>,
    telemetry: Option<TelemetryConfig>,
    bridges: Mutex<Vec<(String, BridgeConfig<T>)>>,
    /// Activated bridges, populated by spawn() per Chain 17. Each entry
    /// is shared between the spawned recv thread and the runtime worker
    /// loop's outbound forwarding path. Empty until spawn() succeeds.
    /// Wrapped in Mutex<Vec<...>> because activation populates and Drop
    /// drains; runtime threads only clone the inner Arc<ActiveBridge<T>>
    /// references and do not mutate the Vec.
    active_bridges: Arc<Mutex<Vec<Arc<crate::bridge::runtime::ActiveBridge<T>>>>>,
    lifecycle: Arc<LifecycleManager>,
    signal_config: Arc<SignalConfig<T>>,
    inbound_tx: Option<crossbeam::channel::Sender<Envelope<T>>>,
    inbound_rx: Mutex<Option<crossbeam::channel::Receiver<Envelope<T>>>>,
    thread_handles: Mutex<Vec<std::thread::JoinHandle<()>>>,
    origin_counter: Arc<AtomicU64>,
}

impl<T: Event> QBara<T> {
    pub fn builder() -> QBaraBuilder<T> {
        QBaraBuilder::new()
    }

    /// Async inline mode: process a single event on a blocking thread pool.
    /// Wraps the synchronous `process()` in `tokio::task::spawn_blocking()`
    /// so callers can `await` the result without blocking the async runtime.
    /// (Chain 12: `process_async` must share the sync code path.)
    #[cfg(feature = "async")]
    pub async fn process_async(self: &Arc<Self>, event: T) -> Result<ProcessResult<T>, QBaraError> {
        let ark = Arc::clone(self);
        tokio::task::spawn_blocking(move || ark.process(event))
            .await
            .map_err(|e| {
                QBaraError::Processor(crate::error::ProcessorError::ProcessingFailed(
                    e.to_string().into(),
                ))
            })?
    }

    pub fn process(&self, event: T) -> Result<ProcessResult<T>, QBaraError> {
        if self.execution != ExecutionModel::Inline {
            return Err(QBaraError::Lifecycle(
                LifecycleError::NotAvailableInInlineMode,
            ));
        }

        self.lifecycle
            .transition(LifecycleState::Ready, LifecycleState::Active);

        let event = match self.run_interceptors_publish(event) {
            Some(e) => e,
            None => {
                return Ok(ProcessResult { events: Vec::new() });
            }
        };

        // Report event publish to telemetry
        if let Some(ref telemetry) = self.telemetry {
            crate::telemetry::integration::report_publish(telemetry, event.topic());
        }

        let max_chain_depth = self.signal_config.max_chain_depth;

        let chain_deque: Arc<Mutex<VecDeque<Envelope<T>>>> = Arc::new(Mutex::new(VecDeque::new()));

        let origin_id = self.origin_counter.fetch_add(1, Ordering::Relaxed);
        let initial_envelope = Envelope {
            event: Arc::new(event),
            chain_depth: 0,
            origin_id,
            origin: EventOrigin::Local,
            processor_touched: false,
            timestamp: std::time::Instant::now(),
            baggage: std::collections::HashMap::new(),
        };

        {
            let mut deque = chain_deque.lock().unwrap();
            deque.push_back(initial_envelope);
        }

        let mut all_output: Vec<T> = Vec::new();

        loop {
            let envelope = {
                let mut deque = chain_deque.lock().unwrap();
                deque.pop_front()
            };

            let envelope = match envelope {
                Some(env) => env,
                None => break,
            };

            if envelope.chain_depth > max_chain_depth {
                continue;
            }

            let ctx = ProcessorContext {
                encoder: self.state.encoder.as_ref().map(Arc::clone),
                store: self.state.store.as_ref().map(Arc::clone),
                graph: self.state.graph.as_ref().map(Arc::clone),
                analysis_config: self.state.analysis_config.clone(),
                current_origin_id: envelope.origin_id,
                current_chain_depth: envelope.chain_depth,
                current_origin: envelope.origin.clone(),
                chain_sender: ChainSender::Inline(Arc::clone(&chain_deque)),
                baggage: Mutex::new(envelope.baggage.clone()),
                max_store_size: self.contract.max_store_size,
                max_graph_nodes: self.contract.max_graph_nodes,
                max_graph_edges: self.contract.max_graph_edges,
                telemetry: self.telemetry.clone(),
            };

            for proc_entry in self.processors.iter() {
                if (proc_entry.filter)(&envelope.event) {
                    match proc_entry.handler.invoke(&envelope.event, &ctx) {
                        Ok(result_events) => {
                            for result_event in result_events {
                                if let Some(evt) = self.run_interceptors_publish(result_event) {
                                    all_output.push(evt);
                                }
                            }
                        }
                        Err(_proc_err) => {}
                    }
                }
            }

            let _ = self.bus.deliver_envelope(envelope);
        }

        // Per Chain 19: forward outbound events to activated
        // Inline bridges. Per Chain 17 ordering: bus delivery
        // already happened (above); bridges are after.
        if !self.execution.is_threaded() {
            let bridges = self
                .active_bridges
                .lock()
                .map(|g| g.iter().map(Arc::clone).collect::<Vec<_>>())
                .unwrap_or_default();
            for evt in &all_output {
                for bridge in &bridges {
                    let _ = bridge.send_event(
                        evt,
                        &EventOrigin::Local,
                        true, // Inline outputs are processor outputs (chain-publish path)
                        &self.interceptors,
                    );
                }
            }
        }

        self.lifecycle
            .transition(LifecycleState::Active, LifecycleState::Ready);

        Ok(ProcessResult { events: all_output })
    }

    pub fn run(&self, source: impl Iterator<Item = T>) -> Result<(), QBaraError> {
        if self.execution != ExecutionModel::SingleThread {
            return Err(QBaraError::Lifecycle(
                LifecycleError::NotAvailableInInlineMode,
            ));
        }

        let rx = {
            let mut guard = self.inbound_rx.lock().unwrap();
            guard
                .take()
                .ok_or(QBaraError::Lifecycle(LifecycleError::AlreadyTerminated))?
        };

        // Start TTL timer
        let ttl_handle =
            crate::runtime::ttl::spawn_ttl_timer(&self.contract, Arc::clone(&self.lifecycle));
        if let Some(h) = ttl_handle {
            let mut handles = self.thread_handles.lock().unwrap();
            handles.push(h);
        }

        let mut source = source;

        crate::runtime::single_thread::run_single_thread_with_source(
            &mut source,
            rx,
            self.bus.clone(),
            Arc::clone(&self.state),
            Arc::clone(&self.processors),
            Arc::clone(&self.interceptors),
            Arc::clone(&self.error_config),
            Arc::clone(&self.lifecycle),
            Arc::clone(&self.signal_config),
            Arc::clone(&self.contract),
            Arc::clone(&self.origin_counter),
            Arc::clone(&self.active_bridges),
        );

        Ok(())
    }

    pub fn spawn(&self) -> Result<ControlHandle, QBaraError> {
        match self.execution {
            ExecutionModel::Inline => {
                return Err(QBaraError::Lifecycle(
                    LifecycleError::NotAvailableInInlineMode,
                ));
            }
            ExecutionModel::SingleThread => {}
            ExecutionModel::WorkerPool(_) => {}
        }

        let rx = {
            let mut guard = self.inbound_rx.lock().unwrap();
            guard
                .take()
                .ok_or(QBaraError::Lifecycle(LifecycleError::AlreadyTerminated))?
        };

        // ── Bridge activation (Chain 17) ────────────────────
        //
        // Activate each configured bridge in registration order:
        //   1. Invoke the transport factory.
        //   2. Run the optional handshake (None / MutualAuth / Custom).
        //   3. Spawn the recv thread, sharing the LifecycleManager kill
        //      flag and the inbound channel sender.
        //
        // On any failure: set the kill flag to tear down already-spawned
        // recv threads, join them, and return BridgeActivationFailed.
        // The ark is unrecoverable in that case (rx already consumed).
        //
        // Activation runs after rx.take() and before the TTL timer or
        // runtime thread are spawned. recv threads buffer events into
        // the inbound channel until the runtime worker picks them up;
        // there is no race because the channel is bounded but non-zero.
        {
            let inbound_tx = self.inbound_tx.as_ref().cloned().ok_or_else(|| {
                QBaraError::Lifecycle(LifecycleError::Build(BuildError::ContractViolation {
                    reason: "inbound_tx missing for non-Inline execution model".to_string(),
                }))
            })?;
            let kill_flag = self.lifecycle.kill_flag();
            // Per Chain 17 "Bridge Error Handling": bridge errors report
            // via OperationalTelemetry::report_bridge_failed if configured.
            // Wrap the TelemetryConfig in an Arc so each ActiveBridge can
            // hold a clone independently of the QBara<T> field.
            let bridge_telemetry: Option<Arc<crate::config::TelemetryConfig>> =
                self.telemetry.as_ref().map(|t| Arc::new(t.clone()));
            let bridge_configs = self.bridges.lock().unwrap();
            let mut activated: Vec<Arc<crate::bridge::runtime::ActiveBridge<T>>> = Vec::new();
            let mut recv_handles: Vec<std::thread::JoinHandle<()>> = Vec::new();
            for (name, config) in bridge_configs.iter() {
                match crate::bridge::runtime::activate_bridge(
                    name.clone(),
                    config,
                    bridge_telemetry.clone(),
                ) {
                    Ok(bridge) => {
                        let bridge_arc = Arc::new(bridge);
                        let handle = crate::bridge::runtime::spawn_bridge_recv_thread(
                            Arc::clone(&bridge_arc),
                            inbound_tx.clone(),
                            Arc::clone(&kill_flag),
                            Arc::clone(&self.origin_counter),
                        );
                        recv_handles.push(handle);
                        activated.push(bridge_arc);
                    }
                    Err(source) => {
                        // Tear down already-activated bridges. Per Chain 17,
                        // the kill flag is monotonic; setting it here puts
                        // the ark into an unrecoverable terminal state.
                        let failed_name = name.clone();
                        kill_flag.store(true, std::sync::atomic::Ordering::Release);
                        for h in recv_handles {
                            let _ = h.join();
                        }
                        drop(bridge_configs);
                        // Mirror state: ark is no longer Ready.
                        self.lifecycle.force_state(LifecycleState::Dead);
                        return Err(QBaraError::Lifecycle(
                            LifecycleError::BridgeActivationFailed {
                                name: failed_name,
                                source,
                            },
                        ));
                    }
                }
            }
            drop(bridge_configs);
            *self.active_bridges.lock().unwrap() = activated;
            let mut handles = self.thread_handles.lock().unwrap();
            handles.extend(recv_handles);
        }

        // Start TTL timer
        let ttl_handle =
            crate::runtime::ttl::spawn_ttl_timer(&self.contract, Arc::clone(&self.lifecycle));

        match self.execution {
            ExecutionModel::SingleThread => {
                let bus = self.bus.clone();
                let state = Arc::clone(&self.state);
                let processors = Arc::clone(&self.processors);
                let interceptors = Arc::clone(&self.interceptors);
                let error_config = Arc::clone(&self.error_config);
                let lifecycle = Arc::clone(&self.lifecycle);
                let signal_config = Arc::clone(&self.signal_config);
                let contract = Arc::clone(&self.contract);
                let origin_counter = Arc::clone(&self.origin_counter);
                let active_bridges = Arc::clone(&self.active_bridges);

                let handle = std::thread::Builder::new()
                    .name("qbara-runtime".to_string())
                    .spawn(move || {
                        crate::runtime::single_thread::run_single_thread_loop(
                            rx,
                            bus,
                            state,
                            processors,
                            interceptors,
                            error_config,
                            lifecycle,
                            signal_config,
                            contract,
                            origin_counter,
                            active_bridges,
                        );
                    })
                    .map_err(|e| {
                        QBaraError::Lifecycle(LifecycleError::Build(
                            BuildError::ContractViolation {
                                reason: format!("failed to spawn runtime thread: {e}"),
                            },
                        ))
                    })?;

                let mut handles = self.thread_handles.lock().unwrap();
                handles.push(handle);
                if let Some(h) = ttl_handle {
                    handles.push(h);
                }
            }
            ExecutionModel::WorkerPool(n) => {
                let worker_handles = crate::runtime::worker_pool::spawn_worker_pool(
                    n,
                    rx,
                    self.bus.clone(),
                    Arc::clone(&self.state),
                    Arc::clone(&self.processors),
                    Arc::clone(&self.interceptors),
                    Arc::clone(&self.error_config),
                    Arc::clone(&self.lifecycle),
                    Arc::clone(&self.signal_config),
                    Arc::clone(&self.contract),
                    Arc::clone(&self.origin_counter),
                    Arc::clone(&self.active_bridges),
                );

                let mut handles = self.thread_handles.lock().unwrap();
                handles.extend(worker_handles);
                if let Some(h) = ttl_handle {
                    handles.push(h);
                }
            }
            ExecutionModel::Inline => unreachable!(),
        }

        Ok(ControlHandle::new(Arc::clone(&self.lifecycle)))
    }

    pub fn publisher(&self) -> Result<Publisher<T>, LifecycleError> {
        if self.execution == ExecutionModel::Inline {
            return Err(LifecycleError::NotAvailableInInlineMode);
        }
        let tx = self
            .inbound_tx
            .as_ref()
            .ok_or(LifecycleError::AlreadyTerminated)?;
        Ok(Publisher {
            sender: PublishSender::Channel(tx.clone()),
            topic_configs: Arc::new(self.signal_config.topic_configs.clone()),
            default_buffer_size: self.signal_config.default_buffer_size,
            default_drop_policy: self.signal_config.default_drop_policy.clone(),
            origin_counter: Arc::clone(&self.origin_counter),
            // Per the v0.3.1 forge session: report_event_count fires
            // when the publisher accepts an event onto the inbound
            // channel (Enqueued). Pass the configured TelemetryConfig
            // (cloned into an Arc once, shared by every Publisher
            // handed out) so each publish() can fire telemetry.
            telemetry: self.telemetry.as_ref().map(|t| Arc::new(t.clone())),
        })
    }

    pub fn subscriber(&self, pattern: &str) -> Result<Subscription<T>, LifecycleError> {
        let filter = Bus::<T>::compile_topic_pattern(pattern);
        Ok(self.bus.subscribe(move |event: &T| filter(event)))
    }

    pub fn subscriber_group(
        &self,
        group: &str,
        pattern: &str,
    ) -> Result<Subscription<T>, LifecycleError> {
        let filter = Bus::<T>::compile_topic_pattern(pattern);
        Ok(self
            .bus
            .subscribe_group(group, move |event: &T| filter(event)))
    }

    pub fn control_handle(&self) -> ControlHandle {
        ControlHandle::new(Arc::clone(&self.lifecycle))
    }

    pub fn stats(&self) -> BusStats {
        self.bus.stats()
    }

    pub fn shutdown(&self, timeout: Duration) -> Result<(), LifecycleError> {
        self.lifecycle.shutdown(timeout)?;

        // Drop the inbound sender to unblock any recv
        // We cannot drop self.inbound_tx since we only have &self,
        // but the lifecycle kill flag will cause threads to exit.

        self.bus.drain_and_close(timeout);

        // Join thread handles with timeout
        let mut handles = self.thread_handles.lock().unwrap();
        for handle in handles.drain(..) {
            let _ = handle.join();
        }

        self.lifecycle.force_state(LifecycleState::Dead);
        Ok(())
    }

    fn run_interceptors_publish(&self, mut event: T) -> Option<T> {
        for interceptor in self.interceptors.iter() {
            match interceptor.on_publish(&event) {
                InterceptAction::Continue => {}
                InterceptAction::Drop => return None,
                InterceptAction::Transform(new_event) => {
                    event = new_event;
                }
            }
        }
        Some(event)
    }
}

impl<T: Event> Drop for QBara<T> {
    fn drop(&mut self) {
        self.lifecycle.set_kill();

        // Drop the inbound sender to unblock any recv on the channel
        self.inbound_tx.take();

        self.bus.drain_and_close(Duration::from_secs(1));

        // Join all thread handles with a brief timeout
        let mut handles = self.thread_handles.lock().unwrap();
        for handle in handles.drain(..) {
            let _ = handle.join();
        }

        self.lifecycle.force_state(LifecycleState::Dead);
    }
}
