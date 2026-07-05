//! WASM processor execution. Per Chain 18 / `docs/architecture/04_runtime.md`
//! "WASM Processor Activation Lifecycle" and "WASM Trap Handling."
//!
//! A `WasmProcessor<T>` wraps a compiled `wasmtime::Module` plus the
//! capability and fuel context. Each invocation:
//!
//! 1. Builds a fresh `wasmtime::Store<HostState<T>>` with the
//!    Engine's instance.
//! 2. Calls `Store::set_fuel(max_cpu_fuel)` if Some, per Chain 18
//!    fuel reset rule. None means unlimited Wasmtime default.
//! 3. Registers host functions for the methods present in
//!    `EffectiveCapabilities` (Step F adds the bindings; this
//!    skeleton registers none, matching the v0.3 commit chain).
//! 4. Instantiates the module against the configured Linker.
//! 5. Encodes the input event via the deployer's `BridgeCodec<T>`,
//!    allocates a buffer in linear memory via `qbara_alloc`,
//!    writes the bytes, calls `qbara_handle(ptr, len) -> i64`.
//! 6. Decodes the packed `(out_ptr, out_len)` and reads the result
//!    bytes from linear memory.
//! 7. Decodes the result buffer into a `Vec<T>` per the multi-event
//!    framing (`u32 count` then `(u32 len, bytes)*`).
//! 8. On any Wasmtime trap (fuel exhaustion, memory limit,
//!    division by zero, unreachable, host trap): drops the event,
//!    logs via tracing if enabled, returns `Ok(vec![])`. The Store
//!    is naturally dropped at function exit so the next invocation
//!    builds fresh per D-Wasm-8.

#![cfg(feature = "wasm")]

use std::sync::Arc;

use crate::capability::{EffectiveCapabilities, MethodCapability};
use crate::config::AnalysisConfig;
use crate::error::{BoxError, ProcessorError};
use crate::event::Event;
use crate::processor::context::ProcessorContext;
use crate::traits::{BridgeCodec, Encoder, GraphEngine, OperationalTelemetry, PersistenceBackend};
use crate::types::Classification;

/// Internal state attached to each Wasmtime `Store` for the
/// duration of one invocation. Holds the inputs the host bindings
/// read (effective capabilities, the codec for re-marshaling
/// events, the encoder + persistence + analysis pieces of
/// `ProcessorContext`) and a `published` Vec that `host_publish`
/// accumulates into.
///
/// HostState is constructed fresh per invocation and dropped when
/// the Store drops, matching D-Wasm-8: the WASM Store is rebuilt
/// on every dispatch so any potentially-corrupt state from a
/// previous invocation is gone.
pub(crate) struct HostState<T: Event> {
    pub effective_caps: EffectiveCapabilities,
    pub codec: Arc<dyn BridgeCodec<T>>,
    pub published: Vec<T>,
    pub encoder: Option<Arc<dyn Encoder>>,
    pub store: Option<Arc<dyn PersistenceBackend>>,
    pub graph: Option<Arc<dyn GraphEngine>>,
    pub analysis_config: Option<AnalysisConfig>,
    /// Shared baggage (request-scoped metadata, Chain 10) used by
    /// host_set_baggage and host_get_baggage. Cloned out of
    /// ProcessorContext at invoke start; flushed back at end so
    /// downstream stages see WASM-side mutations.
    pub baggage: std::collections::HashMap<String, Vec<u8>>,
    /// Per Contract.max_wasm_memory: bounds linear-memory growth on
    /// this Store. The Store's `limiter` callback (set in
    /// run_invocation) returns `&mut self.limits`, which Wasmtime
    /// queries on each `memory.grow` call. F-V03-4 fix.
    pub limits: wasmtime::StoreLimits,
}

/// Compiled WASM processor ready for invocation.
pub struct WasmProcessor<T: Event> {
    name: String,
    engine: wasmtime::Engine,
    module: wasmtime::Module,
    effective_caps: EffectiveCapabilities,
    max_cpu_fuel: Option<u64>,
    /// Per Contract.max_wasm_memory (F-V03-4 fix). When `Some(n)`,
    /// every Store created in run_invocation gets a StoreLimits
    /// with `memory_size(n)`. When `None`, no cap is enforced
    /// (linear memory bounded only by the WASM 32-bit address
    /// space).
    max_wasm_memory: Option<usize>,
    codec: Arc<dyn BridgeCodec<T>>,
    /// Per Chain 18 LEAF: on WASM trap the dropped event is reported
    /// via `OperationalTelemetry::report_event_dropped`. None when
    /// the deployer didn't configure telemetry; in that case the
    /// drop is silent (still recoverable), matching the trait-level
    /// "telemetry is a capability, not a requirement" article.
    operational_telemetry: Option<Arc<dyn OperationalTelemetry>>,
}

impl<T: Event> WasmProcessor<T> {
    /// Compile a WASM module from bytecode for use as a processor.
    /// Called eagerly during `ark.spawn()` per Chain 18.
    pub fn compile(
        name: String,
        engine: wasmtime::Engine,
        bytecode: &[u8],
        effective_caps: EffectiveCapabilities,
        max_cpu_fuel: Option<u64>,
        max_wasm_memory: Option<usize>,
        codec: Arc<dyn BridgeCodec<T>>,
        operational_telemetry: Option<Arc<dyn OperationalTelemetry>>,
    ) -> Result<Self, BoxError> {
        let module = wasmtime::Module::from_binary(&engine, bytecode)
            .map_err(|e| -> BoxError { format!("compile {name}: {e}").into() })?;
        // Validate required exports per the WASM Host Function ABI.
        Self::validate_exports(&module, &name)?;
        Ok(Self {
            name,
            engine,
            module,
            effective_caps,
            max_cpu_fuel,
            max_wasm_memory,
            codec,
            operational_telemetry,
        })
    }

    fn validate_exports(module: &wasmtime::Module, name: &str) -> Result<(), BoxError> {
        let needed = ["memory", "qbara_alloc", "qbara_free", "qbara_handle"];
        for n in needed {
            if module.get_export(n).is_none() {
                return Err(format!(
                    "WASM module '{name}' missing required export '{n}' \
                     (expected per 03_sdk.md \"WASM Host Function ABI\")"
                )
                .into());
            }
        }
        Ok(())
    }

    /// Returns the registered name for telemetry / diagnostics.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Invoke the WASM handler with one event. Per Chain 18 fuel
    /// is reset at the start of every invocation; per D-Wasm-8 a
    /// trap drops the event and returns `Ok(vec![])` so the ark
    /// continues processing the next event normally.
    pub fn invoke(&self, event: &T, ctx: &ProcessorContext<T>) -> Result<Vec<T>, ProcessorError> {
        let input_bytes = self
            .codec
            .encode(event)
            .map_err(|e| ProcessorError::ProcessingFailed(format!("wasm encode: {e}").into()))?;

        match self.run_invocation(&input_bytes, ctx) {
            Ok(out) => Ok(out),
            Err(InvocationError::Trapped(reason)) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: "qbara::wasm",
                    module = %self.name,
                    reason = %reason,
                    "WASM processor trapped; event dropped"
                );
                #[cfg(not(feature = "tracing"))]
                let _ = reason;
                if let Some(ref op) = self.operational_telemetry {
                    op.report_event_dropped(event.topic(), 1);
                }
                Ok(Vec::new())
            }
            Err(InvocationError::Codec(e)) => Err(ProcessorError::ProcessingFailed(
                format!("wasm codec: {e}").into(),
            )),
            Err(InvocationError::Setup(e)) => Err(ProcessorError::ProcessingFailed(
                format!("wasm setup: {e}").into(),
            )),
        }
    }

    fn run_invocation(
        &self,
        input: &[u8],
        ctx: &ProcessorContext<T>,
    ) -> Result<Vec<T>, InvocationError> {
        let initial_baggage = ctx.baggage.lock().map(|g| g.clone()).unwrap_or_default();

        // Per F-V03-4: build a StoreLimits that bounds WASM linear
        // memory growth. memory.grow past this cap traps; trap path
        // drops the event. When max_wasm_memory is None, we set an
        // effectively-unlimited limit (still finite in usize but
        // larger than the 4GB WASM 32-bit address space).
        let mem_cap = self.max_wasm_memory.unwrap_or(usize::MAX);
        let limits = wasmtime::StoreLimitsBuilder::new()
            .memory_size(mem_cap)
            .build();

        let mut store = wasmtime::Store::new(
            &self.engine,
            HostState::<T> {
                effective_caps: self.effective_caps.clone(),
                codec: Arc::clone(&self.codec),
                published: Vec::new(),
                encoder: ctx.encoder.as_ref().map(Arc::clone),
                store: ctx.store.as_ref().map(Arc::clone),
                graph: ctx.graph.as_ref().map(Arc::clone),
                analysis_config: ctx.analysis_config.clone(),
                baggage: initial_baggage,
                limits,
            },
        );

        // Wire the limiter so memory.grow consults StoreLimits.
        store.limiter(|state| &mut state.limits);

        // Per Chain 18: per-handler fuel reset. The Engine is
        // configured with `consume_fuel(true)` (see builder.rs), so
        // we MUST seed the Store with fuel on every dispatch — even
        // when the deployer left max_cpu_fuel = None — otherwise the
        // Store starts at 0 fuel and the first instruction traps.
        // None is interpreted per spec as "Wasmtime default
        // (unlimited)"; we model that with u64::MAX, effectively
        // 18 quintillion instructions per dispatch.
        let fuel = self.max_cpu_fuel.unwrap_or(u64::MAX);
        store
            .set_fuel(fuel)
            .map_err(|e| InvocationError::Setup(format!("set_fuel: {e}").into()))?;

        let mut linker = wasmtime::Linker::<HostState<T>>::new(&self.engine);
        // Per Chain 14: ungrantable capabilities are absent from the
        // host function table. We register each host binding only
        // when the effective set permits it. A module that imports
        // an absent function fails to instantiate at the next step.
        if self.effective_caps.allows(MethodCapability::Encode) {
            register_host_encode(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link encode: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Classify) {
            register_host_classify(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link classify: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Publish) {
            register_host_publish(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link publish: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Lookup) {
            register_host_lookup(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link lookup: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::EncodeBatch) {
            register_host_encode_batch(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link encode_batch: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::StoreBlob) {
            register_host_store_blob(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link store_blob: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::StoreEmbedding) {
            register_host_store_embedding(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link store_embedding: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::StoreIndexed) {
            register_host_store_indexed(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link store_indexed: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Similar) {
            register_host_similar(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link similar: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Delete) {
            register_host_delete(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link delete: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::AddNode) {
            register_host_add_node(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link add_node: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::AddEdge) {
            register_host_add_edge(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link add_edge: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::DeleteNode) {
            register_host_delete_node(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link delete_node: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Neighbors) {
            register_host_neighbors(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link neighbors: {e}").into()))?;
        }
        if self
            .effective_caps
            .allows(MethodCapability::WeightedNeighbors)
        {
            register_host_weighted_neighbors(&mut linker).map_err(|e| {
                InvocationError::Setup(format!("link weighted_neighbors: {e}").into())
            })?;
        }
        if self.effective_caps.allows(MethodCapability::LoadNodeData) {
            register_host_load_node_data(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link load_node_data: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::SetBaggage) {
            register_host_set_baggage(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link set_baggage: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::GetBaggage) {
            register_host_get_baggage(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link get_baggage: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Related) {
            register_host_related(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link related: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::SemanticWalk) {
            register_host_semantic_walk(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link semantic_walk: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::Enriched) {
            register_host_enriched(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link enriched: {e}").into()))?;
        }
        if self.effective_caps.allows(MethodCapability::StorePair) {
            register_host_store_pair(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link store_pair: {e}").into()))?;
        }
        if self
            .effective_caps
            .allows(MethodCapability::LookupNearestPair)
        {
            register_host_lookup_nearest_pair(&mut linker).map_err(|e| {
                InvocationError::Setup(format!("link lookup_nearest_pair: {e}").into())
            })?;
        }
        if self
            .effective_caps
            .allows(MethodCapability::InvalidateSubgraph)
        {
            register_host_invalidate_subgraph(&mut linker).map_err(|e| {
                InvocationError::Setup(format!("link invalidate_subgraph: {e}").into())
            })?;
        }
        if self
            .effective_caps
            .allows(MethodCapability::RetroactiveFlag)
        {
            register_host_retroactive_flag(&mut linker).map_err(|e| {
                InvocationError::Setup(format!("link retroactive_flag: {e}").into())
            })?;
        }
        if self
            .effective_caps
            .allows(MethodCapability::StoreEmbeddingWithTtl)
        {
            register_host_store_embedding_with_ttl(&mut linker).map_err(|e| {
                InvocationError::Setup(format!("link store_embedding_with_ttl: {e}").into())
            })?;
        }
        if self
            .effective_caps
            .allows(MethodCapability::StoreIndexedTemporal)
        {
            register_host_store_indexed_temporal(&mut linker).map_err(|e| {
                InvocationError::Setup(format!("link store_indexed_temporal: {e}").into())
            })?;
        }
        if self.effective_caps.allows(MethodCapability::LookupAt) {
            register_host_lookup_at(&mut linker)
                .map_err(|e| InvocationError::Setup(format!("link lookup_at: {e}").into()))?;
        }

        let instance = linker
            .instantiate(&mut store, &self.module)
            .map_err(|e| InvocationError::Trapped(format!("instantiate: {e}")))?;

        // Look up the required exports.
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| InvocationError::Setup("memory export missing".into()))?;
        let alloc = instance
            .get_typed_func::<i32, i32>(&mut store, "qbara_alloc")
            .map_err(|e| InvocationError::Setup(format!("qbara_alloc lookup: {e}").into()))?;
        let handle = instance
            .get_typed_func::<(i32, i32), i64>(&mut store, "qbara_handle")
            .map_err(|e| InvocationError::Setup(format!("qbara_handle lookup: {e}").into()))?;

        // Allocate input buffer in linear memory and write the bytes.
        let in_len = i32::try_from(input.len())
            .map_err(|_| InvocationError::Setup("input too large for i32".into()))?;
        let in_ptr = alloc
            .call(&mut store, in_len)
            .map_err(|e| InvocationError::Trapped(format!("qbara_alloc: {e}")))?;
        memory
            .write(&mut store, in_ptr as usize, input)
            .map_err(|e| InvocationError::Trapped(format!("memory write: {e}")))?;

        // Call qbara_handle. Returns i64 packed (out_ptr << 32 | out_len).
        let packed = handle
            .call(&mut store, (in_ptr, in_len))
            .map_err(|e| InvocationError::Trapped(format!("qbara_handle: {e}")))?;
        let out_ptr = (packed >> 32) as i32;
        let out_len = (packed & 0xFFFF_FFFF) as i32;

        // Read the result buffer.
        let out_bytes = if out_ptr == 0 || out_len == 0 {
            Vec::new()
        } else {
            let mut buf = vec![0u8; out_len as usize];
            memory
                .read(&store, out_ptr as usize, &mut buf)
                .map_err(|e| InvocationError::Trapped(format!("memory read: {e}")))?;
            buf
        };

        // Decode multi-event framing: u32 count then (u32 len, bytes)*.
        // An empty out_bytes means "no output events."
        let decoded =
            decode_event_buffer(&out_bytes, &*self.codec).map_err(InvocationError::Codec)?;

        // Flush any baggage mutations back to the live ProcessorContext
        // so downstream stages and chain-publishes see WASM-side
        // SetBaggage / GetBaggage updates. Combine published events
        // with the decoded qbara_handle output.
        let host_data = store.into_data();
        if let Ok(mut bag) = ctx.baggage.lock() {
            *bag = host_data.baggage;
        }
        let mut all = host_data.published;
        all.extend(decoded);
        Ok(all)
    }
}

/// Internal categorization of invocation failures so `invoke` can
/// route each to the right outcome. Trapped → drop event, return
/// Ok(vec![]). Codec or Setup → bubble as ProcessorError.
enum InvocationError {
    Trapped(String),
    Codec(BoxError),
    Setup(BoxError),
}

/// Decode the multi-event output framing per the Chain 18 ABI.
///
/// Format: `u32 count` (little-endian), then `count` records of
/// `(u32 len, bytes)`. Each record's `bytes` is decoded through
/// `BridgeCodec<T>::decode`. An empty buffer means zero events.
fn decode_event_buffer<T: Event>(
    buf: &[u8],
    codec: &dyn BridgeCodec<T>,
) -> Result<Vec<T>, BoxError> {
    if buf.is_empty() {
        return Ok(Vec::new());
    }
    if buf.len() < 4 {
        return Err("event buffer truncated: missing count header".into());
    }
    let count = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    let mut events = Vec::with_capacity(count);
    let mut cursor = 4;
    for _ in 0..count {
        if cursor + 4 > buf.len() {
            return Err("event buffer truncated: missing length prefix".into());
        }
        let len = u32::from_le_bytes([
            buf[cursor],
            buf[cursor + 1],
            buf[cursor + 2],
            buf[cursor + 3],
        ]) as usize;
        cursor += 4;
        if cursor + len > buf.len() {
            return Err("event buffer truncated: record body shorter than length prefix".into());
        }
        let event = codec.decode(&buf[cursor..cursor + len])?;
        cursor += len;
        events.push(event);
    }
    Ok(events)
}

// ── Host bindings (v0.3 core: encode, classify, publish, lookup) ──
//
// Each binding is registered on the Linker only when the ark's
// EffectiveCapabilities allows it (Chain 14 / Chain 18). The ABI
// per 03_sdk.md "WASM Host Function ABI": parameters are passed
// as pointer/length pairs in linear memory; the return packs
// (out_ptr << 32 | out_len) into a single i64. A return of 0
// (out_ptr=0, out_len=0) means "no output" or a host-side error
// (the binding falls back gracefully).

const PACK_NIL: i64 = 0;

fn pack(out_ptr: i32, out_len: i32) -> i64 {
    (i64::from(out_ptr) << 32) | (i64::from(out_len) & 0xFFFF_FFFF)
}

/// Helper: read `len` bytes starting at `ptr` in the caller's memory.
fn read_bytes<S>(
    caller: &mut wasmtime::Caller<'_, S>,
    ptr: i32,
    len: i32,
) -> Result<Vec<u8>, wasmtime::Error> {
    let memory = caller
        .get_export("memory")
        .and_then(|e| e.into_memory())
        .ok_or_else(|| wasmtime::Error::msg("guest memory export missing"))?;
    let mut buf = vec![0u8; len as usize];
    memory.read(&caller, ptr as usize, &mut buf)?;
    Ok(buf)
}

/// Helper: allocate `bytes.len()` in the caller's memory via
/// `qbara_alloc` and write `bytes` there. Returns the pointer.
fn allocate_and_write<S>(
    caller: &mut wasmtime::Caller<'_, S>,
    bytes: &[u8],
) -> Result<i32, wasmtime::Error> {
    let len = i32::try_from(bytes.len())
        .map_err(|_| wasmtime::Error::msg("allocate_and_write: len exceeds i32"))?;
    let alloc = caller
        .get_export("qbara_alloc")
        .and_then(|e| e.into_func())
        .ok_or_else(|| wasmtime::Error::msg("qbara_alloc export missing"))?
        .typed::<i32, i32>(&caller)?;
    let ptr = alloc.call(&mut *caller, len)?;
    let memory = caller
        .get_export("memory")
        .and_then(|e| e.into_memory())
        .ok_or_else(|| wasmtime::Error::msg("guest memory export missing"))?;
    memory.write(&mut *caller, ptr as usize, bytes)?;
    Ok(ptr)
}

/// host_encode(text_ptr: i32, text_len: i32) -> i64
///
/// Encodes a UTF-8 string into an embedding via `Encoder::encode`.
/// Returns the embedding as a contiguous f32 little-endian buffer.
fn register_host_encode<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_encode",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, text_ptr: i32, text_len: i32| -> i64 {
            let bytes = match read_bytes(&mut caller, text_ptr, text_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let text = match std::str::from_utf8(&bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let encoder = match caller.data().encoder.as_ref() {
                Some(e) => Arc::clone(e),
                None => return PACK_NIL,
            };
            let vector = match encoder.encode(&text) {
                Ok(v) => v,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::with_capacity(vector.len() * 4);
            for f in &vector {
                buf.extend_from_slice(&f.to_le_bytes());
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_classify(vec_ptr: i32, vec_byte_len: i32) -> i64
///
/// Classifies an embedding (f32 little-endian buffer) via the
/// configured persistence backend's `nearest()` and the analysis
/// config's similarity threshold. Returns the encoded
/// `Classification` per the ABI in 03_sdk.md (tag byte +
/// optional label + score).
fn register_host_classify<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_classify",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, vec_ptr: i32, vec_byte_len: i32| -> i64 {
            let bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            if bytes.len() % 4 != 0 {
                return PACK_NIL;
            }
            let mut vector = Vec::with_capacity(bytes.len() / 4);
            for chunk in bytes.chunks_exact(4) {
                vector.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let cfg = caller.data().analysis_config.clone().unwrap_or_default();
            let threshold = cfg.similarity_threshold;
            let nearest = match store.nearest(&vector, 1, cfg.search_prefix.as_deref()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            let classification = match nearest.first() {
                Some((id, score)) if *score >= threshold => Classification::Confident {
                    label: id.clone(),
                    score: *score,
                },
                Some((id, score)) => Classification::Uncertain {
                    label: id.clone(),
                    score: *score,
                },
                None => Classification::Unknown,
            };
            // Encode per ABI: tag(1) + (label + score)? for non-Unknown.
            let buf = match classification {
                Classification::Confident { label, score } => {
                    let label_bytes = label.as_bytes();
                    let mut b = Vec::with_capacity(1 + 4 + label_bytes.len() + 4);
                    b.push(0u8);
                    b.extend_from_slice(&(label_bytes.len() as u32).to_le_bytes());
                    b.extend_from_slice(label_bytes);
                    b.extend_from_slice(&score.to_le_bytes());
                    b
                }
                Classification::Uncertain { label, score } => {
                    let label_bytes = label.as_bytes();
                    let mut b = Vec::with_capacity(1 + 4 + label_bytes.len() + 4);
                    b.push(1u8);
                    b.extend_from_slice(&(label_bytes.len() as u32).to_le_bytes());
                    b.extend_from_slice(label_bytes);
                    b.extend_from_slice(&score.to_le_bytes());
                    b
                }
                Classification::Unknown => vec![2u8],
            };
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_publish(event_ptr: i32, event_len: i32) -> i32
///
/// Pushes an event into the host's `published` Vec for the
/// runtime to merge with the qbara_handle return at the end of
/// the invocation. Returns 1 on success, 0 on failure (capability
/// denied, codec failure, etc.).
fn register_host_publish<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_publish",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, event_ptr: i32, event_len: i32| -> i32 {
            let bytes = match read_bytes(&mut caller, event_ptr, event_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let codec = Arc::clone(&caller.data().codec);
            let event = match codec.decode(&bytes) {
                Ok(e) => e,
                Err(_) => return 0,
            };
            // Bridge-pattern check: if the effective set has bridge
            // patterns, the event's topic must match at least one.
            let topic = event.topic();
            if !caller.data().effective_caps.allows_publish_topic(topic) {
                return 0;
            }
            caller.data_mut().published.push(event);
            1
        },
    )?;
    Ok(())
}

/// host_lookup(field_ptr, field_len, value_ptr, value_len) -> i64
///
/// Calls `PersistenceBackend::query_indexed(field, value)` and
/// returns all matched entity IDs as a length-prefixed list:
/// `u32 count` followed by `(u32 id_len, id_bytes)` records.
/// PACK_NIL on host-side error (read failure, codec error,
/// store unavailable). An empty match set returns a non-NIL
/// pointer to a 4-byte buffer with `count = 0`.
fn register_host_lookup<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_lookup",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         field_ptr: i32,
         field_len: i32,
         value_ptr: i32,
         value_len: i32|
         -> i64 {
            let field_bytes = match read_bytes(&mut caller, field_ptr, field_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let value_bytes = match read_bytes(&mut caller, value_ptr, value_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let field = match std::str::from_utf8(&field_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let value = match std::str::from_utf8(&value_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let ids = match store.query_indexed(&field, &value) {
                Ok(v) => v,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::new();
            buf.extend_from_slice(&(ids.len() as u32).to_le_bytes());
            for id in &ids {
                let ib = id.as_bytes();
                buf.extend_from_slice(&(ib.len() as u32).to_le_bytes());
                buf.extend_from_slice(ib);
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

// ── Phase 1 host bindings: storage + encode_batch ────────
//
// Bindings that operate on the encoder + persistence backend
// already attached to HostState. No HostState extension required.
// All follow the v0.3 ABI in 03_sdk.md "WASM Host Function ABI".

/// Read a length-prefixed list of (u32 len, bytes) records from
/// caller memory starting at `ptr` for `total_len` bytes. Returns
/// the decoded byte slices. Used by encode_batch (texts) and
/// store_indexed (fields).
fn read_length_prefixed_list<S>(
    caller: &mut wasmtime::Caller<'_, S>,
    ptr: i32,
    total_len: i32,
) -> Result<Vec<Vec<u8>>, wasmtime::Error> {
    let buf = read_bytes(caller, ptr, total_len)?;
    let mut items = Vec::new();
    let mut cursor = 0;
    while cursor + 4 <= buf.len() {
        let len = u32::from_le_bytes([
            buf[cursor],
            buf[cursor + 1],
            buf[cursor + 2],
            buf[cursor + 3],
        ]) as usize;
        cursor += 4;
        if cursor + len > buf.len() {
            return Err(wasmtime::Error::msg("length-prefixed list truncated"));
        }
        items.push(buf[cursor..cursor + len].to_vec());
        cursor += len;
    }
    Ok(items)
}

/// host_encode_batch(texts_ptr, texts_len) -> i64
///
/// Encodes a batch of UTF-8 strings via Encoder::encode_batch.
/// Input format: a sequence of (u32 len, bytes) records.
/// Output format: a contiguous f32 LE buffer with all vectors
/// concatenated; the caller infers per-vector length from the
/// encoder's known dimension.
fn register_host_encode_batch<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_encode_batch",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, texts_ptr: i32, texts_len: i32| -> i64 {
            let raw_items = match read_length_prefixed_list(&mut caller, texts_ptr, texts_len) {
                Ok(v) => v,
                Err(_) => return PACK_NIL,
            };
            let texts: Vec<String> = match raw_items
                .into_iter()
                .map(|b| String::from_utf8(b))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(v) => v,
                Err(_) => return PACK_NIL,
            };
            let text_refs: Vec<&str> = texts.iter().map(String::as_str).collect();
            let encoder = match caller.data().encoder.as_ref() {
                Some(e) => Arc::clone(e),
                None => return PACK_NIL,
            };
            let vectors = match encoder.encode_batch(&text_refs) {
                Ok(v) => v,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::with_capacity(vectors.iter().map(|v| v.len() * 4).sum());
            for v in &vectors {
                for f in v {
                    buf.extend_from_slice(&f.to_le_bytes());
                }
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_store_blob(id_ptr, id_len, data_ptr, data_len) -> i32
///
/// Returns 1 on success, 0 on failure (capability denied,
/// store unavailable, write failure).
fn register_host_store_blob<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_store_blob",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         data_ptr: i32,
         data_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let data = match read_bytes(&mut caller, data_ptr, data_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store.store_blob(&id, &data).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_store_embedding(id_ptr, id_len, vec_ptr, vec_byte_len) -> i32
fn register_host_store_embedding<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_store_embedding",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         vec_ptr: i32,
         vec_byte_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let vec_bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            if vec_bytes.len() % 4 != 0 {
                return 0;
            }
            let vector: Vec<f32> = vec_bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store.store_embedding(&id, &vector).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_store_indexed(id_ptr, id_len, fields_ptr, fields_len) -> i32
///
/// Fields buffer format: (u32 key_len, key_bytes, u32 val_len, val_bytes)*.
fn register_host_store_indexed<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_store_indexed",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         fields_ptr: i32,
         fields_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let raw = match read_bytes(&mut caller, fields_ptr, fields_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let mut pairs: Vec<(String, String)> = Vec::new();
            let mut cursor = 0;
            while cursor + 4 <= raw.len() {
                let klen = u32::from_le_bytes([
                    raw[cursor],
                    raw[cursor + 1],
                    raw[cursor + 2],
                    raw[cursor + 3],
                ]) as usize;
                cursor += 4;
                if cursor + klen > raw.len() {
                    return 0;
                }
                let key = match std::str::from_utf8(&raw[cursor..cursor + klen]) {
                    Ok(s) => s.to_string(),
                    Err(_) => return 0,
                };
                cursor += klen;
                if cursor + 4 > raw.len() {
                    return 0;
                }
                let vlen = u32::from_le_bytes([
                    raw[cursor],
                    raw[cursor + 1],
                    raw[cursor + 2],
                    raw[cursor + 3],
                ]) as usize;
                cursor += 4;
                if cursor + vlen > raw.len() {
                    return 0;
                }
                let val = match std::str::from_utf8(&raw[cursor..cursor + vlen]) {
                    Ok(s) => s.to_string(),
                    Err(_) => return 0,
                };
                cursor += vlen;
                pairs.push((key, val));
            }
            let pair_refs: Vec<(&str, &str)> = pairs
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store.store_indexed(&id, &pair_refs).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_similar(vec_ptr, vec_byte_len, k) -> i64
///
/// Returns top-k matches encoded per the same `(record_count, ...)`
/// flat structure used by host_lookup-style returns: u32 count
/// followed by `(u32 id_len, id_bytes, f32 score)` records.
fn register_host_similar<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_similar",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         vec_ptr: i32,
         vec_byte_len: i32,
         k: i32|
         -> i64 {
            let bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            if bytes.len() % 4 != 0 || k <= 0 {
                return PACK_NIL;
            }
            let vector: Vec<f32> = bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let prefix = caller
                .data()
                .analysis_config
                .as_ref()
                .and_then(|c| c.search_prefix.clone());
            let matches = match store.nearest(&vector, k as usize, prefix.as_deref()) {
                Ok(m) => m,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::new();
            buf.extend_from_slice(&(matches.len() as u32).to_le_bytes());
            for (id, score) in &matches {
                let id_bytes = id.as_bytes();
                buf.extend_from_slice(&(id_bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(id_bytes);
                buf.extend_from_slice(&score.to_le_bytes());
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_delete(id_ptr, id_len) -> i32
fn register_host_delete<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_delete",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, id_ptr: i32, id_len: i32| -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store.delete(&id).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

// ── Phase 2 host bindings: graph + baggage ─────────────

/// host_add_node(id_ptr, id_len, data_ptr, data_len) -> i32
fn register_host_add_node<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_add_node",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         data_ptr: i32,
         data_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match String::from_utf8(id_bytes) {
                Ok(s) => s,
                Err(_) => return 0,
            };
            let data = match read_bytes(&mut caller, data_ptr, data_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return 0,
            };
            if graph.add_node(id, data).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_add_edge(from_ptr, from_len, to_ptr, to_len, weight: f32) -> i32
fn register_host_add_edge<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_add_edge",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         from_ptr: i32,
         from_len: i32,
         to_ptr: i32,
         to_len: i32,
         weight: f32|
         -> i32 {
            let from_bytes = match read_bytes(&mut caller, from_ptr, from_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let to_bytes = match read_bytes(&mut caller, to_ptr, to_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let from = match String::from_utf8(from_bytes) {
                Ok(s) => s,
                Err(_) => return 0,
            };
            let to = match String::from_utf8(to_bytes) {
                Ok(s) => s,
                Err(_) => return 0,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return 0,
            };
            if graph.add_edge(from, to, weight).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_delete_node(id_ptr, id_len) -> i32
fn register_host_delete_node<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_delete_node",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, id_ptr: i32, id_len: i32| -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return 0,
            };
            if graph.delete_node(&id).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_neighbors(id_ptr, id_len) -> i64
///
/// Returns u32 count + (u32 id_len, id_bytes)* records.
fn register_host_neighbors<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_neighbors",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, id_ptr: i32, id_len: i32| -> i64 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return PACK_NIL,
            };
            let neighbors = match graph.neighbors(&id) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::new();
            buf.extend_from_slice(&(neighbors.len() as u32).to_le_bytes());
            for n in &neighbors {
                let nb = n.as_bytes();
                buf.extend_from_slice(&(nb.len() as u32).to_le_bytes());
                buf.extend_from_slice(nb);
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_weighted_neighbors(id_ptr, id_len) -> i64
///
/// Returns u32 count + (u32 id_len, id_bytes, f32 weight)* records.
fn register_host_weighted_neighbors<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_weighted_neighbors",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, id_ptr: i32, id_len: i32| -> i64 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return PACK_NIL,
            };
            let pairs = match graph.weighted_neighbors(&id) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::new();
            buf.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
            for (n, w) in &pairs {
                let nb = n.as_bytes();
                buf.extend_from_slice(&(nb.len() as u32).to_le_bytes());
                buf.extend_from_slice(nb);
                buf.extend_from_slice(&w.to_le_bytes());
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_load_node_data(id_ptr, id_len) -> i64
fn register_host_load_node_data<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_load_node_data",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, id_ptr: i32, id_len: i32| -> i64 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return PACK_NIL,
            };
            let data = match graph.load_node_data(&id) {
                Ok(Some(d)) => d,
                _ => return PACK_NIL,
            };
            let len = match i32::try_from(data.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &data) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_set_baggage(key_ptr, key_len, val_ptr, val_len) -> i32
fn register_host_set_baggage<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_set_baggage",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         key_ptr: i32,
         key_len: i32,
         val_ptr: i32,
         val_len: i32|
         -> i32 {
            let key_bytes = match read_bytes(&mut caller, key_ptr, key_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let val = match read_bytes(&mut caller, val_ptr, val_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let key = match String::from_utf8(key_bytes) {
                Ok(s) => s,
                Err(_) => return 0,
            };
            caller.data_mut().baggage.insert(key, val);
            1
        },
    )?;
    Ok(())
}

/// host_get_baggage(key_ptr, key_len) -> i64
fn register_host_get_baggage<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_get_baggage",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, key_ptr: i32, key_len: i32| -> i64 {
            let key_bytes = match read_bytes(&mut caller, key_ptr, key_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let key = match std::str::from_utf8(&key_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let val = match caller.data().baggage.get(&key) {
                Some(v) => v.clone(),
                None => return PACK_NIL,
            };
            let len = match i32::try_from(val.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &val) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

// ── Phase 3+4+5 host bindings: composite, specialized, temporal ──

/// Encode `Vec<Match>` as: u32 count + (u32 id_len, id_bytes, f32 score)*.
fn encode_matches(matches: &[(String, f32)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(matches.len() as u32).to_le_bytes());
    for (id, score) in matches {
        let ib = id.as_bytes();
        buf.extend_from_slice(&(ib.len() as u32).to_le_bytes());
        buf.extend_from_slice(ib);
        buf.extend_from_slice(&score.to_le_bytes());
    }
    buf
}

/// host_related(id_ptr, id_len, vec_ptr, vec_byte_len, threshold: f32) -> i64
fn register_host_related<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_related",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         vec_ptr: i32,
         vec_byte_len: i32,
         threshold: f32|
         -> i64 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let vec_bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            if vec_bytes.len() % 4 != 0 {
                return PACK_NIL;
            }
            let query: Vec<f32> = vec_bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return PACK_NIL,
            };
            let neighbors = match graph.neighbors(&id) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            let mut results: Vec<(String, f32)> = Vec::new();
            for n in neighbors {
                if let Ok(Some(emb)) = store.load_embedding(&n) {
                    let score = crate::util::cosine_similarity(&query, &emb);
                    if score >= threshold {
                        results.push((n, score));
                    }
                }
            }
            results.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            let buf = encode_matches(&results);
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_semantic_walk(start_ptr, start_len, vec_ptr, vec_byte_len,
///                    min_relevance: f32, max_depth: i32) -> i64
fn register_host_semantic_walk<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_semantic_walk",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         start_ptr: i32,
         start_len: i32,
         vec_ptr: i32,
         vec_byte_len: i32,
         min_relevance: f32,
         max_depth: i32|
         -> i64 {
            let start_bytes = match read_bytes(&mut caller, start_ptr, start_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let start = match std::str::from_utf8(&start_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let vec_bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            if vec_bytes.len() % 4 != 0 || max_depth < 0 {
                return PACK_NIL;
            }
            let query: Vec<f32> = vec_bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return PACK_NIL,
            };
            use std::collections::{HashSet, VecDeque};
            let mut visited: HashSet<String> = HashSet::new();
            let mut results: Vec<(String, f32)> = Vec::new();
            let mut queue: VecDeque<(String, usize)> = VecDeque::new();
            queue.push_back((start.clone(), 0));
            visited.insert(start);
            let max_depth = max_depth as usize;
            while let Some((node, depth)) = queue.pop_front() {
                if depth > max_depth {
                    continue;
                }
                if let Ok(Some(emb)) = store.load_embedding(&node) {
                    let score = crate::util::cosine_similarity(&query, &emb);
                    if score >= min_relevance {
                        results.push((node.clone(), score));
                        if depth < max_depth {
                            if let Ok(neighbors) = graph.neighbors(&node) {
                                for n in neighbors {
                                    if visited.insert(n.clone()) {
                                        queue.push_back((n, depth + 1));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            results.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            let buf = encode_matches(&results);
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_enriched(id_ptr, id_len) -> i64
///
/// Returns a flat-encoded EnrichedEntity:
///   has_embedding: u8, [if 1] u32 len + f32 LE bytes
///   has_blob: u8, [if 1] u32 len + bytes
///   neighbor_count: u32, then per-neighbor:
///     u32 id_len, id_bytes,
///     has_embedding: u8, [if 1] u32 len + f32 LE bytes
fn register_host_enriched<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_enriched",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, id_ptr: i32, id_len: i32| -> i64 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return PACK_NIL,
            };
            let embedding = store.load_embedding(&id).unwrap_or(None);
            let blob = store.load_blob(&id).unwrap_or(None);
            let neighbors = graph.neighbors(&id).unwrap_or_default();
            let mut buf = Vec::new();
            // has_embedding tag + payload
            if let Some(ref emb) = embedding {
                buf.push(1u8);
                let mut bytes = Vec::with_capacity(emb.len() * 4);
                for f in emb {
                    bytes.extend_from_slice(&f.to_le_bytes());
                }
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(&bytes);
            } else {
                buf.push(0u8);
            }
            // has_blob tag + payload
            if let Some(ref b) = blob {
                buf.push(1u8);
                buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
                buf.extend_from_slice(b);
            } else {
                buf.push(0u8);
            }
            // neighbor_count + records
            buf.extend_from_slice(&(neighbors.len() as u32).to_le_bytes());
            for n in &neighbors {
                let nb = n.as_bytes();
                buf.extend_from_slice(&(nb.len() as u32).to_le_bytes());
                buf.extend_from_slice(nb);
                if let Ok(Some(emb)) = store.load_embedding(n) {
                    buf.push(1u8);
                    let mut bytes = Vec::with_capacity(emb.len() * 4);
                    for f in &emb {
                        bytes.extend_from_slice(&f.to_le_bytes());
                    }
                    buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                    buf.extend_from_slice(&bytes);
                } else {
                    buf.push(0u8);
                }
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_store_pair(id_ptr, id_len, vec_ptr, vec_byte_len, blob_ptr, blob_len) -> i32
fn register_host_store_pair<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_store_pair",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         vec_ptr: i32,
         vec_byte_len: i32,
         blob_ptr: i32,
         blob_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let vec_bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            if vec_bytes.len() % 4 != 0 {
                return 0;
            }
            let vector: Vec<f32> = vec_bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let blob = match read_bytes(&mut caller, blob_ptr, blob_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store.store_embedding(&id, &vector).is_err() {
                return 0;
            }
            if store.store_blob(&id, &blob).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_lookup_nearest_pair(vec_ptr, vec_byte_len, k) -> i64
///
/// Returns: u32 count + per-record (u32 id_len, id_bytes, f32 score, u32 blob_len, blob_bytes)
fn register_host_lookup_nearest_pair<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_lookup_nearest_pair",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         vec_ptr: i32,
         vec_byte_len: i32,
         k: i32|
         -> i64 {
            let vec_bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            if vec_bytes.len() % 4 != 0 || k <= 0 {
                return PACK_NIL;
            }
            let vector: Vec<f32> = vec_bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let prefix = caller
                .data()
                .analysis_config
                .as_ref()
                .and_then(|c| c.search_prefix.clone());
            let matches = match store.nearest(&vector, k as usize, prefix.as_deref()) {
                Ok(m) => m,
                Err(_) => return PACK_NIL,
            };
            let mut results: Vec<(String, f32, Vec<u8>)> = Vec::new();
            for (id, score) in matches {
                if let Ok(Some(blob)) = store.load_blob(&id) {
                    results.push((id, score, blob));
                }
            }
            let mut buf = Vec::new();
            buf.extend_from_slice(&(results.len() as u32).to_le_bytes());
            for (id, score, blob) in &results {
                let ib = id.as_bytes();
                buf.extend_from_slice(&(ib.len() as u32).to_le_bytes());
                buf.extend_from_slice(ib);
                buf.extend_from_slice(&score.to_le_bytes());
                buf.extend_from_slice(&(blob.len() as u32).to_le_bytes());
                buf.extend_from_slice(blob);
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

/// host_invalidate_subgraph(root_ptr, root_len) -> i32
///
/// Returns the number of deleted entities (>= 0); -1 on error.
fn register_host_invalidate_subgraph<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_invalidate_subgraph",
        |mut caller: wasmtime::Caller<'_, HostState<T>>, root_ptr: i32, root_len: i32| -> i32 {
            let root_bytes = match read_bytes(&mut caller, root_ptr, root_len) {
                Ok(b) => b,
                Err(_) => return -1,
            };
            let root = match std::str::from_utf8(&root_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return -1,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return -1,
            };
            let graph = match caller.data().graph.as_ref() {
                Some(g) => Arc::clone(g),
                None => return -1,
            };
            use std::collections::{HashSet, VecDeque};
            let mut visited: HashSet<String> = HashSet::new();
            let mut queue: VecDeque<String> = VecDeque::new();
            visited.insert(root.clone());
            queue.push_back(root);
            while let Some(node) = queue.pop_front() {
                if let Ok(neighbors) = graph.neighbors(&node) {
                    for n in neighbors {
                        if visited.insert(n.clone()) {
                            queue.push_back(n);
                        }
                    }
                }
            }
            let mut deleted = 0i32;
            for id in &visited {
                if store.delete(id).is_ok() {
                    deleted += 1;
                }
            }
            deleted
        },
    )?;
    Ok(())
}

/// host_retroactive_flag(id_ptr, id_len, flag_ptr, flag_len) -> i32
fn register_host_retroactive_flag<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_retroactive_flag",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         flag_ptr: i32,
         flag_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let flag_bytes = match read_bytes(&mut caller, flag_ptr, flag_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let flag = match std::str::from_utf8(&flag_bytes) {
                Ok(s) => s,
                Err(_) => return 0,
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            let key = format!("flag:{flag}");
            if store.store_indexed(&id, &[(&key, "true")]).is_err() {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_store_embedding_with_ttl(id_ptr, id_len, vec_ptr, vec_byte_len, expires_at: i64) -> i32
///
/// `expires_at` is the absolute expiry timestamp; the host casts to u64.
fn register_host_store_embedding_with_ttl<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_store_embedding_with_ttl",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         vec_ptr: i32,
         vec_byte_len: i32,
         expires_at: i64|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let vec_bytes = match read_bytes(&mut caller, vec_ptr, vec_byte_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            if vec_bytes.len() % 4 != 0 || expires_at < 0 {
                return 0;
            }
            let vector: Vec<f32> = vec_bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect();
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store
                .store_embedding_with_ttl(&id, &vector, expires_at as u64)
                .is_err()
            {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_store_indexed_temporal(id_ptr, id_len, fields_ptr, fields_len,
///                             valid_from: i64, valid_to: i64,
///                             source_ptr: i32, source_len: i32) -> i32
///
/// `valid_from` / `valid_to` of -1 indicates None (open-ended).
/// `source_len` of 0 indicates no source_id.
fn register_host_store_indexed_temporal<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_store_indexed_temporal",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         id_ptr: i32,
         id_len: i32,
         fields_ptr: i32,
         fields_len: i32,
         valid_from: i64,
         valid_to: i64,
         source_ptr: i32,
         source_len: i32|
         -> i32 {
            let id_bytes = match read_bytes(&mut caller, id_ptr, id_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let id = match std::str::from_utf8(&id_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => return 0,
            };
            let raw = match read_bytes(&mut caller, fields_ptr, fields_len) {
                Ok(b) => b,
                Err(_) => return 0,
            };
            let mut pairs: Vec<(String, String)> = Vec::new();
            let mut cursor = 0;
            while cursor + 4 <= raw.len() {
                let klen = u32::from_le_bytes([
                    raw[cursor],
                    raw[cursor + 1],
                    raw[cursor + 2],
                    raw[cursor + 3],
                ]) as usize;
                cursor += 4;
                if cursor + klen > raw.len() {
                    return 0;
                }
                let key = match std::str::from_utf8(&raw[cursor..cursor + klen]) {
                    Ok(s) => s.to_string(),
                    Err(_) => return 0,
                };
                cursor += klen;
                if cursor + 4 > raw.len() {
                    return 0;
                }
                let vlen = u32::from_le_bytes([
                    raw[cursor],
                    raw[cursor + 1],
                    raw[cursor + 2],
                    raw[cursor + 3],
                ]) as usize;
                cursor += 4;
                if cursor + vlen > raw.len() {
                    return 0;
                }
                let val = match std::str::from_utf8(&raw[cursor..cursor + vlen]) {
                    Ok(s) => s.to_string(),
                    Err(_) => return 0,
                };
                cursor += vlen;
                pairs.push((key, val));
            }
            let pair_refs: Vec<(&str, &str)> = pairs
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let vf = if valid_from >= 0 {
                Some(valid_from as u64)
            } else {
                None
            };
            let vt = if valid_to >= 0 {
                Some(valid_to as u64)
            } else {
                None
            };
            let source = if source_len > 0 {
                let sb = match read_bytes(&mut caller, source_ptr, source_len) {
                    Ok(b) => b,
                    Err(_) => return 0,
                };
                match String::from_utf8(sb) {
                    Ok(s) => Some(s),
                    Err(_) => return 0,
                }
            } else {
                None
            };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return 0,
            };
            if store
                .store_indexed_temporal(&id, &pair_refs, vf, vt, source.as_deref())
                .is_err()
            {
                return 0;
            }
            1
        },
    )?;
    Ok(())
}

/// host_lookup_at(field_ptr, field_len, value_ptr, value_len, as_of: i64) -> i64
///
/// `as_of` of -1 means "any time" (None). Returns u32 count + per-record:
///   u32 id_len, id_bytes, i64 valid_from (-1 if None), i64 valid_to (-1 if None),
///   u32 source_len (0 if None), source_bytes
fn register_host_lookup_at<T: Event>(
    linker: &mut wasmtime::Linker<HostState<T>>,
) -> Result<(), wasmtime::Error> {
    linker.func_wrap(
        "qbara",
        "host_lookup_at",
        |mut caller: wasmtime::Caller<'_, HostState<T>>,
         field_ptr: i32,
         field_len: i32,
         value_ptr: i32,
         value_len: i32,
         as_of: i64|
         -> i64 {
            let fb = match read_bytes(&mut caller, field_ptr, field_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let vb = match read_bytes(&mut caller, value_ptr, value_len) {
                Ok(b) => b,
                Err(_) => return PACK_NIL,
            };
            let field = match std::str::from_utf8(&fb) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let value = match std::str::from_utf8(&vb) {
                Ok(s) => s.to_string(),
                Err(_) => return PACK_NIL,
            };
            let as_of_opt = if as_of >= 0 { Some(as_of as u64) } else { None };
            let store = match caller.data().store.as_ref() {
                Some(s) => Arc::clone(s),
                None => return PACK_NIL,
            };
            let results = match store.query_indexed_at(&field, &value, as_of_opt) {
                Ok(v) => v,
                Err(_) => return PACK_NIL,
            };
            let mut buf = Vec::new();
            buf.extend_from_slice(&(results.len() as u32).to_le_bytes());
            for r in &results {
                let ib = r.id.as_bytes();
                buf.extend_from_slice(&(ib.len() as u32).to_le_bytes());
                buf.extend_from_slice(ib);
                let vf = r.valid_from.map(|v| v as i64).unwrap_or(-1);
                let vt = r.valid_to.map(|v| v as i64).unwrap_or(-1);
                buf.extend_from_slice(&vf.to_le_bytes());
                buf.extend_from_slice(&vt.to_le_bytes());
                if let Some(ref src) = r.source_id {
                    let sb = src.as_bytes();
                    buf.extend_from_slice(&(sb.len() as u32).to_le_bytes());
                    buf.extend_from_slice(sb);
                } else {
                    buf.extend_from_slice(&0u32.to_le_bytes());
                }
            }
            let len = match i32::try_from(buf.len()) {
                Ok(n) => n,
                Err(_) => return PACK_NIL,
            };
            match allocate_and_write(&mut caller, &buf) {
                Ok(ptr) => pack(ptr, len),
                Err(_) => PACK_NIL,
            }
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability::EffectiveCapabilities;
    use crate::envelope::EventOrigin;
    use crate::processor::context::{ChainSender, ProcessorContext};
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    #[derive(Clone, Debug, PartialEq)]
    struct E(String);
    impl Event for E {
        fn topic(&self) -> &'static str {
            "test"
        }
    }

    struct E_Codec;
    impl BridgeCodec<E> for E_Codec {
        fn encode(&self, event: &E) -> Result<Vec<u8>, BoxError> {
            Ok(event.0.as_bytes().to_vec())
        }
        fn decode(&self, bytes: &[u8]) -> Result<E, BoxError> {
            Ok(E(String::from_utf8(bytes.to_vec())?))
        }
    }

    /// Build a fuel-enabled `wasmtime::Engine`. Mirrors the
    /// builder.rs production path so the test Stores can call
    /// `set_fuel` (which is now unconditional in run_invocation).
    fn fuel_engine() -> wasmtime::Engine {
        let mut cfg = wasmtime::Config::new();
        cfg.consume_fuel(true);
        wasmtime::Engine::new(&cfg).expect("engine config valid")
    }

    /// Build an empty ProcessorContext suitable for tests that
    /// don't exercise the host bindings (e.g. echo modules).
    fn empty_ctx() -> ProcessorContext<E> {
        let deque = std::sync::Arc::new(Mutex::new(VecDeque::new()));
        ProcessorContext {
            encoder: None,
            store: None,
            graph: None,
            analysis_config: None,
            current_origin_id: 0,
            current_chain_depth: 0,
            current_origin: EventOrigin::Local,
            chain_sender: ChainSender::Inline(deque),
            baggage: Mutex::new(HashMap::new()),
            max_store_size: u64::MAX,
            max_graph_nodes: usize::MAX,
            max_graph_edges: usize::MAX,
            telemetry: None,
        }
    }

    /// Echo module: receives the input bytes, allocates an output
    /// buffer of `4 + 4 + len` bytes (count=1, len, body), copies
    /// the input bytes in, returns the packed (ptr, len).
    fn echo_module_wat() -> &'static str {
        r#"
        (module
            (memory (export "memory") 1)
            (global $bump (mut i32) (i32.const 0))
            (func (export "qbara_alloc") (param $size i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (global.get $bump) (local.get $size)))
                (local.get $p)
            )
            (func (export "qbara_free") (param i32) (param i32))
            (func (export "qbara_handle") (param $in_ptr i32) (param $in_len i32) (result i64)
                (local $out_ptr i32)
                (local $copy_dst i32)
                (local $i i32)
                ;; Allocate output buffer: 4 (count) + 4 (len) + in_len.
                (local.set $out_ptr (call $qbara_alloc_internal (i32.add (i32.const 8) (local.get $in_len))))
                ;; Write count = 1 at out_ptr.
                (i32.store (local.get $out_ptr) (i32.const 1))
                ;; Write len at out_ptr + 4.
                (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $in_len))
                ;; Copy in_len bytes from in_ptr to out_ptr + 8.
                (local.set $copy_dst (i32.add (local.get $out_ptr) (i32.const 8)))
                (local.set $i (i32.const 0))
                (block $done
                    (loop $copy
                        (br_if $done (i32.ge_s (local.get $i) (local.get $in_len)))
                        (i32.store8
                            (i32.add (local.get $copy_dst) (local.get $i))
                            (i32.load8_u (i32.add (local.get $in_ptr) (local.get $i))))
                        (local.set $i (i32.add (local.get $i) (i32.const 1)))
                        (br $copy)
                    )
                )
                ;; Pack (out_ptr, total_len) into i64; total_len = 8 + in_len.
                (i64.or
                    (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                    (i64.extend_i32_u (i32.add (i32.const 8) (local.get $in_len))))
            )
            (func $qbara_alloc_internal (param $size i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (global.get $bump) (local.get $size)))
                (local.get $p)
            )
        )
        "#
    }

    #[test]
    fn echo_round_trip() {
        let engine = fuel_engine();
        let bytecode =
            wat::parse_str(echo_module_wat()).expect("WAT parses (test bug if it doesn't)");
        let codec = Arc::new(E_Codec) as Arc<dyn BridgeCodec<E>>;
        let proc = WasmProcessor::compile(
            "echo".to_string(),
            engine,
            &bytecode,
            EffectiveCapabilities::default(),
            None,
            None,
            codec,
            None,
        )
        .expect("compile should succeed");

        let input = E("hello".to_string());
        let ctx = empty_ctx();
        let output = proc.invoke(&input, &ctx).expect("invoke should succeed");
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].0, "hello");
    }

    /// Module that imports `qbara::host_publish`, allocates a
    /// 5-byte event ("hello"), calls host_publish with it, and
    /// returns no output events itself (count = 0). The published
    /// event should appear in the WasmProcessor::invoke return.
    fn publish_module_wat() -> &'static str {
        r#"
        (module
            (import "qbara" "host_publish" (func $host_publish (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (global $bump (mut i32) (i32.const 0))
            (func (export "qbara_alloc") (param $size i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (global.get $bump) (local.get $size)))
                (local.get $p)
            )
            (func (export "qbara_free") (param i32) (param i32))
            (func (export "qbara_handle") (param i32) (param i32) (result i64)
                (local $event_ptr i32)
                (local $out_ptr i32)
                ;; Allocate and write a 5-byte event "hello".
                (local.set $event_ptr (call $alloc_internal (i32.const 5)))
                (i32.store8 (i32.add (local.get $event_ptr) (i32.const 0)) (i32.const 104))  ;; h
                (i32.store8 (i32.add (local.get $event_ptr) (i32.const 1)) (i32.const 101))  ;; e
                (i32.store8 (i32.add (local.get $event_ptr) (i32.const 2)) (i32.const 108))  ;; l
                (i32.store8 (i32.add (local.get $event_ptr) (i32.const 3)) (i32.const 108))  ;; l
                (i32.store8 (i32.add (local.get $event_ptr) (i32.const 4)) (i32.const 111))  ;; o
                ;; Call host_publish; ignore the return value.
                (drop (call $host_publish (local.get $event_ptr) (i32.const 5)))
                ;; Return (out_ptr=0, out_len=4) for an empty count buffer.
                (local.set $out_ptr (call $alloc_internal (i32.const 4)))
                (i32.store (local.get $out_ptr) (i32.const 0))
                (i64.or
                    (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                    (i64.const 4))
            )
            (func $alloc_internal (param $size i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (global.get $bump) (local.get $size)))
                (local.get $p)
            )
        )
        "#
    }

    #[test]
    fn host_publish_appears_in_output() {
        // EffectiveCapabilities grants Publish; expect the host
        // binding to be registered, the WAT module to call it,
        // and the runtime to surface the published event.
        let engine = fuel_engine();
        let bytecode = wat::parse_str(publish_module_wat()).expect("WAT parses");
        let codec = Arc::new(E_Codec) as Arc<dyn BridgeCodec<E>>;

        let mut caps = EffectiveCapabilities::default();
        caps.methods.insert(MethodCapability::Publish);

        let proc = WasmProcessor::compile(
            "publish".to_string(),
            engine,
            &bytecode,
            caps,
            None,
            None,
            codec,
            None,
        )
        .expect("compile should succeed");

        let dummy_input = E("ignored".to_string());
        let ctx = empty_ctx();
        let output = proc
            .invoke(&dummy_input, &ctx)
            .expect("invoke should succeed");
        assert_eq!(output.len(), 1, "host_publish should surface one event");
        assert_eq!(output[0].0, "hello");
    }

    #[test]
    fn publish_without_capability_fails_to_link() {
        // Same module, but EffectiveCapabilities does NOT grant
        // Publish. The host_publish import is absent from the
        // Linker; instantiation fails; per Chain 14 this surfaces
        // as a trap (event dropped, returns Ok(vec![])).
        let engine = fuel_engine();
        let bytecode = wat::parse_str(publish_module_wat()).expect("WAT parses");
        let codec = Arc::new(E_Codec) as Arc<dyn BridgeCodec<E>>;

        let proc = WasmProcessor::compile(
            "publish_denied".to_string(),
            engine,
            &bytecode,
            EffectiveCapabilities::default(), // empty: no Publish
            None,
            None,
            codec,
            None,
        )
        .expect("compile should succeed (compile is bytecode-level)");

        let dummy_input = E("ignored".to_string());
        let ctx = empty_ctx();
        let output = proc
            .invoke(&dummy_input, &ctx)
            .expect("invoke should not return Err on trap");
        assert!(
            output.is_empty(),
            "module that imports an ungranted host function fails to link; \
             event drops with empty output per Chain 14 / D-Wasm-8"
        );
    }

    #[test]
    fn missing_export_fails_compile() {
        let engine = fuel_engine();
        let bytecode =
            wat::parse_str(r#"(module (memory (export "memory") 1))"#).expect("WAT parses");
        let codec = Arc::new(E_Codec) as Arc<dyn BridgeCodec<E>>;
        let result = WasmProcessor::<E>::compile(
            "incomplete".to_string(),
            engine,
            &bytecode,
            EffectiveCapabilities::default(),
            None,
            None,
            codec,
            None,
        );
        assert!(
            result.is_err(),
            "module without required exports must fail compile"
        );
    }
}
