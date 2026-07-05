# Decision Chains

*Causal paths between design decisions that force specific implementation techniques. Each chain traces from a root principle (constitution article or core decision) through intermediate constraints to the leaf requirement that an implementer must follow.*

*If you are implementing from this spec and wondering WHY a particular technique is required, find the chain. The root tells you why. The leaf tells you how.*

---

## Chain 1: Interior Mutability on Storage Traits

```
ROOT: Core Decision #4 (Pooled Allocation)
  → QBaraPool stores QBaraBuilder and clones it per acquire()
  → QBaraBuilder must implement Clone
  → All dyn Trait fields in QBaraBuilder must be Arc<dyn Trait> (Box is not Clone)
  → .build() wraps constructed backends in Arc for RuntimeState
  → RuntimeState is shared across ProcessorContext clones (one per Processor call)
  → Multiple Processors (and multiple WorkerPool threads) hold &Arc<dyn PersistenceBackend>
  → PersistenceBackend methods take &self, NOT &mut self
  → Implementations MUST use interior mutability (Mutex, RwLock)
LEAF: HashMapBackend wraps all state in Mutex<Inner>. SqliteBackend wraps Connection in Mutex.
```

**What goes wrong without this chain:** An implementer writes `fn store_embedding(&mut self, ...)` because mutation is the natural signature for storage. This compiles in isolation. It fails when the runtime tries to call it through `&Arc<dyn PersistenceBackend>` because Arc only provides &self, not &mut self. The error appears in Phase 8 (runtime), not Phase 3 (memory) where the trait was defined.

**Rule:** Every trait in the builder's transitive dependency tree takes `&self`. This includes: PersistenceBackend, GraphEngine, Encoder, BridgeTransport, BridgeCodec, SeedVerifier, JudgmentModel, OperationalTelemetry, DataTelemetry, TeeProvider, Interceptor.

---

## Chain 2: Sync Bridge Transport Wrapping Async Libraries

```
ROOT: Article 11 (Local to Its Process) + Convention: no async runtime requirement
  → Core is synchronous. crossbeam channels, std::thread, no tokio in core.
  → BridgeTransport trait is sync: fn send(&self, &[u8], Duration), fn recv(&self, Duration)
  → Bridge recv thread is std::thread (not tokio task)
  → Bridge send happens on the runtime thread (SingleThread) or worker thread (WorkerPool)
  → No async runtime is guaranteed to be running
  → QUIC (quinn) is inherently async (tokio-based)
  → QuicTransport must create a thread-local tokio runtime per call
LEAF: QuicTransport::send() and recv() call tokio::runtime::Builder::new_current_thread().block_on()
```

**What goes wrong without this chain:** An implementer sees quinn is async, sees BridgeTransport is sync, and concludes QUIC cannot be implemented. They write a stub that returns `Err("requires async runtime")`. The stub compiles, passes clippy, and is functionally useless. The solution (blocking tokio wrapper) is a standard Rust pattern but is not obvious from the trait signature alone.

**Rule:** Any transport wrapping an async library uses `tokio::runtime::Builder::new_current_thread().enable_all().build()` inside each send/recv call. The runtime is ephemeral (created per call) and does not leak into the core.

---

## ~~Chain 3: Feature-Gated Signing Cascade~~ → SUPERSEDED BY CHAIN 15

*The cfg pattern below describes the original opt-in signing convention. Chain 15 inverts this: signing is ON by default, `#[cfg(not(feature = "no-signing"))]` is the new pattern. This chain is preserved for historical context only. Do not implement from this chain; use Chain 15.*

```
ROOT: Article 13a (No Placeholder Cryptography)
  → Signing is real ed25519 or does not exist
  → #[cfg(feature = "signing")] gates SigningConfig struct
  → BridgeConfig.signing field is also #[cfg(feature = "signing")]
  → BridgeHandshake::MutualAuth variant is #[cfg(feature = "signing")]
  → TeeProvider trait is #[cfg(feature = "signing")] (attestation is only on signed envelopes)
  → SignedEnvelope struct and all its methods are #[cfg(feature = "signing")]
  → ReplayTracker on ActiveBridge is #[cfg(feature = "signing")]
  → Builder validation for MutualAuth+SigningConfig is #[cfg(feature = "signing")]
  → Bridge send path: signing code block is #[cfg(feature = "signing")], else raw bytes
  → Bridge recv path: verify code block is #[cfg(feature = "signing")], else raw bytes
  → Ed25519Verify for seeds is #[cfg(feature = "signing")]
  → SeedForge::write_sidecar with real signing is #[cfg(feature = "signing")]
  → Without signing feature, write_sidecar returns error
  → All tests using SigningConfig, MutualAuth, or signed envelopes: #[cfg(feature = "signing")]
LEAF: The crate compiles and runs a full bridge pipeline WITHOUT the signing feature. Signing adds to the pipeline; it does not conditionally remove from a default.
```

**What goes wrong without this chain:** An implementer puts SigningConfig in the base crate (always available), writes placeholder XOR signing, and creates a false sense of security. Deployers configure signing and believe it works. It does not verify anything. This is not hypothetical; it happened during Opus development and was caught by adversarial testing.

**Rule:** Start with no signing. The bridge sends raw codec bytes. Then add `#[cfg(feature = "signing")]` blocks that wrap the bytes in SignedEnvelope. The unsigned path is the default; the signed path is the addition.

---

## Chain 4: No Default Codec (Article 8)

```
ROOT: Article 8 (No Serialization Opinions in Core)
  → Core Event trait requires Clone + Send + Sync + 'static only. No Serialize.
  → BridgeCodec<T> is a deployer-provided trait, not a default
  → There is no "bincode fallback" when codec is None
  → .build() must reject bridges with codec=None
  → Bridge send path can assume codec.as_ref() is always Some (validated at build)
  → Bridge recv path can assume codec.as_ref() is always Some
LEAF: Builder validation: "bridge '{name}' has no codec; a BridgeCodec is required for serialization" → BuildError
```

**What goes wrong without this chain:** An implementer adds a default bincode codec, which requires `T: Serialize + DeserializeOwned`. This bound propagates to the Event trait or the BridgeConfig. Now every deployer's event type must implement Serialize, even if they never use bridges. Article 8 is violated.

**Rule:** Bridge codec is always deployer-provided. Builder rejects None. The error message suggests what to provide, not a default.

---

## Chain 5: Bridge Filter Required (Trust Boundary)

```
ROOT: Bridge is the trust boundary (Article 2)
  → Events crossing a bridge leave the ark's trust domain
  → A bridge without a filter sends EVERYTHING across the trust boundary
  → This violates the principle: deployer decides what crosses
  → .build() must reject bridges with filter=None
  → The deployer who wants allow-all writes Arc::new(|_| true) explicitly
LEAF: Builder validation: "bridge '{name}' has no filter; a trust filter is required" → BuildError
```

**What goes wrong without this chain:** An implementer makes filter optional with a default of "allow all." A deployer configures a bridge, forgets the filter, and silently sends internal events (including potentially sensitive intermediate analysis results) across the trust boundary. The spec says "Required; .build() rejects None" but doesn't say WHY it's required as strongly as a chain does.

---

## Chain 6: Envelope Fields for Runtime Needs

```
ROOT: Three execution models (Inline, SingleThread, WorkerPool) share one processing pipeline
  → Chain depth tracking prevents infinite processor loops
  → Envelope must carry chain_depth (u8) incremented on each processor republish
  → Event origin tracking enables correct attestation on bridge output
  → Envelope must carry origin (EventOrigin: Local or Bridge{name})
  → Provenance tracking enables debugging and telemetry
  → Envelope must carry origin_id (u64) from Bus.next_origin_id
  → Timing data needed for idle monitoring
  → Envelope must carry timestamp (Instant)
  → Bridge attestation distinguishes Forwarded (passed through) from Processed (touched by a Processor)
  → origin alone cannot make the distinction; chain_depth is not a proxy (Local-origin events also hit chain_depth > 0)
  → Envelope must carry processor_touched (bool); set by the chain-publish path, false on inbound
  → Baggage propagation through the cascade (Chain 10) requires opaque key-value pairs
  → Envelope must carry baggage (HashMap<String, Vec<u8>>)
LEAF: Envelope<T> has seven metadata fields: event (Arc<T>), chain_depth (u8), origin_id (u64), origin (EventOrigin), processor_touched (bool), timestamp (Instant), baggage (HashMap<String, Vec<u8>>). All are required even if the current phase doesn't use them.
```

**What goes wrong without this chain:** An implementer building the Signal layer (Phase 2) sees Envelope as a wrapper for routing. They include `event` and maybe `origin`, but omit `chain_depth` and `timestamp` because nothing in Phase 2 uses them. Phase 8 (runtime) needs all four fields. The Envelope struct must be modified retroactively, and all code that constructs Envelopes must be updated.

**What goes wrong without `processor_touched`:** an implementer reads the Attestation rules in 04_runtime.md and writes `determine_outbound_attestation(origin) -> Attestation` that maps every Bridge-origin event to `Forwarded`. The spec rule "Bridge + processor-touched → Processed" is silently degraded to "Bridge → Forwarded." Audit consumers of bridge output cannot distinguish a passthrough event from a Processor-derived event. This was caught during v0.3 audit.

**Rule:** Build the complete Envelope in Phase 2 even though chain_depth, timestamp, processor_touched, and baggage are "unused" until later phases. Mark unused fields with `#[allow(dead_code)]` if needed.

---

## Chain 7: Persistence and Encryption Mutual Exclusivity

```
ROOT: StorageEncryption::Ephemeral requires SQLCipher for real AES-256 encryption
  → rusqlite with bundled-sqlcipher compiles SQLCipher instead of plain SQLite
  → rusqlite with bundled compiles plain SQLite
  → Both features activate the same C library slot; they conflict at link time
  → Cargo features are additive; enabling both produces a linker error
  → persistence feature = rusqlite/bundled
  → encryption feature = rusqlite/bundled-sqlcipher
  → All code that needs rusqlite gates on #[cfg(any(feature = "persistence", feature = "encryption"))]
  → The deployer uses ONE feature, not both
LEAF: Every #[cfg(feature = "persistence")] in the codebase must be #[cfg(any(feature = "persistence", feature = "encryption"))]. Including: sqlite.rs module gate, seed.rs SQLite-dependent methods, SeedForge::save, SeedForge::from_existing, SeedForge::inspect, verify_seed, SharedSeed::open, write_sidecar.
```

**What goes wrong without this chain:** An implementer gates code on `#[cfg(feature = "persistence")]`. A deployer uses `--features encryption` to get SQLCipher. The gated code doesn't compile because `persistence` isn't enabled; only `encryption` is. The deployer gets confusing "function not found" errors on SeedForge methods that clearly exist in the source.

---

## Chain 8: TTL HardDeadline 90% Early Start

```
ROOT: TtlMode::HardDeadline guarantees the ark is dead BY the limit
  → Graceful shutdown takes time (drain queue, flush persistence, close bridges, join threads)
  → If shutdown starts AT the limit, the ark overshoots
  → Shutdown must start BEFORE the limit
  → Convention: start at 90% of the limit
  → The TTL timer thread computes shutdown_at = limit.mul_f64(0.9)
  → SoftDeadline uses shutdown_at = limit (no early start; may overshoot)
LEAF: spawn_ttl_timer() uses limit * 0.9 for HardDeadline, full limit for SoftDeadline.
```

---

## Chain 9: DropPolicy Governs Bus::deliver() Behavior

```
ROOT: Backpressure is configurable per-subscriber
  → DropPolicy<T> enum defines four strategies: DropOldest, DropNewest, BlockProducer, Overflow
  → Bus::deliver() is where backpressure is applied (the only place)
  → When a subscriber's buffer is full, deliver() MUST check that subscriber's DropPolicy
  → DropOldest: pop_front() from the buffer, then push_back() the new event. Both delivered AND dropped increment.
  → DropNewest: reject the new event. Do NOT modify the buffer. Increment dropped.
  → BlockProducer: drop the buffer lock, sleep 100 microseconds, re-acquire, retry. Loop until space is available OR subscriber.disconnected is true. If disconnected, increment dropped and move to next subscriber.
  → Overflow(handler): call handler(event.clone()) with the rejected event, then increment dropped. The handler receives the event that couldn't fit.
LEAF: Bus::deliver() contains a match on DropPolicy with four arms, each implementing the exact behavior above. There is no "default drop" path that ignores the policy.
```

**What goes wrong without this chain:** An implementer writes deliver() with a simple "if full, drop" check. The DropPolicy enum exists, the variants are defined, the types compile, but the actual delivery code never consults the policy. All four backpressure strategies silently behave identically (newest dropped). Tests that check buffer contents after DropOldest will fail because the oldest events were never evicted.

**Rule:** Bus::deliver() MUST match on the subscriber's DropPolicy for every subscriber whose buffer is full. Each arm implements different behavior. The enum is not decorative; it is the dispatch mechanism.

---

## How to Use This Document

When implementing a component:

1. Find all chains that mention your component
2. Read from ROOT to LEAF
3. The ROOT tells you WHY
4. The LEAF tells you WHAT to do
5. The "What goes wrong" tells you what happens if you ignore the chain

When adding a new design decision:

1. Trace forward: what does this decision force?
2. Trace backward: what existing decisions constrain this one?
3. If the chain crosses a phase boundary (Signal → Runtime, Memory → Bridge), document it here

---

## Chain 10: Baggage Propagation Through Cascade

```
ROOT: Request-scoped metadata must survive processor chains (v0.5)
  → Envelope carries baggage: HashMap<String, Vec<u8>>
  → ProcessorContext carries baggage: Mutex<HashMap<String, Vec<u8>>>
  → ProcessorContext.baggage is initialized from parent envelope.baggage
  → ctx.set_baggage() modifies the CONTEXT'S copy, not the envelope's
  → Child envelopes must clone from ctx.baggage, not from parent envelope.baggage
  → ctx.publish() clones from ctx.baggage for the same reason
LEAF: All child envelope construction sites (builder.rs, single_thread.rs, worker_pool.rs) use ctx.baggage.lock().clone(). NOT envelope.baggage.clone().
```

**What goes wrong without this chain:** An implementer clones baggage from the parent envelope when constructing child envelopes. This is the intuitive thing to do. But a processor that calls `ctx.set_baggage("key", value)` modifies the context's copy, not the envelope's. Child envelopes get the parent's original baggage, not the processor's additions. Baggage set in processor A is invisible to processor B in the chain.

---

## Chain 11: TTL Expiration Across All Backends

```
ROOT: Embeddings can expire (v0.5, cache invalidation use case)
  → PersistenceBackend trait has store_embedding_with_ttl(id, vector, expires_at)
  → Default implementation delegates to store_embedding (ignores TTL)
  → EVERY backend that supports nearest() MUST filter by TTL
  → HashMapBackend: filter in nearest() by checking embedding_ttl map
  → SqliteBackend: WHERE clause on expires_at column in nearest() query
  → Seed schema: embeddings table has expires_at column (DEFAULT 0 = no expiry)
  → SeedForge: add_embedding_with_ttl() stores the expiration
LEAF: nearest() in BOTH backends filters expired entries. A backend that forgets the filter silently returns stale data.
```

**What goes wrong without this chain:** An implementer adds store_embedding_with_ttl to HashMapBackend but forgets to update SqliteBackend's nearest() query. Or they update the hot tier but forget the seed schema. Expired embeddings appear in similarity results for one backend but not the other, or for runtime data but not seed data.

---

## Chain 12: process_async Wraps Sync Code Path

```
ROOT: Async callers need to process events without blocking the runtime
  → process_async() is the async entry point
  → The synchronous process() contains the full pipeline (interceptors, processors, chain loop)
  → process_async() MUST NOT duplicate the pipeline
  → process_async() wraps process() in tokio::task::spawn_blocking()
  → process_async() requires Arc<Self> because spawn_blocking needs 'static
LEAF: process_async(self: &Arc<Self>, event) → spawn_blocking(move || ark.process(event))
```

**What goes wrong without this chain:** An implementer writes an async version of the processing pipeline using tokio channels and async closures. Now there are two code paths. Bug fixes applied to one don't apply to the other. The async path diverges from the sync path over time.

---

## Chain 13: OOD Detection via nearest_distance

```
ROOT: Judgment should reject verdicts when the input is out-of-distribution (v0.5)
  → JudgmentContext carries nearest_distance: Option<f32>
  → The classifier closure computes nearest_distance from embedding search
  → JudgmentValidation carries max_embedding_distance: Option<f32>
  → The OOD check runs BEFORE the verdict mapper, not after
  → If nearest_distance > max_embedding_distance, the fallback policy applies
  → The verdict mapper never sees an OOD input
LEAF: escalate() checks nearest_distance vs max_embedding_distance after model.decide() but before verdict_mapper(). OOD triggers fallback, not validation error.
```

**What goes wrong without this chain:** An implementer puts the OOD check in validate_verdict() (which runs after the verdict mapper). The verdict mapper has already produced a result event from an OOD input. The validation error is thrown after the event was created. The original opusval used a confidence-proxy (1.0 - confidence) instead of actual distance, which doesn't work when the model is confident on out-of-distribution inputs.

---

## Chain 14: WASM Default Processor Model

```
ROOT: Marketplace seeds carry processor code; untrusted code must be sandboxed (D1)
  → WASM is the default processor execution model
  → Native closures require features = ["native-processors"]
  → WASM processors execute in wasmtime sandbox
  → Sandbox has no syscalls, no network, no filesystem
  → ProcessorContext methods are exposed as WASM host functions
  → Capability manifest on seed declares which host functions are needed
  → Deployer's CapabilityPolicy declares which host functions are granted
  → Runtime intersects manifest and policy
  → Only intersected capabilities become host functions in the WASM instance
  → Ungrantable capabilities are absent from the host function table, not denied at call time
  → features = ["untrusted-dev"] disables enforcement for local development
LEAF: A WASM processor that tries to call a capability outside its grant gets a trap (unknown import), not an error. The function literally does not exist in its world.
```

**What goes wrong without this chain:** An implementer makes all ProcessorContext methods available as host functions regardless of the manifest/policy intersection. A marketplace seed with a WASM processor that claims to only need "encode" and "classify" can silently call "bridge:*" because all host functions are always available. The capability manifest becomes decorative.

---

## Chain 15: Signing On By Default

```
ROOT: Security must be opt-out, not opt-in (D7)
  → ed25519-dalek is a default dependency (always compiled)
  → Seeds are signature-verified at load time by default
  → features = ["no-signing"] removes signing capability
  → This INVERTS Chain 3's convention
  → Chain 3 said #[cfg(feature = "signing")] gates signing code
  → Now: #[cfg(not(feature = "no-signing"))] gates signing code
  → Or equivalently: signing code is ungated; #[cfg(feature = "no-signing")] removes it
  → Builder validates: no-signing feature + SigningRequirement::Required = BuildError
LEAF: The default compilation includes signing. The deployer must add "no-signing" to remove it. Chain 3's cfg attributes must be inverted during implementation.
```

**What goes wrong without this chain:** The codebase retains Chain 3's `#[cfg(feature = "signing")]` gates. A deployer who doesn't add any feature flags gets no signing (the old default). They believe they're secure because D7 says signing is on by default, but the cfg attributes haven't been updated.

**Note:** Chain 3 and Chain 15 conflict. Chain 15 supersedes Chain 3 for the default-on decision. Chain 3's cfg pattern must be migrated.

---

## Chain 16: Builder as Root of Trust

```
ROOT: The builder's contract is immutable at birth (D5/D6/D8)
  → QBara<T>.contract, capability_policy, trust_policy are set by build()
  → No pub method on QBara<T> or ControlHandle modifies these after construction
  → ControlHandle can kill, pause, resume, throttle — but not reconfigure
  → Control plane inherits the builder's policy and can only restrict further
  → SeedForge produces artifacts evaluated against the builder's policy at load time
  → A seed requesting capabilities the builder didn't grant gets intersection (reduced), not rejection
  → The builder is self-sufficient: no control plane required for trust enforcement
LEAF: QBara<T> has NO pub method that mutates Contract, CapabilityPolicy, TrustPolicy, or SignalConfig. The ControlHandle has NO method that expands resource ceilings or grants.
```

**What goes wrong without this chain:** An implementer adds a `reconfigure()` method on ControlHandle for convenience. Now a control plane bug can widen the trust boundary of a running ark. The immutable contract guarantee is broken. Every security analysis must now consider "what if reconfigure is called with bad input" in addition to "what was set at build time."

---

## Chain 17: Bridge Runtime Activation Lifecycle

```
ROOT: Bridges perform I/O (transport_factory invocation, handshake, recv loop) that must not run during build()
  → build() is required to be side-effect-free (no I/O); a 5-second-per-step handshake during build() violates this
  → Activation must happen at the lifecycle boundary where the ark begins doing work
  → For SingleThread and WorkerPool, that boundary is spawn(); for Inline, it is build() (Inline has no spawn lifecycle stage)
  → spawn() activates each configured bridge in registration order: factory → handshake → spawn recv thread → register for outbound
  → Activation failure on spawn() returns LifecycleError::BridgeActivationFailed { name, source }; already-activated bridges are torn down before returning
  → Inline activates Outbound bridges eagerly during build() and rejects Inbound/Both per Chain 19; failure returns BuildError::IncompatibleBridge
  → Outbound forwarding ordering: bus publication first, then iterate bridges in registration order, then telemetry
  → Bridge errors (recv decode, send transport, transport panic) are non-fatal by default; reported via OperationalTelemetry::report_bridge_failed
  → Transport panics are caught: send_event/recv_event wrap transport.send/transport.recv in std::panic::catch_unwind; an unwind becomes BridgeError::Transport with the panic message and fires the same telemetry callback (closes F-V03-3)
  → Background thread shutdown uses a single Arc<AtomicBool> kill flag owned by LifecycleManager; all spawned threads share it
LEAF: SingleThread/WorkerPool spawn() activates bridges; Inline build() activates Outbound bridges eagerly (rejects others per Chain 19). Outbound order is bus-then-bridges. Bridge errors are non-fatal AND panics from transport are caught. Kill flag is single, monotonic, owned by LifecycleManager.
```

**Spec source:** Chain 8 + the "Bridge Activation Lifecycle" / "Bridge Error Handling" subsections in `04_runtime.md`. Implementation lands across `src/runtime/{single_thread.rs,worker_pool.rs}`, `src/bridge/runtime.rs`, `src/builder.rs`, `src/envelope.rs`, `src/runtime/lifecycle.rs`. v0.3 commits `c1a1f5d`, `676caa0`, `a07ba10`, `53e02c9`, `693167a`, `f4b6f11`, `4cde187`.

**What goes wrong without this chain:** An implementer wires `activate_bridge` and `spawn_bridge_recv_thread` (which exist in `src/bridge/runtime.rs`) but never calls them from the SingleThread or WorkerPool runtime. Builder accepts BridgeConfig, validates it, and the runtime ignores it. Bridges are silently inactive; tests pass against builder validation alone. This is precisely the v0.2 state surfaced during the v0.3 audit.

A second failure mode without this chain: an implementer activates bridges during `build()` because that's when the BridgeConfig is consumed. A handshake hangs for 5 seconds per step; `build()` blocks. Worse, a network partition during build() leaves the ark in a half-built state with no clean recovery. Activation must wait for the lifecycle boundary.

A third failure mode: an implementer forwards events to bridges before publishing to the bus. A subscriber that completes processing before the bridge send returns can observe results out of order with the bridge consumer. Bus-first publication eliminates this race.

A fourth failure mode: an implementer treats bridge errors as fatal, killing the ark on any recv decode error or send transport timeout. A flaky network bridge takes down the entire ark. Article 4 (Telemetry Is a Capability, Not a Requirement) and Article 11 (Local to Its Process) say the substrate reports the failure; the deployer decides what to do. Non-fatal by default, with telemetry reporting, is the correct posture.

A fifth failure mode (F-V03-3): an implementer wraps the processor invocation in `std::panic::catch_unwind` (which the substrate does via WorkerPool) but forgets to wrap `transport.send` / `transport.recv`. A buggy transport that panics propagates the unwind through `ark.process()` (Inline) or kills the runtime thread (SingleThread / WorkerPool). The fix is to wrap both transport calls in `catch_unwind` and convert any unwind to `BridgeError::Transport(...)` with the panic message preserved, firing the same telemetry callback. Tests cover this by writing a `BridgeTransport` whose `send` panics, driving 100 events through it, and asserting (a) no panic crosses the `ark.process()` boundary, (b) `report_bridge_failed` fires once per panic, (c) successful sends interleaved with the panicking ones still land on the transport.

---

## Chain 18: WASM Processor Execution + Capability Enforcement + Fuel Metering

```
ROOT: Untrusted/marketplace processor code requires sandboxing (Chain 14, D1)
  → WASM is the default processor execution model; native is exception (`features = ["native-processors"]`)
  → Wasmtime sandbox: no syscalls, no network, no filesystem
  → ProcessorContext methods exposed as WASM host functions; capability manifest controls which are present in the table
  → Runtime intersects seed manifest and deployer CapabilityPolicy at build time; ungrantable host functions are absent from the table (not denied at call time)
  → Category shortcuts (Read/Write/Graph) expand at intersection time, not at CapabilityPolicy construction; the deployer's `granted` Vec round-trips equal
  → Capability::Bridge { topic_pattern } constrains the WASM processor's chain-publish (`ctx.publish`); does not affect outbound bridge filter
  → WASM modules are compiled eagerly during `ark.spawn()` (or `build()` for Inline); compilation failure aborts startup with LifecycleError::WasmCompilationFailed
  → Fuel metering is per-handler-invocation (one event delivered to one WASM processor); runtime calls Store::set_fuel(...) at the start of every dispatch
  → Wasmtime engine MUST be constructed via `Config::consume_fuel(true)`; with the default Engine, set_fuel returns Err and metering is a silent no-op
  → set_fuel runs unconditionally per dispatch; max_cpu_fuel = None maps to u64::MAX (effectively unlimited) so a default-zero fuel budget never traps the first instruction
  → Linear-memory cap is per-Store: every Store gets a wasmtime::StoreLimits with memory_size = Contract.max_wasm_memory (default 64 MB; None maps to usize::MAX). memory.grow past the cap returns -1; the module traps; trap path drops the event. Closes F-V03-4 (memory cap independent of fuel).
  → On WASM trap (fuel/memory/capability/unreachable): event dropped, telemetry reported via report_event_dropped, ark continues, Store rebuilt on next dispatch
  → Native and WASM processors coexist in a single Vec<ProcessorEntry<T>> with an enum handler; topic-match dispatch iterates in registration order regardless of handler kind
  → WasmProcessor builder API: `.wasm_processor(pattern, module_name)`. Validates at build() that the named module exists in the loaded seed
  → Host function ABI: length-prefixed pointer convention with module-exported `qbara_alloc`/`qbara_free`. Documented in 03_sdk.md "WASM Host Function ABI"
  → v0.3.0 ships all 28 host bindings (encode, encode_batch, classify, publish, lookup, lookup_at, store_blob, store_embedding, store_embedding_with_ttl, store_indexed, store_indexed_temporal, store_pair, lookup_nearest_pair, similar, related, semantic_walk, enriched, invalidate_subgraph, retroactive_flag, delete, delete_node, add_node, add_edge, neighbors, weighted_neighbors, load_node_data, set_baggage, get_baggage); v0.3.1 fixes F-V03-1 (telemetry on trap) + F-V03-1b (consume_fuel engine config)
LEAF: WASM processors run in Wasmtime with capability-gated host functions, per-handler fuel reset, trap = drop-event-and-continue, eager compilation. Native processors coexist behind a feature flag and are exempt from capability enforcement and fuel metering.
```

**Spec source:** Chain 14 + the "WASM Processor Activation Lifecycle" / "WASM Trap Handling" / "CPU Fuel Metering" subsections in `04_runtime.md`; the Capability enum + EffectiveCapabilities + CapabilityPolicy types in `04_runtime.md`; the "WASM Host Function ABI" subsection in `03_sdk.md`. Implementation lands across `src/{capability.rs,contract.rs,processor/wasm.rs,processor/wasm_host.rs,processor/entry.rs,builder.rs}`. Validated in the v0.3 Forge session and confirmed in the v0.3.1 retest (findings F-V03-1, F-V03-1b).

**What goes wrong without this chain:** An implementer treats WASM, capabilities, and fuel as three separate features and lands them out of order. Capabilities ship without WASM and the manifest becomes decorative metadata for non-existent processors. Fuel ships without WASM and the field is unreachable. WASM ships without capability gating and untrusted bytecode gets full ProcessorContext access. The integrated spec (Chain 14) collapses into three half-features. The integration order is: capability data structures first (no WASM dependency), then WASM compilation + host bindings + fuel together (they share the Wasmtime Store).

A second failure mode: an implementer attempts to ship all ~30 host bindings before any WASM functionality is testable. Velocity stalls on tedious binding work; nothing runs. v0.3's scope is infrastructure + core four bindings (encode, classify, publish, lookup); the rest land incrementally with no architectural change required, only mechanical ABI replication.

A third failure mode: an implementer makes capability enforcement a runtime check at every host function call ("is this method in the effective set?"). Performance penalty on every call, and the capability story is "sometimes denied" instead of "never present." Chain 14's actual rule is "ungrantable host functions are absent from the table"; absent imports cannot be linked, so a module that requires them fails at instantiation, not at call time. This is a stronger guarantee with less runtime cost.

A fourth failure mode: an implementer expands category shortcuts at CapabilityPolicy construction. The deployer writes `CapabilityPolicy { granted: vec![Capability::Read] }`, reads it back, and finds the Vec mutated to `[Lookup, LookupAt, Similar, Classify, ...]`. Round-trip surprise. Expand at intersection time so the policy round-trips equal.

A fifth failure mode (F-V03-1b): an implementer constructs the Wasmtime Engine via `Engine::default()` instead of `Engine::new(&Config::new().consume_fuel(true))`. With the default Engine, `Store::set_fuel` returns Err on every dispatch; the runtime maps that to `InvocationError::Setup` → `ProcessorError::ProcessingFailed`, swallowed silently in the Inline `process()` loop. Symptom: `max_cpu_fuel` ceilings have no effect. A WASM module with an unbounded loop runs forever. This was the v0.3.0 release state, surfaced by the Mode 2 retest plan and fixed in v0.3.1. Tests covering this path must include a runaway-loop WASM module driven through the production builder (not just `WasmProcessor::compile` directly with a default Engine), because the bug lives in the Engine config.

A sixth failure mode (F-V03-1): an implementer routes WASM trap notifications only through `tracing::warn!` and forgets to call `OperationalTelemetry::report_event_dropped`. Operators who configure operational telemetry (the typical production path) see zero dropped events even though the runtime is dropping every trap. The trap-handler must thread the `Option<Arc<dyn OperationalTelemetry>>` from the builder's TelemetryConfig into `WasmProcessor<T>` and call `report_event_dropped(event.topic(), 1)` in the trap arm.

A seventh failure mode (F-V03-4): an implementer ships fuel metering but forgets the linear-memory cap. Fuel meters WASM instructions, not host memory; a module can `memory.grow` once and consume large amounts of host RAM at fuel-cheap cost. The fix is `Contract.max_wasm_memory: Option<usize>` (default 64 MB) wired through every Store via `wasmtime::StoreLimits`. `memory.grow` past the cap returns -1; the module traps; the trap path drops the event. Tests must include a WAT module that loops `memory.grow` and traps on the -1 return — the trap surface for memory limit is identical to the fuel/unreachable trap surface, but the underlying cap is independent and must be set explicitly.

---

## Chain 19: Bridge Direction Declaration for Inline Outbound

```
ROOT: Inline arks have no runtime thread to poll BridgeTransport::recv (04_runtime.md line 138)
  → Bridges that need inbound (recv thread) are incompatible with Inline mode
  → Bridges that are outbound-only (filter + send_event on processor output) ARE compatible
  → BridgeConfig adds an explicit `direction: BridgeDirection` field { Inbound | Outbound | Both }
  → Default: BridgeDirection::Both (preserves existing bidirectional behavior)
  → Builder validation:
       Inline + Both     -> BuildError (Both implies recv; Inline cannot)
       Inline + Inbound  -> BuildError (inbound impossible in Inline)
       Inline + Outbound -> OK; bridge is activated eagerly during build() (Chain 17 amended)
       SingleThread/WorkerPool + any direction -> OK
  → For SingleThread/WorkerPool, the runtime activates send + spawn_recv_thread for Both,
    spawn_recv_thread only for Inbound, and only the send path for Outbound
  → For Inline, only Outbound is permitted; eager activation during build() since Inline has no spawn() stage
LEAF: BridgeConfig.direction is the explicit declaration. Builder rejects incompatible combinations at .build() with a clear error message. Default Both preserves backward compatibility for non-Inline arks.
```

**Spec source:** Chain 17 (Bridge Runtime Activation Lifecycle) sub-Forge, completing the Inline outbound case left open at Chain 17 close.

**What goes wrong without this chain:** An implementer relies on the v0.2 behavior (reject all bridges in Inline) and Inline-mode arks cannot use outbound bridges at all. The Article 2 ("Bridge Is the Output Boundary") guarantee for Amoeba-shape deployments is broken: a no-thread, no-channel ark cannot emit events to other arks. The deployer who needs the substrate's Output stage in Inline mode has to switch to SingleThread, paying for a runtime thread they would otherwise not need.

A second failure mode: an implementer makes direction implicit by adding a "skip recv thread" code path without an explicit declaration. The deployer configures a bridge expecting inbound + Inline; the build accepts it; events never arrive because the recv thread is silently not spawned. Silent failure. The explicit declaration in BridgeConfig forces the deployer to acknowledge the constraint at config time and surfaces incompatibility as a BuildError, not a runtime no-op.

---

## How to Use This Document

When implementing a component:

1. Find all chains that mention your component
2. Read from ROOT to LEAF
3. The ROOT tells you WHY
4. The LEAF tells you WHAT to do
5. The "What goes wrong" tells you what happens if you ignore the chain

When adding a new design decision:

1. Trace forward: what does this decision force?
2. Trace backward: what existing decisions constrain this one?
3. If the chain crosses a phase boundary (Signal → Runtime, Memory → Bridge), document it here

---

*This document is a methodology experiment. See docs/discussion_spec_to_code_traceability.md for the theoretical framework. Chains 1-9 were discovered during a Haiku 4.5 cold code run. Chains 10-13 were added for v0.5 features. Chains 14-16 were added following the D1-D10 sandboxing/trust decisions. Note: Chain 15 supersedes Chain 3's cfg convention.*
