# Deferred Questions

*Items explicitly parked with rationale. These are not forgotten; they are sequenced. Each has a trigger condition for when it becomes actionable. The architecture docs (00-05, constitution, conventions, glossary) describe the complete system. This document describes implementation sequencing and items not yet resolved.*

---

## Recommended Build Order

*This is implementation guidance, not architecture. The spec describes the full system; this section suggests what to build first. An implementer can deviate from this order if their use case demands a different starting point.*

**Step 1: Signal + Memory + Analysis (Inline)**
The foundation. Validates the core thesis: event in → Processor → Memory → Analysis → result out.

- Signal kernel: Bus\<T\>, Event trait, broadcast delivery
- Execution: Inline mode (`process()`)
- Processor registration and topic matching
- Memory: single-tier `:memory:` via any PersistenceBackend implementation (HashMap-based is sufficient; SqliteBackend is the reference)
- Encoder trait (pluggable; test-only ONNX encoder via `ort` in dev-dependencies)
- Graph: petgraph in-memory
- Analysis via ProcessorContext: ctx.classify() + ctx.similar() (brute-force nearest)
- Contract: ttl and max_store_size (self-enforceable). max_memory reported via telemetry but not enforced at runtime (requires external monitor).
- Error taxonomy: QBaraError enum. ErrorPolicy: Log and Kill initially; Restart requires full lifecycle.
- Demo: Amoeba-class deep pattern detection. Push event, encode, classify, return Confident/Uncertain/Unknown.

**Step 2: Persistence + Seeds**
Adds durable knowledge. SqliteBackend with dual-tier (hot/warm). SeedForge. Seed verification. Temporal indexed facet (`store_indexed_temporal`, `query_indexed_at`) with valid_from/valid_to/source_id on the indexed table.

**Step 3: SingleThread Execution + Lifecycle**
Adds async processing. Publisher/Subscriber handles. publish()/publish_batch(). Full lifecycle state machine (Ready/Active/Paused/Paged/ShuttingDown/Dead). Idle detection. Graceful shutdown. Interceptors.

**Step 4: WorkerPool + Consumer Groups**
Adds parallelism. N worker threads. Competing-consumer delivery. Interior mutability upgrades.

**Step 5: Bridges + Signing**
Adds cross-boundary communication. BridgeTransport trait. Unix socket and QUIC transports. SignedEnvelope. Data sovereignty enforcement at bridge send.

**Step 6: Judgment**
Adds probabilistic escalation. JudgmentModel trait. Classifier closure + verdict mapper. Fallback policies.

**Step 7: Telemetry + Metrics + Policy**
Adds observability and access control. Dual-pipe telemetry. Prometheus exporter. PolicyBus.

**Step 8: Pools + Paging + Async**
Adds scale optimization. QBaraPool with pre-warming. BusPool for buffer reuse. Residency transitions. Subscription::into_stream().

**Step 9: Advanced Analysis + Polish**
Adds remaining Analysis methods (semantic_walk, enriched, related, neighbors). Edge case handling. Full integration tests across all archetype classes.

---

## Deferred to Post-Profiling

### Pool Sizing Heuristics
**What:** How BusPool decides pre-allocation sizes. Static config vs adaptive.
**Why deferred:** Need real swarm workloads to understand allocation patterns.
**Trigger:** Swarm load testing shows allocation contention.

---

## Deferred to Capability Breakdown

### Implementation Validation Strategy
**What:** End-to-end validation that the assembled system behaves correctly: does an ark produce expected results through the full Signal-Memory-Analysis-Judgment pipeline, do swarms produce expected aggregate outcomes, do residency transitions work under load. This is not about code-level testing (unit tests, integration tests are written alongside implementation as standard practice). This is about higher-level validation that requires enough of the system to exist to test as a whole.
**Why deferred:** Can't validate system-level behavior until multiple layers are implemented and integrated.
**Trigger:** Step 3 (SingleThread Execution + Lifecycle) complete; enough of the pipeline exists to run end-to-end.

### ~~QueryEngine API Design~~ → SKETCHED
**Status:** Initial API sketched in 04_runtime.md (similar, neighbors, related, semantic_walk, enriched, classify). Still needs validation against real query patterns. Not fully resolved; the sketch is a starting point, not final.
**Remaining trigger:** Implementation reveals whether the sketched methods cover real use cases.

---

## Deferred to Separate Discussion

### ~~Temporal Indexed Facet Implementation~~ → RESOLVED
**Status:** Moved to Step 2 (Persistence + Seeds) in the build order. The LLM positioning discussion established temporal facts as a core use case (frontier provider fact layers, government data integration, three-tier cascade with historical queries). Trait methods are already specified in 04_runtime.md. SqliteBackend adds valid_from, valid_to, source_id columns to the indexed table. No new concepts or dependencies.

---

## Deferred to Implementation

### ~~AsBytes Trait Design~~ → SUPERSEDED
**Status:** Replaced by facet-separated PersistenceBackend trait in 04_runtime.md. Blobs, embeddings, and indexed fields have separate methods with appropriate types. No single AsBytes trait needed.

### ~~ContractEnforcer Trait Design~~ → SKETCHED
**Status:** Initial trait sketched in 05_governance.md. Self-enforceable vs external split defined. DataResidency/ExfilPolicy enforcement points specified. Still needs implementation validation.

### ~~Interceptor / Middleware Chain Design~~ → SKETCHED
**Status:** Interceptor trait sketched in 04_runtime.md. Generic over T (fixed dyn-safety issue). on_publish/on_bridge_out hooks with InterceptAction<T>. Still needs implementation validation.

### Static Dispatch for Amoeba Hot Path
**What:** Optional generic type parameter on QBara for static dispatch, eliminating vtable overhead on the hot path. Sketch shape: `QBara<T, B = Arc<dyn PersistenceBackend>>` where B can be a concrete type.
**Why deferred:** Post-profiling optimization. The trait-object design is correct for initial implementation; static dispatch only matters when the backend is a bare HashMap and vtable cost is a measurable fraction of the operation.
**Trigger:** Profiling shows vtable dispatch is a measurable bottleneck on the Amoeba hot path.

### ~~Encoder Weights Hash in Seed Metadata~~ → RESOLVED
**Status:** Resolved. `fn weights_hash(&self) -> [u8; 32]` added to Encoder trait. `encoder_weights_hash` added to seed _metadata table. Seed verification step 6 checks it. SeedError::EncoderIncompatible covers mismatches.

### ~~max_graph_edges Contract Field~~ → RESOLVED
**Status:** Resolved. `max_graph_edges: usize` added to Contract. GraphEngine::add_edge rejects if either endpoint node doesn't exist.

### ~~ControlHandle Health Check~~ → RESOLVED
**Status:** Resolved. `is_alive()` and `wait_ready(timeout)` already specified on ControlHandle in 04_runtime.md.

### ~~BridgeTransport Timeout~~ → RESOLVED
**Status:** Resolved. `timeout: Duration` parameter added to both `send()` and `recv()` on the `BridgeTransport` trait. The recv timeout also serves as the Drop shutdown mechanism: the kill flag is checked after each timeout. See 00_crate_architecture.md § BridgeTransport and 04_runtime.md § Drop Protocol.

### Work-Queue Distribution Strategy
**What:** V1 uses a shared crossbeam bounded channel with multiple consumers calling recv(). Abstract the channel so the strategy can be swapped to work-stealing later without API changes.
**Trigger:** Work-queue delivery implemented; profiling shows tail-latency issues.
