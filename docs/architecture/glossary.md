# qBara Glossary

---

## Core Concepts

### Ark
A running qBara unit. Common noun, lowercase. The thing you deploy, configure via the builder, and interact with at runtime. `QBara<T>` is the Rust type; "ark" is the term in prose and documentation. Arks range from disposable micro-arks (Amoebas) to persistent intelligence servers (Dolphins) to fully autonomous deployments (Whales). Each ark operates under an immutable Contract, is local to its process, and is identified by a unique `ark_id` (UUIDv7).

### Bus (internal)
The internal topic-routed event dispatch kernel used inside a `QBara<T>`. `pub(crate)`, not part of the public API. Deployers interact via `QBara<T>`, `Publisher<T>`, and `Subscription<T>`. Generic over the deployer's event type.

### Event
A user-defined Rust type implementing the `Event` trait (`Clone + Send + Sync + 'static`). Events have a topic (for routing) and a priority (for ordering). qBara never inspects event content; it routes by topic and priority only.

### Topic
A string identifier on an event used for routing. Subscribers filter by topic. Convention: dot-separated namespaces (e.g., `ingest.raw`, `results.verdict`, `health.report`). Topics are logical, not physical; they don't require pre-registration.

### Subscription
A filtered receiver attached to an ark. Receives events matching the subscriber's topic pattern. Two delivery modes: broadcast (gets every matching event) and consumer group (competes with other group members for events). Created via `ark.subscriber(pattern)` where `pattern` is a topic pattern string (e.g., `"results.*"`, `"results.verdict"`, `"*"`). The pattern is compiled to a filter closure internally using the same pattern compilation shared with Processors and `topic_config`.

### Broadcast Delivery
Every subscriber matching the topic receives every event. For fanout patterns where multiple consumers all need the same data.

### Work-Queue Delivery (Consumer Group)
Events distributed across group members. Each event goes to exactly one consumer in the group. For pipeline stages, work distribution, and load balancing.

### Backpressure
What happens when a subscriber can't keep up. Configurable per topic: drop oldest events, drop newest, block the producer (use with caution), or overflow to a deployer-provided handler.

### Drop Policy
The specific backpressure strategy applied when a channel buffer is full. Part of per-topic configuration.

---

## Ephemeral Concepts

### Ephemeral Ark
An ark designed for short-lived use. Created at the start of a session/request/pipeline, destroyed when done. All state evaporates on drop. The default mode; qBara is ephemeral-first.

### QBaraPool
A pool of pre-warmed arks for high-throughput deployments (`pool.acquire()` returns a ready-to-use ark). Reduces allocation and seed-loading latency when creating many arks rapidly. The deployer-facing pool.

### BusPool (internal)
A pre-allocated pool of channel buffers used internally to reduce allocator pressure. Not part of the public API. An internal optimization within the Signal kernel.

---

## Component Concepts

### Bridge
An optional layer that connects two Bus instances across a process or network boundary. Events are serialized at the bridge. A trust filter controls which events cross. qBara provides the `BridgeTransport` trait; deployers implement or choose a transport (Unix socket, QUIC, etc.).

### Trust Filter
A closure on a Bridge that determines which events are allowed to cross. The deployer provides the logic (Contract enforcement, agent permissions, etc.). qBara just calls the closure.

### SqliteBackend
The reference implementation of `PersistenceBackend`. Stores entity facets (embeddings, blobs, indexed fields) in SQLite. Supports dual-tier (hot `:memory:` + warm disk-backed seed). Interior mutability via Mutex for thread safety. Configured via `SqliteBackend::dual(HotConfig, WarmConfig)` in the builder.

### Signed Envelope
An optional cryptographic wrapper around events crossing trust boundaries. Contains the event, a signature, signer identity, timestamp (replay prevention), and sequence number (ordering + gap detection). In-process events are never signed.

### Policy Bus
An optional ACL wrapper around a Bus. Checks publish and subscribe permissions against deployer-provided rules before allowing operations.

### BridgeHandshake
Optional mutual authentication protocol before bridge data flow. `None` (default, data flows immediately), `MutualAuth` (signed challenge-response, kill on any failure), or `Custom` (deployer-provided protocol).

---

## Performance Concepts

### Zero-Copy
Events pass through the bus as `Arc<T>` shared references. No cloning, no serialization, no allocation per delivery. The event is allocated once on publish; all subscribers share the same allocation.

### Lock-Free
Core channel operations use lock-free data structures (crossbeam). No mutexes in the publish or subscribe hot paths.

---

## Memory Concepts

### Entity
The unit of knowledge in Memory. Has a string ID and up to four optional facets: embedding (Vec<f32>), graph node, indexed fields (key-value metadata), and blob (arbitrary bytes). Facets are independent; they compose by shared ID.

### Encoder
A trait (`Encoder`) that converts text into a fixed-dimension float vector (embedding). Pluggable; deployer provides the implementation. The reference test encoder is all-MiniLM-L6-v2 (384 dimensions) via ONNX Runtime; deployers bring their own for production use. In the three-tier cascade, the Encoder's primary role is canonicalization: resolving natural language references to canonical entity IDs that the indexed lookup tier (Tier 1) can match exactly. Embeddings are the bridge between human language and structured data, not the knowledge store.

### PersistenceBackend
A trait abstracting storage for entities. Methods separated by facet: `store_blob`/`load_blob`, `store_embedding`/`load_embedding`/`nearest`, `store_indexed`/`query_indexed`. The provided implementation is `SqliteBackend` with dual-tier support.

### GraphEngine
A trait abstracting the relationship graph. `add_node`, `add_edge`, `neighbors`, `shortest_path`, `serialize`/`deserialize`. The provided implementation wraps petgraph.

### Seed
A pre-built SQLite file containing embeddings, graph data, indexed fields, and metadata (encoder_id, dimensions, schema_version, signature). Created by SeedForge. Loaded at ark startup as the warm tier.

### SeedForge
A build-time tool (not a runtime component) that creates seed files. Populates embeddings, graph edges, indexed fields, signs the result.

---

## Analysis Concepts

### Analysis Methods
Composite queries spanning store + graph, accessed through ProcessorContext: `lookup` (exact indexed, Tier 1), `classify` (nearest-neighbor classification, Tier 2), `similar` (vector search), `related` (graph+vector intersection), `semantic_walk` (BFS with relevance pruning), `enriched` (entity + context). No standalone QueryEngine struct; methods live directly on ProcessorContext.

### IndexedResult
Result from `ctx.lookup()`: entity ID, key-value fields, optional temporal metadata (valid_from, valid_to), optional source_id for provenance. The structured return type for Tier 1 exact fact retrieval.

### Match
A query result: entity ID + similarity score.

### Classification
The result of `classify()`: `Confident` (score above threshold), `Uncertain` (below threshold, may trigger Judgment), or `Unknown` (no match).

### Processor
A deployer-provided function registered in the builder that receives events and a `ProcessorContext`, and returns result events. The glue between "event arrives" and "Analysis runs." Contains the domain logic. Registered per topic pattern.

### ProcessorContext
The handle a Processor receives to interact with Memory and Analysis. Each method checks its own component dependencies at call time (see 02_framework.md § Component Composition). Key methods: `encode()`, `encode_batch()`, `lookup()`, `lookup_at()`, `classify()`, `similar()`, `related()`, `neighbors()`, `weighted_neighbors()`, `load_node_data()`, `store_embedding()`, `store_embedding_with_ttl()`, `store_indexed()`, `store_indexed_temporal()`, `store_blob()`, `store_pair()`, `lookup_nearest_pair()`, `add_node()`, `add_edge()`, `delete()`, `delete_node()`, `invalidate_subgraph()`, `retroactive_flag()`, `set_baggage()`, `get_baggage()`, `publish()`, `origin_id()`.

---

## Judgment Concepts

### Attestation
Graduated trust level on a `SignedEnvelope`, assigned automatically by the runtime based on the event's path. Originated (A): this ark computed the result from its own seed. Processed (B): this ark computed using data from a verified external source. Forwarded (C): this ark is routing a result it didn't produce. HardwareAttested (D): hardware-backed TEE attestation blob attached (post-v1). `#[non_exhaustive]` to allow future levels.

### Classifier Closure
A deployer-provided closure passed to the `.judgment()` builder config: `Fn(&T) -> Option<(Classification, JudgmentContext)>`. Returns both the classification AND the context the model needs (embedding, neighbors, etc.) extracted from the event. The runtime calls it on every Processor output event. If it returns `Some((Uncertain, context))` or `Some((Unknown, context))`, the runtime escalates to the JudgmentModel with the provided context. If it returns `None`, no escalation. No trait needed; same pattern as topic filters and bridge filters.

### JudgmentModel
A trait for probabilistic reasoning. `decide(context)` takes Analysis output and returns a `Verdict`. Implemented by an embedded ONNX model (Whale), a bridge to an external LLM (Dolphin), or custom deployer logic.

### Verdict
The output of Judgment: label, confidence score, optional reasoning.

### JudgmentFallback
What happens when Judgment fails or is unavailable: `ReturnUncertain`, `EscalateViaBridge`, `Kill`, or `Custom`.

---

## Governance Concepts

### TtlMode
How the TTL deadline is enforced. `HardDeadline`: ark is guaranteed dead by the limit (starts graceful shutdown early; abandons remaining work if drain can't finish in time). `SoftDeadline`: graceful shutdown starts at the limit; ark may overshoot while draining (guarantees no data loss, not timing). Ephemeral arks default to HardDeadline; persistent arks typically use SoftDeadline.

### Contract
An immutable, UUID-tracked specification of resource ceiling, lifecycle policy, trust requirements, and data sovereignty. Formed at spawn, never renegotiated. 

### ErrorPolicy
Deployer-configured handling for each error category: `Ignore`, `Log`, `Kill`, `Restart`, or `Custom(closure)`.

### DataResidency
Contract field governing where data lives: `Ephemeral` (:memory: only), `LocalOnly` (data must not leave the machine via bridges; does not imply persistence; an in-memory ark with LocalOnly and no bridges is valid), `UpstreamDeltasOnly` (only computed deltas sent via bridge).

### ExfilPolicy
Contract field governing what crosses the bridge boundary: `FindingsOnly`, `EmbeddingsOk`, `Nothing`.

### Interceptor
Middleware hook on event flow. `on_publish` (before delivery) and `on_bridge_out` (before bridge send). Generic over `T: Event`. Actions: `Continue`, `Drop`, `Transform(T)`.

### Residency
The memory state of a persistent ark: `Hot` (full RAM), `Warm` (reduced), `Cold/Paged` (on disk), `Dead` (terminated).

### StorageEncryption
Contract field governing at-rest encryption of paged state. `None` (default, plaintext) or `Ephemeral` (ark-generated AES-256 key via OS CSPRNG, lives in memory only, dies with ark).

---

## Swarm Patterns

### The Blizzard
A named deployment pattern: thousands of Minnows launched simultaneously, each processing a local data partition in isolation. Results aggregate hierarchically (partition → regional → central persistent store). The biological analogy: Minnows school. Used for distributed training, parallel analytics, and any workload that benefits from per-partition isolation with centralized aggregation.

### GRPO Tournament
A named evaluation pattern: multiple isolated Whale arks with different model variants (e.g., different GRPO-trained weights) run against the same evaluation set. Each ark is isolated by Contract. An external aggregation process compares results and selects winners. Evolutionary model selection via sandboxed competition.

### Compute-Verify Pair
A named reliability pattern: ark A computes a result, ark B independently verifies it using different data or a different method. Output is trusted only when both agree. For high-stakes decisions where independent verification is a correctness requirement.

### Split-Knowledge
A named security pattern: two arks with complementary seeds. Neither produces useful results alone. Graph-only seed for one, vector-only for the other. Must cooperate through bridges. Compromise of one yields structurally useless data.

---

## Security Concepts

### Article 13 (Security Boundaries Are Binary)
Constitution article establishing that security mechanisms are fully operational or absent. Four clauses: (a) no placeholder cryptography; signing is real ed25519 or does not exist, (b) key material never crosses API boundaries, (c) signed seeds require verification, (d) memory safety should extend through FFI via memory-safe C compilation (Fil-C, ASan, pure Rust alternatives); deployer chooses approach based on threat model.

### Replay Window
Configuration on `SigningConfig` (`replay_window: usize`, default 1000). The number of recently seen inbound sequence numbers tracked per bridge. A duplicate sequence within the window is rejected as a replay attack. Bounded; oldest entries are evicted when the window fills.

### SeedVerifier
A trait for verifying seed file signatures at load time. Implementations: `NoVerify` (always passes; development only), `Ed25519Verify` (real ed25519 verification; requires `signing` feature). The Contract's `SigningRequirement` determines which verifier is used. `NoVerify` combined with `SigningRequirement::Ed25519` is rejected at build time (Article 13c).

### SignedEnvelope
Internal (`pub(crate)`) byte-level struct wrapping event data for cross-boundary transport. Contains: payload bytes (from `BridgeCodec`), ed25519 signature, signer_id (verifying key bytes), timestamp, monotonic sequence number, and `Attestation` level. Not generic over T; operates on codec byte output (Article 8). Requires `signing` feature (Article 13a).

### TeeProvider
A deployer-provided trait for hardware TEE (Trusted Execution Environment) attestation. Method: `attest() -> Result<Vec<u8>, BoxError>`. Returns a platform-specific attestation report (Intel SGX quote, AMD SEV-SNP report, ARM TrustZone blob). Optional field on `SigningConfig`. When present, outbound signed envelopes carry `Attestation::HardwareAttested` with the TEE blob. When absent or failing, falls back to software attestation. Requires `signing` feature.

### WasmProcessor
A compiled WASM module loaded at runtime for sandboxed event processing. Processor logic runs inside a wasmtime sandbox with optional fuel limits (instruction count cap) and memory page limits. The WASM module exports `alloc`, `process`, and `memory`. It cannot access the filesystem, network, other arks' memory, or signing keys. Defense against supply chain attacks on third-party processor code. Requires `wasm` feature.

### WasmEventCodec
A deployer-provided trait for serializing and deserializing events at the WASM boundary. Methods: `encode(&T) -> Vec<u8>` and `decode_results(&[u8]) -> Vec<T>`. Bridges the qBara event type T with the WASM module's binary representation. Requires `wasm` feature.

---

## Build and Capability Concepts

### Capability Manifest
A declaration in a seed file listing which ProcessorContext methods (capabilities) its processors need. At build time, the runtime computes the intersection of: what the manifest declares, what the deployer grants (via `CapabilityPolicy`), and what the Contract allows. Ungrantable capabilities are absent from the WASM host function table.

### CapabilityPolicy
A deployer-provided struct listing which capabilities are granted to WASM processors. Configured in the builder. The effective capabilities for a processor are the intersection of the CapabilityPolicy, the seed's capability manifest, and the Contract ceiling.

### TrustPolicy
A deployer-provided struct specifying which seed signing modes the builder accepts: unsigned, creator-signed, dual-signed, and which creator keys are trusted. Part of the trust hierarchy (Builder > Control Plane > SeedForge).

### Seed Build Kit
The set of tools and conventions for creating seed files: SeedForge (the build-time tool), the capability manifest schema, the signing workflow, and the encoder metadata (encoder_id, dimensions, encoder_weights_hash). Not a runtime concept.

### Fuel Metering / max_cpu_fuel
WASM instruction-count limit per processor invocation. Set in the Contract as `max_cpu_fuel: Option<u64>`. `None` uses a reasonable non-zero default. `Some(0)` (unlimited) requires `features = ["unlimited-fuel"]`. Native processors are not fuel-metered.

### SeedForge
A build-time tool (not a runtime component) that creates seed files. Populates embeddings, graph edges, indexed fields, signs the result. Seeds carry a capability manifest and encoder metadata. SeedForge is the lowest layer in the trust hierarchy: it produces artifacts subject to both the builder's Contract and the control plane's restrictions.

---

*Last updated: 2026-04-11 (capability manifest, CapabilityPolicy, TrustPolicy, seed build kit, fuel metering, SeedForge)*
