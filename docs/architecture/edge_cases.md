# Edge Cases

*Known weird scenarios that the architecture must handle or explicitly not handle. Grows during implementation. Items partially addressed elsewhere are cross-referenced.*

---

## Ark Lifecycle

### Drop during active publish
A publisher calls `publish()` and another thread drops the QBara before delivery completes. **Drop is immediate.** In-flight events in the inbound channel are lost. crossbeam channel senders get a disconnect error on subsequent publishes; the Publisher's `publish()` returns `PublishResult::Dropped`. Rationale: qBara is ephemeral-first (Article 7). If the deployer wants graceful completion, use `ark.shutdown(timeout)` which drains the queue before dropping. Raw `drop(ark)` is the fast path for ephemeral arks where completeness is less important than speed.

### Pool exhaustion
QBaraPool is empty; all pre-warmed arks are in use. `acquire()` returns `Err(LifecycleError::PoolExhausted)`. It does not block and does not allocate a non-pooled ark. Rationale: blocking under high load makes the problem worse (backpressure cascades). Silent non-pooled allocation hides the capacity problem. An explicit error lets the deployer decide: retry, allocate manually, drop the request, or scale the pool. The deployer configures pool size to match expected concurrency; exhaustion means the sizing is wrong, not that the pool should silently degrade.

### Seed larger than hot tier budget
A seed's warm tier contains more data than the Contract allows in the hot tier. Promotion from warm to hot is limited by hot budget. The ark operates with partial hot-tier coverage; this is a runtime constraint, not a startup error. The dual-tier design (04_runtime.md § Dual-Tier Management) handles this: warm tier holds the full library, hot tier holds the working set. Promotion/demotion policy manages the budget.

### Seed loading latency for pools
A pool of 100 arks needs pre-warming. Each loads a 500MB seed. Sequential loading = 100 × load time. The `SharedSeed` / mmap approach (03_sdk.md § Shared Seeds) addresses this: warm tier is a shared memory-mapped file, not per-ark copies. Hot tier still per-ark. **GUESS:** mmap behavior with concurrent SQLite read-only access needs validation.

---

## Storage

### SQLite :memory: OOM
The hot tier (`:memory:` SQLite) exceeds available RAM. SQLite returns SQLITE_NOMEM. This relates to memory enforcement (05_governance.md § Data Sovereignty Enforcement): memory ceiling is best-effort for sub-second arks; the ephemeral isolation guarantee relies on `:memory:` evaporation on drop, not ceiling enforcement. For longer-lived arks, the self-enforceable `max_store_size` limit (checked on write) prevents unbounded growth. OOM from external memory pressure (other processes consuming RAM) is an OS-level concern, not a qBara concern.

### Warm tier file corruption
The disk-backed seed file is corrupted (bit rot, disk error, incomplete write). Signature verification catches tampering but not all corruption modes (a bit flip in data that the signature doesn't cover, or corruption after signature verification passes). Defense: SQLite's own integrity checks (`PRAGMA integrity_check`) at load time, in addition to signature verification. Cost: seconds for a large seed. Worth it for Dolphins; overkill for Amoebas (which don't use file-backed seeds).

### Embedding dimension mismatch at runtime
Seed says 384-dim. Encoder produces 384-dim. But a bridge delivers events with embeddings from a different encoder (768-dim). The PersistenceBackend's `store_embedding` should validate dimensions against the seed's declared value. Rejected with `EncoderError::DimensionMismatch`. This is a runtime check, not just a startup check.

---

## Concurrency

### Subscriber panic
A subscriber's callback panics. In Rust, panics unwind the thread. For Processors (which run in the ark's runtime): a panicked Processor should be caught with `std::panic::catch_unwind`, the event treated as a processing failure (trigger ErrorPolicy), and other Processors/subscribers unaffected. For work-queue: the event assigned to the panicked consumer should be redelivered to another group member or sent to dead-letter (deployer's ErrorPolicy choice).

### Bridge backpressure
The bridge transport is slow (network congestion, receiver not consuming). Events queue up in the bridge's outbound buffer. Default behavior: bridge has its own bounded buffer with the same DropPolicy model as bus topics. Configurable per bridge in the builder. The bridge's backpressure does not propagate to the internal bus; the bridge drops its own overflow independently.

### Processor chaining cycles
Processor A produces events matching Processor B's topic. Processor B produces events matching Processor A's topic. Addressed in 04_runtime.md § Chaining rules: max depth counter (default 8), events exceeding depth are dropped with ErrorPolicy triggered. No cycle detector; depth limit is the safety net.

### Multiple Processors matching same event
Two Processors registered for overlapping patterns (e.g., `ingest.*` and `ingest.raw`). Both match an `ingest.raw` event. Addressed in 04_runtime.md § Chaining rules: both run, in registration order. Deterministic and deployer-controlled.

---

## Security

### Replay attack on signed events
An attacker captures signed events from a bridge and replays them. The signature is valid. Defense: sequence numbers in SignedEnvelope detect gaps and replays. The receiving ark maintains a sliding window of seen sequence numbers. Window size is configurable; the tradeoff is memory (larger window) vs replay vulnerability (smaller window).

### Unsigned seed in signed environment
A deployer configures SeedVerifier but provides a seed without a signature. The SeedVerifier trait returns `Result<(), SeedError>`. The provided `Ed25519Verify` implementation returns `Err(SeedError::MissingSignature)` for unsigned seeds. Deployers who want fail-open for development use `NoVerify` instead of configuring a real verifier and then hoping it skips unsigned files.

### Memory-resident secrets
An ark processing sensitive data (passwords, API keys, PII) in `:memory:` SQLite: the data is in process memory until drop. If the process is memory-dumped (core dump, `/proc/pid/mem` read) before the ark dies, the data is exposed. Defense: disable core dumps in production (`ulimit -c 0`), use `mlock` to prevent swapping, or accept this as an OS-level concern outside qBara's scope. The ephemeral isolation claim is "data evaporates on drop," not "data is encrypted in RAM."

---

## Swarm

### Swarm member produces contradictory results
Two Minnows in a swarm process overlapping data and produce contradictory findings. This is the aggregator's problem (Article 2: bridge is the output boundary). qBara's output includes provenance: ark_id (UUIDv7), seed version (from seed metadata), timestamp, and the deployer can add data slice identifiers via event fields. The aggregator has enough information to detect and resolve conflicts.

### Pre-warmed ark goes stale
A pre-warmed ark sits in the pool for hours. Its seed was current at warm-up time but the persistent store has since updated. Options: pool can have a `max_idle` duration after which pre-warmed arks are discarded and replaced. Or the deployer accepts staleness as acceptable for their domain (most behavioral patterns don't change by the hour). This is a pool configuration choice, not an architecture decision.

---

## Multi-Tenant (Multiple Control Planes in Same Process)

### Structural isolation is sufficient; namespacing is not required
Multiple control planes (e.g., two independent host applications) can place arks in the same process. Each ark is self-contained by construction (own Arc'd state, own channels, own Contract). Rust's type system prevents cross-ark memory access through the qBara API.

Deployer responsibilities in multi-tenant scenarios:
- **Shared closure captures:** Processors from different control planes must not capture the same mutable state. This is the same deployer responsibility as single-tenant (conventions § Deployer Responsibilities).
- **Seed file replacement:** if one control plane's SeedForge updates a seed file while another's arks are reading it, SQLite's read snapshot isolation protects active arks. Verify in integration tests.
- **Telemetry discrimination:** if both control planes export to the same monitoring endpoint, use ark_id (UUIDv7, unique per ark) as a metric label discriminator. No framework-level namespacing is provided; the deployer adds labels at the telemetry layer.
- **Pool isolation:** each QBaraPool is independent. `acquire()` cannot return arks from a different pool. Structurally guaranteed (separate internal queues).
- **Resource coordination:** if both control planes configure external enforcers on the same host, the enforcers must coordinate resource budgets externally (same as two schedulers on one node). qBara's Contract declares the ceiling; the enforcer honors it; coordination between enforcers is outside qBara's scope.

---

## Seed Integrity

### Encoder weight mismatch (same dimensions, different model)
Seed built with encoder A (384-dim). Ark loads encoder B (also 384-dim, different model weights). Seed metadata checks pass (encoder_id and dimensions match if deployer reuses the ID string). Embeddings are in different semantic spaces; similarity results are garbage. Silent corruption.

Defense: add `encoder_weights_hash` to seed metadata and to the Encoder trait (`fn weights_hash(&self) -> [u8; 32]`). Verification at load rejects if hashes differ. Cost: one hash computation per seed load. Resolved. `encoder_weights_hash` added to Encoder trait (`fn weights_hash(&self) -> [u8; 32]`) and seed `_metadata` table. Verification at load rejects if hashes differ (SeedError::WeightsHashMismatch).

### Factually wrong but structurally valid seed
Seed built with correct embeddings for the wrong dataset. Signature verifies. Encoder matches. Ark confidently returns wrong facts. No error possible because the seed is valid; it's just wrong.

Not addressable architecturally. This is a supply-chain problem. Defense: canary seeds (known-answer test entries in every seed; verify at load that canary queries return expected results). Deployer's responsibility to validate seed content before deployment.

---

## Graph Integrity

### Edge insertion without target node (bypasses max_graph_nodes)
Contract limits max_graph_nodes. Processor calls `add_edge("A", "Z", 1.0)` where "Z" doesn't exist. If the GraphEngine auto-creates the target node, the node limit is bypassed via edge insertion. If it doesn't, the edge dangles.

Resolution required before implementation: GraphEngine::add_edge must return error if either node doesn't exist. No auto-creation. Deployer must call add_node first. This prevents node-limit bypass. **Resolved:** `max_graph_edges` has been added to Contract (default: 100_000). Edge count is checked on `graph.edge_count()` at `add_edge()`, same as `max_graph_nodes` is checked on insert. See 05_governance.md § Self-Enforceable Limits.

---

## Runtime Health

### Worker thread panic in WorkerPool (silent capacity degradation)
Worker panics inside a Processor. Thread exits. Event in-flight on that thread is lost. Remaining workers keep processing. Pool does not respawn. Throughput degrades silently.

Resolution: the ark runtime wraps every Processor invocation in `std::panic::catch_unwind`. Panicked Processor triggers ErrorPolicy for that event. Worker thread survives. If catch_unwind is not used, worker must respawn. The runtime catches panics, not the deployer.

### Runtime thread panics after spawn() (zombie ark)
build() succeeds. spawn() starts runtime thread. Thread panics on first tick. Ark is a zombie: build() said Ready, runtime is dead. Publisher handles still exist; publishes go to a dead channel.

Resolved. ControlHandle exposes `is_alive() -> bool` and `wait_ready(timeout) -> Result<(), LifecycleError>`. Deployer checks after spawn().

### Pool replenishment thread death (silent pool drain)
QBaraPool's background replenishment thread panics (e.g., seed load failure). Thread exits. Pool is not replenished. acquire() returns existing arks until pool is empty.

Resolution: the pool monitors the replenishment thread. On panic: respawn the thread. On repeated failure (3 consecutive panics): stop replenishing; `acquire()` returns existing arks until pool is empty, then `PoolExhausted`. Replenishment health is reported via operational telemetry.

### Paged ark deserialization failure (stuck Paged)
Persistent ark paged to disk. Wake trigger fires. Deserialization fails (bit rot, incomplete write). Ark fails to wake. Stays Paged indefinitely.

Resolution: on deserialization failure, transition to Dead, delete corrupted serialized state, trigger ErrorPolicy. The ark is not recoverable from corrupted paged state; the deployer should create a new ark from seed.

---

## Bridge Resilience

### Bridge transport blocks indefinitely
BridgeTransport::send() blocks on slow network or unresponsive receiver. If bridge backpressure is BlockProducer, the event processing pipeline stalls behind the bridge.

Resolved: `BridgeTransport::send()` and `recv()` take a `timeout: Duration` parameter. On timeout, bridge failure triggers ErrorPolicy. See 00_crate_architecture.md section on BridgeTransport.

### Replay protection window sizing
Signed events with sequence numbers. Receiver maintains a sliding window. No guidance on window sizing.

Guidance: window size should be at least (max_clock_skew_seconds × max_events_per_second). Document this formula in the signing section. Deployer sizes based on their throughput and acceptable replay vulnerability.

---

*This document grows during implementation as edge cases are discovered. Items here may trigger additions to the constitution, deferred questions, or architecture docs. Last updated: Session 038 failure mode analysis.*
