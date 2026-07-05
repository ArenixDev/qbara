# qBara — Technical Architecture

*Ephemeral, typed, embeddable intelligent ark runtime. No network. No runtime dependency. No opinions about your domain.*

*For the conceptual framework (Signal / Memory / Analysis / Judgment, capability mapping, design principles), see [02_framework.md](02_framework.md).*

---

## Design Principles

1. **Severable.** Zero knowledge of any specific deployer project. Generic over user-provided event types. The crate is a tool, not a framework.
2. **Embeddable.** Library, not a server. No background threads unless the deployer opts in. Sync-first core using crossbeam channels; optional `async` feature flag adds `Subscription::into_stream()` for tokio integration. The core does not depend on any async runtime.
3. **Ephemeral-first.** Arks are cheap to create and destroy. Spin up per-session, per-request, per-agent. No global state. No singleton.
4. **Zero-copy in-process.** Events are `Arc<T>` shared references. No serialization between in-process consumers. Serialization only at trust boundaries (bridges).
5. **Type-safe events, string-routed topics.** The bus is generic over the event type (`Bus<T: Event>`); the compiler enforces that publishers and subscribers agree on event shape. Topics are `&'static str` returned by the `Event::topic()` method. The event type `T` is the compile-time contract; the topic string is the runtime routing label. **Topic pattern matching rules:** patterns ending in `.*` are prefix matches (`"ingest.*"` matches any topic starting with `"ingest."`; e.g., `ingest.raw`, `ingest.raw.batch`). Patterns without `.*` are exact matches (`"ingest.raw"` matches only `"ingest.raw"`). `"*"` alone matches all topics. No other wildcards (`**`, `?`, `{a,b}`) are supported. The same **pattern compilation** (string → closure) is shared by Processor registration, subscriber filters, and topic_config. The **dispatch behavior** differs: topic_config uses most-specific-wins (one match: exact > longest prefix > default). Processors and subscribers use all-match (every matching pattern fires, in registration order). The pattern-to-closure compilation is one function; how matches are used depends on context.
6. **Extensible via layers, not configuration.** The core kernel (Bus, Event trait, channels) is small. The full runtime (Processors, Memory, Analysis, Judgment, execution models) is a medium-sized system built on that kernel. Optional capabilities (persistence, bridging, signing, metrics) are feature-flagged layers. The kernel is small; the runtime is not.

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                        LAYERS (optional)                  │
│                                                          │
│  ┌─────────┐ ┌──────────┐ ┌─────────┐ ┌──────────────┐ │
│  │Persistence│ │ Bridge  │ │ Metrics │ │ Policy       │ │
│  │(SQLite)  │ │(IPC/net) │ │(export) │ │(filter/ACL)  │ │
│  └────┬─────┘ └────┬─────┘ └────┬────┘ └──────┬───────┘ │
│       │            │            │              │          │
│  ─────┴────────────┴────────────┴──────────────┴──────── │
│                                                          │
│  ┌────────────────────────────────────────────────────┐  │
│  │                    CORE                             │  │
│  │                                                    │  │
│  │  Bus<T>          Channel<T>       Subscription<T>  │  │
│  │  (topic registry) (bounded queue)  (filtered recv) │  │
│  │                                                    │  │
│  │  BackpressurePolicy    DropPolicy                   │  │
│  └────────────────────────────────────────────────────┘  │
│                                                          │
│  ┌────────────────────────────────────────────────────┐  │
│  │                 FOUNDATION                         │  │
│  │                                                    │  │
│  │  crossbeam::channel    Arc<T>    AtomicU64 (seqno) │  │
│  └────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────┘
```

---

## Signal Kernel (Internal API)

Bus<T> is the internal Signal kernel. It is NOT the public API. Deployers use `QBara<T>` via the builder (see 03_sdk.md). Bus<T> is documented here for implementers, not deployers.

```rust
// ── The bus (internal to qBara runtime) ────────────────

/// The internal topic-routed event bus. Owned by QBara<T>/RuntimeState<T>.
/// Not directly exposed to deployers.
struct Bus<T: Event> {
    // Internal: topic registry, channels, sequence counter
}

impl<T: Event> Bus<T> {
    /// Create a new bus with default config.
    pub fn new() -> Self;

    /// Create with explicit config (buffer sizes, drop policies).
    pub fn with_config(config: BusConfig<T>) -> Self;

    /// Publish an event. Returns immediately.
    /// Backpressure handled per topic's configured policy.
    pub fn publish(&self, event: T) -> PublishResult;

    /// Publish a batch (single sequence number for ordering).
    /// Returns Err(SignalError::BatchTopicMismatch) if events span multiple topics.
    pub fn publish_batch(&self, events: Vec<T>) -> Result<PublishResult, SignalError>;

    /// Subscribe to events matching a filter.
    /// Returns a Subscription handle.
    pub fn subscribe<F>(&self, filter: F) -> Subscription<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static;

    /// Subscribe to all events (no filter).
    pub fn subscribe_all(&self) -> Subscription<T>;

    /// Subscribe as part of a consumer group (competing consumers).
    /// Events are distributed across group members; each event goes to
    /// exactly one consumer in the group. For pipeline stages, work
    /// distribution, load balancing.
    pub fn subscribe_group<F>(&self, group: &str, filter: F) -> Subscription<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static;

    /// Create a bus from a pool (enterprise, high-throughput).
    /// Reuses pre-allocated channel buffers instead of fresh allocation.
    pub fn from_pool(pool: &BusPool, config: BusConfig<T>) -> Self;

    /// Graceful shutdown: stop accepting new publishes, drain existing
    /// queues, wait for consumers to finish (up to timeout).
    pub fn drain_and_close(self, timeout: Duration);

    /// Snapshot of bus health (queue depths, drop counts, consumer count).
    pub fn stats(&self) -> BusStats;
}

/// Pre-allocated channel buffer pool for high-throughput deployments.
/// Reduces allocator pressure when creating/destroying many bus instances.
pub struct BusPool {
    // Internal: reusable channel buffers, lock-free allocation
}

impl BusPool {
    pub fn new(config: PoolConfig) -> Self;
}

pub struct PoolConfig {
    pub max_buses: usize,          // max concurrent bus instances
    pub default_buffer_size: usize, // pre-allocated per channel
}

/// Bus is Clone (cheap Arc-based sharing between producers/consumers).
impl<T: Event> Clone for Bus<T> { ... }

/// Bus is Drop (cleanup on last reference gone — ephemeral).
impl<T: Event> Drop for Bus<T> { ... }


// ── Events ────────────────────────────────────────────

/// User-defined event type. Requires Clone + Send + Sync + 'static.
/// Sync is needed because Arc<T> is shared across worker threads.
/// The topic() method enables routing; priority() enables ordering.
pub trait Event: Clone + Send + Sync + 'static {
    /// Topic name (for routing, metrics, debugging).
    fn topic(&self) -> &'static str;

    /// Priority metadata. Advisory: the bus delivers in FIFO order regardless
    /// of priority. Deployers can use Priority in Processor logic, subscriber
    /// filters, telemetry, or bridge routing decisions. Real-time priority
    /// delivery (priority channels) is a post-v1 optimization.
    fn priority(&self) -> Priority { Priority::Normal }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    Low,        // Telemetry, metrics
    Normal,     // Standard events
    High,       // Lifecycle, state changes
    Critical,   // Security violations, failures
}


// ── Subscriptions ─────────────────────────────────────

/// A filtered view of the bus. Receives matching events.
#[non_exhaustive]
pub enum SubscriptionError {
    Disconnected,  // bus closed, ark shut down, or restart invalidated this handle
}

pub struct Subscription<T: Event> {
    // Internal: filtered receiver
}

impl<T: Event> Subscription<T> {
    /// Blocking receive. Returns Disconnected if bus is closed (shutdown, drop, restart).
    pub fn recv(&self) -> Result<Arc<T>, SubscriptionError>;

    /// Non-blocking. Ok(None) = no event ready. Err(Disconnected) = bus closed.
    pub fn try_recv(&self) -> Result<Option<Arc<T>>, SubscriptionError>;

    /// Drain all buffered events. Returns whatever is queued; empty vec on disconnect.
    pub fn drain(&self) -> Vec<Arc<T>>;

    /// Convert to async Stream (requires `async` feature flag).
    #[cfg(feature = "async")]
    pub fn into_stream(self) -> impl Stream<Item = Result<Arc<T>, SubscriptionError>>;
}


// ── Configuration ─────────────────────────────────────

pub struct BusConfig<T: Event> {
    /// Default buffer size per topic (can be overridden per-topic).
    pub default_buffer_size: usize,      // default: 1024

    /// Default drop policy when buffer is full.
    pub default_drop_policy: DropPolicy<T>, // default: DropOldest

    /// Per-topic overrides. Patterns use the same matching rules as Processors
    /// (exact match beats prefix, longer prefix beats shorter prefix, default
    /// is the fallback). Not a HashMap because pattern keys require ordered
    /// matching, not exact-key lookup.
    pub topic_configs: Vec<(String, TopicConfig<T>)>,
}

pub struct TopicConfig<T: Event> {
    pub buffer_size: usize,
    pub drop_policy: DropPolicy<T>,
}

pub enum DropPolicy<T: Event> {
    /// Drop oldest events when full. Good for telemetry/metrics.
    DropOldest,

    /// Drop newest events when full. Preserves history.
    DropNewest,

    /// Block the publisher until space is available.
    /// USE WITH CAUTION: only for low-frequency critical events.
    /// Never use on a hot-path producer.
    BlockProducer,

    /// Call a user-provided overflow handler with the rejected event.
    /// The handler takes responsibility (spill to disk, log, redirect, discard).
    /// The event is NOT enqueued into the buffer; the handler is the alternative.
    Overflow(Arc<dyn Fn(T) + Send + Sync>),
}


// ── Stats ─────────────────────────────────────────────

pub struct BusStats {
    pub total_published: u64,
    pub total_delivered: u64,
    pub total_dropped: u64,
    pub subscriber_count: usize,
    pub per_topic: HashMap<String, TopicStats>,
}

pub struct TopicStats {
    pub published: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub buffer_depth: usize,
    pub buffer_capacity: usize,
}
```

---

## Core Decisions (Can't Be Changed Later)

These decisions are baked into the foundation. They cannot be retrofitted without breaking the API or rewriting the core. Everything not in this list is a layer.

### 1. Broadcast + Work-Queue Delivery

Both patterns coexist on the same bus:
- `subscribe()` / `subscribe_all()`: **broadcast**. Every subscriber gets every matching event. For fanout (multiple consumers all need the same event).
- `subscribe_group()`: **competing consumers**. Events distributed across group members; each event delivered to exactly one consumer. For pipeline stages, work distribution, load balancing.

**WHY both:** Some deployers need broadcast (one event consumed by multiple systems). Others need competing consumers (events distributed across a worker pool). Shipping broadcast-only forces work-queue consumers to deduplicate externally. Shipping work-queue-only forces broadcast consumers to register N groups. Neither retrofits cleanly.

### 2. Event Trait Bounds: `Clone + Send + Sync + 'static`

This is the minimum. The core never requires `Serialize`, `Hash`, `Eq`, or any other bound. Layers that need more add their own bounds:
- Persistence layer uses facet-separated methods (`store_blob`, `store_embedding`, `store_indexed`) with typed parameters
- Bridge codec (deployer-provided) defines its own bounds on T; bincode codecs require `Serialize + DeserializeOwned`
- Signing layer requires `Serialize`

**WHY these bounds:** `Clone` for fan-out (broadcast clones `Arc<T>`). `Send` for cross-thread transfer (WorkerPool, spawn). `Sync` for concurrent read access via `Arc<T>` (`Arc<T>: Send` requires `T: Sync`). `'static` for storage in long-lived runtime state. Adding bounds is a breaking change for every deployer, so these are the minimum set that supports all three execution models. No `Serialize`, `Hash`, or `Eq`; layers add their own bounds.

### 3. Ordering Guarantees (Execution-Model-Dependent)

Ordering guarantees depend on the chosen execution model (see 04_runtime.md § Execution Model):

- **Inline and SingleThread models:** per-topic ordered delivery for broadcast. Registration-order execution for multiple matching Processors. Synchronous chaining within a tick.
- **WorkerPool model:** no cross-event ordering guarantee. Per-event registration order preserved (both matching Processors run in order on the same worker), but across events, order is non-deterministic.
- **Across topics:** no ordering guarantee in any model. Consumers that need cross-topic ordering use the tick sequence number from `publish_batch()`.
- **Across bridges:** per-topic ordering preserved at the bridge level. Global ordering across bridges is not guaranteed.

**WHY defined early:** Ordering guarantees are a contract deployers build assumptions on. The execution model choice is made at build time and determines which guarantees apply. The guarantees per model are fixed and cannot change without a breaking release.

### 4. Ark Pooling as a First-Class Concept

`QBaraPool` provides pre-warmed ark pooling for high-throughput deployments. `pool.acquire()` returns a ready-to-use ark (seed loaded, bus created, subscriptions wired). `pool.release()` returns the ark for reuse.

**WHY in core:** deployers building swarms (per-request processing, distributed training, per-agent pipelines) create and destroy thousands of arks. Without pooling, each creation pays allocation + seed loading + encoder initialization. The `QBaraPool` API and `PoolConfig` are public; the internal `BusPool` (channel buffer reuse) is an implementation optimization within the Signal kernel, not a public concern.

### 5. Contract Enforcement: Self vs External

Contract limits split into two categories with different enforcement mechanisms:

- **Self-enforceable** (graph node count, graph edge count, store size, TTL, event count): cheap to check internally. Built into core. The ark checks and self-terminates on breach. No external enforcer needed.
- **Externally-enforceable** (total memory, CPU%, GPU time): requires external observer. qBara exposes operational telemetry hooks; the deployer provides enforcement. If no enforcer is provided, these limits are stored in the Contract and reported via operational telemetry (if enabled) but not enforced at runtime; breach detection requires an external monitor.

The enforcer is whatever the deployer wants: a platform control plane, another ark, a monitoring daemon, or nothing. We provide the hooks, not the policy.

Long-lived arks (Dolphins, Whales) may have an internal contract in addition to the external ceiling. The ark self-governs resource allocation within the external limit (e.g., splitting 4GB between model, store, graph, bus). The external enforcer only sees telemetry and can only act coarsely (kill, pause, throttle). Internal optimization is the ark's concern.

**WHY can't-bolt-on:** If self-enforceable limits aren't checked in core from day one, every deployer reimplements the checks externally. If telemetry hooks aren't in the API from day one, deployers can't build enforcement. The hooks must be present even if unused.

### 6. Telemetry: Two Separate Pipes

Telemetry is an opt-in capability (feature flag), not a requirement. When enabled, two independent pipes:

| Pipe | Content | Consumer | Cadence |
|------|---------|----------|---------|
| **Data** | Results, findings, intelligence output | Domain consumer (deployer's data pipeline) | Per-event or per-batch (domain-driven) |
| **Operational** | CPU, memory, latency, throughput, errors | Enforcer, ops, monitoring | Periodic sampling (infrastructure-driven) |

These are separate interfaces. Mixing them pollutes both. The data consumer doesn't want CPU metrics. The ops team doesn't want domain findings.

**WHY can't-bolt-on:** If telemetry is a single undifferentiated pipe in v1, splitting it in v2 is a breaking change for every deployer that parses the output. Two pipes from day one, even if most deployers only use one (or neither).

### Consolidated Can't-Bolt-On List

Items that must be in the initial design because retrofitting them requires breaking changes:

1. Broadcast + work-queue delivery coexisting on same bus (Core Decision #1)
2. Event trait bounds: `Clone + Send + Sync + 'static` (Core Decision #2)
3. Per-execution-model ordering guarantees (Core Decision #3)
4. Ark pooling as first-class concept: QBaraPool API + BusPool internals (Core Decision #4)
5. Contract self-enforceable vs externally-enforceable limit split (Core Decision #5)
6. Telemetry dual-pipe (data vs operational) (Core Decision #6)
7. Seed metadata: encoder_id, dimensions, encoder_weights_hash, schema_version, content_hash, capabilities, signature sidecar (§ Seed Metadata)
8. Bridge trust filter closure on every bridge (§ Bridge)
9. Attestation levels on SignedEnvelope with `#[non_exhaustive]` (§ Signing)
10. Topic pattern compilation shared across Processors, subscribers, and topic_config (Design Principle #5)
11. Signing ON by default; opt-out via `no-signing` (§ Signing)
12. WASM as default processor execution model; capability manifest on seeds (§ Processor Execution Model)

---

## What qBara Does NOT Do (And Why)

| Excluded Feature | Why |
|-----------------|-----|
| Schema registry | Version tag on events is sufficient. A registry adds complexity and a coupling point. |
| Built-in serialization format | Users choose protobuf, JSON, FlatBuffers, raw bytes. qBara never imports a serialization library in core. |
| Async runtime requirement | Works synchronously with crossbeam. Async is an optional feature flag. |
| Global state / singletons | Multiple bus instances coexist independently. No shared registry. |
| Configuration files | Programmatic config only. Library, not a service. |
| Logging in core | Optional `tracing` feature flag. |
| Allocator opinions | Works with system allocator. Users choose jemalloc, mimalloc, etc. |
| Network discovery / clustering / peers | qBara is local to its process. Bridge trait is the escape hatch. |
| Content inspection | qBara routes by topic and priority. Content inspection is the deployer's job. |
| Event persistence in core | Persistence is an optional layer (PersistenceBackend/SqliteBackend). Core is memory-only. |
| Aggregation across arks | Bridge is the output boundary. Combining results from N arks is the consumer's architecture. |
| Cross-ark ordering | UUIDv7 timestamps on output, per-topic ordering within an ark. Ordering across arks is the deployer's problem. |
| Multi-tenancy awareness | No "tenant" concept. Each ark is self-contained. Isolation between arks is deployment topology (same-process, separate-process, WASM sandbox). |
| Event replay | Replay requires serialized event storage, which requires `T: Serialize` (Article 8 forbids this in core). Deployers implement replay via a journaling Processor. |

---

## Serialization Strategy

qBara does not mandate a serialization format. Events pass through the bus as `Arc<T>` (zero-copy, in-process). Serialization only occurs at layer boundaries:

| Context | Serialization | Responsibility |
|---------|--------------|----------------|
| In-process | None (`Arc<T>`) | qBara core |
| PersistenceBackend | Facet-separated: blobs as `&[u8]`, embeddings as `&[f32]`, indexed as `&[(&str, &str)]` | Persistence layer |
| Bridge (same language) | User's choice | Bridge layer |
| Bridge (cross-language) | User's choice (protobuf, JSON, etc.) | Bridge layer |

Storage is facet-separated via PersistenceBackend methods: `store_blob(&[u8])` for raw payloads, `store_embedding(&[f32])` for vectors, `store_indexed(&[(&str, &str)])` for queryable metadata. Each facet has its own typed method; no generic serialization needed in the storage path. qBara never imports prost, serde_json, or any serialization library in core.

### Seed Metadata (Can't-Bolt-On)

Seeds (pre-loaded SQLite files) must carry metadata declaring how they were built. At minimum:

```
Seed metadata:
  encoder_id: "all-MiniLM-L6-v2"    # which encoder produced the embeddings
  dimensions: 384                     # embedding dimensions
  signature: <bytes>                  # seed integrity (if signing enabled)
  created_at: <timestamp>            # when the seed was built
  schema_version: 1                  # seed schema version for compatibility
```

At startup, the ark verifies compatibility: "this seed was built with encoder X at dimension N. My encoder is X at dimension N. Match." Mismatch = refuse to start.

**WHY can't-bolt-on:** If seeds don't carry encoder metadata from day one, you get silent incompatibility when someone swaps encoders. The embeddings look like valid floats but cosine distances are garbage. The failure mode is wrong answers, not errors. By the time you notice, every result from that ark is corrupted. Retrofitting metadata onto existing seeds requires a migration; requiring it from day one costs nothing.

---

## Optional Layers (Feature Flags)

### `persistence` — SqliteBackend

Persistence is the Memory layer's entity storage (embeddings, graph, indexed fields, blobs), implemented by `PersistenceBackend` (see 04_runtime.md § Memory Layer). The reference implementation is `SqliteBackend` with dual-tier support (hot `:memory:` + warm disk-backed seed). Configured via the builder's `.memory()` section (see 03_sdk.md § DEFINE).

There is no separate event-journaling drain. If a deployer needs raw event persistence (audit log), they write a Processor that subscribes to all topics and calls `ctx.store_blob()` per event. The framework provides the storage; the deployer decides what to store.


### `bridge` — Cross-process / cross-network

Bridge runtime state is internal (`pub(crate)`). Deployers configure bridges via `BridgeConfig<T>` in the builder (see 04_runtime.md § BridgeConfig). The runtime manages transport connections, codec encoding/decoding, signing, and handshake internally.

```rust
pub trait BridgeTransport: Send + Sync {
    /// Send bytes to the remote end. Returns after delivery or timeout.
    fn send(&self, bytes: &[u8], timeout: Duration) -> Result<(), BoxError>;
    /// Receive bytes from the remote end. Returns after data arrives or timeout.
    /// On timeout, returns Err (not a fatal error; the caller retries or checks
    /// the kill flag). This timeout is the shutdown mechanism: the Drop impl
    /// sets a kill flag and the recv thread exits after the next timeout.
    fn recv(&self, timeout: Duration) -> Result<Vec<u8>, BoxError>;
}

// Provided transports:
pub struct UnixSocketTransport;  // local IPC
pub struct QuicTransport;        // network
// Users can implement BridgeTransport for anything else.

// Threading model: each configured bridge spawns a dedicated receive thread
// that calls transport.recv() in a loop and publishes deserialized events to
// the bus's inbound channel. This thread is managed by the runtime; the deployer
// does not interact with it. The send path is called from the runtime's event
// output path (no separate thread). Inline arks cannot have inbound bridges
// (no runtime thread to spawn the receiver; .build() rejects this).
```

The trust filter is where the policy layer hooks in. Events only cross the bridge if the filter returns true. Deployers provide their own trust logic. qBara doesn't care; it just calls the closure.

Bridges support an optional handshake protocol (`BridgeHandshake`) configured per bridge. `MutualAuth` performs signed mutual authentication before data flows; the ark is killed on any handshake failure (deny, invalid signature, timeout). See 04_runtime.md § BridgeHandshake for the full protocol.

### `metrics` — Observability

Operational metrics are handled by the `OperationalTelemetry` trait (see 05_governance.md § Telemetry). PrometheusExporter implements `OperationalTelemetry` (behind `metrics-prometheus` feature flag). Domain result telemetry is handled by the `DataTelemetry` trait. Both are configured in the builder via `.telemetry()`.

### `signing` — Cryptographic event signing

Signing is configured per bridge via `BridgeConfig.signing: Option<SigningConfig>` (see 03_sdk.md § DEFINE, Dolphin example). The bridge layer handles signing on outbound events and verification on inbound events automatically.

```rust
/// Internal byte-level envelope. NOT generic over T. The bridge layer:
/// 1. Encodes T via BridgeCodec<T> to payload bytes
/// 2. Signs payload bytes + metadata into SignedEnvelope
/// 3. Sends SignedEnvelope via BridgeTransport
/// On receive: verify signature, decode payload via BridgeCodec<T> to T.
/// This imposes zero trait bounds on T (Article 8). The codec handles
/// serialization; signing operates on the codec byte output.
pub(crate) struct SignedEnvelope {
    pub payload: Vec<u8>,       // BridgeCodec<T>::encode() output
    pub signature: Vec<u8>,
    pub signer_id: [u8; 32],   // public key fingerprint
    pub timestamp: u64,         // signing time (replay prevention)
    pub sequence: u64,          // monotonic (ordering + gap detection)
    pub attestation: Attestation,  // provenance: signer's relationship to the result
}

/// Graduated attestation levels. Assigned automatically by the runtime
/// based on the event's path through the ark.
#[non_exhaustive]
pub enum Attestation {
    /// A: this ark produced this result from its own Analysis/seed data.
    Originated,
    /// B: this ark processed data received from a verified bridge source.
    Processed,
    /// C: this ark is forwarding a result it didn't produce.
    Forwarded,
    /// D: hardware-backed attestation blob from a TEE (post-v1; scaffolding only).
    HardwareAttested(Vec<u8>),
}
```

The bridge layer handles signing internally using `SignedEnvelope`. There is no `SignableEvent` trait; deployers do not implement signing logic. The bridge first encodes `T` via `BridgeCodec<T>` to bytes, then signs the bytes and wraps in `SignedEnvelope`. No `T: Serialize` bound is imposed by the signing layer; the codec handles serialization with whatever bounds it needs. On receive, the bridge verifies the signature, then decodes `T` from the payload bytes via the codec.

In-process events are NEVER signed (same trust boundary, zero overhead). Signing happens only at bridge boundaries when events cross trust domains. Unsigned events arriving on a signing-enabled bridge are rejected with `BridgeError::SignatureInvalid`.

**Article 13a enforcement (Chain 15):** Signing is compiled by default. The entire signing surface (`SigningConfig`, `BridgeConfig.signing`, `BridgeHandshake::MutualAuth`) is gated with `#[cfg(not(feature = "no-signing"))]`. The `signing` feature exists in the feature matrix (it is what `default` enables, pulling in `ed25519-dalek` and `serde`), but the code-level gate is `no-signing` as the opt-out. Deployers who need to disable signing must explicitly opt out with `features = ["no-signing"]` or `default-features = false`. When signing is disabled via `no-signing`, these types do not compile. There is no placeholder, no test-mode signing, no intermediate state between "unsigned" and "ed25519-verified." This is a deliberate security philosophy: deployers must actively choose to disable security. See constitution Article 13 for the rationale and the adversarial testing finding that motivated this decision.

### `policy` — Access control

```rust
/// Wraps a Bus with publish/subscribe ACLs.
pub struct PolicyBus<T: Event> {
    inner: Bus<T>,
    publish_check: Arc<dyn Fn(&str, &T) -> bool + Send + Sync>,  // (publisher_id, event)
    subscribe_check: Arc<dyn Fn(&str, &str) -> bool + Send + Sync>, // (subscriber_id, topic)
}
```

Deployers map this to their own access control model. qBara provides the hook; deployers provide the logic. PolicyBus is internal (`pub(crate)`); the deployer configures policy through the builder and interacts via the public `QBara<T>` API.

```rust
/// Builder config for policy. Closures, not a trait.
/// Consistent with bridge trust filters (also closures).
pub struct PolicyConfig<T: Event> {
    pub publish_check: Arc<dyn Fn(&str, &T) -> bool + Send + Sync>,   // (publisher_id, event) -> allow?
    pub subscribe_check: Arc<dyn Fn(&str, &str) -> bool + Send + Sync>, // (subscriber_id, topic) -> allow?
}
```

**What's checked:** publish and subscribe (including subscribe_group). Bridges have their own trust filters. ControlHandle operations are not policy-gated (orchestration, not per-user access).

**QBaraBuilder field:** `policy: Option<PolicyConfig<T>>` (behind `policy` feature flag)
**QBara runtime:** when policy is configured, the runtime wraps the internal Bus in PolicyBus. When not configured, no overhead.

**Identity model:** `publisher_id` and `subscriber_id` are string labels assigned by the deployer at handle creation time.

**Builder integration:**

```rust
.policy(|p| p
    .publish_check(|publisher_id: &str, event: &T| { /* deployer ACL logic */ true })
    .subscribe_check(|subscriber_id: &str, topic: &str| { /* deployer ACL logic */ true })
)
```

When policy is configured, `publisher()` and `subscriber()` require an identity label via `_with_id` variants:

```rust
let input = ark.publisher_with_id("ingestion-pipeline")?;
let output = ark.subscriber_with_id("result-consumer", "results")?;
```

Unidentified `publisher()` / `subscriber()` calls use a default identity of `"anonymous"`. The policy closures receive the identity and decide whether to allow the operation.

---

## Feature Flag Matrix

```toml
[features]
default = ["signing"]              # Signing ON by default; opt out with no-signing
async = ["tokio", "tokio-stream", "async-stream"]  # Subscription::into_stream()
persistence = ["rusqlite/bundled", "sha2", "zeroize"]  # SqliteBackend (plain SQLite)
encryption = ["rusqlite/bundled-sqlcipher", "sha2", "zeroize"]  # SqliteBackend (SQLCipher; StorageEncryption::Ephemeral)
bridge-unix = ["serde", "bincode"]  # Unix domain socket transport (bincode codec)
bridge-quic = ["quinn", "serde", "bincode"]  # QUIC transport (bincode codec)
tracing = ["dep:tracing"]          # Structured logging (optional; core has no logging)
metrics = []                       # OperationalTelemetry trait
metrics-prometheus = ["metrics", "prometheus"]
policy = []                        # ACL wrapper
signing = ["ed25519-dalek", "serde"]  # Signed envelopes, MutualAuth, TeeProvider (Article 13a)
no-signing = []                    # Disables signing (deployer must explicitly opt out of security)
wasm = ["wasmtime"]                # WASM sandboxed processors (default execution model)
native-processors = []             # Enables native closure processors (WASM is default)
untrusted-dev = []                 # Disables capability enforcement (development only; NEVER for production)
unlimited-fuel = []                # Allows max_cpu_fuel=0 (unlimited WASM execution; dangerous)
serde = ["dep:serde"]              # Serialization (required for bridge/persistence/signing)
```

**Signing is ON by default.** The `signing` feature is included in `default`. Deployers who need to disable signing must use `features = ["no-signing"]` or `default-features = false`. This is a deliberate security philosophy: deployers must actively choose to disable security, not accidentally forget to enable it.

**Feature selection guide:**

| Use case | Features |
|----------|----------|
| Minimal (Signal only) | none (signing still active via default) |
| Memory + Analysis | `persistence` |
| Memory + Analysis + Signing | `persistence` (signing is default) |
| Memory + Encrypted storage | `encryption` (not `persistence`) |
| Memory + Encrypted + Signing | `encryption` (signing is default) |
| Async subscribers | `async` |
| Bridges without signing | `no-signing` (must explicitly opt out) |
| Bridges with signing | default (signing is on) |
| Bridges with TEE attestation | default (deployer provides `TeeProvider` impl) |
| WASM sandboxed processors | `wasm` (default execution model) |
| Native closure processors | `native-processors` (full trust, no sandbox) |
| Development (no capability checks) | `untrusted-dev` (never for production) |
| Unlimited WASM fuel | `unlimited-fuel` (dangerous; for benchmarking only) |

**`persistence` and `encryption` are mutually exclusive.** Both activate `rusqlite` but with different bundled SQLite backends (`bundled` vs `bundled-sqlcipher`). Enabling both produces a linker conflict. Use `persistence` for plain SQLite; use `encryption` when `StorageEncryption::Ephemeral` is needed. All code gated on `#[cfg(feature = "persistence")]` also activates under `encryption`.

```toml
[dependencies]
crossbeam = "0.8"
petgraph = { version = "0.6", features = ["serde-1"] }  # serde-1: graph serialization for seeds and paging
uuid = { version = "1", features = ["v7"] }  # core dependency: Contract.ark_id

# Optional
tokio = { version = "1", features = ["rt", "sync"], optional = true }
tokio-stream = { version = "0.1", optional = true }
rusqlite = { version = "0.31", features = ["bundled"], optional = true }  # use "bundled-sqlcipher" instead of "bundled" when StorageEncryption::Ephemeral is needed
sha2 = { version = "0.10", optional = true }
zeroize = { version = "1", optional = true }
quinn = { version = "0.11", optional = true }
bincode = { version = "1", optional = true }
ed25519-dalek = { version = "2", optional = true }
serde = { version = "1", features = ["derive"], optional = true }
prometheus = { version = "0.13", optional = true }
tracing = { version = "0.1", optional = true }
wasmtime = { version = "21", optional = true }   # WASM sandboxed processor runtime

[dev-dependencies]
ort = "2"           # ONNX Runtime for test encoder
tempfile = "3"
```

Core dependencies: `crossbeam`, `petgraph`, `uuid`. Everything else is feature-flagged. `tracing` is the chosen logging facade (ecosystem standard for Rust libraries); enabled only when the `tracing` feature is active. Core emits no logs without the flag.

**Utility helpers:** `pub fn mb(n: u64) -> u64` and `pub fn gb(n: u64) -> u64` are convenience functions in `qbara::util` that return bytes (`n * 1024 * 1024` and `n * 1024 * 1024 * 1024`). Used throughout builder examples.

---

## Networking Analogies (for intuition)

| Network Concept | qBara Equivalent |
|----------------|-----------------|
| IP subnet | Topic namespace (`ingest.*`, `health.*`) |
| Routing table | Subscription registry (filter → consumer mapping) |
| CIDR wildcard | Topic pattern matching in filter closures |
| QoS / traffic shaping | BackpressurePolicy + DropPolicy per topic |
| Flow control (TCP window) | Bounded channel buffer size |
| VLAN isolation | Separate arks (per-agent, per-federation) |
| ACL on interface | Policy layer filter on publish/subscribe |
| NAT / firewall | Bridge trust filter (events transformed/blocked at boundary) |
| TTL | Ephemeral ark lifetime (Drop cleans up) |
| Trunk port | Bridge carrying multiple topics between arks |

---

## Deployer Examples

For complete builder examples (Amoeba through Whale), see [03_sdk.md](03_sdk.md) § Step 1: DEFINE.

---

## Security Model: Ephemeral Isolation

qBara's ephemeral ark model inverts traditional security assumptions.

**Traditional isolation** (containers, VMs, sandboxes): wall off long-lived processes from each other. The attack surface is the walls. The longer the process lives, the more time an attacker has to find a crack. Security is a function of wall strength over time.

**Ephemeral isolation** (arks): the process lives for milliseconds to seconds. State exists only in `:memory:` SQLite and in-process Rust structs. On drop, everything evaporates. There is no filesystem to escape to. No network socket to pivot through. No credentials cached between sessions. Each ark is a clean room that self-destructs.

**The attack surface shifts from runtime to supply chain.** You can't break out of an ark that no longer exists. The viable attack vector is poisoning the seed before the ark is born. This is solvable:

| Threat | Defense |
|--------|---------|
| Poisoned seed (tampered embeddings/graph) | Signed seeds, verified at load (ed25519) |
| Man-in-the-middle on seed distribution | Signed transport, ingestion proxy |
| Compromised central forge | Canary seeds (known-answer tests), provenance chain audit |
| Physical access to edge device | Seed signature verification; unsigned seeds rejected |
| Data residue after session | Architecturally impossible; `:memory:` SQLite evaporates on drop |
| Lateral movement from compromised ark | Nothing to move to; ark has no network, no filesystem, no persistence |

**Compliance implications:**
- "Where is the customer data?" In an ephemeral ark that no longer exists.
- "Can you prove deletion?" It was never persisted to disk. `:memory:` is gone on drop. The OS reclaims the pages.
- "What about processing records?" In a separate, auditable, non-ephemeral store that contains findings only, never raw data.
- Data residue is architecturally impossible. Not policy-enforced. Not cleanup-routine-dependent. The substrate guarantees it.

**WHY this matters:** Traditional security spends enormous effort on data lifecycle management: encryption at rest, secure deletion, retention policies, audit trails proving cleanup. Ephemeral isolation eliminates the category. The data never rests. There is nothing to encrypt at rest, nothing to securely delete, no retention to manage. The only security problem is seed integrity, which is a signing problem, not a data lifecycle problem.

---

## Remaining Open Questions

*Resolved items removed. Items also tracked in deferred_questions.md are noted. This list is for quick reference; deferred_questions.md is canonical for items with triggers.*

1. **Crate name:** `qbara` on crates.io? Availability unchecked.
2. **Thread model for persistence writes:** Both dedicated write thread and cooperative (`flush()`) will be supported. Deployer chooses per use case.
3. **Versioning:** How do bridge-connected buses handle event type version mismatches across different qBara releases?
4. **License:** Apache 2.0? MIT? Dual-license? Preference not stated.
5. ~~**Replay API**~~ → CLOSED. Replay requires stored serialized events, which requires `T: Serialize` in the persistence path. Article 8 forbids Serialize in core. Replay is a deployer-side pattern: write a Processor that journals events using the deployer's chosen serialization format. Not a framework feature.
6. **Error types `#[non_exhaustive]`:** Yes. All error enums use `#[non_exhaustive]` to allow adding variants without breaking deployer match statements. (Already specified in 04_runtime.md error taxonomy.)
7. **Tiered SQLite / qStore strategy:** See below. Also in deferred_questions.md.

---

## Open Decision: Tiered Storage Engines

**Status:** Open. The default implementation uses standard SQLite (rusqlite). Optimization comes after profiling under real load.

**Context:** SQLite is 150,000 lines of C built for every use case. A lightweight Amoeba ark doesn't need crash recovery, WAL journaling, full SQL parsing, triggers, views, foreign keys, or multi-process locking. A Dolphin running as a persistent intelligence server might need most of that. Different ark classes have fundamentally different storage needs.

**The plan (not yet decided, needs profiling data):**

| Tier | What | When | Capability |
|------|------|------|------------|
| **Storage: Memory-Only** | Memory-only (no SQLite at all) | Amoeba hot path, sub-millisecond | Key-value + blob in Rust HashMap/Vec. No SQL. No persistence. No C FFI. Maximum speed, minimum footprint. For arks that only need working state for microseconds. |
| **Storage: Stripped SQLite** | Stripped SQLite (SQLITE_OMIT_*) | Amoeba/Minnow, ephemeral, `:memory:` only | Remove journaling, WAL, triggers, views, foreign keys, authorization, VFS complexity. Same SQLite, leaner binary, smaller footprint. Performance improvement estimated at 20-30% (validation pending profiling data). |
| **Storage: Standard SQLite** | Standard SQLite (rusqlite) | Minnow/Dolphin, dual-tier (hot+warm), persistent seeds | Full capability. WAL mode for warm tier. The default reference implementation. |
| **Storage: Full SQLite** | Full SQLite + extensions | Dolphin/Whale, rich queries, vector search | sqlite-vss for vector similarity, full SQL for complex analytics, FTS5 for full-text search. Maximum capability. |

And eventually, potentially:

| Tier | What | When | Capability |
|------|------|------|------------|
| **Storage: qStore** | Purpose-built Rust engine | Hot tier replacement for Storage: Memory-Only and Storage: Stripped SQLite | Typed API, no SQL, no C FFI, integrated vector + graph (petgraph), compiler-inlineable. The long-term play. Replaces Memory-Only and Stripped SQLite with a unified Rust-native engine. Storage: Standard and Full SQLite remain for warm tier, seeds, and complex queries. |

**Approach:**
1. Build and test with standard SQLite (Storage: Standard) as the default
2. Profile under real workloads (swarm scenarios, persistent arks, mixed access patterns)
3. Identify actual hot paths and what SQLite features are never touched per ark class
4. Build Storage: Stripped SQLite based on profiling data
5. Evaluate whether Storage: Memory-Only and qStore are worth the engineering investment
6. Work backwards: the use cases tell us what to strip, not the other way around

**WHY not decide now:** Premature optimization. We don't know the actual hot paths yet. Stripping SQLite features before profiling risks removing something a use case needs or optimizing something that isn't the bottleneck. Standard SQLite is fast enough to prove the architecture. The architecture is what matters first.

**WHY document this now:** So future sessions know this is planned, not forgotten. The existence of a tiered storage strategy affects how the PersistenceBackend trait is designed (it must accommodate swapping backends without changing deployer code). The trait boundary is the can't-bolt-on part; the actual backends are replaceable.

---

## Implementation Estimate

| Component | Lines (approx) | Dependencies |
|-----------|----------------|--------------|
| Core (Bus, Subscription, Config) | ~400 | crossbeam |
| Persistence layer | ~200 | rusqlite |
| Bridge (trait + Unix socket) | ~300 | serde |
| Bridge (QUIC) | ~200 | quinn, serde |
| Metrics | ~100 | none (trait only) |
| Policy | ~100 | none (trait only) |
| Signing | ~200 | ed25519-dalek, serde |
| **Total** | **~1500** | modular |

The Signal kernel alone (Bus, Subscription, channels, backpressure) is ~400 lines. The full runtime with Processors, execution models, chain enforcement, and Memory integration is substantially larger. The line estimates are for the Signal kernel and individual feature-flagged layers, not the complete runtime.

---

*Origin: Session 038 (2026-04-05). Emerged from a spatial computing platform's internal event bus needs, recognized as a general-purpose primitive. Designed for severability from day one.*
