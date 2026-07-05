# Runtime: What Happens Inside an Ark

*What executes after `.build()`. How events flow through Signal, Memory, Analysis, and Judgment. Internal architecture that deployers don't touch directly.*

*For what the deployer writes, see [03_sdk.md](03_sdk.md). For governance and constraints, see [05_governance.md](05_governance.md).*

---

## Execution Model

The execution model determines who runs the event processing loop. Chosen at build time via `.execution()`. The choice determines ordering guarantees, publish() behavior, and throughput characteristics.

### Three Models

| Model | Who processes | publish() from external | ctx.publish() from Processor | Ordering guarantee | Best for |
|-------|--------------|------------------------|------------------------------|--------------------|----------|
| **Inline** | The calling thread | `process(event)` runs the full pipeline synchronously: Processors → interceptors → Judgment escalation → bridge forwarding → returns `ProcessResult<T>`. The calling thread pays all costs including outbound bridge sends. `publish()` is not available on Inline arks. | Synchronous within chain. | Yes: chain + registration order | Amoebas. Single event in, process, result out. Cheapest. No thread, no channel. |
| **SingleThread** | Dedicated runtime thread (one per ark) | Enqueues to inbound channel. Returns `PublishResult::Enqueued` or `Dropped`. | Synchronous within tick. No channel hop. | Yes: chain + registration order | Minnows, Dolphins. Sequential, deterministic. Throughput capped at one core. |
| **WorkerPool(n)** | Pool of n worker threads | Enqueues to inbound channel. Returns `PublishResult::Enqueued` or `Dropped`. | Enqueues (not synchronous). | **No cross-event ordering.** Per-event registration order preserved (both matching Processors run in order on the same worker). | High-throughput Dolphins where Processors are independent and ordering doesn't matter. |

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionModel {
    Inline,
    SingleThread,
    WorkerPool(usize),  // number of worker threads
}

// In the builder:
.execution(ExecutionModel::Inline)        // Amoeba
.execution(ExecutionModel::SingleThread)  // Minnow, Dolphin (default)
.execution(ExecutionModel::WorkerPool(4)) // High-throughput Dolphin
```

**Default: SingleThread.** If `.execution()` is not called, the ark uses SingleThread. It's the predictable default: deterministic, no surprising parallelism, works for all capability levels.

### Inline Processing (Amoeba Pattern)

The calling thread IS the processing loop. No runtime thread. No channel. `publish()` drives the full chain synchronously and returns the outcome:

```rust
let ark: QBara<MyEvent> = QBara::builder()
    .execution(ExecutionModel::Inline)
    .signal(SignalConfig::default())
    .processor("ingest.*", |event, ctx| { /* ... */ })
    .build()?;

// process() blocks, runs Processor inline, returns result with output events
let result: ProcessResult<MyEvent> = ark.process(event)?;
// result.events contains output events from Processors
// Classification is returned by Processor as an event (e.g., MyEvent::Verdict)
```

**Inline arks expose `process()`, not `publish()`.** `process()` is synchronous: event in, full chain runs, results out. `publish()`, `run()`, and `spawn()` are not available on Inline arks; `.build()` returns an error if they're configured alongside Inline execution.

**Outbound bridges on Inline are activated eagerly during `build()`.** Inline arks have no `spawn()` lifecycle stage, so `build()` is the natural activation point. Per Chain 19, only `BridgeDirection::Outbound` bridges are permitted in Inline mode (Inbound and Both require a runtime thread to poll `recv()` which Inline does not have). Activation failure during `build()` surfaces as `BuildError::IncompatibleBridge` rather than a runtime error. After successful build, every `process()` call iterates the activated outbound bridges in registration order and forwards each output event whose topic matches the bridge filter. See "Bridge Activation Lifecycle" below.

```rust
pub struct ProcessResult<T: Event> {
    pub events: Vec<T>,   // output events from Processors
}
```

Classification is a domain concept, not a runtime concern. If the deployer wants classification in the output, the Processor returns it as an event (e.g., `MyEvent::Verdict(classification)`). Judgment escalation is handled by the classifier closure in `.judgment()` config, not by a trait on the event type. ProcessResult carries events only; the runtime doesn't track what Processors computed internally (Article 10: no domain awareness).
```

### SingleThread Processing (Default)

A dedicated runtime thread drains the inbound channel and processes events sequentially:

```
EXTERNAL CALLER                     RUNTIME THREAD
                                    (one per ark)
    │                                     │
    │  publish(event)                     │
    │──────────────────▶ inbound channel  │
    │  returns: Enqueued                  │
    │                                     │
    │                              ┌──────┴───────┐
    │                              │ TICK:         │
    │                              │ 1. Drain      │
    │                              │    inbound    │
    │                              │ 2. Route by   │
    │                              │    topic      │
    │                              │ 3. Run matched│
    │                              │    Processors │
    │                              │    (reg order)│
    │                              │ 4. Chain      │
    │                              │    results    │
    │                              │ 5. Deliver to │
    │                              │    subscribers│
    │                              │ 6. Forward to │
    │                              │    bridges    │
    │                              │ 7. Next tick  │
    │                              └───────────────┘

run(source) = calling thread BECOMES the runtime thread. Pulls from source iterator
              AND the inbound channel. Blocks until iterator exhausted + shutdown.
spawn()     = creates runtime thread in background (returns ControlHandle).
              Drains only the inbound channel (no iterator).
```

**run() event source priority:** pull one event from the iterator, process it completely (including all chained results from the internal deque), then check the inbound channel for externally published events, process those, then pull the next iterator event. Iterator is the primary source; channel is secondary (handles externally published events and is drained between iterator pulls). If the iterator is exhausted, the runtime continues draining the inbound channel until shutdown.

Within a tick, all processing is sequential and deterministic. Processor chaining (A's output triggers B) completes within the same tick before the next inbound event is processed.

**Guidance:** If the iterator may block (e.g., waiting on I/O, reading from a socket), use `spawn()` instead of `run()`. With `run()`, the runtime thread alternates between iterator pulls and inbound channel drains. A blocking iterator starves publisher-fed events until the iterator yields. `spawn()` drains only the inbound channel and is not affected by iterator behavior.

**Idle detection:** the runtime thread tracks time since last inbound event. If no events arrive for the duration specified in `Contract.idle_policy`, the runtime triggers the residency transition (ACTIVE → PAGED, or ACTIVE → DEAD per policy).

### WorkerPool Processing

Multiple worker threads consume from the inbound channel in parallel:

```
EXTERNAL CALLER                     WORKER POOL (n threads)
    │                                     │
    │  publish(event)                     ├── Worker 1: processes event A
    │──────────────────▶ inbound channel  ├── Worker 2: processes event B
    │  returns: Enqueued                  ├── Worker 3: processes event C
    │                                     └── Worker 4: idle
```

**No ordering guarantee.** Events A, B, C may complete in any order. If two Processors match the same event, they run on the same worker (registration order preserved per-event), but across events there's no ordering.

**No synchronous chaining.** A Processor's ctx.publish() enqueues the result event back to the inbound channel; it's picked up by whichever worker is free next. Chaining still works but is asynchronous. The max chain depth limit still applies via the internal Envelope mechanism (see below).

Deployers who choose WorkerPool are explicitly opting out of cross-event ordering and synchronous chaining. Their Processors must be independent or externally coordinated.

**Idle detection in WorkerPool:** a shared `AtomicU64` timestamp is updated by whichever worker last processed an event. A lightweight timer thread (same pattern as `WakeTrigger::Schedule`) checks the timestamp against the Contract's `IdlePolicy` duration. One atomic write per event (cheap); one timer thread per ark. WorkerPool + IdlePolicy works with no restrictions.

### Execution Model Constraints

`.build()` validates these combinations and returns `BuildError` for illegal ones:

| Constraint | Reason |
|-----------|--------|
| Inline + inbound bridge → `BuildError` | Inline has no runtime thread to poll `BridgeTransport::recv()`. Outbound bridges (fire-and-forget on process() output) are allowed. |
| Inline + `IdlePolicy` other than `AlwaysHot` → `BuildError` | Inline has no timer loop; idle detection is impossible. |

| Inline + `run()` or `spawn()` in builder → `BuildError` | Inline uses `process()` only. |
| `ExfilPolicy::Nothing` + any bridge → `BuildError` | Nothing may leave; a bridge has no purpose. |
| `DataResidency::Ephemeral` + `WarmConfig::file()` → `BuildError` | Ephemeral requires `:memory:` only. |
| `DataResidency::LocalOnly` + any bridge configured → `BuildError` | LocalOnly means data must not leave the machine; bridges are the transmission mechanism. An in-memory ark with LocalOnly and no bridges is valid (data stays local by virtue of never being transmitted). |
| `.judgment()` without `.analysis()` → `BuildError` | Judgment escalation inspects Classification results from `classify()`, which requires Analysis Config (which requires Persistence). Chain: Judgment → Analysis → Persistence. Deployers who want model inference without the confidence-gate pattern should call the model from a Processor closure instead. |
| `SigningRequirement::Custom` without provided `SeedVerifier` → `BuildError` | Custom requires the deployer to provide the implementation. |
| `.analysis()` without Persistence configured in `.memory()` → `BuildError` | Analysis Config sets thresholds for Persistence-backed methods (classify, similar). Analysis without Persistence means thresholds for methods that cannot execute.| Individual ProcessorContext methods check their own dependencies at call time (see 02_framework.md § Component Composition). |
| `IdlePolicy::WarmAfter` + `WarmConfig::shared()` → `BuildError` | Warm transition flushes hot-tier entities to warm; SharedSeed is read-only. |
| `IdlePolicy::PageAfter` + `WarmConfig::shared()` → `BuildError` | Paged transition flushes hot to warm before teardown; SharedSeed is read-only. |
| `IdlePolicy::PageAfter` + `WarmConfig::memory()` → `BuildError` | Paged teardown requires a disk-backed warm tier to persist state; both tiers are `:memory:`. |
| `ErrorPolicy::Restart` → `BuildError` (until full lifecycle implementation) | Restart semantics are specified but implementation requires full state machine. |
| SingleThread + `JudgmentFallback::EscalateViaBridge` → **warning** (not BuildError) | Works but the runtime thread blocks for the full LLM round-trip. Acceptable only with very low escalation frequency. Consider WorkerPool for bridge-escalated Judgment. |
| WorkerPool + `DropPolicy::BlockProducer` on high-frequency topic → **warning** | All workers can block simultaneously, deadlocking the pool. Use DropOldest or DropNewest for high-frequency topics in WorkerPool mode. |
| `BridgeHandshake::MutualAuth` without `SigningConfig` on same bridge → `BuildError` | MutualAuth requires signing keys for challenge-response. |
| `StorageEncryption::Ephemeral` without `persistence` feature → `BuildError` | SQLCipher requires rusqlite. |
| `StorageEncryption::Ephemeral` without `WarmConfig::file()` → `BuildError` | Nothing on disk to encrypt. `:memory:` tiers evaporate on drop; encryption is redundant. |
| `.memory()` with no persistence, encoder, or graph configured → `BuildError` | Memory with no components is a configuration error; at least one sub-component required. |
| `max_cpu_fuel: Some(0)` without `features = ["unlimited-fuel"]` → `BuildError` | Unlimited WASM execution is dangerous; must be explicitly opted into. |
| WASM processor with undeclared capability → runtime rejection | Capability not in manifest intersection; host function not available. |

### Drop Protocol

`Drop for QBara<T>` performs an orderly shutdown of all background threads:

1. Set atomic kill flag (checked by all background threads on each loop iteration)
2. Close the inbound channel sender (unblocks any thread waiting to publish)
3. Wait for bridge receive threads to exit (they return from `recv(timeout)` and check the kill flag)
4. Wait for the runtime thread (SingleThread) or worker threads (WorkerPool) to drain and exit
5. Wait for Schedule timer threads to exit
6. Join all threads with a short timeout (default: 1 second per thread)
7. Drop all fields (RuntimeState, bus channels, Arc references)

The bridge receive thread shutdown relies on `BridgeTransport::recv(timeout)`: the thread calls recv with a timeout, checks the kill flag on return, and exits if set. No `cancel()` method is needed on the trait; the timeout IS the cancel mechanism.

**Kill flag ownership.** A single `Arc<AtomicBool>` per ark, owned by `LifecycleManager`. Clones of the Arc are passed to each spawned background thread (bridge receive threads, runtime/worker threads, schedule timer threads, idle-detector timer threads). The flag is monotonic: once set to `true` by `ControlHandle::kill()` or `Drop`, it stays true; no thread sets it back. This guarantees every spawned thread observes a consistent shutdown signal regardless of scheduling order.

`drop(ark)` is the fast path: sets kill flag, closes channels, joins with short timeout. In-flight events in the inbound queue are lost. For graceful completion, use `ark.shutdown(timeout)` which drains the queue before dropping.

### Bridge Activation Lifecycle

Bridges configured via `.bridge()` on the builder are validated at `build()` (codec, filter, transport_factory all present) but **not activated** until the ark is ready to use them. Activation invokes the transport_factory (which performs I/O), runs the optional handshake (which can block up to 5 seconds per step per Article 13's signing rules), and spawns the receive thread for inbound bridges. The activation point depends on execution model:

- **SingleThread / WorkerPool:** activation happens during `ark.spawn()`, after the runtime/worker threads are started but before the lifecycle transitions to `Active`. Each configured bridge is activated in registration order:
  1. Invoke `transport_factory()` to obtain the live transport.
  2. Run the configured `BridgeHandshake` (None, MutualAuth, or Custom). Failure aborts activation for this bridge.
  3. Spawn the receive thread (clones the kill flag and a sender for the inbound channel).
  4. Register the activated bridge for outbound forwarding.

  If activation fails for any bridge, `spawn()` tears down already-activated bridges (sets the kill flag, joins their recv threads) and returns `LifecycleError::BridgeActivationFailed { name, source }`. The ark transitions to a terminal state in this case (the inbound channel receiver was already taken by `spawn()` and cannot be returned); the deployer drops the ark and constructs a new one. Retrying `spawn()` on the same instance returns `LifecycleError::AlreadyTerminated`.

- **Inline:** activation is **eager during `build()`** because Inline arks have no `spawn()` lifecycle stage. Per Chain 19, only `BridgeDirection::Outbound` bridges are permitted; Inbound and Both are rejected at build with `BuildError::IncompatibleExecution`. After successful build, every `process()` call iterates the activated outbound bridges in registration order and forwards each output event whose topic matches the bridge filter. Activation failure surfaces as `BuildError::IncompatibleBridge`, not a runtime error.

**Why activation is not at build():** `build()` is required to be side-effect-free in spirit (immutable contract at birth, no I/O). Running a 5-second-per-step handshake during `build()` would violate that pattern and complicate error recovery. Activation belongs at the lifecycle boundary where the ark begins doing work.

### Bridge Error Handling

Bridge errors are non-fatal by default and reported through the configured `OperationalTelemetry` impl. Specifically:

- **Receive errors:** the bridge receive thread catches errors from `transport.recv()` (other than benign timeouts which return `Ok(None)`) and `codec.decode()`, calls `OperationalTelemetry::report_bridge_failed(name, 1)`, and continues looping. The thread does not exit on these errors. Exit happens only when the kill flag is observed.
- **Send errors:** when the runtime forwards an event to a bridge and `bridge.send_event()` returns `Err(...)`, the runtime calls `OperationalTelemetry::report_bridge_failed(name, 1)` and continues. Other configured bridges are still attempted for the same event. The event is not retried; the runtime moves to the next event.
- **Handshake failure during activation:** fatal for that bridge's activation path (returns `LifecycleError::BridgeActivationFailed` for SingleThread/WorkerPool; `QBaraError::BridgeActivationFailed` for Inline lazy). Other bridges are unaffected.
- **Transport panics:** a panic from `BridgeTransport::send()` or `BridgeTransport::recv()` is also non-fatal. The substrate wraps both calls in `std::panic::catch_unwind` and converts any unwind into a `BridgeError::Transport(...)` carrying the panic message; the same telemetry callback (`report_bridge_failed`) fires. This prevents a buggy or malicious transport from killing the runtime thread (SingleThread / WorkerPool) or unwinding through `ark.process()` (Inline). Closes finding F-V03-3 from Experiment 004.

**Why non-fatal by default:** Article 4 (Telemetry Is a Capability, Not a Requirement) and Article 11 (Local to Its Process). qBara reports bridge failures; the deployer decides how to react. Deployers requiring fatal-on-error semantics implement their own escalation outside the substrate, e.g. an `Interceptor` that watches for telemetry signals or a transport wrapper that exits the process.

### Lifecycle States

The state machine includes a **Paused** state for `control_handle().pause()`:

```
READY → ACTIVE → PAUSED → ACTIVE (resume)
                → WARM → ACTIVE (next event arrives)
                → PAGED → ACTIVE (wake trigger)
                → SHUTTING_DOWN → DEAD
```

- **Paused:** runtime thread stops processing inbound events. Events accumulate in the inbound channel (subject to backpressure). Bridges continue to buffer. Paused just stops processing; no memory reduction.
- **Warm:** reduced memory footprint. Hot-tier entities flushed to warm tier (SQLite row copy from hot `:memory:` to warm connection), then hot tier emptied. Requires writable warm tier; `WarmConfig::shared()` is rejected at build time. Graph serialized to disk; runtime keeps a read-only reference for fast restore. **Bus stays alive.** Inbound channel still receives events. On next event arrival, the ark transitions immediately back to Active (graph reloaded from serialized file, hot tier re-enabled, entities promoted from warm as accessed). Warm is the middle ground: less RAM than Active, faster resume than Paged, no wake trigger needed.
- **Paged:** inbound queue is drained first (all pending events processed to completion). Then: hot-tier entities flushed to warm tier (same mechanism as Warm transition). Graph serialized to warm-tier file via `GraphEngine::serialize()`. Bus torn down. All SQLite connections closed. Near-zero memory footprint. Requires `WarmConfig::file()` (disk-backed warm tier); `WarmConfig::shared()` and `WarmConfig::memory()` are rejected at build time. No in-flight events survive paging; the bus was drained before teardown. This avoids requiring `T: Serialize` (Article 8). On wake: warm-tier file reopened, graph deserialized from file, hot tier re-created as empty `:memory:` (entities promote from warm as accessed), bus recreated, new events can flow. **Runtime-created entities (via store_embedding, store_indexed, etc.) survive paging because they were flushed to the warm-tier file.** Wake triggers: `Schedule` and `Manual` only. `BridgeEvent` requires an active bridge listener, which contradicts "near-zero footprint." If `BridgeEvent` wake triggers are configured with `PageAfter`, `.build()` rejects with `BuildError` (incompatible: paging tears down all inbound I/O).

---

## Internal Envelope

Internally, the bus wraps the deployer's event in an `Envelope<T>` that carries runtime metadata. The deployer never sees or touches the Envelope; it's stripped before delivery to Processors and subscribers.

```rust
/// Internal only. Not part of the public API.
struct Envelope<T: Event> {
    event: Arc<T>,
    chain_depth: u8,       // incremented on each Processor republish
    origin_id: u64,        // ID of the originating inbound event
    origin: EventOrigin,   // where this event entered the system
    processor_touched: bool, // true iff this event was emitted by a Processor (chain-publish)
    timestamp: Instant,    // when the event entered the bus
    baggage: HashMap<String, Vec<u8>>,  // opaque key-value pairs propagated through the chain
}

/// Tracks how an event entered the ark. Used by the runtime to
/// assign Attestation levels on outbound bridge signing.
enum EventOrigin {
    Local,                 // published locally (process(), publish(), Processor output)
    Bridge { name: String }, // received from a named bridge's receive thread
}
```

**Why Envelope exists:** chain depth tracking across async WorkerPool hops, event origin tracking for Attestation assignment, and processor-touched tracking to distinguish `Forwarded` from `Processed` attestation on outbound. In SingleThread and Inline, depth could be a stack variable, but origin and touched must travel with the event because Processors don't know (or care) where events came from.

The `origin` field enables correct Attestation. The `processor_touched` field disambiguates the two Bridge-origin cases:

- `Local` origin → `Attestation::Originated` (regardless of touched).
- `Bridge` origin + `processor_touched == false` → `Attestation::Forwarded` (event passed through unchanged).
- `Bridge` origin + `processor_touched == true` → `Attestation::Processed` (a Processor produced this event from a bridge-received parent).

`Publisher::publish` and the bridge receive thread set `processor_touched = false` on the events they introduce. The internal chain-publish path (used by `ProcessorContext::publish`) sets `processor_touched = true` on the events Processors emit. The flag is monotonic within a chain: once true, it stays true through any further republishes. Origin (`Bridge { name }`) propagates from parent to child unchanged, so a bridge-received event that triggers a Processor produces a child Envelope with `origin = Bridge { ... }` and `processor_touched = true`, which correctly maps to `Processed`.

Without this field, the runtime cannot distinguish a bridge event passed through untouched from a Processor-emitted event derived from a bridge event. `chain_depth > 0` is not a substitute: it counts hops, not whether any Processor handled the event, and a Processor may emit a chain-depth-0 event for a Local-origin parent.

The `origin_id` enables tracing an event through a chain for debugging/telemetry: "this result event originated from inbound event #4827." A Processor's chained output inherits the parent's origin_id.

### Chain Depth Propagation

`ProcessorContext::publish()` does NOT use the public `Publisher<T>`. It uses an internal publish path that wraps the event in `Envelope { chain_depth: parent_depth + 1, origin_id: parent_origin_id, origin: parent_origin, ... }`. The parent's Envelope metadata propagates to the child. The public `Publisher<T>` always creates Envelopes with `chain_depth: 0` and `origin: Local` (fresh inbound events).

In Inline mode, there is no channel. The internal publish path pushes events to a `VecDeque<Envelope<T>>` that the `process()` loop drains iteratively. Each drain iteration runs matched Processors, which may push more events to the deque. The loop continues until the deque is empty or max chain depth is reached. `ProcessResult` collects ALL events produced by all Processors in the chain, in production order (including intermediates). The deployer filters by topic if they only want certain results.

### publish_batch() Semantics

`publish_batch(events: Vec<T>)` enqueues multiple events as a logical unit. **All events in a batch must share the same topic.** Mixed-topic batches are rejected with `SignalError::BatchTopicMismatch` (enforced at the API). All events share the same `origin_id` in their Envelopes.

**Backpressure:** before inserting, the Publisher checks whether the channel has capacity for the entire batch. If capacity is insufficient, the entire batch is rejected per the topic's DropPolicy. **Batch atomicity guarantee varies by execution model:** In Inline and SingleThread modes (single producer), batch insertion is atomic; no concurrent producer can interleave. In WorkerPool mode with multiple publishers, a race condition between the capacity check and insertion is possible; partial delivery may occur under contention. Deployers requiring strict batch atomicity in WorkerPool mode should use a single Publisher or coordinate externally.

`publish_batch()` is available in SingleThread and WorkerPool modes (same as `publish()`). Not available in Inline mode (which uses `process()`).

---

## Event Flow

Every event follows the same path through activated layers. Layers not activated by the builder are skipped. The execution model determines who drives this flow (inline caller, runtime thread, or worker pool).

```
EVENT IN (via publisher or bridge)
    │
    ▼
┌─────────────────────────────────┐
│ SIGNAL                          │
│ Route by topic to subscribers   │
│ Apply backpressure policy       │
│ Deliver via broadcast or        │
│ work-queue as configured        │
└──────────────┬──────────────────┘
               │
               ▼ (if Memory enabled)
┌─────────────────────────────────┐
│ MEMORY                          │
│ Store event data                │
│ Generate embedding (encoder)    │
│ Update graph relationships      │
│ Promote/demote hot↔warm tiers   │
└──────────────┬──────────────────┘
               │
               ▼ (if Analysis enabled)
┌─────────────────────────────────┐
│ ANALYSIS                        │
│ ProcessorContext: compose Memory │
│ into deterministic answers      │
│ Vector similarity + graph       │
│ traversal + indexed lookups     │
│                                 │
│ Produces: result OR ambiguity   │
└──────────┬──────────┬───────────┘
           │          │
     result│          │ambiguous (if Judgment enabled)
           │          ▼
           │  ┌───────────────────┐
           │  │ JUDGMENT          │
           │  │ Embedded model OR │
           │  │ escalation (bridge)│
           │  │                   │
           │  │ Produces: result  │
           │  │ (validated against│
           │  │  Analysis context)│
           │  └────────┬──────────┘
           │           │
           ▼           ▼
┌─────────────────────────────────┐
│ OUTPUT (in this order)          │
│ 1. Publish result to bus        │
│    (subscribers see it first)   │
│ 2. Iterate bridges in           │
│    registration order; for each │
│    matching filter, send_event  │
│ 3. Telemetry (data pipe) if on  │
└─────────────────────────────────┘
```

**Output ordering is guaranteed.** Bus publication precedes bridge forwarding for any given output event. Local subscribers and bridge consumers therefore observe results with consistent before/after ordering: a subscriber that completes processing before the bridge send returns is guaranteed to have seen the event no later than any bridge consumer. A bus publication failure does not silently disable bridge forwarding, and a bridge send failure does not affect bus publication. Bridge sends are bounded by the transport's send timeout (default 5 seconds), so a slow bridge slows that one event's processing path; it does not deadlock the runtime.

**Critical: who drives this flow?** qBara has no domain awareness (Article 10). It can't know which events should trigger which Analysis methods. The deployer provides the domain logic via **Processors** registered in the builder. The Processor is the glue between "event arrives" and "Analysis runs."

---

## Processors (The Missing Glue)

A Processor is a deployer-provided function that receives an event and a context handle, and returns zero or more result events. It is the domain logic: the deployer's domain logic.

### Registration

```rust
// In the builder:
.processor("ingest.*", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
    // This is the deployer's domain logic.
    // ctx gives access to Memory and Analysis if enabled.

    let embedding = ctx.encode(&event.content)?;
    let result = ctx.classify(&embedding)?;

    match result {
        Classification::Confident { label, score } => {
            vec![MyEvent::result(label, score)]
        }
        Classification::Uncertain { label, score } => {
            // If Judgment is configured, the runtime handles escalation
            // automatically based on the Classification. The Processor
            // doesn't call Judgment directly.
            vec![MyEvent::uncertain(label, score)]
        }
        Classification::Unknown => {
            vec![]  // no result; event was unclassifiable
        }
    }
})
```

### RuntimeState and Ownership Model

**WHY this split:** RuntimeState owns the capability components (encoder, store, graph, config, publisher): the things Processors use. QBara<T> owns the orchestration (processors, interceptors, bus, contract, lifecycle, bridges): the things that use RuntimeState. The runtime loop creates a ProcessorContext by cloning Arcs from RuntimeState, passes it to matching Processor closures, collects results, routes them back through the bus. This avoids circular ownership: Processors need RuntimeState (via ProcessorContext), and the runtime loop needs Processors, but neither owns the other.

```rust
/// QBara<T> — the public runtime. Owns orchestration.
pub struct QBara<T: Event> {
    bus: Bus<T>,                                        // internal Signal kernel
    state: Arc<RuntimeState<T>>,                        // shared with ProcessorContexts
    contract: Contract,
    execution: ExecutionModel,
    processors: Vec<ProcessorEntry<T>>,                 // pattern + closure pairs
    interceptors: Vec<Arc<dyn Interceptor<T>>>,
    error_config: ErrorConfig,
    judgment_config: Option<JudgmentConfig<T>>,          // includes classifier closure
    telemetry: Option<TelemetryConfig>,
    bridges: Vec<BridgeEntry<T>>,
    lifecycle: Arc<LifecycleManager>,  // shared with ControlHandle; uses atomics for thread-safe state transitions
}

impl<T: Event> QBara<T> {
    pub fn process(&self, event: T) -> Result<ProcessResult<T>, QBaraError> { ... }  // Inline
    #[cfg(feature = "async")]
    pub async fn process_async(self: &Arc<Self>, event: T) -> Result<ProcessResult<T>, QBaraError> { ... }
    pub fn publisher(&self) -> Result<Publisher<T>, LifecycleError> { ... }  // SingleThread/WorkerPool
    pub fn publisher_with_id(&self, id: &str) -> Result<Publisher<T>, LifecycleError> { ... }  // policy-aware
    pub fn subscriber(&self, pattern: &str) -> Result<Subscription<T>, LifecycleError> { ... }
    pub fn subscriber_with_id(&self, id: &str, pattern: &str) -> Result<Subscription<T>, LifecycleError> { ... }  // policy-aware
    pub fn subscriber_group(&self, group: &str, pattern: &str) -> Result<Subscription<T>, LifecycleError> { ... }
    pub fn subscriber_group_with_id(&self, id: &str, group: &str, pattern: &str) -> Result<Subscription<T>, LifecycleError> { ... }  // policy-aware
    pub fn spawn(&self) -> Result<ControlHandle, LifecycleError> { ... }
    pub fn run(&self, source: impl Iterator<Item = T>) -> Result<(), QBaraError> { ... }
    pub fn shutdown(&self, timeout: Duration) -> Result<(), LifecycleError> { ... }
    pub fn control_handle(&self) -> ControlHandle { ... }
    pub fn stats(&self) -> BusStats { ... }                  // access to bus statistics
}

struct ProcessorEntry<T: Event> {
    filter: Arc<dyn Fn(&T) -> bool + Send + Sync>,      // compiled from pattern string
    handler: ProcessorHandler<T>,                       // native or WASM dispatch
}

/// Per Chain 14 / D-Wasm-4: native closures and WASM modules coexist
/// in the same processor list. Topic-match dispatch iterates in
/// registration order regardless of handler kind.
enum ProcessorHandler<T: Event> {
    /// Trusted in-process closure. Subject to ErrorPolicy on Err.
    /// Behind `features = ["native-processors"]` once WASM is the default.
    Native(Arc<dyn Fn(&T, &ProcessorContext<T>) -> Result<Vec<T>, ProcessorError> + Send + Sync>),
    /// Sandboxed WASM module. Subject to fuel + memory limits and
    /// capability gating. Trap on resource exhaustion drops the event
    /// and proceeds; no ErrorPolicy escalation.
    #[cfg(feature = "wasm")]
    Wasm(Arc<crate::processor::wasm::WasmProcessor<T>>),
}

/// RuntimeState — internal. Owns capability components.
struct RuntimeState<T: Event> {
    encoder: Option<Arc<dyn Encoder>>,
    store: Option<Arc<dyn PersistenceBackend>>,
    graph: Option<Arc<dyn GraphEngine>>,
    analysis_config: Option<AnalysisConfig>,
    publisher: Publisher<T>,
}

pub struct SignalConfig<T: Event> {
    /// Default buffer size for topics not matched by topic_configs.
    pub default_buffer_size: usize,             // default: 1024
    /// Default drop policy for topics not matched by topic_configs.
    pub default_drop_policy: DropPolicy<T>,     // default: DropOldest
    /// Per-topic overrides. Matched by pattern (exact match > longest prefix > shorter prefix > default).
    pub topic_configs: Vec<(String, TopicConfig<T>)>,
    /// Max Processor chain depth before events are dropped. Safety net for cycles.
    pub max_chain_depth: u8,                    // default: 8
}

pub struct AnalysisConfig {
    /// Threshold for classify(): scores >= this are Confident, below are Uncertain.
    pub similarity_threshold: f32,  // default: 0.75
    /// Default max depth for semantic_walk(). Deployer can override per-call.
    pub max_graph_depth: usize,     // default: 5
    /// Optional prefix filter for classify() and similar(). When set, only entities
    /// whose ID starts with this prefix are search candidates. Prevents working
    /// embeddings (stored by Processors) from contaminating search results.
    /// When None, all entities are candidates.
    pub search_prefix: Option<String>,  // default: None
}

pub struct GraphConfig {
    /// Maximum node count. Checked at build time (seed load) and runtime (add_node).
    /// Relationship to Contract.max_graph_nodes: GraphConfig is the builder input;
    /// Contract is the runtime enforcement. .build() takes the minimum of both.
    pub max_nodes: usize,               // default: 10_000
    /// Maximum edge count. Checked at runtime (add_edge).
    /// Relationship to Contract.max_graph_edges: GraphConfig is the builder input;
    /// Contract is the runtime enforcement. .build() takes the minimum of both.
    pub max_edges: usize,               // default: 100_000
    /// Factory closure for constructing the GraphEngine from seed data.
    /// Called inside .build() during seed loading. Returns the concrete GraphEngine.
    /// When None: .build() uses the default PetgraphEngine implementation.
    /// When Some: .build() calls the factory with seed graph data (or None if no seed).
    pub factory: Option<Arc<dyn Fn(Option<&[u8]>) -> Result<Arc<dyn GraphEngine>, BoxError> + Send + Sync>>,
}

pub struct HotConfig {
    /// Maximum size in bytes for the hot (:memory:) tier.
    /// When exceeded, LRU eviction demotes entries to the warm tier.
    /// Relationship to Contract.max_store_size: HotConfig.max_size is the hot-tier
    /// budget. Contract.max_store_size governs the hot tier write budget (checked via
    /// size_bytes() on each write). The warm tier is separately bounded by
    /// Contract.max_seed_size at build time.
    pub max_size: Option<u64>,          // default: None (no limit; bounded by Contract.max_store_size)
}

pub struct WarmConfig {
    /// Warm tier source. One of:
    /// - WarmConfig::memory() — empty :memory: warm tier (no seed)
    /// - WarmConfig::file("path") — disk-backed seed file (read-write)
    /// - WarmConfig::shared(&SharedSeed) — shared read-only seed across pool instances
    source: WarmSource,
}

pub enum WarmSource {
    Memory,
    File(String),
    Shared(Arc<SharedSeed>),
}

pub struct SeedConfig {
    pub encoder_id: String,
    pub dimensions: usize,
    pub schema_version: u32,
    // encoder_weights_hash is populated from the Encoder trait at SeedForge::save() time
}

pub struct PoolConfig<T: Event> {
    /// Number of pre-warmed instances to maintain.
    pub count: usize,
    /// Whether to replenish instances as they are acquired.
    pub replenish: bool,
    /// Discard pre-warmed instances older than this duration.
    pub max_idle: Option<Duration>,
    /// Builder template: stored, not executed. Each acquire() clones and builds.
    pub builder: QBaraBuilder<T>,
}

pub struct QBaraPool<T: Event> { /* internal: pre-warmed arks, replenishment thread */ }

impl<T: Event> QBaraPool<T> {
    /// Prewarm `config.count` arks synchronously. Each calls builder.clone().build().
    /// Fails if any initial build fails (seed load, encoder init, etc.).
    /// All arks are in Ready state when new() returns Ok.
    pub fn new(config: PoolConfig<T>) -> Result<Self, BuildError>;

    /// Pop a pre-warmed ark. Returns PoolExhausted if empty.
    /// Does not block. Does not allocate a non-pooled fallback.
    pub fn acquire(&self) -> Result<QBara<T>, LifecycleError>;

    /// Consumes the ark (dropped, all state scrubbed). If replenish is true,
    /// a fresh ark is built in the background from the stored builder.
    /// Not fallible; replenishment failure handled by background thread
    /// (3 consecutive panics → stop replenishing, report via telemetry).
    pub fn release(&self, ark: QBara<T>);

    /// Consumes the pool. Kills all pre-warmed arks. Stops replenishment thread.
    pub fn shutdown(self);
}

/// Bridge configuration. Follows the closure-only builder pattern:
/// `.bridge("upstream", |b| { b.transport_factory(...); b.filter(...); })`
/// Required fields are Option at builder time; .build() rejects None.
pub struct BridgeConfig<T: Event> {
    /// Transport factory. Required; .build() rejects None.
    pub transport_factory: Option<Arc<dyn Fn() -> Result<Box<dyn BridgeTransport>, BoxError> + Send + Sync>>,
    /// Codec for T ↔ bytes serialization. Required; .build() rejects bridges
    /// with codec=None. The deployer must provide a BridgeCodec (Chain 4 / Article 8).
    pub codec: Option<Arc<dyn BridgeCodec<T>>>,
    /// Trust filter: events only cross the bridge if this returns true. Required; .build() rejects None.
    pub filter: Option<Arc<dyn Fn(&T) -> bool + Send + Sync>>,
    /// Optional signing configuration.
    #[cfg(feature = "signing")]
    pub signing: Option<SigningConfig>,
    /// Bridge-local buffer size for outbound events.
    pub buffer_size: usize,             // default: 1024
    /// Backpressure policy for the bridge's own buffer (independent of bus topics).
    pub drop_policy: DropPolicy<T>,     // default: DropOldest
    /// Optional handshake protocol before data flow begins.
    pub handshake: BridgeHandshake,     // default: None
}

/// Bridge handshake protocol. Controls whether the bridge requires mutual
/// authentication before data flows. Most bridges use None (data flows on
/// connect). High-security deployments use MutualAuth.
pub enum BridgeHandshake {
    /// No handshake. Data flows immediately on transport connect. Default.
    None,

    /// Signed mutual authentication. Both directions authenticated. Before any
    /// data event crosses the bridge:
    ///
    /// 1. Ark sends a **signed** challenge to the receiver (proves ark identity
    ///    via SigningConfig signing key)
    /// 2. Receiver verifies the ark's signature against its own trusted keys
    /// 3. If the challenge is unsigned, malformed, or from an unrecognized key:
    ///    **the receiver does not respond**. No denial, no error. Silence.
    ///    This reveals nothing to an attacker about the authority's existence,
    ///    the expected protocol, or which keys are valid.
    /// 4. If valid: receiver sends a **signed** grant (proves authority identity
    ///    and authorization to receive)
    /// 5. Ark verifies grant signature against SigningConfig.trusted_keys
    /// 6. Valid: bridge enters Active state, data flows
    /// 7. Any failure on the ark side (invalid grant signature, timeout, no
    ///    response): ark is killed immediately
    ///
    /// No retry on failure. The ark does not make strategic decisions; it dies.
    /// The deployer's control plane observes the death and decides whether to
    /// create a new ark. Timeout uses the BridgeTransport::recv(timeout) duration.
    ///
    /// Requires signing feature. .build() returns BuildError if MutualAuth is
    /// configured without SigningConfig on the same bridge.
    ///
    /// WHY kill-on-failure is not configurable: MutualAuth exists for high-security
    /// environments where handshake failure indicates a compromised or unauthorized
    /// receiver. Continuing to hold sensitive data in memory after a failed handshake
    /// is a liability. Deployers who want softer failure behavior (retry, fallback,
    /// continue on surviving bridges) use Custom and implement their own risk model.
    MutualAuth,

    /// Deployer-provided handshake protocol. The deployer implements the challenge-
    /// response logic, decides failure behavior, and manages retry policy.
    Custom(Arc<dyn HandshakeProtocol>),
}

/// Deployer-provided handshake protocol for BridgeHandshake::Custom.
pub trait HandshakeProtocol: Send + Sync {
    /// Execute the handshake over the given transport. Returns Ok(()) on success.
    /// On failure, the deployer's implementation decides whether to return Err
    /// (which triggers ErrorPolicy) or retry internally.
    fn execute(&self, transport: &dyn BridgeTransport) -> Result<(), BoxError>;
}

/// Serialization codec for bridge wire format. Deployer-provided. No default.
/// Deployers implement for bincode, JSON, protobuf, FlatBuffers, etc.
pub trait BridgeCodec<T: Event>: Send + Sync {
    fn encode(&self, event: &T) -> Result<Vec<u8>, BoxError>;
    fn decode(&self, bytes: &[u8]) -> Result<T, BoxError>;
}

/// Only exists when the `signing` feature is enabled (Article 13a).
/// **Signing is ON by default** (included in `default` features). Deployers who
/// need to disable signing must explicitly opt out with `features = ["no-signing"]`.
/// BridgeConfig.signing field, SigningConfig struct, and BridgeHandshake::MutualAuth
/// variant are all `#[cfg(feature = "signing")]` gated. When the feature is off
/// (via `no-signing`), these types do not compile. No placeholder signing exists.
///
/// **WHY on by default:** Security should not be opt-in. Deployers must actively
/// choose to disable security, not accidentally forget to enable it. The previous
/// design (signing as opt-in) was inverted after review.
///
/// **WHY feature-gated at all:** During v0.3 implementation, a placeholder XOR
/// signing scheme was used for testing. Adversarial testing discovered that the
/// placeholder's verify() accepted forged envelopes from unknown signers. The
/// placeholder created a false sense of security: deployers configuring
/// SigningConfig had no indication that verification was not occurring. The only
/// safe design: the signing API does not exist unless real ed25519 cryptography
/// backs it. See Article 13a for the full rationale.
#[cfg(feature = "signing")]
pub struct SigningConfig {
    pub signing_key: ed25519_dalek::SigningKey,
    pub trusted_keys: HashMap<[u8; 32], ed25519_dalek::VerifyingKey>,
    pub replay_window: usize,           // default: 1000
}
```

### Signing Defaults

**Signing is ON by default.** Deployers who do not want signing must explicitly opt out with `features = ["no-signing"]`. This is a deliberate security philosophy: deployers must actively choose to disable security, not accidentally forget to enable it. The inversion from the previous design (where signing was opt-in via `features = ["signing"]`) reflects the principle that production systems should be secure by default.

When signing is enabled (the default), bridge configurations that omit a `SigningConfig` are rejected at `.build()` time. To use bridges without signing, the deployer must compile with `features = ["no-signing"]`.

### Signed Message Contents

The bytes covered by the ed25519 signature on each `SignedEnvelope` are the concatenation of:

```
payload bytes
| sequence (8 bytes LE)
| timestamp (8 bytes LE)
| attestation_tag (1 byte)
| attestation_data_len (4 bytes LE u32)
| attestation_data (N bytes)
```

The attestation tag bytes match the wire-format tags: `0 = Originated`, `1 = Processed`, `2 = Forwarded`, `3 = HardwareAttested`. For the no-data variants (Originated / Processed / Forwarded) the attestation_data_len is 0 and no data follows. For HardwareAttested, the data is the TEE evidence bytes carried in the variant.

**Why the attestation field is signed.** Per Chain 6 / Chain 17 the attestation tag communicates trust about the event's path (this ark originated it / processed external data / forwarded as-is / hardware-attested). If the attestation field were not part of the signed message, an MITM in possession of the wire bytes could mutate the tag (e.g. `Forwarded` → `Originated`) without invalidating the signature, and the receiver would honor the false claim. Including the attestation field in the signed message closes finding F-V03-2 (Experiment 004). Implementers must keep `build_signing_message` and `serialize_attestation` (the wire-format function) byte-for-byte aligned on the attestation portion.

### Bridge Routing

**One connect point per ark/bridge, set by deployer at build time.** An ark's bridge connects to exactly one endpoint, determined by the transport factory in `BridgeConfig`. The ark cannot address arbitrary endpoints at runtime.

**Bridge wire format metadata is the codec's responsibility.** The `BridgeCodec<T>` implementation provided by the deployer controls what metadata (headers, framing, version tags) accompanies the serialized event on the wire. qBara does not impose any wire format beyond the `SignedEnvelope` structure for signed bridges.

### CPU Fuel Metering

WASM processors are subject to CPU fuel metering. The `Contract` includes an optional `max_cpu_fuel: u64` field that limits the number of WASM instructions a processor can execute per **invocation**, where an invocation is one handler call (one event delivered to one WASM processor).

The runtime resets fuel at the start of every dispatch by calling `Store::set_fuel(...)` on the WASM store, then runs the handler. If fuel exhausts mid-handler the WASM module traps; the runtime catches the trap, drops the triggering event, reports via `OperationalTelemetry::report_event_dropped`, and proceeds to the next event. The WASM `Store` is rebuilt on the next dispatch to clear any potentially-corrupt state.

- **Default:** a reasonable non-zero value (sufficient for typical domain logic; prevents runaway processors)
- **Setting 0 (unlimited):** requires `features = ["unlimited-fuel"]`. This is a deliberate safety gate; unlimited execution is dangerous for shared deployments
- **None:** no enforced limit. The runtime calls `set_fuel(u64::MAX)` at the start of every dispatch (~18 quintillion instructions, effectively unlimited). For trusted seeds in private deployments.
- **Native processors** (behind `features = ["native-processors"]`): fuel metering does not apply; native closures run with no instruction limit

**Implementer note (Wasmtime engine config).** Fuel metering only takes effect when the `wasmtime::Engine` is constructed from a `wasmtime::Config` with `consume_fuel(true)` set. With the default Engine, `Store::set_fuel` returns an error and the configured `max_cpu_fuel` becomes a silent no-op. The runtime constructs the WASM `Engine` once (per ark, in the builder) with this config flag explicitly set. Per-handler fuel reset (`set_fuel` on every dispatch) is unconditional: even when `max_cpu_fuel` is `None` the runtime must seed the `Store` with `u64::MAX`, otherwise — because `consume_fuel(true)` makes the default-fuel value 0 — the very first instruction would trap. This trap-on-zero-fuel was the F-V03-1b drift that surfaced the missing engine config in the v0.3 retest.

### WASM Linear-Memory Cap

WASM processors are also subject to a per-Store linear-memory cap. The `Contract` includes an optional `max_wasm_memory: usize` field; the runtime attaches a `wasmtime::StoreLimits` with `memory_size(max_wasm_memory)` to every Store created in `run_invocation`. A `memory.grow` call that would exceed this cap returns `-1`; the WASM module's failure-handling code (typically an `unreachable` or out-of-bounds access) traps; the substrate's trap path drops the event and continues per Chain 18.

- **Default:** 64 MB (`Contract::defaults()`). Sufficient for typical domain logic; bounds memory pressure from a runaway `memory.grow` loop.
- **`None`:** no memory cap. Linear memory bounded only by the WASM 32-bit address space (~4 GB). Reserved for trusted seeds in private deployments.
- **Native processors** are exempt regardless of this field.

**Why memory cap is necessary alongside fuel.** Fuel meters WASM instructions, not host memory. A module can call `memory.grow` once and consume large amounts of host RAM at very low fuel cost. Without an explicit memory cap, an adversary could OOM the host with a fuel-cheap allocation pattern. The two limits are independent: the smaller of (instructions you have fuel for, memory you can grow into) binds. Closes finding F-V03-4 from Experiment 004.

**Implementer note (Wasmtime StoreLimits API).** The cap is enforced via `wasmtime::StoreLimitsBuilder::new().memory_size(n).build()` attached to the Store, plus `store.limiter(|state| &mut state.limits)` to wire the callback. The `StoreLimits` lives inside `HostState<T>` so it is dropped with the Store at end of dispatch. When `Contract.max_wasm_memory == None`, the runtime substitutes `usize::MAX` so the limiter never triggers in practice but the Store is still configured with a limiter (consistent with the unconditional-`set_fuel` pattern).

### WASM Processor Activation Lifecycle

WASM processor modules are compiled **eagerly** during `ark.spawn()` (or `ark.build()` for Inline mode). The runtime iterates the registered WASM processor entries (added via `.wasm_processor(pattern, module_name)` on the builder), looks up each module's bytecode by name in the loaded seed, and compiles via `wasmtime::Module::from_binary`. Compilation failure aborts startup with `LifecycleError::WasmCompilationFailed { module_name, source }`.

**Event marshaling.** WASM processors need to receive `T` values across the WASM boundary. The runtime reuses the existing `BridgeCodec<T>` trait for this: the deployer registers a codec once via `.wasm_codec(Arc<dyn BridgeCodec<T>>)` on the builder, and every `.wasm_processor()` call uses it. This avoids a second codec trait with the same shape. If the deployer also configures bridges, the same codec instance can be reused (the trait is `Send + Sync`). Builder validation: `.wasm_processor()` without a prior `.wasm_codec()` returns `BuildError::WasmCodecMissing`.

For each compiled module, the runtime:

1. Computes the effective capability set: `EffectiveCapabilities = intersect(seed_manifest, deployer_policy)`.
2. Constructs a `WasmProcessor<T>` holding the `Module`, the `EffectiveCapabilities`, and a `Store` factory.
3. Registers only the host functions in the effective set (ungrantable capabilities are absent from the host function table per Chain 14, not denied at call time).
4. Stores the `WasmProcessor` in the registered processors Vec under its handler enum variant (D-Wasm-4).

Eager compilation moves the cost to startup where it is expected. Lazy compilation would defer the latency to the first event of the matching shape, surprising operators. Bytecode and module errors are caught early.

### WASM Trap Handling

Any WASM trap (fuel exhausted, memory limit, division by zero, unreachable instruction, capability violation reported as a host-side error) is caught by the runtime:

1. The current event is dropped.
2. `OperationalTelemetry::report_event_dropped(topic, 1)` is called if telemetry is configured.
3. The runtime continues; the next event proceeds normally.
4. The WASM `Store` is rebuilt on the next dispatch to that processor to clear any potentially-corrupt state. Cost: one extra instantiation per trap, acceptable since traps are rare.

Native processor errors (`Result<Vec<T>, ProcessorError>::Err`) follow the existing `ErrorPolicy` path (Continue / Kill / Restart). WASM traps do not trigger `ErrorPolicy::Restart`; the substrate treats them as event-scope failures, not ark-scope failures, per Article 4.

```rust

pub enum LifecycleState {
    Ready,
    Active,
    Paused,
    Warm,           // reduced footprint; bus stays alive; resumes on next event
    Paged,          // near-zero footprint; bus torn down; requires wake trigger
    ShuttingDown,
    Dead,
}

/// Public handle for external control of a running ark.
/// Clone: yes (multiple handles to one ark). Drop: no effect on the ark.
#[derive(Clone)]
pub struct ControlHandle {
    // Internal: Arc to runtime thread state (kill flag, pause flag, lifecycle state)
}

impl ControlHandle {
    pub fn kill(&self) { ... }
    pub fn pause(&self) { ... }
    pub fn resume(&self) { ... }
    pub fn wake(&self) { ... }
    pub fn state(&self) -> LifecycleState { ... }
    pub fn is_alive(&self) -> bool { ... }
    pub fn wait_ready(&self, timeout: Duration) -> Result<(), LifecycleError> { ... }
    /// Graceful shutdown: drain queue, flush persistence, close bridges, join threads.
    /// Use this instead of dropping the QBara (which triggers fast-path kill).
    pub fn shutdown(&self, timeout: Duration) -> Result<(), LifecycleError> { ... }
    /// Check whether ErrorPolicy::Restart was triggered. The deployer's control
    /// plane polls this and re-creates the ark if true.
    pub fn wants_restart(&self) -> bool { ... }
}

/// The builder. Stores all config as Option<...>. .build() validates and constructs.
/// Clone: yes (manual implementation; all closure fields are Arc, all configs are cloneable).
/// QBaraPool stores a QBaraBuilder and clones it per acquire().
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
    #[cfg(feature = "policy")]
    policy: Option<PolicyConfig<T>>,
}

/// Memory subsystem config passed to the builder.
/// Fluent setters accept Arc<dyn Trait> for trait objects (crate-wide rule:
/// all dyn Trait in the builder clone path must be Arc). The ::config() and
/// ::dual() convenience constructors on EncoderConfig/PersistenceConfig
/// implementations return Arc<dyn Trait> so deployers never write Arc::new().
pub struct MemoryConfig {
    pub encoder: Option<Arc<dyn EncoderConfig>>,
    pub persistence: Option<Arc<dyn PersistenceConfig>>,
    pub graph: Option<GraphConfig>,
}

impl MemoryConfig {
    pub fn encoder(&mut self, config: Arc<dyn EncoderConfig>) -> &mut Self { self.encoder = Some(config); self }
    pub fn persistence(&mut self, config: Arc<dyn PersistenceConfig>) -> &mut Self { self.persistence = Some(config); self }
    pub fn graph(&mut self, config: GraphConfig) -> &mut Self { self.graph = Some(config); self }
}

/// Builder config trait for encoders. Implementations are infallible config
/// objects; actual encoder construction happens inside .build().
/// Example: OnnxEncoder::config("model.onnx") returns an OnnxEncoderConfig
/// that stores the path; .build() loads the ONNX model file.
pub trait EncoderConfig: Send + Sync {
    fn build(&self) -> Result<Arc<dyn Encoder>, BoxError>;
    fn encoder_id(&self) -> &str;
    fn dimensions(&self) -> usize;
}

/// Builder config trait for persistence backends. Implementations are
/// infallible config objects; actual backend construction happens inside .build().
/// Example: SqliteBackend::dual(hot, warm) returns a SqliteBackendConfig
/// that stores the tier configs; .build() opens connections and loads seeds.
pub trait PersistenceConfig: Send + Sync {
    fn build(&self) -> Result<Arc<dyn PersistenceBackend>, BoxError>;
}

/// Error taxonomy: SeedError for seed loading/verification failures.
#[non_exhaustive]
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

/// DualTierConfig: controls hot/warm query behavior.
/// Lives inside the PersistenceConfig, not as a standalone struct.
/// Deployer-defined label for allowed bridge types. The runtime matches
/// configured bridges against the Contract's bridge_permissions list.
pub struct BridgePermission(pub String);

/// Deployer-defined label for allowed escalation endpoints. The runtime
/// matches JudgmentFallback::EscalateViaBridge against the Contract's
/// escalation_targets list.
pub struct EscalationTarget(pub String);

pub struct DualTierConfig {
    /// When true, nearest() falls through to warm tier if hot returns < k results.
    pub fallthrough: bool,              // default: true
}
```

**Why trait objects (dyn), not generics:** ProcessorContext needs to be a concrete type that the deployer's closure receives. If ProcessorContext were generic over P: PersistenceBackend and G: GraphEngine, every Processor closure would need to be generic too, creating unusable type signatures. Trait objects erase the concrete backend types. The cost (dynamic dispatch on store/graph calls) is single-digit nanoseconds for virtual dispatch vs microseconds-to-milliseconds for the actual work (SQLite queries, graph traversals, embedding computation).

**Concurrency:** RuntimeState holds `Arc<dyn PersistenceBackend>` and `Arc<dyn GraphEngine>`. All trait methods take `&self`; implementations handle their own synchronization via interior mutability. All backends must be `Sync` (required by `Arc<dyn PersistenceBackend>: Send`). Use `Mutex` (uncontended lock is nanoseconds in single-thread mode) or `RwLock` for concurrent access. The runtime does not wrap RuntimeState in any lock; it shares Arc references across workers and the trait implementations are responsible for thread safety (guaranteed by `Send + Sync` bounds on the traits).

### ProcessorContext

The context provides access to the ark's capabilities without exposing internals. It holds Arc clones from RuntimeState (no lifetime parameter, no HRTB in closure signatures, trivially Send across worker threads).

```rust
pub struct ProcessorContext<T: Event> {
    encoder: Option<Arc<dyn Encoder>>,
    store: Option<Arc<dyn PersistenceBackend>>,
    graph: Option<Arc<dyn GraphEngine>>,
    analysis_config: Option<AnalysisConfig>,
    // Chain metadata (propagated from parent Envelope):
    current_origin_id: u64,
    current_chain_depth: u8,
    current_origin: EventOrigin,
    // Internal publish path (NOT the public Publisher):
    // Internal chain publish mechanism. Implementation varies by execution model:
    // Inline: VecDeque<Envelope<T>> (no channel, no atomics, drained by process() loop)
    // SingleThread/WorkerPool: crossbeam::channel::Sender<Envelope<T>> (cross-thread)
    // The concrete type is an implementation detail; ProcessorContext abstracts over it.
    baggage: Mutex<HashMap<String, Vec<u8>>>,  // opaque key-value pairs; propagated to chained Envelopes
}

impl<T: Event> ProcessorContext<T> {
    /// Encode text into an embedding (requires Memory + Encoder)
    pub fn encode(&self, text: &str) -> Result<Vec<f32>, ProcessorError> {
        self.encoder.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .encode(text)
            .map_err(|e| ProcessorError::ProcessingFailed(Box::new(e)))
    }

    /// Batch encode texts into embeddings (requires Memory + Encoder).
    /// Uses the Encoder's encode_batch() for ML runtimes where batching
    /// is dramatically faster than per-item encoding.
    pub fn encode_batch(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, ProcessorError> {
        self.encoder.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .encode_batch(texts)
            .map_err(|e| ProcessorError::ProcessingFailed(Box::new(e)))
    }

    /// Exact indexed lookup (Tier 1 of the three-tier cascade).
    /// Nanoseconds, zero ambiguity. Returns immediately with a match or None.
    /// Use for factual lookups where the key is known: ctx.lookup("capital", "france").
    /// Does NOT require Analysis to be enabled; only requires Memory (store must have
    /// indexed fields via store_indexed()).
    pub fn lookup(&self, field: &str, value: &str) -> Result<Option<IndexedResult>, ProcessorError> {
        let store = self.store.as_ref().ok_or(ProcessorError::MemoryNotEnabled)?;
        let ids = store.query_indexed(field, value)
            .map_err(|e| ProcessorError::ProcessingFailed(e))?;
        // Return first match with all indexed fields for that entity
        // IndexedResult includes temporal metadata if available
        match ids.into_iter().next() {
            Some(id) => {
                let fields = store.load_indexed(&id)
                    .map_err(|e| ProcessorError::ProcessingFailed(e))?
                    .unwrap_or_default();
                Ok(Some(IndexedResult {
                    id,
                    fields,
                    valid_from: None,   // populated by temporal backends
                    valid_to: None,
                    source_id: None,
                }))
            }
            None => Ok(None),
        }
    }

    /// Run a classification query (requires Analysis).
    /// Finds the nearest entity in the store and returns its ID as the label.
    /// Entity IDs ARE the classification labels. The store IS the labeled set.
    ///
    /// IMPORTANT: classify() calls nearest() which searches ALL stored embeddings,
    /// including working embeddings stored by Processors (e.g., health.report storing
    /// per-device embeddings). To prevent working data from corrupting classification,
    /// use namespaced IDs: seeds/labels use a prefix like "label:" and working data
    /// uses "work:". Then configure AnalysisConfig with a search_prefix filter:
    ///
    ///   .analysis(|a| a.similarity_threshold(0.75).search_prefix("label:"))
    ///
    /// When search_prefix is set, classify() only searches entities whose IDs
    /// start with the prefix. When not set, all entities are candidates (fine for
    /// arks that don't mix labeled and working data in the same store).
    pub fn classify(&self, vector: &[f32]) -> Result<Classification, ProcessorError> {
        let store = self.store.as_ref().ok_or(ProcessorError::AnalysisNotEnabled)?;
        let config = self.analysis_config.as_ref().ok_or(ProcessorError::AnalysisNotEnabled)?;
        // If search_prefix is set, nearest() is filtered to matching IDs only
        let prefix = config.search_prefix.as_deref();
        let matches = store.nearest(vector, 1, prefix)
            .map_err(|e| ProcessorError::ProcessingFailed(e))?;
        match matches.first() {
            Some((id, score)) if *score >= config.similarity_threshold => {
                Ok(Classification::Confident { label: id.clone(), score: *score })
            }
            Some((id, score)) => {
                Ok(Classification::Uncertain { label: id.clone(), score: *score })
            }
            None => Ok(Classification::Unknown),
        }
    }

    /// Find entities similar to a query vector (requires Persistence only).
    /// Uses search_prefix from AnalysisConfig if configured; functions without it.
    /// Does NOT require .analysis() to be enabled.
    pub fn similar(&self, vector: &[f32], k: usize) -> Result<Vec<Match>, ProcessorError> {
        let store = self.store.as_ref().ok_or(ProcessorError::MemoryNotEnabled)?;
        let prefix = self.analysis_config.as_ref().and_then(|c| c.search_prefix.as_deref());
        store.nearest(vector, k, prefix)
            .map(|results| results.into_iter().map(|(id, score)| Match { id, score }).collect())
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Find graph neighbors with similar embeddings (requires Persistence + Graph)
    pub fn related(&self, id: &str, query: &[f32], threshold: f32) -> Result<Vec<Match>, ProcessorError> {
        let store = self.store.as_ref().ok_or(ProcessorError::MemoryNotEnabled)?;
        let graph = self.graph.as_ref().ok_or(ProcessorError::MemoryNotEnabled)?;
        let neighbors = graph.neighbors(&id.to_string())
            .map_err(|e| ProcessorError::ProcessingFailed(e))?;
        let mut results = Vec::new();
        for neighbor in neighbors {
            if let Some(embedding) = store.load_embedding(&neighbor)
                .map_err(|e| ProcessorError::ProcessingFailed(e))? {
                let score = cosine_similarity(query, &embedding);
                if score >= threshold {
                    results.push(Match { id: neighbor, score });
                }
            }
        }
        results.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));
        Ok(results)
    }

    /// Store an embedding in Memory
    pub fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), ProcessorError> {
        self.store.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .store_embedding(id, vector)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Add a graph edge. Checks edge_count() against Contract.max_graph_edges
    /// before inserting; rejects with ErrorPolicy if limit exceeded.
    pub fn add_edge(&self, from: &str, to: &str, weight: f32) -> Result<(), ProcessorError> {
        self.graph.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .add_edge(from.to_string(), to.to_string(), weight)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Get graph neighbors of an entity (requires Memory + Graph)
    pub fn neighbors(&self, id: &str) -> Result<Vec<String>, ProcessorError> {
        self.graph.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .neighbors(id)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Get graph neighbors with edge weights (requires Memory + Graph)
    pub fn weighted_neighbors(&self, id: &str) -> Result<Vec<(String, f32)>, ProcessorError> {
        self.graph.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .weighted_neighbors(id)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Load data stored on a graph node (requires Memory + Graph)
    pub fn load_node_data(&self, id: &str) -> Result<Option<Vec<u8>>, ProcessorError> {
        self.graph.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .load_node_data(id)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Add a graph node (required before add_edge; no auto-creation)
    pub fn add_node(&self, id: &str, data: Vec<u8>) -> Result<(), ProcessorError> {
        self.graph.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .add_node(id.to_string(), data)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Store queryable key-value metadata for an entity
    pub fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), ProcessorError> {
        self.store.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .store_indexed(id, fields)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Store temporal indexed fields (requires Persistence with temporal support)
    pub fn store_indexed_temporal(
        &self, id: &str, fields: &[(&str, &str)],
        valid_from: Option<u64>, valid_to: Option<u64>, source_id: Option<&str>,
    ) -> Result<(), ProcessorError> {
        self.store.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .store_indexed_temporal(id, fields, valid_from, valid_to, source_id)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Query indexed fields at a point in time (requires Persistence with temporal support)
    pub fn lookup_at(&self, field: &str, value: &str, as_of: u64) -> Result<Vec<IndexedResult>, ProcessorError> {
        self.store.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .query_indexed_at(field, value, Some(as_of))
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Store arbitrary binary payload for an entity
    pub fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), ProcessorError> {
        self.store.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .store_blob(id, data)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Delete an entity from the store (all facets)
    pub fn delete(&self, id: &str) -> Result<(), ProcessorError> {
        self.store.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .delete(id)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Delete a graph node and all its edges (requires Graph).
    /// Does NOT delete storage facets (embedding, indexed, blob) for this ID.
    /// Full entity cleanup requires both delete() and delete_node().
    pub fn delete_node(&self, id: &str) -> Result<(), ProcessorError> {
        self.graph.as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .delete_node(id)
            .map_err(|e| ProcessorError::ProcessingFailed(e))
    }

    /// Publish a result event back to the bus (internal chain path).
    /// Creates Envelope with depth+1, inherits origin_id and origin from parent.
    /// Does NOT use the public Publisher (which creates depth-0 Envelopes).
    pub fn publish(&self, event: T) -> PublishResult {
        let envelope = Envelope {
            event: Arc::new(event),
            chain_depth: self.current_chain_depth + 1,
            origin_id: self.current_origin_id,
            origin: self.current_origin.clone(),
            timestamp: Instant::now(),
        };
        // Inline: pushes to VecDeque (infallible, always Enqueued)
        // SingleThread/WorkerPool: sends to crossbeam channel (may drop if closed)
        self.chain_publish(envelope)
    }

    /// Store an embedding+response pair for nearest-pair retrieval (requires Persistence)
    pub fn store_pair(&self, id: &str, embedding: &[f32], response: &[u8]) -> Result<(), ProcessorError> { ... }

    /// Find k nearest pairs by embedding similarity (requires Persistence)
    pub fn lookup_nearest_pair(&self, embedding: &[f32], k: usize) -> Result<Vec<(String, f32, Vec<u8>)>, ProcessorError> { ... }

    /// Invalidate a subgraph rooted at root_id; returns number of nodes affected (requires Graph)
    pub fn invalidate_subgraph(&self, root_id: &str) -> Result<usize, ProcessorError> { ... }

    /// Flag an entity retroactively (requires Persistence)
    pub fn retroactive_flag(&self, entity_id: &str, flag: &str) -> Result<(), ProcessorError> { ... }

    /// Store an embedding with a TTL expiration (requires Persistence)
    pub fn store_embedding_with_ttl(&self, id: &str, vector: &[f32], expires_at: u64) -> Result<(), ProcessorError> { ... }

    /// Set a baggage key-value pair on the current chain context.
    /// Propagated to chained Envelopes when ctx.publish() is called.
    pub fn set_baggage(&self, key: &str, value: Vec<u8>) {
        self.baggage.lock().unwrap().insert(key.to_string(), value);
    }

    /// Get a baggage value by key from the current chain context.
    pub fn get_baggage(&self, key: &str) -> Option<Vec<u8>> {
        self.baggage.lock().unwrap().get(key).cloned()
    }

    /// Get the origin ID of the event that started this chain.
    /// Used for request-response correlation.
    pub fn origin_id(&self) -> u64 {
        self.current_origin_id
    }
}
```

**Note:** ProcessorContext methods that mutate (store_embedding, add_edge) take `&self`, not `&mut self`. This works because the underlying PersistenceBackend and GraphEngine implementations use interior mutability (Mutex or RwLock (uncontended Mutex is nanoseconds for single-thread)). The trait methods take `&self` with interior mutability, not `&mut self`. This is a deliberate choice: Processors should be able to both read and write through the same context without the deployer managing mutable references.

**GraphEngine::NodeId is fixed to `String`.** The associated type adds flexibility the spec doesn't need and causes compile errors in ProcessorContext analysis methods that take `&str`. Fixing NodeId = String everywhere simplifies the trait and all downstream code. If a deployer needs non-string node IDs, they implement their own GraphEngine with a newtype wrapper.

**Contract enforcement:** Mutation methods (`store_embedding`, `store_indexed`, `store_blob`, `add_node`, `add_edge`) check self-enforceable Contract limits (max_store_size via `store.size_bytes()`, max_graph_nodes via `graph.node_count()`, max_graph_edges via `graph.edge_count()`) before delegating to the backend. On limit breach, the method returns `ProcessorError::ProcessingFailed` wrapping the relevant error (StorageError::StoreLimitExceeded, GraphError::NodeLimitExceeded, GraphError::EdgeLimitExceeded) and triggers the configured ErrorPolicy.
```

### How Processors Wire Into the Flow

```
EVENT IN
    │
    ▼
SIGNAL (route by topic)
    │
    ├──→ Processor A (matches "ingest.*")
    │       │
    │       ├── ctx.encode()         → Memory
    │       ├── ctx.classify()            → Analysis
    │       └── returns result events → back to bus
    │
    ├──→ Processor B (matches "health.*")
    │       └── ctx.store_embedding() → Memory (accumulate, no analysis)
    │
    └──→ Raw subscribers (no processor, just receive events)

RESULT EVENTS (from Processors)
    │
    ├──→ Bridge (if filter matches)
    ├──→ Other Processors (if topic matches)
    └──→ Output subscribers
```

Processors are subscribers with superpowers: they get a context handle that lets them interact with Memory and Analysis. Regular subscribers (registered via `ark.subscriber()`) just receive events without context.

Multiple Processors can be registered, each matching different topic patterns. They're independent; one Processor's output can be another Processor's input if the topics chain. This enables pipeline-style processing within a single ark.

### Chaining Rules
- **Multiple matches on same event:** if two Processors match the same topic (e.g., `ingest.*` and `ingest.raw` both match an `ingest.raw` event), both run, in registration order. This is deterministic and deployer-controlled.
- **Cycle prevention:** the runtime enforces a maximum chain depth (configurable, default 8). If Processor A produces events that trigger Processor B, which produces events that trigger Processor A again, the chain terminates at the depth limit. Events that would exceed the depth are dropped and trigger the ErrorPolicy for signal errors. No cycle detector; just a depth counter. This is simple, predictable, and sufficient. The deployer designs their topic topology to avoid cycles; the depth limit is a safety net, not a feature.
- **Chained events are processed synchronously within the same OODA-equivalent tick.** A Processor's output events are routed before the next inbound event is processed. This guarantees that a pipeline (A → B → C) completes atomically from the perspective of external observers.

### Processors vs Subscribers

| | Processor | Subscriber |
|---|---|---|
| Registered via | `.processor()` in builder | `.subscriber()` on running ark |
| Gets context | Yes (Memory, Analysis, Publisher) | No (just the event) |
| Can produce events | Yes (return Vec\<T\>) | No (read-only) |
| Runs within ark runtime | Yes | External to runtime |
| Domain logic | Yes (the deployer's code) | No (observation only) |

### Processor Execution Model: WASM vs Native

The architecture supports two processor execution models:

**Native closures** are Rust closures registered via `.processor("pattern", |event, ctx| { ... })`. This is the current implementation and what all builder examples in this document use. Native processors run in-process with full trust. The deployer writes the closure, compiles it into their binary, and is responsible for what it does. This is the default in the current codebase.

**WASM processors** are pre-compiled WebAssembly modules loaded from seeds via `SeedForge::add_wasm_module()`. They execute in a wasmtime sandbox with no syscalls, no network, no filesystem. ProcessorContext methods are exposed as host functions; the capability manifest controls which host functions are available. WASM processors cannot be registered via the `.processor()` closure API; they are loaded from seeds at ark build time.

**Target architecture (D1):** WASM is the intended default for untrusted/marketplace processor code. Native closures will require `features = ["native-processors"]` once the WASM processor loading pipeline is complete. The builder will offer both paths: `.processor("pattern", closure)` for native (trusted, deployer-authored) and `.wasm_processor("pattern", "module_name")` for WASM (sandboxed, seed-delivered). Until the WASM pipeline ships, native closures are the only processor path.

**Current state (v0.3 Gap 2/3/4 in progress):** WASM infrastructure landing incrementally. The `wasm` feature flag enables Wasmtime compilation, the `WasmProcessor<T>` type, and a core host binding set covering `encode`, `classify`, `publish`, and `lookup`. The remaining ~26 host bindings are tracked as per-method follow-up commits; each follows the same length-prefixed pointer ABI documented in `03_sdk.md` "WASM Host Function ABI." Until all bindings ship, seeds whose capability manifests require uncovered methods will fail at build time with a clear diagnostic ("Capability::Foo declared in seed but not yet implemented in host binding table").

WASM processors cannot make network calls, syscalls, or file access. The bridge is the sole external communication path for sandboxed processors.

**`features = ["untrusted-dev"]`** disables capability enforcement for local development only. With this flag, WASM processors receive all host functions regardless of what the seed's capability manifest declares. This flag is never appropriate for production.

**Capability enforcement for WASM processors:**
- Seeds carry a capability manifest declaring what their processors need (see 03_sdk.md)
- Deployers grant capabilities at build time
- The runtime computes the intersection: processor gets only capabilities that the manifest declares AND the deployer grants
- Ungrantable capabilities are not present in the WASM host function table; attempting to call them is impossible, not merely denied
- Capability granularity is method-level with category shortcuts (e.g., `"write"` expands to `store_embedding` + `store_blob` + `store_indexed`); bridge capabilities are scoped by topic pattern: `"bridge:analysis.*"`

**Per-processor capability scoping:** in a multi-seed or multi-processor ark, each processor has its own capability scope. The Contract is the resource ceiling (immutable at birth). The control plane can throttle below the Contract but never above. Each processor's effective capabilities are the intersection of: what the Contract allows, what the control plane permits, what the seed manifest declares, and what the deployer grants.

**Denied capability reporting:** when a WASM processor attempts to invoke an ungrantable capability, the attempt is reported via the existing `OperationalTelemetry` trait (see 05_governance.md). No separate logging stream is created; denied attempts appear as telemetry events through the configured operational telemetry pipe.

### Capability and Trust Types

```rust
/// What a WASM processor is allowed to call.
/// Method-level granularity with category shortcuts for common groupings.
pub enum Capability {
    Encode,
    EncodeBatch,
    StoreBlob,
    StoreEmbedding,
    StoreIndexed,
    StoreIndexedTemporal,
    StoreEmbeddingWithTtl,
    Classify,
    Similar,
    Related,
    SemanticWalk,
    Enriched,
    Lookup,
    LookupAt,
    Neighbors,
    WeightedNeighbors,
    LoadNodeData,
    AddNode,
    AddEdge,
    Delete,
    DeleteNode,
    StorePair,
    LookupNearestPair,
    InvalidateSubgraph,
    RetroactiveFlag,
    SetBaggage,
    GetBaggage,
    Publish,
    /// Constrains which topic patterns the WASM processor's chain-publish
    /// (`ctx.publish`) is allowed to use. A processor with
    /// `Bridge { topic_pattern: "analysis.*" }` may publish events whose
    /// topic matches "analysis.*"; attempting to publish a different topic
    /// returns a capability error from the host function. This is distinct
    /// from outbound bridge filtering (the bridge filter still applies
    /// independently to the published event).
    Bridge { topic_pattern: String },
    // Category shortcuts. Expanded at intersection time, NOT at
    // CapabilityPolicy construction time, so a deployer's `granted` Vec
    // round-trips equal under read-back. The expansion is a derivation;
    // EffectiveCapabilities holds the expanded result.
    Read,   // expands to Lookup + LookupAt + Similar + Classify + Enriched + Related + SemanticWalk + Neighbors + WeightedNeighbors + LoadNodeData + GetBaggage
    Write,  // expands to StoreBlob + StoreEmbedding + StoreIndexed + StoreIndexedTemporal + StoreEmbeddingWithTtl + StorePair + LookupNearestPair + Delete + InvalidateSubgraph + RetroactiveFlag + SetBaggage
    Graph,  // expands to AddNode + AddEdge + DeleteNode + Neighbors + WeightedNeighbors + LoadNodeData
}

/// Deployer's grant policy for WASM processors.
/// Configured in the builder; intersected with the seed's capability manifest at build time.
/// Category shortcuts (Read/Write/Graph) are preserved as-is in `granted`;
/// expansion happens during intersection so `granted` round-trips equal.
pub struct CapabilityPolicy {
    pub granted: Vec<Capability>,
}

/// Result of `intersect(seed_manifest, deployer_policy)`. Holds the
/// expanded, intersected method-level capability set. Used by the
/// runtime to decide which host functions to register in a
/// WasmProcessor's host function table. Per Chain 14, only methods
/// in the effective set are present in the table; the rest are
/// absent (not denied at call time, but unimported).
pub struct EffectiveCapabilities {
    pub methods: std::collections::HashSet<Capability>,
    pub bridge_patterns: Vec<String>,
}

/// Which seed signing modes the builder accepts.
/// Part of the trust hierarchy: the builder sets the floor, SeedForge declares, runtime enforces.
pub struct TrustPolicy {
    pub accept_unsigned: bool,
    pub accept_creator_signed: bool,
    pub accept_dual_signed: bool,
    pub trusted_creator_keys: Vec<[u8; 32]>,
}
```

### Signal-Only arks (No Processor Needed)

An Amoeba with no Memory or Analysis doesn't need Processors. Events flow in, subscribers receive them, done. Processors are only meaningful when there are capabilities to wire up.

---

## Publisher<T>

A lightweight, cloneable handle for sending events into a running ark (SingleThread and WorkerPool modes). Not available in Inline mode (which uses `process()`).

```rust
#[derive(Clone)]
pub struct Publisher<T: Event> {
    sender: crossbeam::channel::Sender<Envelope<T>>,
    topic_configs: Arc<Vec<(String, TopicConfig<T>)>>,  // shared, read-only after build
    default_drop_policy: DropPolicy<T>,
}

impl<T: Event> Publisher<T> {
    /// Enqueue a single event. Applies backpressure per the event's topic config.
    pub fn publish(&self, event: T) -> PublishResult {
        let topic = event.topic();
        let policy = self.resolve_policy(topic);
        // Match topic against topic_configs (exact > prefix > default)
        // Apply policy: DropOldest/DropNewest/BlockProducer/Overflow
        // Wrap in Envelope, send to channel
    }

    /// Enqueue a batch atomically. All-or-nothing per batch.
    /// Returns Err(SignalError::BatchTopicMismatch) if events span multiple topics
    /// (batches are single-topic for ordering guarantees).
    pub fn publish_batch(&self, events: Vec<T>) -> Result<PublishResult, SignalError> { ... }
}
```

Publisher is Clone + Send: deployers can share it across threads. Internally wraps the sender side of the bus's inbound channel plus the topic config for backpressure resolution. The topic configs are immutable after `.build()` (set once, shared via Arc, never modified).

`resolve_policy()` does a linear scan of `topic_configs` with pattern matching (exact > longest prefix > default). This is O(n) where n = number of topic config entries. Fine for typical deployments (5-20 overrides). For deployments with many overrides (50+), a pattern-trie optimization is available as a post-profiling improvement without changing the public API.

`ark.publisher()` returns a Publisher<T> for SingleThread/WorkerPool arks. Returns `Err(LifecycleError::...)` if called on an Inline ark.

---

## Utility Functions

```rust
/// Public utility: cosine similarity between two vectors.
/// Used by PersistenceBackend::nearest() implementations and
/// by ProcessorContext's composite analysis methods (related, semantic_walk).
/// Lives in qbara::util module.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    // dot(a, b) / (norm(a) * norm(b))
    // Returns 0.0 if either vector is zero-length.
    // Panics if a.len() != b.len() (dimension mismatch is a bug, not a runtime error).
}
```

---

## Signal Layer Internals

### Channel Architecture

Two channel types coexist on the same bus:

**Broadcast channels:** one sender, many receivers. Each receiver gets a clone of every event. Implementation: fan-out at publish time. Each subscriber has its own `crossbeam::channel::bounded` channel. On publish, the bus clones the `Arc<T>` and sends to each subscriber's channel individually. O(subscribers) per publish; acceptable because subscriber counts are small (handful of Processors + external subscribers, not thousands). crossbeam does not have a built-in broadcast channel; fan-out with per-subscriber bounded channels is the mechanism.

**Work-queue channels:** one sender, many receivers competing. Each event delivered to exactly one receiver. Implementation: a single shared `crossbeam::channel::bounded` channel. Multiple consumers call `recv()` on the same channel; crossbeam distributes events to whichever consumer is ready. Natural competing-consumer semantics.

**WHY custom bounded queues for subscriber delivery:** crossbeam channels are FIFO-only; they do not support eviction (DropOldest). Subscriber delivery channels require eviction support for backpressure. The implementation uses bounded queues with configurable eviction (e.g., `Mutex<VecDeque>` with capacity enforcement). crossbeam is used for the inbound publisher-to-runtime channel only (MPMC, FIFO-only, no eviction needed). This split is an implementation consequence of the DropPolicy requirement, not a design choice.

### Topic Routing

Events carry a topic via the `Event` trait's `topic()` method. All routing uses filter closures internally (`Fn(&T) -> bool + Send + Sync + 'static`). Topic pattern strings are compiled into closures by a shared pattern compilation function (e.g., `"ingest.*"` becomes `|e| e.topic().starts_with("ingest.")`). This compilation is shared across Processor registration, `subscriber()`/`subscriber_group()`, and `topic_config`. The bus has one filtering mechanism; pattern strings are the public API, closures are the internal representation.

Filtering happens at the bus level, not the subscriber level. Only matching events are pushed to a subscriber's channel. This avoids wasting buffer capacity on unwanted events. The filter closure runs on the runtime thread (SingleThread) or a worker thread (WorkerPool), which is why `Sync` is required on the closure bound.

On publish:

1. Event wrapped in `Arc<T>` (one allocation)
2. For each subscriber whose filter matches:
   - Broadcast: clone the Arc, push to subscriber's channel
   - Work-queue: push to shared group channel (one delivery)
3. Apply backpressure policy if channel is full

### Consumer Group Semantics

`subscribe_group()` creates a competing-consumer subscription. Events are distributed to exactly one member of the group. Details that are baked in at v1 (can't-bolt-on #1):

- **Distribution:** round-robin across active group members. Each event goes to the next member in rotation.
- **Member drop mid-delivery:** if a member's `Subscription` is dropped, in-flight events assigned to that member are NOT redelivered. They are lost. The group rebalances to remaining members on the next event. If redelivery-on-drop is needed, the deployer should use a dead-letter pattern (subscribe a fallback member that catches stragglers).
- **Single member group:** valid. Equivalent to an exclusive consumer. The event goes to the one member every time. This is the degenerate case and is explicitly supported.
- **Empty group (all members dropped):** events matching the group's filter are dropped per backpressure policy. Same as no subscribers.
- **No generation counter.** Group membership is dynamic; members join by calling `subscribe_group()` and leave by dropping the `Subscription`. There's no rebalancing protocol. New members start receiving events on the next round-robin rotation after they join.

**WHY no redelivery:** redelivery requires tracking which events were "in-flight" per member, which means either buffering (memory cost) or journaling (disk cost). For a microsecond-scale runtime, this overhead is disproportionate. Deployers who need at-least-once delivery should use the dead-letter pattern or build acknowledgment into their event type.

### Backpressure

Per-topic configuration. When a channel buffer is full:

| Policy | Behavior | When to use |
|--------|----------|-------------|
| `DropOldest` | Evict oldest event, insert new | Telemetry, metrics (latest is most valuable) |
| `DropNewest` | Reject the new event | Preserve history |
| `BlockProducer` | Publisher waits for space | Critical events (lifecycle, violations). Never on hot path. |
| `Overflow(handler)` | Call deployer's handler | Custom spill-to-disk, alerting |

### Publish Return

```rust
pub enum PublishResult {
    /// Event accepted into the inbound channel for processing.
    /// Returned when: buffer had space, or DropOldest evicted an older event to make room,
    /// or BlockProducer waited until space was available, or Overflow handler accepted it.
    Enqueued,
    /// Event rejected: buffer full and DropNewest policy discarded this event.
    /// This is the only policy that rejects the caller's event.
    Dropped,
}
```

`PublishResult` is only returned by `publish()` in SingleThread and WorkerPool modes. Inline mode uses `process()` which returns `ProcessResult<T>` directly.

**Behavior per DropPolicy:**
- **DropOldest**: evict oldest in buffer, enqueue new event. Returns `Enqueued`.
- **DropNewest**: reject new event. Returns `Dropped`.
- **BlockProducer**: calling thread blocks until space is available, then enqueues. Returns `Enqueued`. This is why the spec says "USE WITH CAUTION: never on hot path."
- **Overflow(handler)**: handler is called with the event (handler decides what to do). Returns `Enqueued`.

The deployer's ErrorPolicy determines what happens on `Dropped`. If they configured `ErrorPolicy::Ignore` for signal errors, a drop is silent. If `Kill`, the ark terminates.

---

## Memory Data Model

Before the traits, the data model. An **entity** is the unit of knowledge in Memory. Each entity has a string ID and facets stored across two components:

**Three storage facets** (in PersistenceBackend):
- Embedding: `Option<Vec<f32>>` — vector representation
- Indexed: `Option<IndexedFields>` — queryable key-value metadata
- Blob: `Option<Vec<u8>>` — arbitrary payload (opaque to qBara)

**One graph facet** (in GraphEngine):
- Graph node: `Option<NodeData>` — position in relationship graph with weighted edges

Both components are keyed by the same string ID. Not every entity has all facets. A graph-only entity has a node but no embedding. An embedding-only entity has a vector but no graph node. The facets are independent; they compose by sharing the same ID. The PersistenceBackend and GraphEngine are separate traits in separate components that share the ID namespace.

**This is the key relationship:** when `ctx.related(id, query_vector, threshold)` is called, it looks up `id` in the graph (neighbors), then for each neighbor looks up its embedding in the store, then computes similarity. The shared ID is the join key. There is no foreign key enforcement; the deployer's seed and event handlers are responsible for consistency.

---

## Memory Layer Internals

Memory comprises two components (PersistenceBackend for storage facets, GraphEngine for the graph facet) plus the Encoder as a peer service. All keyed by entity ID.

### Persistence (Storage Backend)

The `PersistenceBackend` trait abstracts storage. Methods are separated by facet to avoid the type confusion of mixing blobs and embeddings:

```rust
/// All methods return Box<dyn Error> rather than an associated Error type.
/// Rationale: RuntimeState erases the type immediately, ProcessorContext
/// re-boxes into ProcessorError. The associated type adds generic complexity
/// that nobody in the runtime ever benefits from.
///
/// All mutation methods take &self, not &mut self. Implementations use
/// interior mutability (Mutex or RwLock (uncontended Mutex is nanoseconds for single-thread))
/// so that ProcessorContext can call both read and write methods through &self.
///
/// All write methods use upsert semantics. For store_blob and store_embedding,
/// upsert replaces the value for the given ID. For store_indexed, upsert is
/// entity-level: all existing indexed fields for the ID are deleted and replaced
/// with the new fields. This is NOT per-field merge; it is full replacement.
/// A call to store_indexed("x", &[("k1","v1")]) after store_indexed("x", &[("k2","v2")])
/// results in entity "x" having only k1, not both k1 and k2.
pub trait PersistenceBackend: Send + Sync {
    // ── Blob storage (arbitrary bytes, opaque to qBara) ──
    // Upsert: overwrites existing entry with same ID.
    fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), BoxError>;
    fn load_blob(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError>;

    // ── Embedding storage (typed as f32 vectors) ──
    // Upsert: overwrites existing entry with same ID.
    fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), BoxError>;
    fn load_embedding(&self, id: &str) -> Result<Option<Vec<f32>>, BoxError>;
    fn nearest(&self, vector: &[f32], k: usize, prefix: Option<&str>) -> Result<Vec<(String, f32)>, BoxError>;

    // ── Indexed fields (queryable key-value metadata) ──
    // Upsert: overwrites existing entry with same ID.
    fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), BoxError>;
    fn query_indexed(&self, field: &str, value: &str) -> Result<Vec<String>, BoxError>;
    fn load_indexed(&self, id: &str) -> Result<Option<Vec<(String, String)>>, BoxError>;

    // ── Temporal indexed fields (additive extension for fact-layer use cases) ──
    // These methods are optional; default implementations return errors or empty results.
    // Implementations that don't support temporal queries can ignore them.
    fn store_indexed_temporal(
        &self, id: &str, fields: &[(&str, &str)],
        valid_from: Option<u64>, valid_to: Option<u64>, source_id: Option<&str>,
    ) -> Result<(), BoxError> {
        Err("temporal indexing not supported by this backend".into())
    }
    fn query_indexed_at(
        &self, field: &str, value: &str, as_of: Option<u64>,
    ) -> Result<Vec<IndexedResult>, BoxError> {
        Err("temporal queries not supported by this backend".into())
    }

    // ── Lifecycle ──
    fn delete(&self, id: &str) -> Result<(), BoxError>;
    /// Returns size of the HOT tier only (in bytes). The warm tier is seed-controlled
    /// and separately bounded. Contract.max_store_size applies to hot tier size.
    /// For SqliteBackend: reports SQLite page_count * page_size for the :memory: connection.
    fn size_bytes(&self) -> u64;
    fn entity_count(&self) -> usize;
}

/// Convenience alias used throughout qBara traits.
type BoxError = Box<dyn std::error::Error + Send + Sync>;
```

The provided `SqliteBackend` implements this with dual-tier support (hot `:memory:` + warm disk). Deployers can implement the trait for any backend.

### SqliteBackend Runtime Schema

The live write-path schema (both hot and warm tiers use the same schema):

```sql
-- Entity embeddings (f32 vectors stored as blobs)
CREATE TABLE embeddings (
    id TEXT PRIMARY KEY,
    vector BLOB NOT NULL,          -- f32 array, length = dimensions * 4 bytes
    updated_at INTEGER NOT NULL    -- unix timestamp, for LRU tracking
);
CREATE INDEX idx_embeddings_updated ON embeddings(updated_at);
-- nearest() with prefix filter uses: WHERE id LIKE 'prefix%' (SQLite optimizes LIKE with prefix into index range scan)

-- Entity blobs (arbitrary bytes, opaque)
CREATE TABLE blobs (
    id TEXT PRIMARY KEY,
    data BLOB NOT NULL,
    updated_at INTEGER NOT NULL
);

-- Entity indexed fields (queryable key-value metadata)
CREATE TABLE indexed (
    id TEXT NOT NULL,
    field TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (id, field)
);
CREATE INDEX idx_indexed_field_value ON indexed(field, value);

-- Temporal indexed fields (fact-layer with validity ranges)
CREATE TABLE indexed_temporal (
    id TEXT NOT NULL,
    field TEXT NOT NULL,
    value TEXT NOT NULL,
    valid_from INTEGER,           -- unix timestamp; NULL = always valid
    valid_to INTEGER,             -- unix timestamp; NULL = no expiry
    source_id TEXT                -- provenance: who provided this fact
);
CREATE INDEX idx_temporal_field_value ON indexed_temporal(field, value);
CREATE INDEX idx_temporal_valid ON indexed_temporal(valid_from, valid_to);
```

The seed schema (03_sdk.md § Seed File Contents) uses the same table structure plus `_metadata`, `graph_nodes`, `graph_edges`, `wasm_modules`, and `_encoder` tables. At load, the warm tier opens the seed file directly; the hot tier starts empty (or is populated from warm via initial promotion).

### nearest() Implementation

**Default implementation: brute-force cosine similarity.** Scan all embeddings in the hot tier, compute cosine distance, return top-k. This is O(n) per query where n = number of stored embeddings.

**Performance characteristics:**
- n < 1,000 (Amoeba, small Minnow): < 1ms. Fine.
- n = 10,000 (Minnow): ~5-10ms. Acceptable for most use cases.
- n = 100,000+ (Dolphin): 50-100ms+. Unacceptable for real-time.

**Optimization path for large entity counts:**
- Option A: `sqlite-vss` extension (SQLite virtual table wrapping Faiss for ANN)
- Option B: Rust-side HNSW index (e.g., `instant-distance` crate) kept alongside SQLite, synced on write
- Option C: Purpose-built qStore with integrated ANN (the long-term Tier 0-1 replacement)

The PersistenceBackend trait's `nearest()` method doesn't specify the algorithm. The `SqliteBackend` reference implementation uses brute-force; alternative backends can use ANN. Deployers who need Dolphin-scale nearest-neighbor replace the backend.

### Dual-Tier Management

```
HOT (`:memory:`)              WARM (disk-backed seed)
┌───────────────────┐        ┌───────────────────┐
│ Working set        │◄──────│ Reference data     │
│ Recent embeddings  │promote│ Full pattern lib   │
│ Session state      │       │ Historical graph   │
│                    │demote │ Seed contents      │
│                    │──────▶│                    │
└───────────────────┘        └───────────────────┘
```

**Query behavior:** `nearest()` scans the **hot tier only** by default. If the hot tier returns fewer than k results, the query falls through to the warm tier and merges results. This means hot-tier-only queries are fast (small working set); warm fallback only happens when the hot tier doesn't have enough data. Configurable: `DualTierConfig.fallthrough: bool` (default true).

**Promotion trigger:** any `load_embedding()` or `nearest()` hit on the warm tier copies the result to the hot tier. Subsequent queries for the same entity hit hot. Promotion is per-entity, not bulk.

**Demotion trigger:** hot tier `size_bytes()` exceeds `HotConfig.max_size`. Eviction policy: LRU based on access recency. Oldest-accessed entities demoted (deleted from hot; they still exist in warm). Eviction runs after each write operation that pushes size over budget.

**TONIC (implementation constraint):** Do NOT implement LRU eviction by scanning the SQLite `updated_at` column (`ORDER BY updated_at LIMIT 1`). That is O(n) per eviction and dominates the hot path for write-heavy Amoebas. Maintain an in-memory LRU structure (e.g., `lru::LruCache` or `LinkedHashMap`) alongside the SQLite hot tier. The in-memory structure tracks access order in O(1); SQLite stores the data. Eviction queries the in-memory structure for the victim, then deletes from SQLite by ID. The `updated_at` column remains for warm-tier fallthrough ordering but is not the eviction mechanism.

**Graph is not dual-tiered.** The graph (petgraph) lives entirely in memory, deserialized from the seed's `graph_nodes` and `graph_edges` tables at startup. It's not split across tiers because graph traversal requires the full structure (you can't traverse half a graph). For Dolphins with large graphs, this is the primary memory consumer. The Contract's `max_graph_nodes` limit constrains it.

Policy: configurable via `HotConfig` and `WarmConfig` in the builder.

### Encoder

```rust
pub trait Encoder: Send + Sync {
    fn encode(&self, text: &str) -> Result<Vec<f32>, EncoderError>;
    fn dimensions(&self) -> usize;
    fn encoder_id(&self) -> &str;
    /// SHA-256 hash of model weights. Used to detect silent embedding space
    /// mismatch when two encoders share the same id and dimensions but have
    /// different weights. Verified against seed metadata at load.
    fn weights_hash(&self) -> [u8; 32];
    /// Batch encoding. Default falls back to per-item encode().
    /// Override for ML runtimes (ONNX, etc.) where batching is dramatically faster.
    fn encode_batch(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, EncoderError> {
        texts.iter().map(|t| self.encode(t)).collect()
    }
}
```

Called when new content arrives that needs embedding. The output vector is stored via PersistenceBackend. The `encoder_id()` and `dimensions()` are checked against seed metadata at startup.

Encoding can be triggered:
- On event arrival (inline, for Amoebas processing per-request)
- In the write path (batched, for Dolphins accumulating data)
- Pre-computed (in the seed, via SeedForge)

### SeedVerifier

```rust
pub trait SeedVerifier: Send + Sync {
    /// Verify a seed file's integrity and authenticity.
    /// Called during .build() when WarmConfig::file() is used.
    /// Returns Ok(()) if the seed is trusted, Err if rejected.
    fn verify(&self, content_hash: &[u8], signature: &[u8], signer_id: &[u8]) -> Result<(), SeedError>;
}

/// Provided implementations:
pub struct NoVerify;          // always Ok. Development/testing.
pub struct Ed25519Verify {    // verify against a known public key.
    pub public_key: [u8; 32],
}
```

Pluggable via the builder's seed signing configuration. The SeedVerifier is called once during `.build()` after the seed file is opened and the content hash is recomputed from the data tables. If verification fails, `.build()` returns `StorageError::SeedVerificationFailed`.

### Graph

```rust
pub trait GraphEngine: Send + Sync {
    /// Idempotent: if node already exists, succeeds silently without overwriting data.
    /// "Ensure exists" semantics, not "create or fail."
    fn add_node(&self, id: String, data: Vec<u8>) -> Result<(), BoxError>;
    /// Returns error if either node doesn't exist (no auto-creation).
    /// The runtime checks edge_count() against Contract.max_graph_edges before calling.
    fn add_edge(&self, from: String, to: String, weight: f32) -> Result<(), BoxError>;
    fn neighbors(&self, id: &str) -> Result<Vec<String>, BoxError>;
    fn weighted_neighbors(&self, id: &str) -> Result<Vec<(String, f32)>, BoxError>;
    fn load_node_data(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError>;
    fn shortest_path(&self, from: &str, to: &str) -> Result<Option<(Vec<String>, f32)>, BoxError>;  // returns path + cost
    fn node_count(&self) -> usize;
    fn edge_count(&self) -> usize;
    /// Deletes the node AND all edges connected to it (both incoming and outgoing).
    /// edge_count() decreases accordingly. Returns Ok(()) if the node doesn't exist
    /// (idempotent). Does NOT delete storage facets (embeddings, blobs, indexed fields)
    /// for this ID; use PersistenceBackend::delete() separately for full cleanup.
    fn delete_node(&self, id: &str) -> Result<(), BoxError>;
    fn serialize(&self) -> Result<Vec<u8>, BoxError>;
    // deserialize is NOT on this trait (not object-safe with Self: Sized).
    // Graph construction from seed data uses a factory closure stored in MemoryConfig.
}
```

**NodeId is `String`, not an associated type.** The associated type added flexibility the spec doesn't need and caused compile errors where analysis methods take `&str` but GraphEngine expected `&Self::NodeId`. Fixed to String everywhere. Mutation methods take `&self` (interior mutability via Mutex or RwLock in implementations) so that ProcessorContext can call them through shared references.

The provided implementation wraps `petgraph` with serde serialization. Deployers can substitute a different graph engine via the trait.

Graph is loaded from seed (deserialized from the `graph_nodes` and `graph_edges` tables) and updated as events arrive. Node count is self-enforceable against `Contract.max_graph_nodes`; edge count is self-enforceable against `Contract.max_graph_edges`.

**Seed graph exceeding Contract limits:** if the seed's graph table contains more nodes than `max_graph_nodes`, the ark refuses to start with `SeedError::SeedExceedsNodeLimit { seed_nodes, max_nodes }`. If the seed's graph contains more edges than `max_graph_edges`, the ark refuses to start with `SeedError::SeedExceedsEdgeLimit { seed_edges, max_edges }`. The graph is not truncated; partial graphs produce incorrect traversal results. The deployer must either increase the Contract limit or create a smaller seed. This check happens during `.build()` after seed loading and before the ark enters READY state.

---

## Analysis Layer Internals

Analysis is not a separate struct. The analysis methods (classify, similar, related, semantic_walk, enriched) live on **ProcessorContext** (see above), which accesses store and graph through RuntimeState. This avoids the ownership problem where a standalone QueryEngine would need to own the same store and graph that Processors mutate.

The methods previously sketched as `QueryEngine::method()` are now `ProcessorContext::method()`. The deployer calls `ctx.classify()`, `ctx.similar()`, `ctx.related()` directly. There is no `ctx.analysis()?.method()` indirection.

### Analysis Methods Reference

These are implemented on ProcessorContext. Repeated here for reference with algorithm details:

```rust
// On ProcessorContext<T>:

    /// Find entities similar to a query vector
    pub fn similar(&self, vector: &[f32], k: usize) -> Result<Vec<Match>, ProcessorError> { ... }

    /// Find graph neighbors of an entity
    pub fn neighbors(&self, id: &str) -> Result<Vec<String>, ProcessorError> { ... }

    /// Composite: neighbors whose embeddings are similar to a query.
    ///
    /// PERFORMANCE NOTE: O(fan-out) point lookups on the storage layer.
    /// If graph node has 50 neighbors and some span warm tier, this
    /// triggers 50 load_embedding() calls with warm-tier fallthrough.
    /// For small graphs this is acceptable. For Dolphin-scale graphs (100k+ nodes,
    /// high fan-out), a future qStore implementation should co-locate
    /// embeddings with graph nodes to avoid per-neighbor storage lookups.
    /// This is a storage layout optimization, not a trait change.
    pub fn related(&self, id: &str, query: &[f32], threshold: f32) -> Result<Vec<Match>, ProcessorError> {
        let neighbors = self.graph.neighbors(id)?;
        let mut results = Vec::new();
        for neighbor in neighbors {
            if let Some(embedding) = self.store.load_embedding(&neighbor)? {
                let score = cosine_similarity(query, &embedding);
                if score >= threshold {
                    results.push(Match { id: neighbor, score });
                }
            }
        }
        results.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(Ordering::Equal));
        Ok(results)
    }

    /// Semantic walk: BFS from start, score each hop's embedding against query,
    /// prune branches where relevance drops below threshold.
    /// Returns all visited nodes that met the relevance threshold, ordered by score.
    ///
    /// Algorithm: breadth-first traversal from start. At each node:
    /// 1. Load embedding via store.load_embedding(node)
    /// 2. Compute cosine similarity against query
    /// 3. If similarity >= min_relevance: include in results, enqueue neighbors
    /// 4. If similarity < min_relevance: prune (don't explore neighbors)
    /// 5. Stop when queue empty or max_depth reached
    ///
    /// Visited set prevents cycles. O(V + E) where V = visited nodes, E = edges traversed.
    /// Embedding lookups are the dominant cost; hot-tier hits are microseconds each.
    pub fn semantic_walk(
        &self,
        start: &str,
        query: &[f32],
        min_relevance: f32,
        max_depth: usize,
    ) -> Result<Vec<Match>, ProcessorError> { ... }

    /// Enriched lookup: entity + its embedding + its neighbors + their embeddings
    pub fn enriched(&self, id: &str) -> Result<EnrichedEntity, ProcessorError> {
        let embedding = self.store.load_embedding(id)?;
        let blob = self.store.load_blob(id)?;
        let neighbors = self.graph.neighbors(id)?;
        let neighbor_embeddings: Vec<_> = neighbors.iter()
            .filter_map(|n| {
                self.store.load_embedding(n).ok().flatten()
                    .map(|emb| (n.clone(), emb))
            })
            .collect();
        Ok(EnrichedEntity { id: id.to_string(), embedding, blob, neighbors, neighbor_embeddings })
    }
}

pub struct EnrichedEntity {
    pub id: String,
    pub embedding: Option<Vec<f32>>,
    pub blob: Option<Vec<u8>>,
    pub neighbors: Vec<String>,
    pub neighbor_embeddings: Vec<(String, Vec<f32>)>,
}

    // classify() and similar() are defined on ProcessorContext (see above).
    // The canonical implementations with prefix filtering are in the
    // ProcessorContext section. Not repeated here.
}

pub struct Match {
    pub id: String,
    pub score: f32,
}

/// Result from ctx.lookup() — exact indexed fact retrieval.
pub struct IndexedResult {
    pub id: String,
    pub fields: Vec<(String, String)>,
    pub valid_from: Option<u64>,    // unix timestamp; None = no temporal data
    pub valid_to: Option<u64>,      // None = current / no expiry
    pub source_id: Option<String>,  // provenance: who provided this fact
}

/// `score` is raw cosine similarity against the nearest labeled entity,
/// NOT a calibrated probability. A score of 0.87 means "close to a known
/// entity in embedding space"; it does not mean "87% likely correct."
/// The threshold that separates Confident from Uncertain is
/// `AnalysisConfig.similarity_threshold` (default 0.75).
pub enum Classification {
    Confident { label: String, score: f32 },
    Uncertain { label: String, score: f32 },
    Unknown,
}
```

The `Classification::Uncertain` result is what triggers Judgment escalation (if enabled). Analysis produces the answer; it also produces the confidence signal that determines whether Judgment is needed.

---

## Judgment Layer Internals

Judgment is activated when a Processor's result events contain `Classification::Uncertain` or `Classification::Unknown` AND the builder configured a Judgment layer. The escalation mechanism is in the **runtime's event output path**, not in the Processor itself.

### Escalation Mechanism

When the runtime processes a Processor's output events, it inspects them for Classification results. The mechanism:

1. Processor returns `Vec<T>` result events via `Ok(vec![...])`.
2. Runtime inspects each result event. If the event carries a Classification (via a trait method or a known event variant), the runtime checks the Classification variant.
3. If `Confident`: deliver as-is. No escalation.
4. If `Uncertain` and Judgment is configured: pass the event + Analysis context to the JudgmentModel. Replace the result with the Verdict.
5. If `Uncertain` and Judgment is NOT configured: deliver as-is. The downstream consumer sees the Uncertain result.
6. If `Unknown`: same escalation logic as Uncertain.

**How the runtime identifies Classification in events:** the deployer provides a classifier closure in the `.judgment()` builder config:

```rust
.judgment(|j| j
    .model(OnnxModel::config("model.onnx"))
    .confidence_threshold(0.85)
    .classifier(|event: &MyEvent| {
        // Returns Option<(Classification, JudgmentContext)>.
        // The deployer extracts both the classification AND the context
        // the model needs (embedding, neighbors, etc.) from the event.
        event.classification().map(|c| (c.clone(), JudgmentContext {
            analysis_label: c.label().to_string(),
            analysis_score: c.score(),
            query_embedding: event.embedding().to_vec(),
            neighbors: event.neighbor_ids().to_vec(),
        }))
    })
    .verdict_mapper(|verdict: Verdict, original: &MyEvent| {
        MyEvent::judged(verdict.label, verdict.confidence, original.context())
    })
    .fallback(JudgmentFallback::ReturnUncertain)
)
```

**Classifier closure** returns `Option<(Classification, JudgmentContext)>` **by value**. The deployer extracts both the classification AND the context the model needs (embedding, neighbors, etc.) from the event. This solves the empty-context problem: the model receives actual analysis context, not empty vectors. Returning by value lets Processors compute or synthesize both from multiple fields.

**Verdict mapper closure** converts a `Verdict` (qBara type) into a `T` (deployer type). The runtime cannot construct `T` on its own (Article 10: no domain awareness). The deployer provides the mapping. The mapper receives the Verdict and a reference to the original event for context. Without this closure, escalation results have no way to re-enter the bus as `T`.

The runtime calls the classifier closure on every Processor output event. If it returns `None`, no escalation. If it returns `Some(Uncertain)` or `Some(Unknown)`, escalate to the JudgmentModel. The Verdict is then passed through the verdict_mapper to produce a `T` that replaces the original event in the output.

### Decision Flow

```rust
// Inside the ark runtime (not deployer code):
// Runs on each Processor result event when Judgment is configured.
// judgment_config contains: classifier closure, verdict_mapper closure, model, threshold, fallback.

// Classifier returns Option<(Classification, JudgmentContext)>
let result = (judgment_config.classifier)(&result_event);

match result {
    Some((Classification::Confident { .. }, _context)) => {
        // Analysis resolved it. Deliver result as-is. Judgment not needed.
        deliver(result_event);
    }
    Some((Classification::Uncertain { .. }, context)) => {
        // Context populated by the deployer's classifier closure (embedding, neighbors, etc.)
        let verdict = judgment_config.model.decide(context)?;
        let output = (judgment_config.verdict_mapper)(verdict, &result_event);
        deliver(output);
    }
    Some((Classification::Unknown, context)) => {
        let verdict = judgment_config.model.decide_unknown(&context.query_embedding)?;
        let output = (judgment_config.verdict_mapper)(verdict, &result_event);
        deliver(output);
    }
    None => {
        // Classifier returned None: this event doesn't carry a Classification.
        // Deliver as-is, no escalation.
        deliver(result_event);
    }
}
```

### Judgment Trait

```rust
pub trait JudgmentModel: Send + Sync {
    fn decide(&self, context: JudgmentContext) -> Result<Verdict, JudgmentError>;
    fn decide_unknown(&self, embedding: &[f32]) -> Result<Verdict, JudgmentError>;
}

pub struct JudgmentContext {
    pub analysis_label: String,
    pub analysis_score: f32,
    pub query_embedding: Vec<f32>,
    pub neighbors: Vec<String>,
    /// Distance from query embedding to nearest stored embedding (Chain 13).
    /// Computed by the classifier closure. Used by max_embedding_distance validation.
    pub nearest_distance: Option<f32>,
}

pub struct Verdict {
    pub label: String,
    pub confidence: f32,
    pub reasoning: Option<String>,  // model's explanation, if available
}

/// Builder config trait for judgment models. Follows the same pattern as
/// EncoderConfig and PersistenceConfig: infallible config object; actual
/// model loading happens inside .build().
pub trait JudgmentModelConfig: Send + Sync {
    fn build(&self) -> Result<Arc<dyn JudgmentModel>, BoxError>;
}

pub enum JudgmentFallback {
    /// Return the uncertain Analysis result as-is
    ReturnUncertain,
    /// Policy label: the deployer's JudgmentModel implementation handles its own
    /// transport to the named endpoint. The runtime checks bridge_name against the
    /// Contract's escalation_targets list (policy check, not transport mechanism).
    /// The JudgmentModel::decide() implementation owns the connection, wire format,
    /// and correlation. The runtime just calls decide() and blocks until it returns.
    EscalateViaBridge { bridge_name: String },
    /// Kill the ark (can't function without Judgment)
    Kill,
    /// Call deployer handler
    Custom(Arc<dyn Fn(JudgmentContext) -> Result<Verdict, JudgmentError> + Send + Sync>),
}
```

The `JudgmentModel` trait is implemented by:
- An embedded ONNX model (Whale pattern)
- A bridge to an external LLM (Dolphin pattern)
- A deployer's custom logic (anything)

### Judgment Validation

Judgment output is not blindly trusted. The runtime can validate the Verdict against Analysis context:
- Does the Verdict's label exist in the known graph?
- Is the Verdict's confidence above the configured threshold?
- Is the Verdict's embedding distance from the query within the configured max_embedding_distance?

Validation is optional (configured in builder). If validation fails, the JudgmentFallback policy applies.

```rust
pub struct JudgmentValidation {
    pub check_label_in_graph: bool,         // does the Verdict's label exist in the graph?
    pub max_embedding_distance: Option<f32>,// reject Verdict if embedding distance exceeds this threshold. None = no check.
    // confidence check uses JudgmentConfig.confidence_threshold
}

/// Judgment configuration. Follows the closure-only builder pattern:
/// `.judgment(|j| { j.model(...); j.classifier(...); j.verdict_mapper(...); })`
/// Fields marked "required" are Option at builder time; .build() rejects None
/// with BuildError::MissingDependency.
pub struct JudgmentConfig<T: Event> {
    pub model: Option<Arc<dyn JudgmentModelConfig>>,               // required; .build() rejects None
    pub confidence_threshold: f32,                                  // default: 0.85
    pub classifier: Option<Arc<dyn Fn(&T) -> Option<(Classification, JudgmentContext)> + Send + Sync>>,  // required
    pub verdict_mapper: Option<Arc<dyn Fn(Verdict, &T) -> T + Send + Sync>>,  // required
    pub fallback: JudgmentFallback,                                 // default: ReturnUncertain
    pub validation: Option<JudgmentValidation>,                     // optional
}
// Manual Clone impl (Arc fields). Default impl: model/classifier/verdict_mapper = None,
// confidence_threshold = 0.85, fallback = ReturnUncertain, validation = None.
```

---

## Interceptors (Middleware)

Interceptors hook into the event flow at two points:

```rust
pub trait Interceptor<T: Event>: Send + Sync {
    /// Called before an event is delivered to subscribers
    fn on_publish(&self, event: &T) -> InterceptAction<T> {
        InterceptAction::Continue
    }

    /// Called before a result is sent to a bridge
    fn on_bridge_out(&self, event: &T) -> InterceptAction<T> {
        InterceptAction::Continue
    }
}

pub enum InterceptAction<T: Event> {
    Continue,           // proceed normally
    Drop,               // discard this event
    Transform(T),       // replace with modified event (same type, not dyn)
}
```

`InterceptAction` is generic over `T`, not `Box<dyn Event>`. `Clone` is not dyn-safe in Rust; `Box<dyn Event>` would not compile. The generic preserves type safety: a transform produces the same event type the bus carries.

Interceptors are chained in builder order. Used for logging, rate limiting, encryption, content enrichment, or any cross-cutting concern.

**Ordering relative to Processors:** Interceptors run at two well-defined points:
- `on_publish`: fires **before** topic routing and Processor execution. Sees every inbound event. If an interceptor drops the event, no Processor runs.
- `on_bridge_out`: fires **before** bridge serialization and signing. Order: interceptors run first, then signing operates on the (possibly transformed) event. A `Transform` replaces the event before it's signed; the signature covers the replacement. Interceptors see plaintext events, not signed envelopes.

Processor result events that are re-published to the bus fire `on_publish` interceptors again. This is intentional: interceptors see ALL events flowing through the bus, including internally generated ones. A logging interceptor sees the complete event flow. **Deployer guidance:** interceptors run O(chain_depth × interceptor_count × fan_out) times per inbound event. Keep interceptors cheap.

---

## Error Taxonomy

The error types used by ErrorPolicy configuration in the SDK. Per-layer enums compose into a top-level `QBaraError`. Deployers handle errors at the granularity they care about.

```rust
/// Top-level error enum. Used in ErrorPolicy::Custom closures.
#[non_exhaustive]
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

#[non_exhaustive]
pub enum SignalError {
    BusClosed,
    BackpressureDropped { topic: String },
    GroupNotFound { group: String },
    ChainDepthExceeded { depth: usize, max: usize },
    BatchTopicMismatch,
}

#[non_exhaustive]
pub enum StorageError {
    Backend(Box<dyn std::error::Error + Send + Sync>),
    StoreLimitExceeded { current: u64, limit: u64 },
    // Seed-related errors moved to SeedError (QBaraError::Seed variant)
}

#[non_exhaustive]
pub enum GraphError {
    NodeNotFound { id: String },
    NodeLimitExceeded { current: usize, limit: usize },
    EdgeLimitExceeded { current: usize, limit: usize },
    DeserializationFailed(Box<dyn std::error::Error + Send + Sync>),
}

#[non_exhaustive]
pub enum EncoderError {
    EncodingFailed(Box<dyn std::error::Error + Send + Sync>),
    DimensionMismatch { expected: usize, got: usize },
}

#[non_exhaustive]
pub enum QueryError {
    Storage(StorageError),
    Graph(GraphError),
    Empty,
}

#[non_exhaustive]
pub enum BridgeError {
    Transport(Box<dyn std::error::Error + Send + Sync>),
    Timeout,
    FilterRejected,
    SignatureInvalid,
    SequenceGap { expected: u64, got: u64 },
    PolicyBlocked { policy: String },
}

#[non_exhaustive]
pub enum LifecycleError {
    ContractBreach { limit: String, value: u64, ceiling: u64 },
    PoolExhausted,
    AlreadyTerminated,
    Build(BuildError),  // wraps BuildError for runtime contexts (e.g., Restart re-init)
}

/// Returned by .build(). Each variant maps to a specific validation failure
/// from the Execution Model Constraints table.
#[non_exhaustive]
pub enum BuildError {
    IncompatibleExecution { reason: String },
    IncompatibleResidency { reason: String },
    IncompatibleIdlePolicy { reason: String },
    IncompatibleBridge { reason: String },
    MissingDependency { capability: String, requires: String },
    SeedLoadFailed(SeedError),
    EncoderLoadFailed(BoxError),
    JudgmentModelLoadFailed(BoxError),
    GraphLoadFailed(BoxError),
    ContractViolation { reason: String },
}

#[non_exhaustive]
pub enum JudgmentError {
    ModelUnavailable,
    InferenceFailed(BoxError),
    ValidationFailed { reason: String },
}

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
    // None = use default
}

/// Fluent setters for closure-only builder pattern: .errors(|e| e.default(Log).on_seed_error(Kill))
impl ErrorConfig {
    pub fn default_policy(&mut self, policy: ErrorPolicy) -> &mut Self { self.default = policy; self }
    pub fn on_signal_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_signal_error = Some(policy); self }
    pub fn on_storage_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_storage_error = Some(policy); self }
    pub fn on_graph_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_graph_error = Some(policy); self }
    pub fn on_encoder_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_encoder_error = Some(policy); self }
    pub fn on_query_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_query_error = Some(policy); self }
    pub fn on_bridge_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_bridge_error = Some(policy); self }
    pub fn on_contract_breach(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_contract_breach = Some(policy); self }
    pub fn on_seed_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_seed_error = Some(policy); self }
    pub fn on_processor_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_processor_error = Some(policy); self }
    pub fn on_judgment_error(&mut self, policy: ErrorPolicy) -> &mut Self { self.on_judgment_error = Some(policy); self }
}

**WHY no on_lifecycle_error:** LifecycleError variants (PoolExhausted, AlreadyTerminated, Build) are returned directly to the caller as Result values, not dispatched through ErrorPolicy. They are API-level errors the deployer handles in their own code, not runtime events that the ark processes internally. ContractBreach is the exception: it originates inside the runtime and is dispatched via on_contract_breach.

pub struct TelemetryConfig {
    pub operational: Option<Arc<dyn OperationalTelemetry>>,
    pub data: Option<Arc<dyn DataTelemetry>>,
    pub operational_cadence: Duration,  // default: 10 seconds
}

#[non_exhaustive]
pub enum ProcessorError {
    MemoryNotEnabled,
    AnalysisNotEnabled,
    ProcessingFailed(Box<dyn std::error::Error + Send + Sync>),
}
```

All enums are `#[non_exhaustive]` so variants can be added in future versions without breaking deployer match statements. `Box<dyn Error>` wraps backend-specific errors that qBara doesn't know about (SQLite errors, ONNX errors, custom backend errors).

---

*This document describes internal execution. For the deployer-facing API, see [03_sdk.md](03_sdk.md). For Contract enforcement and lifecycle governance, see [05_governance.md](05_governance.md).*
