# SDK: Building and Running arks

*What the deployer writes. Builder API, seed creation, error handling, wiring, lifecycle.*

*For what happens inside after `.build()`, see [04_runtime.md](04_runtime.md). For how arks are governed, see [05_governance.md](05_governance.md).*

---

## The Deployer Lifecycle

Every ark follows six steps from the deployer's perspective:

```
1. DEFINE    — what capabilities, what configuration (builder)
2. SEED      — load pre-existing knowledge or start empty
3. WIRE      — connect event sources and result destinations
4. RUN       — process events
5. SHIP      — results out via bridge (automatic)
6. DIE       — clean termination, findings forwarded
```

An Amoeba might collapse steps 2-3 into nothing. A Whale might spend seconds on step 2. But the sequence is universal.

---

## Step 1: DEFINE (The Builder)

The builder is the single entry point. `QBara<T>` is generic over the deployer's event type. All examples assume the deployer has defined a `MyEvent` type implementing `Event` (i.e., `Clone + Send + Sync + 'static` with `fn topic(&self) -> &'static str` and `fn priority(&self) -> Priority`).

The builder is `QBaraBuilder<T: Event>`. `.build()` returns `Result<QBara<T>, BuildError>`. Capabilities not requested are not active. No dead weight. Dependency constraints: `.analysis()` requires `.memory()`, `.judgment()` requires `.memory()`. See 04_runtime.md § Execution Model Constraints for the full validation matrix.

**Convention: config vs construction.** Everything passed to the builder is **configuration**. `SqliteBackend::dual(...)`, `OnnxEncoder::config(...)`, `OnnxModel::config(...)`, etc. return config objects, not live instances. Constructor names use `::config()` to signal infallibility. Actual construction, file I/O, seed verification, and encoder loading all happen inside `.build()`. This is why `.build()` returns `Result`: it's where all fallible operations occur. Builder methods themselves are infallible.

**TONIC: Builder sub-configurator pattern.** ALL builder config methods are closure-only: `impl FnOnce(&mut ConfigType)`. Do NOT implement direct-config overloads (Rust cannot overload a method to accept both a closure and a struct). There are NO separate builder sub-types (no `SignalBuilder`, no `MemoryBuilder`, etc.). The config structs themselves (`SignalConfig<T>`, `MemoryConfig`, `AnalysisConfig`, `JudgmentConfig<T>`, `ErrorConfig`, `TelemetryConfig`, `PolicyConfig<T>`) have fluent setter methods returning `&mut Self` for chaining. The closure receives a mutable reference to a default-initialized config struct. To enable a capability with defaults, pass an empty closure: `.analysis(|_| {})`. To not enable a capability, omit the method call entirely.

### Amoeba: Signal Only

```rust
let ark: QBara<MyEvent> = QBara::builder()
    .execution(ExecutionModel::Inline)
    .signal(|_| {})
    .contract(Contract::ephemeral(mb(1), Duration::from_secs(5)))
    .build()?;
```

Minimal. Routes events, dies in 5 seconds, uses 1MB max. No Memory, no Analysis, no Judgment.

### Minnow: Signal + Memory, Seeded

```rust
let ark = QBara::builder()
    .signal(|s| s
        .topic_config("ingest.*", TopicConfig::new(2048, DropPolicy::DropOldest))
    )
    .memory(|m| m
        .encoder(OnnxEncoder::config("miniml-384.onnx"))
        .persistence(SqliteBackend::dual(
            HotConfig::memory(),
            WarmConfig::file("./seed.db"),
        ))
        .graph(GraphConfig::default())
    )
    .contract(Contract {
        max_memory: mb(256),
        max_store_size: mb(100),
        max_graph_nodes: 50_000,
        max_graph_edges: 100_000,
        ttl: Ttl::Duration { limit: Duration::from_secs(3600), mode: TtlMode::SoftDeadline },
        ..Contract::defaults()
    })
    .errors(|e| e
        .default(ErrorPolicy::Log)
        .on_contract_breach(ErrorPolicy::Kill)
    )
    .processor("ingest.*", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
        // Domain logic: the deployer's code.
        // This is the deployer's domain logic.
        let embedding = ctx.encode(&event.content())?;
        let result = ctx.classify(&embedding)?;
        match result {
            Classification::Confident { label, score } => {
                Ok(vec![MyEvent::verdict(label, score)])
            }
            Classification::Uncertain { label, score } => {
                // Judgment handles this if configured; otherwise returned as-is
                Ok(vec![MyEvent::uncertain(label, score)])
            }
            Classification::Unknown => Ok(vec![]),
        }
    })
    .build()?;
```

Memory enabled: encoder for embeddings, dual-tier SQLite (hot in-memory, warm from seed file), graph. Contract governs resource ceiling. Processor wires domain logic: events matching `ingest.*` are embedded, classified, and results published back to the bus.

### Dolphin: Full Analysis, Persistent, Connected

```rust
let ark: QBara<MyEvent> = QBara::builder()
    .signal(|s| s
        .topic_config("queries.*", TopicConfig::new(4096, DropPolicy::BlockProducer))
        .topic_config("health.*", TopicConfig::new(256, DropPolicy::DropOldest))
    )
    .memory(|m| m
        .encoder(OnnxEncoder::config("miniml-384.onnx"))
        .persistence(SqliteBackend::dual(
            HotConfig::memory().max_size(mb(500)),
            WarmConfig::file("./department_seed.db"),
        ))
        .graph(GraphConfig { max_nodes: 200_000, ..Default::default() })
    )
    .analysis(|a| a
        .similarity_threshold(0.75)
        .max_graph_depth(5)
        .search_prefix("label:")
    )
    .processor("queries.search", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
        // Semantic search: embed the query, find related entities
        let embedding = ctx.encode(event.query_text())?;
        let matches = ctx.related(event.context_id(), &embedding, 0.7)?;
        Ok(matches.into_iter().map(|m| MyEvent::search_result(m.id, m.score)).collect())
    })
    .processor("queries.classify", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
        // Classification: embed and classify against known patterns
        let embedding = ctx.encode(event.content())?;
        let result = ctx.classify(&embedding)?;
        Ok(vec![MyEvent::classification(result)])
    })
    .contract(Contract {
        max_memory: gb(4),
        max_graph_nodes: 200_000,
        max_graph_edges: 500_000,
        ttl: Ttl::Permanent,
        idle_policy: IdlePolicy::PageAfter(Duration::from_secs(30 * 60)),
        storage_encryption: StorageEncryption::Ephemeral,  // requires `encryption` feature (not `persistence`)
        ..Contract::defaults()
    })
    .errors(|e| e
        .default(ErrorPolicy::Log)
        .on_contract_breach(ErrorPolicy::Kill)
        .on_judgment_error(ErrorPolicy::Log)
        .on_storage_error(ErrorPolicy::custom(|err| {
            tracing::error!("Storage failure: {err}");
            ErrorAction::Kill
        }))
    )
    .telemetry(|t| t
        .operational(PrometheusExporter::new(9090))
    )
    .bridge("upstream", |b| {
        b.transport_factory(Arc::new(|| Ok(Box::new(UnixSocket::new("/var/run/aggregator.sock")))));
        b.filter(Arc::new(|event: &MyEvent| event.topic().starts_with("results.")));
        // Signing is ON by default; disable with `no-signing` feature
        b.signing(SigningConfig {
            signing_key: key,  // ed25519_dalek::SigningKey
            trusted_keys: trusted_peers,  // HashMap<[u8;32], ed25519_dalek::VerifyingKey>
            replay_window: 1000,
        });
    })
    .build()?;
```

Analysis enabled with two Processors: one for semantic search, one for classification. Each Processor matches a specific topic pattern and calls analysis methods directly on the ProcessorContext (`ctx.classify()`, `ctx.related()`). Bridge ships results upstream, signed. Telemetry exports operational metrics. Pages to disk after 30 minutes idle. Multiple Processors on the same ark enable different domain logic per event type.

**Note:** The bridge configuration in builder examples uses simplified types for readability. The canonical BridgeConfig field types (Arc-based closures, transport_factory pattern, BridgeHandshake) are defined in 04_runtime.md § BridgeConfig. The examples show intent; the runtime doc defines the exact types.

### Whale: Autonomous with Embedded Model

```rust
let ark: QBara<MyEvent> = QBara::builder()
    .signal(|_| {})
    .memory(|m| m
        .encoder(OnnxEncoder::config("domain-encoder.onnx"))
        .persistence(SqliteBackend::dual(
            HotConfig::memory().max_size(gb(1)),
            WarmConfig::file("./full_seed.db"),
        ))
        .graph(GraphConfig { max_nodes: 500_000, ..Default::default() })
    )
    .analysis(AnalysisConfig::default())
    .judgment(|j| j
        .model(OnnxModel::config("domain-classifier.onnx"))
        .confidence_threshold(0.85)
        .classifier(|event: &MyEvent| {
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
    .processor("analyze.*", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
        // Domain logic that may trigger Judgment.
        // The Processor doesn't call Judgment directly.
        // It returns Classification results; the runtime escalates
        // Uncertain results to Judgment automatically if configured.
        let embedding = ctx.encode(event.content())?;
        let result = ctx.classify(&embedding)?;
        Ok(vec![MyEvent::analysis_result(result)])
    })
    .contract(Contract {
        max_memory: gb(8),
        ttl: Ttl::Permanent,
        ..Contract::defaults()
    })
    .errors(|e| e.default(ErrorPolicy::Log))
    .build()?;
```

Judgment enabled: when the classifier closure (configured in `.judgment()`) detects an `Uncertain` or `Unknown` classification in a Processor's output events, the runtime escalates to the JudgmentModel. The escalation decision is driven by the `Classification` variant, which is determined by `AnalysisConfig.similarity_threshold` in `ctx.classify()`. After the model returns a `Verdict`, `JudgmentConfig.confidence_threshold` validates whether the Verdict's confidence is high enough to accept; if not, the fallback policy applies. The Processor doesn't call Judgment directly; it returns Analysis results and the runtime handles escalation and validation.

---

## Step 2: SEED (Creating Knowledge)

Seeds are created separately from the runtime. Build once, distribute to many arks. The SeedForge is the creation tool.

### Creating a Seed

```rust
let mut forge = SeedForge::new(SeedConfig {
    encoder_id: "all-MiniLM-L6-v2",
    dimensions: 384,
    schema_version: 1,
});

// Populate with embeddings
for record in data_source.iter() {
    forge.add_embedding(record.id, &record.precomputed_vector)?;
}

// Populate graph relationships
for edge in relationship_source.iter() {
    forge.add_graph_edge(edge.from, edge.to, edge.weight)?;
}

// Add indexed fields (queryable without embedding)
for item in catalog.iter() {
    forge.add_indexed(item.id, &item.fields)?;
}

// Write, sign, done (signing is ON by default; disable with `no-signing` feature)
// signing_key: &[u8] — 32-byte ed25519 secret key bytes (from SigningKey::to_bytes())
forge.save("./seed.db", Some(&signing_key))?;
```

### Seed File Contents

A seed is a SQLite file containing:

```
seed.db
├── _metadata table (key TEXT, value TEXT)
│   ├── encoder_id: "all-MiniLM-L6-v2"
│   ├── dimensions: 384
│   ├── encoder_weights_hash: bytes (SHA-256 of model weights; from Encoder::weights_hash())
│   ├── schema_version: 1
│   ├── created_at: timestamp
│   ├── content_hash: bytes (see signing below)
│   └── capabilities: JSON array (e.g., ["memory", "analysis", "bridge:results.*"])
│
├── embeddings table (id TEXT, vector BLOB, expires_at INTEGER)
│   ├── id: text (entity identifier)
│   ├── vector: blob (f32 array, encoder_id dimensions)
│   └── expires_at: integer (unix timestamp; NULL = no expiry; Chain 11 TTL support)
│
├── graph_nodes table (id TEXT, data BLOB)
│   ├── id: text (node identifier)
│   └── data: blob (arbitrary node payload)
│
├── graph_edges table (from_id TEXT, to_id TEXT, weight REAL)
│   ├── from_id: text (source node)
│   ├── to_id: text (target node)
│   └── weight: real (edge weight)
│
├── indexed table (id TEXT, field TEXT, value TEXT)
│   ├── id: text
│   ├── field: text
│   └── value: text
│
├── indexed_temporal table (id TEXT, field TEXT, value TEXT, valid_from INTEGER, valid_to INTEGER, source_id TEXT)
│   ├── id: text
│   ├── field: text
│   ├── value: text
│   ├── valid_from: integer (unix timestamp; NULL = always valid)
│   ├── valid_to: integer (unix timestamp; NULL = no expiry)
│   └── source_id: text (provenance: who provided this fact)
│
├── blobs table (id TEXT, data BLOB)
│   ├── id: text
│   └── data: blob
│
├── wasm_modules table (name TEXT, bytecode BLOB)
│   ├── name: text (module identifier)
│   └── bytecode: blob (compiled WASM module)
│
└── _encoder table (model_bytes BLOB, format TEXT)
    ├── model_bytes: blob (bundled ONNX model weights)
    └── format: text (e.g., "onnx")

Signature sidecar (seed.db.sig) — requires `signing` feature (Article 13a):
    ├── content_hash: SHA-256 over data tables (embeddings + graph_nodes + graph_edges + indexed + indexed_temporal + blobs + wasm_modules + _encoder), excluding _metadata
    ├── signature: ed25519 signature over content_hash (64 bytes)
    └── signer_id: verifying key bytes (32 bytes)
```

**Signing mechanism:** The signature is NOT stored inside the SQLite file (that would create a chicken-and-egg: writing the signature changes the file hash). Instead, `SeedForge::save()` computes a SHA-256 hash over the data tables (excluding `_metadata`), signs the hash with ed25519 (signing is ON by default), and writes a sidecar file (`seed.db.sig`). The `_metadata.content_hash` field stores the hash for quick integrity checks without re-reading all data tables. Verification at load: re-hash the data tables, compare against `_metadata.content_hash`, verify the sidecar signature against the hash. With `features = ["no-signing"]`, `save(path, Some(key))` returns an error (Article 13a: no placeholder cryptography).

Standard SQLite. Inspectable with any SQLite tool. Portable across platforms. The `_metadata` table is the compatibility contract: the runtime checks encoder_id, dimensions, and content_hash against its loaded encoder and the sidecar signature at startup.

### Seed Verification at Load

```rust
// Happens automatically during .build() when WarmConfig::file() is used

1. Open SQLite file
2. Read _metadata table
3. Verify signature (if SeedVerifier configured)
4. Check encoder_id matches loaded encoder
5. Check dimensions match loaded encoder
6. Check encoder_weights_hash matches loaded encoder's weights_hash()
7. Check schema_version is compatible
8. Check seed file size against Contract.max_seed_size (if set)
9. Check graph node count against Contract.max_graph_nodes
10. Proceed or refuse to start (SeedError on any mismatch)
```

**`.build()` is blocking** during seed loading. For a 2GB Dolphin seed, this may take seconds. This is intentional: the ark is not ready until the seed is verified and the warm tier is accessible.

### Shared Seeds (Pool Optimization)

Multiple arks in the same process can share a single read-only seed file without duplicating data in RAM:

```rust
// Open seed once, share across pool arks
let shared_seed = SharedSeed::open("./patterns.db", Arc::new(Ed25519Verify { public_key: verifying_key }))?;

let pool = QBaraPool::new(PoolConfig {
    count: 100,
    builder: QBara::builder()
        .memory(|m| m
            .persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::shared(&shared_seed),  // mmap, not copy
            ))
        )
        // ...
});
```

**SharedSeed definition:**

```rust
/// Shared read-only seed for pool arks. Opens the seed file once with read-only
/// SQLite access. Multiple arks in the same pool share this connection via
/// WarmConfig::shared(). Verified once at SharedSeed::open() time.
pub struct SharedSeed {
    conn: rusqlite::Connection,     // read-only, mmap enabled via PRAGMA mmap_size
    path: String,
}

impl SharedSeed {
    /// Open and verify a seed file for shared read-only access.
    /// Verification uses the provided SeedVerifier (NoVerify, Ed25519Verify,
    /// or a custom implementation). Returns error if verification fails.
    pub fn open(path: &str, verifier: Arc<dyn SeedVerifier>) -> Result<Self, SeedError>;
}
```

`SharedSeed` opens the SQLite file read-only with `mmap` enabled (`PRAGMA mmap_size`). Each ark in the pool gets its own hot tier (`:memory:`, independent, isolated) but shares the warm tier via memory-mapped read-only access to the same file. No data duplication. 100 pooled arks with a 500MB seed use 500MB for the warm tier, not 50GB.

**Default approach:** Each pool ark opens its own read-only SQLite connection to the shared seed file. SQLite handles concurrent readers natively. The OS page cache deduplicates the file content in RAM automatically; 100 connections to the same file don't mean 100 copies. This is the safe default that works without custom mmap logic.

**Optimization:** If profiling shows the OS page cache approach has unacceptable overhead (file handle pressure, kernel scheduling), explicit mmap via `PRAGMA mmap_size` is available. This is an optimization within SqliteBackend, not a trait change; deployers wouldn't notice the switch.

### Empty Start (No Seed)

```rust
// Minnow with no pre-existing knowledge; learns from events
.persistence(SqliteBackend::dual(
    HotConfig::memory(),
    WarmConfig::memory(),  // empty warm tier, no file
))
```

Valid. The ark starts with empty Memory and accumulates from events. Seed is optional, not required.

---

## Step 3: WIRE (Connecting to the World)

After `.build()`, the deployer gets handles for interaction.

### Publisher / Subscriber Handles

```rust
// Send events into the ark (SingleThread/WorkerPool only; Inline uses process())
let input = ark.publisher()?;
input.publish(MyEvent::new(data))?;
input.publish_batch(events)?;  // returns Result<PublishResult, SignalError>

// Receive results from the ark (broadcast: every subscriber gets every matching event)
let output = ark.subscriber("results.*")?;
let result = output.recv()?;       // blocking
let result = output.try_recv()?;   // non-blocking
let batch = output.drain();        // all pending

// Competing consumers (work-queue: each event delivered to exactly one group member)
let worker = ark.subscriber_group("result_workers", "results.verdict")?;
```

**When subscriber() and subscriber_group() can be called:**
- Both take a pattern string (`&str`) using the same topic pattern syntax as Processors and `topic_config`: `"results.*"` for prefix match, `"results.verdict"` for exact match, `"*"` for all topics. The pattern is compiled to a closure internally.
- **Inline mode:** subscribers work but are not useful. `process()` returns output events directly via `ProcessResult<T>`. No reason to subscribe externally.
- **SingleThread with `run()`:** create subscribers **before** calling `run()`, since `run()` blocks the calling thread.
- **SingleThread with `spawn()`:** subscribers can be created before or after `spawn()`. The runtime thread is running in the background; new subscribers are added dynamically.
- **WorkerPool:** same as `spawn()`. Subscribers can be added at any time.
- Adding a subscriber is thread-safe. Removing happens by dropping the `Subscription<T>` handle. Subscribers can be created in Ready or Active lifecycle states.

### Bridge Wiring (configured in builder)

Bridges configured in `.bridge()` auto-forward matching events. No explicit wiring step; events matching the bridge filter are serialized, signed (if configured), and sent via the transport.

### Processors (Domain Logic)

Processors are the deployer's domain logic. They're the glue between "event arrives" and "Analysis runs." An ark without Processors is a bus with storage; Processors are what make it do useful work.

Registered in the builder per topic pattern. Each Processor receives a `ProcessorContext` that provides access to Memory and Analysis:

```rust
// Multiple Processors on one ark, each handling different event types
.processor("ingest.raw", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
    // Domain-specific classification logic
    let embedding = ctx.encode(event.content())?;
    let result = ctx.classify(&embedding)?;
    Ok(vec![MyEvent::verdict(result)])
})
.processor("health.report", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
    // Accumulate: store the health data, update graph, no analysis needed
    ctx.store_embedding(event.device_id(), &ctx.encode(event.metrics())?)?;
    ctx.add_node(event.device_id(), vec![])?;     // nodes must exist before edges
    ctx.add_node(event.cluster_id(), vec![])?;    // idempotent if already exists
    ctx.add_edge(event.device_id(), event.cluster_id(), 1.0)?;
    Ok(vec![])  // no result events; just memory updates
})
```

**Key rules:**
- Processors are called by the runtime when an event's topic matches. The deployer never calls a Processor directly.
- A Processor's return events are published back to the bus. They can trigger other Processors if topics chain.
- Processors get a `ProcessorContext` with access to: `lookup()`, `lookup_at()`, `encode()`, `encode_batch()`, `classify()`, `similar()`, `related()`, `neighbors()`, `weighted_neighbors()`, `load_node_data()`, `store_embedding()`, `store_indexed()`, `store_indexed_temporal()`, `store_blob()`, `add_node()`, `add_edge()`, `delete()`, `delete_node()`, `origin_id()`, `publish()`. Analysis methods (`classify`, `similar`, `related`) return `ProcessorError::AnalysisNotEnabled` if Analysis wasn't configured. Memory methods (`lookup`, `lookup_at`, `encode`, `encode_batch`, `store_embedding`, `store_indexed`, `store_indexed_temporal`, `store_blob`, `add_node`, `add_edge`, `neighbors`, `weighted_neighbors`, `load_node_data`, `delete`, `delete_node`) return `ProcessorError::MemoryNotEnabled` if Memory wasn't configured.
- Processors don't call Judgment directly. They return Analysis results; the runtime escalates `Uncertain` classifications to Judgment automatically if configured.
- An ark with no Processors (Signal-only Amoeba) is valid. Events flow to subscribers without processing.

---

## Step 4: RUN (Processing Events)

The execution model (chosen in builder via `.execution()`) determines how events are processed. See 04_runtime.md § Execution Model for full details.

### Inline Mode (Amoeba)

```rust
// .execution(ExecutionModel::Inline)
let result: ProcessResult<MyEvent> = ark.process(event)?;  // blocks until chain completes
// result.events contains output events from Processors
// Classification, if needed, is returned as an event by the Processor (e.g., MyEvent::Verdict)
// publish(), run(), spawn() are NOT available on Inline arks
```

### SingleThread Mode (Default)

```rust
// .execution(ExecutionModel::SingleThread) — or omit, it's the default

// Option A: run() — calling thread becomes the runtime thread (blocks)
ark.run(event_source)?;  // blocks until shutdown signal

// Option B: spawn() — background runtime thread
let handle = ark.spawn()?;
// ark runs in background, processing events from inbound channel
// ...
handle.shutdown(Duration::from_secs(5))?;

// Option C: push — enqueue events externally
let input = ark.publisher();
input.publish(event)?;  // returns PublishResult::Enqueued; processed async by runtime thread
```

### WorkerPool Mode (High Throughput)

```rust
// .execution(ExecutionModel::WorkerPool(4))
let handle = ark.spawn()?;  // 4 worker threads start
let input = ark.publisher();
input.publish(event)?;  // enqueued, processed by whichever worker is free
// No cross-event ordering. Processors on the same event run in registration order.
```

---

## Step 5: SHIP (Results Out)

Automatic. Not a deployer step. Events matching bridge filters are forwarded. The deployer configured this in `.bridge()` during DEFINE. The ark handles serialization, signing, and delivery.

If no bridge is configured, results are available via subscriber handles only.

---

## Step 6: DIE (Termination)

### Graceful Shutdown

```rust
ark.shutdown(Duration::from_secs(5))?;
// 1. Stop accepting new events
// 2. Drain pending events through pipeline
// 3. Flush persistence (if enabled)
// 4. Close bridges (flush outbound, send goodbye)
// 5. Drop all state
```

### Ephemeral Drop

```rust
drop(ark);
// Everything evaporates immediately
// :memory: SQLite gone
// Graph gone
// No flush, no drain
// Appropriate for Amoebas where speed > completeness
```

### Pool Return

```rust
pool.release(ark);
// State cleared, buffers returned to pool
// Pool replenishes a fresh pre-warmed ark
```

---

## Error Handling Configuration

Deployers configure error handling policy per error category. Policies determine what happens when a **framework-level** error occurs (bus failures, storage failures, contract breaches, bridge errors). These are errors in qBara's infrastructure, not in the deployer's Processor logic.

**Processor errors are different.** A Processor closure returns `Result<Vec<T>, ProcessorError>`. If the Processor returns `Err`, the runtime wraps it as `QBaraError::Processor(err)` and dispatches to `on_processor_error` (or the default policy if `on_processor_error` is not configured). Each `QBaraError` variant maps to one `ErrorConfig` field; there is no sub-dispatch based on `ProcessorError` variants. Deployers who need finer-grained handling use `ErrorPolicy::Custom` on `on_processor_error` and match on the `ProcessorError` variant inside the closure. The Processor can also handle errors internally and return `Ok(vec![])` (no results, no error propagated). The deployer decides: handle inside the Processor, or let it bubble up to ErrorPolicy.

### Error Policies

```rust
pub enum ErrorPolicy {
    /// Ignore the error, continue processing
    Ignore,

    /// Log the error, continue processing
    Log,

    /// Kill the ark immediately
    Kill,

    /// Restart: kills the ark and sets a restart flag.
    /// The deployer's control plane checks `control_handle().wants_restart()`
    /// and re-creates the ark (same Contract, fresh state, new ark_id).
    /// Full semantics specified in 05_governance.md § Restart Semantics.
    Restart,

    /// Call deployer-provided handler
    Custom(Arc<dyn Fn(QBaraError) -> ErrorAction + Send + Sync>),
}

impl ErrorPolicy {
    /// Convenience constructor. Wraps the closure in Arc so deployers
    /// never write Arc::new() for custom error handlers.
    pub fn custom(f: impl Fn(QBaraError) -> ErrorAction + Send + Sync + 'static) -> Self {
        Self::Custom(Arc::new(f))
    }
}

pub enum ErrorAction {
    Continue,
    Kill,
    Restart,
}
```

### Configuration in Builder

```rust
.errors(|e| e
    // Default for anything not explicitly configured
    .default(ErrorPolicy::Log)

    // Per-category overrides
    .on_signal_error(ErrorPolicy::Ignore)        // bus hiccup? keep going
    .on_storage_error(ErrorPolicy::custom(|err| {
            tracing::error!("Storage failure: {err}");
            ErrorAction::Kill
        }))
    .on_encoder_error(ErrorPolicy::Kill)          // encoder broken? can't function
    .on_graph_error(ErrorPolicy::Log)             // graph issue? log, degrade
    .on_contract_breach(ErrorPolicy::Kill)        // over limits? die
    .on_bridge_error(ErrorPolicy::Log)            // bridge down? log, buffer
    .on_seed_error(ErrorPolicy::Kill)             // bad seed? refuse to run
    .on_query_error(ErrorPolicy::custom(|err| {
        match err {
            QBaraError::Query(QueryError::Empty) => ErrorAction::Continue,
            _ => ErrorAction::Kill,
        }
    }))
)
```

The deployer decides what matters for their use case. An Amoeba might kill on any error (correctness over availability). A Dolphin might ignore most errors (availability over correctness). A Whale might restart on everything (both).

---

## Pre-Warmed Arks (Pool)

For high-throughput scenarios (swarms, per-request processing):

```rust
// Create a pool of ready-to-go arks
let pool = QBaraPool::new(PoolConfig {
    count: 100,
    replenish: true,
    max_idle: Some(Duration::from_secs(30 * 60)),  // discard stale arks after 30m
    builder: QBara::builder()
        .signal(|_| {})
        .memory(|m| m
            .encoder(shared_encoder.clone())
            .persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file("./patterns.db"),
            ))
        )
        .contract(Contract::ephemeral(mb(10), Duration::from_secs(1)))
        .errors(|e| e.default(ErrorPolicy::Kill))
        // builder stored, not executed yet
});

// Acquire a pre-warmed ark (microseconds)
let ark = pool.acquire()?;

// Use it
ark.publisher().publish(session_event)?;
let result = ark.subscriber("verdict")?.recv()?;

// Release back to pool (or drop for ephemeral)
pool.release(ark);
```

Each acquired ark is fully loaded: bus created, seed loaded into memory, encoder ready. The pool replenishes in the background.

---

## SeedForge: Creating Seeds

SeedForge is a public struct in the `qbara` crate, gated behind the `persistence` feature flag. It is used at build/deploy time (not at ark runtime) to create seed files that arks load. The deployer writes a Rust program, build script, or CI step that uses the SeedForge API. It is not a separate binary or CLI tool.

### From Raw Data

```rust
let mut forge = SeedForge::new(SeedConfig {
    encoder_id: "all-MiniLM-L6-v2",
    dimensions: 384,
    schema_version: 1,
});

forge.add_embedding("entity_1", &precomputed_vector)?;  // takes precomputed &[f32], not text
forge.add_embedding_with_ttl("entity_2", &vector, Some(1719878400))?;  // expires_at unix timestamp
forge.add_graph_node("entity_1", vec![])?;                // nodes must exist before edges
forge.add_graph_node("entity_2", vec![])?;
forge.add_graph_edge("entity_1", "entity_2", 0.95)?;     // error if either node doesn't exist
forge.add_indexed("entity_1", &[("category", "pattern_A"), ("severity", "high")])?;
forge.add_indexed_temporal("entity_1",
    &[("capital", "Berlin")],
    Some(1719878400), None,          // valid_from, valid_to
    Some("census_2024"),             // source_id
)?;
forge.add_blob("entity_1", &serialized_payload)?;         // optional binary payload

// WASM processor modules (sandboxed domain logic)
forge.add_wasm_module("classifier", &wasm_bytecode)?;

// Bundle an encoder model directly into the seed
forge.bundle_encoder(&onnx_model_bytes, "onnx")?;

// Capability manifest: declare what processors in this seed need
forge.add_capability("memory")?;
forge.add_capability("analysis")?;
forge.add_capability("bridge:results.*")?;
// Or set all at once:
forge.set_capabilities(&["memory", "analysis", "bridge:results.*"])?;

// Signed save (production; requires `signing` feature, Article 13a):
// signing_key: 32 bytes from ed25519_dalek::SigningKey::to_bytes()
forge.save("./seed.db", Some(&signing_key))?;

// Unsigned save (development/testing):
forge.save("./seed.db", None)?;  // no sidecar .sig file generated
```

`SeedForge::save()` takes `Option<&SigningKey>`. When `None`, the seed is saved without a signature sidecar. When `Some`, the sidecar is generated. Matches `Contract.seed_signing: SigningRequirement::None` for unsigned seeds.

### From Existing Data Source

**TONIC:** These methods take `impl Iterator`, not `Read`. The deployer adapts their data source (CSV, database, API) into a Rust iterator. No custom reader trait, no generic `R: Read` parameter. The iterator signature is the canonical API.

```rust
// Bulk import from any iterator (CSV, database, API, etc.)

/// Bulk import embeddings from any iterator.
pub fn import_embeddings(&mut self, 
    entries: impl Iterator<Item = (String, Vec<f32>)>,
) -> Result<(), BoxError>;

/// Bulk import graph edges from any iterator.
pub fn import_graph_edges(&mut self,
    edges: impl Iterator<Item = (String, String, f32)>,
) -> Result<(), BoxError>;

// Usage: the deployer adapts their data source into an iterator.
forge.import_embeddings(csv_reader.records().map(|r| {
    let r = r.unwrap();
    (r.id.clone(), r.vector.clone())
}))?;
forge.import_graph_edges(edge_file.lines().map(|line| {
    let parts: Vec<&str> = line.split(',').collect();
    (parts[0].to_string(), parts[1].to_string(), parts[2].parse().unwrap())
}))?;
forge.save("./seed.db", Some(&signing_key))?;
```

### Seed Inspection

```rust
// Read seed metadata without loading into an ark
let info = SeedForge::inspect("./seed.db")?;
println!("Encoder: {}", info.encoder_id);
println!("Dimensions: {}", info.dimensions);
println!("Embeddings: {}", info.embedding_count);
println!("Graph nodes: {}", info.node_count);
println!("Temporal entries: {}", info.temporal_count);
println!("WASM modules: {}", info.wasm_module_count);
println!("Has bundled encoder: {}", info.has_encoder);
println!("Capabilities: {:?}", info.capabilities);
println!("Signed: {}", info.is_signed);
println!("Created: {}", info.created_at);
```

### Seed Update (New Generation)

```rust
// Load existing seed, add new data, produce updated seed
let mut forge = SeedForge::from_existing("./seed_v1.db")?;
forge.add_embedding("new_entity", &precomputed_vector)?;
forge.save("./seed_v2.db", Some(&signing_key))?;
```

The old seed remains unchanged. New seed is a new file. Arks loading the new seed get updated knowledge. Arks still running with the old seed are unaffected. Rolling updates: deploy new seed to the pool, new arks get it, old arks finish and die.

### Capability Manifest

Seeds carry a capability manifest declaring what their processors need. The manifest is stored in the `_metadata` table under the `capabilities` key as a JSON array.

**Granularity:** method-level with category shortcuts. For example, `"write"` expands to `store_embedding` + `store_blob` + `store_indexed`. Bridge capabilities are scoped by topic pattern: `"bridge:analysis.*"`.

**Default-deny for WASM processors.** A WASM processor can only invoke host functions that its manifest declares AND the deployer grants. The runtime computes the intersection of what the manifest declares and what the deployer grants; ungrantable capabilities are never exposed in the WASM host function table. See 04_runtime.md for the full WASM processor execution model.

**Native processors** (behind `features = ["native-processors"]`) are not subject to capability enforcement because they run in-process with full trust. The capability manifest for native processors is declarative metadata for audit purposes.

The `untrusted-dev` feature flag disables capability enforcement entirely for local development. It is never appropriate for production.

### WASM Host Function ABI

WASM processor modules communicate with the host via a length-prefixed pointer convention. The module exports two well-known functions, and each ProcessorContext method becomes a host import bound on a per-instance basis depending on the EffectiveCapabilities.

**Required module exports.**

```wat
(module
    (memory (export "memory") 1)
    (func (export "qbara_alloc") (param $size i32) (result i32) ...)
    (func (export "qbara_free") (param $ptr i32) (param $size i32) ...)
    (func (export "qbara_handle") (param $event_ptr i32) (param $event_len i32) (result i64) ...)
)
```

- `memory` is the linear memory region the host reads from and writes to.
- `qbara_alloc(size)` returns a pointer in linear memory to a newly-allocated buffer of `size` bytes. The host calls this when handing data to the module.
- `qbara_free(ptr, size)` releases a buffer the host previously asked the module to allocate.
- `qbara_handle(event_ptr, event_len)` is the entry point. The host writes the encoded event bytes into linear memory at `event_ptr` and calls this with the buffer pointer and length. The return value packs `(out_ptr: i32, out_len: i32)` into a single i64 (high 32 bits = pointer, low 32 bits = length); the host reads the output buffer of result events from there. A return of `(0, 0)` means "no output events." A return of `(0, error_code)` means a host-recoverable error; non-zero error codes are reserved.

**Host import calling convention.**

Each ProcessorContext method exposed as a host import takes scalar args (`i32`/`i64`) and returns a packed pointer-length pair (`i64`). The module reads the result by reading `out_len` bytes starting at `out_ptr`.

For example, `host_classify(embedding_ptr: i32, embedding_len: i32) -> i64`:

- Module side: allocate an f32 buffer for the embedding, call the import, decode the returned `(label_ptr, label_len, score_bytes)` triple from the output buffer.
- Host side: read the embedding from linear memory, call `ctx.classify`, encode the `Classification` result back into linear memory via the module's `qbara_alloc`, return the packed `(out_ptr, out_len)`.

**Encoding rules.**

- `&str` and `Vec<u8>`: raw bytes of length `out_len` at `out_ptr`. UTF-8 for strings.
- `Vec<f32>`: contiguous f32 array, little-endian, `out_len = byte_len = item_count * 4`.
- `Vec<Match>`: a flat layout of `(id_len: u32, id_bytes, score: f32)` records, length-prefixed by an outer `(record_count: u32)` header.
- `Classification`: tag byte (0 = Confident, 1 = Uncertain, 2 = Unknown) followed by `(label_len: u32, label_bytes, score: f32)` for the first two; `Unknown` carries no payload after the tag.

**No external schema dependencies.** This ABI does not use Component Model, interface types, or any Wasmtime-specific protocol. It is the simplest convention that works against `wasmtime::Caller` and the linear memory export. Module authors writing in Rust can use a thin `qbara-wasm-abi` helper crate (deferred; not yet shipped) that provides the encoding/decoding wrappers; absent that crate, authors implement the ABI directly.

**v0.3 binding scope.** v0.3.0 shipped infrastructure plus four core host bindings (`host_encode`, `host_classify`, `host_publish`, `host_lookup`). v0.3 closure (post-tag follow-up commits) extended this to all 28 method-level capabilities. A seed whose capability manifest declares any supported method now compiles through `.wasm_processor()` cleanly. Method capabilities not yet implemented in a given qBara version surface at `ark.build()` as `BuildError::WasmHostBindingMissing { capability }`, not at call time.

**`host_lookup` return shape (post-v0.3.0).** Returns a length-prefixed list of all matching entity IDs:
- `u32 count` followed by `(u32 id_len, id_bytes)` records.
- An empty match set is `count = 0` (non-NIL pointer).
- PACK_NIL on host-side error (read failure, store unavailable).

This replaces the v0.3.0 first-match-only return with the spec-aligned multi-record format matching `PersistenceBackend::query_indexed`'s `Vec<String>` output.

**Seed provenance (lineage tracking across seed generations) is out of qBara's scope.** `SeedForge::from_existing` produces a new seed with a new signature and no link to the parent. Tracking which seed version derived from which is the deployer's forge infrastructure concern (git for seeds, a seed registry, a CI pipeline). qBara verifies individual seed signatures; it does not track lineage.

**Seed schema migration:** When `schema_version` bumps (e.g., adding temporal columns to the indexed table), `SeedForge::from_existing()` is the migration path. It opens the old seed, reads all data through the current schema, and `save()` writes a new seed in the current format. The deployer's migration workflow: `from_existing(old) → save(new, key) → distribute new`. For seeds that take hours to build from raw source data, this avoids a full rebuild; the migration reads the existing seed's computed data (embeddings, graph, indexed fields) and re-writes it under the new schema. If the schema change adds new required fields (e.g., temporal metadata on indexed entries), the deployer provides defaults or backfills during migration via `forge.add_indexed(...)` calls between `from_existing()` and `save()`.

---

*This document defines the deployer-facing API. For what happens inside after `.build()`, see [04_runtime.md](04_runtime.md). For Contract enforcement, telemetry, and lifecycle governance, see [05_governance.md](05_governance.md).*
