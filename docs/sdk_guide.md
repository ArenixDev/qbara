# qBara SDK Guide

qBara is an intelligence distribution substrate: a typed, embeddable, ephemeral runtime for Rust applications that need to classify, store, retrieve, and reason about data in real time. It provides four capability layers (Signal, Memory, Analysis, Judgment) that compose into self-contained units called arks.

An ark is a runtime instance. It receives events, processes them through user-defined Processors, and produces results. Processors have access to an embedded vector store, a graph engine, an encoder, and a three-tier analysis cascade. Arks are cheap to create and destroy; they carry no global state.

qBara is a library, not a server. No network. No async runtime requirement. No configuration files. You define your event type, write your processors, configure the builder, and call `process()` or `spawn()`.

---

## Core Concepts

### Event

Your domain type. Must implement `Event`:

```rust
use qbara::{Event, Priority};

#[derive(Clone, Debug)]
struct MyEvent {
    topic: &'static str,
    data: String,
}

impl Event for MyEvent {
    fn topic(&self) -> &'static str {
        self.topic
    }
    // Optional: default is Priority::Normal
    fn priority(&self) -> Priority {
        Priority::Normal
    }
}
```

The `topic()` method enables routing. Processors subscribe to topic patterns. Events flow through the bus and are delivered to matching processors.

### Processor

A closure that receives an event and a `ProcessorContext`, and returns zero or more result events. The default execution path is WASM sandboxed; native closures (as shown below) require the `native-processors` feature flag. WASM processors can only access `ProcessorContext` methods granted by the deployer's capability policy.

```rust
builder.processor("ingest.*", |event: &MyEvent, ctx: &ProcessorContext<MyEvent>| {
    let embedding = ctx.encode(&event.data)?;
    let classification = ctx.classify(&embedding)?;
    Ok(vec![MyEvent {
        topic: "results.classified",
        data: format!("{:?}", classification),
    }])
});
```

Processors are registered with topic patterns:
- `"ingest.*"` matches `"ingest.raw"`, `"ingest.batch"`, etc.
- `"ingest.raw"` matches only `"ingest.raw"`
- `"*"` matches everything

### ProcessorContext

The interface between your processor and qBara's capabilities. All methods take `&self`.

**Encoder:**
- `ctx.encode(text)` — encode text into an embedding vector
- `ctx.encode_batch(texts)` — batch encode

**Storage (requires Persistence):**
- `ctx.store_embedding(id, vector)` — store an embedding (upsert)
- `ctx.store_blob(id, bytes)` — store arbitrary bytes
- `ctx.store_indexed(id, fields)` — store queryable key-value fields
- `ctx.store_pair(id, embedding, blob)` — store embedding + blob together
- `ctx.store_embedding_with_ttl(id, vector, expires_at)` — store with expiration
- `ctx.delete(id)` — delete all storage facets for an entity

**Queries (requires Persistence):**
- `ctx.lookup(field, value)` — exact indexed lookup (Tier 1)
- `ctx.classify(vector)` — nearest-neighbor classification (Tier 2), returns `Confident`, `Uncertain`, or `Unknown`
- `ctx.similar(vector, k)` — top-k nearest embeddings
- `ctx.lookup_nearest_pair(embedding, k)` — nearest embeddings with their associated blobs
- `ctx.enriched(id)` — full entity: embedding + blob + graph neighbors + neighbor embeddings

**Graph (requires Graph):**
- `ctx.add_node(id, data)` — add a graph node
- `ctx.add_edge(from, to, weight)` — add a weighted edge
- `ctx.neighbors(id)` — get neighbor IDs
- `ctx.weighted_neighbors(id)` — neighbors with edge weights
- `ctx.related(id, query, threshold)` — neighbors whose embeddings exceed similarity threshold
- `ctx.semantic_walk(start, query, min_relevance, max_depth)` — BFS pruned by embedding relevance
- `ctx.invalidate_subgraph(root_id)` — delete all entities reachable from root

**Temporal:**
- `ctx.store_indexed_temporal(id, fields, valid_from, valid_to, source_id)` — versioned facts
- `ctx.lookup_at(field, value, as_of)` — query at a point in time

**Annotation:**
- `ctx.retroactive_flag(entity_id, flag)` — annotate an entity after the fact

**Baggage (request-scoped metadata):**
- `ctx.set_baggage(key, value)` — attach metadata that propagates through the processing chain
- `ctx.get_baggage(key)` — read attached metadata

**Chain publish:**
- `ctx.publish(event)` — emit a result event back into the processing chain

---

## Builder

All configuration is programmatic. The builder validates constraints at build time and returns errors for invalid combinations.

```rust
use std::sync::Arc;
use qbara::*;

let ark = QBaraBuilder::<MyEvent>::new()
    .execution(ExecutionModel::Inline)
    .contract(Contract {
        idle_policy: IdlePolicy::AlwaysHot,
        ..Contract::defaults()
    })
    .memory(|m| {
        m.encoder(my_encoder_config);
        m.persistence(my_persistence_config);
        m.graph(GraphConfig {
            factory: Some(my_graph_factory),
            ..GraphConfig::default()
        });
    })
    .analysis(|a| {
        a.similarity_threshold(0.75);
    })
    .signal(|s| {
        s.max_chain_depth(5);
    })
    .processor("ingest.*", |event, ctx| {
        // your logic here
        Ok(vec![])
    })
    .build()
    .expect("build failed");
```

### Execution Models

**Inline** — Synchronous. `ark.process(event)` runs the full pipeline and returns results. No background threads. Best for per-request processing where you want deterministic, single-threaded execution.

```rust
let result = ark.process(my_event)?;
for output in result.events {
    println!("{:?}", output);
}
```

**SingleThread** — Background thread processes events from a channel. You publish events and subscribe to results.

```rust
let control = ark.spawn()?;
let publisher = ark.publisher()?;
let subscriber = ark.subscriber("results.*")?;

publisher.publish(my_event);

// Later:
if let Some(result) = subscriber.try_recv()? {
    println!("{:?}", result);
}

// Shutdown:
control.shutdown(Duration::from_secs(5))?;
```

**WorkerPool(n)** — N background threads consuming from a shared channel. Same API as SingleThread, but events are processed concurrently. No cross-event ordering guarantee.

```rust
builder.execution(ExecutionModel::WorkerPool(4));
```

### Contract

The Contract defines resource ceilings and lifecycle policy. The runtime enforces these; processors get errors when limits are exceeded.

```rust
let contract = Contract {
    idle_policy: IdlePolicy::KillAfter(Duration::from_secs(300)),
    ttl: Ttl::Duration {
        limit: Duration::from_secs(3600),
        mode: TtlMode::SoftDeadline,
    },
    max_store_size: mb(100),
    max_graph_nodes: 10_000,
    max_graph_edges: 50_000,
    ..Contract::defaults()
};
```

Key fields:
- `idle_policy` — what happens when the ark is idle: `AlwaysHot`, `WarmAfter(d)`, `PageAfter(d)`, `KillAfter(d)`
- `ttl` — maximum ark lifetime: `Manual`, `Permanent`, or `Duration { limit, mode }`
- `max_store_size` — ceiling on hot-tier persistence store size (bytes). This is the runtime write budget, not the total store including warm-tier seeds. Use `mb(n)` and `gb(n)` helpers.
- `max_graph_nodes`, `max_graph_edges` — graph size limits
- `max_memory`, `max_cpu_percent`, `max_gpu_time_ms_per_sec` — **declarative only.** These fields are stored in the Contract and reported via telemetry but NOT enforced by the ark runtime. Enforcement requires an external monitor (your control plane) reading telemetry and acting via ControlHandle. Setting `max_memory: gb(4)` does not prevent the ark from using more; it declares the deployer's intent for external enforcement.

### Capability Policy

Seeds declare what capabilities their processors need (the manifest). The deployer configures what they grant (the policy). At runtime, qBara intersects the two: a processor only gets capabilities that appear in both the manifest and the policy.

Default-deny: nothing is granted unless explicitly allowed. If a processor tries to call a `ProcessorContext` method it wasn't granted, the call returns an error.

For local development, the `untrusted-dev` feature flag disables capability enforcement entirely. Never use this flag in production.

---

## Archetype Patterns

These are common configurations, not a taxonomy. Mix and match.

**Amoeba** — Inline, no persistence, no graph. Pure signal routing. Disposable per-request processor.

**Minnow** — Inline or SingleThread with persistence. Loads a seed (pre-trained data), classifies incoming events against it, stores new findings. Session-scoped.

**Dolphin** — SingleThread with persistence, graph, and bridges. Long-lived, persistent state. Warm/page lifecycle transitions. Bridges to other arks or external systems.

**Whale** — All four layers including Judgment. Autonomous, disconnected operation. Classifies, reasons about uncertain results via a model, produces high-confidence outputs.

---

## Memory Layer

### Encoder

You provide the encoder. qBara calls `encode(text) -> Vec<f32>`. Typical implementations wrap ONNX models (via `ort`), sentence-transformers, or API calls.

```rust
impl Encoder for MyEncoder {
    fn encode(&self, text: &str) -> Result<Vec<f32>, EncoderError> { ... }
    fn dimensions(&self) -> usize { 384 }
    fn encoder_id(&self) -> &str { "my-encoder-v1" }
    fn weights_hash(&self) -> [u8; 32] { ... }
}
```

### Persistence Backends

**HashMapBackend** — In-memory. Fast, ephemeral. No feature flag needed.

**SqliteBackend** — Dual-tier (hot in-memory + warm on disk). Requires `persistence` feature. Supports encrypted warm tier via `encryption` feature.

You can implement `PersistenceBackend` for your own storage.

### Graph Engine

**PetgraphEngine** — In-memory directed graph. Supports weighted edges, shortest path, serialization.

You can implement `GraphEngine` for your own graph backend.

---

## Seeds

Seeds are pre-built SQLite files containing embeddings, indexed data, graph structure, and blobs. An ark loads a seed as its warm tier and classifies incoming data against it.

```rust
use qbara::seed::SeedForge;

// Build a seed
let mut forge = SeedForge::new(3, "my-encoder-v1", [0u8; 32]);
forge.add_embedding("pattern-1", &[0.1, 0.2, 0.3]);
forge.add_embedding_with_ttl("volatile-1", &[0.4, 0.5, 0.6], expires_at);
forge.add_indexed("pattern-1", &[("category", "threat")]);
forge.add_indexed_temporal("fact-1", &[("status", "active")], valid_from, valid_to, "source-1");
forge.add_wasm_module("classify", wasm_bytecode);
forge.bundle_encoder(onnx_bytes, EncoderFormat::Onnx);
forge.add_capability(Capability::NetworkRead);
forge.set_capabilities(vec![Capability::NetworkRead, Capability::StoreWrite]);
forge.save("/path/to/seed.qbara", None)?;

// Inspect before saving
let info = forge.info();
// SeedInfo { embeddings: 2, indexed: 1, temporal_count: 1,
//   wasm_module_count: 1, has_encoder: true, capabilities: [NetworkRead, StoreWrite] }
```

Requires `persistence` or `encryption` feature.

### Seed Build Kits

The marketplace distributes seed build kits, not pre-built seeds. A kit contains the embeddings, data, and processor modules but no deployer signature. `SeedForge` builds a seed from a kit, imprinting the deployer's identity at build time.

Trust models: unsigned (local dev), creator-signed (kit author only), dual-signed (creator + deployer). Configure `TrustPolicy` on the builder to control which seeds the runtime accepts.

---

## Judgment Layer

For uncertain classifications. When `ctx.classify()` returns `Uncertain`, the Judgment layer can escalate to a model (your `JudgmentModel` implementation) for a higher-confidence verdict.

```rust
builder.judgment(|j| {
    j.model(my_model_config);
    j.confidence_threshold(0.85);
    j.classifier(|event: &MyEvent| {
        // Return Some((classification, context)) to escalate
        // Return None to skip judgment
        None
    });
    j.verdict_mapper(|verdict: Verdict, event: &MyEvent| {
        // Map the model's verdict back to your event type
        event.clone()
    });
});
```

### OOD Detection (Chain 13)

Set `nearest_distance` on `JudgmentContext` in your classifier closure. Configure `JudgmentValidation` with `max_embedding_distance`. If the input is too far from any training data, the verdict is rejected and the fallback policy applies.

---

## Feature Flags

```toml
[dependencies]
qbara = { path = "../qbaradeploy" }

# Enable what you need:
# qbara = { path = "../qbaradeploy", features = ["persistence"] }
```

| Flag | What It Enables |
|------|----------------|
| `persistence` | SqliteBackend, SeedForge, seed verification |
| `encryption` | Encrypted warm tier (SQLCipher) |
| `async` | `process_async()`, `Subscription::into_stream()` |
| `native-processors` | Native closure processors (WASM sandboxed is the default) |
| `no-signing` | Disables signing (signing is ON by default) |
| `untrusted-dev` | Disables capability enforcement (development only; never for production) |
| `unlimited-fuel` | Allows `max_cpu_fuel=0` on Contract (unlimited execution) |
| `bridge-unix` | Unix domain socket bridge transport |
| `bridge-quic` | QUIC bridge transport |
| `metrics` | MetricsExporter trait |
| `metrics-prometheus` | Prometheus metrics sink |
| `policy` | PolicyBus ACL wrapper |
| `wasm` | WASM processor modules |
| `tracing` | Structured logging via `tracing` crate |

Default features: `signing`. Signing is on by default; use `no-signing` to opt out. Core functionality (HashMapBackend, PetgraphEngine, all execution models, Judgment, WASM processors) works with default feature flags.

---

## Error Handling

All fallible operations return `Result`. The `ErrorConfig` on the builder lets you define policies per error category:

```rust
builder.errors(|e| {
    e.on_processor_error(ErrorPolicy::Log);
    e.on_storage_error(ErrorPolicy::Kill);
    e.default(ErrorPolicy::Ignore);
});
```

Policies: `Ignore`, `Log`, `Kill`, `Restart`, `Custom(fn)`.

---

## Deployment Models

qBara doesn't enforce how you deploy arks. It runs wherever Rust runs. But different deployment contexts have different isolation needs.

| Context | Sandbox | Performance | When to Use |
|---|---|---|---|
| Your own binary | None (trusted code) | 100% native | You wrote the processors, you trust them |
| Embedded in a host program | WASM (`wasm` feature) | ~70-80% native | Third-party processor code running inside your process |
| Multi-tenant compute service | Firecracker microVM | 100% native | Running untrusted jobs on shared hardware |

**Firecracker microVMs** (https://firecracker-microvm.github.io/) are the recommended approach when you need native closure performance with untrusted code isolation. Each microVM boots in ~125ms, gets its own kernel, and cannot see other VMs or the host. The ark runs inside the microVM at full native speed. The bridge communicates results through a virtio socket to the host. The contract's TTL and resource ceilings are enforced at both the ark level and the hypervisor level.

This is relevant for: compute-as-a-service platforms, multi-tenant SaaS where customers provide custom processors, batch processing pipelines that accept external job definitions, or any deployment where the processor code isn't written by the deployer.

For single-tenant deployments where you control all the code, native closures with `features = ["native-processors"]` are simpler and have zero overhead. WASM and Firecracker solve the trust problem; if there's no trust problem, you don't need them.

---

## Telemetry

Two telemetry traits, both optional:

- **OperationalTelemetry** — infrastructure metrics: event counts, drops, latency, store size, bridge health
- **DataTelemetry** — domain metrics: classification results, judgment usage, cache hits

Implement the traits, pass to the builder:

```rust
builder.telemetry(|t| {
    t.operational(my_ops_telemetry);
    t.data(my_data_telemetry);
});
```

---

## Quick Start

Minimal ark that echoes events. This example uses a native closure processor, so it requires `features = ["native-processors"]` (or `features = ["untrusted-dev"]` for local development).

```rust
use qbara::*;
use qbara::contract::IdlePolicy;

#[derive(Clone, Debug)]
struct Msg {
    topic: &'static str,
    text: String,
}

impl Event for Msg {
    fn topic(&self) -> &'static str { self.topic }
}

fn main() {
    let ark = QBaraBuilder::<Msg>::new()
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("input.*", |event, _ctx| {
            Ok(vec![Msg {
                topic: "output.echo",
                text: format!("echo: {}", event.text),
            }])
        })
        .build()
        .expect("build");

    let result = ark.process(Msg {
        topic: "input.message",
        text: "hello".into(),
    }).expect("process");

    for event in result.events {
        println!("{}: {}", event.topic, event.text);
    }
}
```

Output: `output.echo: echo: hello`
