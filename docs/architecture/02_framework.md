# qBara Framework

*What qBara is, what it does, and how the pieces fit together. Reference, not spec.*

---

## What Are We Building?

An intelligent ark runtime. Something that makes it trivial to create a unit of computation that can receive events, understand context, make decisions, and ship results. Born with knowledge, dies without trace. Scales from a microcontroller to a datacenter. The organism, not the organs.

---

## Four Capabilities

Every ark has up to four capability layers. Each layer builds on the previous. Not every ark activates every layer.

### 1. Signal
Events in, events out. The nervous system.

The ark receives typed events, routes them to subscribers by topic, and publishes results. Broadcast (every subscriber gets every event) and work-queue (competing consumers, each event to one subscriber) delivery coexist. Backpressure is configurable per topic. This is the minimum viable ark: a routing substrate.

### 2. Memory
Store, embed, relate. The brain.

The ark persists state, stores embeddings (vector), and tracks relationships (graph). Dual-tier: hot (in-memory, working set) and warm (disk-backed, reference/seed data). Memory survives across events within the ark's lifetime. It can be pre-seeded at birth (born knowing) or accumulated during operation (learning). Memory is queryable: indexed lookups, vector similarity, graph traversal.

### 3. Analysis
Compose Signal and Memory into deterministic answers. Computed, not guessed.

The ark queries across its memory (vector similarity + graph traversal + indexed lookups) to produce exact answers. "Find neighbors of X whose embeddings are similar to Y" is Analysis. "Score this session's behavioral fingerprint against known patterns" is Analysis. The answers are deterministic: the data either matches or it doesn't. There is no probability, no confidence score, no hallucination. Analysis is the composition layer that makes Memory useful.

### 4. Judgment
Handle ambiguity when Analysis isn't sufficient. Requires a model. Probabilistic.

When the data is ambiguous, when the patterns don't clearly match, when the question requires reasoning rather than computation, the ark needs Judgment. This is the only probabilistic layer. It requires a model: either embedded within the ark (Whale) or accessed externally via escalation (Dolphin → LLM via bridge). Judgment is expensive, slow relative to Analysis, and unnecessary for the majority of tasks. The entire architecture is designed to minimize how often Judgment is needed.

---

## Which Capabilities Are Active?

| Ark class | Signal | Memory | Analysis | Judgment |
|---------------|--------|--------|----------|----------|
| **Amoeba** | Yes | Optional | Optional | No |
| **Minnow** | Yes | Yes | Yes | No |
| **Dolphin** | Yes | Yes | Yes | External (bridge → LLM) |
| **Whale** | Yes | Yes | Yes | Embedded (local model) |

The spectrum isn't about size. It's about which capabilities are active. A large Amoeba is still an Amoeba if it only routes events. A small Whale is still a Whale if it carries a model.

---

## Component Composition: Matrix, Not Stack

The four capabilities (Signal, Memory, Analysis, Judgment) are presented above as layers for pedagogical clarity. In practice, they compose as a **matrix of independently configurable components**, not a strict stack. Memory itself is three independent sub-components (Persistence, Encoder, Graph). Analysis methods have individual dependencies on those sub-components. A deployer can enable Persistence without Encoder, Graph without Persistence, or a model-calling Processor without the Judgment escalation layer.

**An implementer must use the dependency tables below, not the layer ordering above, to determine which configurations are valid.**

### Configurable Components

| Component | Builder Config | What it provides |
|-----------|---------------|-----------------|
| **Signal** | Always on | Bus, topic routing, backpressure, Processors |
| **Persistence** | `.memory(\|m\| m.persistence(...))` | Store/load blobs, embeddings, indexed fields |
| **Encoder** | `.memory(\|m\| m.encoder(...))` | Text → embedding vector |
| **Graph** | `.memory(\|m\| m.graph(...))` | Nodes, edges, traversal, serialization |
| **Analysis Config** | `.analysis(...)` | Thresholds: similarity_threshold, search_prefix, max_graph_depth |
| **Judgment** | `.judgment(...)` | Automatic escalation: classifier closure → JudgmentModel → verdict mapper |

These are independently optional within `.memory()`. Calling `.memory()` with only `.graph()` and no `.persistence()` or `.encoder()` is valid: Graph methods work; Persistence methods return `ProcessorError::MemoryNotEnabled`.

### ProcessorContext Method Dependencies

Each method checks its own dependencies at call time. Methods whose dependencies are not configured return `ProcessorError::MemoryNotEnabled` or `ProcessorError::AnalysisNotEnabled`.

| Method | Requires |
|--------|----------|
| `publish()`, `origin_id()` | Signal only |
| `store_blob()`, `store_indexed()`, `store_embedding()`, `delete()` | Persistence |
| `lookup(field, value)` | Persistence |
| `encode(text)` | Encoder |
| `classify(vector)` | Persistence + Analysis Config |
| `similar(vector, k)` | Persistence |
| `neighbors(id)`, `weighted_neighbors(id)`, `load_node_data(id)` | Graph |
| `add_node()`, `add_edge()` | Graph |
| `related(id, vector, threshold)` | Persistence + Graph |
| `semantic_walk(...)`, `enriched(id)` | Persistence + Graph |
| `encode_batch(texts)` | Encoder |
| `store_indexed_temporal(...)` | Persistence |
| `lookup_at(field, value, as_of)` | Persistence |
| `delete_node(id)` | Graph |

### Builder Validation Rules (Component-Level)

| Constraint | Reason |
|-----------|--------|
| `.analysis()` without `.memory()` | Analysis Config sets thresholds for methods that require Persistence. No Persistence, no methods to threshold. |
| `.judgment()` without `.memory()` | Judgment escalation inspects Classification results, which come from `classify()`, which requires Persistence. |

Note: a deployer who wants model inference on every event without the confidence-gate pattern should call the model directly from a Processor closure, not use the Judgment layer. The Judgment layer is specifically the "Analysis produces Uncertain → automatic escalation to model" mechanism. Putting a model in a Processor is domain logic; putting it in Judgment is runtime-managed escalation.

### Valid Configurations

| # | Signal | Persistence | Encoder | Graph | Analysis Cfg | Judgment | Example |
|---|--------|-------------|---------|-------|-------------|----------|---------|
| 1 | Yes | - | - | - | - | - | Pure event routing, fanout |
| 2 | Yes | Yes | - | - | - | - | Event storage, time-series, audit log |
| 3 | Yes | Yes | Yes | - | - | - | Storage + embed incoming data, no queries |
| 4 | Yes | Yes | - | Yes | - | - | Storage + relationship tracking, no vectors |
| 5 | Yes | - | - | Yes | - | - | Pure graph tracking, no storage |
| 6 | Yes | Yes | Yes | - | Yes | - | Tier 1+2 cascade (lookup + classify), no graph |
| 7 | Yes | Yes | Yes | Yes | Yes | - | Full Analysis: the Minnow/Dolphin sweet spot |
| 8 | Yes | Yes | Yes | Yes | Yes | Yes | Full stack with Judgment escalation |
| 9 | Yes | Yes | Yes | - | Yes | Yes | Judgment without graph (classify → escalate) |
| 10 | Yes | Yes | - | - | - | - | Model-in-Processor; store results as indexed fields |

Configuration #10 deserves special attention: an ark that calls a model from a Processor closure (not via the Judgment layer) and stores results in Persistence. This is valid and useful for model-as-a-function workloads (summarization, sentiment, translation) where every event goes to the model. The model is the deployer's domain logic, captured in the Processor; qBara provides the lifecycle, storage, and routing.

---

## Technical Components Mapped to Capabilities

### Core (what makes each capability work)

| Component | Signal | Memory | Analysis | Judgment |
|-----------|--------|--------|----------|----------|
| Event routing (crossbeam, broadcast + work-queue) | **core** | | | |
| Event trait (`Clone + Send + Sync + 'static`, topic, priority) | **core** | | | |
| Backpressure (per-topic, configurable) | **core** | | | |
| Pooled allocation (BusPool, lock-free) | **core** | | | |
| Storage engine (SQLite / rusqlite) | | **core** | | |
| Dual-tier storage (hot `:memory:` + warm disk) | | **core** | | |
| Graph engine (petgraph) | | **core** | | |
| Embeddings / encoder | | **core** | | |
| Analysis methods on ProcessorContext (classify, similar, related) | | | **core** | |
| Embedded ML model | | | | **core** |
| LLM escalation (bridge to external model) | | | | **external** |

### Governance (wraps all capabilities)

| Component | What it governs |
|-----------|----------------|
| Contract (immutable, UUID-tracked) | Resource ceiling (external) + optional internal governance. Self-enforceable limits built into core; externally-enforceable limits via deployer's enforcer. |
| Ark lifecycle (builder + QBaraPool) | Birth, death, paging across all layers |
| Signing (ed25519, SeedVerifier trait) | Seed integrity (including encoder metadata compatibility), event signing at trust boundaries |
| Residency management (hot/warm/cold/paged) | Memory footprint of persistent arks |
| Telemetry (opt-in, dual-pipe) | Data telemetry (results → domain consumer) and operational telemetry (metrics → enforcer/ops). Separate pipes, separate consumers. |

### Plumbing (connects capabilities to the outside world)

| Component | Purpose |
|-----------|---------|
| Extension traits (PersistenceBackend, BridgeTransport, OperationalTelemetry, Interceptor) | Pluggable integration points; users bring their own implementations |
| Bridges (Unix socket, QUIC, custom) | Move events and results across process/network boundaries |
| Seed files (signed SQLite) | Pre-load Memory at birth; portable, inspectable, universal tooling |

### Optimization (makes capabilities faster, decided later)

| Component | What it optimizes |
|-----------|-------------------|
| Tiered SQLite (Tier 0-3) | Memory and Analysis hot paths; strip unused SQLite features per ark class |
| qStore (purpose-built Rust engine) | Memory and Analysis hot tier; eliminate SQL parsing and C FFI overhead |
| Pre-warmed arks | Signal + Memory startup latency; arks born hot, not cold |

---

## The Principle

**Analysis before Judgment. Always.**

The architecture exists to maximize how much work is done deterministically (Analysis) and minimize how often probabilistic reasoning (Judgment) is needed. Every event should flow through Signal, get enriched by Memory, get resolved by Analysis, and only reach Judgment if Analysis produces an ambiguous result. Most events never need Judgment. The ones that do arrive pre-processed, contextualized, and with Analysis results attached, so the model (local or remote) does the minimum necessary work.

This is why qBara matters for the AI era. Not because it replaces models, but because it makes models efficient. The model is the specialist called in for the hard cases. Everything else is computed.

### Three-Tier Lookup Cascade

Within Analysis, factual resolution follows a deterministic cascade. Each tier is cheaper and more trustworthy than the next:

```
Tier 1: ctx.lookup()    — exact indexed lookup.    Nanoseconds. Zero ambiguity.
    ↓ miss
Tier 2: ctx.classify()  — embedding nearest-neighbor. Microseconds. Approximate.
    ↓ miss or Uncertain
Tier 3: Model weights    — LLM or embedded model.   Milliseconds. Probabilistic. Ungrounded.
```

**Tier 1 (exact lookup)** answers factual questions where the key is known: "capital of France," "CEO of Apple in 2020," "FDA approval status of drug X." Hash table speed. The indexed facet of Memory holds the facts.

**Tier 2 (embedding similarity)** handles natural language canonicalization and fuzzy matching: "the French Republic" → nearest-neighbor against canonical keys → "france" → Tier 1 exact lookup. Embeddings are the bridge between human language and structured data, not the knowledge store.

**Tier 3 (model)** handles genuine reasoning, synthesis, and questions where no precomputed answer exists. The model's weights are the last resort, not the first call.

**Tier 3 has no ProcessorContext API.** There is no `ctx.ask_model()`. Tier 3 is accessed via two paths: (1) the Judgment escalation mechanism (automatic, runtime-managed; the runtime escalates when Analysis produces Uncertain/Unknown), or (2) the model-in-Processor pattern (the deployer captures a model in the Processor closure and calls it directly as domain logic; see 02_framework.md § Component Composition, configuration #10). The absence of a direct model API on ProcessorContext is intentional: it enforces the principle that Analysis is attempted before Judgment.

The cascade is the concrete mechanism behind "Analysis before Judgment." A Processor can implement it explicitly: try `ctx.lookup()` first, fall through to `ctx.classify()` on miss, escalate to Judgment on Uncertain. Or a deployer can skip tiers that don't apply to their use case. The cascade is a principle, not enforced machinery.

### Embeddings as Canonicalization, Not Knowledge

Embeddings serve two roles in qBara, and the distinction matters:

**Canonicalization (Tier 2's primary role):** natural language → canonical entity ID. "French Republic," "the country France," "FR," "france" all embed to nearby vectors. Nearest-neighbor against a canonical-key index resolves them to the string `france`, which Tier 1's exact lookup uses to retrieve facts. This is what embeddings are good at: alias resolution, paraphrase handling, entity disambiguation. The embedding index for canonicalization is small (only canonical entities, not all facts) and needs fewer dimensions than a retrieval index.

**Similarity search (classification, pattern matching):** "is this input similar to known patterns?" This is the traditional use of embeddings and remains valid. `ctx.classify()` and `ctx.similar()` serve this role.

What embeddings are NOT in the three-tier model: the knowledge store. Facts live in the indexed facet (Tier 1). Embeddings bridge natural language to structured lookup (Tier 2). The model handles reasoning (Tier 3). Each layer does the job it was designed for.

---

## The Universal Pattern

Regardless of ark class, capability level, or use case, every ark follows the same lifecycle:

**Ark born with seed. Ark receives signals. Ark stores and relates (Memory). Ark computes answers (Analysis). Ark escalates ambiguity if needed (Judgment). Ark ships results. Ark dies, intelligence trickles upstream.**

Everything else is configuration: what kind of device, what kind of data, what kind of intelligence, what kind of aggregation, what kind of timing, what kind of trust.

---

## What qBara Is Not

- **Not a database.** It has storage, but it's not a database. It's a runtime that happens to remember things.
- **Not a message broker.** It has pub/sub, but it's not Kafka. It's a runtime that happens to route events.
- **Not an ML framework.** It can carry a model, but it's not PyTorch. It's a runtime that can optionally reason.
- **Not a platform.** qBara is a building block that platforms (and applications, and devices, and agents) use.

It's the organism. The bus is its nervous system. The store is its brain. The query engine is its cognition. The model (if present) is its intuition. The seed is its DNA. The contract is its biological constraints. It lives, it processes, it dies. What it learned trickles upstream to make the next generation smarter.

---

*This document is reference framing, not specification. The architecture docs (00_crate_architecture.md, 01_ark_spectrum.md) contain the technical details. This document answers "what are we building and why does it work this way" for anyone encountering qBara for the first time.*
