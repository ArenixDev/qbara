# qBara

**An intelligence distribution substrate for Rust. Open source. Embeddable. Severable.**

qBara is a Rust library for building intelligent agents — *arks* — that combine a typed event bus, semantic memory, deterministic classification, and LLM-backed judgment into a single composable runtime. It is not a framework apps are built on top of; it is a substrate other systems embed inside themselves to gain decision capability without giving up control over their data path, their hardware, or their deployment shape.

Library, not server. No daemon. No global state. No background threads unless opted in. Bus instances are cheap to create and destroy.

> **Core thesis: the LLM is the translator, not the brain.**
> Production AI systems still mostly assume every decision routes through a frontier model. qBara assumes the opposite: deterministic tiers handle the work, and the model is invoked only when the deterministic answer isn't confident. Done this way, a small local model becomes sufficient for the judgment tier, costs collapse, decision traces become first-class data, and the system stops needing a network round-trip per inference.

## At a glance

```rust
use qbara::contract::{Contract, IdlePolicy};
use qbara::{Event, ExecutionModel, Priority, QBaraBuilder};

#[derive(Clone, Debug)]
struct Tx {
    topic: &'static str,
    amount_cents: u64,
}

impl Event for Tx {
    fn topic(&self) -> &'static str { self.topic }
    fn priority(&self) -> Priority { Priority::Normal }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut builder = QBaraBuilder::<Tx>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("tx.received", |tx, _ctx| {
            let next = if tx.amount_cents > 100_000 {
                "tx.review"
            } else {
                "tx.approved"
            };
            Ok(vec![Tx { topic: next, amount_cents: tx.amount_cents }])
        });

    let ark = builder.build()?;

    for amount in [4_500_u64, 250_000, 38_000, 999_999] {
        let result = ark.process(Tx { topic: "tx.received", amount_cents: amount })?;
        for emitted in &result.events {
            println!("{:>6}c -> {}", emitted.amount_cents, emitted.topic);
        }
    }
    Ok(())
}
```

Output:

```
  4500c -> tx.approved
250000c -> tx.review
 38000c -> tx.approved
999999c -> tx.review
```

The example shows the Signal pillar in isolation: a typed event with a routing processor running inline, returning classified outputs in a `ProcessResult`. Adding Memory (vector + graph), Analysis (the Confident / Uncertain / Unknown cascade), and Judgment (LLM fallback) extends the same builder. See `examples/quickstart.rs` for the runnable version.

## Installation

```toml
[dependencies]
qbara = "0.3"
```

The default build carries a small mandatory core: `crossbeam` (channels), `petgraph` (graph engine), `serde`/`serde_json` (seed and envelope metadata), and `uuid` (event identity). Everything else is behind a feature flag.

| Feature | Adds |
|---|---|
| `async` | `tokio::Stream`-based subscriptions |
| `persistence` | SQLite-backed memory (`rusqlite`) |
| `encryption` | Sealed seeds and stored-data encryption |
| `bridge-unix` | Unix domain socket transport |
| `bridge-quic` | QUIC transport (`quinn`) |
| `signing` | Ed25519 signed envelopes |
| `policy` | ACL wrapper around the bus |
| `metrics` | `MetricsExporter` trait |
| `metrics-prometheus` | Prometheus exporter |
| `tracing` | Structured logging via `tracing` |
| `wasm` | WASM processor runtime (`wasmtime`) |

Two flags exist for advanced/testing use and should never appear in production: `untrusted-dev` disables WASM capability enforcement; `unlimited-fuel` removes the WASM instruction limit. Both require an explicit opt-in.

## Architecture — the four pillars

**Signal.** Typed in-process event bus on `crossbeam` channels. Broadcast and consumer-group delivery, configurable backpressure, optional Ed25519 signing, pluggable bridges for inter-process or inter-host transport. Zero-copy in-process; serialization only at trust boundaries.

**Memory.** Vector + graph storage. Embeddings, nearest-neighbor retrieval, graph nodes, indexed facts, temporal indices. SQLite-backed via `rusqlite` when persistent; in-process when ephemeral. Populated at birth from a *seed* — a signed, content-addressed snapshot of prior knowledge.

**Analysis.** Three-state classification cascade: `Confident` (similarity above threshold), `Uncertain` (near-match below threshold), `Unknown` (no match). Confident results flow through with no model involvement. Most cases close deterministically; the model stays out of the hot path.

**Judgment.** Trait-fronted LLM integration. The `JudgmentModel` trait is the swappable seam, not the model choice; the crate ships the trait, the escalation machinery, and the fallback policy. You bring the model client. The seam has been validated in consumer integrations against HTTP-mediated models (Ollama) and inline GGUF (Candle, CPU and CUDA).

## Distinctive design choices

- **Severable.** Zero knowledge of any consumer's domain. Generic over user-provided event types. The host owns I/O; the ark owns transforms and decisions.
- **Ephemeral-first.** Per-session, per-request, per-agent arks are the default shape. No singleton, no registry, no init ceremony.
- **Archetypes, not tiers.** Amoeba (no memory, per-request), Minnow (light, ephemeral memory), Dolphin (persistent, networked), Whale (autonomous, fully on-device including local LLM). Same primitives, different deployment shapes.
- **Decision traces as first-class events.** Every classify / escalate / verdict step is a typed, signable event on the bus. Audit, replay, and observability are byproducts of the architecture, not bolt-ons.
- **WASM-default processors** (target shape). Capability manifests, fuel metering, per-processor sandboxing. Native closures behind a feature flag for trusted deployments.
- **Three-tier confidentiality.** Sealed seeds (software crypto), attested release (TEE handshake), hardware-rooted identity. Chain of custody extends to the ark boundary, not just the filesystem.
- **Cheap construction, optional pooling.** Building an ark is fast enough to do per-request with zero config. For high-throughput deployments, `QBaraPool` pre-warms arks for reuse instead of constructing per event.

## What it's for

- **Decision substrates inside enterprise software.** A logistics TMS overlay, a healthcare triage layer, a trading order-routing brain — anywhere the work is "classify this incoming thing against precedent and decide what to do with it." The ark lives inside the host application; the host owns the I/O.
- **Edge, embedded, and air-gapped deployments.** Field stations, vehicles, regulated sites with no internet. The Whale archetype runs the full cascade — including a local language model — on commodity hardware.
- **Per-tenant decision isolation.** SaaS products can run an ark per customer. Their data, their model state, their decision history — isolated by construction.
- **Decision-trace systems-of-record.** Precedent, exceptions, approvals, the *why* behind decisions, captured as typed signed events at the moment of decision rather than reconstructed via post-hoc ETL.
- **Per-request screening at LLM-adjacent latency.** Prompt-injection defense, content moderation, fraud screening, bot detection. Each request gets an Amoeba born with a seed of known-good/known-bad patterns, classifies in microseconds, dies.
- **Agent session memory.** Each agent session gets a Minnow with the entity graph and embeddings; the LLM is invoked only when Analysis returns `Uncertain`. Session ends, Minnow dies, no residue.
- **Hallucination detection alongside an LLM.** Validate factual claims against a graph + vector store deterministically, no second-model call.
- **Replacement for small ML microservices.** A classifier, embedder, reranker, or tagger embedded in the calling service instead of running as its own HTTP-fronted Python deployment.

## What it's not

- **Not a model trainer.** Bring your own embeddings and your own LLM. The trait surfaces are stable; the model choices are yours.
- **Not a vector database.** The vector layer is a deliberately small ark-local index. For petabyte-scale retrieval, hand off to a real vector DB and use qBara as the decision layer above it.
- **Not a workflow engine.** No DAG language, no scheduler. Processors are functions that respond to events; orchestration is what you build with them.
- **Not opinionated about networks.** The bridge trait is bytes-in / bytes-out. The consumer brings the transport (QUIC, gRPC, Unix sockets, anything else).
- **Not a SaaS.** qBara has no hosted offering. The substrate is the substrate.

## Status

`v0.3.x`. Working code, comprehensive test suite, no known regressions on `cargo test --all-features`. Spec is mature: ~5,500 lines of architecture across 13 documents, 19 numbered decision chains, 10 resolved architectural decisions covering WASM defaults, capability enforcement, signing posture, seed distribution, and trust hierarchy. Real-data validation against MiniLM-embedded conversational data (Tier 2 cascade in ~45ms across thousands of embeddings).

The API surface is approaching stability but is not yet 1.0. Breaking changes will be called out in the changelog.

## Project structure

```
qbara/
├── src/                Core library
├── tests/              Mode 1/2/3 verification per the testing constitution
├── examples/           Runnable examples (quickstart.rs, query_seed.rs)
└── docs/architecture/  The architecture specification
```

## Documentation

The full specification lives in `docs/architecture/`: thirteen documents covering the crate architecture, the ark spectrum, the framework, the SDK surface, the runtime, and governance, plus a constitution of non-negotiable articles, an edge-case catalog, and a glossary. The spec was developed with Forge, a discussion-first architecture methodology. Its most distinctive artifact is `decision_chains.md`, which traces the reasoning behind every non-obvious design decision, including what goes wrong without it. The test suite follows the same discipline: positive, negative, and adversarial modes, documented in `tests/docs/`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). All contributions are governed by the [qBara Individual CLA](CLA.md), automated via the [CLA Assistant](https://cla-assistant.io) GitHub bot.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT License ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in qBara by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions, subject to the terms of [CLA.md](CLA.md).

## Trademark

"qBara" is an unregistered trademark of Larry Diffey. Trademark filing pending. Forks and derivatives may not use the name "qBara" or confusingly similar variants to identify themselves; use of the name to identify the upstream project is permitted and encouraged.

---

*qBara is designed to be the infrastructure tier that becomes table-stakes — not the product tier that gets defended. The interesting work in AI has moved out of the model layer; it lives in the architecture around the model. qBara is that architecture, in a single small Rust crate, ready to embed.*
