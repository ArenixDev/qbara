# Ark Spectrum

*From disposable micro-arks to autonomous long-mission deployments. Two independent axes: size and lifecycle. Biological metaphor: organisms scale naturally, lifespans vary, swarm behavior emerges.*

*For the conceptual framework (which capabilities each class activates), see [02_framework.md](02_framework.md).*

---

## The Spectrum

| Class | Size | Typical lifecycle | Resources | Use case |
|-------|------|------------------|-----------|----------|
| **Amoeba** | KB - low MB | Milliseconds - seconds | `:memory:` only, minimal | Per-request processing, deep pattern detection, signal filtering |
| **Minnow** | MB - tens of MB | Minutes - hours | Dual SQLite (hot/warm), moderate | Agent sessions, batch jobs, pipeline processing |
| **Dolphin** | Hundreds of MB - GB | Persistent (days - months) | Rich store, GPU access, bridges | Department intelligence layer, persistent agent memory |
| **Whale** | GB+ | Variable (ephemeral to permanent) | Embedded model, full autonomy | Disconnected environments, air-gapped, GRPO tournaments |

**These are archetypes, not tiers.** Amoeba/Minnow/Dolphin/Whale describe common capability configurations that deployers will recognize. They are shorthand for "an ark that looks roughly like this." The actual capability mix is individually toggled in the builder (see 03_sdk.md); nothing in the runtime enforces that a "Minnow" must have exactly these features. A deployer can build an ark that's half Minnow, half Dolphin; the biology is guidance, not taxonomy.

**Why biological names:** Amoebas split and die in microseconds. Minnows school (swarms). Dolphins communicate and cooperate (bridges). Whales carry ecosystems (embedded models, full autonomy). Lifespans and social behavior map intuitively. And nobody trademarks fish.

## Two-Axis Model

Size and lifecycle are **independent dimensions**. A Whale can be ephemeral (GRPO tournament round: 2GB, 5 minutes, dies). An Amoeba can be persistent (metrics collector: 100KB, runs forever). The archetypes describe common configurations, not constraints.

```
              EPHEMERAL ◄──────────────────────────► PERSISTENT
                 │                                        │
LIGHT (Amoeba)   │  per-request pattern detection               │  metrics collector
                 │  page extraction                       │  heartbeat monitor
                 │                                        │
MODERATE         │  agent session                         │  stream processor
(Minnow)         │  batch ETL job                         │  log analyzer
                 │                                        │
HEAVY            │  emergency field analysis              │  department AI layer
(Dolphin)        │                                        │  persistent intelligence server
                 │                                        │
AUTONOMOUS       │  GRPO tournament round                 │  long-mission autonomous deployment
(Whale)          │  clinical trial evaluation             │  autonomous research agent
                 │                                        │
```

The Contract specifies both dimensions independently: resource ceiling (size axis) and lifecycle policy (ephemeral/persistent/paged).

## Ark Residency (for Persistent Arks)

Persistent arks don't need to be hot when idle:

| State | Memory footprint | Resume time | Trigger |
|-------|-----------------|-------------|---------|
| **Hot** | Full (RAM) | Instant | Already running |
| **Warm** | Reduced (SQLite open, graph paged) | Milliseconds | Event arrives |
| **Cold/Paged** | Near zero (everything on disk) | Seconds | Explicit wake |
| **Dead** | Zero | N/A (spawn new) | N/A |

Platform manages transitions based on idle time, memory pressure, or policy. The ark doesn't know or care whether it was paged. It wakes with everything intact.

A machine running fifty Dolphins: three active stay hot, twelve from this morning are warm, thirty-five untouched since yesterday are paged. Total memory: three Dolphins worth, not fifty.

## Amoeba Details

The disposable micro-ark. Born, processes, dies. The simplest possible organism. Optimized for lifecycle speed: allocation, processing, and cleanup must all be fast.

- Bus + minimal subscriptions
- Single SQLite `:memory:` or qStore hot tier only
- No warm tier (no seed, or seed small enough to fit in hot)
- No bridges (local processing only)
- Pool-allocated for high-throughput scenarios (hundreds of thousands per second)
- No signing needed (never crosses a trust boundary)

## Minnow Details

The session-scoped ark. Lives for the duration of a task. Schools well (swarm patterns).

- Bus + subscriptions for pipeline stages
- Dual SQLite: hot `:memory:` + warm disk-backed seed
- Pre-seeded with domain intelligence
- May have bridges to local services
- Signed seeds for integrity
- Graceful shutdown: drain queue, flush findings, die clean
- Swarm-native: designed for thousands running in parallel (The Blizzard)

## Dolphin Details

The persistent intelligence server. Long-lived, resource-rich, communicates with others.

- Full Bus with many topics and consumers
- Rich qStore with deep graph, comprehensive embeddings
- GPU-connected for real-time embedding computation
- Exposes deterministic Analysis tools to external consumers via bridges
- Bridges to other services and arks
- Escalates to external LLM via bridge when Analysis confidence falls below threshold
- Validates LLM responses before returning results
- Pageable to disk when idle
- Works in pods: multiple Dolphins cooperating via bridges

## Whale Details

The fully autonomous ark. Carries its own ecosystem.

- Everything a Dolphin has, plus an embedded ML model
- Model is domain-specific and small (not general-purpose LLM)
- qStore handles all deterministic work; model handles genuine ambiguity
- No escalation path (or escalation unavailable; must reason independently)
- Seed includes model weights (larger seed, signed as unit)
- For disconnected, air-gapped, latency-critical, or regulatory-quarantined environments
- Can be ephemeral (GRPO tournament round) or permanent (long-mission autonomous deployment)
- Carries an ecosystem: the model, the store, the graph, the bus, all self-contained

## Swarm Patterns

Arks don't have to operate alone. Swarm patterns emerge from many arks coordinating through the persistent store:

### The Blizzard (School of Minnows)
Thousands of Minnows launched simultaneously. Each processes local data. Hierarchical aggregation. Named for enterprise-scale distributed training (e.g., one Minnow per data partition, regional aggregators, central persistent store). Minnows school naturally.

### GRPO Tournament (Pod of Whales)
Multiple Whale arks with different model variants. Each isolated. Variants compete. An external aggregation process (outside qBara) selects winners. Evolutionary model selection.

### Compute-Verify Pairs (Symbiosis)
Ark A computes. Ark B independently verifies. Output trusted only when both agree. For high-stakes decisions where independent verification is a correctness requirement. Two organisms, one outcome.

### Split-Knowledge (Binary Fission in Reverse)
Two arks with complementary seeds. Neither produces useful results alone. Must cooperate. Compromise one and you get structurally useless data.

## Contract Governs Everything

Every ark, regardless of class, operates under an immutable Contract:

```
Contract {
  ark_id: UUIDv7,
  
  // Size axis
  max_memory: "512MB",
  max_cpu_percent: 25,
  max_gpu_time_ms_per_sec: 100,
  max_store_size: "2GB",
  max_seed_size: None,
  max_graph_nodes: 100_000,
  max_graph_edges: 100_000,
  
  // Lifecycle axis
  ttl: "7d" | "manual" | "permanent",
  idle_policy: "page_after_30m" | "warm_after_5m" | "always_hot",
  wake_triggers: ["bridge_event", "schedule"],
  
  // Trust
  seed_signing: "ed25519" | "custom" | "none",
  bridge_permissions: ["internal", "local_ipc"],
  escalation_targets: ["llm:claude", "llm:local"],
  
  // Data sovereignty
  data_residency: "ephemeral" | "local_only" | "upstream_deltas_only",
  exfil_policy: "findings_only" | "embeddings_ok" | "nothing",
  storage_encryption: "none" | "ephemeral",
}
```

Formed at spawn. Never renegotiated. Platform enforces it. The Contract is the intersection of platform ceiling, deployer's request, and policy.
