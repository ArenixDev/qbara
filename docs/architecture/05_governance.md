# Governance: Contracts, Enforcement, Telemetry, Lifecycle

*How arks are constrained, monitored, and managed. The platform operator's perspective.*

*For what the deployer writes, see [03_sdk.md](03_sdk.md). For internal execution, see [04_runtime.md](04_runtime.md).*

---

## Contract

Every ark operates under an immutable Contract. Formed at spawn (via the builder). Never renegotiated during the ark's lifetime. The Contract is the intersection of: what the platform allows, what the deployer requests, and what the use case requires.

### Contract Schema

```rust
pub struct Contract {
    pub ark_id: Uuid,          // UUIDv7, assigned inside .build(), NOT at Contract construction

    // ── Resource ceiling ──────────────────────
    pub max_memory: u64,            // bytes
    pub max_cpu_percent: f32,       // 0.0 - 100.0
    pub max_gpu_time_ms_per_sec: u32, // ms of GPU time per second
    pub max_store_size: u64,        // bytes (hot tier only; runtime write budget)
    pub max_seed_size: Option<u64>,  // bytes (warm tier; .build() rejects oversized seeds; None = no limit)
    pub max_graph_nodes: usize,
    pub max_graph_edges: usize,
    pub max_cpu_fuel: Option<u64>,  // WASM instruction limit per processor invocation;
                                     // None = default (reasonable non-zero);
                                     // Some(0) requires `features = ["unlimited-fuel"]`

    // ── Lifecycle ─────────────────────────────
    pub ttl: Ttl,
    pub idle_policy: IdlePolicy,
    pub wake_triggers: Vec<WakeTrigger>,

    // ── Trust ─────────────────────────────────
    pub seed_signing: SigningRequirement,
    pub bridge_permissions: Vec<BridgePermission>,  // newtype: pub struct BridgePermission(pub String)
    pub escalation_targets: Vec<EscalationTarget>, // newtype: pub struct EscalationTarget(pub String)

    // ── Data sovereignty ──────────────────────
    pub data_residency: DataResidency,
    pub exfil_policy: ExfilPolicy,
    pub storage_encryption: StorageEncryption,
}

pub enum StorageEncryption {
    /// No encryption. Paged state is plaintext SQLite. Survives process crashes.
    /// Default for non-sensitive workloads.
    None,
    /// Ark generates a random AES-256 key at birth via OS CSPRNG (32 bytes).
    /// Key lives in memory only. Not on ProcessorContext. Not on any API.
    /// Not emittable through bridges, telemetry, or any output path.
    /// Warm-tier file and paged state encrypted via SQLCipher.
    /// On ark death: key evaporates. Paged file is permanently unreadable.
    /// On process crash: key is gone. Paged state is unrecoverable.
    /// No key management, no key rotation, no key escrow, no HSM.
    /// The key exists inside one process for the duration of one ark's life.
    ///
    /// **Key isolation:** The key passes through Rust only momentarily (to
    /// SQLCipher via PRAGMA) and is immediately zeroed (zeroize crate). After
    /// that, the key lives only in SQLCipher's C heap internals, not in
    /// Rust-accessible memory. No qBara API surface (ProcessorContext,
    /// ControlHandle, telemetry, bridges, BusStats, error types) can reach it.
    ///
    /// **Supply chain threat model:** A compromised deployer dependency using
    /// unsafe code to scan C heap memory could theoretically extract the key.
    /// This is the same vector that threatens all in-process data (events,
    /// seeds, graph). Defense for v1: deployer code is trusted. Full closure
    /// requires WASM sandboxing for deployer closures (runtime isolation) or
    /// TEE (hardware memory encryption). Both are post-v1.
    Ephemeral,
}

pub enum Ttl {
    Duration {
        limit: Duration,
        mode: TtlMode,
    },
    Manual,         // lives until deployer calls control_handle().kill() or shutdown()
    Permanent,      // lives until explicitly killed or Contract breach
}

pub enum TtlMode {
    /// Dead by the deadline, guaranteed. Starts graceful shutdown early enough
    /// to complete by the limit. If drain can't finish in time, remaining work
    /// is abandoned to meet the deadline. The compliance answer.
    HardDeadline,
    /// Graceful shutdown STARTS at the deadline. Ark may live past the
    /// limit while draining queue, flushing persistence, closing bridges.
    /// Guarantees no data loss, but no timing guarantee. The data integrity answer.
    SoftDeadline,
}

pub enum IdlePolicy {
    AlwaysHot,
    WarmAfter(Duration),      // reduce memory footprint
    PageAfter(Duration),       // serialize to disk
    KillAfter(Duration),       // terminate if idle too long
}

pub enum WakeTrigger {
    BridgeEvent,               // inbound event arrives on a bridge channel (warm arks only;
                               // paged arks tear down bridges, so BridgeEvent + PageAfter is
                               // rejected at build time)
    Schedule(String),          // cron-like expression (standard 5-field cron format).
                               // Evaluated by an internal timer thread. Cron expression parsing
                               // requires a parsing implementation at build time (e.g., `croner`
                               // crate or manual 5-field parser). The spec does not mandate a
                               // specific crate; the choice is an implementation decision. Add the
                               // chosen dependency when implementing Step 3.
                               // Spawned per ark when Schedule triggers are configured.
                               // The timer thread is lightweight (sleeps until next trigger) and
                               // does not violate Article 11 (local to process, no network).
    Manual,                    // explicit wake via control_handle().wake(). The deployer's
                               // orchestration layer decides when to wake based on its own
                               // routing logic. Covers any external protocol (MCP, HTTP, etc.)
}

pub enum SigningRequirement {
    None,                      // no verification (development)
    Ed25519(Vec<u8>),          // specific public key (verification key, not signing key)
    Custom,                    // deployer provides Arc<dyn SeedVerifier> in builder
}
```

**Wiring: Contract declares the requirement; the runtime constructs the verifier.** When the builder has no explicit `SeedVerifier`:
- `SigningRequirement::None` → `NoVerify` (always Ok)
- `SigningRequirement::Ed25519(pubkey)` → `Ed25519Verify { public_key: pubkey }`
- `SigningRequirement::Custom` without a provided `Arc<dyn SeedVerifier>` → `BuildError`

When the builder provides an explicit `Arc<dyn SeedVerifier>`, it overrides the Contract's requirement. The Contract field becomes audit metadata (what was declared), not the enforcement mechanism.

```rust_placeholder_ignore

pub enum DataResidency {
    Ephemeral,                 // :memory: only, evaporates on drop
    LocalOnly,                 // data must not leave the machine via bridges
    UpstreamDeltasOnly {        // only findings/deltas sent upstream, never raw data
        delta_topic_prefix: String, // events with this topic prefix are allowed through bridges
    },
}

pub enum ExfilPolicy {
    FindingsOnly,              // computed results only
    EmbeddingsOk,              // embeddings can leave (they're derived, not raw)
    Nothing,                   // nothing leaves the ark
}
```

### Contract Defaults

```rust
impl Contract {
    pub fn defaults() -> Self {
        Contract {
            ark_id: Uuid::nil(),  // placeholder; actual UUIDv7 assigned inside .build()
            max_memory: mb(256),
            max_cpu_percent: 50.0,
            max_gpu_time_ms_per_sec: 0,      // no GPU by default
            max_store_size: mb(100),
            max_seed_size: None,            // no limit by default
            max_graph_nodes: 10_000,
            max_graph_edges: 100_000,
            max_cpu_fuel: None,         // default reasonable non-zero limit for WASM processors
            ttl: Ttl::Manual,
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(30 * 60)),
            wake_triggers: vec![],
            seed_signing: SigningRequirement::None,  // see note below on signing scope
            bridge_permissions: vec![],
            escalation_targets: vec![],
            data_residency: DataResidency::Ephemeral,
            exfil_policy: ExfilPolicy::FindingsOnly,
            storage_encryption: StorageEncryption::None,
        }
    }

    pub fn ephemeral(memory: u64, ttl: Duration) -> Self {
        Contract {
            max_memory: memory,
            ttl: Ttl::Duration { limit: ttl, mode: TtlMode::HardDeadline },
            data_residency: DataResidency::Ephemeral,
            ..Self::defaults()
        }
    }
}
```

**Signing scope note:** `seed_signing` defaults to `None`. The "signing on by default" philosophy (D7, Chain 15) applies to the feature flag: ed25519 is always compiled in, and the `#[cfg(not(feature = "no-signing"))]` gate ensures the signing API exists unless explicitly disabled. Seed signing is a separate Contract-level decision. Deployers who want signed seeds set `seed_signing` explicitly (e.g., `SigningRequirement::Ed25519(pubkey)`). The feature flag controls whether signing code compiles; the Contract field controls whether a specific ark requires signed seeds.

---

## Enforcement

### Self-Enforceable Limits

Checked internally by the ark runtime. Near-zero overhead. Built into core.

| Limit | How checked | Enforcement |
|-------|------------|-------------|
| `max_graph_nodes` | `graph.node_count()` on insert | Reject insert, trigger ErrorPolicy |
| `max_graph_edges` | `graph.edge_count()` on `add_edge()` | Reject insert, trigger ErrorPolicy |
| `max_store_size` | `persistence.size_bytes()` on write | Reject write, trigger ErrorPolicy |
| `max_seed_size` | Seed file size checked at `.build()` | `BuildError` if seed exceeds limit |
| `ttl` | Clock check on each event cycle | Initiate shutdown |
| `idle_policy` | Timer since last event processed | Transition residency state or kill |
| `max_cpu_fuel` | WASM fuel counter on each processor invocation | Trap and terminate processor execution |

### Externally-Enforceable Limits

Require an observer outside the ark. If no enforcer is configured, these limits are stored in the Contract and reported via operational telemetry (if enabled) but not enforced at runtime; breach detection requires an external monitor.

| Limit | Why external | Enforcement |
|-------|-------------|-------------|
| `max_memory` | Process-level measurement requires OS-level observation or custom allocator | External monitor kills ark |
| `max_cpu_percent` | CPU scheduling is OS-managed | External monitor throttles or kills |
| `max_gpu_time_ms_per_sec` | GPU profiling requires vendor-specific APIs | External monitor throttles or revokes GPU allocation |

### ContractEnforcer Trait

**TONIC: ContractEnforcer is a deployer-side convenience trait, not an ark integration point.** The trait is NOT wired into QBaraBuilder or the runtime. The ark cannot detect externally-enforceable limit breaches (memory, CPU, GPU); detection requires an external monitor. The deployer's monitor reads OperationalTelemetry, compares against Contract limits, and acts via ControlHandle. ContractEnforcer provides a consistent interface pattern for deployers building such monitors.

```rust
/// Deployer-side trait for external monitoring. Not configured on the builder.
/// Not called by the ark. The deployer instantiates and runs this externally.
pub trait ContractEnforcer: Send + Sync {
    /// Called by the deployer's external monitor when a limit is breached.
    /// The implementation typically calls control_handle.kill() or .pause().
    fn on_breach(&self, ark_id: Uuid, breach: ContractBreach);
}

pub enum ContractBreach {
    MemoryExceeded { usage: u64, limit: u64 },
    CpuExceeded { usage: f32, limit: f32 },
    GpuExceeded { usage_ms: u32, limit_ms: u32 },
}
```

The ark exposes a handle for external enforcers and lifecycle control:

```rust
let handle = ark.control_handle();

// Enforcement
handle.kill();
handle.pause();
handle.resume();

// Wake (for paged arks)
handle.wake();  // triggers PAGED → ACTIVE transition

// Inspection
handle.state();  // returns LifecycleState: Ready, Active, Paused, Warm, Paged, ShuttingDown, Dead
```

The `wake()` method corresponds to `WakeTrigger::Manual` in the Contract. For `BridgeEvent` triggers, the runtime wakes the ark automatically when an inbound event arrives on the bridge channel (warm arks only; paged arks have no active bridges). For `Schedule` triggers, the runtime uses an internal timer. `Manual` is for external orchestrators that decide when to wake based on their own routing logic; this covers any external protocol (MCP, HTTP, gRPC, etc.).

### Data Sovereignty Enforcement

`DataResidency` is enforced at build time. `ExfilPolicy` is partially enforced (Nothing blocks bridges at build time) but primarily declarative (FindingsOnly and EmbeddingsOk cannot be enforced at the event level). Enforcement points:

| Policy | Checked at | Enforcement |
|--------|-----------|-------------|
| `DataResidency::Ephemeral` | Ark startup | Warm tier must be `:memory:`, not file-backed. If builder configures `WarmConfig::file()` with Ephemeral residency, `.build()` returns error. |
| `DataResidency::LocalOnly` | Build time | `.build()` rejects if any bridge is configured. LocalOnly arks cannot have bridges. |
| `DataResidency::UpstreamDeltasOnly` | Bridge send | Bridge transmits only events whose topic matches a "deltas" pattern (configurable). Raw data events are filtered out. |
| `ExfilPolicy::FindingsOnly` | Memory query boundary | Memory layer refuses to export blob facets via any bridge-adjacent query or external API. The deployer's Processors must not copy raw blob data into result events; qBara cannot enforce this at the event level because it cannot inspect T (Article 10). |
| `ExfilPolicy::EmbeddingsOk` | Memory query boundary | Memory layer allows embedding export but refuses blob export. Same deployer-responsibility caveat as FindingsOnly for event payloads. |
| `ExfilPolicy::Nothing` | Bridge configuration | Bridge cannot be configured at all. `.bridge()` in builder returns error if ExfilPolicy is Nothing. |

**Enforcement scope:** DataResidency checks (Ephemeral, LocalOnly) are structural and enforced at build time. These cannot be bypassed.

ExfilPolicy (FindingsOnly, EmbeddingsOk, Nothing) is **declarative metadata for audit and deployer-side validation.** qBara does not enforce ExfilPolicy at the event level because it cannot inspect the deployer's event type T (Article 10). Well-designed Processors put only computed results in result events. The ExfilPolicy field exists so that deployers, auditors, and external compliance tools can verify that an ark's declared policy matches its Processor implementations. It is not a runtime enforcement surface.

**Event-level enforcement is the deployer's responsibility.** qBara has no domain awareness (Article 10); it cannot inspect the fields of the deployer's event type T to determine which are "findings" and which are "raw data." Well-designed Processors put only computed results in their output events. The ExfilPolicy governs what Memory will export, not what Processors produce. A poorly-designed Processor that copies raw blob data into result events bypasses ExfilPolicy at the event level. This is a deployer design concern documented here for clarity, not an architectural gap.

**Memory enforcement and ephemeral isolation:** `max_memory` is externally-enforceable (see above). For Amoebas that live milliseconds, an external enforcer may not react in time. This is acknowledged: memory enforcement for sub-second arks is best-effort. The ephemeral isolation security claim ("data residue is architecturally impossible") relies on `:memory:` SQLite evaporating on drop, not on memory ceiling enforcement. The ceiling prevents resource abuse; the `:memory:` backend prevents data residue. These are separate concerns.

---

## Telemetry

Opt-in capability. Two independent pipes. Feature-flagged.

### Operational Telemetry

Infrastructure metrics. Consumed by enforcers, monitoring, ops dashboards.

```rust
pub trait OperationalTelemetry: Send + Sync {
    /// Fires once per event accepted into the ark's processing queue,
    /// regardless of execution model. Specifically:
    /// - Inline: at the start of `process(event)` after interceptors.
    /// - SingleThread / WorkerPool: in `Publisher::publish()` when the
    ///   inbound channel accepts the event (PublishResult::Enqueued).
    ///   NOT fired when publish returns Dropped under backpressure.
    /// - Bridge inbound: in the spawned recv thread after successful
    ///   codec decode and channel delivery.
    /// Does NOT fire for chain-published events (ctx.publish from
    /// inside a processor) or for bus broadcast fan-out — those are
    /// internal multipliers, not external arrivals. (Boundary
    /// semantics settled during the v0.3.1 telemetry audit.)
    fn report_event_count(&self, topic: &str, count: u64);
    fn report_event_dropped(&self, topic: &str, count: u64);
    fn report_memory_usage(&self, bytes: u64);
    fn report_store_size(&self, bytes: u64);
    fn report_graph_nodes(&self, count: usize);
    /// query_type values distinguish analysis tiers for performance debugging:
    /// "lookup" (Tier 1 exact indexed), "classify" (Tier 2 embedding similarity),
    /// "similar", "related", "semantic_walk", "enriched" (composite queries),
    /// "encode" (encoder invocation), "judgment" (model inference).
    fn report_query_latency(&self, query_type: &str, duration: Duration);
    fn report_bridge_sent(&self, bridge: &str, count: u64);
    fn report_bridge_failed(&self, bridge: &str, count: u64);
    /// Reports when a WASM processor attempts an ungrantable capability.
    /// No separate logging stream; denied attempts flow through the existing
    /// operational telemetry pipe.
    fn report_capability_denied(&self, processor: &str, capability: &str);
}
```

Configured in builder:

```rust
.telemetry(|t| t
    .operational(PrometheusExporter::new(9090))
    .operational_cadence(Duration::from_secs(10))  // sampling interval
)
```

### Data Telemetry

Domain results and findings. Consumed by the deployer's data pipeline. Distinct from bridge output (telemetry is metadata about what the ark produced; bridge output is the production itself).

```rust
pub trait DataTelemetry: Send + Sync {
    fn report_result(&self, topic: &str, result_summary: &str);
    fn report_judgment_used(&self, query_type: &str, was_needed: bool);
    fn report_classification(&self, label: &str, confidence: f32, judgment: bool);
}
```

Configured in builder:

```rust
.telemetry(|t| t
    .data(MyDataTelemetry::new())
)
```

### No Telemetry (Default)

If neither pipe is configured, no telemetry overhead. No background sampling. No metric collection. The feature flag isn't even compiled in unless requested.

---

## Ark Lifecycle

### State Machine

```
                    ┌──────────┐
         build()    │          │
        ───────────▶│  READY   │
                    │          │
                    └────┬─────┘
                         │ run() / spawn() / first publish()
                         ▼
                    ┌──────────┐
                    │          │◄──── wake trigger
                    │  ACTIVE  │◄──── resume()
                    │          │◄──── next event (from WARM)
                    └──┬───┬───┘
                       │   │   │
                       │   │   │ idle timeout (WarmAfter)
                       │   │   ▼
                       │   │  ┌──────────┐
                       │   │  │          │
                       │   │  │   WARM   │
                       │   │  │          │
                       │   │  └──────────┘
                       │   │
                       │   │        ┌──────────┐
                       │   │        │          │
                       │   └──────▶ │  PAUSED  │
                       │   pause()  │          │
                       │            └──────────┘
                       │
                       │ idle timeout (PageAfter)
                    ┌──┴───────┐    ┌──────────┐
    contract breach │          │    │          │
    or kill signal  │ SHUTDOWN │◄───│  PAGED   │
                    │          │    │ (on disk) │
                    └────┬─────┘    └──────────┘
                         │
                         ▼
                    ┌──────────┐
                    │          │
                    │   DEAD   │
                    │          │
                    └──────────┘
```

### Residency Transitions (Persistent Arks)

| Transition | Trigger | What happens |
|------------|---------|-------------|
| ACTIVE → WARM | `idle_policy: WarmAfter(duration)` | Hot-tier entities flushed to warm tier (SQLite row copy), hot tier emptied. Graph serialized to disk (read-only reference kept). Bus stays alive. Requires writable warm tier. |
| WARM → ACTIVE | Next event arrives on inbound channel | Graph reloaded from serialized file. Hot tier re-enabled. Entities promote from warm as accessed. |
| ACTIVE → PAGED | `idle_policy: PageAfter(duration)` | Queue drained. Hot-tier entities flushed to warm tier. Graph serialized to warm-tier file. Bus torn down. All connections closed. Requires `WarmConfig::file()`. |
| PAGED → ACTIVE | Wake trigger fires | Warm-tier file reopened. Graph deserialized. Hot tier re-created empty. Bus recreated. Ark ready to process events. |
| ACTIVE → DEAD | TTL expired, Contract breach, explicit kill | Shutdown sequence: drain events, flush persistence, close bridges, drop all state. |
| WARM → DEAD | TTL expired while warm | Graceful or hard shutdown per TtlMode. |
| PAGED → DEAD | TTL expired while paged | Delete serialized state from disk. |

### Restart Semantics

`ErrorPolicy::Restart` triggers a re-initialization of the ark from its seed and Contract. Semantics:

- **Triggering event:** dropped. Not replayed. The event that caused the error is lost.
- **Inbound queue:** drained and discarded. Events accumulated during restart are lost.
- **Subscriber handles:** invalidated. Existing `Subscription<T>` handles receive a disconnect error. Deployers must re-subscribe after restart.
- **ark_id:** a new UUIDv7 is minted. The restarted ark is a new identity for provenance purposes. Aggregators see it as a different ark.
- **Bridges:** closed and reopened. In-flight bridge data is lost.
- **Seed:** re-loaded and re-verified from the original path/config.
- **Contract:** same Contract, new ark_id.

Restart is a heavyweight operation. It is appropriate for persistent Dolphins that encounter recoverable storage or encoder errors. It is not appropriate for Amoebas (which should die and be replaced from the pool) or for errors that indicate a fundamental misconfiguration (which should Kill).

**Implementation:** Restart kills the ark and sets `LifecycleManager.restart_flag`. The deployer's control plane checks `control_handle().wants_restart()` and re-creates the ark from the same builder configuration. Automatic internal re-initialization (without deployer intervention) is a future enhancement; the current implementation relies on the deployer's orchestration layer to observe the restart flag and act.

### Pool Lifecycle

```
POOL
├── Pre-warmed arks (READY state, seed loaded, waiting)
│
├── acquire() → ark transitions to ACTIVE
│                deployer uses it
│
├── release() → ark state cleared
│                buffers returned to pool
│                pool spawns replacement in background
│
└── pool.shutdown() → all arks terminated
                      all buffers freed
```

---

## Trust Hierarchy: Builder, Control Plane, SeedForge

Three layers form the trust hierarchy for an ark's governance. Each layer can only restrict, never loosen, the constraints imposed by the layer above.

### qBara Builder (Root of Trust)

The builder sets the immutable Contract at ark birth. The Contract is the resource ceiling, the capability boundary, the trust policy. Nothing can exceed what the builder specified. The builder is the deployer's code; it runs once during `.build()` and produces an ark bound by its Contract.

### Control Plane (Runtime Restriction)

The control plane inherits from the builder and can only restrict, never loosen. If the builder grants 4GB memory, the control plane can throttle to 2GB but cannot raise to 8GB. If the builder grants bridge access, the control plane can revoke it but cannot add new bridge endpoints.

We provide a reference control plane implementation (`qbaracontrol`). Deployers can build their own control plane that implements the same restriction-only semantics. The control plane interacts with arks via `ControlHandle` and the telemetry pipes.

### SeedForge (Artifact Production)

SeedForge produces artifacts (seed files) that are subject to both layers above. A seed's capability manifest declares what its processors need; the control plane and Contract determine what is actually granted. A seed cannot grant itself capabilities that the builder did not provision and the control plane did not permit.

The hierarchy is strictly one-directional: Builder ← Control Plane ← SeedForge. Each layer can restrict downward; none can escalate upward.

---

## Internal Contract (Self-Governance)

Long-lived arks (Dolphins, Whales) may have internal resource management beyond the external Contract ceiling.

The external Contract says: "You have 4GB total." The internal governance decides: "Model gets 2GB, store gets 1.5GB, graph gets 256MB, bus buffers get 256MB."

This is entirely the deployer's concern. qBara provides memory tracking hooks via the `PersistenceBackend` (`size_bytes()`), `GraphEngine` (`node_count()`), and bus (`stats().per_topic.buffer_depth`). The deployer's code uses these to balance resources within the external ceiling.

qBara does not impose an internal allocation strategy. A deployer who doesn't care lets the components use whatever they need up to the external ceiling. A deployer who cares writes internal balancing logic using the exposed metrics.

---

*This document covers governance and operational concerns. For the deployer-facing API, see [03_sdk.md](03_sdk.md). For internal execution, see [04_runtime.md](04_runtime.md).*
