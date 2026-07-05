# qBara Test Plan

*Every test maps to a constitutional article. Every spec capability has a test. Every boundary has a probe.*

---

## Status

| Mode | Planned | Implemented | Coverage |
|------|---------|-------------|----------|
| Mode 1 (Positive) | 112 | 0 | 0% |
| Mode 2 (Negative) | 42 | 0 | 0% |
| Mode 3 (Adversarial) | 26 | 0 | 0% |
| **Total** | **180** | **0** | **0%** |

---

## Mode 1: Positive Verification (Article 1)

*Make sure it does what it is supposed to.*

### 1.1 Signal Kernel — `mode1_signal.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 1 | Two subscribers on `a.*` both receive event published to `a.b` | Broadcast delivery |
| 2 | Subscriber on `a.b` (exact) receives; subscriber on `c.*` does not | Pattern specificity |
| 3 | Subscriber on `*` receives everything | Wildcard |
| 4 | Consumer group with 3 members, 9 events: each receives 3 (round-robin) | Consumer groups |
| 5 | Drop one group member, 6 more events: remaining 2 get 3 each | Group rebalancing |
| 6 | DropOldest: buffer 3, publish 5, subscriber gets events 3,4,5 | Backpressure |
| 7 | DropNewest: buffer 3, publish 5, subscriber gets events 1,2,3 | Backpressure |
| 8 | BlockProducer: buffer 2, publish 5 from thread, all 5 delivered | Backpressure |
| 9 | Overflow handler captures rejected events | Backpressure |
| 10 | publish_batch same topic: all delivered | Batching |
| 11 | publish_batch mixed topics: Err(BatchTopicMismatch) | Batching |
| 12 | Drop Subscription handle: bus stops delivering, no memory growth | Cleanup |
| 13 | Pattern `a.*` matches `a.b`, `a.b.c`; does not match `a`, `b.a` | Pattern compilation |
| 14 | Pattern `a.b` matches only `a.b` | Exact match |

### 1.2 Memory — `mode1_memory.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 15 | HashMapBackend: store_embedding, load_embedding round-trip | PersistenceBackend |
| 16 | HashMapBackend: store_blob, load_blob round-trip | PersistenceBackend |
| 17 | HashMapBackend: store_indexed, query_indexed, load_indexed round-trip | PersistenceBackend |
| 18 | HashMapBackend: nearest() returns top-k by cosine similarity | PersistenceBackend |
| 19 | HashMapBackend: nearest() with prefix filter | PersistenceBackend |
| 20 | HashMapBackend: delete() removes all facets | PersistenceBackend |
| 21 | HashMapBackend: size_bytes() non-zero after writes | PersistenceBackend |
| 22 | HashMapBackend: entity_count() accurate | PersistenceBackend |
| 23 | HashMapBackend: upsert semantics (second write overwrites) | PersistenceBackend |
| 24 | SqliteBackend: same tests as 15-23 | PersistenceBackend |
| 25 | SqliteBackend: dual-tier hot/warm | Dual-tier |
| 26 | SqliteBackend: warm fallthrough on hot miss | Dual-tier |
| 27 | SqliteBackend: promote from warm to hot on access | Dual-tier |
| 28 | Temporal indexed: store with valid_from/valid_to, lookup_at returns correct version | Temporal facet |
| 29 | Temporal indexed: as_of between versions returns correct one | Temporal facet |
| 30 | Temporal indexed: as_of before any version returns empty | Temporal facet |
| 31 | Encoder: encode() returns correct dimensions | Encoder trait |
| 32 | Encoder: encode_batch() matches individual encode() calls | Encoder trait |
| 33 | Encoder: weights_hash() consistent across calls | Encoder trait |
| 34 | GraphEngine: add_node idempotent | GraphEngine |
| 35 | GraphEngine: add_edge between existing nodes | GraphEngine |
| 36 | GraphEngine: neighbors() correct set | GraphEngine |
| 37 | GraphEngine: weighted_neighbors() correct weights | GraphEngine |
| 38 | GraphEngine: shortest_path() correct path and cost | GraphEngine |
| 39 | GraphEngine: delete_node() removes node and edges | GraphEngine |
| 40 | GraphEngine: serialize() + deserialize round-trip | GraphEngine |
| 41 | GraphEngine: node_count(), edge_count() accurate | GraphEngine |

### 1.3 Analysis — `mode1_analysis.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 42 | ctx.lookup() finds exact indexed match, returns IndexedResult | Tier 1 |
| 43 | ctx.lookup() misses, returns None | Tier 1 |
| 44 | ctx.classify() above threshold returns Confident | Tier 2 |
| 45 | ctx.classify() below threshold returns Uncertain | Tier 2 |
| 46 | ctx.classify() no matches returns Unknown | Tier 2 |
| 47 | ctx.similar() returns top-k | Similarity |
| 48 | ctx.related() returns graph neighbors above threshold | Composite |
| 49 | ctx.semantic_walk() BFS prunes below relevance, respects max_depth | Composite |
| 50 | ctx.enriched() returns entity + embedding + blob + neighbors | Composite |
| 51 | store_embedding rejected when max_store_size exceeded | Contract |
| 52 | add_node rejected when max_graph_nodes exceeded | Contract |
| 53 | add_edge rejected when max_graph_edges exceeded | Contract |

### 1.4 Judgment — `mode1_judgment.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 54 | Confident classification: judgment does not fire | Escalation |
| 55 | Uncertain: classifier detects, model.decide() called, verdict mapped | Escalation |
| 56 | Unknown: decide_unknown() called, verdict mapped | Escalation |
| 57 | Classifier returns None: event passed through unchanged | Escalation |
| 58 | Model returns above confidence threshold: verdict accepted | Threshold |
| 59 | Model returns below confidence threshold: fallback applied | Threshold |
| 60 | Fallback ReturnUncertain: original event unchanged | Fallback |
| 61 | Fallback Kill: returns JudgmentError | Fallback |
| 62 | Fallback Custom: handler called | Fallback |
| 63 | OOD: nearest_distance > max_embedding_distance triggers fallback | Chain 13 |
| 64 | OOD: nearest_distance < max_embedding_distance accepts verdict | Chain 13 |

### 1.5 Execution — `mode1_execution.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 65 | Inline: process() runs full pipeline synchronously | Inline |
| 66 | Inline: chain depth tracked, exceeds max_chain_depth dropped | Inline |
| 67 | Inline: interceptor Drop stops event | Inline |
| 68 | Inline: interceptor Transform modifies event | Inline |
| 69 | SingleThread: spawn() starts thread, publisher enqueues, subscriber receives | SingleThread |
| 70 | SingleThread: run(iterator) processes from iterator | SingleThread |
| 71 | SingleThread: shutdown drains queue and joins thread | SingleThread |
| 72 | WorkerPool(4): 4 workers process events concurrently | WorkerPool |
| 73 | WorkerPool: worker panic caught, ark survives | WorkerPool |

### 1.6 Lifecycle — `mode1_lifecycle.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 74 | Ready -> Active on first process | State machine |
| 75 | Active -> Warm on idle (WarmAfter) | Idle policy |
| 76 | Warm -> Active on next event | Wake |
| 77 | Active -> Paged on idle (PageAfter) | Idle policy |
| 78 | Active -> Dead on TTL HardDeadline | TTL |
| 79 | Active -> Dead on TTL SoftDeadline | TTL |
| 80 | ControlHandle: is_alive(), state(), kill() | ControlHandle |
| 81 | Drop joins all background threads | Cleanup |

### 1.7 Bridges — `mode1_bridges.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 82 | Loopback: send + recv round-trip | Transport |
| 83 | Loopback: bidirectional communication | Transport |
| 84 | Loopback: recv timeout | Transport |
| 85 | Bridge filter blocks non-matching events | Filter |
| 86 | Bridge outbound: processor result crosses bridge | Pipeline |
| 87 | Bridge inbound: received event injected with EventOrigin::Bridge | Pipeline |
| 88 | Attestation: local event -> Originated | Attestation |
| 89 | Attestation: bridge event + processor -> Processed | Attestation |
| 90 | Attestation: bridge event forwarded -> Forwarded | Attestation |
| 91 | MutualAuth: valid handshake, data flows | Handshake |
| 92 | MutualAuth: invalid response, ark killed | Handshake |

### 1.8 Seeds — `mode1_seeds.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 93 | SeedForge: create, add entities, save produces valid SQLite | SeedForge |
| 94 | SeedForge: save with signing key produces .sig sidecar | SeedForge |
| 95 | SeedForge: from_existing loads and allows additions | SeedForge |
| 96 | NoVerify: always passes | Verification |
| 97 | Ed25519Verify: valid signature passes | Verification |
| 98 | Ed25519Verify: tampered content fails | Verification |
| 99 | SharedSeed: multiple arks read same file | SharedSeed |

### 1.9 Policy — `mode1_policy.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 100 | publish_check allows authorized, rejects unauthorized | Policy |
| 101 | subscribe_check allows authorized topic | Policy |
| 102 | subscribe_check rejects unauthorized | Policy |
| 103 | subscriber_group_with_id respects policy | Policy |
| 104 | No policy configured: everything allowed | Policy |

### 1.10 Pool — `mode1_pool.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 105 | Pool prewarms count arks | Pool |
| 106 | acquire() returns ark, pool size decreases | Pool |
| 107 | acquire() on empty pool returns Err(PoolExhausted) | Pool |
| 108 | release() replenishes pool | Pool |

### 1.11 Telemetry — `mode1_telemetry.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 109 | report_event_count called on publish | Operational |
| 110 | report_query_latency called on classify/encode | Operational |
| 111 | report_classification called on classify | Data |
| 112 | No telemetry configured: all paths execute without error | Zero overhead |

### 1.12 v0.5 Features — `mode1_v05.rs`

Covered by existing `v05_features.rs`. 9 tests.

---

## Mode 2: Negative Verification (Article 2)

*Try to make it do things it is not supposed to.*

### 2.1 Builder Validation — `mode2_boundaries.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 1 | Inline + inbound bridge rejected | Builder |
| 2 | Inline + IdlePolicy other than AlwaysHot rejected | Builder |
| 3 | ExfilPolicy::Nothing + bridge rejected | Builder |
| 4 | DataResidency::LocalOnly + bridge rejected | Builder |
| 5 | judgment() without analysis() rejected | Builder |
| 6 | analysis() without persistence rejected | Builder |
| 7 | memory() with no sub-components rejected | Builder |
| 8 | SigningRequirement::Custom without SeedVerifier rejected | Builder |
| 9 | BridgeHandshake::MutualAuth without SigningConfig rejected | Builder |
| 10 | BridgeEvent + PageAfter rejected | Builder |
| 11 | WorkerPool(0) rejected | Builder |
| 12 | StorageEncryption::Ephemeral without persistence rejected | Builder |
| 13 | Bridge without codec rejected | Builder |
| 14 | Bridge without filter rejected | Builder |

### 2.2 Malformed Input — `mode2_input.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 15 | encode("") does not panic | Robustness |
| 16 | classify(&[]) (zero-length vector) returns Unknown, no panic | Robustness |
| 17 | store_embedding("", &vec) with empty ID handled | Robustness |
| 18 | lookup("", "") returns None, no panic | Robustness |
| 19 | store_embedding with NaN values does not panic | Robustness |
| 20 | store_embedding with Infinity does not panic | Robustness |
| 21 | classify against NaN stored vector does not return Confident | Robustness |
| 22 | Entity ID with unicode round-trips correctly | Unicode |
| 23 | Topic with emoji matches wildcard | Unicode |
| 24 | Publish event with empty topic handled consistently | Robustness |
| 25 | add_edge with nonexistent nodes returns error | Graph |
| 26 | Empty processor pattern matches nothing | Routing |

### 2.3 Contract Boundary Values — `mode2_contracts.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 27 | max_graph_nodes = 0: first add_node fails | Contract |
| 28 | max_graph_edges = 0: first add_edge fails | Contract |
| 29 | max_store_size = 0: first store fails | Contract |
| 30 | max_chain_depth = 0: all chained events dropped | Contract |
| 31 | max_chain_depth = 1: only direct output, no deeper chaining | Contract |
| 32 | process() on non-Inline ark returns error | Execution |
| 33 | publisher() on Inline ark returns error | Execution |
| 34 | TTL expired embeddings excluded from nearest() | Chain 11 |
| 35 | TTL expires_at = 0 means no expiry | Chain 11 |
| 36 | Extremely long topic string (1MB): no OOM | Robustness |
| 37 | Extremely long entity ID: store + retrieve works | Robustness |
| 38 | Dimension mismatch: cosine_similarity returns 0, no panic | Robustness |
| 39 | publish_batch with empty vec returns Enqueued | Batching |
| 40 | process() after shutdown returns error | Lifecycle |
| 41 | publisher() after shutdown returns error | Lifecycle |
| 42 | Baggage key not set: get_baggage returns None | Chain 10 |

---

## Mode 3: Adversarial Resilience (Article 3)

*Try to prevent it from doing things it is supposed to.*

### 3.1 Processor Failures — `mode3_resilience.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 1 | Processor panic in Inline: caught, ark survives | Resilience |
| 2 | Processor panic in SingleThread: caught, other events still process | Resilience |
| 3 | Processor panic in WorkerPool: worker survives, processes next event | Resilience |
| 4 | ErrorPolicy::Kill terminates ark on processor error | Error policy |
| 5 | ErrorPolicy::Ignore continues on processor error | Error policy |
| 6 | ErrorPolicy::Custom handler called with QBaraError | Error policy |
| 7 | Failing encoder handled by error policy | Resilience |
| 8 | Many subscribers (1000) all receive single publish | Scale |
| 9 | Fill HashMapBackend with 100k entries: nearest() degrades, does not crash | Scale |

### 3.2 Termination — `mode3_termination.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 10 | Kill ark under load: no deadlock | Termination |
| 11 | Drop publisher during processing: no hang | Termination |
| 12 | Double shutdown is safe (no panic) | Termination |
| 13 | Publish after shutdown returns Dropped, no panic | Termination |
| 14 | Drop ark with BlockProducer: publisher unblocks | Termination |
| 15 | kill() not blocked by slow processor | Termination |
| 16 | kill() abandons queued events | Termination |
| 17 | Rapid publish then kill: no deadlock | Termination |

### 3.3 Bridge Failures — `mode3_bridges.rs`

| # | Test | Spec Ref |
|---|------|----------|
| 18 | Malformed wire garbage does not crash recv thread | Bridge resilience |
| 19 | Codec encode failure: BridgeError, ark survives | Bridge resilience |
| 20 | Codec decode failure: event skipped, ark survives | Bridge resilience |
| 21 | Transport factory failure handled | Bridge resilience |
| 22 | Bridge filter cannot be bypassed by processor output | Bridge security |

### 3.4 Concurrent Mutation — `mode3_concurrency.rs` (future, WorkerPool)

| # | Test | Spec Ref |
|---|------|----------|
| 23 | Two workers add_node same ID: one node, no corruption | Concurrency |
| 24 | Two workers store_embedding same ID: last write wins | Concurrency |
| 25 | Worker panic during store_embedding: store state consistent | Concurrency |
| 26 | Drop ark under concurrent worker load: no deadlock | Concurrency |

---

## Decided

1. **Test files organized by verification mode, not by subsystem.** Mode 1/2/3 is the primary axis; subsystem is secondary (within mode 1, one file per subsystem). **WHY:** The three modes represent fundamentally different testing intentions. A developer writing a new feature knows to add a mode 1 test; a developer hardening a boundary knows to add a mode 2 test. Mixing them in subsystem files obscures the testing intention. **WHY NOT subsystem-first:** The old qbara test suite had `step1_inline.rs`, `step2_memory.rs`, etc. Adversarial tests were scattered across `adversarial_tests.rs`, `resilience_tests.rs`, `robustness_tests.rs` with no clear boundary between them.

2. **Existing opusval tests (amoeba, dolphin, minnow, whale, blizzard, worker_pool) remain as integration scenarios.** They test archetype configurations end-to-end. They are not replaced by the mode files; they supplement them. **WHY:** The archetype tests verify that the builder produces working arks for real deployment patterns. Mode 1 tests verify individual capabilities in isolation; archetype tests verify they compose correctly.

3. **v05_features.rs remains as a standalone file.** It crosses all three modes for the v0.5 additions. **WHY:** These features were validated together and form a cohesive unit. Splitting them across mode files would scatter the v0.5 verification story.

---

## Open Questions

1. **Benchmark tests (Section 17 of original test plan):** *Post-V1*
   Latency, throughput, and memory benchmarks are valuable but require `criterion` or similar and dedicated CI time. Not blocking for correctness.

2. **SqliteBackend warm tier demotion (LRU):** *Discovery: implementation*
   The spec mentions LRU demotion from hot to warm when hot exceeds max_size. The mechanism isn't implemented yet. Tests deferred until implementation.

3. **System integration tests (control plane + ark):** *Post-V1*
   Requires both qbaradev and qbaracontrol binaries. Separate test harness. Not in scope for crate test suite.
