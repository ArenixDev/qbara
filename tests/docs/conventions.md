# Testing Conventions

Implementation choices locked for consistency across the test suite.

## Language

- **Framework:** Built-in `#[test]` and `#[cfg(test)]`. No external test framework.
- **Assertions:** `assert!`, `assert_eq!`, `assert_ne!`, `matches!`. No custom assertion macros.
- **Async tests:** `#[tokio::test]` for async feature tests only.

## File Organization

Tests are organized by verification mode, not by implementation step.

| File | Mode | What It Covers |
|------|------|----------------|
| `common.rs` | — | Shared infrastructure: TestEvent, MockEncoder, MockJudgmentModel, helpers |
| `mode1_signal.rs` | Positive | Signal kernel: broadcast, groups, backpressure, patterns, batching |
| `mode1_memory.rs` | Positive | Persistence backends (HashMap + SQLite), encoder, graph engine |
| `mode1_analysis.rs` | Positive | Three-tier cascade, composite queries, contract enforcement |
| `mode1_judgment.rs` | Positive | Escalation, confidence threshold, fallback policies, OOD detection |
| `mode1_execution.rs` | Positive | Inline, SingleThread, WorkerPool process paths |
| `mode1_lifecycle.rs` | Positive | State transitions, TTL enforcement, idle monitoring |
| `mode1_bridges.rs` | Positive | Loopback transport, signing, attestation, handshake |
| `mode1_seeds.rs` | Positive | SeedForge, verification, SharedSeed |
| `mode1_policy.rs` | Positive | Publish/subscribe authorization |
| `mode1_pool.rs` | Positive | Pool acquire/release/replenishment |
| `mode1_builder.rs` | Positive | Builder validation matrix (valid configs succeed) |
| `mode1_telemetry.rs` | Positive | Operational + data telemetry reporting |
| `mode1_v05.rs` | Positive | v0.5: baggage, TTL, store_pair, OOD, process_async |
| `mode2_boundaries.rs` | Negative | Builder rejects invalid configs, type mismatches, missing deps |
| `mode2_input.rs` | Negative | NaN vectors, empty strings, unicode edge cases, dimension mismatch |
| `mode2_contracts.rs` | Negative | Boundary values: zero limits, MAX values, zero chain depth |
| `mode3_resilience.rs` | Adversarial | Processor panics, resource exhaustion, concurrent mutation |
| `mode3_termination.rs` | Adversarial | Kill under load, drop during processing, double shutdown |
| `mode3_bridges.rs` | Adversarial | Malformed wire data, codec failures, transport failures |

## Naming

- Test functions: `snake_case` describing the behavior, not the method.
  - YES: `broadcast_delivers_to_all_matching_subscribers`
  - NO: `test_bus_deliver`
- Negative tests state the rejection: `inline_plus_idle_policy_rejected`
- Adversarial tests state the hostile condition: `processor_panic_does_not_crash_ark`

## Shared Infrastructure (common.rs)

All test files use the shared `common` module. Do not duplicate test event types, mock encoders, or helper functions across files.

| Item | Purpose |
|------|---------|
| `TestEvent` | Minimal Event impl with topic, data, priority fields |
| `MockEncoder` | Deterministic 3-dim encoder for consistent embeddings |
| `MockEncoderConfig` | EncoderConfig that builds MockEncoder |
| `HashMapPersistenceConfig` | PersistenceConfig that builds HashMapBackend |
| `petgraph_factory()` | GraphFactory for PetgraphEngine |
| `MockJudgmentModel` | JudgmentModel with configurable confidence |
| `MockJudgmentModelConfig` | Config that builds MockJudgmentModel |
| `inline_contract()` | Contract with AlwaysHot for Inline mode |

## Assertion Patterns

- **Round-trip tests:** store, load, assert equal. No intermediate operations.
- **Rejection tests:** call, assert error variant. Use `matches!` for enum matching.
- **Timing tests:** use generous timeouts (5s+). CI environments are slow. Never assert on sub-millisecond timing.
- **Concurrency tests:** use barriers or channels for synchronization, not sleep.

## TONIC Risks

| Correct | Do NOT Use | WHY NOT |
|---------|-----------|---------|
| `#[test]` | `#[rstest]`, `proptest` | Core test suite uses stdlib only; property testing is a separate concern |
| `assert_eq!` | Custom assertion crates | Stdlib assertions produce clear output; custom matchers add deps |
| `std::thread` for concurrency tests | `tokio::spawn` | Tests run without async runtime unless testing async features |
| `crossbeam::channel` for test sync | `std::sync::mpsc` | Crate already depends on crossbeam; consistency with production code |

## Terminology

| Correct | Do NOT Use |
|---------|-----------|
| Mode 1 (Positive) | "happy path", "golden path" |
| Mode 2 (Negative) | "edge cases", "error cases" |
| Mode 3 (Adversarial) | "stress tests", "chaos tests" |
| ark | instance, bus, runtime |
| processor | handler, callback, listener |
| envelope | wrapper, message, packet |
