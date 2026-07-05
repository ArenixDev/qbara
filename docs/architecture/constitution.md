# qBara Constitution

*Non-negotiable principles. If a design decision contradicts an article, the article wins. Articles are added through discussion and forged through validation. They are not amended casually.*

---

## Article 1: Analysis Before Judgment, Always

Every event flows through Signal, gets enriched by Memory, gets resolved by Analysis. Judgment (probabilistic, model-dependent) is the escalation path, not the default path. The architecture exists to maximize deterministic resolution and minimize how often a model is needed. Most events never need Judgment. Within Analysis, the three-tier lookup cascade (exact indexed → embedding similarity → model weights) is the preferred resolution order for factual queries. Each tier is cheaper and more trustworthy than the next.

## Article 2: Bridge Is the Output Boundary

An ark's responsibility ends at the bridge. Results go out: signed, timestamped, with provenance. What happens to those results (aggregation, reconciliation, storage, further processing) is the consumer's architecture, not qBara's.

## Article 3: No Shared Mutable State Between Arks

Each ark is self-contained: own bus, own store, own graph, own Contract. No global singletons, no shared registries, no static state that leaks mutable references across arks. Two arks in the same process cannot reach each other's mutable state through the qBara API. **One intentional exception:** `SharedSeed` provides read-only access to a single seed file across pool arks. This is shared immutable state, not mutable state; no ark can modify the shared seed.

## Article 4: Telemetry Is a Capability, Not a Requirement

Telemetry is opt-in via feature flag. When enabled, data telemetry (results, findings) and operational telemetry (CPU, memory, throughput) are separate pipes with separate consumers. Deployers include what they need, exclude what they don't. A production Amoeba might run with zero telemetry. A test Dolphin might run with everything enabled.

## Article 5: Deployer Decides Enforcement; qBara Provides Hooks

qBara does not decide who enforces Contracts. It provides self-enforcement for cheap limits (node count, store size, TTL) and exposes hooks for external enforcement of expensive limits (memory, CPU, GPU). The enforcer can be a platform control plane, another ark, a shell script, or nothing. We provide the mechanism, not the policy.

## Article 6: Seeds Carry Their Own Metadata

A seed declares what built it: encoder ID, embedding dimensions, schema version, creation timestamp, signature. The ark verifies compatibility at load. Mismatch means refuse to start, not silent corruption. Seeds are self-describing; the ark never guesses about its own knowledge base.

## Article 7: Ephemeral by Default; Persistence Is Opt-In

The default ark is ephemeral. It lives in memory, processes events, dies without trace. Persistence (SQLite drain, disk-backed warm tier, seed files) is an optional layer enabled by the deployer. No data is written to disk by the default configuration; `:memory:` SQLite evaporates on drop. OS-level memory exposure (core dumps, swap, `/proc/pid/mem`) is outside qBara's scope and requires OS-level mitigations (disable core dumps, mlock, disable swap).

## Article 8: No Serialization Opinions in Core

The core Event trait requires `Clone + Send + Sync + 'static`. No `Serialize`. No `Hash`. No serialization format is privileged. Protobuf, JSON, FlatBuffers, raw bytes, domain-specific formats: all work. Feature-gated layers add their own bounds: persistence requires `Serialize` for bridge output and seed building, bridges require `Serialize + DeserializeOwned` for `Bridge<T>`, signing requires `Serialize`. The core crate never imports a serialization library; the bounds exist only behind feature flags.

## Article 9: Trait Boundaries Are the API; Implementations Are Swappable

Every extension point is a trait: PersistenceBackend, BridgeTransport, SeedVerifier, OperationalTelemetry, Interceptor, Encoder, ContractEnforcer. Ark creation uses the builder pattern (`QBara::builder()`), not a factory trait. qBara ships reference implementations (rusqlite, ed25519, crossbeam channels). They are examples, not the only option. Deployers bring their own. The trait boundary is the contract between qBara and the ecosystem.

## Article 10: qBara Has No Domain Awareness

An ark does not know what its events contain, what its embeddings represent, what its graph models, or what domain it serves. It routes signals, stores memories, composes analysis. The domain logic lives in the deployer's code. qBara is the organism; the deployer provides the purpose. Domain semantics enter through deployer-provided closures that map domain concepts onto qBara types (topics, classifications, priorities). The runtime acts on qBara types mechanically; it cannot discover, inspect, or reason about the domain independently.

## Article 11: Local to Its Process

An ark does not discover peers, maintain connections, negotiate with remote arks, or participate in distributed protocols. It is local to its process. The bridge trait is the escape hatch: bytes out, bytes in. What's on the other end is the deployer's transport, the deployer's topology, the deployer's problem.

## Article 12: Maximum Flexibility, Minimum Opinion

qBara provides components with clean interfaces. Deployers mix and match for their environment. The biological spectrum (Amoeba to Whale) is continuous, not discrete tiers. There is no "correct" configuration. An Amoeba with no Memory is valid. An ephemeral Whale is valid. A persistent Amoeba is valid. The Contract specifies the constraints; everything within those constraints is the deployer's choice.

## Article 13: Security Boundaries Are Binary

Security mechanisms are fully operational or absent. There is no intermediate state where a deployer believes a boundary is enforced when it is not.

**(a) No placeholder cryptography.** A signing operation uses real ed25519 verification or does not exist. The `signing` feature flag gates `SigningConfig`, `BridgeConfig.signing`, and `BridgeHandshake::MutualAuth`. When the feature is off, these types do not compile. There is no "test mode" signing, no XOR stand-in, no signature field that accepts without verifying. This prevents the most dangerous class of security failure: a system that appears signed but performs no verification.

**WHY:** During v0.3 implementation, adversarial testing discovered that a placeholder XOR "signature" scheme accepted forged envelopes. Any envelope with a non-empty signing key was accepted regardless of signer identity. The placeholder created a false sense of security; deployers configuring `SigningConfig` had no indication that verification was not occurring. The only safe design: the signing API does not exist unless real cryptography backs it.

**WHY NOT configurable placeholder (e.g., `allow_placeholder: bool`):** A configuration flag that disables verification is an attack surface on the configuration itself. A compromised build script, a malicious dependency, or a supply chain attack could flip one boolean and reduce signing to theater. The `#[cfg(feature)]` gate is a compile-time guarantee that cannot be overridden at runtime.

**(b) Key material never crosses API boundaries.** Signing keys, encryption keys, and verification keys do not appear in error messages, telemetry payloads, `BusStats`, `ProcessorContext`, `ControlHandle`, or any public API return type. A key enters the system through builder configuration and is consumed internally by the module that uses it. After initial configuration, key bytes are not observable from outside the consuming module. Error types report failure categories (`SignatureInvalid`, `WeightsHashMismatch`), never key values.

**WHY:** Key material in error messages or telemetry creates an exfiltration path that bypasses all data sovereignty controls. A deployer who logs `QBaraError::Debug` output to an external aggregator would unknowingly broadcast key bytes. Defense: keys are structurally unreachable from output paths, not just "not included by convention."

**(c) Signed seeds require verification.** When `Contract.seed_signing` is `Ed25519` or `Custom`, `.build()` MUST verify the seed signature before the ark becomes operational. There is no code path that loads a signed seed without running the `SeedVerifier`. `NoVerify` combined with `SigningRequirement::Ed25519` is rejected at build time. A seed that declares itself signed but cannot be verified is a configuration error, not a graceful fallback.

**WHY:** A seed is the ark's knowledge base. If a signed seed is loaded without verification, a tampered seed (modified embeddings, poisoned graph, altered indexed fields) silently corrupts every Analysis and Judgment result. The 10-step verification sequence in `.build()` is the last checkpoint before the ark trusts its own memory.

**(d) Memory safety extends through the FFI boundary.** `#![forbid(unsafe_code)]` governs all qBara Rust code. When qBara or its build/test infrastructure compiles C code through FFI (SQLite via rusqlite, cryptographic primitives, platform APIs), deployers SHOULD compile that C code with a memory-safe C compiler to close the full-stack safety loop. Rust's memory safety guarantees cover the Rust call stack; the C call stack is a separate attack surface. Memory safety is a property of the full process, not just the Rust layer.

**Recommended approaches for C FFI safety:**
- **Fil-C** (https://github.com/pizlonator/fil-c): research compiler adding bounds checking, use-after-free detection, and type safety to C at compile time. Evaluate maturity before production use.
- **Hardened builds:** compile C dependencies with AddressSanitizer (`-fsanitize=address`) or MemorySanitizer in test/staging environments.
- **Pure Rust alternatives:** where available, prefer pure-Rust implementations over C FFI to eliminate the FFI surface entirely.
- **Standard C compiler:** acceptable when the deployer's threat model does not require full-stack memory safety, or when the C dependency has a strong security track record (SQLite is extensively fuzzed and audited).

**WHY:** The `StorageEncryption::Ephemeral` security claim ("key lives in memory only, evaporates on ark death") depends on no memory corruption anywhere in the process. A buffer overflow in SQLite's C code could expose the encryption key, corrupt the graph, or overwrite the kill flag. `#![forbid(unsafe_code)]` prevents this in Rust. Extending memory safety through FFI is a defense-in-depth measure; the deployer chooses the appropriate level based on their threat model.
