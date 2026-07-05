# qBara Conventions

*Naming, structure, and documentation standards. Follow these for consistency across the codebase.*

---

## Naming

### Product Naming
- **qBara**: the product/project name. Capital B.
- **qbara**: the crate name (Rust crate registry convention, all lowercase).
- **ark**: a running qBara unit. Common noun, lowercase. Not "an Ark" or "the Ark." Not "qBara process" or "qBara container."

### Ark Spectrum (Biological)
- **Amoeba**: lightest ark class. Lowercase after first use in a paragraph.
- **Minnow**: moderate ark class.
- **Dolphin**: persistent, connected ark class.
- **Whale**: autonomous ark with embedded model.
- These are descriptive references, not product names or trademarks.

### Capability Layers
- **Signal**: events in, events out. Always capitalized when referring to the capability layer.
- **Memory**: store, embed, relate. Always capitalized when referring to the capability layer.
- **Analysis**: deterministic composition of Signal and Memory. Always capitalized.
- **Judgment**: probabilistic reasoning via model. Always capitalized.

### Components
- Traits are PascalCase: `PersistenceBackend`, `BridgeTransport`, `SeedVerifier`, `Encoder`
- Structs are PascalCase: `QBara<T>` (public), `QBaraPool` (public), `QBaraBuilder<T>` (public), `Publisher<T>` (public), `Subscription<T>` (public), `Bus<T>` (pub(crate), internal), `BusPool` (pub(crate), internal)
- Feature flags are kebab-case: `bridge-unix`, `bridge-quic`, `metrics-prometheus`
- Topic names are dot-separated lowercase: `ingest.raw`, `results.verdict`, `health.report`

### Documentation
- Architecture docs: `docs/architecture/NN_name.md` (numbered)
- Discussion docs: `docs/discussion_topic.md` (not numbered, not in architecture/)
- Reference docs: `docs/name.md` (origin, use cases, session notes)

## Rust Conventions

- Edition 2021 minimum
- **Single crate** with feature flags (not a Cargo workspace). One `qbara` crate. Optional layers controlled via `[features]` in Cargo.toml. If `#![forbid(unsafe_code)]` conflicts with a specific feature (mmap, custom allocator), extract that feature into a sub-crate at that point, not preemptively.
- `#![forbid(unsafe_code)]` in core crate (safety guarantee for the ephemeral isolation claim)
- `#[must_use]` on publish return values (backpressure status)
- No panics in library code; return `Result` at API boundaries
- No `unwrap()` except in tests
- Feature flags for all optional dependencies; core has minimal dependency footprint
- `clippy::pedantic` as baseline lint level
- **All traits are sync.** Trait methods (Encoder::encode, PersistenceBackend::store_*, GraphEngine::add_*) are synchronous. Deployers who need async wrap internally (e.g., spawn_blocking in their implementation). The qBara runtime does not require an async runtime; the optional `async` feature flag adds only `Subscription::into_stream()`.
- **Builder uses runtime validation, not typestate.** One `QBaraBuilder<T: Event>` type. All config stored as `Option<...>`. `.build()` validates all constraints and returns `Result<QBara<T>, BuildError>` with specific error variants. No compile-time typestate tracking of which capabilities are configured.
- **Public utility functions** for common math operations (`cosine_similarity`) live in a `qbara::util` module. `cosine_similarity` panics on dimension mismatch (programming error, not runtime error; explicit exception to the no-panics rule).
- **`BoxError` type alias:** `type BoxError = Box<dyn std::error::Error + Send + Sync>;` is a crate-level alias used by all traits (PersistenceBackend, GraphEngine, etc.). Defined once in `error.rs`, re-exported from `lib.rs`.
- **Crate-wide rule: every `dyn Trait` in QBaraBuilder's transitive field tree must be `Arc<dyn Trait>`, not `Box<dyn Trait>`.** QBaraPool clones the builder per `acquire()`. `Box` is not Clone; `Arc` is. This applies to: closures (`Arc<dyn Fn>`), config traits (`Arc<dyn EncoderConfig>`, `Arc<dyn PersistenceConfig>`), bridge filters, codec, transport factory. Config objects are immutable after creation; Arc sharing is correct. `Box<dyn Trait>` is acceptable ONLY for types not in the builder's clone path (error variants wrapping `BoxError`, transport instances returned by factories, internal runtime state).
- **`DropPolicy<T>` does not derive Clone.** The `Overflow(Arc<dyn Fn(T) + Send + Sync>)` variant prevents automatic `#[derive(Clone)]`. Implement Clone manually; `Arc` clones are cheap. Same applies to `SignalConfig<T>`, `TopicConfig<T>`, `ErrorConfig`, `BridgeConfig<T>`, `JudgmentConfig<T>`, and any config struct that transitively contains closures or trait objects.

## Security Conventions

### TONIC Risks (Technically Obvious, Not Intended Choice)

| Correct | TONIC Risk | Why |
|---------|------------|-----|
| `signing` feature flag for all bridge signing | Placeholder XOR/HMAC signature | Placeholder signing accepts forged envelopes. Discovered in v0.3 adversarial testing: any envelope was accepted when `signing_key` was non-empty. No placeholder is safe; the signing API must not exist without real crypto. (Article 13a) |
| Memory-safe C compilation for FFI dependencies (Fil-C, ASan, or pure Rust alternatives) | Standard cc/gcc/clang without hardening | Standard C compilers produce memory-unsafe binaries. `#![forbid(unsafe_code)]` only covers Rust. C dependencies (SQLite, crypto) benefit from memory-safe compilation or hardened builds. Deployer chooses approach based on threat model. (Article 13d) |
| `BridgeConfig.filter` required at build time | Default allow-all filter | A bridge without an explicit filter silently sends every event across the trust boundary. `.build()` rejects `filter: None`. Deployers who want allow-all must write `Arc::new(\|_\| true)` explicitly. |
| `BridgeConfig.codec` required at build time | Default bincode codec | No default serialization format (Article 8). Deployer must provide a `BridgeCodec`. `.build()` rejects `codec: None`. |
| `SigningRequirement::Ed25519` + `SeedVerifier` | `NoVerify` with Ed25519 requirement | `NoVerify` bypasses signature verification. Cannot be used when the Contract requires Ed25519 signing. `.build()` rejects the combination. (Article 13c) |
| `persistence` OR `encryption`, never both | Enabling both features | `bundled` and `bundled-sqlcipher` link conflicting SQLite libraries. Deployer gets linker errors, not a clear message. Use `persistence` for plain SQLite; `encryption` for SQLCipher with `StorageEncryption::Ephemeral`. |

### Key Material Handling

- Signing keys, encryption keys, and verification keys MUST NOT appear in: `Display` or `Debug` impls of error types, telemetry trait method arguments, `BusStats` fields, `ProcessorContext` accessible state, log output
- `SigningConfig` fields are consumed by the bridge module; after `activate_bridge()`, the raw key bytes are internal to `ActiveBridge` and not reachable from any public handle
- `StorageEncryption::Ephemeral` key is generated inside `.build()`, passed to SQLCipher via PRAGMA, immediately zeroed via `zeroize` crate, and never stored in any qBara struct

## Deployer Responsibilities (Not Enforced by qBara)

These are correctness requirements that qBara cannot enforce architecturally. Deployers must uphold them through their own testing and code review:

- **Encoder determinism.** `Encoder::encode()` must return the same embedding for the same input text across calls. Non-deterministic encoders (RNG-initialized, caching bugs, quantization variance) cause silent similarity corruption. qBara does not verify encoder determinism.
- **Processor non-blocking discipline.** In SingleThread mode, a blocking Processor blocks the entire runtime. Deployers must not perform network I/O, lock contention, or unbounded computation inside Processors. Use WorkerPool mode if Processors may block.
- **No shared captured state across arks.** Article 3 prohibits shared mutable state between arks. Rust's type system does not prevent a deployer from capturing the same `Arc<Mutex<T>>` in two different qBara Processors. Deployers must ensure closure captures are ark-local.
- **Event Clone correctness.** The Event trait requires `Clone`. A buggy Clone implementation (wrong fields, reference counting errors) causes silent data corruption on broadcast delivery. qBara verifies Clone is implemented; it cannot verify correctness.
- **Seed content validity.** Signing verifies seed integrity (not tampered). It does not verify that the seed's facts are correct. A structurally valid seed with wrong data produces wrong results silently. Deployers must validate seed content before deployment (canary seeds, known-answer tests).
- **Error handler non-blocking.** `ErrorPolicy::Custom` closures run on the runtime thread. A blocking error handler deadlocks the runtime. Error handlers must be non-blocking.

## Documentation Conventions

- WHY blocks on every architectural decision (Forge methodology)
- Discussion docs stay discussion docs until forged into architecture
- Architecture docs are spec; don't pollute with discussion
- No trailing summaries (project convention)
- No mid-sentence em dashes; use semicolons, new sentences, colons instead. Separators (label — description) are fine.

## Commit Messages

- Concise summary line (under 72 chars)
- Body explains WHY, not WHAT (the diff shows what)
- Reference session numbers for architectural decisions


## Forge Methodology

- Constitution: non-negotiable principles (articles)
- Architecture docs: forged spec (numbered, in `docs/architecture/`)
- Discussion docs: exploratory thinking (unnumbered, in `docs/`)
- Glossary: living terminology reference
- Conventions: this document
- Deferred questions: explicitly parked items with rationale
- Discussions become architecture through validation, not by default
