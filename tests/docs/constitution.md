# Testing Constitution

Immutable laws governing the qBara test suite. No test decision can violate these.

## Preamble

There are three ways to test software, and you must do all three. First, make sure it does what it is supposed to. This is where everyone starts and where most people stop. Second, try to make it do things it is not supposed to: feed it invalid input, misconfigure it, cross its boundaries, and verify it rejects what it should reject. Third, try to prevent it from doing things it is supposed to: kill it under load, race its threads, panic its processors, corrupt its inputs, and verify it either continues correctly or fails explicitly. A test suite that only covers the first mode will pass in development and fail in production. The three modes are not levels of rigor. They are three dimensions of correctness, and gaps in any one of them will surface as bugs you did not anticipate because you did not test for them.

## Article 1: Positive Verification

Every capability claimed by the spec must have a test that proves it works. A capability without a passing test is an unverified claim. "It compiles" is not verification. "It returns the expected output for a known input" is.

> Rationale: The spec is the contract. Tests are the proof that the contract is honored. Untested capabilities rot silently; the spec says one thing, the code drifts, and nobody knows until production.

## Article 2: Negative Verification

Every boundary must have a test that attempts to cross it. If the system should reject an input, a test must prove it rejects it. If it should not panic on malformed data, a test must prove it does not panic. If a builder configuration is invalid, a test must prove it produces a BuildError.

> Rationale: Knowing what the system does is half the picture. Knowing what it refuses to do is the other half. Boundaries that aren't tested aren't boundaries; they're suggestions.

## Article 3: Adversarial Resilience

Every runtime path must be tested under hostile conditions: resource exhaustion, concurrent mutation, abrupt termination, malformed input, timing attacks. The system must either function correctly or fail explicitly. Silent corruption is the worst outcome; a panic is better than wrong data.

> Rationale: Users don't control their environment. Networks drop, disks fill, threads race, attackers probe. A system that only works under ideal conditions doesn't work.

## Article 4: Test Independence

Each test must be self-contained. No test may depend on the side effects of another test. No shared mutable state between tests. No required execution order. `cargo test` with any filter, in any order, must produce the same result.

> Rationale: Dependent tests create false confidence. A test that passes only because another test ran first is not testing what it claims.

## Article 5: Feature Parity

Every feature-gated module must be tested with its feature enabled. `cargo test --all-features` is the minimum bar. If a feature flag enables code, that code has tests. Dead feature flags are spec violations.

> Rationale: Feature-gated code that isn't tested is invisible code. It compiles, ships, and breaks in production where nobody ran the flag combination that exercises it.
