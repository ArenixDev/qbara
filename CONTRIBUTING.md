# Contributing to qBara

Thanks for considering a contribution. qBara is open source and welcomes patches, bug reports, documentation improvements, and discussion. A few things to know before opening a pull request.

## Contributor License Agreement

All contributions are governed by the [qBara Individual CLA](CLA.md). The first time you open a pull request, the [CLA Assistant](https://cla-assistant.io) bot will ask you to sign. You only sign once; future contributions are covered automatically. Contributions on behalf of a legal entity require a separate Corporate CLA — please reach out before your first PR if that applies.

The CLA is adapted from the Google Individual CLA and follows the same shape used by Kubernetes, Angular, TensorFlow, Go, Bazel, and gRPC. It grants the project broad rights to use, distribute, and relicense your contributions while leaving copyright with you.

## Licensing

Contributions are dual-licensed under [Apache License 2.0](LICENSE-APACHE) and [MIT](LICENSE-MIT) — the same terms as the project itself. Choose either at use; both apply.

## Development

```bash
# Run the full test suite across all feature combinations
cargo test --all-features

# Clippy with the project's lints
cargo clippy --all-features --all-targets -- -D warnings

# Format
cargo fmt
```

The codebase has a Forge-style three-mode test taxonomy:

- **Mode 1 (Positive)**: per-pillar verification (signal, memory, analysis, judgment, execution, lifecycle, bridges, seeds, policy, pool, telemetry).
- **Mode 2 (Negative)**: builder validation, malformed input, contract boundaries.
- **Mode 3 (Adversarial)**: resilience, termination, stress.

New tests should land in the corresponding mode file. See `tests/docs/test_plan.md` for the full taxonomy.

## Pull Requests

- Open against `main`.
- One concern per PR. Split unrelated changes.
- Include tests for new behavior and regression tests for fixes.
- If the change touches the public API, update the relevant doc in `docs/architecture/`.
- Use conventional, descriptive commit messages.

## Reporting Bugs

Open an issue with:

- qBara version (or commit SHA)
- Rust toolchain (`rustc --version`)
- Feature flags enabled
- Minimal reproducer

Security issues should be reported privately to <larry.diffey@centerfiredigital.com> rather than via public issue.

## Discussion

Architectural questions, use-case sketches, and design proposals are welcome via issue. The project follows a discussion-before-code methodology for non-trivial changes.

## Code of Conduct

Be kind. Disagree on technical merit, not on people. Bad-faith participation gets you removed.
