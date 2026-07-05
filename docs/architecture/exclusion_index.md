# Validation Exclusion Index

*Approved false positives from automated semantic/dictionary validation. Each entry documents why a flagged term is correct in context. Self-invalidating: entries are checked against current file/line on each validation run.*

---

| File | Line | Term | Rule | Why Correct | Approved By | Date |
|------|------|------|------|-------------|-------------|------|
| edge_cases.md | ~10 | gracefully | Vague error handling (§13) | Describes crossbeam channel behavior with mechanism specified parenthetically ("receivers get a disconnect error"). The outcome is defined, not vague. | LD | 2026-04-06 |
| constitution.md | ~73 | SHOULD | Weak modal (§2) | Article 13d intentionally uses SHOULD instead of MUST. C FFI memory safety is a defense-in-depth recommendation, not a mandate. Fil-C is a research project; mandating it would couple the spec to an unstable dependency. Deployer chooses approach based on threat model. Four concrete options listed. | LD | 2026-04-13 |
