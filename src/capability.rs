//! WASM processor capability system.
//!
//! Per Chain 14 / Chain 18 / `docs/architecture/04_runtime.md`:
//! a WASM processor's effective capability set is the intersection
//! of what the seed manifest declares and what the deployer's
//! `CapabilityPolicy` grants. Ungrantable capabilities are absent
//! from the WASM host function table at instantiation; they are
//! not denied at call time. This is a stronger guarantee with no
//! per-call enforcement cost.
//!
//! Native processors (currently the only execution path) are not
//! subject to capability enforcement because they run in-process
//! with full trust. The capability manifest is declarative metadata
//! for audit purposes when a seed contains only native processors.

use std::collections::HashSet;

/// Method-level capability for a WASM processor, with category
/// shortcuts (`Read`, `Write`, `Graph`) that expand at intersection
/// time. Per `docs/architecture/04_runtime.md` "Capability and
/// Trust Types."
///
/// Category expansions (from Chain 18 leaf):
/// - `Read`  → `Lookup` + `LookupAt` + `Similar` + `Classify`
///             + `Enriched` + `Related` + `SemanticWalk`
///             + `Neighbors` + `WeightedNeighbors` + `LoadNodeData`
///             + `GetBaggage`
/// - `Write` → `StoreBlob` + `StoreEmbedding` + `StoreIndexed`
///             + `StoreIndexedTemporal` + `StoreEmbeddingWithTtl`
///             + `StorePair` + `LookupNearestPair` + `Delete`
///             + `InvalidateSubgraph` + `RetroactiveFlag`
///             + `SetBaggage`
/// - `Graph` → `AddNode` + `AddEdge` + `DeleteNode`
///             + `Neighbors` + `WeightedNeighbors` + `LoadNodeData`
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Capability {
    Encode,
    EncodeBatch,
    StoreBlob,
    StoreEmbedding,
    StoreIndexed,
    StoreIndexedTemporal,
    StoreEmbeddingWithTtl,
    Classify,
    Similar,
    Related,
    SemanticWalk,
    Enriched,
    Lookup,
    LookupAt,
    Neighbors,
    WeightedNeighbors,
    LoadNodeData,
    AddNode,
    AddEdge,
    Delete,
    DeleteNode,
    StorePair,
    LookupNearestPair,
    InvalidateSubgraph,
    RetroactiveFlag,
    SetBaggage,
    GetBaggage,
    Publish,
    /// Constrains which topic patterns the WASM processor's
    /// chain-publish (`ctx.publish`) is allowed to use. A
    /// processor with `Bridge { topic_pattern: "analysis.*" }`
    /// may publish events whose topic matches `"analysis.*"`;
    /// other topics return a capability error from the host
    /// function. Distinct from outbound bridge filtering, which
    /// applies independently.
    Bridge {
        topic_pattern: String,
    },
    /// Category shortcut. Expanded at intersection time only.
    Read,
    /// Category shortcut. Expanded at intersection time only.
    Write,
    /// Category shortcut. Expanded at intersection time only.
    Graph,
}

/// Deployer's grant policy for WASM processors. Configured in the
/// builder and intersected with the seed's capability manifest at
/// build time.
///
/// Category shortcuts (`Read`, `Write`, `Graph`) are preserved as-is
/// in `granted`; expansion happens during `intersect()` so a Vec
/// containing `Capability::Read` round-trips equal under read-back.
#[derive(Debug, Clone, Default)]
pub struct CapabilityPolicy {
    pub granted: Vec<Capability>,
}

impl CapabilityPolicy {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builder-style helper.
    pub fn grant(mut self, cap: Capability) -> Self {
        self.granted.push(cap);
        self
    }
}

/// Result of `intersect(manifest, policy)`. The expanded, intersected
/// method-level capability set used by the runtime to decide which
/// host functions to register on a `WasmProcessor`'s host function
/// table. Per Chain 14, only methods in the effective set are present
/// in the table; ungrantable methods are absent (not denied).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EffectiveCapabilities {
    /// Method-level capabilities (after category expansion).
    pub methods: HashSet<MethodCapability>,
    /// Topic patterns the WASM processor may publish to via
    /// `ctx.publish`. Any pattern listed here is permitted.
    pub bridge_patterns: Vec<String>,
}

/// The subset of `Capability` that names a single ProcessorContext
/// method (no category shortcuts, no bridge patterns). Stored in
/// `EffectiveCapabilities::methods` so the host-binding code can
/// look up O(1) whether a given method is enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MethodCapability {
    Encode,
    EncodeBatch,
    StoreBlob,
    StoreEmbedding,
    StoreIndexed,
    StoreIndexedTemporal,
    StoreEmbeddingWithTtl,
    Classify,
    Similar,
    Related,
    SemanticWalk,
    Enriched,
    Lookup,
    LookupAt,
    Neighbors,
    WeightedNeighbors,
    LoadNodeData,
    AddNode,
    AddEdge,
    Delete,
    DeleteNode,
    StorePair,
    LookupNearestPair,
    InvalidateSubgraph,
    RetroactiveFlag,
    SetBaggage,
    GetBaggage,
    Publish,
}

impl EffectiveCapabilities {
    /// Whether the given method is enabled in the effective set.
    pub fn allows(&self, method: MethodCapability) -> bool {
        self.methods.contains(&method)
    }

    /// Whether the given topic is allowed under any granted bridge
    /// pattern. Used by the host_publish binding to validate that a
    /// WASM processor's `ctx.publish(topic, ...)` is in-scope.
    pub fn allows_publish_topic(&self, topic: &str) -> bool {
        if !self.allows(MethodCapability::Publish) {
            return false;
        }
        // No bridge patterns: Publish capability alone permits any
        // topic (publishing to the local bus is not bridge-scoped
        // by default; only Bridge { topic_pattern } adds further
        // constraint when present).
        if self.bridge_patterns.is_empty() {
            return true;
        }
        self.bridge_patterns.iter().any(|p| topic_matches(p, topic))
    }
}

/// Intersect the seed's capability manifest with the deployer's
/// grant policy. Category shortcuts on either side are expanded
/// to method-level entries before intersection. Bridge patterns
/// are intersected pattern-by-pattern: a manifest pattern survives
/// only if some policy pattern is at least as permissive (a strict
/// subset or equal). When `untrusted-dev` is enabled at compile
/// time, the intersection returns the full set declared by the
/// manifest, ignoring the policy.
pub fn intersect(manifest: &[Capability], policy: &CapabilityPolicy) -> EffectiveCapabilities {
    let mut effective = EffectiveCapabilities::default();
    let manifest_methods = expand_methods(manifest);
    let policy_methods = expand_methods(&policy.granted);

    #[cfg(feature = "untrusted-dev")]
    {
        // untrusted-dev: bypass the deployer policy entirely.
        // The seed manifest still bounds what is exposed.
        effective.methods = manifest_methods;
        effective.bridge_patterns = collect_bridge_patterns(manifest);
        return effective;
    }

    #[cfg(not(feature = "untrusted-dev"))]
    {
        effective.methods = manifest_methods
            .intersection(&policy_methods)
            .copied()
            .collect();
    }

    // Bridge patterns: a manifest pattern survives if the policy
    // grants at least one pattern that is equal or more permissive
    // (i.e., the manifest pattern is a subset of some policy pattern).
    let manifest_patterns = collect_bridge_patterns(manifest);
    let policy_patterns = collect_bridge_patterns(&policy.granted);
    for m in manifest_patterns {
        if policy_patterns.iter().any(|p| pattern_covers(p, &m)) {
            effective.bridge_patterns.push(m);
        }
    }

    effective
}

/// Expand `Capability::{Read, Write, Graph}` shortcuts into the
/// method-level set, ignoring `Bridge { ... }` (which is tracked
/// separately).
fn expand_methods(caps: &[Capability]) -> HashSet<MethodCapability> {
    let mut out = HashSet::new();
    for cap in caps {
        match cap {
            Capability::Encode => {
                out.insert(MethodCapability::Encode);
            }
            Capability::EncodeBatch => {
                out.insert(MethodCapability::EncodeBatch);
            }
            Capability::StoreBlob => {
                out.insert(MethodCapability::StoreBlob);
            }
            Capability::StoreEmbedding => {
                out.insert(MethodCapability::StoreEmbedding);
            }
            Capability::StoreIndexed => {
                out.insert(MethodCapability::StoreIndexed);
            }
            Capability::StoreIndexedTemporal => {
                out.insert(MethodCapability::StoreIndexedTemporal);
            }
            Capability::StoreEmbeddingWithTtl => {
                out.insert(MethodCapability::StoreEmbeddingWithTtl);
            }
            Capability::Classify => {
                out.insert(MethodCapability::Classify);
            }
            Capability::Similar => {
                out.insert(MethodCapability::Similar);
            }
            Capability::Related => {
                out.insert(MethodCapability::Related);
            }
            Capability::SemanticWalk => {
                out.insert(MethodCapability::SemanticWalk);
            }
            Capability::Enriched => {
                out.insert(MethodCapability::Enriched);
            }
            Capability::Lookup => {
                out.insert(MethodCapability::Lookup);
            }
            Capability::LookupAt => {
                out.insert(MethodCapability::LookupAt);
            }
            Capability::Neighbors => {
                out.insert(MethodCapability::Neighbors);
            }
            Capability::WeightedNeighbors => {
                out.insert(MethodCapability::WeightedNeighbors);
            }
            Capability::LoadNodeData => {
                out.insert(MethodCapability::LoadNodeData);
            }
            Capability::AddNode => {
                out.insert(MethodCapability::AddNode);
            }
            Capability::AddEdge => {
                out.insert(MethodCapability::AddEdge);
            }
            Capability::Delete => {
                out.insert(MethodCapability::Delete);
            }
            Capability::DeleteNode => {
                out.insert(MethodCapability::DeleteNode);
            }
            Capability::StorePair => {
                out.insert(MethodCapability::StorePair);
            }
            Capability::LookupNearestPair => {
                out.insert(MethodCapability::LookupNearestPair);
            }
            Capability::InvalidateSubgraph => {
                out.insert(MethodCapability::InvalidateSubgraph);
            }
            Capability::RetroactiveFlag => {
                out.insert(MethodCapability::RetroactiveFlag);
            }
            Capability::SetBaggage => {
                out.insert(MethodCapability::SetBaggage);
            }
            Capability::GetBaggage => {
                out.insert(MethodCapability::GetBaggage);
            }
            Capability::Publish => {
                out.insert(MethodCapability::Publish);
            }
            Capability::Bridge { .. } => {
                // Tracked separately in `EffectiveCapabilities::bridge_patterns`.
            }
            Capability::Read => {
                out.insert(MethodCapability::Lookup);
                out.insert(MethodCapability::LookupAt);
                out.insert(MethodCapability::Similar);
                out.insert(MethodCapability::Classify);
                out.insert(MethodCapability::Enriched);
                out.insert(MethodCapability::Related);
                out.insert(MethodCapability::SemanticWalk);
                out.insert(MethodCapability::Neighbors);
                out.insert(MethodCapability::WeightedNeighbors);
                out.insert(MethodCapability::LoadNodeData);
                out.insert(MethodCapability::GetBaggage);
            }
            Capability::Write => {
                out.insert(MethodCapability::StoreBlob);
                out.insert(MethodCapability::StoreEmbedding);
                out.insert(MethodCapability::StoreIndexed);
                out.insert(MethodCapability::StoreIndexedTemporal);
                out.insert(MethodCapability::StoreEmbeddingWithTtl);
                out.insert(MethodCapability::StorePair);
                out.insert(MethodCapability::LookupNearestPair);
                out.insert(MethodCapability::Delete);
                out.insert(MethodCapability::InvalidateSubgraph);
                out.insert(MethodCapability::RetroactiveFlag);
                out.insert(MethodCapability::SetBaggage);
            }
            Capability::Graph => {
                out.insert(MethodCapability::AddNode);
                out.insert(MethodCapability::AddEdge);
                out.insert(MethodCapability::DeleteNode);
                out.insert(MethodCapability::Neighbors);
                out.insert(MethodCapability::WeightedNeighbors);
                out.insert(MethodCapability::LoadNodeData);
            }
        }
    }
    out
}

fn collect_bridge_patterns(caps: &[Capability]) -> Vec<String> {
    caps.iter()
        .filter_map(|c| match c {
            Capability::Bridge { topic_pattern } => Some(topic_pattern.clone()),
            _ => None,
        })
        .collect()
}

/// True if pattern `p` covers (is at least as permissive as) `m`.
/// Used in bridge-pattern intersection: a manifest pattern survives
/// only if the policy grants a pattern that covers it.
///
/// Pattern syntax: `*` is a literal trailing wildcard for prefix
/// match. Equal patterns cover. A policy pattern with a shorter
/// prefix covers a manifest pattern with a longer prefix sharing
/// the same prefix.
fn pattern_covers(p: &str, m: &str) -> bool {
    if p == m {
        return true;
    }
    if let Some(prefix) = p.strip_suffix('*') {
        return m.starts_with(prefix);
    }
    false
}

/// True if topic `t` matches pattern `p`. Same semantics as
/// `pattern_covers`. Used at host-publish capability check time.
fn topic_matches(p: &str, t: &str) -> bool {
    if p == t {
        return true;
    }
    if let Some(prefix) = p.strip_suffix('*') {
        return t.starts_with(prefix);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_intersection() {
        let eff = intersect(&[], &CapabilityPolicy::default());
        assert!(eff.methods.is_empty());
        assert!(eff.bridge_patterns.is_empty());
    }

    #[cfg(not(feature = "untrusted-dev"))]
    #[test]
    fn explicit_method_intersects() {
        let manifest = vec![Capability::Classify, Capability::Encode];
        let policy = CapabilityPolicy::new().grant(Capability::Classify);
        let eff = intersect(&manifest, &policy);
        assert!(eff.allows(MethodCapability::Classify));
        assert!(!eff.allows(MethodCapability::Encode));
    }

    #[cfg(not(feature = "untrusted-dev"))]
    #[test]
    fn read_shortcut_expands_at_intersection() {
        let manifest = vec![
            Capability::Lookup,
            Capability::Classify,
            Capability::AddNode,
        ];
        let policy = CapabilityPolicy::new().grant(Capability::Read);
        let eff = intersect(&manifest, &policy);
        // Read covers Lookup and Classify; AddNode is in Graph not Read.
        assert!(eff.allows(MethodCapability::Lookup));
        assert!(eff.allows(MethodCapability::Classify));
        assert!(!eff.allows(MethodCapability::AddNode));
    }

    #[cfg(feature = "untrusted-dev")]
    #[test]
    fn untrusted_dev_bypasses_policy() {
        // With untrusted-dev, the policy is ignored; the full manifest
        // is exposed. This is intentional per Chain 14 / 03_sdk.md:
        // "the untrusted-dev feature flag disables capability enforcement
        // entirely for local development."
        let manifest = vec![Capability::Classify, Capability::Encode];
        let policy = CapabilityPolicy::default(); // grants nothing
        let eff = intersect(&manifest, &policy);
        assert!(eff.allows(MethodCapability::Classify));
        assert!(eff.allows(MethodCapability::Encode));
    }

    #[test]
    fn capability_policy_round_trips_unmodified() {
        // Per D-Wasm-6: granted Vec must be untouched by construction.
        let policy = CapabilityPolicy::new()
            .grant(Capability::Read)
            .grant(Capability::Bridge {
                topic_pattern: "analysis.*".to_string(),
            });
        assert_eq!(policy.granted.len(), 2);
        match &policy.granted[0] {
            Capability::Read => {}
            _ => panic!("Read should round-trip as Read, not its expansion"),
        }
    }

    #[test]
    fn bridge_pattern_exact_intersection() {
        let manifest = vec![Capability::Bridge {
            topic_pattern: "analysis.*".to_string(),
        }];
        let policy = CapabilityPolicy::new().grant(Capability::Bridge {
            topic_pattern: "analysis.*".to_string(),
        });
        let eff = intersect(&manifest, &policy);
        assert_eq!(eff.bridge_patterns, vec!["analysis.*"]);
    }

    #[test]
    fn bridge_pattern_subset_survives() {
        // Manifest narrower than policy: the manifest pattern survives.
        let manifest = vec![Capability::Bridge {
            topic_pattern: "analysis.confident".to_string(),
        }];
        let policy = CapabilityPolicy::new().grant(Capability::Bridge {
            topic_pattern: "analysis.*".to_string(),
        });
        let eff = intersect(&manifest, &policy);
        assert_eq!(eff.bridge_patterns, vec!["analysis.confident"]);
    }

    #[cfg(not(feature = "untrusted-dev"))]
    #[test]
    fn bridge_pattern_superset_does_not_survive() {
        // Manifest broader than policy: drop. Deployer didn't grant
        // the wider scope, so we don't infer it.
        let manifest = vec![Capability::Bridge {
            topic_pattern: "analysis.*".to_string(),
        }];
        let policy = CapabilityPolicy::new().grant(Capability::Bridge {
            topic_pattern: "analysis.confident".to_string(),
        });
        let eff = intersect(&manifest, &policy);
        assert!(eff.bridge_patterns.is_empty());
    }

    #[test]
    fn allows_publish_topic_no_bridge_patterns() {
        // Publish granted with no Bridge constraint: any topic OK.
        let mut eff = EffectiveCapabilities::default();
        eff.methods.insert(MethodCapability::Publish);
        assert!(eff.allows_publish_topic("anything"));
    }

    #[test]
    fn allows_publish_topic_with_pattern() {
        let mut eff = EffectiveCapabilities::default();
        eff.methods.insert(MethodCapability::Publish);
        eff.bridge_patterns.push("analysis.*".to_string());
        assert!(eff.allows_publish_topic("analysis.confident"));
        assert!(!eff.allows_publish_topic("memory.write"));
    }

    #[test]
    fn allows_publish_requires_publish_method() {
        // No Publish method capability: never allowed regardless of bridge patterns.
        let mut eff = EffectiveCapabilities::default();
        eff.bridge_patterns.push("*".to_string());
        assert!(!eff.allows_publish_topic("anything"));
    }
}
