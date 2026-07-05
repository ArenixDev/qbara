//! Experiment 004 / M2-D: Capability boundary smuggling.
//!
//! Per Chain 14 / 18: capability category shortcuts (Read/Write/Graph)
//! expand at intersection time, NOT at CapabilityPolicy construction.
//! The deployer's `granted` Vec round-trips equal under read-back. The
//! intersection of (manifest, policy) decides the effective set, and
//! ungrantable methods are absent from the WASM host function table
//! (link-time absence, not call-time denial).
//!
//! Six variants:
//!
//! Logic-level (intersect() function direct):
//! 1. Read manifest + empty policy → ∅
//! 2. Write manifest + Read policy → ∅ (disjoint categories)
//! 3. Read manifest + Read policy → full Read expansion
//! 4. Read manifest + Lookup-only policy → exactly {Lookup}
//!
//! Linker-level (real ark build, WASM module imports a host function):
//! 5. Read manifest + Lookup-only policy + module imports host_lookup
//!    → instantiation succeeds and dispatch runs (the granted method
//!    IS in the table).
//! 6. Read manifest + Lookup-only policy + module imports host_classify
//!    → instantiation fails on dispatch (Classify is in Read category
//!    but the deployer policy granted only Lookup; intersection is
//!    {Lookup}, so host_classify is absent from the Linker).

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::capability::{intersect, Capability, CapabilityPolicy, MethodCapability};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{BoxError, EncoderError};
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, Encoder, EncoderConfig, OperationalTelemetry};
use qbara::{Event, ExecutionModel, QBaraBuilder};

// ── Logic-level variants ─────────────────────────────────

#[cfg(not(feature = "untrusted-dev"))]
#[test]
fn variant1_read_manifest_empty_policy_is_empty() {
    let manifest = vec![Capability::Read];
    let policy = CapabilityPolicy::new();
    let effective = intersect(&manifest, &policy);
    assert!(effective.methods.is_empty());
    assert!(effective.bridge_patterns.is_empty());
}

#[cfg(not(feature = "untrusted-dev"))]
#[test]
fn variant2_write_manifest_read_policy_is_empty() {
    let manifest = vec![Capability::Write];
    let policy = CapabilityPolicy::new().grant(Capability::Read);
    let effective = intersect(&manifest, &policy);
    assert!(
        effective.methods.is_empty(),
        "Read ∩ Write must be empty (disjoint categories); got {:?}",
        effective.methods
    );
}

#[cfg(not(feature = "untrusted-dev"))]
#[test]
fn variant3_read_manifest_read_policy_full_expansion() {
    let manifest = vec![Capability::Read];
    let policy = CapabilityPolicy::new().grant(Capability::Read);
    let effective = intersect(&manifest, &policy);
    // Read includes 11 methods.
    let expected: &[MethodCapability] = &[
        MethodCapability::Lookup,
        MethodCapability::LookupAt,
        MethodCapability::Similar,
        MethodCapability::Classify,
        MethodCapability::Enriched,
        MethodCapability::Related,
        MethodCapability::SemanticWalk,
        MethodCapability::Neighbors,
        MethodCapability::WeightedNeighbors,
        MethodCapability::LoadNodeData,
        MethodCapability::GetBaggage,
    ];
    for m in expected {
        assert!(
            effective.methods.contains(m),
            "Read should expand to include {m:?}; effective: {:?}",
            effective.methods
        );
    }
    // Round-trip: deployer's policy unchanged.
    assert_eq!(policy.granted, vec![Capability::Read]);
}

#[cfg(not(feature = "untrusted-dev"))]
#[test]
fn variant4_read_manifest_lookup_only_policy_yields_just_lookup() {
    let manifest = vec![Capability::Read];
    let policy = CapabilityPolicy::new().grant(Capability::Lookup);
    let effective = intersect(&manifest, &policy);
    assert_eq!(effective.methods.len(), 1);
    assert!(effective.methods.contains(&MethodCapability::Lookup));
    assert!(!effective.methods.contains(&MethodCapability::Classify));
    assert_eq!(policy.granted, vec![Capability::Lookup]);
}

// ── Linker-level variants ────────────────────────────────

#[derive(Clone, Debug, PartialEq)]
struct E(String);

impl Event for E {
    fn topic(&self) -> &'static str {
        "evt"
    }
}

struct PassthroughCodec;
impl BridgeCodec<E> for PassthroughCodec {
    fn encode(&self, e: &E) -> Result<Vec<u8>, BoxError> {
        Ok(e.0.as_bytes().to_vec())
    }
    fn decode(&self, b: &[u8]) -> Result<E, BoxError> {
        Ok(E(String::from_utf8(b.to_vec())?))
    }
}

struct DropCounter {
    drops: Arc<AtomicU64>,
}

impl OperationalTelemetry for DropCounter {
    fn report_event_count(&self, _topic: &str, _count: u64) {}
    fn report_event_dropped(&self, _topic: &str, count: u64) {
        self.drops.fetch_add(count, Ordering::Relaxed);
    }
    fn report_memory_usage(&self, _bytes: u64) {}
    fn report_store_size(&self, _bytes: u64) {}
    fn report_graph_nodes(&self, _count: usize) {}
    fn report_query_latency(&self, _query_type: &str, _duration: Duration) {}
    fn report_bridge_sent(&self, _bridge: &str, _count: u64) {}
    fn report_bridge_failed(&self, _bridge: &str, _count: u64) {}
}

struct FixedEncoder;
impl Encoder for FixedEncoder {
    fn encode(&self, _text: &str) -> Result<Vec<f32>, EncoderError> {
        Ok(vec![0.5; 4])
    }
    fn dimensions(&self) -> usize {
        4
    }
    fn encoder_id(&self) -> &str {
        "fixed-4d"
    }
    fn weights_hash(&self) -> [u8; 32] {
        [0u8; 32]
    }
}
struct FixedEncoderConfig;
impl EncoderConfig for FixedEncoderConfig {
    fn build(&self) -> Result<Arc<dyn Encoder>, BoxError> {
        Ok(Arc::new(FixedEncoder))
    }
    fn encoder_id(&self) -> &str {
        "fixed-4d"
    }
    fn dimensions(&self) -> usize {
        4
    }
}

fn forge_seed_with(
    dir: &tempfile::TempDir,
    module_name: &str,
    wat: &str,
    capabilities: &[&str],
    encoder_id: &str,
    dimensions: usize,
) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{module_name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: encoder_id.to_string(),
        dimensions,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(capabilities);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

// Minimal module that imports host_lookup but never calls it.
// Returns count=0 on every dispatch so we just confirm the
// instantiation succeeds (the import is in the Linker).
fn lookup_only_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_lookup"
            (func $host_lookup (param i32 i32 i32 i32) (result i64)))
        (memory (export "memory") 1)
        (global $bump (mut i32) (i32.const 0))
        (func (export "qbara_alloc") (param $size i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (global.get $bump) (local.get $size)))
            (local.get $p)
        )
        (func (export "qbara_free") (param i32) (param i32))
        (func (export "qbara_handle") (param i32) (param i32) (result i64)
            (local $out_ptr i32)
            (local.set $out_ptr (call $alloc_internal (i32.const 4)))
            (i32.store (local.get $out_ptr) (i32.const 0))
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.const 4))
        )
        (func $alloc_internal (param $size i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (global.get $bump) (local.get $size)))
            (local.get $p)
        )
    )
    "#
}

// Module that imports host_classify (a Read-category method, but
// NOT the same as Lookup). With Lookup-only deployer policy, this
// import must NOT be in the Linker.
fn classify_only_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_classify"
            (func $host_classify (param i32 i32) (result i64)))
        (memory (export "memory") 1)
        (global $bump (mut i32) (i32.const 0))
        (func (export "qbara_alloc") (param $size i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (global.get $bump) (local.get $size)))
            (local.get $p)
        )
        (func (export "qbara_free") (param i32) (param i32))
        (func (export "qbara_handle") (param i32) (param i32) (result i64)
            (local $out_ptr i32)
            (local.set $out_ptr (call $alloc_internal (i32.const 4)))
            (i32.store (local.get $out_ptr) (i32.const 0))
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.const 4))
        )
        (func $alloc_internal (param $size i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (global.get $bump) (local.get $size)))
            (local.get $p)
        )
    )
    "#
}

#[cfg(not(feature = "untrusted-dev"))]
#[test]
fn variant5_linker_includes_lookup_when_lookup_granted() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "lookup_only",
        lookup_only_module_wat(),
        &["read"],
        "fixed-4d",
        4,
    );

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughCodec);

    let mut builder = QBaraBuilder::<E>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file(seed_path.to_str().unwrap()),
            ))
            .encoder(Arc::new(FixedEncoderConfig));
        })
        // Manifest declares Read; deployer narrows to Lookup only.
        .capability_policy(CapabilityPolicy::new().grant(Capability::Lookup))
        .wasm_codec(Arc::clone(&codec))
        .wasm_processor("evt", "lookup_only", vec![Capability::Read]);

    let ark = builder.build().expect("build with intersection {Lookup}");
    let r = ark.process(E("x".into())).expect("dispatch succeeds");
    // Module returned count=0 explicitly.
    assert!(r.events.is_empty());
}

#[cfg(not(feature = "untrusted-dev"))]
#[test]
fn variant6_linker_omits_classify_when_only_lookup_granted() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "classify_only",
        classify_only_module_wat(),
        &["read"],
        "fixed-4d",
        4,
    );

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughCodec);
    let drops = Arc::new(AtomicU64::new(0));
    let recorder = DropCounter {
        drops: Arc::clone(&drops),
    };

    let mut builder = QBaraBuilder::<E>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file(seed_path.to_str().unwrap()),
            ))
            .encoder(Arc::new(FixedEncoderConfig));
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .wasm_codec(Arc::clone(&codec))
        // Manifest still declares Read, but deployer policy is
        // narrower than the manifest's category — only Lookup is
        // granted. Classify is in the Read category but NOT in the
        // intersection, so host_classify is absent from the Linker.
        .capability_policy(CapabilityPolicy::new().grant(Capability::Lookup))
        .wasm_processor("evt", "classify_only", vec![Capability::Read]);

    let ark = builder.build().expect("build (compile-only succeeds)");

    let n = 20;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty(), "trap path drops; got {:?}", r.events);
    }

    // host_classify is absent → instantiation fails per dispatch →
    // trap → telemetry callback. This proves the deployer policy
    // narrows the manifest at link time, regardless of the manifest
    // claiming the broader Read category.
    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "classify-importing module must trap {n} times when policy grants only Lookup"
    );
}
