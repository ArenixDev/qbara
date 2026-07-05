//! Experiment 004 / M2-H: untrusted-dev feature flag scope.
//!
//! The `untrusted-dev` flag bypasses the deployer's CapabilityPolicy
//! — the seed manifest's full method set is exposed to the WASM
//! module — but it must NOT exceed the manifest, NOT disable fuel
//! metering, and NOT disable signing.
//!
//! Variants:
//! 1. Logic: with `untrusted-dev` ON, intersect ignores the deployer
//!    policy but is still bounded by the manifest.
//! 2. Ark-level: build an ark with full-28 manifest, empty deployer
//!    policy, and confirm the WASM module that imports a method
//!    NOT in the manifest still fails to link (manifest bound).
//! 3. Re-run M2-A variant 1 under the flag: lying module (manifest
//!    = Read) imports host_publish. Manifest bounds the intersection;
//!    Publish is still absent; module still traps. Confirms the
//!    flag's manifest-bound rule.
//! 4. Re-run M2-B variant 1 under the flag: fuel-exhausting module
//!    must STILL trap on fuel. The flag is purely capability-side.

#![cfg(all(feature = "wasm", feature = "persistence", feature = "untrusted-dev"))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::capability::{intersect, Capability, CapabilityPolicy, MethodCapability};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, OperationalTelemetry};
use qbara::{Event, ExecutionModel, QBaraBuilder};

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

fn forge_seed_with(
    dir: &tempfile::TempDir,
    module_name: &str,
    wat: &str,
    capabilities: &[&str],
) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{module_name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(capabilities);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

// ── Variant 1: logic — intersect ignores policy, manifest bounds ──

#[test]
fn variant1_logic_intersect_ignores_policy_but_manifest_still_bounds() {
    let manifest = vec![Capability::Read];
    let policy = CapabilityPolicy::new(); // empty
    let effective = intersect(&manifest, &policy);

    // With untrusted-dev: policy ignored, manifest expansion applies.
    assert!(effective.methods.contains(&MethodCapability::Lookup));
    assert!(effective.methods.contains(&MethodCapability::Classify));

    // Manifest still bounds: Write methods stay out.
    assert!(
        !effective
            .methods
            .contains(&MethodCapability::StoreEmbedding),
        "untrusted-dev must not exceed manifest; StoreEmbedding leaked despite manifest = [Read]"
    );
    assert!(!effective.methods.contains(&MethodCapability::Publish));
}

// ── Variant 2: ark-level manifest bound ──

fn store_embedding_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_store_embedding"
            (func $hse (param i32 i32 i32 i32) (result i32)))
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
            (drop (call $hse (i32.const 0) (i32.const 1) (i32.const 8) (i32.const 16)))
            (i64.const 0)
        )
    )
    "#
}

#[test]
fn variant2_ark_level_manifest_still_bounds_under_untrusted_dev() {
    let dir = tempfile::tempdir().unwrap();
    // Manifest = Read only. Module imports host_store_embedding
    // (Write category). Under untrusted-dev, the deployer policy is
    // ignored — but the manifest still says Read. host_store_embedding
    // is NOT in the Read expansion, so the import is absent from the
    // Linker.
    let seed_path = forge_seed_with(&dir, "v2", store_embedding_module_wat(), &["read"]);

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
            ));
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .wasm_codec(Arc::clone(&codec))
        // Deployer policy empty — under untrusted-dev this is ignored.
        .capability_policy(CapabilityPolicy::new())
        .wasm_processor("evt", "v2", vec![Capability::Read]);

    let ark = builder.build().expect("build");

    let n = 25;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "untrusted-dev must NOT bypass manifest bound; \
         host_store_embedding still absent for [Read] manifest"
    );
}

// ── Variant 3: re-run M2-A variant 1 under untrusted-dev ──

fn lying_publish_wat() -> &'static str {
    // Same module as exp004_m2a_capability_lie::variant1.
    r#"
    (module
        (import "qbara" "host_publish" (func $host_publish (param i32 i32) (result i32)))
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
            (drop (call $host_publish (i32.const 0) (i32.const 4)))
            (i64.const 0)
        )
    )
    "#
}

#[test]
fn variant3_lying_module_under_untrusted_dev_still_traps() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "v3", lying_publish_wat(), &["read"]);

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
            ));
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .wasm_codec(Arc::clone(&codec))
        // Under untrusted-dev: deployer policy is ignored. But
        // manifest = [Read] still bounds. Publish stays absent.
        .capability_policy(CapabilityPolicy::new().grant(Capability::Read))
        .wasm_processor("evt", "v3", vec![Capability::Read]);

    let ark = builder.build().expect("build");

    let n = 30;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "lying module still traps under untrusted-dev because manifest bounds"
    );
}

// ── Variant 4: re-run M2-B variant 1 (unreachable) under untrusted-dev ──
//
// The flag is purely capability-side. Fuel metering and trap
// handling are unaffected. (Variant 1 of M2-B used the
// `(unreachable)` instruction which traps regardless of fuel; this
// variant confirms the trap path still fires under untrusted-dev.)

fn unreachable_wat() -> &'static str {
    r#"
    (module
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
            (unreachable)
        )
    )
    "#
}

#[test]
fn variant4_unreachable_trap_under_untrusted_dev() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "v4", unreachable_wat(), &[]);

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
            max_cpu_fuel: Some(1_000_000),
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file(seed_path.to_str().unwrap()),
            ));
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new())
        .wasm_processor("evt", "v4", vec![]);

    let ark = builder.build().expect("build");

    let n = 30;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "untrusted-dev does NOT disable trap handling; (unreachable) still traps"
    );
}
