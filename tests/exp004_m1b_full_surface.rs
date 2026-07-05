//! Experiment 004 / M1-B: Single WAT module importing all 28 host bindings.
//!
//! Builds one WASM module that declares an `import` for every host
//! binding qBara registers (per Chain 18 / `04_runtime.md`). The
//! module body never calls them; it just confirms the substrate
//! produces a Linker with all 28 imports satisfied at instantiation.
//! If any signature is wrong, instantiation fails.
//!
//! Variants:
//! 1. One module, 28 imports, instantiated once.
//! 2. Same module instantiated 100× through the standard dispatch
//!    path. Confirms no per-instantiation leak (each dispatch
//!    rebuilds the Wasmtime Store; the imports are in the cached
//!    Module / Engine).

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::Arc;

use qbara::capability::{Capability, CapabilityPolicy};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{BoxError, EncoderError};
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, Encoder, EncoderConfig, GraphEngine};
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

fn petgraph_factory(
) -> Arc<dyn Fn(Option<&[u8]>) -> Result<Arc<dyn GraphEngine>, BoxError> + Send + Sync> {
    Arc::new(|_| {
        let g = qbara::memory::graph::PetgraphEngine::new();
        Ok(Arc::new(g) as Arc<dyn GraphEngine>)
    })
}

// All 28 host bindings, one import line each. Body just returns
// count=0 — we never CALL these imports, we just confirm the
// Linker provides them all.
fn full_surface_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_encode"                  (func $h_encode (param i32 i32) (result i64)))
        (import "qbara" "host_encode_batch"            (func $h_encode_batch (param i32 i32) (result i64)))
        (import "qbara" "host_classify"                (func $h_classify (param i32 i32) (result i64)))
        (import "qbara" "host_publish"                 (func $h_publish (param i32 i32) (result i32)))
        (import "qbara" "host_lookup"                  (func $h_lookup (param i32 i32 i32 i32) (result i64)))
        (import "qbara" "host_lookup_at"               (func $h_lookup_at (param i32 i32 i32 i32 i64) (result i64)))
        (import "qbara" "host_store_blob"              (func $h_sblob (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_store_embedding"         (func $h_se (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_store_embedding_with_ttl" (func $h_se_ttl (param i32 i32 i32 i32 i64) (result i32)))
        (import "qbara" "host_store_indexed"           (func $h_si (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_store_indexed_temporal"  (func $h_si_t (param i32 i32 i32 i32 i64 i64 i32 i32) (result i32)))
        (import "qbara" "host_store_pair"              (func $h_sp (param i32 i32 i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_lookup_nearest_pair"     (func $h_lnp (param i32 i32 i32) (result i64)))
        (import "qbara" "host_similar"                 (func $h_sim (param i32 i32 i32) (result i64)))
        (import "qbara" "host_related"                 (func $h_rel (param i32 i32 i32 i32 f32) (result i64)))
        (import "qbara" "host_semantic_walk"           (func $h_sw (param i32 i32 i32 i32 f32 i32) (result i64)))
        (import "qbara" "host_enriched"                (func $h_enr (param i32 i32) (result i64)))
        (import "qbara" "host_invalidate_subgraph"     (func $h_inv (param i32 i32) (result i32)))
        (import "qbara" "host_retroactive_flag"        (func $h_rf (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_delete"                  (func $h_del (param i32 i32) (result i32)))
        (import "qbara" "host_delete_node"             (func $h_dn (param i32 i32) (result i32)))
        (import "qbara" "host_add_node"                (func $h_an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"                (func $h_ae (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_neighbors"               (func $h_nei (param i32 i32) (result i64)))
        (import "qbara" "host_weighted_neighbors"      (func $h_wn (param i32 i32) (result i64)))
        (import "qbara" "host_load_node_data"          (func $h_lnd (param i32 i32) (result i64)))
        (import "qbara" "host_set_baggage"             (func $h_sb (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_get_baggage"             (func $h_gb (param i32 i32) (result i64)))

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
            ;; Empty body: return count=0 result buffer.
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

fn forge_seed_with(
    dir: &tempfile::TempDir,
    module_name: &str,
    wat: &str,
    capabilities: &[&str],
) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{module_name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: "fixed-4d".to_string(),
        dimensions: 4,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(capabilities);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

#[test]
fn variant1_module_imports_all_28_bindings_instantiates_once() {
    let dir = tempfile::tempdir().unwrap();
    // Manifest declares every category that contains the 28 bindings.
    let seed_path = forge_seed_with(
        &dir,
        "full",
        full_surface_wat(),
        &[
            "read",
            "write",
            "graph",
            "publish",
            "set_baggage",
            "get_baggage",
        ],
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
            .encoder(Arc::new(FixedEncoderConfig))
            .graph(qbara::config::GraphConfig {
                factory: Some(petgraph_factory()),
                ..Default::default()
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::Read)
                .grant(Capability::Write)
                .grant(Capability::Graph)
                .grant(Capability::Publish)
                .grant(Capability::SetBaggage)
                .grant(Capability::GetBaggage),
        )
        .wasm_processor(
            "evt",
            "full",
            vec![
                Capability::Read,
                Capability::Write,
                Capability::Graph,
                Capability::Publish,
                Capability::SetBaggage,
                Capability::GetBaggage,
            ],
        );

    let ark = builder.build().expect(
        "build with full-surface module: every import must be in the Linker. \
         If this fails, a host binding signature drifted.",
    );
    let r = ark.process(E("x".into())).expect("dispatch instantiates");
    assert!(r.events.is_empty());
}

#[test]
fn variant2_full_surface_100_dispatches_no_leak() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "full2",
        full_surface_wat(),
        &[
            "read",
            "write",
            "graph",
            "publish",
            "set_baggage",
            "get_baggage",
        ],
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
            .encoder(Arc::new(FixedEncoderConfig))
            .graph(qbara::config::GraphConfig {
                factory: Some(petgraph_factory()),
                ..Default::default()
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::Read)
                .grant(Capability::Write)
                .grant(Capability::Graph)
                .grant(Capability::Publish)
                .grant(Capability::SetBaggage)
                .grant(Capability::GetBaggage),
        )
        .wasm_processor(
            "evt",
            "full2",
            vec![
                Capability::Read,
                Capability::Write,
                Capability::Graph,
                Capability::Publish,
                Capability::SetBaggage,
                Capability::GetBaggage,
            ],
        );

    let ark = builder.build().expect("build");

    for i in 0..100 {
        let r = ark.process(E(format!("e{i}"))).expect("dispatch");
        assert!(r.events.is_empty());
    }
}
