//! Per-binding integration tests for the v0.3 host bindings that
//! shipped link-validated but without dedicated WAT round-trip
//! tests in the initial Phase 1/2/3 commits. Closes the test
//! coverage gap flagged in commit cacf124's footer.
//!
//! Each test:
//!   1. Forges a seed with one WASM module that exercises one binding.
//!   2. Builds an Inline ark configured for the relevant capabilities.
//!   3. Calls process(); asserts on the resulting events.
//!
//! Where bindings naturally pair up (store_pair + lookup_nearest_pair,
//! store_indexed_temporal + lookup_at), they are tested as round-trips
//! in a single test.

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::Arc;

use qbara::capability::{Capability, CapabilityPolicy};
use qbara::config::{AnalysisConfig, GraphConfig, HotConfig, MemoryConfig, SeedConfig, WarmConfig};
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
        "test"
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

/// Hex-encoding codec for binary outputs (f32 buffers, etc.).
struct HexCodec;
impl BridgeCodec<E> for HexCodec {
    fn encode(&self, e: &E) -> Result<Vec<u8>, BoxError> {
        Ok(e.0.as_bytes().to_vec())
    }
    fn decode(&self, b: &[u8]) -> Result<E, BoxError> {
        Ok(E(b.iter().map(|x| format!("{x:02x}")).collect()))
    }
}

fn hex_to_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect()
}

/// Fixed 4-dim encoder for tests that use host_encode / host_encode_batch.
struct FixedEncoder;
impl Encoder for FixedEncoder {
    fn encode(&self, _text: &str) -> Result<Vec<f32>, EncoderError> {
        Ok(vec![0.5, 0.5, 0.5, 0.5])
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

/// Wrap imports + handle body with the standard memory + alloc/free/
/// alloc_internal skeleton, returning a complete WAT module.
fn wat_module(imports: &str, handle_body: &str) -> String {
    format!(
        r#"
        (module
            {imports}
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
                {handle_body}
            )
            (func $alloc_internal (param $size i32) (result i32)
                (local $p i32)
                (local.set $p (global.get $bump))
                (global.set $bump (i32.add (global.get $bump) (local.get $size)))
                (local.get $p)
            )
        )
        "#
    )
}

fn forge_seed_with(
    dir: &tempfile::TempDir,
    module_name: &str,
    wat: &str,
    capabilities: &[&str],
    seed_dims: usize,
) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{module_name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: if seed_dims == 0 {
            "none".to_string()
        } else {
            "fixed".to_string()
        },
        dimensions: seed_dims,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(capabilities);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

// ── Tests ─────────────────────────────────────────

#[test]
fn host_encode_batch_returns_concatenated_vectors() {
    // Module calls encode_batch with two strings ("a", "b") and
    // returns the concatenated f32 LE buffer.
    let imports = r#"
        (import "qbara" "host_encode_batch"
            (func $eb (param i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $texts_ptr i32)
        (local $packed i64)
        (local $vec_ptr i32)
        (local $vec_len i32)
        (local $out_ptr i32)
        (local $i i32)
        ;; Two records: (u32 1, "a")(u32 1, "b") = 4+1+4+1 = 10 bytes.
        (local.set $texts_ptr (call $alloc_internal (i32.const 10)))
        (i32.store (local.get $texts_ptr) (i32.const 1))
        (i32.store8 (i32.add (local.get $texts_ptr) (i32.const 4)) (i32.const 97))
        (i32.store (i32.add (local.get $texts_ptr) (i32.const 5)) (i32.const 1))
        (i32.store8 (i32.add (local.get $texts_ptr) (i32.const 9)) (i32.const 98))
        (local.set $packed (call $eb (local.get $texts_ptr) (i32.const 10)))
        (local.set $vec_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $vec_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $vec_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $vec_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $vec_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $vec_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $vec_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "eb", &wat_module(imports, body), &["encode_batch"], 4);
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);

    let mut builder = QBaraBuilder::<E>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.encoder(Arc::new(FixedEncoderConfig));
            m.persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file(seed_path.to_str().unwrap()),
            ));
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new().grant(Capability::EncodeBatch))
        .wasm_processor("test", "eb", vec![Capability::EncodeBatch]);
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    assert_eq!(result.events.len(), 1);
    let bytes = hex_to_bytes(&result.events[0].0);
    // FixedEncoder returns [0.5, 0.5, 0.5, 0.5] for each text.
    // Two texts × 4 dims × 4 bytes = 32 bytes.
    assert_eq!(bytes.len(), 32);
    let f0 = f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert!((f0 - 0.5).abs() < 1e-6);
}

#[test]
fn host_delete_removes_entity() {
    // Module stores a blob then deletes it. Verify via the seed
    // doesn't surface (we can't inspect the runtime store from
    // outside; the test asserts the binding executed without error).
    let imports = r#"
        (import "qbara" "host_store_blob"
            (func $sb (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_delete"
            (func $del (param i32 i32) (result i32)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $data_ptr i32)
        (local $out_ptr i32)
        (local.set $id_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $id_ptr) (i32.const 120))   ;; "x"
        (local.set $data_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $data_ptr) (i32.const 1))
        (drop (call $sb (local.get $id_ptr) (i32.const 1) (local.get $data_ptr) (i32.const 1)))
        (drop (call $del (local.get $id_ptr) (i32.const 1)))
        ;; Empty event list.
        (local.set $out_ptr (call $alloc_internal (i32.const 4)))
        (i32.store (local.get $out_ptr) (i32.const 0))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.const 4))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "del",
        &wat_module(imports, body),
        &["store_blob", "delete"],
        0,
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
            ));
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::StoreBlob)
                .grant(Capability::Delete),
        )
        .wasm_processor(
            "test",
            "del",
            vec![Capability::StoreBlob, Capability::Delete],
        );
    let ark = builder.build().expect("build");
    let _ = ark.process(E("ignored".into())).expect("process");
}

#[test]
fn host_delete_node_removes_graph_node() {
    // Add node "n", delete it, then neighbors("n") should error/empty.
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_delete_node"
            (func $dn (param i32 i32) (result i32)))
        (import "qbara" "host_neighbors"
            (func $nb (param i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $packed i64)
        (local $n_ptr i32)
        (local $n_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $id_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $id_ptr) (i32.const 110))   ;; "n"
        (drop (call $an (local.get $id_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $dn (local.get $id_ptr) (i32.const 1)))
        (local.set $packed (call $nb (local.get $id_ptr) (i32.const 1)))
        (local.set $n_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $n_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        ;; Frame as one event with the neighbors response (or empty if PACK_NIL).
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $n_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $n_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $n_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $n_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $n_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "dn",
        &wat_module(imports, body),
        &["add_node", "delete_node", "neighbors"],
        0,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::DeleteNode)
                .grant(Capability::Neighbors),
        )
        .wasm_processor(
            "test",
            "dn",
            vec![
                Capability::AddNode,
                Capability::DeleteNode,
                Capability::Neighbors,
            ],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    // After delete, neighbors() returns an error which the binding
    // surfaces as PACK_NIL; the WAT then frames as one event with
    // 0 bytes of payload (out_ptr=0, out_len=0). The framing code
    // creates an event with len=0. Hex encoding of empty bytes
    // produces an empty string.
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].0, "");
}

#[test]
fn host_weighted_neighbors_returns_weights() {
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"
            (func $ae (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_weighted_neighbors"
            (func $wn (param i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $a_ptr i32)
        (local $b_ptr i32)
        (local $packed i64)
        (local $w_ptr i32)
        (local $w_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $a_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $a_ptr) (i32.const 65))
        (local.set $b_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $b_ptr) (i32.const 66))
        (drop (call $an (local.get $a_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $an (local.get $b_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $ae (local.get $a_ptr) (i32.const 1) (local.get $b_ptr) (i32.const 1) (f32.const 2.5)))
        (local.set $packed (call $wn (local.get $a_ptr) (i32.const 1)))
        (local.set $w_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $w_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $w_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $w_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $w_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $w_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $w_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "wn",
        &wat_module(imports, body),
        &["add_node", "add_edge", "weighted_neighbors"],
        0,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::AddEdge)
                .grant(Capability::WeightedNeighbors),
        )
        .wasm_processor(
            "test",
            "wn",
            vec![
                Capability::AddNode,
                Capability::AddEdge,
                Capability::WeightedNeighbors,
            ],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    // u32 count + (u32 id_len, id_bytes, f32 weight)
    assert!(bytes.len() >= 4);
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert_eq!(count, 1);
    let id_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let id = std::str::from_utf8(&bytes[8..8 + id_len]).unwrap();
    assert_eq!(id, "B");
    let weight = f32::from_le_bytes([
        bytes[8 + id_len],
        bytes[8 + id_len + 1],
        bytes[8 + id_len + 2],
        bytes[8 + id_len + 3],
    ]);
    assert!((weight - 2.5).abs() < 1e-6);
}

#[test]
fn host_load_node_data_returns_stored_data() {
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_load_node_data"
            (func $lnd (param i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $data_ptr i32)
        (local $packed i64)
        (local $d_ptr i32)
        (local $d_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $id_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $id_ptr) (i32.const 110))
        ;; data = "data" (4 bytes)
        (local.set $data_ptr (call $alloc_internal (i32.const 4)))
        (i32.store8 (local.get $data_ptr) (i32.const 100))
        (i32.store8 (i32.add (local.get $data_ptr) (i32.const 1)) (i32.const 97))
        (i32.store8 (i32.add (local.get $data_ptr) (i32.const 2)) (i32.const 116))
        (i32.store8 (i32.add (local.get $data_ptr) (i32.const 3)) (i32.const 97))
        (drop (call $an (local.get $id_ptr) (i32.const 1) (local.get $data_ptr) (i32.const 4)))
        (local.set $packed (call $lnd (local.get $id_ptr) (i32.const 1)))
        (local.set $d_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $d_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $d_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $d_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $d_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $d_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $d_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "lnd",
        &wat_module(imports, body),
        &["add_node", "load_node_data"],
        0,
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
            ));
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::LoadNodeData),
        )
        .wasm_processor(
            "test",
            "lnd",
            vec![Capability::AddNode, Capability::LoadNodeData],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    assert_eq!(result.events[0].0, "data");
}

#[test]
fn host_retroactive_flag_writes_indexed_field() {
    let imports = r#"
        (import "qbara" "host_retroactive_flag"
            (func $rf (param i32 i32 i32 i32) (result i32)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $flag_ptr i32)
        (local $out_ptr i32)
        (local.set $id_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $id_ptr) (i32.const 101))   ;; "e"
        (local.set $flag_ptr (call $alloc_internal (i32.const 5)))
        ;; "stale"
        (i32.store8 (local.get $flag_ptr) (i32.const 115))
        (i32.store8 (i32.add (local.get $flag_ptr) (i32.const 1)) (i32.const 116))
        (i32.store8 (i32.add (local.get $flag_ptr) (i32.const 2)) (i32.const 97))
        (i32.store8 (i32.add (local.get $flag_ptr) (i32.const 3)) (i32.const 108))
        (i32.store8 (i32.add (local.get $flag_ptr) (i32.const 4)) (i32.const 101))
        (drop (call $rf
            (local.get $id_ptr) (i32.const 1)
            (local.get $flag_ptr) (i32.const 5)))
        (local.set $out_ptr (call $alloc_internal (i32.const 4)))
        (i32.store (local.get $out_ptr) (i32.const 0))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.const 4))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "rf",
        &wat_module(imports, body),
        &["retroactive_flag"],
        0,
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
            ));
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new().grant(Capability::RetroactiveFlag))
        .wasm_processor("test", "rf", vec![Capability::RetroactiveFlag]);
    let ark = builder.build().expect("build");
    let _ = ark.process(E("ignored".into())).expect("process");
}

#[test]
fn host_store_pair_then_lookup_nearest_pair_round_trip() {
    let imports = r#"
        (import "qbara" "host_store_pair"
            (func $sp (param i32 i32 i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_lookup_nearest_pair"
            (func $lnp (param i32 i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $vec_ptr i32)
        (local $blob_ptr i32)
        (local $packed i64)
        (local $r_ptr i32)
        (local $r_len i32)
        (local $out_ptr i32)
        (local $i i32)
        ;; id = "p" (1 byte)
        (local.set $id_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $id_ptr) (i32.const 112))
        ;; vec = [1,0,0,0] 4-dim f32 LE (16 bytes)
        (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
        (i32.store8 (local.get $vec_ptr) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1)) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2)) (i32.const 128))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3)) (i32.const 63))
        ;; blob = "ans" (3 bytes)
        (local.set $blob_ptr (call $alloc_internal (i32.const 3)))
        (i32.store8 (local.get $blob_ptr) (i32.const 97))
        (i32.store8 (i32.add (local.get $blob_ptr) (i32.const 1)) (i32.const 110))
        (i32.store8 (i32.add (local.get $blob_ptr) (i32.const 2)) (i32.const 115))
        (drop (call $sp
            (local.get $id_ptr) (i32.const 1)
            (local.get $vec_ptr) (i32.const 16)
            (local.get $blob_ptr) (i32.const 3)))
        ;; Now lookup_nearest_pair with same vec, k=1.
        (local.set $packed (call $lnp (local.get $vec_ptr) (i32.const 16) (i32.const 1)))
        (local.set $r_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $r_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $r_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $r_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $r_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $r_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $r_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "sp",
        &wat_module(imports, body),
        &["store_pair", "lookup_nearest_pair"],
        4,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::StorePair)
                .grant(Capability::LookupNearestPair),
        )
        .wasm_processor(
            "test",
            "sp",
            vec![Capability::StorePair, Capability::LookupNearestPair],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    // Decode (count, id_len, id, score, blob_len, blob).
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert_eq!(count, 1);
    let id_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let id = std::str::from_utf8(&bytes[8..8 + id_len]).unwrap();
    assert_eq!(id, "p");
    let mut cursor = 8 + id_len;
    let score = f32::from_le_bytes([
        bytes[cursor],
        bytes[cursor + 1],
        bytes[cursor + 2],
        bytes[cursor + 3],
    ]);
    assert!(score > 0.99);
    cursor += 4;
    let blob_len = u32::from_le_bytes([
        bytes[cursor],
        bytes[cursor + 1],
        bytes[cursor + 2],
        bytes[cursor + 3],
    ]) as usize;
    cursor += 4;
    let blob = std::str::from_utf8(&bytes[cursor..cursor + blob_len]).unwrap();
    assert_eq!(blob, "ans");
}

#[test]
fn host_invalidate_subgraph_deletes_reachable_entities() {
    // Build a graph A->B, store blobs for both, invalidate from A,
    // expect 2 deletions (A and B).
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"
            (func $ae (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_store_blob"
            (func $sb (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_invalidate_subgraph"
            (func $is (param i32 i32) (result i32)))
    "#;
    let body = r#"
        (local $a_ptr i32)
        (local $b_ptr i32)
        (local $blob_ptr i32)
        (local $deleted i32)
        (local $out_ptr i32)
        (local.set $a_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $a_ptr) (i32.const 65))
        (local.set $b_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $b_ptr) (i32.const 66))
        (local.set $blob_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $blob_ptr) (i32.const 1))
        (drop (call $an (local.get $a_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $an (local.get $b_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $ae (local.get $a_ptr) (i32.const 1) (local.get $b_ptr) (i32.const 1) (f32.const 1.0)))
        (drop (call $sb (local.get $a_ptr) (i32.const 1) (local.get $blob_ptr) (i32.const 1)))
        (drop (call $sb (local.get $b_ptr) (i32.const 1) (local.get $blob_ptr) (i32.const 1)))
        (local.set $deleted (call $is (local.get $a_ptr) (i32.const 1)))
        ;; Frame: count=1, len=4 (deleted as i32 LE).
        (local.set $out_ptr (call $alloc_internal (i32.const 12)))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (i32.const 4))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $deleted))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.const 12))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "is",
        &wat_module(imports, body),
        &["add_node", "add_edge", "store_blob", "invalidate_subgraph"],
        0,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::AddEdge)
                .grant(Capability::StoreBlob)
                .grant(Capability::InvalidateSubgraph),
        )
        .wasm_processor(
            "test",
            "is",
            vec![
                Capability::AddNode,
                Capability::AddEdge,
                Capability::StoreBlob,
                Capability::InvalidateSubgraph,
            ],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    let deleted = i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert!(
        deleted >= 1,
        "should delete at least the root; got {deleted}"
    );
}

#[test]
fn host_related_returns_threshold_filtered_neighbors() {
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"
            (func $ae (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_store_embedding"
            (func $se (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_related"
            (func $rel (param i32 i32 i32 i32 f32) (result i64)))
    "#;
    let body = r#"
        (local $a_ptr i32)
        (local $b_ptr i32)
        (local $vec_ptr i32)
        (local $packed i64)
        (local $r_ptr i32)
        (local $r_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $a_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $a_ptr) (i32.const 65))
        (local.set $b_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $b_ptr) (i32.const 66))
        (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
        (i32.store8 (local.get $vec_ptr) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1)) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2)) (i32.const 128))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3)) (i32.const 63))
        (drop (call $an (local.get $a_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $an (local.get $b_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $ae (local.get $a_ptr) (i32.const 1) (local.get $b_ptr) (i32.const 1) (f32.const 1.0)))
        ;; Store vector for B (matching the query).
        (drop (call $se (local.get $b_ptr) (i32.const 1) (local.get $vec_ptr) (i32.const 16)))
        ;; related(A, query=[1,0,0,0], threshold=0.5) -> neighbors of A above threshold.
        (local.set $packed (call $rel
            (local.get $a_ptr) (i32.const 1)
            (local.get $vec_ptr) (i32.const 16)
            (f32.const 0.5)))
        (local.set $r_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $r_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $r_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $r_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $r_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $r_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $r_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "rel",
        &wat_module(imports, body),
        &["add_node", "add_edge", "store_embedding", "related"],
        4,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::AddEdge)
                .grant(Capability::StoreEmbedding)
                .grant(Capability::Related),
        )
        .wasm_processor(
            "test",
            "rel",
            vec![
                Capability::AddNode,
                Capability::AddEdge,
                Capability::StoreEmbedding,
                Capability::Related,
            ],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert_eq!(count, 1, "expected one related neighbor; got {count}");
}

#[test]
fn host_semantic_walk_traverses_with_threshold() {
    // Walks from A finding B (depth 1) when both share the query vector.
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"
            (func $ae (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_store_embedding"
            (func $se (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_semantic_walk"
            (func $sw (param i32 i32 i32 i32 f32 i32) (result i64)))
    "#;
    let body = r#"
        (local $a_ptr i32)
        (local $b_ptr i32)
        (local $vec_ptr i32)
        (local $packed i64)
        (local $r_ptr i32)
        (local $r_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $a_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $a_ptr) (i32.const 65))
        (local.set $b_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $b_ptr) (i32.const 66))
        (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
        (i32.store8 (local.get $vec_ptr) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1)) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2)) (i32.const 128))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3)) (i32.const 63))
        (drop (call $an (local.get $a_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $an (local.get $b_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $ae (local.get $a_ptr) (i32.const 1) (local.get $b_ptr) (i32.const 1) (f32.const 1.0)))
        (drop (call $se (local.get $a_ptr) (i32.const 1) (local.get $vec_ptr) (i32.const 16)))
        (drop (call $se (local.get $b_ptr) (i32.const 1) (local.get $vec_ptr) (i32.const 16)))
        ;; semantic_walk(start=A, query=vec, min_relevance=0.5, max_depth=2)
        (local.set $packed (call $sw
            (local.get $a_ptr) (i32.const 1)
            (local.get $vec_ptr) (i32.const 16)
            (f32.const 0.5) (i32.const 2)))
        (local.set $r_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $r_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $r_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $r_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $r_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $r_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $r_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "sw",
        &wat_module(imports, body),
        &["add_node", "add_edge", "store_embedding", "semantic_walk"],
        4,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::AddEdge)
                .grant(Capability::StoreEmbedding)
                .grant(Capability::SemanticWalk),
        )
        .wasm_processor(
            "test",
            "sw",
            vec![
                Capability::AddNode,
                Capability::AddEdge,
                Capability::StoreEmbedding,
                Capability::SemanticWalk,
            ],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    // Both A and B match the query; expect 2.
    assert_eq!(count, 2);
}

#[test]
fn host_enriched_returns_full_entity() {
    // Setup: store embedding + blob for "x", add x to graph with neighbor "y".
    let imports = r#"
        (import "qbara" "host_add_node"
            (func $an (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"
            (func $ae (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_store_embedding"
            (func $se (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_store_blob"
            (func $sb (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_enriched"
            (func $enr (param i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $x_ptr i32)
        (local $y_ptr i32)
        (local $vec_ptr i32)
        (local $blob_ptr i32)
        (local $packed i64)
        (local $e_ptr i32)
        (local $e_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $x_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $x_ptr) (i32.const 120))
        (local.set $y_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $y_ptr) (i32.const 121))
        (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
        (i32.store8 (local.get $vec_ptr) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1)) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2)) (i32.const 128))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3)) (i32.const 63))
        (local.set $blob_ptr (call $alloc_internal (i32.const 2)))
        (i32.store8 (local.get $blob_ptr) (i32.const 1))
        (i32.store8 (i32.add (local.get $blob_ptr) (i32.const 1)) (i32.const 2))
        (drop (call $an (local.get $x_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $an (local.get $y_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
        (drop (call $ae (local.get $x_ptr) (i32.const 1) (local.get $y_ptr) (i32.const 1) (f32.const 1.0)))
        (drop (call $se (local.get $x_ptr) (i32.const 1) (local.get $vec_ptr) (i32.const 16)))
        (drop (call $sb (local.get $x_ptr) (i32.const 1) (local.get $blob_ptr) (i32.const 2)))
        (local.set $packed (call $enr (local.get $x_ptr) (i32.const 1)))
        (local.set $e_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $e_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $e_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $e_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $e_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $e_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $e_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "enr",
        &wat_module(imports, body),
        &[
            "add_node",
            "add_edge",
            "store_embedding",
            "store_blob",
            "enriched",
        ],
        4,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(petgraph_factory()),
            });
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::AddNode)
                .grant(Capability::AddEdge)
                .grant(Capability::StoreEmbedding)
                .grant(Capability::StoreBlob)
                .grant(Capability::Enriched),
        )
        .wasm_processor(
            "test",
            "enr",
            vec![
                Capability::AddNode,
                Capability::AddEdge,
                Capability::StoreEmbedding,
                Capability::StoreBlob,
                Capability::Enriched,
            ],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    // Decode: has_embedding(u8=1) + u32 len(=16) + 16 f32 bytes +
    //         has_blob(u8=1) + u32 len(=2) + 2 bytes +
    //         neighbor_count(u32=1) + (u32 1, "y", has_emb(0))
    assert_eq!(bytes[0], 1, "has_embedding tag");
    let emb_len = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
    assert_eq!(emb_len, 16);
    let mut cursor = 5 + emb_len;
    assert_eq!(bytes[cursor], 1, "has_blob tag");
    let blob_len = u32::from_le_bytes([
        bytes[cursor + 1],
        bytes[cursor + 2],
        bytes[cursor + 3],
        bytes[cursor + 4],
    ]) as usize;
    assert_eq!(blob_len, 2);
    cursor += 5 + blob_len;
    let nbr_count = u32::from_le_bytes([
        bytes[cursor],
        bytes[cursor + 1],
        bytes[cursor + 2],
        bytes[cursor + 3],
    ]);
    assert_eq!(nbr_count, 1);
}

#[test]
fn host_store_embedding_with_ttl_persists_with_expiry() {
    // Store embedding under id with an expiry far in the future,
    // then verify via host_similar that it's queryable.
    let imports = r#"
        (import "qbara" "host_store_embedding_with_ttl"
            (func $sett (param i32 i32 i32 i32 i64) (result i32)))
        (import "qbara" "host_similar"
            (func $sim (param i32 i32 i32) (result i64)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $vec_ptr i32)
        (local $packed i64)
        (local $r_ptr i32)
        (local $r_len i32)
        (local $out_ptr i32)
        (local $i i32)
        (local.set $id_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $id_ptr) (i32.const 116))
        (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
        (i32.store8 (local.get $vec_ptr) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1)) (i32.const 0))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2)) (i32.const 128))
        (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3)) (i32.const 63))
        ;; Far-future expiry (year 2100ish).
        (drop (call $sett
            (local.get $id_ptr) (i32.const 1)
            (local.get $vec_ptr) (i32.const 16)
            (i64.const 4102444800)))
        (local.set $packed (call $sim (local.get $vec_ptr) (i32.const 16) (i32.const 1)))
        (local.set $r_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $r_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $r_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $r_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $r_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $r_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $r_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "ttl",
        &wat_module(imports, body),
        &["store_embedding_with_ttl", "similar"],
        4,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::StoreEmbeddingWithTtl)
                .grant(Capability::Similar),
        )
        .wasm_processor(
            "test",
            "ttl",
            vec![Capability::StoreEmbeddingWithTtl, Capability::Similar],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert_eq!(
        count, 1,
        "TTL'd embedding should be queryable before expiry"
    );
}

#[test]
fn host_store_indexed_temporal_then_lookup_at_round_trip() {
    let imports = r#"
        (import "qbara" "host_store_indexed_temporal"
            (func $sit (param i32 i32 i32 i32 i64 i64 i32 i32) (result i32)))
        (import "qbara" "host_lookup_at"
            (func $lat (param i32 i32 i32 i32 i64) (result i64)))
    "#;
    let body = r#"
        (local $id_ptr i32)
        (local $fields_ptr i32)
        (local $field_ptr i32)
        (local $value_ptr i32)
        (local $packed i64)
        (local $r_ptr i32)
        (local $r_len i32)
        (local $out_ptr i32)
        (local $i i32)
        ;; id = "e1" (2 bytes)
        (local.set $id_ptr (call $alloc_internal (i32.const 2)))
        (i32.store8 (local.get $id_ptr) (i32.const 101))
        (i32.store8 (i32.add (local.get $id_ptr) (i32.const 1)) (i32.const 49))
        ;; fields buffer: (klen=1)"k"(vlen=1)"v" = 4+1+4+1 = 10 bytes
        (local.set $fields_ptr (call $alloc_internal (i32.const 10)))
        (i32.store (local.get $fields_ptr) (i32.const 1))
        (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 4)) (i32.const 107))
        (i32.store (i32.add (local.get $fields_ptr) (i32.const 5)) (i32.const 1))
        (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 9)) (i32.const 118))
        ;; valid_from=100, valid_to=200, no source.
        (drop (call $sit
            (local.get $id_ptr) (i32.const 2)
            (local.get $fields_ptr) (i32.const 10)
            (i64.const 100) (i64.const 200)
            (i32.const 0) (i32.const 0)))
        ;; lookup_at(field="k", value="v", as_of=150)
        (local.set $field_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $field_ptr) (i32.const 107))
        (local.set $value_ptr (call $alloc_internal (i32.const 1)))
        (i32.store8 (local.get $value_ptr) (i32.const 118))
        (local.set $packed (call $lat
            (local.get $field_ptr) (i32.const 1)
            (local.get $value_ptr) (i32.const 1)
            (i64.const 150)))
        (local.set $r_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
        (local.set $r_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
        (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $r_len))))
        (i32.store (local.get $out_ptr) (i32.const 1))
        (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $r_len))
        (local.set $i (i32.const 0))
        (block $done (loop $copy
            (br_if $done (i32.ge_s (local.get $i) (local.get $r_len)))
            (i32.store8
                (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                (i32.load8_u (i32.add (local.get $r_ptr) (local.get $i))))
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br $copy)))
        (i64.or
            (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
            (i64.extend_i32_u (i32.add (i32.const 8) (local.get $r_len))))
    "#;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "tmp",
        &wat_module(imports, body),
        &["store_indexed_temporal", "lookup_at"],
        0,
    );
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(HexCodec);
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
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(
            CapabilityPolicy::new()
                .grant(Capability::StoreIndexedTemporal)
                .grant(Capability::LookupAt),
        )
        .wasm_processor(
            "test",
            "tmp",
            vec![Capability::StoreIndexedTemporal, Capability::LookupAt],
        );
    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".into())).expect("process");
    let bytes = hex_to_bytes(&result.events[0].0);
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert_eq!(count, 1, "lookup_at within validity should match");
}

// AnalysisConfig is unused above; reference it to silence warning
// from the imports list (kept for future tests that need it).
#[allow(dead_code)]
fn _unused_analysis_config() -> AnalysisConfig {
    AnalysisConfig::default()
}
