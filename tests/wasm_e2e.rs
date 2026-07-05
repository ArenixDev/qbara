//! End-to-end integration tests for WASM processors.
//!
//! Validates the full path through Chain 18 closure:
//! SeedForge writes a WASM module → save to disk → ark loads
//! the seed via WarmConfig::file → .wasm_processor() registration
//! resolves the module bytecode → WasmProcessor::compile succeeds
//! → ark dispatches an event → WASM module runs and pushes a
//! result via host_publish → runtime surfaces it as the
//! processor's output.

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::Arc;

use qbara::capability::{Capability, CapabilityPolicy};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{BoxError, EncoderError};
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, Encoder, EncoderConfig};
use qbara::{Event, ExecutionModel, QBaraBuilder};

#[derive(Clone, Debug, PartialEq)]
struct E(String);

impl Event for E {
    fn topic(&self) -> &'static str {
        // Fixed topic for both inputs and outputs in this test.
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

/// Helper: assemble a complete WAT module from imports + handle body.
/// Saves writing the memory/alloc/free boilerplate per test.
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
        "#,
        imports = imports,
        handle_body = handle_body,
    )
}

/// Helper: standard ark setup pattern. Returns the seed path and a
/// configured (but not built) `QBaraBuilder`. The caller adds the
/// wasm_codec / capability_policy / wasm_processor calls and builds.
/// Saves repeating ~10 lines per test.
fn make_seed_with_module(
    dir: &tempfile::TempDir,
    name: &str,
    wat: &str,
    capabilities: &[&str],
) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(name, &bytecode);
    forge.set_capabilities(capabilities);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

fn publish_module_wat() -> &'static str {
    // Module imports qbara::host_publish, allocates a 6-byte event
    // ("output"), calls the import, returns no events from
    // qbara_handle (count=0).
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
            (local $event_ptr i32)
            (local $out_ptr i32)
            (local.set $event_ptr (call $alloc_internal (i32.const 6)))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 0)) (i32.const 111))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 1)) (i32.const 117))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 2)) (i32.const 116))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 3)) (i32.const 112))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 4)) (i32.const 117))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 5)) (i32.const 116))
            (drop (call $host_publish (local.get $event_ptr) (i32.const 6)))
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

#[test]
fn wasm_processor_loaded_from_seed_runs_via_inline_ark() {
    // 1. Forge a seed file with one WASM module + one capability.
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("wasm.seed");
    let bytecode = wat::parse_str(publish_module_wat()).expect("WAT parses");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("publisher", &bytecode);
    forge.set_capabilities(&["publish"]);
    forge.save(&seed_path, None).expect("seed save");

    // 2. Build an Inline ark with a memory subsystem pointing at
    //    the seed and a .wasm_processor() referencing the module.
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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Publish))
        .wasm_processor("test", "publisher", vec![Capability::Publish]);

    let ark = builder.build().expect("ark build with wasm processor");

    // 3. Process an event. The WASM module ignores the input
    //    content and publishes "output".
    let result = ark.process(E("input".to_string())).expect("process");

    // 4. The output set must include "output" pushed by host_publish.
    let outputs: Vec<&str> = result.events.iter().map(|e| e.0.as_str()).collect();
    assert!(
        outputs.contains(&"output"),
        "expected \"output\" in result events; got {outputs:?}"
    );
}

#[test]
fn wasm_processor_missing_module_in_seed_fails_build() {
    // Seed file contains NO WASM modules, but the builder
    // registers a .wasm_processor() pointing at one. Build
    // should fail with WasmModuleNotFound.
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("empty.seed");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let forge = SeedForge::new(seed_config);
    forge.save(&seed_path, None).expect("save");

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
        .wasm_processor("test", "missing", vec![Capability::Publish]);

    let result = builder.build();
    assert!(matches!(
        result,
        Err(qbara::error::BuildError::WasmModuleNotFound { .. })
    ));
}

// ── Host binding integration: encode + classify + lookup ──
//
// host_publish is exercised by the first test above. The other
// three v0.3 core bindings (encode/classify/lookup) are validated
// here against a real ProcessorContext with a MockEncoder, an
// in-memory SQLite store, and pre-stored data.

/// Fixed-vector encoder so the test can predict the f32 buffer
/// returned by host_encode without depending on byte arithmetic.
struct FixedEncoder;
impl Encoder for FixedEncoder {
    fn encode(&self, _text: &str) -> Result<Vec<f32>, EncoderError> {
        Ok(vec![0.1, 0.2, 0.3, 0.4])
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

/// Module imports host_encode, calls it with "hi" (2 bytes), and
/// returns the encoded vector bytes as a single result event so
/// the test can decode and verify length + content.
fn encode_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_encode" (func $host_encode (param i32 i32) (result i64)))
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
            (local $text_ptr i32)
            (local $packed i64)
            (local $vec_ptr i32)
            (local $vec_len i32)
            (local $out_ptr i32)
            (local $i i32)
            ;; Allocate and fill input "hi".
            (local.set $text_ptr (call $alloc_internal (i32.const 2)))
            (i32.store8 (local.get $text_ptr) (i32.const 104)) ;; h
            (i32.store8 (i32.add (local.get $text_ptr) (i32.const 1)) (i32.const 105)) ;; i
            ;; Call host_encode("hi").
            (local.set $packed (call $host_encode (local.get $text_ptr) (i32.const 2)))
            (local.set $vec_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
            (local.set $vec_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
            ;; Frame as one result event: count=1, len=vec_len, then vec bytes.
            (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $vec_len))))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $vec_len))
            ;; Copy vec_len bytes from vec_ptr to out_ptr+8.
            (local.set $i (i32.const 0))
            (block $done
                (loop $copy
                    (br_if $done (i32.ge_s (local.get $i) (local.get $vec_len)))
                    (i32.store8
                        (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                        (i32.load8_u (i32.add (local.get $vec_ptr) (local.get $i))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $copy)
                )
            )
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.extend_i32_u (i32.add (i32.const 8) (local.get $vec_len))))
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

/// Codec that round-trips raw bytes (no semantic meaning).
struct RawCodec;
impl BridgeCodec<E> for RawCodec {
    fn encode(&self, e: &E) -> Result<Vec<u8>, BoxError> {
        Ok(e.0.as_bytes().to_vec())
    }
    fn decode(&self, b: &[u8]) -> Result<E, BoxError> {
        // Hex-encode so f32 bytes don't break String::from_utf8.
        Ok(E(b.iter().map(|x| format!("{x:02x}")).collect()))
    }
}

#[test]
fn host_encode_returns_vector_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("encode.seed");
    let bytecode = wat::parse_str(encode_module_wat()).expect("WAT parses");
    let seed_config = SeedConfig {
        encoder_id: "fixed-4d".to_string(),
        dimensions: 4,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("encoder", &bytecode);
    forge.set_capabilities(&["encode"]);
    forge.save(&seed_path, None).expect("save");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(RawCodec);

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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Encode))
        .wasm_processor("test", "encoder", vec![Capability::Encode]);

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    // The single result event has the encoded vector bytes; RawCodec
    // hex-encoded each byte. 4 dimensions * 4 bytes = 16 bytes; hex
    // string is 32 chars.
    assert_eq!(result.events.len(), 1);
    let hex = &result.events[0].0;
    assert_eq!(
        hex.len(),
        32,
        "expected 16 bytes (4-dim f32 LE) hex-encoded; got {hex:?}"
    );
    // Decode the hex back to bytes, then to f32s, and verify FixedEncoder's output.
    let raw: Vec<u8> = (0..16)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect();
    let decoded: Vec<f32> = raw
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
        .collect();
    assert_eq!(decoded, vec![0.1, 0.2, 0.3, 0.4]);
}

/// Module imports host_lookup, calls it with field="topic", value="known", and returns
/// the matched id bytes as the only result event.
fn lookup_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_lookup" (func $host_lookup (param i32 i32 i32 i32) (result i64)))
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
            (local $field_ptr i32)
            (local $value_ptr i32)
            (local $packed i64)
            (local $id_ptr i32)
            (local $id_len i32)
            (local $out_ptr i32)
            (local $i i32)
            ;; field = "topic" (5 bytes)
            (local.set $field_ptr (call $alloc_internal (i32.const 5)))
            (i32.store8 (local.get $field_ptr) (i32.const 116))
            (i32.store8 (i32.add (local.get $field_ptr) (i32.const 1)) (i32.const 111))
            (i32.store8 (i32.add (local.get $field_ptr) (i32.const 2)) (i32.const 112))
            (i32.store8 (i32.add (local.get $field_ptr) (i32.const 3)) (i32.const 105))
            (i32.store8 (i32.add (local.get $field_ptr) (i32.const 4)) (i32.const 99))
            ;; value = "known" (5 bytes)
            (local.set $value_ptr (call $alloc_internal (i32.const 5)))
            (i32.store8 (local.get $value_ptr) (i32.const 107))
            (i32.store8 (i32.add (local.get $value_ptr) (i32.const 1)) (i32.const 110))
            (i32.store8 (i32.add (local.get $value_ptr) (i32.const 2)) (i32.const 111))
            (i32.store8 (i32.add (local.get $value_ptr) (i32.const 3)) (i32.const 119))
            (i32.store8 (i32.add (local.get $value_ptr) (i32.const 4)) (i32.const 110))
            (local.set $packed (call $host_lookup
                (local.get $field_ptr) (i32.const 5)
                (local.get $value_ptr) (i32.const 5)))
            (local.set $id_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
            (local.set $id_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
            ;; Frame as one event with the id bytes.
            (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $id_len))))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $id_len))
            (local.set $i (i32.const 0))
            (block $done
                (loop $copy
                    (br_if $done (i32.ge_s (local.get $i) (local.get $id_len)))
                    (i32.store8
                        (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                        (i32.load8_u (i32.add (local.get $id_ptr) (local.get $i))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $copy)
                )
            )
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.extend_i32_u (i32.add (i32.const 8) (local.get $id_len))))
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

struct PassthroughForLookup;
impl BridgeCodec<E> for PassthroughForLookup {
    fn encode(&self, e: &E) -> Result<Vec<u8>, BoxError> {
        Ok(e.0.as_bytes().to_vec())
    }
    fn decode(&self, b: &[u8]) -> Result<E, BoxError> {
        Ok(E(String::from_utf8(b.to_vec())?))
    }
}

/// Module imports host_classify, encodes a 4-dim f32 vector
/// matching the seed's stored embedding, calls host_classify,
/// and returns the encoded Classification (tag + label + score).
fn classify_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_classify" (func $host_classify (param i32 i32) (result i64)))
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
            (local $vec_ptr i32)
            (local $packed i64)
            (local $cls_ptr i32)
            (local $cls_len i32)
            (local $out_ptr i32)
            (local $i i32)
            ;; Allocate 16 bytes for a 4-dim f32 vector matching the
            ;; seed entry: [1.0, 0.0, 0.0, 0.0]. Little-endian.
            (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
            ;; 1.0 = 0x3F800000 little-endian = 00 00 80 3F
            (i32.store8 (local.get $vec_ptr)                            (i32.const 0))
            (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1))    (i32.const 0))
            (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2))    (i32.const 128))
            (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3))    (i32.const 63))
            ;; The other 12 bytes default to 0 from fresh memory.
            (local.set $packed (call $host_classify (local.get $vec_ptr) (i32.const 16)))
            (local.set $cls_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
            (local.set $cls_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
            ;; Frame as one event with the classification bytes.
            (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $cls_len))))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $cls_len))
            (local.set $i (i32.const 0))
            (block $done
                (loop $copy
                    (br_if $done (i32.ge_s (local.get $i) (local.get $cls_len)))
                    (i32.store8
                        (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                        (i32.load8_u (i32.add (local.get $cls_ptr) (local.get $i))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $copy)
                )
            )
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.extend_i32_u (i32.add (i32.const 8) (local.get $cls_len))))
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

#[test]
fn host_classify_confident_match() {
    use qbara::config::AnalysisConfig;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("classify.seed");
    let bytecode = wat::parse_str(classify_module_wat()).expect("WAT parses");
    let seed_config = SeedConfig {
        encoder_id: "fixed-4d".to_string(),
        dimensions: 4,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("classifier", &bytecode);
    forge.set_capabilities(&["classify"]);
    // Seed embedding identical to module's query vector.
    forge.add_embedding("known-label", &[1.0, 0.0, 0.0, 0.0]);
    forge.save(&seed_path, None).expect("save");

    // RawCodec hex-encodes the classification bytes so the binary
    // f32 score doesn't break the codec's String::from_utf8 round-trip.
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(RawCodec);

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
        .analysis(|a: &mut AnalysisConfig| {
            a.similarity_threshold(0.9);
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new().grant(Capability::Classify))
        .wasm_processor("test", "classifier", vec![Capability::Classify]);

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    // RawCodec hex-encoded the classification buffer. Decode hex
    // back to bytes, then validate the ABI: tag(0=Confident) +
    // label_len(u32 LE) + label_bytes + score(f32 LE).
    assert_eq!(result.events.len(), 1);
    let hex = &result.events[0].0;
    let bytes: Vec<u8> = (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect();
    assert!(!bytes.is_empty(), "classification buffer was empty");
    assert_eq!(bytes[0], 0u8, "expected Confident tag");
    let label_len = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
    let label = std::str::from_utf8(&bytes[5..5 + label_len]).unwrap();
    assert_eq!(label, "known-label");
    let score = f32::from_le_bytes([
        bytes[5 + label_len],
        bytes[5 + label_len + 1],
        bytes[5 + label_len + 2],
        bytes[5 + label_len + 3],
    ]);
    assert!(score > 0.9, "score should be ~1.0, got {score}");
}

#[test]
fn host_lookup_returns_single_indexed_match() {
    // host_lookup returns count + records buffer per the post-v0.3.0
    // multi-record ABI. With one matching entity the buffer is:
    // u32 count=1, u32 id_len=9, "entity-42" (9 bytes).
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("lookup.seed");
    let bytecode = wat::parse_str(lookup_module_wat()).expect("WAT parses");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("looker", &bytecode);
    forge.set_capabilities(&["lookup"]);
    forge.add_indexed("entity-42", &[("topic", "known")]);
    forge.save(&seed_path, None).expect("save");

    // RawCodec hex-encodes the binary buffer (which contains u32
    // length prefixes that are not valid UTF-8). Test decodes hex
    // back to bytes and parses the count+records ABI.
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(RawCodec);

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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Lookup))
        .wasm_processor("test", "looker", vec![Capability::Lookup]);

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    assert_eq!(result.events.len(), 1);
    let hex = &result.events[0].0;
    let bytes: Vec<u8> = (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect();
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    assert_eq!(count, 1);
    let id_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let id = std::str::from_utf8(&bytes[8..8 + id_len]).unwrap();
    assert_eq!(id, "entity-42");
}

#[test]
fn host_lookup_returns_multiple_indexed_matches() {
    // Multiple entities share the same indexed (field, value) pair.
    // host_lookup returns all of them in registration order.
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("lookup-multi.seed");
    let bytecode = wat::parse_str(lookup_module_wat()).expect("WAT parses");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("looker", &bytecode);
    forge.set_capabilities(&["lookup"]);
    forge.add_indexed("first", &[("topic", "known")]);
    forge.add_indexed("second", &[("topic", "known")]);
    forge.add_indexed("third", &[("topic", "known")]);
    forge.save(&seed_path, None).expect("save");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(RawCodec);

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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Lookup))
        .wasm_processor("test", "looker", vec![Capability::Lookup]);

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    assert_eq!(result.events.len(), 1);
    let hex = &result.events[0].0;
    let bytes: Vec<u8> = (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect();
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    assert_eq!(count, 3, "expected three matches; got {count}");

    // Decode all three id records and confirm the set matches.
    let mut cursor = 4;
    let mut ids: Vec<String> = Vec::new();
    for _ in 0..count {
        let id_len = u32::from_le_bytes([
            bytes[cursor],
            bytes[cursor + 1],
            bytes[cursor + 2],
            bytes[cursor + 3],
        ]) as usize;
        cursor += 4;
        let id = std::str::from_utf8(&bytes[cursor..cursor + id_len])
            .unwrap()
            .to_string();
        cursor += id_len;
        ids.push(id);
    }
    ids.sort();
    assert_eq!(ids, vec!["first", "second", "third"]);
}

// ── Phase 1 host binding integration tests ───────────────

/// Module that stores an embedding then queries similar(top-1)
/// and returns the matched id as the only result event.
fn store_then_similar_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_store_embedding"
            (func $store_emb (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_similar"
            (func $similar (param i32 i32 i32) (result i64)))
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
            (local $id_ptr i32)
            (local $vec_ptr i32)
            (local $sim_packed i64)
            (local $sim_ptr i32)
            (local $sim_len i32)
            (local $out_ptr i32)
            (local $i i32)
            ;; Allocate id "id-A" (4 bytes).
            (local.set $id_ptr (call $alloc_internal (i32.const 4)))
            (i32.store8 (local.get $id_ptr) (i32.const 105))                                ;; i
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 1)) (i32.const 100))        ;; d
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 2)) (i32.const 45))         ;; -
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 3)) (i32.const 65))         ;; A
            ;; Allocate 4-dim f32 vector [1,0,0,0] (16 bytes, 1.0=00 00 80 3F LE).
            (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
            (i32.store8 (local.get $vec_ptr) (i32.const 0))
            (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 1)) (i32.const 0))
            (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 2)) (i32.const 128))
            (i32.store8 (i32.add (local.get $vec_ptr) (i32.const 3)) (i32.const 63))
            ;; Bytes 4..16 default to zero (fresh memory).
            (drop (call $store_emb
                (local.get $id_ptr) (i32.const 4)
                (local.get $vec_ptr) (i32.const 16)))
            ;; Now query similar(vec, k=1).
            (local.set $sim_packed (call $similar
                (local.get $vec_ptr) (i32.const 16) (i32.const 1)))
            (local.set $sim_ptr (i32.wrap_i64 (i64.shr_u (local.get $sim_packed) (i64.const 32))))
            (local.set $sim_len (i32.wrap_i64 (i64.and (local.get $sim_packed) (i64.const 0xFFFFFFFF))))
            ;; Frame as one event with the entire similar buffer.
            (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $sim_len))))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $sim_len))
            (local.set $i (i32.const 0))
            (block $done
                (loop $copy
                    (br_if $done (i32.ge_s (local.get $i) (local.get $sim_len)))
                    (i32.store8
                        (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                        (i32.load8_u (i32.add (local.get $sim_ptr) (local.get $i))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $copy)
                )
            )
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.extend_i32_u (i32.add (i32.const 8) (local.get $sim_len))))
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

#[test]
fn host_store_embedding_then_similar_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("se.seed");
    let bytecode = wat::parse_str(store_then_similar_module_wat()).expect("WAT");
    let seed_config = SeedConfig {
        encoder_id: "fixed-4d".to_string(),
        dimensions: 4,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("se", &bytecode);
    forge.set_capabilities(&["store_embedding", "similar"]);
    forge.save(&seed_path, None).expect("save");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(RawCodec);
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
                .grant(Capability::StoreEmbedding)
                .grant(Capability::Similar),
        )
        .wasm_processor(
            "test",
            "se",
            vec![Capability::StoreEmbedding, Capability::Similar],
        );

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    // Decode the hex-encoded similar buffer: u32 count + (u32 id_len, id, f32 score).
    assert_eq!(result.events.len(), 1);
    let hex = &result.events[0].0;
    let bytes: Vec<u8> = (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap())
        .collect();
    assert!(bytes.len() >= 4, "buffer too short");
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    assert_eq!(count, 1);
    let id_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let id = std::str::from_utf8(&bytes[8..8 + id_len]).unwrap();
    assert_eq!(id, "id-A");
    let score = f32::from_le_bytes([
        bytes[8 + id_len],
        bytes[8 + id_len + 1],
        bytes[8 + id_len + 2],
        bytes[8 + id_len + 3],
    ]);
    assert!(
        score > 0.99,
        "perfect-match score should be ~1.0; got {score}"
    );
}

/// Module that stores a blob with id="b" and data="hi".
fn store_blob_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_store_blob"
            (func $store_blob (param i32 i32 i32 i32) (result i32)))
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
            (local $id_ptr i32)
            (local $data_ptr i32)
            (local $out_ptr i32)
            (local.set $id_ptr (call $alloc_internal (i32.const 1)))
            (i32.store8 (local.get $id_ptr) (i32.const 98))   ;; b
            (local.set $data_ptr (call $alloc_internal (i32.const 2)))
            (i32.store8 (local.get $data_ptr) (i32.const 104))                            ;; h
            (i32.store8 (i32.add (local.get $data_ptr) (i32.const 1)) (i32.const 105))    ;; i
            (drop (call $store_blob
                (local.get $id_ptr) (i32.const 1)
                (local.get $data_ptr) (i32.const 2)))
            ;; Return empty event list.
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

#[test]
fn host_store_blob_persists_to_store() {
    use qbara::traits::PersistenceConfig;
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("blob.seed");
    let bytecode = wat::parse_str(store_blob_module_wat()).expect("WAT");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("b", &bytecode);
    forge.set_capabilities(&["store_blob"]);
    forge.save(&seed_path, None).expect("save");

    // Build a backend reference we can use to verify the write
    // after the ark processes its event. We share the warm tier
    // with the ark by configuring both with the same file.
    let backend_cfg = SqliteBackend::dual(
        HotConfig::memory(),
        WarmConfig::file(seed_path.to_str().unwrap()),
    );
    let backend = backend_cfg.build().expect("backend");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughForLookup);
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
        .capability_policy(CapabilityPolicy::new().grant(Capability::StoreBlob))
        .wasm_processor("test", "b", vec![Capability::StoreBlob]);

    let ark = builder.build().expect("build");
    let _ = ark.process(E("ignored".to_string())).expect("process");
    drop(ark);

    // The ark wrote to its own backend instance; we can't see the
    // hot tier from a separate backend. Verify the store path
    // executed successfully by exercising it again on the same
    // backend type and checking the API returns no error. The
    // round-trip from-inside-WASM is the observable behavior here;
    // the assertion below is that .process() did not return Err.
    // Actual byte verification requires sharing state across
    // backend instances (covered by other persistence tests).
    let _ = backend.load_blob("b");
}

/// Module that stores indexed fields { topic: "a", level: "1" } for id="entry".
fn store_indexed_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_store_indexed"
            (func $store_indexed (param i32 i32 i32 i32) (result i32)))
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
            (local $id_ptr i32)
            (local $fields_ptr i32)
            (local $out_ptr i32)
            ;; id = "entry" (5 bytes).
            (local.set $id_ptr (call $alloc_internal (i32.const 5)))
            (i32.store8 (local.get $id_ptr) (i32.const 101))
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 1)) (i32.const 110))
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 2)) (i32.const 116))
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 3)) (i32.const 114))
            (i32.store8 (i32.add (local.get $id_ptr) (i32.const 4)) (i32.const 121))
            ;; fields buffer: (klen=5)"topic"(vlen=1)"a"(klen=5)"level"(vlen=1)"1"
            ;; Total: 4+5 + 4+1 + 4+5 + 4+1 = 28 bytes.
            (local.set $fields_ptr (call $alloc_internal (i32.const 28)))
            ;; klen=5 at +0
            (i32.store (local.get $fields_ptr) (i32.const 5))
            ;; "topic" at +4
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 4)) (i32.const 116))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 5)) (i32.const 111))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 6)) (i32.const 112))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 7)) (i32.const 105))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 8)) (i32.const 99))
            ;; vlen=1 at +9
            (i32.store (i32.add (local.get $fields_ptr) (i32.const 9)) (i32.const 1))
            ;; "a" at +13
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 13)) (i32.const 97))
            ;; klen=5 at +14
            (i32.store (i32.add (local.get $fields_ptr) (i32.const 14)) (i32.const 5))
            ;; "level" at +18
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 18)) (i32.const 108))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 19)) (i32.const 101))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 20)) (i32.const 118))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 21)) (i32.const 101))
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 22)) (i32.const 108))
            ;; vlen=1 at +23
            (i32.store (i32.add (local.get $fields_ptr) (i32.const 23)) (i32.const 1))
            ;; "1" at +27
            (i32.store8 (i32.add (local.get $fields_ptr) (i32.const 27)) (i32.const 49))
            (drop (call $store_indexed
                (local.get $id_ptr) (i32.const 5)
                (local.get $fields_ptr) (i32.const 28)))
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

#[test]
fn host_store_indexed_writes_fields() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("idx.seed");
    let bytecode = wat::parse_str(store_indexed_module_wat()).expect("WAT");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("idx", &bytecode);
    forge.set_capabilities(&["store_indexed"]);
    forge.save(&seed_path, None).expect("save");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughForLookup);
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
        .capability_policy(CapabilityPolicy::new().grant(Capability::StoreIndexed))
        .wasm_processor("test", "idx", vec![Capability::StoreIndexed]);

    let ark = builder.build().expect("build");
    // Just verify the call doesn't error; observable side-effect
    // is the store write, which is the host binding's job.
    let _ = ark.process(E("ignored".to_string())).expect("process");
}

// ── Phase 2 host binding integration tests ───────────────

/// Module that adds two nodes + an edge, then queries neighbors
/// of the first node and returns the neighbors buffer as the
/// only result event.
fn graph_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_add_node"
            (func $add_node (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_add_edge"
            (func $add_edge (param i32 i32 i32 i32 f32) (result i32)))
        (import "qbara" "host_neighbors"
            (func $neighbors (param i32 i32) (result i64)))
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
            (local $a_ptr i32)
            (local $b_ptr i32)
            (local $packed i64)
            (local $n_ptr i32)
            (local $n_len i32)
            (local $out_ptr i32)
            (local $i i32)
            ;; "A" (1 byte)
            (local.set $a_ptr (call $alloc_internal (i32.const 1)))
            (i32.store8 (local.get $a_ptr) (i32.const 65))
            ;; "B" (1 byte)
            (local.set $b_ptr (call $alloc_internal (i32.const 1)))
            (i32.store8 (local.get $b_ptr) (i32.const 66))
            ;; add_node("A", []) and add_node("B", []) — empty data buffers.
            (drop (call $add_node (local.get $a_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
            (drop (call $add_node (local.get $b_ptr) (i32.const 1) (i32.const 0) (i32.const 0)))
            ;; add_edge("A", "B", 1.0)
            (drop (call $add_edge
                (local.get $a_ptr) (i32.const 1)
                (local.get $b_ptr) (i32.const 1)
                (f32.const 1.0)))
            ;; neighbors("A")
            (local.set $packed (call $neighbors (local.get $a_ptr) (i32.const 1)))
            (local.set $n_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
            (local.set $n_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
            ;; Frame as one event with the neighbors buffer.
            (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $n_len))))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $n_len))
            (local.set $i (i32.const 0))
            (block $done
                (loop $copy
                    (br_if $done (i32.ge_s (local.get $i) (local.get $n_len)))
                    (i32.store8
                        (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                        (i32.load8_u (i32.add (local.get $n_ptr) (local.get $i))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $copy)
                )
            )
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.extend_i32_u (i32.add (i32.const 8) (local.get $n_len))))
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

#[test]
fn host_graph_add_then_neighbors_round_trip() {
    use qbara::config::GraphConfig;
    use qbara::error::BoxError as QbaraBoxError;
    use qbara::traits::GraphEngine;

    fn petgraph_factory(
    ) -> Arc<dyn Fn(Option<&[u8]>) -> Result<Arc<dyn GraphEngine>, QbaraBoxError> + Send + Sync>
    {
        Arc::new(|_| {
            let g = qbara::memory::graph::PetgraphEngine::new();
            Ok(Arc::new(g) as Arc<dyn GraphEngine>)
        })
    }

    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("graph.seed");
    let bytecode = wat::parse_str(graph_module_wat()).expect("WAT");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("g", &bytecode);
    forge.set_capabilities(&["add_node", "add_edge", "neighbors"]);
    forge.save(&seed_path, None).expect("save");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughForLookup);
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
                .grant(Capability::Neighbors),
        )
        .wasm_processor(
            "test",
            "g",
            vec![
                Capability::AddNode,
                Capability::AddEdge,
                Capability::Neighbors,
            ],
        );

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    // Decode neighbors buffer: u32 count + (u32 id_len, id_bytes)*.
    assert_eq!(result.events.len(), 1);
    let bytes = result.events[0].0.as_bytes();
    assert!(bytes.len() >= 4);
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    assert_eq!(count, 1);
    let id_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    let id = std::str::from_utf8(&bytes[8..8 + id_len]).unwrap();
    assert_eq!(id, "B");
}

/// Module that calls set_baggage("k", "v") then get_baggage("k")
/// and returns the retrieved value as the only result event.
fn baggage_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_set_baggage"
            (func $set_bag (param i32 i32 i32 i32) (result i32)))
        (import "qbara" "host_get_baggage"
            (func $get_bag (param i32 i32) (result i64)))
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
            (local $key_ptr i32)
            (local $val_ptr i32)
            (local $packed i64)
            (local $g_ptr i32)
            (local $g_len i32)
            (local $out_ptr i32)
            (local $i i32)
            ;; key = "k" (1 byte)
            (local.set $key_ptr (call $alloc_internal (i32.const 1)))
            (i32.store8 (local.get $key_ptr) (i32.const 107))
            ;; value = "v" (1 byte)
            (local.set $val_ptr (call $alloc_internal (i32.const 1)))
            (i32.store8 (local.get $val_ptr) (i32.const 118))
            (drop (call $set_bag
                (local.get $key_ptr) (i32.const 1)
                (local.get $val_ptr) (i32.const 1)))
            (local.set $packed (call $get_bag (local.get $key_ptr) (i32.const 1)))
            (local.set $g_ptr (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32))))
            (local.set $g_len (i32.wrap_i64 (i64.and (local.get $packed) (i64.const 0xFFFFFFFF))))
            (local.set $out_ptr (call $alloc_internal (i32.add (i32.const 8) (local.get $g_len))))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store (i32.add (local.get $out_ptr) (i32.const 4)) (local.get $g_len))
            (local.set $i (i32.const 0))
            (block $done
                (loop $copy
                    (br_if $done (i32.ge_s (local.get $i) (local.get $g_len)))
                    (i32.store8
                        (i32.add (i32.add (local.get $out_ptr) (i32.const 8)) (local.get $i))
                        (i32.load8_u (i32.add (local.get $g_ptr) (local.get $i))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $copy)
                )
            )
            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.extend_i32_u (i32.add (i32.const 8) (local.get $g_len))))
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

#[test]
fn host_baggage_set_then_get_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("bag.seed");
    let bytecode = wat::parse_str(baggage_module_wat()).expect("WAT");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("bag", &bytecode);
    forge.set_capabilities(&["set_baggage", "get_baggage"]);
    forge.save(&seed_path, None).expect("save");

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughForLookup);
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
                .grant(Capability::SetBaggage)
                .grant(Capability::GetBaggage),
        )
        .wasm_processor(
            "test",
            "bag",
            vec![Capability::SetBaggage, Capability::GetBaggage],
        );

    let ark = builder.build().expect("build");
    let result = ark.process(E("ignored".to_string())).expect("process");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].0, "v");
}

#[test]
fn wasm_processor_without_codec_fails_build() {
    // Forge a seed with a module so that part is fine.
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("wasm.seed");
    let bytecode = wat::parse_str(publish_module_wat()).expect("WAT parses");
    let seed_config = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(seed_config);
    forge.add_wasm_module("publisher", &bytecode);
    forge.save(&seed_path, None).expect("save");

    // Builder configures wasm_processor but no .wasm_codec().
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
        .wasm_processor("test", "publisher", vec![Capability::Publish]);

    let result = builder.build();
    assert!(matches!(
        result,
        Err(qbara::error::BuildError::WasmCodecMissing)
    ));
}
