//! Experiment 004 / M3-D: Slow embedder behind host_encode.
//!
//! Per the retest plan: `host_encode` routed through an embedder
//! that takes 2s per call. Wall time should be ≥2s; fuel should NOT
//! be charged for the host call's wall time (Wasmtime fuel is per
//! WASM instruction, not per host time).
//!
//! Variants:
//! 1. Single dispatch with a 2-second embedder. Assert wall time
//!    ≥1.9s and ≤4s, ark completes successfully.
//! 2. 5 dispatches in a row. Assert wall time ≥9.5s (5 × ~2s) and
//!    ark survives all 5.

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use qbara::capability::{Capability, CapabilityPolicy};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{BoxError, EncoderError};
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, Encoder, EncoderConfig};
use qbara::{Event, ExecutionModel, QBaraBuilder};

const ENCODE_DELAY_MS: u64 = 2_000;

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

// Sleeps before returning to simulate a slow remote embedder.

struct SlowEncoder;

impl Encoder for SlowEncoder {
    fn encode(&self, _text: &str) -> Result<Vec<f32>, EncoderError> {
        std::thread::sleep(Duration::from_millis(ENCODE_DELAY_MS));
        Ok(vec![0.1, 0.2, 0.3, 0.4])
    }
    fn dimensions(&self) -> usize {
        4
    }
    fn encoder_id(&self) -> &str {
        "slow-4d"
    }
    fn weights_hash(&self) -> [u8; 32] {
        [0u8; 32]
    }
}

struct SlowEncoderConfig;

impl EncoderConfig for SlowEncoderConfig {
    fn build(&self) -> Result<Arc<dyn Encoder>, BoxError> {
        Ok(Arc::new(SlowEncoder))
    }
    fn encoder_id(&self) -> &str {
        "slow-4d"
    }
    fn dimensions(&self) -> usize {
        4
    }
}

// Module that calls host_encode once per dispatch and returns
// count=0. The fuel budget is small enough that if the host call
// time WERE counted as fuel, the dispatch would trap. The test
// confirms it doesn't.

fn slow_encode_module_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_encode"
            (func $host_encode (param i32 i32) (result i64)))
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
            (local $out_ptr i32)
            ;; Build a small text buffer "hi" (2 bytes).
            (local.set $text_ptr (call $alloc_internal (i32.const 2)))
            (i32.store8 (i32.add (local.get $text_ptr) (i32.const 0)) (i32.const 104))
            (i32.store8 (i32.add (local.get $text_ptr) (i32.const 1)) (i32.const 105))
            ;; Call host_encode. Returns packed (ptr, len).
            (local.set $packed (call $host_encode (local.get $text_ptr) (i32.const 2)))
            ;; Return count=0 result buffer.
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
        encoder_id: "slow-4d".to_string(),
        dimensions: 4,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(capabilities);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

fn build_ark() -> qbara::QBara<E> {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "slow", slow_encode_module_wat(), &["encode"]);
    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughCodec);

    let mut builder = QBaraBuilder::<E>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            // 5,000 fuel: enough for the WASM instructions
            // (host_encode call + small bump + return packing). If
            // host time WERE charged to fuel, 2 seconds of wall time
            // would exhaust this orders of magnitude over.
            max_cpu_fuel: Some(5_000),
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file(seed_path.to_str().unwrap()),
            ))
            .encoder(Arc::new(SlowEncoderConfig));
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new().grant(Capability::Encode))
        .wasm_processor("evt", "slow", vec![Capability::Encode]);

    builder.build().expect("build")
}

#[test]
fn variant1_single_dispatch_slow_encoder_succeeds_in_bounded_time() {
    let ark = build_ark();

    let t0 = Instant::now();
    let r = ark.process(E("input".to_string())).expect("Ok");
    let elapsed = t0.elapsed();

    assert!(r.events.is_empty(), "module returns count=0 explicitly");
    // Host time IS NOT charged to fuel; the dispatch completes
    // even though it took >>5,000 instruction-equivalents of wall
    // clock.
    assert!(
        elapsed >= Duration::from_millis(ENCODE_DELAY_MS - 100),
        "wall time should be ≥ ~{ENCODE_DELAY_MS}ms; got {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(ENCODE_DELAY_MS + 4_000),
        "wall time bounded; got {elapsed:?}"
    );
}

#[test]
fn variant2_five_dispatches_in_a_row_all_complete() {
    let ark = build_ark();

    let t0 = Instant::now();
    for i in 0..5 {
        let r = ark.process(E(format!("input{i}"))).expect("Ok");
        assert!(r.events.is_empty());
    }
    let elapsed = t0.elapsed();

    // 5 × ~2s = ~10s. Allow generous margin.
    assert!(
        elapsed >= Duration::from_millis(5 * ENCODE_DELAY_MS - 500),
        "5 dispatches each ~{ENCODE_DELAY_MS}ms: total ≥ ~{}ms; got {elapsed:?}",
        5 * ENCODE_DELAY_MS - 500
    );
    assert!(
        elapsed < Duration::from_millis(5 * ENCODE_DELAY_MS + 5_000),
        "5 dispatches bounded; got {elapsed:?}"
    );
}
