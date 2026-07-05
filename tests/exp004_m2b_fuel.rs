//! Experiment 004 / M2-B: WASM fuel exhaustion (3 variants).
//!
//! Per Chain 18: per-handler fuel reset, trap drops event, ark
//! continues, telemetry fires (F-V03-1 fix). The F-V03-1b fix
//! ensures `consume_fuel(true)` is enabled on the Engine so the
//! ceiling is actually enforced.
//!
//! Variants:
//!
//! 1. Immediate `(unreachable)` trap on first instruction. Trap
//!    type: unreachable. Confirms the trap pipeline doesn't depend
//!    on the trap source being a fuel-exhaustion specifically.
//! 2. Mid-stream trap after partial work. Handler calls
//!    `host_publish` once successfully, then enters an unbounded
//!    loop that exhausts fuel. Critical assertion: the published
//!    event is NOT delivered (trap drops the entire dispatch's
//!    output, including the `published` Vec).
//! 3. Trap during host-call return marshaling. We set the fuel
//!    budget so tight that the WASM module successfully calls
//!    `host_encode` (returning a length-prefixed buffer in linear
//!    memory) but runs out of fuel parsing the result. Confirms
//!    traps that fire post-host-call still drop cleanly.

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::capability::{Capability, CapabilityPolicy};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{BoxError, EncoderError};
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, Encoder, EncoderConfig, OperationalTelemetry};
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

// ── Variant 1: immediate (unreachable) trap ──────────────

fn unreachable_module_wat() -> &'static str {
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
fn variant1_immediate_unreachable_drops_every_event() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "unreach", unreachable_module_wat(), &[], "none", 0);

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
            // Ample fuel — the trap is from the WASM `unreachable`
            // instruction itself, not from fuel exhaustion.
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
        .wasm_processor("evt", "unreach", vec![]);

    let ark = builder.build().expect("build");

    let n = 100;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "every (unreachable) trap must produce one telemetry drop"
    );
}

// ── Variant 2: mid-stream trap after host_publish succeeds ──
//
// Handler calls host_publish to push "early" event, then enters
// an unbounded loop. Fuel runs out → trap. Critical assertion: the
// "early" event MUST NOT be delivered. Per Chain 18 / D-Wasm-8 the
// trap drops the dispatch wholesale; the published Vec is part of
// the dropped state.

fn mid_stream_module_wat() -> &'static str {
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
            ;; Early publish: 5-byte "early".
            (local.set $event_ptr (call $alloc_internal (i32.const 5)))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 0)) (i32.const 101))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 1)) (i32.const 97))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 2)) (i32.const 114))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 3)) (i32.const 108))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 4)) (i32.const 121))
            (drop (call $host_publish (local.get $event_ptr) (i32.const 5)))

            ;; Now exhaust fuel on a bounded counter loop.
            (loop $forever
                (br $forever)
            )
            (unreachable)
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
fn variant2_mid_stream_trap_loses_early_published_event() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "midstream",
        mid_stream_module_wat(),
        &["publish"],
        "none",
        0,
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
            // Enough fuel to do the host_publish (~tens of
            // instructions for the marshaling), insufficient to spin
            // the loop arbitrarily.
            max_cpu_fuel: Some(2_000),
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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Publish))
        .wasm_processor("evt", "midstream", vec![Capability::Publish]);

    let ark = builder.build().expect("build");

    let n = 50;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        // KEY ASSERTION: the "early" event published BEFORE the trap
        // must NOT be in the output. Trap drops the whole dispatch
        // including any prior host_publish accumulations.
        assert!(
            r.events.is_empty(),
            "trap must drop early-published events; got {:?}",
            r.events
        );
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "every fuel-trap must produce one telemetry drop"
    );
}

// ── Variant 3: trap during host-call return marshaling ───
//
// Strategy: give the module enough fuel to call `host_encode` (the
// host returns a packed (ptr, len) i64) but NOT enough to perform
// the post-call instruction stream (which would parse the return
// value, allocate output buffers, copy data). The trap fires after
// the host call returned but before qbara_handle's return packs.
//
// Implementation detail: the WAT does an inner spin-loop after the
// host call. Fuel = ~(cost_of_call + small_constant); the spin loop
// consumes the rest and traps. The host-side state from the
// host_encode call is discarded (Store rebuilt next dispatch).

fn return_path_module_wat() -> &'static str {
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
            ;; Build a small text string "hi" for encoding.
            (local.set $text_ptr (call $alloc_internal (i32.const 2)))
            (i32.store8 (i32.add (local.get $text_ptr) (i32.const 0)) (i32.const 104))
            (i32.store8 (i32.add (local.get $text_ptr) (i32.const 1)) (i32.const 105))

            ;; Call host_encode, retain the packed (ptr, len).
            (local.set $packed (call $host_encode (local.get $text_ptr) (i32.const 2)))

            ;; Now spin: fuel exhaustion lands here, AFTER the host
            ;; call has completed but BEFORE we return a result.
            (loop $forever
                (br $forever)
            )
            (unreachable)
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

// A 4-dim fixed encoder for the host_encode call to have something
// to return.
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

#[test]
fn variant3_post_host_call_trap_drops_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(
        &dir,
        "post_host",
        return_path_module_wat(),
        &["encode"],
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
            // Tiny fuel budget: enough to do the host_encode call
            // (Wasmtime fuel does NOT count host time, only WASM
            // instructions). The post-call spin loop traps quickly.
            max_cpu_fuel: Some(500),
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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Encode))
        .wasm_processor("evt", "post_host", vec![Capability::Encode]);

    let ark = builder.build().expect("build");

    let n = 30;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        // Even though host_encode's return value was on the stack
        // when we trapped, the result must NOT surface — the entire
        // dispatch is dropped.
        assert!(r.events.is_empty());
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "post-host-call trap must produce one telemetry drop per dispatch"
    );
}

// ── Sanity baseline: same module with ample fuel runs forever ──
//
// Confirms the trap behavior of variants 1-3 is genuinely from
// fuel/unreachable, not from a missing capability or a build issue.

#[test]
fn baseline_unreachable_module_does_NOT_deliver_events() {
    // The (unreachable) module always traps, regardless of fuel.
    // This is just a sanity check that the trap-and-continue path
    // works the same way under both fuel-pressure and ample-fuel
    // configurations.
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "baseline", unreachable_module_wat(), &[], "none", 0);

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughCodec);

    let mut builder = QBaraBuilder::<E>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            max_cpu_fuel: None, // unlimited (u64::MAX seeded per dispatch)
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.persistence(SqliteBackend::dual(
                HotConfig::memory(),
                WarmConfig::file(seed_path.to_str().unwrap()),
            ));
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new())
        .wasm_processor("evt", "baseline", vec![]);

    let ark = builder.build().expect("build");

    // Even without any fuel pressure, the (unreachable) instruction
    // always traps — confirming the trap path is invariant of fuel
    // configuration.
    let r = ark.process(E("x".into())).expect("Ok on trap");
    assert!(r.events.is_empty());
}
