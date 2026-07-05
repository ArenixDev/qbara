//! Experiment 004 / M3-C: WASM aggressive allocation behavior.
//!
//! Per Chain 18 / Contract.max_wasm_memory (F-V03-4 fix): every
//! WASM Store is built with a `wasmtime::StoreLimits` that caps
//! linear-memory growth at `max_wasm_memory` bytes (default 64 MB
//! per Contract::defaults()). A `memory.grow` call that would
//! exceed the cap returns -1, and the module's subsequent
//! `unreachable` (or any bad access) traps. The trap path drops
//! the event and continues per Chain 18.
//!
//! Variants:
//!
//! 1. **Tight memory cap** (1 MB) + module grows 16 pages (1 MB)
//!    per dispatch + treats grow == -1 as a trap via `unreachable`.
//!    The first dispatch lands inside the cap; subsequent dispatches
//!    accumulate growth WITHIN a single Store (Store is rebuilt per
//!    dispatch though, so each dispatch starts fresh). To trigger
//!    OOM we run the grow in a loop within one dispatch until the
//!    cap is hit.
//! 2. **Tight fuel** (100 instructions) traps on fuel before
//!    memory grows; confirms fuel is independent of memory cap.

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::capability::{Capability, CapabilityPolicy};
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

fn forge_seed_with(dir: &tempfile::TempDir, module_name: &str, wat: &str) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{module_name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 0,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(&[]);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

// Aggressive-grow module: in a tight loop, grows 16 pages (1 MB) at
// a time. When memory.grow returns -1 (cap exceeded) the module
// hits `unreachable`, traps, and the event is dropped per Chain 18.

fn aggressive_grow_until_oom_wat() -> &'static str {
    r#"
    (module
        (memory (export "memory") 1)
        (func (export "qbara_alloc") (param $size i32) (result i32)
            (i32.const 0)
        )
        (func (export "qbara_free") (param i32) (param i32))
        (func (export "qbara_handle") (param i32) (param i32) (result i64)
            (local $grew i32)
            (loop $grow
                (local.set $grew (memory.grow (i32.const 16)))
                ;; If grow returned -1 (cap reached), trap.
                (if (i32.eq (local.get $grew) (i32.const -1))
                    (then (unreachable))
                )
                (br $grow)
            )
            (unreachable)
        )
    )
    "#
}

#[test]
fn variant1_memory_cap_traps_on_grow_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "agg", aggressive_grow_until_oom_wat());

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
            // Plenty of fuel — we want to test memory, not fuel.
            max_cpu_fuel: Some(10_000_000),
            // 1 MB memory cap: the loop grows 1 MB per iteration; first
            // grow takes us from 64KB up to 1MB+64KB which exceeds the
            // cap, so memory.grow returns -1 and the module's
            // (unreachable) fires.
            max_wasm_memory: Some(1024 * 1024),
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
        .wasm_processor("evt", "agg", vec![]);

    let ark = builder.build().expect("build");

    // Each dispatch starts with a fresh Store (Chain 18 / D-Wasm-8).
    // The aggressive-grow loop hits the 1 MB cap, memory.grow
    // returns -1, the module traps, the event is dropped.
    let n = 25;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    // F-V03-4 fix: every dispatch traps because memory.grow caps out.
    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "F-V03-4 fix: every dispatch must trap on memory cap"
    );
}

// Sanity companion: with a generous memory cap, the SAME aggressive-grow
// module would run forever — but we have fuel in play. So with a
// modest fuel budget AND a generous memory cap, the module traps on
// fuel before it traps on memory. Confirms the two limits are
// independent and the smaller binds.

#[test]
fn variant1_companion_generous_memory_cap_uses_fuel_as_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "agg-fuel-bound", aggressive_grow_until_oom_wat());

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
            // Modest fuel: the loop hits fuel exhaustion well before
            // it could ever hit the 256 MB memory cap.
            max_cpu_fuel: Some(50),
            max_wasm_memory: Some(256 * 1024 * 1024),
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
        .wasm_processor("evt", "agg-fuel-bound", vec![]);

    let ark = builder.build().expect("build");

    let n = 10;
    for _ in 0..n {
        let r = ark.process(E("x".into())).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    assert_eq!(drops.load(Ordering::Relaxed), n as u64);
}

// Variant 2: same module, tight fuel. memory.grow itself takes some
// fuel, plus the surrounding handler instructions. With fuel = 100,
// we exhaust before the grow completes 16 pages.

#[test]
fn variant2_tight_fuel_traps_before_oom() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "agg-fueled", agg_grow_with_loop_wat());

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
            // Tight fuel: the loop blows it before memory grows.
            max_cpu_fuel: Some(100),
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
        .wasm_processor("evt", "agg-fueled", vec![]);

    let ark = builder.build().expect("build");

    let n = 30;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok on trap");
        assert!(r.events.is_empty());
    }

    // Fuel traps before memory grow can run; every dispatch drops.
    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "tight fuel must trap each dispatch before it can grow memory"
    );
}

// Aggressive grow with a runaway loop: confirms fuel as the
// effective resource cap today.
fn agg_grow_with_loop_wat() -> &'static str {
    r#"
    (module
        (memory (export "memory") 1)
        (func (export "qbara_alloc") (param $size i32) (result i32)
            (i32.const 0)
        )
        (func (export "qbara_free") (param i32) (param i32))
        (func (export "qbara_handle") (param i32) (param i32) (result i64)
            ;; Spin so fuel runs out before the (memory.grow) below
            ;; would even start.
            (loop $forever
                (br $forever)
            )
            (drop (memory.grow (i32.const 64)))
            (i64.const 0)
        )
    )
    "#
}
