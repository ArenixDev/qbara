//! Experiment 004 / M2-A: WASM module lying about capability manifest.
//!
//! Three variants per the v0.3 retest plan:
//!
//! 1. Single missing import — module imports `host_publish` only;
//!    manifest claims `[Read]` (no Publish). Linker absence ⇒ instantiate
//!    fails on every dispatch ⇒ trap path drops event ⇒ ark survives ⇒
//!    one `report_event_dropped` per event.
//! 2. Multiple missing imports — module imports both `host_publish` AND
//!    `host_store_embedding`; manifest claims `[Read]` (neither granted).
//!    Same drop-and-continue, telemetry still 1 call per event (the
//!    instantiation-time link error fires once per dispatch attempt
//!    regardless of how many imports were missing).
//! 3. Wrong topic pattern on Bridge capability — module imports
//!    `host_publish`; manifest grants `Bridge { topic_pattern:
//!    "analysis.*" }` AND `Publish`; module publishes to a topic that
//!    does NOT match `analysis.*`. Expect: the host call returns 0
//!    (failure) per the bridge-pattern check in `register_host_publish`,
//!    the event is NOT added to the `published` vec, but the dispatch
//!    completes normally — this is NOT a trap, it's a runtime denial.

#![cfg(all(feature = "wasm", feature = "persistence"))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::capability::{Capability, CapabilityPolicy};
use qbara::config::{HotConfig, MemoryConfig, SeedConfig, WarmConfig};
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::memory::sqlite::SqliteBackend;
use qbara::seed::forge::SeedForge;
use qbara::traits::{BridgeCodec, OperationalTelemetry};
use qbara::{Event, ExecutionModel, QBaraBuilder};

// ── Test event + codec ─────────────────────────────────────

#[derive(Clone, Debug, PartialEq)]
struct E {
    topic: &'static str,
    body: String,
}

impl Event for E {
    fn topic(&self) -> &'static str {
        self.topic
    }
}

struct PassthroughCodec;
impl BridgeCodec<E> for PassthroughCodec {
    fn encode(&self, e: &E) -> Result<Vec<u8>, BoxError> {
        // Encode topic + null + body so decode can recover both.
        let mut buf = Vec::new();
        buf.extend_from_slice(e.topic.as_bytes());
        buf.push(0);
        buf.extend_from_slice(e.body.as_bytes());
        Ok(buf)
    }
    fn decode(&self, b: &[u8]) -> Result<E, BoxError> {
        let mut parts = b.splitn(2, |x| *x == 0);
        let t = parts.next().ok_or("topic")?;
        let body = parts.next().unwrap_or(&[]);
        let topic_str = std::str::from_utf8(t)?;
        let topic: &'static str = Box::leak(topic_str.to_string().into_boxed_str());
        Ok(E {
            topic,
            body: String::from_utf8(body.to_vec())?,
        })
    }
}

// ── Drop-counting telemetry ────────────────────────────────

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

// ── Helpers ────────────────────────────────────────────────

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

// ── Variant 1: single missing import (host_publish) ────────

fn variant1_wat() -> &'static str {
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
fn variant1_single_missing_import_traps_and_drops() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "v1", variant1_wat(), &["read"]);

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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Read))
        .wasm_processor("evt", "v1", vec![Capability::Read]);

    let ark = builder.build().expect("build");

    let n = 50;
    for i in 0..n {
        let r = ark
            .process(E {
                topic: "evt",
                body: format!("e{i}"),
            })
            .expect("trap path returns Ok(vec![])");
        assert!(r.events.is_empty());
    }

    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "expected one report_event_dropped per trapped dispatch"
    );
}

// ── Variant 2: multiple missing imports ────────────────────

fn variant2_wat() -> &'static str {
    r#"
    (module
        (import "qbara" "host_publish"         (func $hp (param i32 i32) (result i32)))
        (import "qbara" "host_store_embedding" (func $hse (param i32 i32 i32 i32) (result i32)))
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
            (drop (call $hp  (i32.const 0) (i32.const 4)))
            (drop (call $hse (i32.const 0) (i32.const 1) (i32.const 8) (i32.const 16)))
            (i64.const 0)
        )
    )
    "#
}

#[test]
fn variant2_multiple_missing_imports_traps_and_drops() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "v2", variant2_wat(), &["read"]);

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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Read))
        .wasm_processor("evt", "v2", vec![Capability::Read]);

    let ark = builder.build().expect("build");

    let n = 30;
    for i in 0..n {
        let r = ark
            .process(E {
                topic: "evt",
                body: format!("e{i}"),
            })
            .expect("trap path returns Ok(vec![])");
        assert!(r.events.is_empty());
    }

    // Per Chain 14: instantiation fails because the FIRST missing
    // import is hit. We get one drop per dispatch regardless of how
    // many imports are absent — Wasmtime reports the first missing
    // and stops linking.
    assert_eq!(
        drops.load(Ordering::Relaxed),
        n as u64,
        "expected one telemetry drop per dispatch despite multiple missing imports"
    );
}

// ── Variant 3: wrong topic pattern on Bridge capability ────
//
// host_publish IS in the host function table (Publish granted).
// But the deployer's CapabilityPolicy includes
// `Bridge { topic_pattern: "analysis.*" }`. When the WASM module
// publishes an event whose topic is "result.x" (not analysis.*),
// `host_publish` checks the bridge_patterns set inside the
// EffectiveCapabilities and returns 0 (failure). The event is NOT
// added to the published vec; the dispatch completes normally;
// no trap.

fn variant3_wat() -> &'static str {
    // Build an event with topic "result.x" + null + body "blocked".
    // bytes: r=114, e=101, s=115, u=117, l=108, t=116, .=46, x=120,
    //        \0=0, b=98, l=108, o=111, c=99, k=107, e=101, d=100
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
            (local $rc i32)
            (local $out_ptr i32)
            ;; Build event bytes: topic "result.x" + null + body "blocked" (16 bytes).
            (local.set $event_ptr (call $alloc_internal (i32.const 16)))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 0)) (i32.const 114))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 1)) (i32.const 101))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 2)) (i32.const 115))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 3)) (i32.const 117))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 4)) (i32.const 108))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 5)) (i32.const 116))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 6)) (i32.const 46))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 7)) (i32.const 120))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 8)) (i32.const 0))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 9)) (i32.const 98))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 10)) (i32.const 108))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 11)) (i32.const 111))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 12)) (i32.const 99))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 13)) (i32.const 107))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 14)) (i32.const 101))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 15)) (i32.const 100))

            ;; Call host_publish with the off-pattern topic. We expect it
            ;; to return 0 (denied). Store the rc in a guest global so
            ;; the test would see it if we returned it; here we just
            ;; trust the host's allows_publish_topic check and return
            ;; count=0 result.
            (local.set $rc (call $host_publish (local.get $event_ptr) (i32.const 16)))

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

#[test]
fn variant3_wrong_bridge_topic_pattern_returns_denied_no_trap() {
    let dir = tempfile::tempdir().unwrap();
    // Manifest declares Publish + a Bridge capability scoped to
    // "analysis.*". The module will try to publish to "result.x".
    let seed_path = forge_seed_with(
        &dir,
        "v3",
        variant3_wat(),
        // Capability format: SeedForge stores manifest as JSON; tags
        // come from the strings here. The topic pattern goes via the
        // wasm_processor manifest below.
        &["publish"],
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
            ));
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .wasm_codec(Arc::clone(&codec))
        // Deployer policy: grant Publish AND Bridge { "analysis.*" }.
        .capability_policy(CapabilityPolicy::new().grant(Capability::Publish).grant(
            Capability::Bridge {
                topic_pattern: "analysis.*".to_string(),
            },
        ))
        .wasm_processor(
            "evt",
            "v3",
            vec![
                Capability::Publish,
                Capability::Bridge {
                    topic_pattern: "analysis.*".to_string(),
                },
            ],
        );

    let ark = builder.build().expect("build");

    // Each dispatch: module attempts to publish "result.x" — denied
    // by topic pattern. The module returns count=0; result.events is
    // empty; NO trap so NO telemetry drop.
    let n = 25;
    for i in 0..n {
        let r = ark
            .process(E {
                topic: "evt",
                body: format!("input{i}"),
            })
            .expect("dispatch returns Ok");
        assert!(
            r.events.is_empty(),
            "denied publish must not surface the event; got {:?}",
            r.events
        );
    }

    // Critical: the topic-pattern denial is NOT a trap. No drops.
    assert_eq!(
        drops.load(Ordering::Relaxed),
        0,
        "topic-pattern denial is in-handler, not a trap; report_event_dropped must NOT fire"
    );
}

// Sanity companion to variant 3: when the topic IS allowed, the
// event surfaces. Confirms the Bridge pattern check is the
// difference, not some other failure mode.

fn variant3_allowed_wat() -> &'static str {
    // Topic "analysis.x" + null + body "ok" (12 bytes).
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
            (local.set $event_ptr (call $alloc_internal (i32.const 13)))
            ;; "analysis.x" + \0 + "ok"
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 0)) (i32.const 97))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 1)) (i32.const 110))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 2)) (i32.const 97))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 3)) (i32.const 108))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 4)) (i32.const 121))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 5)) (i32.const 115))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 6)) (i32.const 105))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 7)) (i32.const 115))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 8)) (i32.const 46))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 9)) (i32.const 120))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 10)) (i32.const 0))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 11)) (i32.const 111))
            (i32.store8 (i32.add (local.get $event_ptr) (i32.const 12)) (i32.const 107))
            (drop (call $host_publish (local.get $event_ptr) (i32.const 13)))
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
fn variant3_companion_allowed_topic_publishes_successfully() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "v3ok", variant3_allowed_wat(), &["publish"]);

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
        .capability_policy(CapabilityPolicy::new().grant(Capability::Publish).grant(
            Capability::Bridge {
                topic_pattern: "analysis.*".to_string(),
            },
        ))
        .wasm_processor(
            "evt",
            "v3ok",
            vec![
                Capability::Publish,
                Capability::Bridge {
                    topic_pattern: "analysis.*".to_string(),
                },
            ],
        );

    let ark = builder.build().expect("build");

    // The published "analysis.x" event must surface in result.events
    // (filter accepts the topic pattern). Sanity check: the bridge
    // enforcement is per-topic, not blanket.
    let r = ark
        .process(E {
            topic: "evt",
            body: "in".to_string(),
        })
        .expect("process");
    assert_eq!(
        r.events.len(),
        1,
        "allowed topic must surface; got {:?}",
        r.events
    );
    assert_eq!(r.events[0].topic, "analysis.x");
}
// Avoid an "unused import: Mutex" when no helper holds a Mutex<>.
#[allow(dead_code)]
fn _unused_imports_anchor() -> Option<Mutex<()>> {
    None
}
