//! Experiment 004 / M3-E: Memory backend exhaustion.
//!
//! A wrapper PersistenceBackend that returns Err after N writes.
//! Drives store_embedding through host_store_embedding 200 times;
//! first 100 succeed, last 100 return error to the WASM module.
//! Ark survives all 200 dispatches.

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
use qbara::traits::{BridgeCodec, OperationalTelemetry, PersistenceBackend, PersistenceConfig};
use qbara::types::IndexedResult;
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

// ── Wrapper backend that fails store_embedding after N calls ──

struct ExhaustingBackend {
    inner: Arc<dyn PersistenceBackend>,
    store_embedding_count: AtomicU64,
    fail_after: u64,
}

impl PersistenceBackend for ExhaustingBackend {
    fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), BoxError> {
        self.inner.store_blob(id, data)
    }
    fn load_blob(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError> {
        self.inner.load_blob(id)
    }
    fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), BoxError> {
        let n = self.store_embedding_count.fetch_add(1, Ordering::SeqCst) + 1;
        if n > self.fail_after {
            return Err(format!("simulated SQLITE_FULL at write #{n}").into());
        }
        self.inner.store_embedding(id, vector)
    }
    fn load_embedding(&self, id: &str) -> Result<Option<Vec<f32>>, BoxError> {
        self.inner.load_embedding(id)
    }
    fn nearest(
        &self,
        vector: &[f32],
        k: usize,
        prefix: Option<&str>,
    ) -> Result<Vec<(String, f32)>, BoxError> {
        self.inner.nearest(vector, k, prefix)
    }
    fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), BoxError> {
        self.inner.store_indexed(id, fields)
    }
    fn query_indexed(&self, field: &str, value: &str) -> Result<Vec<String>, BoxError> {
        self.inner.query_indexed(field, value)
    }
    fn load_indexed(&self, id: &str) -> Result<Option<Vec<(String, String)>>, BoxError> {
        self.inner.load_indexed(id)
    }
    fn store_indexed_temporal(
        &self,
        id: &str,
        fields: &[(&str, &str)],
        valid_from: Option<u64>,
        valid_to: Option<u64>,
        source_id: Option<&str>,
    ) -> Result<(), BoxError> {
        self.inner
            .store_indexed_temporal(id, fields, valid_from, valid_to, source_id)
    }
    fn query_indexed_at(
        &self,
        field: &str,
        value: &str,
        as_of: Option<u64>,
    ) -> Result<Vec<IndexedResult>, BoxError> {
        self.inner.query_indexed_at(field, value, as_of)
    }
    fn store_embedding_with_ttl(
        &self,
        id: &str,
        vector: &[f32],
        expires_at: u64,
    ) -> Result<(), BoxError> {
        self.inner.store_embedding_with_ttl(id, vector, expires_at)
    }
    fn delete(&self, id: &str) -> Result<(), BoxError> {
        self.inner.delete(id)
    }
    fn size_bytes(&self) -> u64 {
        self.inner.size_bytes()
    }
    fn entity_count(&self) -> usize {
        self.inner.entity_count()
    }
    fn load_wasm_module(&self, name: &str) -> Result<Option<Vec<u8>>, BoxError> {
        self.inner.load_wasm_module(name)
    }
}

struct ExhaustingConfig {
    inner: Arc<dyn PersistenceConfig>,
    fail_after: u64,
}

impl PersistenceConfig for ExhaustingConfig {
    fn build(&self) -> Result<Arc<dyn PersistenceBackend>, BoxError> {
        let inner = self.inner.build()?;
        Ok(Arc::new(ExhaustingBackend {
            inner,
            store_embedding_count: AtomicU64::new(0),
            fail_after: self.fail_after,
        }))
    }
}

// ── Telemetry recorder ─────────────────────────────────────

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

// ── WAT: each dispatch does one host_store_embedding call ──
//
// The module returns 1 if the call succeeded, 0 if it failed —
// encoded as a 1-byte event in the output. The test reads the
// event body to count successes vs failures.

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
        (func (export "qbara_handle") (param i32 i32) (result i64)
            (local $id_ptr i32)
            (local $vec_ptr i32)
            (local $rc i32)
            (local $out_ptr i32)
            ;; ID = 1-byte 'k'.
            (local.set $id_ptr (call $alloc_internal (i32.const 1)))
            (i32.store8 (local.get $id_ptr) (i32.const 107))
            ;; vector = 4 × f32 (16 bytes), all zeros.
            (local.set $vec_ptr (call $alloc_internal (i32.const 16)))
            ;; Call host_store_embedding.
            (local.set $rc
                (call $hse (local.get $id_ptr) (i32.const 1)
                           (local.get $vec_ptr) (i32.const 16)))

            ;; Build a 1-event output buffer with body = single byte
            ;; '0' or '1' indicating success.
            ;; layout: u32 count=1, u32 len=1, u8 body
            (local.set $out_ptr (call $alloc_internal (i32.const 9)))
            (i32.store (local.get $out_ptr) (i32.const 1))
            (i32.store
                (i32.add (local.get $out_ptr) (i32.const 4))
                (i32.const 1))
            (i32.store8
                (i32.add (local.get $out_ptr) (i32.const 8))
                (i32.add (i32.const 48) (local.get $rc)))

            (i64.or
                (i64.shl (i64.extend_i32_u (local.get $out_ptr)) (i64.const 32))
                (i64.const 9))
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

fn forge_seed_with(dir: &tempfile::TempDir, module_name: &str, wat: &str) -> std::path::PathBuf {
    let seed_path = dir.path().join(format!("{module_name}.seed"));
    let bytecode = wat::parse_str(wat).expect("WAT parses");
    let cfg = SeedConfig {
        encoder_id: "none".to_string(),
        dimensions: 4,
        schema_version: 1,
    };
    let mut forge = SeedForge::new(cfg);
    forge.add_wasm_module(module_name, &bytecode);
    forge.set_capabilities(&["write"]);
    forge.save(&seed_path, None).expect("save");
    seed_path
}

#[test]
fn variant1_backend_returns_err_after_n_writes_ark_survives() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = forge_seed_with(&dir, "se", store_embedding_module_wat());

    let codec: Arc<dyn BridgeCodec<E>> = Arc::new(PassthroughCodec);
    let drops = Arc::new(AtomicU64::new(0));
    let recorder = DropCounter {
        drops: Arc::clone(&drops),
    };

    let inner = SqliteBackend::dual(
        HotConfig::memory(),
        WarmConfig::file(seed_path.to_str().unwrap()),
    );
    let exhausting = Arc::new(ExhaustingConfig {
        inner,
        fail_after: 100,
    });

    let mut builder = QBaraBuilder::<E>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .memory(|m: &mut MemoryConfig| {
            m.persistence(exhausting);
        })
        .telemetry(|t| {
            t.operational(recorder);
        })
        .wasm_codec(Arc::clone(&codec))
        .capability_policy(CapabilityPolicy::new().grant(Capability::Write))
        .wasm_processor("evt", "se", vec![Capability::Write]);

    let ark = builder.build().expect("build");

    let mut successes = 0u64;
    let mut failures = 0u64;
    let n: u64 = 200;
    for i in 0..n {
        let r = ark.process(E(format!("e{i}"))).expect("Ok");
        // Each dispatch produces a single-event output where body is
        // '1' or '0' depending on success.
        assert_eq!(r.events.len(), 1);
        let body = &r.events[0].0;
        match body.as_str() {
            "1" => successes += 1,
            "0" => failures += 1,
            other => panic!("unexpected body: {other}"),
        }
    }

    assert_eq!(successes, 100, "first 100 stores succeed");
    assert_eq!(failures, 100, "next 100 stores fail with backend Err");
    assert_eq!(
        drops.load(Ordering::Relaxed),
        0,
        "backend errors propagate to the module return code, NOT as traps"
    );
}
