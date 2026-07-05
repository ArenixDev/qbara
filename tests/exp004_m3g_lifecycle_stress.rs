//! Experiment 004 / M3-G: Full lifecycle stress.
//!
//! Five variants per the v0.3 retest plan:
//!
//! 1. SingleThread, 100 cycles of build → spawn → publish → kill →
//!    drop. No thread leak.
//! 2. Inline, 200 cycles of build → process → drop. No thread leak.
//! 3. SingleThread, 100 cycles, no FD leak (via `/proc/self/fd`).
//! 4. SingleThread, 100 cycles, telemetry receives a callback per
//!    cycle (we use `report_event_count` from process()-side
//!    telemetry — but SingleThread does not fire that callback;
//!    instead we use processor-call counts as a per-cycle proxy).
//! 5. Engine reuse: confirm if the substrate reuses the
//!    wasmtime::Engine across cycles. The Engine is constructed in
//!    builder.rs:526 within build(), so a fresh build creates a
//!    fresh Engine. Confirms current behavior; updating to share
//!    across builders is a future optimization.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::contract::{Contract, IdlePolicy};
use qbara::traits::OperationalTelemetry;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{inline_contract, TestEvent};

#[cfg(target_os = "linux")]
fn current_thread_count() -> Option<usize> {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            for line in s.lines() {
                if let Some(rest) = line.strip_prefix("Threads:") {
                    return rest.trim().parse().ok();
                }
            }
            None
        })
}

#[cfg(target_os = "linux")]
fn current_fd_count() -> Option<usize> {
    std::fs::read_dir("/proc/self/fd").ok().map(|d| d.count())
}

#[cfg(not(target_os = "linux"))]
fn current_thread_count() -> Option<usize> {
    None
}
#[cfg(not(target_os = "linux"))]
fn current_fd_count() -> Option<usize> {
    None
}

// ── Variant 1: SingleThread × 100 cycles, no thread leak ──

#[test]
fn variant1_single_thread_100_cycles_no_thread_leak() {
    std::thread::sleep(Duration::from_millis(100));
    let baseline = current_thread_count();

    for i in 0..100 {
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .contract(Contract {
                idle_policy: IdlePolicy::AlwaysHot,
                ..Contract::defaults()
            })
            .processor("sensor.*", |_e, _ctx| Ok(vec![]));
        let ark = builder.build().expect("build");
        let publisher = ark.publisher().expect("publisher");
        let control = ark.spawn().expect("spawn");
        control.wait_ready(Duration::from_secs(2)).expect("ready");
        let _ = publisher.publish(TestEvent::new("sensor.t", &format!("{i}")));
        control.kill();
        drop(publisher);
        drop(ark);

        if i == 50 {
            if let (Some(b), Some(now)) = (baseline, current_thread_count()) {
                assert!(
                    now < b + 50,
                    "mid-test thread balloon: baseline={b} now={now}"
                );
            }
        }
    }

    std::thread::sleep(Duration::from_millis(200));
    if let (Some(b), Some(end)) = (baseline, current_thread_count()) {
        assert!(end <= b + 5, "thread leak: baseline={b} end={end}");
    }
}

// ── Variant 2: Inline × 200 cycles, no thread leak ──

#[test]
fn variant2_inline_200_cycles_no_thread_leak() {
    std::thread::sleep(Duration::from_millis(100));
    let baseline = current_thread_count();

    let counter = Arc::new(Mutex::new(0usize));
    for _ in 0..200 {
        let counter_clone = Arc::clone(&counter);
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::Inline)
            .contract(inline_contract())
            .processor("sensor.*", move |event, _ctx| {
                *counter_clone.lock().unwrap() += 1;
                Ok(vec![TestEvent::new("result", &event.data)])
            });
        let ark = builder.build().expect("build");
        let r = ark
            .process(TestEvent::new("sensor.t", "x"))
            .expect("process");
        assert_eq!(r.events.len(), 1);
        drop(ark);
    }

    assert_eq!(*counter.lock().unwrap(), 200);

    std::thread::sleep(Duration::from_millis(50));
    if let (Some(b), Some(end)) = (baseline, current_thread_count()) {
        assert!(
            end <= b + 3,
            "Inline cycles leaked threads: baseline={b} end={end}"
        );
    }
}

// ── Variant 3: SingleThread × 100 cycles, no FD leak ──

#[test]
fn variant3_single_thread_100_cycles_no_fd_leak() {
    std::thread::sleep(Duration::from_millis(100));
    let baseline_fds = current_fd_count();

    for i in 0..100 {
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .contract(Contract {
                idle_policy: IdlePolicy::AlwaysHot,
                ..Contract::defaults()
            })
            .processor("sensor.*", |_e, _ctx| Ok(vec![]));
        let ark = builder.build().expect("build");
        let publisher = ark.publisher().expect("publisher");
        let control = ark.spawn().expect("spawn");
        control.wait_ready(Duration::from_secs(2)).expect("ready");
        let _ = publisher.publish(TestEvent::new("sensor.t", &format!("{i}")));
        control.kill();
        drop(publisher);
        drop(ark);
    }

    std::thread::sleep(Duration::from_millis(200));
    if let (Some(b), Some(end)) = (baseline_fds, current_fd_count()) {
        assert!(
            end <= b + 5,
            "FD leak: baseline={b} end={end} (tolerance +5)"
        );
    }
}

// ── Variant 4: SingleThread × 100 cycles, telemetry per cycle ──
//
// SingleThread runtime fires `report_query_latency` from
// processor-call paths but doesn't fire `report_event_count`
// (that's an Inline-only call site, see builder.rs:840). We use a
// per-cycle processor-internal counter as the lifecycle proxy.

#[test]
fn variant4_single_thread_100_cycles_processor_runs_each_cycle() {
    let count = Arc::new(AtomicU64::new(0));
    for i in 0..100 {
        let count_clone = Arc::clone(&count);
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .contract(Contract {
                idle_policy: IdlePolicy::AlwaysHot,
                ..Contract::defaults()
            })
            .processor("sensor.*", move |_e, _ctx| {
                count_clone.fetch_add(1, Ordering::Relaxed);
                Ok(vec![])
            });
        let ark = builder.build().expect("build");
        let publisher = ark.publisher().expect("publisher");
        let control = ark.spawn().expect("spawn");
        control.wait_ready(Duration::from_secs(2)).expect("ready");
        let _ = publisher.publish(TestEvent::new("sensor.t", &format!("{i}")));

        // Wait for the runtime worker to drain.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let target = (i + 1) as u64;
        while std::time::Instant::now() < deadline {
            if count.load(Ordering::Relaxed) >= target {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        control.kill();
        drop(publisher);
        drop(ark);
    }

    assert_eq!(
        count.load(Ordering::Relaxed),
        100,
        "every cycle must process its event before kill"
    );
}

// ── Variant 5: Engine reuse documented ──
//
// The substrate currently constructs a fresh `wasmtime::Engine` on
// every call to `QBaraBuilder::build()` (see builder.rs around
// line 526). Reuse is feasible (Engine is `Clone` and shareable
// across Stores) and would amortize ~ms of init per build. This
// test simply documents the current behavior and exists so a
// future optimization (engine sharing) can extend it.
//
// Today: each build() creates a new Engine. We don't have an
// observable handle to compare; we just count successful builds
// to confirm no per-build leak (e.g., wasmtime caches accumulating
// in process memory).

#[test]
fn variant5_engine_reuse_status() {
    // 50 builds each holding a WASM-feature-free Inline ark. If
    // wasmtime engine init were leaking per build, this would
    // visibly grow. We sanity-check at the thread/FD level.
    std::thread::sleep(Duration::from_millis(100));
    let baseline_threads = current_thread_count();

    let mut last_built: Option<qbara::QBara<TestEvent>> = None;
    for _ in 0..50 {
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::Inline)
            .contract(inline_contract())
            .processor("sensor.*", |_e, _ctx| Ok(vec![]));
        let ark = builder.build().expect("build");
        last_built = Some(ark);
    }
    drop(last_built);

    std::thread::sleep(Duration::from_millis(50));
    if let (Some(b), Some(end)) = (baseline_threads, current_thread_count()) {
        assert!(
            end <= b + 3,
            "build cycles leaked threads: baseline={b} end={end}"
        );
    }
}
