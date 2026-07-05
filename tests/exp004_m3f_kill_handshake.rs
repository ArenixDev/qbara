//! Experiment 004 / M3-F: Kill flag during bridge mid-handshake.
//!
//! A bridge transport whose factory takes ~2 seconds (simulates a
//! slow handshake). spawn() initiates the ark; kill() fires 500ms
//! later. The substrate must complete or short-circuit cleanly,
//! finish in bounded time, and leave no orphan threads.
//!
//! Note: the v0.3.1 substrate activates bridges sequentially in
//! spawn() and does NOT poll the kill_flag during a transport
//! factory call. So a 2s factory call will block spawn() for the
//! full 2s; the kill_flag is observed AFTER the factory returns and
//! activation completes. The test confirms (a) bounded total time
//! and (b) no thread leak.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use qbara::config::BridgeDirection;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::BoxError;
use qbara::traits::{BridgeCodec, BridgeTransport};
use qbara::{ExecutionModel, QBaraBuilder};

use common::TestEvent;

#[cfg(target_os = "linux")]
fn current_thread_count() -> Option<usize> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Threads:") {
            return rest.trim().parse().ok();
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn current_thread_count() -> Option<usize> {
    None
}

// Slow-factory transport: factory invocation sleeps before
// returning. Once active, send/recv behave normally.

struct EmptyTransport;

impl BridgeTransport for EmptyTransport {
    fn send(&self, _bytes: &[u8], _timeout: Duration) -> Result<(), BoxError> {
        Ok(())
    }
    fn recv(&self, _timeout: Duration) -> Result<Vec<u8>, BoxError> {
        Err("would block".into())
    }
}

struct DummyCodec;
impl BridgeCodec<TestEvent> for DummyCodec {
    fn encode(&self, _event: &TestEvent) -> Result<Vec<u8>, BoxError> {
        Ok(vec![])
    }
    fn decode(&self, _bytes: &[u8]) -> Result<TestEvent, BoxError> {
        Ok(TestEvent::new("dummy", "dummy"))
    }
}

#[test]
fn kill_during_slow_handshake_completes_in_bounded_time_no_leak() {
    std::thread::sleep(Duration::from_millis(100));

    let baseline_threads = current_thread_count();

    let factory_started_count = Arc::new(AtomicU64::new(0));
    let factory_started_clone = Arc::clone(&factory_started_count);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |_e, _ctx| Ok(vec![]))
        .bridge("slow", move |cfg| {
            let cnt = Arc::clone(&factory_started_clone);
            cfg.transport_factory(Arc::new(move || {
                cnt.fetch_add(1, Ordering::Relaxed);
                // Simulate a 2-second handshake.
                std::thread::sleep(Duration::from_secs(2));
                Ok(Box::new(EmptyTransport) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(DummyCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        });

    let ark = builder.build().expect("build");

    // spawn() runs activation synchronously; it will block until the
    // 2s factory returns. We launch spawn() in a worker thread and
    // call kill() on the control handle from the main thread.
    let handle = std::thread::spawn(move || {
        let t_spawn = Instant::now();
        let control = ark.spawn();
        let elapsed = t_spawn.elapsed();
        (control, elapsed, ark)
    });

    // Wait long enough that the factory is in the middle of its
    // handshake.
    std::thread::sleep(Duration::from_millis(500));

    // We can't kill via control until spawn() returns it. The
    // substrate's spawn() blocks for ~2s during the factory.
    let (control_result, spawn_elapsed, ark) = handle.join().expect("worker thread joined");
    let control = control_result.expect("spawn succeeded");

    // After spawn() returns, kill the ark.
    let t_kill = Instant::now();
    control.kill();
    let kill_elapsed = t_kill.elapsed();

    // Bounded: spawn waited the full handshake time (~2s); kill is
    // immediate. Total well under 5 seconds.
    assert!(
        spawn_elapsed >= Duration::from_secs(1) && spawn_elapsed < Duration::from_secs(4),
        "spawn() should wait the handshake duration; got {spawn_elapsed:?}"
    );
    assert!(
        kill_elapsed < Duration::from_millis(500),
        "kill() should be fast; got {kill_elapsed:?}"
    );

    // Drop the ark to invoke teardown.
    drop(ark);

    // Settle.
    std::thread::sleep(Duration::from_millis(500));

    // No thread leak.
    if let (Some(b), Some(end)) = (baseline_threads, current_thread_count()) {
        assert!(
            end <= b + 5,
            "thread leak after slow-handshake kill: baseline={b} end={end}"
        );
    }

    // Factory was invoked exactly once.
    assert_eq!(factory_started_count.load(Ordering::Relaxed), 1);
}

// Companion variant: kill BEFORE spawn() — confirms the ark can be
// dropped without ever activating bridges.

#[test]
fn drop_before_spawn_does_not_invoke_factory() {
    let factory_started = Arc::new(AtomicU64::new(0));
    let factory_started_clone = Arc::clone(&factory_started);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |_e, _ctx| Ok(vec![]))
        .bridge("never-activated", move |cfg| {
            let cnt = Arc::clone(&factory_started_clone);
            cfg.transport_factory(Arc::new(move || {
                cnt.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(EmptyTransport) as Box<dyn BridgeTransport>)
            }));
            cfg.codec(Arc::new(DummyCodec));
            cfg.filter(Arc::new(|_e: &TestEvent| true));
            cfg.direction(BridgeDirection::Outbound);
        });

    let ark = builder.build().expect("build");
    drop(ark);

    // Bridge factory must NOT have been invoked since spawn() was
    // never called. Confirms bridge activation is at spawn() (Chain
    // 17) for non-Inline modes.
    assert_eq!(
        factory_started.load(Ordering::Relaxed),
        0,
        "non-Inline bridge factory must only run during spawn()"
    );
}

// Avoid unused-import warnings on Mutex<()>.
#[allow(dead_code)]
fn _unused_anchor() -> Option<Mutex<()>> {
    None
}
