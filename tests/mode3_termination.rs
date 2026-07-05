//! Mode 3: Termination adversarial tests (tests 10-16).
//!
//! Verify that kill, shutdown, and drop behave correctly under load,
//! with slow processors, after double invocation, and during rapid
//! publish+kill cycles. All timing assertions use generous 5s bounds.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use qbara::contract::{Contract, IdlePolicy};
use qbara::types::PublishResult;
use qbara::{ExecutionModel, QBaraBuilder};

use common::TestEvent;

fn always_hot_contract() -> Contract {
    Contract {
        idle_policy: IdlePolicy::AlwaysHot,
        ..Contract::defaults()
    }
}

// ── Test 10: kill under load, no deadlock ──────────────────────

#[test]
fn kill_under_load_no_deadlock() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(always_hot_contract())
        .processor("*", |_event, _ctx| {
            std::thread::sleep(Duration::from_millis(5));
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    // Let the runtime settle.
    std::thread::sleep(Duration::from_millis(50));

    // Rapidly publish 100 events.
    for i in 0..100 {
        let _ = publisher.publish(TestEvent::new("load.event", &i.to_string()));
    }

    // Kill immediately while events are queued/in-flight.
    control.kill();

    let start = Instant::now();
    ark.shutdown(Duration::from_secs(5)).expect("shutdown");
    let elapsed = start.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "kill under load must complete within 5s, took {:?}",
        elapsed
    );
}

// ── Test 11: drop publisher during processing, no hang ─────────

#[test]
fn drop_publisher_during_processing_no_hang() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(always_hot_contract())
        .processor("*", |_event, _ctx| {
            std::thread::sleep(Duration::from_millis(50));
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Publish some events, then drop the publisher.
    let _ = publisher.publish(TestEvent::new("sensor.a", "1"));
    let _ = publisher.publish(TestEvent::new("sensor.b", "2"));
    let _ = publisher.publish(TestEvent::new("sensor.c", "3"));
    drop(publisher);

    // The ark should still shut down cleanly after the publisher is gone.
    let start = Instant::now();
    ark.shutdown(Duration::from_secs(5)).expect("shutdown");
    let elapsed = start.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "shutdown after publisher drop must not hang, took {:?}",
        elapsed
    );
}

// ── Test 12: double shutdown is safe ───────────────────────────

#[test]
fn double_shutdown_safe() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(always_hot_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // First shutdown succeeds.
    ark.shutdown(Duration::from_secs(5))
        .expect("first shutdown");

    // Second shutdown must not panic. Result is irrelevant.
    let _result = ark.shutdown(Duration::from_secs(2));
}

// ── Test 13: publish after shutdown returns Dropped ────────────

#[test]
fn publish_after_shutdown_returns_dropped() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(always_hot_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Kill the ark, then attempt to publish.
    control.kill();
    ark.shutdown(Duration::from_secs(5)).expect("shutdown");

    let result = publisher.publish(TestEvent::new("test.post_mortem", "ghost"));
    assert_eq!(
        result,
        PublishResult::Dropped,
        "publish after kill+shutdown should return Dropped"
    );
}

// ── Test 14: kill not blocked by slow processor ────────────────

#[test]
fn kill_not_blocked_by_slow_processor() {
    let entered = Arc::new(AtomicUsize::new(0));
    let entered_clone = Arc::clone(&entered);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(always_hot_contract())
        .processor("*", move |_event, _ctx| {
            entered_clone.fetch_add(1, Ordering::SeqCst);
            // Simulate a very slow processor (10s).
            std::thread::sleep(Duration::from_secs(10));
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Send one event to engage the slow processor.
    let _ = publisher.publish(TestEvent::new("slow.task", "blocking"));

    // Wait until the processor has entered (started sleeping).
    let deadline = Instant::now() + Duration::from_secs(2);
    while entered.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }

    // kill() itself is non-blocking; it just sets a flag.
    let kill_start = Instant::now();
    control.kill();
    let kill_elapsed = kill_start.elapsed();

    assert!(
        kill_elapsed < Duration::from_secs(2),
        "kill() must return quickly regardless of slow processor, took {:?}",
        kill_elapsed
    );

    // Drop the ark. The runtime thread is blocked in the sleep, but
    // QBara::drop sets the kill flag and joins. The processor sleep will
    // eventually finish; we just verify the overall teardown is bounded.
    let drop_start = Instant::now();
    drop(ark);
    let drop_elapsed = drop_start.elapsed();

    // The processor sleep is 10s. The thread will finish its current
    // iteration and exit. We allow up to 12s total to be safe, but the
    // key assertion is that kill() itself returned instantly.
    assert!(
        drop_elapsed < Duration::from_secs(12),
        "drop after kill should eventually complete, took {:?}",
        drop_elapsed
    );
}

// ── Test 15: kill abandons queued events ───────────────────────

#[test]
fn kill_abandons_queued_events() {
    let processed = Arc::new(AtomicUsize::new(0));
    let processed_clone = Arc::clone(&processed);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(2))
        .contract(always_hot_contract())
        .processor("*", move |_event, _ctx| {
            // Each event takes 10ms to process.
            std::thread::sleep(Duration::from_millis(10));
            processed_clone.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Flood 1000 events into the queue.
    for i in 0..1000 {
        let _ = publisher.publish(TestEvent::new("flood.event", &i.to_string()));
    }

    // Kill immediately; most events should be abandoned.
    control.kill();
    // Drop the publisher so it no longer holds a channel sender.
    drop(publisher);

    // Drop the ark to close the inbound channel and join threads.
    // QBara::drop sets the kill flag and drops inbound_tx, which
    // causes worker recv to return Disconnected, exiting the loop.
    let start = Instant::now();
    drop(ark);
    let elapsed = start.elapsed();

    let count = processed.load(Ordering::SeqCst);

    assert!(
        elapsed < Duration::from_secs(5),
        "drop after kill must complete within 5s, took {:?}",
        elapsed
    );
    assert!(
        count < 1000,
        "kill should abandon queued events; processed {count}/1000"
    );
}

// ── Test 16: rapid publish then kill, no deadlock ──────────────

#[test]
fn rapid_publish_then_kill_no_deadlock() {
    // Run several iterations of: build, spawn, publish, kill, drop.
    // No iteration should hang.
    for iteration in 0..10 {
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .contract(always_hot_contract())
            .processor("*", |_event, _ctx| Ok(vec![]));

        let ark = builder.build().expect("build");
        let publisher = ark.publisher().expect("publisher");
        let control = ark.spawn().expect("spawn");

        // Publish a burst of events and kill in rapid succession.
        for j in 0..50 {
            let _ = publisher.publish(TestEvent::new("rapid.event", &format!("{iteration}:{j}")));
        }
        control.kill();

        let start = Instant::now();
        drop(publisher);
        ark.shutdown(Duration::from_secs(5)).expect("shutdown");
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_secs(5),
            "iteration {iteration}: rapid publish+kill must not deadlock, took {:?}",
            elapsed
        );
    }
}
