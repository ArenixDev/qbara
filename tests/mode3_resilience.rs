//! Mode 3: Processor failures and resilience (adversarial tests).
//!
//! Tests cover processor panics (WorkerPool only, which uses catch_unwind),
//! processor errors with ErrorPolicy::Kill and ErrorPolicy::Ignore,
//! shutdown races, and double-shutdown safety.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{ErrorPolicy, ProcessorError};
use qbara::types::PublishResult;
use qbara::{ExecutionModel, QBaraBuilder};

use common::TestEvent;

// ── Processor panic: WorkerPool survives via catch_unwind ────

#[test]
fn processor_panic_worker_pool_survives() {
    // WorkerPool wraps processor calls in catch_unwind. A panicking processor
    // should not crash the runtime; the event is treated as a processing failure.
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = Arc::clone(&counter);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(1))
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .errors(|e| {
            e.on_processor_error(ErrorPolicy::Ignore);
        })
        .processor("*", move |event, _ctx| {
            if event.data == "panic" {
                panic!("intentional panic in processor");
            }
            counter_clone.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(100));

    // Send a panicking event, then a normal event
    let _ = publisher.publish(TestEvent::new("test.cmd", "panic"));
    std::thread::sleep(Duration::from_millis(200));
    let _ = publisher.publish(TestEvent::new("test.cmd", "ok"));
    std::thread::sleep(Duration::from_millis(200));

    // The normal event should still be processed after the panic
    assert!(
        counter.load(Ordering::SeqCst) >= 1,
        "worker pool should continue processing after a processor panic"
    );

    ark.shutdown(Duration::from_secs(5)).expect("shutdown");
}

// ── Processor panic: SingleThread (no catch_unwind) ─────────

#[test]
fn processor_panic_single_thread_drop_no_hang() {
    // SingleThread does NOT use catch_unwind. A panicking processor will
    // kill the runtime thread. The ark should still be droppable without
    // hanging; Drop joins the thread handle and detects the panic.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |event, _ctx| {
            if event.data == "panic" {
                panic!("intentional panic in SingleThread processor");
            }
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(100));

    // This will panic inside the runtime thread, killing it
    let _ = publisher.publish(TestEvent::new("test.cmd", "panic"));

    // Wait for the thread to die
    std::thread::sleep(Duration::from_millis(500));

    // The key test: drop should not hang even though the thread panicked.
    // QBara::drop() joins thread handles; a panicked thread's join returns Err
    // but does not block.
    let start = std::time::Instant::now();
    drop(ark);
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "drop after runtime panic should not hang, took {:?}",
        elapsed
    );
}

// ── ErrorPolicy::Kill terminates on processor error ─────────

#[test]
fn error_policy_kill_terminates_on_processor_error() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .errors(|e| {
            e.on_processor_error(ErrorPolicy::Kill);
        })
        .processor("*", |_event, _ctx| {
            Err(ProcessorError::ProcessingFailed("deliberate error".into()))
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(100));

    let _ = publisher.publish(TestEvent::new("test.trigger", "fail"));

    // Wait for the error to propagate and kill the runtime
    std::thread::sleep(Duration::from_millis(500));

    assert!(
        !control.is_alive(),
        "ErrorPolicy::Kill should terminate the runtime on processor error"
    );

    drop(ark);
}

// ── ErrorPolicy::Ignore continues on processor error ────────

#[test]
fn error_policy_ignore_continues_on_error() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = Arc::clone(&counter);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .errors(|e| {
            e.on_processor_error(ErrorPolicy::Ignore);
        })
        .processor("*", move |event, _ctx| {
            if event.data == "fail" {
                return Err(ProcessorError::ProcessingFailed("deliberate error".into()));
            }
            counter_clone.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(100));

    // Send an error event, then a normal event
    let _ = publisher.publish(TestEvent::new("test.cmd", "fail"));
    std::thread::sleep(Duration::from_millis(200));
    let _ = publisher.publish(TestEvent::new("test.cmd", "ok"));
    std::thread::sleep(Duration::from_millis(200));

    // The ark should still be alive and the second event should be processed
    assert!(
        control.is_alive(),
        "ErrorPolicy::Ignore should keep the runtime alive"
    );
    assert!(
        counter.load(Ordering::SeqCst) >= 1,
        "events after an ignored error should still be processed"
    );

    ark.shutdown(Duration::from_secs(5)).expect("shutdown");
}

// ── Kill under load: no deadlock ────────────────────────────

#[test]
fn kill_under_load_no_deadlock() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |event, _ctx| {
            // Simulate slow processing
            std::thread::sleep(Duration::from_millis(10));
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Flood events then kill immediately
    for i in 0..50 {
        let _ = publisher.publish(TestEvent::new("sensor.reading", &i.to_string()));
    }

    // Kill while events are in flight
    control.kill();

    // The kill should complete within the timeout; no deadlock.
    let start = std::time::Instant::now();
    ark.shutdown(Duration::from_secs(5)).expect("shutdown");
    let elapsed = start.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "shutdown after kill should complete promptly, took {:?}",
        elapsed
    );
}

// ── Drop publisher during processing: no hang ───────────────

#[test]
fn drop_publisher_during_processing_no_hang() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |_event, _ctx| {
            std::thread::sleep(Duration::from_millis(50));
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Publish some events
    let _ = publisher.publish(TestEvent::new("sensor.a", "1"));
    let _ = publisher.publish(TestEvent::new("sensor.b", "2"));

    // Drop the publisher while events may still be in flight
    drop(publisher);

    // The ark should not hang. Give it time to drain, then shut down.
    std::thread::sleep(Duration::from_millis(200));

    let start = std::time::Instant::now();
    ark.shutdown(Duration::from_secs(5)).expect("shutdown");
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "shutdown after publisher drop should not hang, took {:?}",
        elapsed
    );
}

// ── Double shutdown: no panic ───────────────────────────────

#[test]
fn double_shutdown_safe() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // First shutdown should succeed
    ark.shutdown(Duration::from_secs(5))
        .expect("first shutdown");

    // Second shutdown should not panic; it may return Ok or an error,
    // but it must not crash.
    let _result = ark.shutdown(Duration::from_secs(2));
    // No assertion on result; the point is no panic.
}

// ── Publish after shutdown returns Dropped ───────────────────

#[test]
fn publish_after_shutdown_returns_dropped() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Shut down the ark
    ark.shutdown(Duration::from_secs(5)).expect("shutdown");

    // Publishing to a dead ark should return Dropped (channel is closed)
    let result = publisher.publish(TestEvent::new("test.after_death", "ghost"));
    assert_eq!(
        result,
        PublishResult::Dropped,
        "publish to a dead ark should return Dropped"
    );
}
