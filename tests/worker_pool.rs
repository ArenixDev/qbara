//! WorkerPool execution model integration tests.
//!
//! WorkerPool(n) = N competing worker threads processing events from a shared
//! inbound channel. Validates concurrent processing, panic safety (catch_unwind),
//! and correct delivery to subscribers.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::contract::{Contract, IdlePolicy};
use qbara::{ExecutionModel, QBaraBuilder};

use common::TestEvent;

#[test]
fn worker_pool_basic_processing() {
    let processed_count = Arc::new(AtomicUsize::new(0));
    let pc = Arc::clone(&processed_count);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(4))
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", move |event, _ctx| {
            pc.fetch_add(1, Ordering::Relaxed);
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().expect("build");
    let sub = ark.subscriber("result.*").expect("subscribe");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Publish 20 events
    for i in 0..20 {
        publisher.publish(TestEvent::new("sensor.reading", &i.to_string()));
    }

    std::thread::sleep(Duration::from_millis(500));

    let results = sub.drain();
    let count = processed_count.load(Ordering::Relaxed);

    assert!(
        count >= 18,
        "expected at least 18 of 20 events processed, got {count}"
    );
    assert!(
        results.len() >= 18,
        "expected at least 18 results delivered, got {}",
        results.len()
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn worker_pool_concurrent_workers() {
    // Verify that multiple workers are actually running concurrently by using
    // a processor that sleeps briefly. With 4 workers, 4 events should be
    // processed in roughly the time it takes for 1.
    let start = std::time::Instant::now();
    let completed = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&completed);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(4))
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", move |_event, _ctx| {
            std::thread::sleep(Duration::from_millis(100));
            cc.fetch_add(1, Ordering::Relaxed);
            Ok(vec![])
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");
    std::thread::sleep(Duration::from_millis(50));

    // Publish 4 events at once
    for i in 0..4 {
        publisher.publish(TestEvent::new("sensor.reading", &i.to_string()));
    }

    // Wait for all 4 to complete
    std::thread::sleep(Duration::from_millis(400));

    let elapsed = start.elapsed();
    let count = completed.load(Ordering::Relaxed);

    assert_eq!(count, 4, "all 4 events should be processed");
    // With 4 workers processing 4 events in parallel (each 100ms), total time
    // should be well under 400ms + overhead. If sequential, it would take 400ms+.
    // We allow generous margin for CI.
    assert!(
        elapsed < Duration::from_millis(800),
        "4 workers should process 4 events in parallel, took {elapsed:?}"
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn worker_pool_shutdown() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(4))
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Graceful shutdown should complete within timeout
    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn worker_pool_kill_via_control_handle() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(4))
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));
    assert!(control.is_alive());

    control.kill();
    std::thread::sleep(Duration::from_millis(200));

    assert!(!control.is_alive());
}
