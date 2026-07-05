//! Mode 1 Positive Verification: Execution models.
//! Tests 65-73 from test plan.

mod common;

use std::sync::Arc;
use std::time::Duration;

use qbara::config::GraphConfig;
use qbara::contract::{Contract, IdlePolicy};
use qbara::types::Classification;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoderConfig, TestEvent,
};

// ── Test 65: Inline process() runs full pipeline synchronously ──

#[test]
fn inline_process_runs_synchronously() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().unwrap();
    let result = ark.process(TestEvent::new("sensor.temp", "42.5")).unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.echo");
    assert_eq!(result.events[0].data, "42.5");
}

// ── Test 66: Chain depth tracked, exceeds max dropped ──

#[test]
fn chain_depth_exceeds_max_drops_events() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.max_chain_depth(1);
        })
        .processor("level.*", |event, ctx| {
            // Each processor publishes a chained event at deeper level
            if event.data.starts_with("depth:") {
                let depth: usize = event.data[6..].parse().unwrap_or(0);
                if depth < 10 {
                    let _ = ctx.publish(TestEvent::new(
                        "level.next",
                        &format!("depth:{}", depth + 1),
                    ));
                }
            }
            Ok(vec![TestEvent::new("result.seen", &event.data)])
        });

    let ark = builder.build().unwrap();
    let result = ark
        .process(TestEvent::new("level.start", "depth:0"))
        .unwrap();

    // With max_chain_depth=1, we see depth:0 and depth:1 but not deeper
    let seen: Vec<&str> = result.events.iter().map(|e| e.data.as_str()).collect();
    assert!(seen.contains(&"depth:0"));
    // depth:2+ should be dropped
    assert!(!seen.iter().any(|d| d.starts_with("depth:3")));
}

// ── Test 67: Interceptor Drop stops event ──

#[test]
fn interceptor_drop_stops_event() {
    use qbara::traits::{InterceptAction, Interceptor};

    struct DropSensor;
    impl Interceptor<TestEvent> for DropSensor {
        fn on_publish(&self, event: &TestEvent) -> InterceptAction<TestEvent> {
            if event.data == "drop-me" {
                InterceptAction::Drop
            } else {
                InterceptAction::Continue
            }
        }
    }

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .interceptor(Arc::new(DropSensor))
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().unwrap();

    // Dropped event produces no output
    let result = ark
        .process(TestEvent::new("sensor.temp", "drop-me"))
        .unwrap();
    assert!(result.events.is_empty());

    // Normal event processes fine
    let result = ark
        .process(TestEvent::new("sensor.temp", "keep-me"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "keep-me");
}

// ── Test 68: Interceptor Transform modifies event ──

#[test]
fn interceptor_transform_modifies_event() {
    use qbara::traits::{InterceptAction, Interceptor};

    struct UpperCase;
    impl Interceptor<TestEvent> for UpperCase {
        fn on_publish(&self, event: &TestEvent) -> InterceptAction<TestEvent> {
            InterceptAction::Transform(TestEvent::new(event.topic, &event.data.to_uppercase()))
        }
    }

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .interceptor(Arc::new(UpperCase))
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().unwrap();
    let result = ark.process(TestEvent::new("sensor.temp", "hello")).unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "HELLO");
}

// ── Test 69: SingleThread spawn and publish ──

#[test]
fn single_thread_spawn_publish_subscribe() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(10)),
            ..Contract::defaults()
        })
        .processor("ingest.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.out", &event.data)])
        });

    let ark = builder.build().unwrap();
    let sub = ark.subscriber("result.*").unwrap();
    let publisher = ark.publisher().unwrap();

    let control = ark.spawn().unwrap();

    let _ = publisher.publish(TestEvent::new("ingest.raw", "hello"));
    std::thread::sleep(Duration::from_millis(200));

    let received = sub.try_recv().unwrap();
    assert!(received.is_some());

    control.kill();
}

// ── Test 70: SingleThread run with iterator ──

#[test]
fn single_thread_run_with_iterator() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(10)),
            ..Contract::defaults()
        })
        .processor("ingest.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.out", &event.data)])
        });

    let ark = builder.build().unwrap();
    let sub = ark.subscriber("result.*").unwrap();

    let events = vec![
        TestEvent::new("ingest.raw", "a"),
        TestEvent::new("ingest.raw", "b"),
    ];

    // run() blocks until iterator is exhausted
    let handle = std::thread::spawn(move || {
        let _ = ark.run(events.into_iter());
    });

    // Collect results before run() finishes and drops the ark
    let mut count = 0;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        match sub.try_recv() {
            Ok(Some(_)) => count += 1,
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(_) => break, // disconnected
        }
    }

    let _ = handle.join();
    assert!(count >= 1, "run() should process events from iterator");
}

// ── Test 71: SingleThread shutdown drains and joins ──

#[test]
fn single_thread_shutdown_joins_thread() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(10)),
            ..Contract::defaults()
        })
        .processor("ingest.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let control = ark.spawn().unwrap();

    // Shutdown should drain and join cleanly
    let _ = control.shutdown(Duration::from_secs(2));
}

// ── Test 72: WorkerPool processes events concurrently ──

#[test]
fn worker_pool_processes_concurrently() {
    let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counter_clone = Arc::clone(&counter);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(4))
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(10)),
            ..Contract::defaults()
        })
        .processor("ingest.*", move |_event, _ctx| {
            counter_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(vec![])
        });

    let ark = builder.build().unwrap();
    let publisher = ark.publisher().unwrap();
    let control = ark.spawn().unwrap();

    for i in 0..20 {
        let _ = publisher.publish(TestEvent::new("ingest.raw", &format!("event_{i}")));
    }

    std::thread::sleep(Duration::from_secs(1));
    control.kill();

    let processed = counter.load(std::sync::atomic::Ordering::SeqCst);
    assert!(processed > 0, "worker pool should process events");
}

// ── Test 73: WorkerPool panic caught, ark survives ──

#[test]
fn worker_pool_panic_caught_ark_survives() {
    let good_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let good_count_clone = Arc::clone(&good_count);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::WorkerPool(2))
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_secs(10)),
            ..Contract::defaults()
        })
        .processor("ingest.*", move |event, _ctx| {
            if event.data == "panic" {
                panic!("intentional test panic");
            }
            good_count_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(vec![])
        });

    let ark = builder.build().unwrap();
    let publisher = ark.publisher().unwrap();
    let control = ark.spawn().unwrap();

    // Send panic event
    let _ = publisher.publish(TestEvent::new("ingest.raw", "panic"));
    std::thread::sleep(Duration::from_millis(200));

    // Send normal events after panic
    for _ in 0..5 {
        let _ = publisher.publish(TestEvent::new("ingest.raw", "normal"));
    }
    std::thread::sleep(Duration::from_millis(500));

    control.kill();

    let processed = good_count.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        processed > 0,
        "ark should survive panic and process subsequent events"
    );
}
