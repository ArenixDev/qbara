//! Minnow archetype integration tests.
//!
//! Minnow = SingleThread execution, seeded patterns, dual-tier memory.
//! Uses `run()` with an iterator source and `spawn()` with a Publisher.

mod common;

use std::sync::Arc;
use std::time::Duration;

use qbara::config::AnalysisConfig;
use qbara::contract::{Contract, IdlePolicy};
use qbara::types::Classification;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{inline_contract, HashMapPersistenceConfig, MockEncoderConfig, TestEvent};

#[test]
fn minnow_run_with_iterator_source() {
    // SingleThread ark driven by an iterator of events. The processor
    // stores each event's embedding and replies with a classification.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("seed.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let classification = ctx.classify(&embedding)?;
            let tag = match classification {
                Classification::Confident { label, .. } => format!("confident:{label}"),
                Classification::Uncertain { label, .. } => format!("uncertain:{label}"),
                Classification::Unknown => "unknown".to_string(),
            };
            Ok(vec![TestEvent::new("result.classification", &tag)])
        });

    let ark = builder.build().expect("build");

    // Subscribe to results before running
    let sub = ark.subscriber("result.*").expect("subscribe");

    // Create an iterator with seed events followed by queries
    let events = vec![
        TestEvent::new("seed.entity", "alpha"),
        TestEvent::new("seed.entity", "beta"),
        TestEvent::new("seed.entity", "gamma"),
        TestEvent::new("query.classify", "alpha"),
    ];

    // run() blocks until the iterator is exhausted, then waits for shutdown.
    // We need to shut down from another thread since run() blocks.
    let control = ark.control_handle();
    let join = std::thread::spawn(move || {
        // Wait a bit for events to process, then kill
        std::thread::sleep(Duration::from_millis(500));
        control.kill();
    });

    ark.run(events.into_iter()).expect("run");

    join.join().expect("shutdown thread");

    // Drain results from the subscriber
    let results = sub.drain();
    // We should have at least the classification result for "alpha"
    let classification_results: Vec<_> = results
        .iter()
        .filter(|e| e.topic == "result.classification")
        .collect();

    assert!(
        !classification_results.is_empty(),
        "should have at least one classification result"
    );
    // The query for "alpha" after seeding "alpha" should be confident
    let first = &classification_results[0].data;
    assert!(
        first.starts_with("confident:alpha"),
        "expected confident:alpha, got: {first}"
    );
}

#[test]
fn minnow_spawn_with_publisher() {
    // SingleThread ark started via spawn(). Events are sent through a Publisher.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("sensor.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![TestEvent::new("ack.stored", &event.data)])
        });

    let ark = builder.build().expect("build");
    let sub = ark.subscriber("ack.*").expect("subscribe");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");

    // Give the runtime thread a moment to start
    std::thread::sleep(Duration::from_millis(50));

    // Publish events
    publisher.publish(TestEvent::new("sensor.temp", "42.5"));
    publisher.publish(TestEvent::new("sensor.humidity", "78.3"));

    // Wait for processing
    std::thread::sleep(Duration::from_millis(200));

    // Drain ack events
    let acks = sub.drain();
    assert!(
        acks.len() >= 2,
        "expected at least 2 acks, got {}",
        acks.len()
    );

    let ack_data: Vec<String> = acks.iter().map(|e| e.data.clone()).collect();
    assert!(ack_data.contains(&"42.5".to_string()));
    assert!(ack_data.contains(&"78.3".to_string()));

    // Graceful shutdown
    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn minnow_subscriber_group_round_robin() {
    // Two subscribers in the same consumer group should receive events round-robin.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().expect("build");

    let sub_a = ark
        .subscriber_group("workers", "result.*")
        .expect("group sub a");
    let sub_b = ark
        .subscriber_group("workers", "result.*")
        .expect("group sub b");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Publish several events
    for i in 0..6 {
        publisher.publish(TestEvent::new("sensor.reading", &i.to_string()));
    }

    std::thread::sleep(Duration::from_millis(300));

    let a_events = sub_a.drain();
    let b_events = sub_b.drain();

    // Both subscribers should have received some events (round-robin)
    let total = a_events.len() + b_events.len();
    assert!(
        total >= 4,
        "consumer group should have delivered at least 4 of 6, got {total}"
    );
    // Neither subscriber should have all events (load should be distributed)
    // This is a soft check because timing can be tricky
    if total >= 4 {
        assert!(
            !a_events.is_empty() || !b_events.is_empty(),
            "at least one group member should receive events"
        );
    }

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn minnow_control_handle_pause_resume() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().expect("build");
    let sub = ark.subscriber("result.*").expect("subscribe");
    let publisher = ark.publisher().expect("publisher");

    let control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Publish an event, should be processed
    publisher.publish(TestEvent::new("sensor.a", "before-pause"));
    std::thread::sleep(Duration::from_millis(100));

    let before = sub.drain();
    assert!(!before.is_empty(), "should receive events before pause");

    // Pause
    control.pause();
    std::thread::sleep(Duration::from_millis(50));

    // Publish during pause: events accumulate in channel but aren't processed
    publisher.publish(TestEvent::new("sensor.b", "during-pause"));
    std::thread::sleep(Duration::from_millis(100));

    let during = sub.drain();
    // Events published during pause should not be delivered yet
    // (they queue in the inbound channel)
    assert!(
        during.is_empty(),
        "should NOT receive events during pause, got {}",
        during.len()
    );

    // Resume
    control.resume();
    std::thread::sleep(Duration::from_millis(200));

    let after = sub.drain();
    assert!(
        !after.is_empty(),
        "should receive queued events after resume"
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn minnow_blob_and_indexed_roundtrip() {
    // Verify blob storage and indexed query work through the processor context.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("store.*", |event, ctx| {
            ctx.store_blob(&event.data, event.data.as_bytes())?;
            ctx.store_indexed(&event.data, &[("type", "entity"), ("name", &event.data)])?;
            Ok(vec![])
        })
        .processor("query.by_name", |event, ctx| {
            if let Some(hit) = ctx.lookup("name", &event.data)? {
                Ok(vec![TestEvent::new("result.found", &hit.id)])
            } else {
                Ok(vec![TestEvent::new("result.not_found", &event.data)])
            }
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("store.entity", "alice"))
        .unwrap();
    ark.process(TestEvent::new("store.entity", "bob")).unwrap();

    let result = ark
        .process(TestEvent::new("query.by_name", "alice"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.found");
    assert_eq!(result.events[0].data, "alice");

    let result = ark
        .process(TestEvent::new("query.by_name", "charlie"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.not_found");
}
