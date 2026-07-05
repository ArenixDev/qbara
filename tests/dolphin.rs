//! Dolphin archetype integration tests.
//!
//! Dolphin = SingleThread, persistent, multi-processor, lifecycle transitions.
//! Tests multiple processors on different topics and idle timeout transitions.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use qbara::config::GraphConfig;
use qbara::contract::{Contract, IdlePolicy};
use qbara::types::LifecycleState;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoderConfig, TestEvent,
};

#[test]
fn dolphin_multi_processor_different_topics() {
    // Two processors, each on a different topic. Events are routed correctly.
    let temp_count = Arc::new(AtomicUsize::new(0));
    let humidity_count = Arc::new(AtomicUsize::new(0));
    let tc = Arc::clone(&temp_count);
    let hc = Arc::clone(&humidity_count);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.temp", move |event, _ctx| {
            tc.fetch_add(1, Ordering::Relaxed);
            Ok(vec![TestEvent::new(
                "result.temp",
                &format!("temp:{}", event.data),
            )])
        })
        .processor("sensor.humidity", move |event, _ctx| {
            hc.fetch_add(1, Ordering::Relaxed);
            Ok(vec![TestEvent::new(
                "result.humidity",
                &format!("hum:{}", event.data),
            )])
        });

    let ark = builder.build().expect("build");
    let temp_sub = ark.subscriber("result.temp").expect("temp sub");
    let humidity_sub = ark.subscriber("result.humidity").expect("humidity sub");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");
    std::thread::sleep(Duration::from_millis(50));

    publisher.publish(TestEvent::new("sensor.temp", "42.5"));
    publisher.publish(TestEvent::new("sensor.humidity", "78"));
    publisher.publish(TestEvent::new("sensor.temp", "43.1"));
    publisher.publish(TestEvent::new("sensor.other", "ignored"));

    std::thread::sleep(Duration::from_millis(300));

    let temp_results = temp_sub.drain();
    let humidity_results = humidity_sub.drain();

    assert_eq!(temp_count.load(Ordering::Relaxed), 2);
    assert_eq!(humidity_count.load(Ordering::Relaxed), 1);
    assert_eq!(temp_results.len(), 2);
    assert_eq!(humidity_results.len(), 1);

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn dolphin_enrichment_pipeline() {
    // Pipeline: sensor event -> encoder + store -> graph link -> enriched query.
    // Demonstrates memory + graph working together across multiple processors.
    let graph_factory = petgraph_factory();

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
            m.graph(GraphConfig {
                max_nodes: 1000,
                max_edges: 10000,
                factory: Some(graph_factory),
            });
        })
        .analysis(|a| {
            a.similarity_threshold(0.5);
        })
        .processor("entity.*", |event, ctx| {
            // Store embedding + graph node for the entity
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("link.*", |event, ctx| {
            // Parse "from->to" and add edge
            let parts: Vec<&str> = event.data.split("->").collect();
            if parts.len() == 2 {
                ctx.add_edge(parts[0], parts[1], 1.0)?;
            }
            Ok(vec![])
        })
        .processor("enrich.*", |event, ctx| {
            // Enriched lookup: get entity + neighbors + embeddings
            let enriched = ctx.enriched(&event.data)?;
            let neighbor_count = enriched.neighbors.len();
            let has_embedding = enriched.embedding.is_some();
            Ok(vec![TestEvent::new(
                "result.enriched",
                &format!(
                    "id={},neighbors={},has_emb={}",
                    enriched.id, neighbor_count, has_embedding
                ),
            )])
        });

    let ark = builder.build().expect("build");
    let sub = ark.subscriber("result.*").expect("subscribe");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");
    std::thread::sleep(Duration::from_millis(50));

    // Build a small graph: alice -> bob, alice -> charlie
    publisher.publish(TestEvent::new("entity.add", "alice"));
    publisher.publish(TestEvent::new("entity.add", "bob"));
    publisher.publish(TestEvent::new("entity.add", "charlie"));
    std::thread::sleep(Duration::from_millis(100));

    publisher.publish(TestEvent::new("link.add", "alice->bob"));
    publisher.publish(TestEvent::new("link.add", "alice->charlie"));
    std::thread::sleep(Duration::from_millis(100));

    // Query enriched data for alice
    publisher.publish(TestEvent::new("enrich.query", "alice"));
    std::thread::sleep(Duration::from_millis(200));

    let results = sub.drain();
    let enriched_results: Vec<_> = results
        .iter()
        .filter(|e| e.topic == "result.enriched")
        .collect();

    assert_eq!(enriched_results.len(), 1);
    let data = &enriched_results[0].data;
    assert!(data.contains("id=alice"), "expected id=alice, got: {data}");
    assert!(
        data.contains("neighbors=2"),
        "expected 2 neighbors, got: {data}"
    );
    assert!(
        data.contains("has_emb=true"),
        "expected has_emb=true, got: {data}"
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn dolphin_idle_timeout_warm_transition() {
    // Configure a very short WarmAfter idle policy. After idle, the lifecycle
    // should transition to Warm.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::WarmAfter(Duration::from_millis(200)),
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let control = ark.spawn().expect("spawn");

    // Initially should be Active
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        control.is_alive(),
        "ark should be alive immediately after spawn"
    );

    // Wait for idle timeout to trigger Warm transition
    std::thread::sleep(Duration::from_millis(500));

    let state = control.state();
    assert_eq!(
        state,
        LifecycleState::Warm,
        "expected Warm after idle timeout, got: {state:?}"
    );

    // Wake the ark
    control.wake();
    std::thread::sleep(Duration::from_millis(50));

    let state = control.state();
    assert_eq!(
        state,
        LifecycleState::Active,
        "expected Active after wake, got: {state:?}"
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

#[test]
fn dolphin_kill_after_idle() {
    // KillAfter idle policy should terminate the ark after idle timeout.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(Duration::from_millis(200)),
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let control = ark.spawn().expect("spawn");

    // Wait for kill to trigger
    std::thread::sleep(Duration::from_millis(600));

    assert!(
        !control.is_alive(),
        "ark should be dead after KillAfter timeout"
    );
}

#[test]
fn dolphin_temporal_indexed_queries() {
    // Test temporal indexed storage through the SingleThread pipeline.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("ingest.*", |event, ctx| {
            // Parse "id:field:value:from:to" format
            let parts: Vec<&str> = event.data.split(':').collect();
            if parts.len() == 5 {
                let id = parts[0];
                let field = parts[1];
                let value = parts[2];
                let from: u64 = parts[3].parse().unwrap_or(0);
                let to: u64 = parts[4].parse().unwrap_or(0);
                let valid_to = if to == 0 { None } else { Some(to) };
                ctx.store_indexed_temporal(
                    id,
                    &[(field, value)],
                    Some(from),
                    valid_to,
                    Some("test"),
                )?;
            }
            Ok(vec![])
        })
        .processor("query.at", |event, ctx| {
            // Parse "field:value:timestamp"
            let parts: Vec<&str> = event.data.split(':').collect();
            if parts.len() == 3 {
                let field = parts[0];
                let value = parts[1];
                let as_of: u64 = parts[2].parse().unwrap_or(0);
                let results = ctx.lookup_at(field, value, as_of)?;
                let ids: Vec<String> = results.iter().map(|r| r.id.clone()).collect();
                return Ok(vec![TestEvent::new("result.temporal", &ids.join(","))]);
            }
            Ok(vec![])
        });

    let ark = builder.build().expect("build");

    // Ingest temporal facts
    ark.process(TestEvent::new("ingest.fact", "alice:role:engineer:100:200"))
        .unwrap();
    ark.process(TestEvent::new("ingest.fact", "alice:role:manager:200:0"))
        .unwrap();

    // Query at time 150: alice was an engineer
    let result = ark
        .process(TestEvent::new("query.at", "role:engineer:150"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "alice");

    // Query at time 250: alice is now a manager, not an engineer
    let result = ark
        .process(TestEvent::new("query.at", "role:engineer:250"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "");

    let result = ark
        .process(TestEvent::new("query.at", "role:manager:250"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "alice");
}
