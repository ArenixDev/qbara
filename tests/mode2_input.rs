//! Mode 2: Malformed input handling (negative tests).
//!
//! Each test exercises an edge case with unusual or malformed input
//! and verifies the system handles it without panicking.

mod common;

use std::sync::Arc;

use qbara::config::GraphConfig;
use qbara::traits::{Encoder, PersistenceBackend};
use qbara::{ExecutionModel, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoder, MockEncoderConfig,
    TestEvent,
};

// ── Encoder edge cases ──────────────────────────────────────

#[test]
fn encode_empty_string_no_panic() {
    let encoder = MockEncoder;
    let result = encoder.encode("");
    // Should succeed (or at least not panic). The mock encoder produces
    // a zero-ish vector for empty input; that is fine.
    assert!(result.is_ok());
    let vec = result.unwrap();
    assert_eq!(vec.len(), encoder.dimensions());
}

// ── Persistence backend edge cases ──────────────────────────

#[test]
fn store_embedding_empty_id_handled() {
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    // Empty string ID should not panic; upsert semantics still apply.
    let result = backend.store_embedding("", &[1.0, 2.0, 3.0]);
    assert!(result.is_ok());
    // Should be retrievable under empty key
    let loaded = backend.load_embedding("").unwrap();
    assert!(loaded.is_some());
    assert_eq!(loaded.unwrap(), vec![1.0, 2.0, 3.0]);
}

#[test]
fn lookup_empty_field_and_value_returns_none() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("query.*", |_event, ctx| {
            let result = ctx.lookup("", "")?;
            let tag = if result.is_none() { "none" } else { "some" };
            Ok(vec![TestEvent::new("result.lookup", tag)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("query.empty", "test"))
        .expect("process");
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "none");
}

#[test]
fn store_embedding_nan_no_panic() {
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    let nan_vec = vec![f32::NAN, 1.0, 2.0];
    // Should not panic on NaN values
    let result = backend.store_embedding("nan-entity", &nan_vec);
    assert!(result.is_ok());
    // Nearest search with NaN query should not panic either
    let nearest = backend.nearest(&[f32::NAN, 0.0, 0.0], 5, None);
    assert!(nearest.is_ok());
}

#[test]
fn store_embedding_infinity_no_panic() {
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    let inf_vec = vec![f32::INFINITY, f32::NEG_INFINITY, 0.0];
    // Should not panic on infinity values
    let result = backend.store_embedding("inf-entity", &inf_vec);
    assert!(result.is_ok());
    let loaded = backend.load_embedding("inf-entity").unwrap();
    assert!(loaded.is_some());
}

// ── Unicode and special character handling ───────────────────

#[test]
fn entity_id_with_unicode_round_trips() {
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    let id = "\u{1F600}\u{00E9}\u{4E16}\u{754C}"; // emoji + accented + CJK
    backend
        .store_embedding(id, &[1.0, 2.0, 3.0])
        .expect("store unicode id");
    let loaded = backend.load_embedding(id).unwrap();
    assert_eq!(loaded, Some(vec![1.0, 2.0, 3.0]));

    backend
        .store_indexed(id, &[("name", id)])
        .expect("store indexed unicode");
    let results = backend.query_indexed("name", id).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], id);
}

#[test]
fn topic_with_emoji_matches_wildcard() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().expect("build");
    // Topic containing emoji characters
    let input = TestEvent::new("sensor.\u{1F525}", "fire-data");
    let result = ark.process(input).expect("process");
    // Wildcard "*" should match any topic, including emoji topics
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "fire-data");
}

#[test]
fn publish_empty_topic_no_panic() {
    // An event with an empty string topic should not crash the system.
    // It may or may not match processors, but it should not panic.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().expect("build");
    // TestEvent with empty topic
    let input = TestEvent::new("", "empty-topic-data");
    let result = ark.process(input);
    // Should succeed without panic
    assert!(result.is_ok());
}

// ── Graph edge cases ────────────────────────────────────────

#[test]
fn add_edge_nonexistent_nodes_returns_error() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 100,
                factory: Some(graph_factory),
            });
        })
        .processor("test.*", |_event, ctx| {
            // Try to add an edge between nodes that do not exist
            let result = ctx.add_edge("nonexistent-a", "nonexistent-b", 1.0);
            let tag = if result.is_err() { "error" } else { "ok" };
            Ok(vec![TestEvent::new("result.edge", tag)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("test.edge", "go"))
        .expect("process");
    assert_eq!(result.events.len(), 1);
    assert_eq!(
        result.events[0].data, "error",
        "add_edge with nonexistent nodes should return an error"
    );
}

// ── Processor pattern edge cases ────────────────────────────

#[test]
fn empty_processor_pattern_matches_nothing() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("", |_event, _ctx| {
            Ok(vec![TestEvent::new("result.matched", "should-not-appear")])
        });

    let ark = builder.build().expect("build");

    // An event with a non-empty topic should NOT match an empty pattern
    let result = ark
        .process(TestEvent::new("sensor.temp", "42"))
        .expect("process");
    assert!(
        result.events.is_empty(),
        "empty pattern should not match non-empty topic"
    );
}
