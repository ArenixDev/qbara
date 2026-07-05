//! Mode 2: Contract boundary value tests (negative).
//!
//! Each test exercises a contract limit at its minimum boundary (typically zero)
//! and verifies the system rejects the operation cleanly or enforces the constraint.

mod common;

use std::sync::Arc;
use std::time::Duration;

use qbara::config::GraphConfig;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::{LifecycleError, ProcessorError, QBaraError};
use qbara::traits::PersistenceBackend;
use qbara::{ExecutionModel, PublishResult, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoderConfig, TestEvent,
};

// ── 27. max_graph_nodes_zero_rejects_first_add ──────────────

#[test]
fn max_graph_nodes_zero_rejects_first_add() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            max_graph_nodes: 0,
            ..Contract::defaults()
        })
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
            m.graph(GraphConfig {
                max_nodes: 0,
                max_edges: 100,
                factory: Some(graph_factory),
            });
        })
        .processor("test.*", |_event, ctx| {
            let result = ctx.add_node("node-a", vec![1, 2, 3]);
            let tag = match result {
                Err(ProcessorError::ContractLimitExceeded(_)) => "contract-exceeded",
                Err(_) => "other-error",
                Ok(()) => "ok",
            };
            Ok(vec![TestEvent::new("result.add_node", tag)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("test.node", "go"))
        .expect("process");
    assert_eq!(result.events.len(), 1);
    assert_eq!(
        result.events[0].data, "contract-exceeded",
        "add_node with max_graph_nodes=0 should return ContractLimitExceeded"
    );
}

// ── 28. max_graph_edges_zero_rejects_first_add ──────────────

#[test]
fn max_graph_edges_zero_rejects_first_add() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            max_graph_edges: 0,
            ..Contract::defaults()
        })
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
            m.graph(GraphConfig {
                max_nodes: 100,
                max_edges: 0,
                factory: Some(graph_factory),
            });
        })
        .processor("test.*", |_event, ctx| {
            // Add two nodes first so the edge has valid endpoints.
            ctx.add_node("a", vec![1])?;
            ctx.add_node("b", vec![2])?;
            let result = ctx.add_edge("a", "b", 1.0);
            let tag = match result {
                Err(ProcessorError::ContractLimitExceeded(_)) => "contract-exceeded",
                Err(_) => "other-error",
                Ok(()) => "ok",
            };
            Ok(vec![TestEvent::new("result.add_edge", tag)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("test.edge", "go"))
        .expect("process");
    assert_eq!(result.events.len(), 1);
    assert_eq!(
        result.events[0].data, "contract-exceeded",
        "add_edge with max_graph_edges=0 should return ContractLimitExceeded"
    );
}

// ── 29. max_store_size_zero_rejects_first_store ─────────────

#[test]
fn max_store_size_zero_rejects_first_store() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            max_store_size: 0,
            ..Contract::defaults()
        })
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("test.*", |_event, ctx| {
            let result = ctx.store_embedding("entity-1", &[1.0, 2.0, 3.0]);
            let tag = match result {
                Err(ProcessorError::ContractLimitExceeded(_)) => "contract-exceeded",
                Err(_) => "other-error",
                Ok(()) => "ok",
            };
            Ok(vec![TestEvent::new("result.store", tag)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("test.store", "go"))
        .expect("process");
    assert_eq!(result.events.len(), 1);
    assert_eq!(
        result.events[0].data, "contract-exceeded",
        "store_embedding with max_store_size=0 should return ContractLimitExceeded"
    );
}

// ── 30. max_chain_depth_zero_drops_all_chained ──────────────

#[test]
fn max_chain_depth_zero_drops_all_chained() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.max_chain_depth(0);
        })
        .processor("input.*", |_event, ctx| {
            // Publish a chained event; with max_chain_depth=0 the initial event
            // (depth 0) is processed but its chain_depth check: depth > 0 means
            // the chained child (depth 1) will be skipped.
            let _ = ctx.publish(TestEvent::new("chained.result", "from-chain"));
            Ok(vec![TestEvent::new("output.direct", "direct")])
        })
        .processor("chained.*", |_event, _ctx| {
            // This processor should never fire because the chained event is at
            // depth 1 which exceeds max_chain_depth=0.
            Ok(vec![TestEvent::new("output.chained", "should-not-appear")])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("input.test", "go"))
        .expect("process");

    let topics: Vec<&str> = result.events.iter().map(|e| e.topic).collect();
    assert!(
        topics.contains(&"output.direct"),
        "direct output should appear"
    );
    assert!(
        !topics.contains(&"output.chained"),
        "chained output should NOT appear with max_chain_depth=0"
    );
}

// ── 31. max_chain_depth_one_only_direct_output ──────────────

#[test]
fn max_chain_depth_one_only_direct_output() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.max_chain_depth(1);
        })
        .processor("input.*", |_event, ctx| {
            // This is depth 0. Publish a chained event (will be depth 1).
            let _ = ctx.publish(TestEvent::new("level1.event", "from-input"));
            Ok(vec![TestEvent::new("output.from_input", "depth0")])
        })
        .processor("level1.*", |_event, ctx| {
            // This is depth 1 (within limit). Publish another chained event
            // (will be depth 2, which exceeds max_chain_depth=1).
            let _ = ctx.publish(TestEvent::new("level2.event", "from-level1"));
            Ok(vec![TestEvent::new("output.from_level1", "depth1")])
        })
        .processor("level2.*", |_event, _ctx| {
            // This processor should never fire because level2 events are at
            // depth 2 which exceeds max_chain_depth=1.
            Ok(vec![TestEvent::new(
                "output.from_level2",
                "should-not-appear",
            )])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("input.test", "go"))
        .expect("process");

    let topics: Vec<&str> = result.events.iter().map(|e| e.topic).collect();
    assert!(
        topics.contains(&"output.from_input"),
        "depth-0 processor output should appear"
    );
    assert!(
        topics.contains(&"output.from_level1"),
        "depth-1 processor output should appear (within max_chain_depth=1)"
    );
    assert!(
        !topics.contains(&"output.from_level2"),
        "depth-2 processor output should NOT appear (exceeds max_chain_depth=1)"
    );
}

// ── 32. process_on_non_inline_returns_error ─────────────────

#[test]
fn process_on_non_inline_returns_error() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        });

    let ark = builder.build().expect("build");
    let result = ark.process(TestEvent::new("test.x", "data"));
    match result {
        Err(QBaraError::Lifecycle(LifecycleError::NotAvailableInInlineMode)) => {}
        Err(other) => panic!("expected NotAvailableInInlineMode, got: {other:?}"),
        Ok(_) => panic!("process() on SingleThread should fail"),
    }
}

// ── 33. publisher_on_inline_returns_error ────────────────────

#[test]
fn publisher_on_inline_returns_error() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build");
    let result = ark.publisher();
    match result {
        Err(LifecycleError::NotAvailableInInlineMode) => {}
        Err(other) => panic!("expected NotAvailableInInlineMode, got: {other:?}"),
        Ok(_) => panic!("publisher() on Inline should fail"),
    }
}

// ── 34. ttl_expired_excluded_from_nearest ────────────────────

#[test]
fn ttl_expired_excluded_from_nearest() {
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    backend.store_embedding("permanent", &[1.0, 0.0]).unwrap();
    backend
        .store_embedding_with_ttl("expired", &[1.0, 0.0], 1)
        .unwrap();
    backend
        .store_embedding_with_ttl("future", &[0.9, 0.1], u64::MAX)
        .unwrap();

    let results = backend.nearest(&[1.0, 0.0], 10, None).unwrap();
    let ids: Vec<&str> = results.iter().map(|(id, _)| id.as_str()).collect();

    assert!(
        ids.contains(&"permanent"),
        "permanent embedding should appear"
    );
    assert!(
        ids.contains(&"future"),
        "future-expiry embedding should appear"
    );
    assert!(
        !ids.contains(&"expired"),
        "expired embedding (expires_at=1) should be excluded from nearest()"
    );
}

// ── 35. ttl_zero_means_no_expiry ─────────────────────────────

#[test]
fn ttl_zero_means_no_expiry() {
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    backend
        .store_embedding_with_ttl("zero_ttl", &[1.0, 0.0], 0)
        .unwrap();

    let results = backend.nearest(&[1.0, 0.0], 10, None).unwrap();
    assert_eq!(
        results.len(),
        1,
        "expires_at=0 means no expiry; should appear in results"
    );
    assert_eq!(results[0].0, "zero_ttl");
}

// ── 36. baggage_key_not_set_returns_none ─────────────────────

#[test]
fn baggage_key_not_set_returns_none() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("test.*", |_event, ctx| {
            let val = ctx.get_baggage("nonexistent-key");
            let tag = if val.is_none() { "none" } else { "some" };
            Ok(vec![TestEvent::new("result.baggage", tag)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("test.baggage", "go"))
        .expect("process");
    assert_eq!(result.events.len(), 1);
    assert_eq!(
        result.events[0].data, "none",
        "get_baggage on unset key should return None"
    );
}

// ── 37. publish_batch_empty_vec_returns_enqueued ─────────────

#[test]
fn publish_batch_empty_vec_returns_enqueued() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        });

    let ark = builder.build().expect("build");
    let publisher = ark.publisher().expect("publisher");

    let result = publisher
        .publish_batch(vec![])
        .expect("batch should not fail");
    assert_eq!(
        result,
        PublishResult::Enqueued,
        "empty batch should return Enqueued"
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

// ── 38. dimension_mismatch_cosine_returns_zero ───────────────

#[test]
fn dimension_mismatch_cosine_returns_zero() {
    // The hashmap backend's nearest() filters out dimension-mismatched
    // embeddings before calling cosine_similarity, so there should be
    // no panic and no results for mismatched entries.
    let backend = qbara::memory::hashmap_backend::HashMapBackend::new();
    // Store a 2D embedding.
    backend.store_embedding("two_d", &[1.0, 0.0]).unwrap();
    // Store a 3D embedding.
    backend
        .store_embedding("three_d", &[1.0, 0.0, 0.0])
        .unwrap();

    // Query with a 3D vector: the 2D embedding should be excluded (no panic).
    let results = backend.nearest(&[1.0, 0.0, 0.0], 10, None).unwrap();
    assert_eq!(
        results.len(),
        1,
        "only dimension-matched embeddings should appear"
    );
    assert_eq!(results[0].0, "three_d");

    // Query with a 2D vector: the 3D embedding should be excluded.
    let results = backend.nearest(&[1.0, 0.0], 10, None).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "two_d");

    // Query with a 4D vector: neither should match.
    let results = backend.nearest(&[1.0, 0.0, 0.0, 0.0], 10, None).unwrap();
    assert_eq!(
        results.len(),
        0,
        "no embeddings should match a 4D query against 2D and 3D stored vectors"
    );
}
