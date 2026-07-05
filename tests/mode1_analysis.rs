//! Mode 1 Analysis layer integration tests (tests 42-53).
//!
//! All tests use Inline execution mode with Memory + Analysis configured.
//! Processors exercise ProcessorContext analysis methods and encode outcomes
//! in TestEvent data fields for assertion.

mod common;

use std::sync::Arc;

use qbara::config::GraphConfig;
use qbara::contract::Contract;
use qbara::types::Classification;
use qbara::{ExecutionModel, ProcessorError, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoderConfig, TestEvent,
};

// ── 42. lookup_finds_exact_indexed_match ──────────────────

#[test]
fn lookup_finds_exact_indexed_match() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("ingest.*", |event, ctx| {
            ctx.store_indexed(&event.data, &[("name", &event.data)])?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            match ctx.lookup("name", &event.data)? {
                Some(hit) => Ok(vec![TestEvent::new("result.found", &hit.id)]),
                None => Ok(vec![TestEvent::new("result.not_found", "none")]),
            }
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("ingest.entity", "alpha"))
        .unwrap();

    let result = ark.process(TestEvent::new("query.find", "alpha")).unwrap();

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.found");
    assert_eq!(result.events[0].data, "alpha");
}

// ── 43. lookup_misses_returns_none ────────────────────────

#[test]
fn lookup_misses_returns_none() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("query.*", |event, ctx| {
            match ctx.lookup("name", &event.data)? {
                Some(hit) => Ok(vec![TestEvent::new("result.found", &hit.id)]),
                None => Ok(vec![TestEvent::new("result.not_found", "none")]),
            }
        });

    let ark = builder.build().expect("build");

    let result = ark
        .process(TestEvent::new("query.find", "nonexistent"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.not_found");
    assert_eq!(result.events[0].data, "none");
}

// ── 44. classify_above_threshold_returns_confident ────────

#[test]
fn classify_above_threshold_returns_confident() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("ingest.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let classification = ctx.classify(&embedding)?;
            let result_data = match &classification {
                Classification::Confident { label, score } => {
                    format!("confident:{}:{:.4}", label, score)
                }
                Classification::Uncertain { label, score } => {
                    format!("uncertain:{}:{:.4}", label, score)
                }
                Classification::Unknown => "unknown".to_string(),
            };
            Ok(vec![TestEvent::new("result.classify", &result_data)])
        });

    let ark = builder.build().expect("build");

    // Ingest an entity
    ark.process(TestEvent::new("ingest.entity", "alpha"))
        .unwrap();

    // Query with the same text: identical embedding, cosine similarity = 1.0
    let result = ark
        .process(TestEvent::new("query.classify", "alpha"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    assert!(
        data.starts_with("confident:alpha:"),
        "expected confident classification, got: {data}"
    );
}

// ── 45. classify_below_threshold_returns_uncertain ────────

#[test]
fn classify_below_threshold_returns_uncertain() {
    // Use a very high threshold so that even similar strings fall below it.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            // Set threshold to 1.0 so only exact matches are confident
            a.similarity_threshold(1.0);
        })
        .processor("ingest.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            // Manually create a slightly perturbed vector to get below threshold
            let mut embedding = ctx.encode(&event.data)?;
            // Perturb the embedding slightly so cosine similarity < 1.0
            embedding[0] += 0.1;
            let norm = (embedding[0] * embedding[0]
                + embedding[1] * embedding[1]
                + embedding[2] * embedding[2])
                .sqrt();
            for v in &mut embedding {
                *v /= norm;
            }
            let classification = ctx.classify(&embedding)?;
            let result_data = match &classification {
                Classification::Confident { label, score } => {
                    format!("confident:{}:{:.4}", label, score)
                }
                Classification::Uncertain { label, score } => {
                    format!("uncertain:{}:{:.4}", label, score)
                }
                Classification::Unknown => "unknown".to_string(),
            };
            Ok(vec![TestEvent::new("result.classify", &result_data)])
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("ingest.entity", "alpha"))
        .unwrap();

    let result = ark
        .process(TestEvent::new("query.classify", "alpha"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    assert!(
        data.starts_with("uncertain:"),
        "expected uncertain classification with perturbed vector, got: {data}"
    );
}

// ── 46. classify_no_matches_returns_unknown ───────────────

#[test]
fn classify_no_matches_returns_unknown() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("query.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let classification = ctx.classify(&embedding)?;
            let tag = match classification {
                Classification::Confident { .. } => "confident",
                Classification::Uncertain { .. } => "uncertain",
                Classification::Unknown => "unknown",
            };
            Ok(vec![TestEvent::new("result.classify", tag)])
        });

    let ark = builder.build().expect("build");

    // No entities stored: classify against empty store
    let result = ark
        .process(TestEvent::new("query.classify", "anything"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "unknown");
}

// ── 47. similar_returns_top_k ─────────────────────────────

#[test]
fn similar_returns_top_k() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.5);
        })
        .processor("ingest.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![])
        })
        .processor("query.similar", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let matches = ctx.similar(&embedding, 3)?;
            let ids: Vec<String> = matches.iter().map(|m| m.id.clone()).collect();
            Ok(vec![TestEvent::new(
                "result.similar",
                &format!("count:{}|ids:{}", matches.len(), ids.join(",")),
            )])
        });

    let ark = builder.build().expect("build");

    // Store 5 entities
    for name in &["alpha", "beta", "gamma", "delta", "epsilon"] {
        ark.process(TestEvent::new("ingest.entity", name)).unwrap();
    }

    // Query similar with k=3
    let result = ark
        .process(TestEvent::new("query.similar", "alpha"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    assert!(
        data.starts_with("count:3|"),
        "expected 3 results, got: {data}"
    );
    // The first match should be "alpha" itself (exact match, highest similarity)
    assert!(
        data.contains("alpha"),
        "expected alpha in similar results, got: {data}"
    );
}

// ── 48. related_returns_graph_neighbors_above_threshold ───

#[test]
fn related_returns_graph_neighbors_above_threshold() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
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
        .processor("build.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("link.*", |event, ctx| {
            let parts: Vec<&str> = event.data.split("->").collect();
            if parts.len() == 2 {
                ctx.add_edge(parts[0], parts[1], 1.0)?;
            }
            Ok(vec![])
        })
        .processor("query.related", |event, ctx| {
            let query_embedding = ctx.encode(&event.data)?;
            // Use a low threshold so neighbors with any similarity pass
            let matches = ctx.related(&event.data, &query_embedding, 0.1)?;
            let ids: Vec<String> = matches
                .iter()
                .map(|m| format!("{}:{:.2}", m.id, m.score))
                .collect();
            Ok(vec![TestEvent::new(
                "result.related",
                &format!("count:{}|{}", matches.len(), ids.join(",")),
            )])
        });

    let ark = builder.build().expect("build");

    // Build nodes and edges: alpha -> beta, alpha -> gamma
    ark.process(TestEvent::new("build.node", "alpha")).unwrap();
    ark.process(TestEvent::new("build.node", "beta")).unwrap();
    ark.process(TestEvent::new("build.node", "gamma")).unwrap();
    ark.process(TestEvent::new("link.edge", "alpha->beta"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "alpha->gamma"))
        .unwrap();

    let result = ark
        .process(TestEvent::new("query.related", "alpha"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    // alpha has two neighbors: beta and gamma
    assert!(
        data.starts_with("count:2|"),
        "expected 2 related neighbors, got: {data}"
    );
    assert!(data.contains("beta"), "expected beta in related results");
    assert!(data.contains("gamma"), "expected gamma in related results");
}

// ── 49. semantic_walk_prunes_below_relevance ──────────────

#[test]
fn semantic_walk_prunes_below_relevance() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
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
        .processor("build.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("build_artificial", |event, ctx| {
            // Store an entity with an artificial low-relevance embedding
            let embedding = vec![0.0, 0.0, 1.0]; // orthogonal to most natural embeddings
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("link.*", |event, ctx| {
            let parts: Vec<&str> = event.data.split("->").collect();
            if parts.len() == 2 {
                ctx.add_edge(parts[0], parts[1], 1.0)?;
            }
            Ok(vec![])
        })
        .processor("query.walk", |event, ctx| {
            let query_embedding = ctx.encode(&event.data)?;
            // High min_relevance to prune dissimilar branches
            let matches = ctx.semantic_walk(&event.data, &query_embedding, 0.9, 5)?;
            let ids: Vec<String> = matches.iter().map(|m| m.id.clone()).collect();
            Ok(vec![TestEvent::new(
                "result.walk",
                &format!("count:{}|ids:{}", matches.len(), ids.join(",")),
            )])
        });

    let ark = builder.build().expect("build");

    // Build a chain: alpha -> beta -> gamma -> delta
    // alpha, beta, gamma use natural embeddings (high similarity to alpha)
    // But we make "blocker" a node with an orthogonal embedding inserted in the chain
    // Chain: alpha -> blocker -> deep_node
    // alpha's walk should find alpha, but blocker gets pruned (low relevance),
    // so deep_node is never reached.
    ark.process(TestEvent::new("build.node", "alpha")).unwrap();
    ark.process(TestEvent::new("build_artificial", "blocker"))
        .unwrap();
    ark.process(TestEvent::new("build.node", "deep_node"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "alpha->blocker"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "blocker->deep_node"))
        .unwrap();

    let result = ark.process(TestEvent::new("query.walk", "alpha")).unwrap();

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    // alpha itself should be in results (high relevance to self)
    assert!(
        data.contains("alpha"),
        "alpha should be in walk results: {data}"
    );
    // blocker has orthogonal embedding, gets pruned; deep_node never explored
    assert!(
        !data.contains("deep_node"),
        "deep_node should be pruned (unreachable through blocker): {data}"
    );
}

// ── 50. enriched_returns_full_entity ──────────────────────

#[test]
fn enriched_returns_full_entity() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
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
        .processor("build.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.store_blob(&event.data, event.data.as_bytes())?;
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("link.*", |event, ctx| {
            let parts: Vec<&str> = event.data.split("->").collect();
            if parts.len() == 2 {
                ctx.add_edge(parts[0], parts[1], 1.0)?;
            }
            Ok(vec![])
        })
        .processor("query.enriched", |event, ctx| {
            let entity = ctx.enriched(&event.data)?;
            let has_embedding = entity.embedding.is_some();
            let has_blob = entity.blob.is_some();
            let neighbor_count = entity.neighbors.len();
            let neighbor_emb_count = entity.neighbor_embeddings.len();
            Ok(vec![TestEvent::new(
                "result.enriched",
                &format!(
                    "id:{}|emb:{}|blob:{}|neighbors:{}|neighbor_embs:{}",
                    entity.id, has_embedding, has_blob, neighbor_count, neighbor_emb_count
                ),
            )])
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("build.node", "alice")).unwrap();
    ark.process(TestEvent::new("build.node", "bob")).unwrap();
    ark.process(TestEvent::new("build.node", "charlie"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "alice->bob"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "alice->charlie"))
        .unwrap();

    let result = ark
        .process(TestEvent::new("query.enriched", "alice"))
        .unwrap();

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    assert!(
        data.contains("id:alice"),
        "enriched should return alice: {data}"
    );
    assert!(
        data.contains("emb:true"),
        "alice should have embedding: {data}"
    );
    assert!(data.contains("blob:true"), "alice should have blob: {data}");
    assert!(
        data.contains("neighbors:2"),
        "alice should have 2 neighbors: {data}"
    );
    assert!(
        data.contains("neighbor_embs:2"),
        "alice's neighbors should both have embeddings: {data}"
    );
}

// ── 51. store_rejected_when_max_store_size_exceeded ───────

#[test]
fn store_rejected_when_max_store_size_exceeded() {
    let mut contract = inline_contract();
    // Set a very small max_store_size so it's exceeded quickly
    contract.max_store_size = 1; // 1 byte

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(contract)
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("store.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![TestEvent::new("result.stored", &event.data)])
        })
        .processor("store_after.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            match ctx.store_embedding(&event.data, &embedding) {
                Ok(()) => Ok(vec![TestEvent::new("result.stored", &event.data)]),
                Err(ProcessorError::ContractLimitExceeded(msg)) => {
                    Ok(vec![TestEvent::new("result.rejected", &msg)])
                }
                Err(e) => Err(e),
            }
        });

    let ark = builder.build().expect("build");

    // First store should succeed (store starts at 0 bytes)
    let result = ark
        .process(TestEvent::new("store.entity", "first"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.stored");

    // Second store should be rejected because store size now exceeds 1 byte
    let result = ark
        .process(TestEvent::new("store_after.entity", "second"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.rejected");
    assert!(
        result.events[0].data.contains("max_store_size"),
        "rejection message should mention max_store_size: {}",
        result.events[0].data
    );
}

// ── 52. add_node_rejected_when_max_graph_nodes_exceeded ───

#[test]
fn add_node_rejected_when_max_graph_nodes_exceeded() {
    let graph_factory = petgraph_factory();
    let mut contract = inline_contract();
    contract.max_graph_nodes = 2; // Allow only 2 nodes

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(contract)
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
        .processor("build.*", |event, ctx| {
            match ctx.add_node(&event.data, event.data.as_bytes().to_vec()) {
                Ok(()) => Ok(vec![TestEvent::new("result.added", &event.data)]),
                Err(ProcessorError::ContractLimitExceeded(msg)) => {
                    Ok(vec![TestEvent::new("result.rejected", &msg)])
                }
                Err(e) => Err(e),
            }
        });

    let ark = builder.build().expect("build");

    // First two nodes should succeed
    let r1 = ark.process(TestEvent::new("build.node", "a")).unwrap();
    assert_eq!(r1.events[0].topic, "result.added");

    let r2 = ark.process(TestEvent::new("build.node", "b")).unwrap();
    assert_eq!(r2.events[0].topic, "result.added");

    // Third node should be rejected
    let r3 = ark.process(TestEvent::new("build.node", "c")).unwrap();
    assert_eq!(r3.events[0].topic, "result.rejected");
    assert!(
        r3.events[0].data.contains("max_graph_nodes"),
        "rejection message should mention max_graph_nodes: {}",
        r3.events[0].data
    );
}

// ── 53. add_edge_rejected_when_max_graph_edges_exceeded ───

#[test]
fn add_edge_rejected_when_max_graph_edges_exceeded() {
    let graph_factory = petgraph_factory();
    let mut contract = inline_contract();
    contract.max_graph_edges = 1; // Allow only 1 edge

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(contract)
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
        .processor("build.*", |event, ctx| {
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("link.*", |event, ctx| {
            let parts: Vec<&str> = event.data.split("->").collect();
            if parts.len() == 2 {
                match ctx.add_edge(parts[0], parts[1], 1.0) {
                    Ok(()) => Ok(vec![TestEvent::new("result.linked", &event.data)]),
                    Err(ProcessorError::ContractLimitExceeded(msg)) => {
                        Ok(vec![TestEvent::new("result.rejected", &msg)])
                    }
                    Err(e) => Err(e),
                }
            } else {
                Ok(vec![])
            }
        });

    let ark = builder.build().expect("build");

    // Build 3 nodes
    ark.process(TestEvent::new("build.node", "x")).unwrap();
    ark.process(TestEvent::new("build.node", "y")).unwrap();
    ark.process(TestEvent::new("build.node", "z")).unwrap();

    // First edge should succeed
    let r1 = ark.process(TestEvent::new("link.edge", "x->y")).unwrap();
    assert_eq!(r1.events[0].topic, "result.linked");

    // Second edge should be rejected
    let r2 = ark.process(TestEvent::new("link.edge", "y->z")).unwrap();
    assert_eq!(r2.events[0].topic, "result.rejected");
    assert!(
        r2.events[0].data.contains("max_graph_edges"),
        "rejection message should mention max_graph_edges: {}",
        r2.events[0].data
    );
}
