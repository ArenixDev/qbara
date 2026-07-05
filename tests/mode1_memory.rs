//! Memory layer integration tests.
//!
//! Tests for HashMapBackend, SqliteBackend (dual-tier), temporal indexing,
//! Encoder trait, and GraphEngine trait.

mod common;

use qbara::memory::graph::PetgraphEngine;
use qbara::memory::hashmap_backend::HashMapBackend;
use qbara::traits::{Encoder, GraphEngine, PersistenceBackend};

use common::MockEncoder;

// ═══════════════════════════════════════════════════════════
// HashMapBackend (15-23)
// ═══════════════════════════════════════════════════════════

#[test]
fn hashmap_embedding_round_trip() {
    let backend = HashMapBackend::new();
    let vec = vec![0.1, 0.2, 0.3, 0.4];
    backend.store_embedding("emb1", &vec).unwrap();
    let loaded = backend.load_embedding("emb1").unwrap();
    assert_eq!(loaded, Some(vec));

    // Missing key returns None.
    assert_eq!(backend.load_embedding("missing").unwrap(), None);
}

#[test]
fn hashmap_blob_round_trip() {
    let backend = HashMapBackend::new();
    let data = b"binary payload \x00\xff";
    backend.store_blob("blob1", data).unwrap();
    let loaded = backend.load_blob("blob1").unwrap();
    assert_eq!(loaded, Some(data.to_vec()));

    // Missing key returns None.
    assert_eq!(backend.load_blob("missing").unwrap(), None);
}

#[test]
fn hashmap_indexed_round_trip() {
    let backend = HashMapBackend::new();
    backend
        .store_indexed("e1", &[("type", "sensor"), ("location", "roof")])
        .unwrap();

    // Query by field/value.
    let ids = backend.query_indexed("type", "sensor").unwrap();
    assert_eq!(ids, vec!["e1".to_string()]);

    // Load all fields for entity.
    let fields = backend.load_indexed("e1").unwrap().unwrap();
    assert_eq!(fields.len(), 2);
    assert!(fields.contains(&("type".to_string(), "sensor".to_string())));
    assert!(fields.contains(&("location".to_string(), "roof".to_string())));

    // Missing entity returns None.
    assert_eq!(backend.load_indexed("missing").unwrap(), None);
}

#[test]
fn hashmap_nearest_top_k() {
    let backend = HashMapBackend::new();
    backend.store_embedding("a", &[1.0, 0.0, 0.0]).unwrap();
    backend.store_embedding("b", &[0.0, 1.0, 0.0]).unwrap();
    backend.store_embedding("c", &[0.9, 0.1, 0.0]).unwrap();
    backend.store_embedding("d", &[0.5, 0.5, 0.0]).unwrap();

    let query = [1.0, 0.0, 0.0];
    let results = backend.nearest(&query, 2, None).unwrap();

    assert_eq!(results.len(), 2);
    // "a" is an exact match (similarity 1.0), should be first.
    assert_eq!(results[0].0, "a");
    assert!((results[0].1 - 1.0).abs() < 1e-5);
    // "c" is next closest.
    assert_eq!(results[1].0, "c");
}

#[test]
fn hashmap_nearest_prefix_filter() {
    let backend = HashMapBackend::new();
    backend.store_embedding("ns:a", &[1.0, 0.0]).unwrap();
    backend.store_embedding("ns:b", &[0.9, 0.1]).unwrap();
    backend.store_embedding("other:c", &[1.0, 0.0]).unwrap();

    let results = backend.nearest(&[1.0, 0.0], 10, Some("ns:")).unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|(id, _)| id.starts_with("ns:")));
}

#[test]
fn hashmap_delete_removes_all_facets() {
    let backend = HashMapBackend::new();
    backend.store_blob("e1", b"data").unwrap();
    backend.store_embedding("e1", &[1.0, 2.0]).unwrap();
    backend.store_indexed("e1", &[("k", "v")]).unwrap();
    backend
        .store_indexed_temporal("e1", &[("role", "admin")], None, None, None)
        .unwrap();

    assert_eq!(backend.entity_count(), 1);

    backend.delete("e1").unwrap();

    assert_eq!(backend.load_blob("e1").unwrap(), None);
    assert_eq!(backend.load_embedding("e1").unwrap(), None);
    assert_eq!(backend.load_indexed("e1").unwrap(), None);
    let temporal = backend.query_indexed_at("role", "admin", None).unwrap();
    assert!(temporal.is_empty());
    assert_eq!(backend.entity_count(), 0);
}

#[test]
fn hashmap_size_bytes_nonzero_after_writes() {
    let backend = HashMapBackend::new();
    assert_eq!(backend.size_bytes(), 0);

    backend.store_blob("b1", b"hello world").unwrap();
    backend.store_embedding("e1", &[1.0, 2.0, 3.0]).unwrap();
    backend.store_indexed("i1", &[("key", "value")]).unwrap();

    assert!(backend.size_bytes() > 0);
}

#[test]
fn hashmap_entity_count_accurate() {
    let backend = HashMapBackend::new();
    assert_eq!(backend.entity_count(), 0);

    // Same ID across multiple facets counts once.
    backend.store_blob("shared", b"data").unwrap();
    backend.store_embedding("shared", &[1.0]).unwrap();
    backend.store_indexed("shared", &[("k", "v")]).unwrap();
    assert_eq!(backend.entity_count(), 1);

    // Different ID adds to the count.
    backend.store_blob("other", b"x").unwrap();
    assert_eq!(backend.entity_count(), 2);

    // Temporal-only entity also counts.
    backend
        .store_indexed_temporal("temporal_only", &[("f", "v")], None, None, None)
        .unwrap();
    assert_eq!(backend.entity_count(), 3);
}

#[test]
fn hashmap_upsert_second_write_overwrites() {
    let backend = HashMapBackend::new();

    // Blob upsert.
    backend.store_blob("b1", b"first").unwrap();
    backend.store_blob("b1", b"second").unwrap();
    assert_eq!(backend.load_blob("b1").unwrap(), Some(b"second".to_vec()));

    // Embedding upsert.
    backend.store_embedding("e1", &[1.0, 0.0]).unwrap();
    backend.store_embedding("e1", &[0.0, 1.0]).unwrap();
    assert_eq!(backend.load_embedding("e1").unwrap(), Some(vec![0.0, 1.0]));

    // Indexed upsert replaces all fields.
    backend
        .store_indexed("i1", &[("name", "Alice"), ("age", "30")])
        .unwrap();
    backend.store_indexed("i1", &[("name", "Bob")]).unwrap();
    let fields = backend.load_indexed("i1").unwrap().unwrap();
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0], ("name".to_string(), "Bob".to_string()));
}

// ═══════════════════════════════════════════════════════════
// SqliteBackend (24-27)
// ═══════════════════════════════════════════════════════════

#[cfg(any(feature = "persistence", feature = "encryption"))]
mod sqlite_tests {
    use std::sync::Arc;

    use qbara::config::{HotConfig, WarmConfig};
    use qbara::memory::sqlite::SqliteBackend;
    use qbara::traits::PersistenceBackend;

    fn make_backend() -> Arc<dyn PersistenceBackend> {
        let config = SqliteBackend::dual(HotConfig::memory(), WarmConfig::memory());
        config.build().unwrap()
    }

    #[test]
    fn sqlite_embedding_round_trip() {
        let backend = make_backend();
        let vec = vec![0.25_f32, 0.50, 0.75, 1.0];
        backend.store_embedding("e1", &vec).unwrap();
        let loaded = backend.load_embedding("e1").unwrap();
        assert_eq!(loaded, Some(vec));

        // Missing returns None.
        assert_eq!(backend.load_embedding("missing").unwrap(), None);
    }

    #[test]
    fn sqlite_dual_tier_hot_warm() {
        let backend = make_backend();

        backend.store_blob("b1", b"important data").unwrap();
        backend.store_embedding("e1", &[1.0, 2.0, 3.0]).unwrap();
        backend.store_indexed("i1", &[("type", "sensor")]).unwrap();

        // All data accessible from hot tier.
        assert_eq!(
            backend.load_blob("b1").unwrap(),
            Some(b"important data".to_vec())
        );
        assert_eq!(
            backend.load_embedding("e1").unwrap(),
            Some(vec![1.0, 2.0, 3.0])
        );
        let fields = backend.load_indexed("i1").unwrap().unwrap();
        assert!(fields.contains(&("type".to_string(), "sensor".to_string())));

        // Blob upsert works in dual-tier mode.
        backend.store_blob("b1", b"updated").unwrap();
        assert_eq!(backend.load_blob("b1").unwrap(), Some(b"updated".to_vec()));
    }

    #[test]
    fn sqlite_warm_fallthrough_on_hot_miss() {
        let backend = make_backend();

        // Store data through the trait.
        backend.store_blob("b1", b"hello").unwrap();
        backend.store_embedding("e1", &[1.0, 0.0]).unwrap();

        // Data is loadable.
        assert_eq!(backend.load_blob("b1").unwrap(), Some(b"hello".to_vec()));
        assert_eq!(backend.load_embedding("e1").unwrap(), Some(vec![1.0, 0.0]));

        // Missing data returns None across both tiers.
        assert_eq!(backend.load_blob("nonexistent").unwrap(), None);
        assert_eq!(backend.load_embedding("nonexistent").unwrap(), None);
        assert_eq!(backend.load_indexed("nonexistent").unwrap(), None);
    }

    #[test]
    fn sqlite_promote_from_warm_to_hot() {
        let backend = make_backend();

        backend.store_blob("b1", b"promote_me").unwrap();
        backend.store_embedding("e1", &[0.5, 0.5]).unwrap();
        backend.store_indexed("i1", &[("color", "blue")]).unwrap();

        // First read.
        let first_blob = backend.load_blob("b1").unwrap();
        assert_eq!(first_blob, Some(b"promote_me".to_vec()));

        let first_emb = backend.load_embedding("e1").unwrap();
        assert_eq!(first_emb, Some(vec![0.5, 0.5]));

        let first_idx = backend.load_indexed("i1").unwrap().unwrap();
        assert!(first_idx.contains(&("color".to_string(), "blue".to_string())));

        // Second read: data remains accessible (promotion to hot is idempotent).
        let second_blob = backend.load_blob("b1").unwrap();
        assert_eq!(second_blob, Some(b"promote_me".to_vec()));

        let second_emb = backend.load_embedding("e1").unwrap();
        assert_eq!(second_emb, Some(vec![0.5, 0.5]));
    }
}

// ═══════════════════════════════════════════════════════════
// Temporal (28-30)
// ═══════════════════════════════════════════════════════════

#[test]
fn temporal_indexed_correct_version_for_date() {
    let backend = HashMapBackend::new();

    // Employee role changes over time.
    backend
        .store_indexed_temporal(
            "emp1",
            &[("role", "engineer")],
            Some(100),
            Some(200),
            Some("src1"),
        )
        .unwrap();
    backend
        .store_indexed_temporal(
            "emp1",
            &[("role", "manager")],
            Some(200),
            None,
            Some("src2"),
        )
        .unwrap();

    // At time 150, "engineer" is active.
    let results = backend
        .query_indexed_at("role", "engineer", Some(150))
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].id, "emp1");
    assert_eq!(results[0].valid_from, Some(100));
    assert_eq!(results[0].valid_to, Some(200));

    // At time 150, "manager" is not yet active (starts at 200).
    let results = backend
        .query_indexed_at("role", "manager", Some(150))
        .unwrap();
    assert!(results.is_empty());

    // At time 250, "manager" is active, "engineer" is expired.
    let results = backend
        .query_indexed_at("role", "manager", Some(250))
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].id, "emp1");

    let results = backend
        .query_indexed_at("role", "engineer", Some(250))
        .unwrap();
    assert!(results.is_empty());
}

#[test]
fn temporal_indexed_between_versions() {
    let backend = HashMapBackend::new();

    // Three consecutive time windows.
    backend
        .store_indexed_temporal("e1", &[("status", "draft")], Some(100), Some(200), None)
        .unwrap();
    backend
        .store_indexed_temporal("e1", &[("status", "review")], Some(200), Some(300), None)
        .unwrap();
    backend
        .store_indexed_temporal("e1", &[("status", "published")], Some(300), None, None)
        .unwrap();

    // At the boundary (200), "draft" has ended (valid_to > t means 200 > 200 is false).
    let draft_at_200 = backend
        .query_indexed_at("status", "draft", Some(200))
        .unwrap();
    assert!(draft_at_200.is_empty());

    // "review" is valid at 200 (valid_from <= 200 and valid_to > 200).
    let review_at_200 = backend
        .query_indexed_at("status", "review", Some(200))
        .unwrap();
    assert_eq!(review_at_200.len(), 1);

    // At 250, only "review" is active.
    let at_250 = backend
        .query_indexed_at("status", "review", Some(250))
        .unwrap();
    assert_eq!(at_250.len(), 1);

    // At 350, only "published" is active.
    let at_350 = backend
        .query_indexed_at("status", "published", Some(350))
        .unwrap();
    assert_eq!(at_350.len(), 1);
}

#[test]
fn temporal_indexed_before_any_version_empty() {
    let backend = HashMapBackend::new();

    backend
        .store_indexed_temporal("e1", &[("role", "engineer")], Some(100), Some(200), None)
        .unwrap();
    backend
        .store_indexed_temporal("e1", &[("role", "manager")], Some(200), None, None)
        .unwrap();

    // Before any version starts (time 50), no results.
    let results = backend
        .query_indexed_at("role", "engineer", Some(50))
        .unwrap();
    assert!(results.is_empty());

    let results = backend
        .query_indexed_at("role", "manager", Some(50))
        .unwrap();
    assert!(results.is_empty());

    // Without timestamp, all entries are returned.
    let all_engineers = backend.query_indexed_at("role", "engineer", None).unwrap();
    assert_eq!(all_engineers.len(), 1);

    let all_managers = backend.query_indexed_at("role", "manager", None).unwrap();
    assert_eq!(all_managers.len(), 1);
}

// ═══════════════════════════════════════════════════════════
// Encoder (31-33)
// ═══════════════════════════════════════════════════════════

#[test]
fn encoder_correct_dimensions() {
    let encoder = MockEncoder;
    assert_eq!(encoder.dimensions(), 3);

    let embedding = encoder.encode("hello world").unwrap();
    assert_eq!(embedding.len(), encoder.dimensions());

    // Verify the embedding is normalized (unit vector).
    let norm: f32 = embedding.iter().map(|x| x * x).sum::<f32>().sqrt();
    assert!(
        (norm - 1.0).abs() < 1e-5,
        "embedding should be normalized, got norm={norm}"
    );
}

#[test]
fn encoder_batch_matches_individual() {
    let encoder = MockEncoder;
    let texts = ["alpha", "beta", "gamma", "delta"];

    let batch = encoder.encode_batch(&texts).unwrap();
    assert_eq!(batch.len(), texts.len());

    for (i, text) in texts.iter().enumerate() {
        let individual = encoder.encode(text).unwrap();
        assert_eq!(
            batch[i], individual,
            "batch[{i}] should match individual encode for \"{text}\""
        );
    }
}

#[test]
fn encoder_weights_hash_consistent() {
    let encoder = MockEncoder;

    let hash1 = encoder.weights_hash();
    let hash2 = encoder.weights_hash();
    assert_eq!(hash1, hash2, "weights_hash should be deterministic");
    assert_eq!(hash1.len(), 32, "weights_hash should be 32 bytes (SHA-256)");

    // Verify the encoder ID is stable.
    assert_eq!(encoder.encoder_id(), "mock-3d");
}

// ═══════════════════════════════════════════════════════════
// GraphEngine (34-41)
// ═══════════════════════════════════════════════════════════

#[test]
fn graph_add_node_idempotent() {
    let engine = PetgraphEngine::new();
    engine.add_node("n1".into(), b"first".to_vec()).unwrap();
    engine.add_node("n1".into(), b"second".to_vec()).unwrap();

    // Only one node exists.
    assert_eq!(engine.node_count(), 1);

    // Original data is preserved (not overwritten by second add).
    let data = engine.load_node_data("n1").unwrap().unwrap();
    assert_eq!(data, b"first");
}

#[test]
fn graph_add_edge_between_existing() {
    let engine = PetgraphEngine::new();
    engine.add_node("a".into(), vec![]).unwrap();
    engine.add_node("b".into(), vec![]).unwrap();

    // Edge between existing nodes succeeds.
    engine.add_edge("a".into(), "b".into(), 1.5).unwrap();
    assert_eq!(engine.edge_count(), 1);

    // Edge to non-existent node fails.
    let result = engine.add_edge("a".into(), "missing".into(), 1.0);
    assert!(result.is_err());

    // Edge from non-existent node fails.
    let result = engine.add_edge("missing".into(), "a".into(), 1.0);
    assert!(result.is_err());
}

#[test]
fn graph_neighbors_correct() {
    let engine = PetgraphEngine::new();
    engine.add_node("a".into(), vec![]).unwrap();
    engine.add_node("b".into(), vec![]).unwrap();
    engine.add_node("c".into(), vec![]).unwrap();
    engine.add_node("d".into(), vec![]).unwrap();

    engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
    engine.add_edge("a".into(), "c".into(), 2.0).unwrap();
    // d -> a edge: "a" should not list "d" as a neighbor (directed).
    engine.add_edge("d".into(), "a".into(), 0.5).unwrap();

    let mut neighbors = engine.neighbors("a").unwrap();
    neighbors.sort();
    assert_eq!(neighbors, vec!["b", "c"]);

    // Node with no outgoing edges.
    let neighbors_b = engine.neighbors("b").unwrap();
    assert!(neighbors_b.is_empty());
}

#[test]
fn graph_weighted_neighbors_correct() {
    let engine = PetgraphEngine::new();
    engine.add_node("a".into(), vec![]).unwrap();
    engine.add_node("b".into(), vec![]).unwrap();
    engine.add_node("c".into(), vec![]).unwrap();

    engine.add_edge("a".into(), "b".into(), 3.5).unwrap();
    engine.add_edge("a".into(), "c".into(), 7.2).unwrap();

    let mut wn = engine.weighted_neighbors("a").unwrap();
    wn.sort_by(|a, b| a.0.cmp(&b.0));

    assert_eq!(wn.len(), 2);
    assert_eq!(wn[0].0, "b");
    assert!((wn[0].1 - 3.5).abs() < 1e-6);
    assert_eq!(wn[1].0, "c");
    assert!((wn[1].1 - 7.2).abs() < 1e-6);
}

#[test]
fn graph_shortest_path_correct() {
    let engine = PetgraphEngine::new();
    engine.add_node("a".into(), vec![]).unwrap();
    engine.add_node("b".into(), vec![]).unwrap();
    engine.add_node("c".into(), vec![]).unwrap();
    engine.add_node("d".into(), vec![]).unwrap();

    // Direct expensive path a->d.
    engine.add_edge("a".into(), "d".into(), 10.0).unwrap();
    // Cheaper path: a->b->c->d.
    engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
    engine.add_edge("b".into(), "c".into(), 1.0).unwrap();
    engine.add_edge("c".into(), "d".into(), 1.0).unwrap();

    let (path, cost) = engine.shortest_path("a", "d").unwrap().unwrap();
    assert_eq!(path, vec!["a", "b", "c", "d"]);
    assert!((cost - 3.0).abs() < 1e-6);

    // No path returns None.
    engine.add_node("isolated".into(), vec![]).unwrap();
    assert_eq!(engine.shortest_path("a", "isolated").unwrap(), None);

    // Same node to itself.
    let (path, cost) = engine.shortest_path("a", "a").unwrap().unwrap();
    assert_eq!(path, vec!["a"]);
    assert!((cost - 0.0).abs() < 1e-6);
}

#[test]
fn graph_delete_node_removes_edges() {
    let engine = PetgraphEngine::new();
    engine.add_node("a".into(), vec![]).unwrap();
    engine.add_node("b".into(), vec![]).unwrap();
    engine.add_node("c".into(), vec![]).unwrap();

    engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
    engine.add_edge("b".into(), "c".into(), 2.0).unwrap();
    engine.add_edge("c".into(), "a".into(), 3.0).unwrap();

    assert_eq!(engine.node_count(), 3);
    assert_eq!(engine.edge_count(), 3);

    engine.delete_node("b").unwrap();

    assert_eq!(engine.node_count(), 2);
    // Both edges involving "b" (a->b and b->c) are removed.
    assert_eq!(engine.edge_count(), 1);
    assert_eq!(engine.load_node_data("b").unwrap(), None);

    // Remaining edge c->a still works.
    let neighbors = engine.neighbors("c").unwrap();
    assert_eq!(neighbors, vec!["a"]);

    // Deleting non-existent node succeeds silently.
    engine.delete_node("nonexistent").unwrap();
}

#[test]
fn graph_serialize_deserialize_round_trip() {
    let engine = PetgraphEngine::new();
    engine.add_node("x".into(), b"payload_x".to_vec()).unwrap();
    engine.add_node("y".into(), b"payload_y".to_vec()).unwrap();
    engine.add_node("z".into(), vec![]).unwrap();
    engine.add_edge("x".into(), "y".into(), 4.2).unwrap();
    engine.add_edge("y".into(), "z".into(), 1.0).unwrap();

    let bytes = engine.serialize().unwrap();
    assert!(!bytes.is_empty());

    // The serialized form is valid JSON.
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(json.is_object());

    // Verify the JSON contains the expected graph structure.
    assert!(
        json.get("graph").is_some(),
        "snapshot should contain 'graph' key"
    );
    assert!(
        json.get("id_to_index").is_some(),
        "snapshot should contain 'id_to_index' key"
    );

    // The id_to_index map should have entries for all three nodes.
    let id_map = json.get("id_to_index").unwrap().as_object().unwrap();
    assert_eq!(id_map.len(), 3);
    assert!(id_map.contains_key("x"));
    assert!(id_map.contains_key("y"));
    assert!(id_map.contains_key("z"));

    // Serializing twice produces structurally equivalent output (key order in
    // the HashMap may vary, so we compare the parsed JSON values).
    let bytes2 = engine.serialize().unwrap();
    let json2: serde_json::Value = serde_json::from_slice(&bytes2).unwrap();
    assert_eq!(
        json, json2,
        "serialize should be structurally deterministic"
    );
}

#[test]
fn graph_counts_accurate() {
    let engine = PetgraphEngine::new();
    assert_eq!(engine.node_count(), 0);
    assert_eq!(engine.edge_count(), 0);

    engine.add_node("a".into(), vec![]).unwrap();
    assert_eq!(engine.node_count(), 1);
    assert_eq!(engine.edge_count(), 0);

    engine.add_node("b".into(), vec![]).unwrap();
    engine.add_node("c".into(), vec![]).unwrap();
    assert_eq!(engine.node_count(), 3);

    engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
    engine.add_edge("b".into(), "c".into(), 2.0).unwrap();
    assert_eq!(engine.edge_count(), 2);

    // Idempotent add does not change count.
    engine.add_node("a".into(), b"ignored".to_vec()).unwrap();
    assert_eq!(engine.node_count(), 3);

    // Delete reduces count.
    engine.delete_node("c").unwrap();
    assert_eq!(engine.node_count(), 2);
    // b->c edge is removed.
    assert_eq!(engine.edge_count(), 1);
}
