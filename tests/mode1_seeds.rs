#![cfg(any(feature = "persistence", feature = "encryption"))]

//! Seed operations integration tests (Mode 1 Positive).
//!
//! Tests for SeedForge: create, add data, save, from_existing round-trip,
//! and inspect metadata.

use qbara::config::SeedConfig;
use qbara::seed::forge::{SeedForge, SeedInfo};

// ═══════════════════════════════════════════════════════════
// 93. seed_forge_create_and_save
// ═══════════════════════════════════════════════════════════

#[test]
fn seed_forge_create_and_save() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("test.seed");

    let config = SeedConfig {
        encoder_id: "mock-3d".to_string(),
        dimensions: 3,
        schema_version: 1,
    };

    let mut forge = SeedForge::new(config);

    // Add embeddings.
    forge.add_embedding("emb-1", &[0.1, 0.2, 0.3]);
    forge.add_embedding("emb-2", &[0.4, 0.5, 0.6]);

    // Add indexed fields.
    forge.add_indexed("idx-1", &[("type", "sensor"), ("location", "roof")]);

    // Add graph data.
    forge.add_graph_node("node-a", b"data-a".to_vec());
    forge.add_graph_node("node-b", b"data-b".to_vec());
    forge.add_graph_edge("node-a", "node-b", 1.0);

    // Add a blob.
    forge.add_blob("blob-1", b"\x00\xff binary");

    // Save without signing.
    forge.save(&seed_path, None).unwrap();

    // File exists and has content.
    let metadata = std::fs::metadata(&seed_path).unwrap();
    assert!(metadata.len() > 0, "seed file should have content");
}

// ═══════════════════════════════════════════════════════════
// 94. seed_forge_save_with_signing_produces_sidecar
// ═══════════════════════════════════════════════════════════

#[test]
fn seed_forge_save_with_signing_produces_sidecar() {
    // Without the `signing` feature, passing a signing key should return
    // SeedError::VerificationFailed (Article 13: no placeholder crypto).
    // With the `signing` feature, a .sig sidecar file is produced.

    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("signed.seed");

    let config = SeedConfig {
        encoder_id: "mock-3d".to_string(),
        dimensions: 3,
        schema_version: 1,
    };

    let mut forge = SeedForge::new(config);
    forge.add_embedding("emb-1", &[0.1, 0.2, 0.3]);

    let fake_key = [0u8; 32];

    #[cfg(feature = "signing")]
    {
        forge.save(&seed_path, Some(&fake_key)).unwrap();
        let sig_path = seed_path.with_extension("sig");
        assert!(
            sig_path.exists(),
            ".sig sidecar should exist when signing is enabled"
        );
        let sig_data = std::fs::read(&sig_path).unwrap();
        assert_eq!(sig_data.len(), 64, "ed25519 signature should be 64 bytes");
    }

    #[cfg(not(feature = "signing"))]
    {
        let result = forge.save(&seed_path, Some(&fake_key));
        assert!(
            result.is_err(),
            "save with signing key should fail without signing feature"
        );
    }
}

// ═══════════════════════════════════════════════════════════
// 95. seed_forge_from_existing_round_trip
// ═══════════════════════════════════════════════════════════

#[test]
fn seed_forge_from_existing_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("roundtrip.seed");

    let config = SeedConfig {
        encoder_id: "test-encoder".to_string(),
        dimensions: 4,
        schema_version: 2,
    };

    // Phase 1: create and save initial seed.
    let mut forge = SeedForge::new(config);
    forge.add_embedding("emb-1", &[1.0, 2.0, 3.0, 4.0]);
    forge.add_graph_node("n1", b"node-one".to_vec());
    forge.add_indexed("idx-1", &[("color", "red")]);
    forge.add_blob("blob-1", b"original-data");
    forge.save(&seed_path, None).unwrap();

    // Phase 2: reload from existing and add more data.
    let mut forge2 = SeedForge::from_existing(&seed_path).unwrap();
    forge2.add_embedding("emb-2", &[5.0, 6.0, 7.0, 8.0]);
    forge2.add_graph_node("n2", b"node-two".to_vec());
    forge2.add_graph_edge("n1", "n2", 0.5);

    let seed_path2 = dir.path().join("roundtrip-v2.seed");
    forge2.save(&seed_path2, None).unwrap();

    // Phase 3: inspect the augmented seed to verify everything round-tripped.
    let info = SeedForge::inspect(&seed_path2).unwrap();
    assert_eq!(info.encoder_id, "test-encoder");
    assert_eq!(info.dimensions, 4);
    assert_eq!(info.schema_version, 2);
    assert_eq!(
        info.embedding_count, 2,
        "should have both original and added embedding"
    );
    assert_eq!(info.graph_node_count, 2, "should have both graph nodes");
    assert_eq!(info.graph_edge_count, 1, "should have the added edge");
    assert_eq!(info.indexed_count, 1, "should have the indexed entity");
    assert_eq!(info.blob_count, 1, "should have the original blob");
}

// ═══════════════════════════════════════════════════════════
// 96. seed_no_verify_always_passes
// ═══════════════════════════════════════════════════════════

// SKIPPED: NoVerify does not exist as a public struct. The SeedVerifier trait
// is defined in qbara::traits but no built-in "always-pass" implementation is
// provided. The verify_seed function is pub(crate) and cannot be called from
// integration tests. When a NoVerify struct is added, this test should:
//   - Construct NoVerify
//   - Call verifier.verify(content_hash, signature, signer_id) with arbitrary data
//   - Assert Ok(())

// ═══════════════════════════════════════════════════════════
// 97. seed_inspect_returns_metadata
// ═══════════════════════════════════════════════════════════

#[test]
fn seed_inspect_returns_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("inspect.seed");

    let config = SeedConfig {
        encoder_id: "inspector-enc".to_string(),
        dimensions: 8,
        schema_version: 3,
    };

    let mut forge = SeedForge::new(config);

    // Add a mix of data types.
    forge.add_embedding("e1", &[0.0; 8]);
    forge.add_embedding("e2", &[1.0; 8]);
    forge.add_embedding("e3", &[0.5; 8]);

    forge.add_graph_node("g1", vec![1]);
    forge.add_graph_node("g2", vec![2]);
    forge.add_graph_edge("g1", "g2", 0.75);
    forge.add_graph_edge("g2", "g1", 0.25);

    forge.add_indexed("i1", &[("name", "alpha"), ("rank", "1")]);
    forge.add_indexed("i2", &[("name", "beta")]);

    forge.add_blob("b1", b"blob-one");

    forge.save(&seed_path, None).unwrap();

    let info: SeedInfo = SeedForge::inspect(&seed_path).unwrap();

    assert_eq!(info.encoder_id, "inspector-enc");
    assert_eq!(info.dimensions, 8);
    assert_eq!(info.schema_version, 3);
    assert_eq!(info.embedding_count, 3);
    assert_eq!(info.graph_node_count, 2);
    assert_eq!(info.graph_edge_count, 2);
    assert_eq!(info.indexed_count, 2);
    assert_eq!(info.blob_count, 1);
    assert!(
        !info.content_hash.is_empty(),
        "content hash should be populated"
    );
}
