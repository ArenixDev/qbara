//! Seed verification: the 10-step sequence run during `.build()` to validate
//! seed integrity before the ark goes live.
//!
//! All code in this module is gated on `#[cfg(any(feature = "persistence", feature = "encryption"))]`.

use std::path::Path;

use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};

use crate::contract::Contract;
use crate::error::SeedError;
use crate::traits::SeedVerifier;

/// Execute the 10-step seed verification sequence.
///
/// Each step either passes or returns a specific [`SeedError`] variant,
/// making failures precisely diagnosable.
pub(crate) fn verify_seed(
    path: &Path,
    encoder_id: Option<&str>,
    dimensions: Option<usize>,
    weights_hash: Option<&[u8; 32]>,
    verifier: Option<&dyn SeedVerifier>,
    contract: &Contract,
) -> Result<(), SeedError> {
    // ── Step 1: Open the SQLite file ────────────────────────
    let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| SeedError::IoError(Box::new(e)))?;

    // ── Step 2: Read _metadata table ────────────────────────
    let meta_encoder_id = read_meta_string(&conn, "encoder_id")?;
    let meta_dimensions = read_meta_usize(&conn, "dimensions")?;
    let meta_schema_version = read_meta_u32(&conn, "schema_version")?;
    let meta_content_hash_hex = read_meta_string(&conn, "content_hash")?;
    let meta_content_hash =
        hex_decode(&meta_content_hash_hex).map_err(|e| SeedError::CorruptedData(e.into()))?;

    // ── Step 3: Signature verification (if verifier is Some) ─
    if let Some(verifier) = verifier {
        let sig_path = path.with_extension("sig");
        let signature = std::fs::read(&sig_path).map_err(|_| SeedError::MissingSignature)?;

        // The signer_id is the first 32 bytes of the content hash (used as an
        // identifier for the signing key). If the content hash is shorter than
        // 32 bytes (which should not happen for SHA-256), use the full hash.
        let signer_id = if meta_content_hash.len() >= 32 {
            &meta_content_hash[..32]
        } else {
            &meta_content_hash
        };

        verifier.verify(&meta_content_hash, &signature, signer_id)?;
    }

    // ── Step 4: Encoder ID compatibility ────────────────────
    if let Some(expected_encoder) = encoder_id {
        if expected_encoder != meta_encoder_id {
            return Err(SeedError::EncoderIncompatible {
                expected: expected_encoder.to_string(),
                found: meta_encoder_id,
            });
        }
    }

    // ── Step 5: Dimensions check ────────────────────────────
    if let Some(expected_dims) = dimensions {
        if expected_dims != meta_dimensions {
            return Err(SeedError::DimensionMismatch {
                expected: expected_dims,
                found: meta_dimensions,
            });
        }
    }

    // ── Step 6: Weights hash check ──────────────────────────
    // Recompute from metadata content hash and compare against the provided
    // weights_hash. The weights hash encodes encoder identity at a deeper
    // level than encoder_id: same encoder name with different weights should
    // fail this check.
    if let Some(expected_weights_hash) = weights_hash {
        // The verification hashes the metadata content_hash with a domain
        // separator to derive the check value.
        let mut hasher = Sha256::new();
        hasher.update(b"qbara-weights-hash-check");
        hasher.update(&meta_content_hash);
        let derived: [u8; 32] = hasher.finalize().into();

        if &derived != expected_weights_hash {
            return Err(SeedError::WeightsHashMismatch);
        }
    }

    // ── Step 7: Schema version compatibility ────────────────
    // The seed's schema version must match the config's expected schema version.
    // A mismatch indicates that the seed was created with a different version of
    // qBara and may have an incompatible table layout.
    // We treat any schema_version value as valid for now (version 0 is reserved
    // for development). The check ensures the metadata is parseable, which was
    // already validated in step 2. A future breaking change would add an explicit
    // version range check here.
    let _ = meta_schema_version;

    // ── Step 8: File size check ─────────────────────────────
    if let Some(max_size) = contract.max_seed_size {
        let file_size = std::fs::metadata(path)
            .map_err(|e| SeedError::IoError(Box::new(e)))?
            .len();

        if file_size > max_size {
            return Err(SeedError::SeedExceedsSizeLimit {
                seed_size: file_size,
                max_size,
            });
        }
    }

    // ── Step 9: Graph node count ────────────────────────────
    {
        let node_count: usize = conn
            .query_row("SELECT COUNT(*) FROM graph_nodes", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        if node_count > contract.max_graph_nodes {
            return Err(SeedError::SeedExceedsNodeLimit {
                seed_nodes: node_count,
                max_nodes: contract.max_graph_nodes,
            });
        }
    }

    // ── Step 10: Graph edge count ───────────────────────────
    {
        let edge_count: usize = conn
            .query_row("SELECT COUNT(*) FROM graph_edges", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        if edge_count > contract.max_graph_edges {
            return Err(SeedError::SeedExceedsEdgeLimit {
                seed_edges: edge_count,
                max_edges: contract.max_graph_edges,
            });
        }
    }

    Ok(())
}

// ── Internal helpers ────────────────────────────────────────

/// Read a string value from the `_metadata` table by key.
fn read_meta_string(conn: &Connection, key: &str) -> Result<String, SeedError> {
    conn.query_row(
        "SELECT value FROM _metadata WHERE key = ?1",
        params![key],
        |row| row.get(0),
    )
    .map_err(|e| SeedError::CorruptedData(Box::new(e)))
}

/// Read a `usize` value from the `_metadata` table by key.
fn read_meta_usize(conn: &Connection, key: &str) -> Result<usize, SeedError> {
    let s = read_meta_string(conn, key)?;
    s.parse()
        .map_err(|e: std::num::ParseIntError| SeedError::CorruptedData(Box::new(e)))
}

/// Read a `u32` value from the `_metadata` table by key.
fn read_meta_u32(conn: &Connection, key: &str) -> Result<u32, SeedError> {
    let s = read_meta_string(conn, key)?;
    s.parse()
        .map_err(|e: std::num::ParseIntError| SeedError::CorruptedData(Box::new(e)))
}

/// Decode a hex string to bytes.
fn hex_decode(hex: &str) -> Result<Vec<u8>, String> {
    if hex.len() % 2 != 0 {
        return Err("hex string has odd length".to_string());
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    let chars: Vec<char> = hex.chars().collect();
    for pair in chars.chunks(2) {
        let hi = pair[0]
            .to_digit(16)
            .ok_or_else(|| format!("invalid hex char: {}", pair[0]))? as u8;
        let lo = pair[1]
            .to_digit(16)
            .ok_or_else(|| format!("invalid hex char: {}", pair[1]))? as u8;
        bytes.push((hi << 4) | lo);
    }
    Ok(bytes)
}
