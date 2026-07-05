//! `SeedForge`: a deployer-facing build tool for creating signed SQLite seed files.
//!
//! All code in this module is gated on `#[cfg(any(feature = "persistence", feature = "encryption"))]`.

use std::path::Path;

use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};

use crate::config::SeedConfig;
use crate::error::SeedError;

/// Metadata about a seed file, returned by [`SeedForge::inspect`].
#[derive(Debug, Clone)]
pub struct SeedInfo {
    pub encoder_id: String,
    pub dimensions: usize,
    pub schema_version: u32,
    pub content_hash: Vec<u8>,
    pub embedding_count: usize,
    pub graph_node_count: usize,
    pub graph_edge_count: usize,
    pub indexed_count: usize,
    pub blob_count: usize,
    pub temporal_count: usize,
    pub wasm_module_count: usize,
    pub has_encoder: bool,
    pub capabilities: Vec<String>,
}

/// Build-time tool for creating and inspecting signed SQLite seed files.
///
/// Accumulates embeddings, graph nodes, graph edges, indexed fields, and blobs
/// in memory, then writes them to a SQLite database via [`SeedForge::save`].
pub struct SeedForge {
    config: SeedConfig,
    embeddings: Vec<(String, Vec<f32>, u64)>, // (id, vector, expires_at)
    graph_nodes: Vec<(String, Vec<u8>)>,
    graph_edges: Vec<(String, String, f32)>,
    indexed: Vec<(String, Vec<(String, String)>)>,
    indexed_temporal: Vec<TemporalEntry>,
    blobs: Vec<(String, Vec<u8>)>,
    wasm_modules: Vec<(String, Vec<u8>)>,
    encoder_bundle: Option<(Vec<u8>, String)>, // (model_bytes, format)
    capabilities: Vec<String>,
}

/// A temporal indexed entry for the seed.
struct TemporalEntry {
    id: String,
    fields: Vec<(String, String)>,
    valid_from: Option<u64>,
    valid_to: Option<u64>,
    source_id: Option<String>,
}

impl SeedForge {
    /// Create a new forge with the given encoder metadata.
    pub fn new(config: SeedConfig) -> Self {
        Self {
            config,
            embeddings: Vec::new(),
            graph_nodes: Vec::new(),
            graph_edges: Vec::new(),
            indexed: Vec::new(),
            indexed_temporal: Vec::new(),
            blobs: Vec::new(),
            wasm_modules: Vec::new(),
            encoder_bundle: None,
            capabilities: Vec::new(),
        }
    }

    /// Add an embedding vector keyed by `id`. No expiration.
    pub fn add_embedding(&mut self, id: &str, vector: &[f32]) {
        self.embeddings.push((id.to_string(), vector.to_vec(), 0));
    }

    /// Add an embedding with a TTL. `expires_at` is a Unix timestamp;
    /// 0 means no expiration.
    pub fn add_embedding_with_ttl(&mut self, id: &str, vector: &[f32], expires_at: u64) {
        self.embeddings
            .push((id.to_string(), vector.to_vec(), expires_at));
    }

    /// Add a graph node with associated binary data.
    pub fn add_graph_node(&mut self, id: &str, data: Vec<u8>) {
        self.graph_nodes.push((id.to_string(), data));
    }

    /// Add a directed, weighted graph edge.
    pub fn add_graph_edge(&mut self, from: &str, to: &str, weight: f32) {
        self.graph_edges
            .push((from.to_string(), to.to_string(), weight));
    }

    /// Add a set of indexed key-value fields keyed by `id`.
    pub fn add_indexed(&mut self, id: &str, fields: &[(&str, &str)]) {
        let owned: Vec<(String, String)> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        self.indexed.push((id.to_string(), owned));
    }

    /// Add a binary blob keyed by `id`.
    pub fn add_blob(&mut self, id: &str, data: &[u8]) {
        self.blobs.push((id.to_string(), data.to_vec()));
    }

    /// Add temporal indexed fields with validity window and provenance.
    pub fn add_indexed_temporal(
        &mut self,
        id: &str,
        fields: &[(&str, &str)],
        valid_from: Option<u64>,
        valid_to: Option<u64>,
        source_id: Option<&str>,
    ) {
        let owned_fields: Vec<(String, String)> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        self.indexed_temporal.push(TemporalEntry {
            id: id.to_string(),
            fields: owned_fields,
            valid_from,
            valid_to,
            source_id: source_id.map(String::from),
        });
    }

    /// Add a WASM processor module to the seed.
    pub fn add_wasm_module(&mut self, name: &str, bytecode: &[u8]) {
        self.wasm_modules
            .push((name.to_string(), bytecode.to_vec()));
    }

    /// Bundle an encoder model (e.g., ONNX file) with the seed.
    /// The `format` string identifies the model format ("onnx", "gguf", etc.).
    pub fn bundle_encoder(&mut self, model_bytes: &[u8], format: &str) {
        self.encoder_bundle = Some((model_bytes.to_vec(), format.to_string()));
    }

    /// Declare a capability this seed's processors require.
    /// Method-level ("encode", "classify", "store_embedding") or
    /// category shortcut ("write", "read", "bridge:topic.pattern").
    pub fn add_capability(&mut self, capability: &str) {
        self.capabilities.push(capability.to_string());
    }

    /// Set all capabilities at once, replacing any previously declared.
    pub fn set_capabilities(&mut self, capabilities: &[&str]) {
        self.capabilities = capabilities.iter().map(|s| (*s).to_string()).collect();
    }

    /// Bulk import embeddings from an iterator.
    pub fn import_embeddings(&mut self, iter: impl Iterator<Item = (String, Vec<f32>)>) {
        for (id, vec) in iter {
            self.embeddings.push((id, vec, 0));
        }
    }

    /// Bulk import graph edges from an iterator.
    pub fn import_graph_edges(&mut self, iter: impl Iterator<Item = (String, String, f32)>) {
        for (from, to, weight) in iter {
            self.graph_edges.push((from, to, weight));
        }
    }

    /// Write all accumulated data to a SQLite seed file at `path`.
    ///
    /// If `signing_key` is `Some` and the `signing` feature is enabled, an ed25519
    /// signature is written to a `.sig` sidecar file. If `signing_key` is `Some`
    /// but the `signing` feature is not enabled, returns [`SeedError::VerificationFailed`].
    pub fn save(&self, path: &Path, signing_key: Option<&[u8]>) -> Result<(), SeedError> {
        // If a signing key was provided but the signing feature is not compiled in,
        // we cannot create a valid signature and must error out (Article 13: no
        // placeholder cryptography).
        #[cfg(not(feature = "signing"))]
        {
            if signing_key.is_some() {
                return Err(SeedError::VerificationFailed);
            }
        }

        let conn = Connection::open(path).map_err(|e| SeedError::IoError(Box::new(e)))?;

        // Use WAL mode for safer writes, then create all tables inside a
        // single transaction.
        conn.execute_batch("PRAGMA journal_mode=WAL;")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        create_tables(&conn)?;

        let tx = conn
            .unchecked_transaction()
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        // ── Write embeddings ────────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO embeddings (id, vector, expires_at) VALUES (?1, ?2, ?3)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for (id, vector, expires_at) in &self.embeddings {
                let blob = f32_slice_to_bytes(vector);
                let exp = i64::try_from(*expires_at).unwrap_or(i64::MAX);
                stmt.execute(params![id, blob, exp])
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;
            }
        }

        // ── Write graph nodes ───────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO graph_nodes (id, data) VALUES (?1, ?2)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for (id, data) in &self.graph_nodes {
                stmt.execute(params![id, data.as_slice()])
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;
            }
        }

        // ── Write graph edges ───────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO graph_edges (from_id, to_id, weight) VALUES (?1, ?2, ?3)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for (from, to, weight) in &self.graph_edges {
                stmt.execute(params![from, to, *weight as f64])
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;
            }
        }

        // ── Write indexed fields ────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO indexed (id, field, value) VALUES (?1, ?2, ?3)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for (id, fields) in &self.indexed {
                for (field, value) in fields {
                    stmt.execute(params![id, field, value])
                        .map_err(|e| SeedError::IoError(Box::new(e)))?;
                }
            }
        }

        // ── Write blobs ─────────────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO blobs (id, data) VALUES (?1, ?2)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for (id, data) in &self.blobs {
                stmt.execute(params![id, data.as_slice()])
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;
            }
        }

        // ── Write temporal indexed fields ───────────────────
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO indexed_temporal (id, field, value, valid_from, valid_to, source_id) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for entry in &self.indexed_temporal {
                for (field, value) in &entry.fields {
                    let vf = entry
                        .valid_from
                        .map(|v| i64::try_from(v).unwrap_or(i64::MAX));
                    let vt = entry.valid_to.map(|v| i64::try_from(v).unwrap_or(i64::MAX));
                    stmt.execute(params![entry.id, field, value, vf, vt, entry.source_id])
                        .map_err(|e| SeedError::IoError(Box::new(e)))?;
                }
            }
        }

        // ── Write WASM modules ─────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO wasm_modules (name, bytecode) VALUES (?1, ?2)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            for (name, bytecode) in &self.wasm_modules {
                stmt.execute(params![name, bytecode.as_slice()])
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;
            }
        }

        // ── Write bundled encoder ──────────────────────────
        if let Some((ref model_bytes, ref format)) = self.encoder_bundle {
            tx.execute(
                "INSERT INTO _encoder (model_bytes, format) VALUES (?1, ?2)",
                params![model_bytes.as_slice(), format],
            )
            .map_err(|e| SeedError::IoError(Box::new(e)))?;
        }

        // ── Compute content hash ────────────────────────────
        let content_hash = compute_content_hash(&tx)?;

        // ── Write metadata ──────────────────────────────────
        {
            let mut stmt = tx
                .prepare("INSERT INTO _metadata (key, value) VALUES (?1, ?2)")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            stmt.execute(params!["encoder_id", self.config.encoder_id])
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            stmt.execute(params!["dimensions", self.config.dimensions.to_string()])
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            stmt.execute(params![
                "schema_version",
                self.config.schema_version.to_string()
            ])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

            stmt.execute(params!["content_hash", hex_encode(&content_hash)])
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            // Write capabilities manifest as JSON array
            if !self.capabilities.is_empty() {
                let caps_json = format!(
                    "[{}]",
                    self.capabilities
                        .iter()
                        .map(|c| format!("\"{c}\""))
                        .collect::<Vec<_>>()
                        .join(",")
                );
                stmt.execute(params!["capabilities", caps_json])
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;
            }
        }

        tx.commit().map_err(|e| SeedError::IoError(Box::new(e)))?;
        conn.close()
            .map_err(|(_, e)| SeedError::IoError(Box::new(e)))?;

        // ── Write sidecar signature if signing is enabled ───
        #[cfg(feature = "signing")]
        {
            if let Some(key_bytes) = signing_key {
                write_sidecar(path, key_bytes, &content_hash)?;
            }
        }

        Ok(())
    }

    /// Open an existing seed file and read all its data into a new `SeedForge`.
    pub fn from_existing(path: &Path) -> Result<Self, SeedError> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        // Read metadata
        let config = read_seed_config(&conn)?;

        // Read embeddings
        let embeddings = {
            let mut stmt = conn
                .prepare("SELECT id, vector, expires_at FROM embeddings ORDER BY rowid")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let rows = stmt
                .query_map([], |row| {
                    let id: String = row.get(0)?;
                    let blob: Vec<u8> = row.get(1)?;
                    let expires_at: i64 = row.get(2)?;
                    Ok((id, bytes_to_f32_vec(&blob), expires_at as u64))
                })
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let mut result = Vec::new();
            for row in rows {
                result.push(row.map_err(|e| SeedError::IoError(Box::new(e)))?);
            }
            result
        };

        // Read graph nodes
        let graph_nodes = {
            let mut stmt = conn
                .prepare("SELECT id, data FROM graph_nodes ORDER BY rowid")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let rows = stmt
                .query_map([], |row| {
                    let id: String = row.get(0)?;
                    let data: Vec<u8> = row.get(1)?;
                    Ok((id, data))
                })
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let mut result = Vec::new();
            for row in rows {
                result.push(row.map_err(|e| SeedError::IoError(Box::new(e)))?);
            }
            result
        };

        // Read graph edges
        let graph_edges = {
            let mut stmt = conn
                .prepare("SELECT from_id, to_id, weight FROM graph_edges ORDER BY rowid")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let rows = stmt
                .query_map([], |row| {
                    let from: String = row.get(0)?;
                    let to: String = row.get(1)?;
                    let weight: f64 = row.get(2)?;
                    #[allow(clippy::cast_possible_truncation)]
                    Ok((from, to, weight as f32))
                })
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let mut result = Vec::new();
            for row in rows {
                result.push(row.map_err(|e| SeedError::IoError(Box::new(e)))?);
            }
            result
        };

        // Read indexed fields, grouped by id
        let indexed = {
            let mut stmt = conn
                .prepare("SELECT id, field, value FROM indexed ORDER BY rowid")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let rows = stmt
                .query_map([], |row| {
                    let id: String = row.get(0)?;
                    let field: String = row.get(1)?;
                    let value: String = row.get(2)?;
                    Ok((id, field, value))
                })
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            // Group by id, preserving insertion order
            let mut grouped: Vec<(String, Vec<(String, String)>)> = Vec::new();
            for row in rows {
                let (id, field, value) = row.map_err(|e| SeedError::IoError(Box::new(e)))?;
                if let Some(last) = grouped.last_mut() {
                    if last.0 == id {
                        last.1.push((field, value));
                        continue;
                    }
                }
                grouped.push((id, vec![(field, value)]));
            }
            grouped
        };

        // Read blobs
        let blobs = {
            let mut stmt = conn
                .prepare("SELECT id, data FROM blobs ORDER BY rowid")
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let rows = stmt
                .query_map([], |row| {
                    let id: String = row.get(0)?;
                    let data: Vec<u8> = row.get(1)?;
                    Ok((id, data))
                })
                .map_err(|e| SeedError::IoError(Box::new(e)))?;

            let mut result = Vec::new();
            for row in rows {
                result.push(row.map_err(|e| SeedError::IoError(Box::new(e)))?);
            }
            result
        };

        // Read temporal indexed fields, grouped by id
        let indexed_temporal = {
            let table_exists: bool = conn
                .prepare("SELECT 1 FROM indexed_temporal LIMIT 1")
                .is_ok();
            if table_exists {
                let mut stmt = conn
                    .prepare(
                        "SELECT id, field, value, valid_from, valid_to, source_id \
                         FROM indexed_temporal ORDER BY rowid",
                    )
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;

                let rows = stmt
                    .query_map([], |row| {
                        let id: String = row.get(0)?;
                        let field: String = row.get(1)?;
                        let value: String = row.get(2)?;
                        let valid_from: Option<i64> = row.get(3)?;
                        let valid_to: Option<i64> = row.get(4)?;
                        let source_id: Option<String> = row.get(5)?;
                        Ok((id, field, value, valid_from, valid_to, source_id))
                    })
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;

                // Group by (id, valid_from, valid_to, source_id) into TemporalEntry
                let mut entries: Vec<TemporalEntry> = Vec::new();
                for row in rows {
                    let (id, field, value, vf, vt, sid) =
                        row.map_err(|e| SeedError::IoError(Box::new(e)))?;
                    let vf_u64 = vf.map(|v| v as u64);
                    let vt_u64 = vt.map(|v| v as u64);
                    if let Some(last) = entries.last_mut() {
                        if last.id == id
                            && last.valid_from == vf_u64
                            && last.valid_to == vt_u64
                            && last.source_id == sid
                        {
                            last.fields.push((field, value));
                            continue;
                        }
                    }
                    entries.push(TemporalEntry {
                        id,
                        fields: vec![(field, value)],
                        valid_from: vf_u64,
                        valid_to: vt_u64,
                        source_id: sid,
                    });
                }
                entries
            } else {
                Vec::new()
            }
        };

        // Read WASM modules (may not exist in old seeds)
        let wasm_modules = {
            let table_exists: bool = conn.prepare("SELECT 1 FROM wasm_modules LIMIT 1").is_ok();
            if table_exists {
                let mut stmt = conn
                    .prepare("SELECT name, bytecode FROM wasm_modules ORDER BY rowid")
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;

                let rows = stmt
                    .query_map([], |row| {
                        let name: String = row.get(0)?;
                        let bytecode: Vec<u8> = row.get(1)?;
                        Ok((name, bytecode))
                    })
                    .map_err(|e| SeedError::IoError(Box::new(e)))?;

                let mut result = Vec::new();
                for row in rows {
                    result.push(row.map_err(|e| SeedError::IoError(Box::new(e)))?);
                }
                result
            } else {
                Vec::new()
            }
        };

        // Read bundled encoder (may not exist in old seeds)
        let encoder_bundle = {
            let table_exists: bool = conn.prepare("SELECT 1 FROM _encoder LIMIT 1").is_ok();
            if table_exists {
                conn.query_row(
                    "SELECT model_bytes, format FROM _encoder LIMIT 1",
                    [],
                    |row| {
                        let model_bytes: Vec<u8> = row.get(0)?;
                        let format: String = row.get(1)?;
                        Ok((model_bytes, format))
                    },
                )
                .ok()
            } else {
                None
            }
        };

        // Read capabilities from metadata (may not exist, default to empty vec)
        let capabilities = {
            let caps_json: Option<String> = conn
                .query_row(
                    "SELECT value FROM _metadata WHERE key = 'capabilities'",
                    [],
                    |row| row.get(0),
                )
                .ok();
            match caps_json {
                Some(json) => parse_capabilities_json(&json),
                None => Vec::new(),
            }
        };

        Ok(Self {
            config,
            embeddings,
            graph_nodes,
            graph_edges,
            indexed,
            indexed_temporal,
            blobs,
            wasm_modules,
            encoder_bundle,
            capabilities,
        })
    }

    /// Read seed metadata without loading the full dataset.
    pub fn inspect(path: &Path) -> Result<SeedInfo, SeedError> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let config = read_seed_config(&conn)?;

        let content_hash_hex: String = conn
            .query_row(
                "SELECT value FROM _metadata WHERE key = 'content_hash'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| SeedError::CorruptedData(Box::new(e)))?;

        let content_hash =
            hex_decode(&content_hash_hex).map_err(|e| SeedError::CorruptedData(e.into()))?;

        let embedding_count: usize =
            conn.query_row("SELECT COUNT(*) FROM embeddings", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        let graph_node_count: usize =
            conn.query_row("SELECT COUNT(*) FROM graph_nodes", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        let graph_edge_count: usize =
            conn.query_row("SELECT COUNT(*) FROM graph_edges", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        // Indexed count: number of distinct ids
        let indexed_count: usize =
            conn.query_row("SELECT COUNT(DISTINCT id) FROM indexed", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        let blob_count: usize = conn
            .query_row("SELECT COUNT(*) FROM blobs", [], |row| row.get::<_, i64>(0))
            .map_err(|e| SeedError::IoError(Box::new(e)))? as usize;

        // Temporal count: number of distinct ids (may not exist in old seeds)
        let temporal_count: usize = conn
            .query_row(
                "SELECT COUNT(DISTINCT id) FROM indexed_temporal",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap_or(0) as usize;

        let wasm_module_count: usize = conn
            .query_row("SELECT COUNT(*) FROM wasm_modules", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap_or(0) as usize;

        let has_encoder: bool = conn
            .query_row("SELECT COUNT(*) FROM _encoder", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap_or(0)
            > 0;

        let capabilities = {
            let caps_json: Option<String> = conn
                .query_row(
                    "SELECT value FROM _metadata WHERE key = 'capabilities'",
                    [],
                    |row| row.get(0),
                )
                .ok();
            match caps_json {
                Some(json) => parse_capabilities_json(&json),
                None => Vec::new(),
            }
        };

        Ok(SeedInfo {
            encoder_id: config.encoder_id,
            dimensions: config.dimensions,
            schema_version: config.schema_version,
            content_hash,
            embedding_count,
            graph_node_count,
            graph_edge_count,
            indexed_count,
            blob_count,
            temporal_count,
            wasm_module_count,
            has_encoder,
            capabilities,
        })
    }
}

// ── Internal helpers ────────────────────────────────────────

/// Create all seed tables in the database.
fn create_tables(conn: &Connection) -> Result<(), SeedError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS _metadata (
            key   TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS embeddings (
            id         TEXT PRIMARY KEY,
            vector     BLOB NOT NULL,
            expires_at INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS graph_nodes (
            id   TEXT PRIMARY KEY,
            data BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS graph_edges (
            from_id TEXT NOT NULL,
            to_id   TEXT NOT NULL,
            weight  REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS indexed (
            id    TEXT NOT NULL,
            field TEXT NOT NULL,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS indexed_temporal (
            id         TEXT NOT NULL,
            field      TEXT NOT NULL,
            value      TEXT NOT NULL,
            valid_from INTEGER,
            valid_to   INTEGER,
            source_id  TEXT
        );
        CREATE TABLE IF NOT EXISTS blobs (
            id   TEXT PRIMARY KEY,
            data BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS wasm_modules (
            name     TEXT PRIMARY KEY,
            bytecode BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS _encoder (
            model_bytes BLOB NOT NULL,
            format      TEXT NOT NULL
        );",
    )
    .map_err(|e| SeedError::IoError(Box::new(e)))
}

/// Read `SeedConfig` fields from the `_metadata` table.
fn read_seed_config(conn: &Connection) -> Result<SeedConfig, SeedError> {
    let encoder_id: String = conn
        .query_row(
            "SELECT value FROM _metadata WHERE key = 'encoder_id'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| SeedError::CorruptedData(Box::new(e)))?;

    let dimensions_str: String = conn
        .query_row(
            "SELECT value FROM _metadata WHERE key = 'dimensions'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| SeedError::CorruptedData(Box::new(e)))?;

    let dimensions: usize = dimensions_str
        .parse()
        .map_err(|e: std::num::ParseIntError| SeedError::CorruptedData(Box::new(e)))?;

    let schema_version_str: String = conn
        .query_row(
            "SELECT value FROM _metadata WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| SeedError::CorruptedData(Box::new(e)))?;

    let schema_version: u32 = schema_version_str
        .parse()
        .map_err(|e: std::num::ParseIntError| SeedError::CorruptedData(Box::new(e)))?;

    Ok(SeedConfig {
        encoder_id,
        dimensions,
        schema_version,
    })
}

/// Compute a SHA-256 content hash over all data tables in deterministic order.
///
/// The hash covers all rows from embeddings, graph_nodes, graph_edges, indexed,
/// and blobs, read in rowid order within each table. The table name is fed into
/// the hasher as a separator between tables to prevent cross-table collisions.
fn compute_content_hash(conn: &Connection) -> Result<Vec<u8>, SeedError> {
    let mut hasher = Sha256::new();

    // ── Embeddings ──
    hasher.update(b"embeddings");
    {
        let mut stmt = conn
            .prepare("SELECT id, vector FROM embeddings ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let id: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let blob: Vec<u8> = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(id.as_bytes());
            hasher.update(&blob);
        }
    }

    // ── Graph nodes ──
    hasher.update(b"graph_nodes");
    {
        let mut stmt = conn
            .prepare("SELECT id, data FROM graph_nodes ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let id: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let data: Vec<u8> = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(id.as_bytes());
            hasher.update(&data);
        }
    }

    // ── Graph edges ──
    hasher.update(b"graph_edges");
    {
        let mut stmt = conn
            .prepare("SELECT from_id, to_id, weight FROM graph_edges ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let from: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let to: String = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let weight: f64 = row.get(2).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(from.as_bytes());
            hasher.update(to.as_bytes());
            hasher.update(weight.to_le_bytes());
        }
    }

    // ── Indexed ──
    hasher.update(b"indexed");
    {
        let mut stmt = conn
            .prepare("SELECT id, field, value FROM indexed ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let id: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let field: String = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let value: String = row.get(2).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(id.as_bytes());
            hasher.update(field.as_bytes());
            hasher.update(value.as_bytes());
        }
    }

    // ── Blobs ──
    hasher.update(b"blobs");
    {
        let mut stmt = conn
            .prepare("SELECT id, data FROM blobs ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let id: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let data: Vec<u8> = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(id.as_bytes());
            hasher.update(&data);
        }
    }

    // ── Indexed temporal ──
    hasher.update(b"indexed_temporal");
    {
        let mut stmt = conn
            .prepare(
                "SELECT id, field, value, valid_from, valid_to, source_id \
                 FROM indexed_temporal ORDER BY rowid",
            )
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let id: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let field: String = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let value: String = row.get(2).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let valid_from: Option<i64> =
                row.get(3).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let valid_to: Option<i64> = row.get(4).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let source_id: Option<String> =
                row.get(5).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(id.as_bytes());
            hasher.update(field.as_bytes());
            hasher.update(value.as_bytes());
            hasher.update(valid_from.unwrap_or(0).to_le_bytes());
            hasher.update(valid_to.unwrap_or(0).to_le_bytes());
            hasher.update(source_id.unwrap_or_default().as_bytes());
        }
    }

    // ── WASM modules ──
    hasher.update(b"wasm_modules");
    {
        let mut stmt = conn
            .prepare("SELECT name, bytecode FROM wasm_modules ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let name: String = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let bytecode: Vec<u8> = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(name.as_bytes());
            hasher.update(&bytecode);
        }
    }

    // ── Encoder bundle ──
    hasher.update(b"_encoder");
    {
        let mut stmt = conn
            .prepare("SELECT model_bytes, format FROM _encoder ORDER BY rowid")
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        let mut rows = stmt
            .query([])
            .map_err(|e| SeedError::IoError(Box::new(e)))?;

        while let Some(row) = rows.next().map_err(|e| SeedError::IoError(Box::new(e)))? {
            let model_bytes: Vec<u8> = row.get(0).map_err(|e| SeedError::IoError(Box::new(e)))?;
            let format: String = row.get(1).map_err(|e| SeedError::IoError(Box::new(e)))?;
            hasher.update(&model_bytes);
            hasher.update(format.as_bytes());
        }
    }

    Ok(hasher.finalize().to_vec())
}

/// Write an ed25519 signature sidecar file (`<path>.sig`).
///
/// The sidecar contains the raw 64-byte ed25519 signature of the content hash.
#[cfg(feature = "signing")]
fn write_sidecar(
    path: &Path,
    signing_key_bytes: &[u8],
    content_hash: &[u8],
) -> Result<(), SeedError> {
    use ed25519_dalek::{Signer, SigningKey};

    let key_array: [u8; 32] = signing_key_bytes
        .try_into()
        .map_err(|_| SeedError::VerificationFailed)?;

    let signing_key = SigningKey::from_bytes(&key_array);
    let signature = signing_key.sign(content_hash);

    let sig_path = path.with_extension("sig");
    std::fs::write(&sig_path, signature.to_bytes()).map_err(|e| SeedError::IoError(Box::new(e)))?;

    Ok(())
}

// ── Byte conversion utilities ───────────────────────────────

/// Convert an `&[f32]` to a `Vec<u8>` using little-endian byte order.
fn f32_slice_to_bytes(slice: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(slice.len() * 4);
    for &val in slice {
        bytes.extend_from_slice(&val.to_le_bytes());
    }
    bytes
}

/// Convert a `&[u8]` (of length `n * 4`) back to a `Vec<f32>` using little-endian
/// byte order.
fn bytes_to_f32_vec(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|chunk| {
            let arr: [u8; 4] = [chunk[0], chunk[1], chunk[2], chunk[3]];
            f32::from_le_bytes(arr)
        })
        .collect()
}

/// Encode bytes as a lowercase hex string.
fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Parse a JSON array of strings like `["encode","classify"]` into a `Vec<String>`.
/// Falls back to an empty vec on any parse failure.
fn parse_capabilities_json(json: &str) -> Vec<String> {
    let trimmed = json.trim();
    if !trimmed.starts_with('[') || !trimmed.ends_with(']') {
        return Vec::new();
    }
    let inner = &trimmed[1..trimmed.len() - 1];
    if inner.trim().is_empty() {
        return Vec::new();
    }
    inner
        .split(',')
        .filter_map(|s| {
            let s = s.trim();
            if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
                Some(s[1..s.len() - 1].to_string())
            } else {
                None
            }
        })
        .collect()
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
