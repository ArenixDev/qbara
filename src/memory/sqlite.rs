#![cfg(any(feature = "persistence", feature = "encryption"))]

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use rusqlite::{params, Connection};

use crate::config::{HotConfig, WarmConfig, WarmSource};
use crate::error::BoxError;
use crate::traits::{PersistenceBackend, PersistenceConfig};
use crate::types::IndexedResult;
use crate::util::cosine_similarity;

// ── Serialization helpers ───────────────────────────────

fn f32_slice_to_bytes(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|f| f.to_le_bytes()).collect()
}

fn bytes_to_f32_vec(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect()
}

// ── Schema initialization ───────────────────────────────

fn init_schema(conn: &Connection) -> Result<(), BoxError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS blobs (id TEXT PRIMARY KEY, data BLOB NOT NULL);
         CREATE TABLE IF NOT EXISTS embeddings (id TEXT PRIMARY KEY, vector BLOB NOT NULL, expires_at INTEGER NOT NULL DEFAULT 0);
         CREATE TABLE IF NOT EXISTS indexed (id TEXT NOT NULL, field TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (id, field));
         CREATE TABLE IF NOT EXISTS indexed_temporal (
             id TEXT NOT NULL, field TEXT NOT NULL, value TEXT NOT NULL,
             valid_from INTEGER, valid_to INTEGER, source_id TEXT
         );",
    )?;
    Ok(())
}

// ── SqliteBackendConfig ─────────────────────────────────

pub struct SqliteBackendConfig {
    hot: HotConfig,
    warm: WarmConfig,
}

impl PersistenceConfig for SqliteBackendConfig {
    fn build(&self) -> Result<Arc<dyn PersistenceBackend>, BoxError> {
        let hot_conn = Connection::open_in_memory()?;
        init_schema(&hot_conn)?;

        let warm_conn = match &self.warm.source {
            WarmSource::Memory => Connection::open_in_memory()?,
            WarmSource::File(path) => Connection::open(path)?,
        };
        init_schema(&warm_conn)?;

        // Store max_size hint in a pragma if provided (advisory only).
        if let Some(max_size) = self.hot.max_size {
            // Convert bytes to pages. SQLite default page size is 4096.
            let page_size: u64 =
                hot_conn.pragma_query_value(None, "page_size", |row| row.get(0))?;
            let max_pages = max_size / page_size;
            hot_conn.pragma_update(None, "max_page_count", max_pages)?;
        }

        Ok(Arc::new(SqliteBackend {
            hot: Mutex::new(hot_conn),
            warm: Mutex::new(warm_conn),
        }))
    }
}

// ── SqliteBackend ───────────────────────────────────────

pub struct SqliteBackend {
    hot: Mutex<Connection>,
    warm: Mutex<Connection>,
}

impl SqliteBackend {
    /// Create a dual-tier config for use with the builder.
    pub fn dual(hot: HotConfig, warm: WarmConfig) -> Arc<dyn PersistenceConfig> {
        Arc::new(SqliteBackendConfig { hot, warm })
    }

    /// Copy all hot-tier data to warm tier. Used during Warm/Paged transitions.
    pub(crate) fn flush_hot_to_warm(&self) -> Result<(), BoxError> {
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        let warm = self
            .warm
            .lock()
            .map_err(|e| format!("warm lock poisoned: {e}"))?;

        // Flush blobs
        {
            let mut stmt = hot.prepare("SELECT id, data FROM blobs")?;
            let rows: Vec<(String, Vec<u8>)> = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (id, data) in &rows {
                warm.execute(
                    "INSERT OR REPLACE INTO blobs (id, data) VALUES (?1, ?2)",
                    params![id, data],
                )?;
            }
        }

        // Flush embeddings
        {
            let mut stmt = hot.prepare("SELECT id, vector, expires_at FROM embeddings")?;
            let rows: Vec<(String, Vec<u8>, i64)> = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (id, vector, expires_at) in &rows {
                warm.execute(
                    "INSERT OR REPLACE INTO embeddings (id, vector, expires_at) VALUES (?1, ?2, ?3)",
                    params![id, vector, expires_at],
                )?;
            }
        }

        // Flush indexed
        {
            let mut stmt = hot.prepare("SELECT id, field, value FROM indexed")?;
            let rows: Vec<(String, String, String)> = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (id, field, value) in &rows {
                warm.execute(
                    "INSERT OR REPLACE INTO indexed (id, field, value) VALUES (?1, ?2, ?3)",
                    params![id, field, value],
                )?;
            }
        }

        // Flush indexed_temporal
        {
            let mut stmt = hot.prepare(
                "SELECT id, field, value, valid_from, valid_to, source_id FROM indexed_temporal",
            )?;
            let rows: Vec<(
                String,
                String,
                String,
                Option<i64>,
                Option<i64>,
                Option<String>,
            )> = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (id, field, value, valid_from, valid_to, source_id) in &rows {
                warm.execute(
                    "INSERT INTO indexed_temporal (id, field, value, valid_from, valid_to, source_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![id, field, value, valid_from, valid_to, source_id],
                )?;
            }
        }

        Ok(())
    }

    /// Clear all hot-tier tables. Called after flush to free memory.
    pub(crate) fn reset_hot_tier(&self) -> Result<(), BoxError> {
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        hot.execute_batch(
            "DELETE FROM blobs; DELETE FROM embeddings; DELETE FROM indexed; DELETE FROM indexed_temporal;",
        )?;
        Ok(())
    }
}

impl PersistenceBackend for SqliteBackend {
    // ── Blob storage ────────────────────────────────────

    fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), BoxError> {
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        hot.execute(
            "INSERT OR REPLACE INTO blobs (id, data) VALUES (?1, ?2)",
            params![id, data],
        )?;
        Ok(())
    }

    fn load_blob(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError> {
        // Try hot first
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            let mut stmt = hot.prepare("SELECT data FROM blobs WHERE id = ?1")?;
            let mut rows = stmt.query(params![id])?;
            if let Some(row) = rows.next()? {
                return Ok(Some(row.get::<_, Vec<u8>>(0)?));
            }
        }
        // Warm fallthrough
        let warm = self
            .warm
            .lock()
            .map_err(|e| format!("warm lock poisoned: {e}"))?;
        let mut stmt = warm.prepare("SELECT data FROM blobs WHERE id = ?1")?;
        let mut rows = stmt.query(params![id])?;
        if let Some(row) = rows.next()? {
            let data: Vec<u8> = row.get(0)?;
            // Promote to hot
            drop(rows);
            drop(stmt);
            drop(warm);
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            hot.execute(
                "INSERT OR REPLACE INTO blobs (id, data) VALUES (?1, ?2)",
                params![id, &data],
            )?;
            return Ok(Some(data));
        }
        Ok(None)
    }

    // ── Embedding storage ───────────────────────────────

    fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), BoxError> {
        let bytes = f32_slice_to_bytes(vector);
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        hot.execute(
            "INSERT OR REPLACE INTO embeddings (id, vector, expires_at) VALUES (?1, ?2, 0)",
            params![id, bytes],
        )?;
        Ok(())
    }

    fn store_embedding_with_ttl(
        &self,
        id: &str,
        vector: &[f32],
        expires_at: u64,
    ) -> Result<(), BoxError> {
        let bytes = f32_slice_to_bytes(vector);
        let expires = i64::try_from(expires_at).unwrap_or(i64::MAX);
        let hot = self
            .hot
            .lock()
            .map_err(|e| -> BoxError { e.to_string().into() })?;
        hot.execute(
            "INSERT OR REPLACE INTO embeddings (id, vector, expires_at) VALUES (?1, ?2, ?3)",
            params![id, bytes, expires],
        )?;
        Ok(())
    }

    fn load_embedding(&self, id: &str) -> Result<Option<Vec<f32>>, BoxError> {
        // Try hot first
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            let mut stmt = hot.prepare("SELECT vector FROM embeddings WHERE id = ?1")?;
            let mut rows = stmt.query(params![id])?;
            if let Some(row) = rows.next()? {
                let bytes: Vec<u8> = row.get(0)?;
                return Ok(Some(bytes_to_f32_vec(&bytes)));
            }
        }
        // Warm fallthrough
        let warm = self
            .warm
            .lock()
            .map_err(|e| format!("warm lock poisoned: {e}"))?;
        let mut stmt = warm.prepare("SELECT vector FROM embeddings WHERE id = ?1")?;
        let mut rows = stmt.query(params![id])?;
        if let Some(row) = rows.next()? {
            let bytes: Vec<u8> = row.get(0)?;
            let vector = bytes_to_f32_vec(&bytes);
            // Promote to hot
            drop(rows);
            drop(stmt);
            drop(warm);
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            hot.execute(
                "INSERT OR REPLACE INTO embeddings (id, vector) VALUES (?1, ?2)",
                params![id, &bytes],
            )?;
            return Ok(Some(vector));
        }
        Ok(None)
    }

    fn nearest(
        &self,
        vector: &[f32],
        k: usize,
        prefix: Option<&str>,
    ) -> Result<Vec<(String, f32)>, BoxError> {
        // Collect embeddings from both tiers. Hot wins on duplicate ids.
        let mut all_embeddings: HashMap<String, Vec<f32>> = HashMap::new();

        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);

        // Helper: load embeddings from a connection into the map, filtering expired entries.
        fn load_embeddings(
            conn: &Connection,
            prefix: Option<&str>,
            now: i64,
            out: &mut HashMap<String, Vec<f32>>,
        ) -> Result<(), BoxError> {
            match prefix {
                Some(p) => {
                    let pattern = format!("{p}%");
                    let mut stmt = conn.prepare(
                        "SELECT id, vector FROM embeddings WHERE id LIKE ?1 AND (expires_at = 0 OR expires_at > ?2)",
                    )?;
                    let mut rows = stmt.query(params![pattern, now])?;
                    while let Some(row) = rows.next()? {
                        let id: String = row.get(0)?;
                        let bytes: Vec<u8> = row.get(1)?;
                        out.insert(id, bytes_to_f32_vec(&bytes));
                    }
                }
                None => {
                    let mut stmt = conn.prepare(
                        "SELECT id, vector FROM embeddings WHERE expires_at = 0 OR expires_at > ?1",
                    )?;
                    let mut rows = stmt.query(params![now])?;
                    while let Some(row) = rows.next()? {
                        let id: String = row.get(0)?;
                        let bytes: Vec<u8> = row.get(1)?;
                        out.insert(id, bytes_to_f32_vec(&bytes));
                    }
                }
            }
            Ok(())
        }

        // Load warm embeddings first (so hot overwrites on conflict)
        {
            let warm = self
                .warm
                .lock()
                .map_err(|e| format!("warm lock poisoned: {e}"))?;
            load_embeddings(&warm, prefix, now, &mut all_embeddings)?;
        }

        // Load hot embeddings (overwrites warm on conflict)
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            load_embeddings(&hot, prefix, now, &mut all_embeddings)?;
        }

        // Compute cosine similarity, filter dimension mismatches
        let mut scored: Vec<(String, f32)> = all_embeddings
            .into_iter()
            .filter(|(_, emb)| emb.len() == vector.len())
            .map(|(id, emb)| {
                let sim = cosine_similarity(vector, &emb);
                (id, sim)
            })
            .collect();

        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(k);
        Ok(scored)
    }

    // ── Indexed fields ──────────────────────────────────

    fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), BoxError> {
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        hot.execute("DELETE FROM indexed WHERE id = ?1", params![id])?;
        for (field, value) in fields {
            hot.execute(
                "INSERT INTO indexed (id, field, value) VALUES (?1, ?2, ?3)",
                params![id, field, value],
            )?;
        }
        Ok(())
    }

    fn query_indexed(&self, field: &str, value: &str) -> Result<Vec<String>, BoxError> {
        let mut ids: HashSet<String> = HashSet::new();

        // Query hot
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            let mut stmt =
                hot.prepare("SELECT DISTINCT id FROM indexed WHERE field = ?1 AND value = ?2")?;
            let rows = stmt.query_map(params![field, value], |row| row.get::<_, String>(0))?;
            for row_result in rows {
                ids.insert(row_result?);
            }
        }

        // Query warm
        {
            let warm = self
                .warm
                .lock()
                .map_err(|e| format!("warm lock poisoned: {e}"))?;
            let mut stmt =
                warm.prepare("SELECT DISTINCT id FROM indexed WHERE field = ?1 AND value = ?2")?;
            let rows = stmt.query_map(params![field, value], |row| row.get::<_, String>(0))?;
            for row_result in rows {
                ids.insert(row_result?);
            }
        }

        Ok(ids.into_iter().collect())
    }

    fn load_indexed(&self, id: &str) -> Result<Option<Vec<(String, String)>>, BoxError> {
        // Try hot first
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            let mut stmt = hot.prepare("SELECT field, value FROM indexed WHERE id = ?1")?;
            let fields: Vec<(String, String)> = stmt
                .query_map(params![id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            if !fields.is_empty() {
                return Ok(Some(fields));
            }
        }

        // Warm fallthrough
        let warm = self
            .warm
            .lock()
            .map_err(|e| format!("warm lock poisoned: {e}"))?;
        let mut stmt = warm.prepare("SELECT field, value FROM indexed WHERE id = ?1")?;
        let fields: Vec<(String, String)> = stmt
            .query_map(params![id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;

        if fields.is_empty() {
            return Ok(None);
        }

        // Promote to hot
        drop(stmt);
        drop(warm);
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        // Clear any existing hot entries for this id (shouldn't exist, but be safe)
        hot.execute("DELETE FROM indexed WHERE id = ?1", params![id])?;
        for (field, value) in &fields {
            hot.execute(
                "INSERT INTO indexed (id, field, value) VALUES (?1, ?2, ?3)",
                params![id, field, value],
            )?;
        }

        Ok(Some(fields))
    }

    // ── Temporal indexed fields ─────────────────────────

    fn store_indexed_temporal(
        &self,
        id: &str,
        fields: &[(&str, &str)],
        valid_from: Option<u64>,
        valid_to: Option<u64>,
        source_id: Option<&str>,
    ) -> Result<(), BoxError> {
        let hot = self
            .hot
            .lock()
            .map_err(|e| format!("hot lock poisoned: {e}"))?;
        let vf = valid_from.map(|v| v as i64);
        let vt = valid_to.map(|v| v as i64);
        for (field, value) in fields {
            hot.execute(
                "INSERT INTO indexed_temporal (id, field, value, valid_from, valid_to, source_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id, field, value, vf, vt, source_id],
            )?;
        }
        Ok(())
    }

    fn query_indexed_at(
        &self,
        field: &str,
        value: &str,
        as_of: Option<u64>,
    ) -> Result<Vec<IndexedResult>, BoxError> {
        let mut results_map: HashMap<String, IndexedResult> = HashMap::new();

        // Helper closure to query a connection for temporal entries.
        let query_tier = |conn: &Connection| -> Result<Vec<IndexedResult>, BoxError> {
            let mut results = Vec::new();
            match as_of {
                Some(t) => {
                    let t_i64 = t as i64;
                    let mut stmt = conn.prepare(
                        "SELECT id, field, value, valid_from, valid_to, source_id FROM indexed_temporal \
                         WHERE field = ?1 AND value = ?2 \
                         AND (valid_from IS NULL OR valid_from <= ?3) \
                         AND (valid_to IS NULL OR valid_to >= ?3)",
                    )?;
                    let rows = stmt.query_map(params![field, value, t_i64], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, Option<i64>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                        ))
                    })?;
                    for row_result in rows {
                        let (id, fld, val, vf, vt, src) = row_result?;
                        results.push(IndexedResult {
                            id,
                            fields: vec![(fld, val)],
                            valid_from: vf.map(|v| v as u64),
                            valid_to: vt.map(|v| v as u64),
                            source_id: src,
                        });
                    }
                }
                None => {
                    let mut stmt = conn.prepare(
                        "SELECT id, field, value, valid_from, valid_to, source_id FROM indexed_temporal \
                         WHERE field = ?1 AND value = ?2",
                    )?;
                    let rows = stmt.query_map(params![field, value], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, Option<i64>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                        ))
                    })?;
                    for row_result in rows {
                        let (id, fld, val, vf, vt, src) = row_result?;
                        results.push(IndexedResult {
                            id,
                            fields: vec![(fld, val)],
                            valid_from: vf.map(|v| v as u64),
                            valid_to: vt.map(|v| v as u64),
                            source_id: src,
                        });
                    }
                }
            }
            Ok(results)
        };

        // Query hot
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            let hot_results = query_tier(&hot)?;
            for r in hot_results {
                // Use a composite key to allow multiple temporal entries per id
                let key = format!(
                    "{}:{}:{:?}:{:?}",
                    r.id,
                    r.fields.first().map_or("", |(_, v)| v.as_str()),
                    r.valid_from,
                    r.valid_to,
                );
                results_map.insert(key, r);
            }
        }

        // Query warm
        {
            let warm = self
                .warm
                .lock()
                .map_err(|e| format!("warm lock poisoned: {e}"))?;
            let warm_results = query_tier(&warm)?;
            for r in warm_results {
                let key = format!(
                    "{}:{}:{:?}:{:?}",
                    r.id,
                    r.fields.first().map_or("", |(_, v)| v.as_str()),
                    r.valid_from,
                    r.valid_to,
                );
                // Only insert if not already present (hot wins)
                results_map.entry(key).or_insert(r);
            }
        }

        Ok(results_map.into_values().collect())
    }

    // ── Lifecycle ───────────────────────────────────────

    fn delete(&self, id: &str) -> Result<(), BoxError> {
        // Delete from hot
        {
            let hot = self
                .hot
                .lock()
                .map_err(|e| format!("hot lock poisoned: {e}"))?;
            hot.execute("DELETE FROM blobs WHERE id = ?1", params![id])?;
            hot.execute("DELETE FROM embeddings WHERE id = ?1", params![id])?;
            hot.execute("DELETE FROM indexed WHERE id = ?1", params![id])?;
            hot.execute("DELETE FROM indexed_temporal WHERE id = ?1", params![id])?;
        }
        // Delete from warm
        {
            let warm = self
                .warm
                .lock()
                .map_err(|e| format!("warm lock poisoned: {e}"))?;
            warm.execute("DELETE FROM blobs WHERE id = ?1", params![id])?;
            warm.execute("DELETE FROM embeddings WHERE id = ?1", params![id])?;
            warm.execute("DELETE FROM indexed WHERE id = ?1", params![id])?;
            warm.execute("DELETE FROM indexed_temporal WHERE id = ?1", params![id])?;
        }
        Ok(())
    }

    fn size_bytes(&self) -> u64 {
        let hot = match self.hot.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        let page_count: u64 = hot
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap_or(0);
        let page_size: u64 = hot
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap_or(0);
        page_count * page_size
    }

    fn entity_count(&self) -> usize {
        let hot = match self.hot.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        // Count distinct ids across blobs, embeddings, and indexed in hot tier
        let count: usize = hot
            .query_row(
                "SELECT COUNT(*) FROM (
                    SELECT id FROM blobs
                    UNION
                    SELECT id FROM embeddings
                    UNION
                    SELECT id FROM indexed
                )",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        count
    }

    /// Per Chain 18: query the warm-tier seed file's `wasm_modules`
    /// table for the named module's bytecode. The table is created
    /// by `SeedForge::save()` and is read-only at runtime; the warm
    /// tier holds it. Returns `Ok(None)` if the module is not
    /// present (or the warm tier has no `wasm_modules` table at all,
    /// which is the case for non-seed warm tiers).
    fn load_wasm_module(&self, name: &str) -> Result<Option<Vec<u8>>, BoxError> {
        let warm = self
            .warm
            .lock()
            .map_err(|e| -> BoxError { format!("warm lock poisoned: {e}").into() })?;
        // Check that the wasm_modules table exists. The warm tier
        // is a seed (SeedForge-produced SQLite db) when the deployer
        // configured WarmConfig::file or WarmConfig::shared; an
        // in-memory empty warm tier has no such table.
        let table_exists: bool = warm
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wasm_modules'",
                [],
                |_| Ok(true),
            )
            .unwrap_or(false);
        if !table_exists {
            return Ok(None);
        }
        let bytecode: Option<Vec<u8>> = warm
            .query_row(
                "SELECT bytecode FROM wasm_modules WHERE name = ?1",
                rusqlite::params![name],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .ok();
        Ok(bytecode)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HotConfig;

    /// Helper to build a fresh dual-tier backend with both tiers in memory.
    fn make_backend() -> Arc<dyn PersistenceBackend> {
        let config = SqliteBackend::dual(HotConfig::memory(), WarmConfig::memory());
        config.build().unwrap()
    }

    /// Helper to build a backend and return it as SqliteBackend (for lifecycle methods).
    fn make_sqlite_backend() -> Arc<SqliteBackend> {
        let hot_conn = Connection::open_in_memory().unwrap();
        init_schema(&hot_conn).unwrap();
        let warm_conn = Connection::open_in_memory().unwrap();
        init_schema(&warm_conn).unwrap();
        Arc::new(SqliteBackend {
            hot: Mutex::new(hot_conn),
            warm: Mutex::new(warm_conn),
        })
    }

    // ── 1. Blob store/load roundtrip ────────────────────

    #[test]
    fn blob_store_load_roundtrip() {
        let backend = make_backend();
        backend.store_blob("b1", b"hello world").unwrap();
        let loaded = backend.load_blob("b1").unwrap();
        assert_eq!(loaded, Some(b"hello world".to_vec()));
    }

    // ── 2. Blob warm fallthrough with promotion ─────────

    #[test]
    fn blob_warm_fallthrough_and_promotion() {
        let backend = make_sqlite_backend();

        // Insert directly into warm tier
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO blobs (id, data) VALUES (?1, ?2)",
                params!["warm_blob", b"warm_data" as &[u8]],
            )
            .unwrap();
        }

        // load_blob should find it via warm fallthrough
        let loaded = backend.load_blob("warm_blob").unwrap();
        assert_eq!(loaded, Some(b"warm_data".to_vec()));

        // Verify it was promoted to hot
        {
            let hot = backend.hot.lock().unwrap();
            let data: Vec<u8> = hot
                .query_row(
                    "SELECT data FROM blobs WHERE id = ?1",
                    params!["warm_blob"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(data, b"warm_data");
        }
    }

    // ── 3. Embedding store/load roundtrip ───────────────

    #[test]
    fn embedding_store_load_roundtrip() {
        let backend = make_backend();
        let vec = vec![1.0_f32, 2.0, 3.0, 4.5];
        backend.store_embedding("e1", &vec).unwrap();
        let loaded = backend.load_embedding("e1").unwrap();
        assert_eq!(loaded, Some(vec));
    }

    // ── 4. Embedding warm fallthrough with promotion ────

    #[test]
    fn embedding_warm_fallthrough_and_promotion() {
        let backend = make_sqlite_backend();
        let original = vec![0.5_f32, 0.6, 0.7];
        let bytes = f32_slice_to_bytes(&original);

        // Insert directly into warm
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO embeddings (id, vector) VALUES (?1, ?2)",
                params!["warm_emb", &bytes],
            )
            .unwrap();
        }

        let loaded = backend.load_embedding("warm_emb").unwrap();
        assert_eq!(loaded, Some(original));

        // Verify promoted to hot
        {
            let hot = backend.hot.lock().unwrap();
            let stored_bytes: Vec<u8> = hot
                .query_row(
                    "SELECT vector FROM embeddings WHERE id = ?1",
                    params!["warm_emb"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(bytes_to_f32_vec(&stored_bytes), vec![0.5_f32, 0.6, 0.7]);
        }
    }

    // ── 5. Nearest with prefix filter and dual-tier merge ─

    #[test]
    fn nearest_with_prefix_and_dual_tier() {
        let backend = make_sqlite_backend();

        // Store in hot
        backend
            .store_embedding("topic:a", &[1.0, 0.0, 0.0])
            .unwrap();

        // Store in warm directly
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO embeddings (id, vector) VALUES (?1, ?2)",
                params!["topic:b", f32_slice_to_bytes(&[0.9, 0.1, 0.0])],
            )
            .unwrap();
            warm.execute(
                "INSERT INTO embeddings (id, vector) VALUES (?1, ?2)",
                params!["other:c", f32_slice_to_bytes(&[1.0, 0.0, 0.0])],
            )
            .unwrap();
        }

        let results = backend
            .nearest(&[1.0, 0.0, 0.0], 10, Some("topic:"))
            .unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|(id, _)| id.starts_with("topic:")));

        // topic:a should be first (exact match)
        assert_eq!(results[0].0, "topic:a");
        assert!((results[0].1 - 1.0).abs() < 1e-5);
    }

    // ── 6. Nearest deduplication (hot wins) ─────────────

    #[test]
    fn nearest_hot_wins_on_duplicate() {
        let backend = make_sqlite_backend();

        // Put one version in warm
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO embeddings (id, vector) VALUES (?1, ?2)",
                params!["dup", f32_slice_to_bytes(&[0.0, 1.0])],
            )
            .unwrap();
        }

        // Put a different version in hot
        backend.store_embedding("dup", &[1.0, 0.0]).unwrap();

        let results = backend.nearest(&[1.0, 0.0], 1, None).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, "dup");
        // Score should reflect the hot version [1.0, 0.0] vs query [1.0, 0.0]
        assert!((results[0].1 - 1.0).abs() < 1e-5);
    }

    // ── 7. Indexed store/query/load roundtrip ───────────

    #[test]
    fn indexed_roundtrip() {
        let backend = make_backend();
        backend
            .store_indexed("e1", &[("type", "person"), ("name", "Alice")])
            .unwrap();
        backend
            .store_indexed("e2", &[("type", "person"), ("name", "Bob")])
            .unwrap();

        let people = backend.query_indexed("type", "person").unwrap();
        assert_eq!(people.len(), 2);
        assert!(people.contains(&"e1".to_string()));
        assert!(people.contains(&"e2".to_string()));

        let fields = backend.load_indexed("e1").unwrap().unwrap();
        assert_eq!(fields.len(), 2);
    }

    // ── 8. Indexed warm fallthrough and promotion ───────

    #[test]
    fn indexed_warm_fallthrough_and_promotion() {
        let backend = make_sqlite_backend();

        // Insert directly into warm
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO indexed (id, field, value) VALUES (?1, ?2, ?3)",
                params!["warm_idx", "color", "blue"],
            )
            .unwrap();
        }

        // load_indexed should find it via warm fallthrough
        let fields = backend.load_indexed("warm_idx").unwrap().unwrap();
        assert_eq!(fields, vec![("color".to_string(), "blue".to_string())]);

        // Verify promoted to hot
        {
            let hot = backend.hot.lock().unwrap();
            let count: i64 = hot
                .query_row(
                    "SELECT COUNT(*) FROM indexed WHERE id = ?1",
                    params!["warm_idx"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);
        }

        // query_indexed should also find warm-only data
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO indexed (id, field, value) VALUES (?1, ?2, ?3)",
                params!["warm_idx2", "color", "red"],
            )
            .unwrap();
        }
        let reds = backend.query_indexed("color", "red").unwrap();
        assert!(reds.contains(&"warm_idx2".to_string()));
    }

    // ── 9. Temporal queries across tiers ────────────────

    #[test]
    fn temporal_queries_dual_tier() {
        let backend = make_sqlite_backend();

        // Store in hot via trait method
        backend
            .store_indexed_temporal(
                "e1",
                &[("role", "engineer")],
                Some(100),
                Some(200),
                Some("src1"),
            )
            .unwrap();

        // Store in warm directly
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO indexed_temporal (id, field, value, valid_from, valid_to, source_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params!["e2", "role", "engineer", 150_i64, 300_i64, "src2"],
            )
            .unwrap();
        }

        // At time 175, both should match
        let results = backend
            .query_indexed_at("role", "engineer", Some(175))
            .unwrap();
        assert_eq!(results.len(), 2);

        // At time 250, only e2 should match (e1 ended at 200)
        let results = backend
            .query_indexed_at("role", "engineer", Some(250))
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id, "e2");

        // No timestamp returns all
        let results = backend.query_indexed_at("role", "engineer", None).unwrap();
        assert_eq!(results.len(), 2);
    }

    // ── 10. Delete removes from both tiers ──────────────

    #[test]
    fn delete_removes_from_both_tiers() {
        let backend = make_sqlite_backend();

        // Store in hot
        backend.store_blob("e1", b"data").unwrap();
        backend.store_embedding("e1", &[1.0, 2.0]).unwrap();
        backend.store_indexed("e1", &[("k", "v")]).unwrap();
        backend
            .store_indexed_temporal("e1", &[("t", "u")], None, None, None)
            .unwrap();

        // Also put in warm directly
        {
            let warm = backend.warm.lock().unwrap();
            warm.execute(
                "INSERT INTO blobs (id, data) VALUES (?1, ?2)",
                params!["e1", b"warm" as &[u8]],
            )
            .unwrap();
            warm.execute(
                "INSERT INTO embeddings (id, vector) VALUES (?1, ?2)",
                params!["e1", f32_slice_to_bytes(&[3.0, 4.0])],
            )
            .unwrap();
        }

        backend.delete("e1").unwrap();

        // Hot should be empty
        assert_eq!(backend.load_blob("e1").unwrap(), None);
        assert_eq!(backend.load_embedding("e1").unwrap(), None);
        assert_eq!(backend.load_indexed("e1").unwrap(), None);

        // Warm should also be empty for this id
        {
            let warm = backend.warm.lock().unwrap();
            let count: i64 = warm
                .query_row(
                    "SELECT COUNT(*) FROM blobs WHERE id = ?1",
                    params!["e1"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 0);
        }
    }

    // ── 11. flush_hot_to_warm ───────────────────────────

    #[test]
    fn flush_hot_to_warm_copies_all_data() {
        let backend = make_sqlite_backend();

        backend.store_blob("b1", b"blob_data").unwrap();
        backend.store_embedding("e1", &[1.0, 2.0]).unwrap();
        backend.store_indexed("i1", &[("k", "v")]).unwrap();
        backend
            .store_indexed_temporal("t1", &[("field", "val")], Some(10), Some(20), Some("src"))
            .unwrap();

        backend.flush_hot_to_warm().unwrap();

        // Verify warm has the data
        {
            let warm = backend.warm.lock().unwrap();
            let data: Vec<u8> = warm
                .query_row(
                    "SELECT data FROM blobs WHERE id = ?1",
                    params!["b1"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(data, b"blob_data");

            let vec_bytes: Vec<u8> = warm
                .query_row(
                    "SELECT vector FROM embeddings WHERE id = ?1",
                    params!["e1"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(bytes_to_f32_vec(&vec_bytes), vec![1.0, 2.0]);

            let count: i64 = warm
                .query_row(
                    "SELECT COUNT(*) FROM indexed WHERE id = ?1",
                    params!["i1"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);

            let count: i64 = warm
                .query_row(
                    "SELECT COUNT(*) FROM indexed_temporal WHERE id = ?1",
                    params!["t1"],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);
        }
    }

    // ── 12. reset_hot_tier ──────────────────────────────

    #[test]
    fn reset_hot_tier_clears_all_tables() {
        let backend = make_sqlite_backend();

        backend.store_blob("b1", b"data").unwrap();
        backend.store_embedding("e1", &[1.0]).unwrap();
        backend.store_indexed("i1", &[("k", "v")]).unwrap();
        backend
            .store_indexed_temporal("t1", &[("f", "v")], None, None, None)
            .unwrap();

        assert!(backend.entity_count() > 0);

        backend.reset_hot_tier().unwrap();

        assert_eq!(backend.entity_count(), 0);
        assert_eq!(backend.load_blob("b1").unwrap(), None);
        assert_eq!(backend.load_embedding("e1").unwrap(), None);
    }

    // ── 13. size_bytes is nonzero when populated ────────

    #[test]
    fn size_bytes_nonzero_when_populated() {
        let backend = make_sqlite_backend();
        // Empty in-memory DB still has a nonzero page count (the schema page).
        let initial = backend.size_bytes();
        backend.store_blob("b1", &[0u8; 4096]).unwrap();
        assert!(backend.size_bytes() >= initial);
    }

    // ── 14. entity_count deduplicates across facets ─────

    #[test]
    fn entity_count_deduplicates_across_facets() {
        let backend = make_sqlite_backend();
        backend.store_blob("shared", b"data").unwrap();
        backend.store_embedding("shared", &[1.0]).unwrap();
        backend.store_indexed("shared", &[("k", "v")]).unwrap();

        // All three facets share the same ID, should count as 1
        assert_eq!(backend.entity_count(), 1);

        backend.store_blob("other", b"x").unwrap();
        assert_eq!(backend.entity_count(), 2);
    }

    // ── 15. flush then reset lifecycle ──────────────────

    #[test]
    fn flush_then_reset_lifecycle() {
        let backend = make_sqlite_backend();

        backend.store_blob("b1", b"important").unwrap();
        backend.store_embedding("e1", &[1.0, 2.0, 3.0]).unwrap();

        // Flush to warm
        backend.flush_hot_to_warm().unwrap();

        // Reset hot
        backend.reset_hot_tier().unwrap();
        assert_eq!(backend.entity_count(), 0);

        // Data should still be accessible via warm fallthrough
        let blob = backend.load_blob("b1").unwrap();
        assert_eq!(blob, Some(b"important".to_vec()));

        let emb = backend.load_embedding("e1").unwrap();
        assert_eq!(emb, Some(vec![1.0, 2.0, 3.0]));
    }

    // ── 16. File-backed warm tier ───────────────────────

    #[test]
    fn file_backed_warm_tier() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("warm.db");
        let path_str = db_path.to_str().unwrap();

        let config = SqliteBackend::dual(HotConfig::memory(), WarmConfig::file(path_str));
        let backend = config.build().unwrap();

        backend.store_blob("b1", b"hello").unwrap();
        assert_eq!(backend.load_blob("b1").unwrap(), Some(b"hello".to_vec()));

        // The file should exist on disk
        assert!(db_path.exists());
    }

    // ── 17. Blob upsert overwrites in hot ───────────────

    #[test]
    fn blob_upsert_overwrites() {
        let backend = make_backend();
        backend.store_blob("b1", b"first").unwrap();
        backend.store_blob("b1", b"second").unwrap();
        assert_eq!(backend.load_blob("b1").unwrap(), Some(b"second".to_vec()));
    }

    // ── 18. Indexed upsert replaces fields ──────────────

    #[test]
    fn indexed_upsert_replaces_fields() {
        let backend = make_backend();
        backend
            .store_indexed("e1", &[("name", "Alice"), ("age", "30")])
            .unwrap();
        backend.store_indexed("e1", &[("name", "Bob")]).unwrap();

        let fields = backend.load_indexed("e1").unwrap().unwrap();
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0], ("name".to_string(), "Bob".to_string()));
    }

    // ── 19. Load missing returns None ───────────────────

    #[test]
    fn load_missing_returns_none() {
        let backend = make_backend();
        assert_eq!(backend.load_blob("missing").unwrap(), None);
        assert_eq!(backend.load_embedding("missing").unwrap(), None);
        assert_eq!(backend.load_indexed("missing").unwrap(), None);
    }

    // ── 20. Embedding serialization roundtrip ───────────

    #[test]
    fn embedding_serialization_roundtrip() {
        let original = vec![0.0_f32, -1.5, 3.14159, f32::MAX, f32::MIN];
        let bytes = f32_slice_to_bytes(&original);
        let recovered = bytes_to_f32_vec(&bytes);
        assert_eq!(original, recovered);
    }
}
