use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use crate::error::BoxError;
use crate::traits::PersistenceBackend;
use crate::types::IndexedResult;
use crate::util::cosine_similarity;

/// A temporal entry stored alongside indexed fields.
#[derive(Debug, Clone)]
struct TemporalEntry {
    id: String,
    fields: Vec<(String, String)>,
    valid_from: Option<u64>,
    valid_to: Option<u64>,
    source_id: Option<String>,
}

/// Interior state protected by a Mutex.
struct Inner {
    embeddings: HashMap<String, Vec<f32>>,
    embedding_ttl: HashMap<String, u64>,
    blobs: HashMap<String, Vec<u8>>,
    indexed: HashMap<String, Vec<(String, String)>>,
    temporal: Vec<TemporalEntry>,
}

/// In-memory persistence backend backed by `HashMap`s.
///
/// All methods use interior mutability via `Mutex<Inner>`.
/// Write operations use upsert semantics: inserting a key that already exists
/// silently replaces the old value.
pub struct HashMapBackend {
    inner: Mutex<Inner>,
}

impl HashMapBackend {
    /// Create a new, empty backend.
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                embeddings: HashMap::new(),
                embedding_ttl: HashMap::new(),
                blobs: HashMap::new(),
                indexed: HashMap::new(),
                temporal: Vec::new(),
            }),
        }
    }
}

impl Default for HashMapBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl PersistenceBackend for HashMapBackend {
    fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        inner.blobs.insert(id.to_string(), data.to_vec());
        Ok(())
    }

    fn load_blob(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        Ok(inner.blobs.get(id).cloned())
    }

    fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        inner.embeddings.insert(id.to_string(), vector.to_vec());
        Ok(())
    }

    fn load_embedding(&self, id: &str) -> Result<Option<Vec<f32>>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        Ok(inner.embeddings.get(id).cloned())
    }

    fn store_embedding_with_ttl(
        &self,
        id: &str,
        vector: &[f32],
        expires_at: u64,
    ) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| -> BoxError { e.to_string().into() })?;
        inner.embeddings.insert(id.to_string(), vector.to_vec());
        inner.embedding_ttl.insert(id.to_string(), expires_at);
        Ok(())
    }

    /// Brute-force nearest-neighbor search using cosine similarity.
    ///
    /// If `prefix` is `Some(p)`, only embeddings whose ID starts with `p` are
    /// considered. Returns up to `k` results sorted by descending similarity.
    fn nearest(
        &self,
        vector: &[f32],
        k: usize,
        prefix: Option<&str>,
    ) -> Result<Vec<(String, f32)>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());

        let mut scored: Vec<(String, f32)> = inner
            .embeddings
            .iter()
            .filter(|(id, _)| match prefix {
                Some(p) => id.starts_with(p),
                None => true,
            })
            .filter(|(id, _)| {
                inner
                    .embedding_ttl
                    .get(id.as_str())
                    .is_none_or(|&exp| exp == 0 || exp > now)
            })
            .filter(|(_, emb)| emb.len() == vector.len())
            .map(|(id, emb)| {
                let sim = cosine_similarity(vector, emb);
                (id.clone(), sim)
            })
            .collect();

        // Sort descending by similarity score.
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(k);
        Ok(scored)
    }

    /// Store indexed fields with upsert semantics.
    /// Replaces all fields for the given ID.
    fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let owned: Vec<(String, String)> = fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        inner.indexed.insert(id.to_string(), owned);
        Ok(())
    }

    /// Query indexed fields: returns all entity IDs that have a field matching
    /// the given (field, value) pair.
    fn query_indexed(&self, field: &str, value: &str) -> Result<Vec<String>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let results: Vec<String> = inner
            .indexed
            .iter()
            .filter(|(_, fields)| fields.iter().any(|(k, v)| k == field && v == value))
            .map(|(id, _)| id.clone())
            .collect();
        Ok(results)
    }

    /// Load all indexed fields for a given entity ID.
    fn load_indexed(&self, id: &str) -> Result<Option<Vec<(String, String)>>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        Ok(inner.indexed.get(id).cloned())
    }

    /// Store a temporal indexed entry. Unlike `store_indexed`, temporal entries
    /// accumulate: multiple entries for the same ID can coexist with different
    /// validity windows.
    fn store_indexed_temporal(
        &self,
        id: &str,
        fields: &[(&str, &str)],
        valid_from: Option<u64>,
        valid_to: Option<u64>,
        source_id: Option<&str>,
    ) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let owned_fields: Vec<(String, String)> = fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        inner.temporal.push(TemporalEntry {
            id: id.to_string(),
            fields: owned_fields,
            valid_from,
            valid_to,
            source_id: source_id.map(String::from),
        });
        Ok(())
    }

    /// Query temporal indexed entries filtered by field/value and an optional
    /// `as_of` timestamp. An entry matches if:
    /// - It has a field with the given (field, value) pair.
    /// - If `as_of` is `Some(t)`:
    ///   - `valid_from` is `None` or `<= t`
    ///   - `valid_to` is `None` or `> t`
    /// - If `as_of` is `None`, all matching entries are returned regardless of
    ///   validity window.
    fn query_indexed_at(
        &self,
        field: &str,
        value: &str,
        as_of: Option<u64>,
    ) -> Result<Vec<IndexedResult>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let results: Vec<IndexedResult> = inner
            .temporal
            .iter()
            .filter(|entry| {
                // Check field match.
                let field_match = entry.fields.iter().any(|(k, v)| k == field && v == value);
                if !field_match {
                    return false;
                }
                // Check temporal validity.
                if let Some(t) = as_of {
                    let from_ok = entry.valid_from.map_or(true, |vf| vf <= t);
                    let to_ok = entry.valid_to.map_or(true, |vt| vt > t);
                    from_ok && to_ok
                } else {
                    true
                }
            })
            .map(|entry| IndexedResult {
                id: entry.id.clone(),
                fields: entry.fields.clone(),
                valid_from: entry.valid_from,
                valid_to: entry.valid_to,
                source_id: entry.source_id.clone(),
            })
            .collect();
        Ok(results)
    }

    /// Delete an entity from all facets: blobs, embeddings, indexed fields,
    /// and temporal entries.
    fn delete(&self, id: &str) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        inner.blobs.remove(id);
        inner.embeddings.remove(id);
        inner.embedding_ttl.remove(id);
        inner.indexed.remove(id);
        inner.temporal.retain(|entry| entry.id != id);
        Ok(())
    }

    /// Approximate size in bytes of all stored data.
    ///
    /// Counts the byte length of every blob, the float count * 4 for every
    /// embedding, the string byte lengths of every indexed key/value pair, and
    /// the string byte lengths of every temporal entry's fields.
    fn size_bytes(&self) -> u64 {
        let inner = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };

        let blob_bytes: u64 = inner
            .blobs
            .iter()
            .map(|(k, v)| (k.len() + v.len()) as u64)
            .sum();

        let embedding_bytes: u64 = inner
            .embeddings
            .iter()
            .map(|(k, v)| (k.len() + v.len() * std::mem::size_of::<f32>()) as u64)
            .sum();

        let indexed_bytes: u64 = inner
            .indexed
            .iter()
            .map(|(k, fields)| {
                let field_bytes: usize = fields.iter().map(|(fk, fv)| fk.len() + fv.len()).sum();
                (k.len() + field_bytes) as u64
            })
            .sum();

        let temporal_bytes: u64 = inner
            .temporal
            .iter()
            .map(|entry| {
                let field_bytes: usize = entry
                    .fields
                    .iter()
                    .map(|(fk, fv)| fk.len() + fv.len())
                    .sum();
                let source_bytes = entry.source_id.as_ref().map_or(0, String::len);
                // id + fields + source_id + two Option<u64> (16 bytes)
                (entry.id.len() + field_bytes + source_bytes + 16) as u64
            })
            .sum();

        blob_bytes + embedding_bytes + indexed_bytes + temporal_bytes
    }

    /// Count of unique entity IDs across all facets (blobs, embeddings,
    /// indexed, and temporal).
    fn entity_count(&self) -> usize {
        let inner = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };

        let mut ids: HashSet<&str> = HashSet::new();

        for id in inner.blobs.keys() {
            ids.insert(id.as_str());
        }
        for id in inner.embeddings.keys() {
            ids.insert(id.as_str());
        }
        for id in inner.indexed.keys() {
            ids.insert(id.as_str());
        }
        for entry in &inner.temporal {
            ids.insert(entry.id.as_str());
        }

        ids.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_store_load_roundtrip() {
        let backend = HashMapBackend::new();
        backend.store_blob("b1", b"hello").unwrap();
        let loaded = backend.load_blob("b1").unwrap();
        assert_eq!(loaded, Some(b"hello".to_vec()));
    }

    #[test]
    fn blob_load_missing_returns_none() {
        let backend = HashMapBackend::new();
        assert_eq!(backend.load_blob("missing").unwrap(), None);
    }

    #[test]
    fn blob_upsert_overwrites() {
        let backend = HashMapBackend::new();
        backend.store_blob("b1", b"first").unwrap();
        backend.store_blob("b1", b"second").unwrap();
        assert_eq!(backend.load_blob("b1").unwrap(), Some(b"second".to_vec()));
    }

    #[test]
    fn embedding_store_load_roundtrip() {
        let backend = HashMapBackend::new();
        let vec = vec![1.0, 2.0, 3.0];
        backend.store_embedding("e1", &vec).unwrap();
        let loaded = backend.load_embedding("e1").unwrap();
        assert_eq!(loaded, Some(vec));
    }

    #[test]
    fn nearest_returns_top_k() {
        let backend = HashMapBackend::new();
        backend.store_embedding("a", &[1.0, 0.0, 0.0]).unwrap();
        backend.store_embedding("b", &[0.0, 1.0, 0.0]).unwrap();
        backend.store_embedding("c", &[0.9, 0.1, 0.0]).unwrap();

        let query = [1.0, 0.0, 0.0];
        let results = backend.nearest(&query, 2, None).unwrap();

        assert_eq!(results.len(), 2);
        // "a" should be first (exact match), "c" should be second (close).
        assert_eq!(results[0].0, "a");
        assert!((results[0].1 - 1.0).abs() < 1e-5);
        assert_eq!(results[1].0, "c");
    }

    #[test]
    fn nearest_with_prefix_filter() {
        let backend = HashMapBackend::new();
        backend.store_embedding("topic:a", &[1.0, 0.0]).unwrap();
        backend.store_embedding("topic:b", &[0.9, 0.1]).unwrap();
        backend.store_embedding("other:c", &[1.0, 0.0]).unwrap();

        let results = backend.nearest(&[1.0, 0.0], 10, Some("topic:")).unwrap();
        assert_eq!(results.len(), 2);
        // "other:c" should be excluded.
        assert!(results.iter().all(|(id, _)| id.starts_with("topic:")));
    }

    #[test]
    fn nearest_skips_dimension_mismatch() {
        let backend = HashMapBackend::new();
        backend.store_embedding("a", &[1.0, 0.0]).unwrap();
        backend.store_embedding("b", &[1.0, 0.0, 0.0]).unwrap();

        // Query with 2D vector: "b" (3D) should be skipped.
        let results = backend.nearest(&[1.0, 0.0], 10, None).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, "a");
    }

    #[test]
    fn indexed_store_query_roundtrip() {
        let backend = HashMapBackend::new();
        backend
            .store_indexed("e1", &[("type", "person"), ("name", "Alice")])
            .unwrap();
        backend
            .store_indexed("e2", &[("type", "person"), ("name", "Bob")])
            .unwrap();
        backend
            .store_indexed("e3", &[("type", "place"), ("name", "NYC")])
            .unwrap();

        let people = backend.query_indexed("type", "person").unwrap();
        assert_eq!(people.len(), 2);
        assert!(people.contains(&"e1".to_string()));
        assert!(people.contains(&"e2".to_string()));
    }

    #[test]
    fn indexed_upsert_replaces_fields() {
        let backend = HashMapBackend::new();
        backend.store_indexed("e1", &[("name", "Alice")]).unwrap();
        backend.store_indexed("e1", &[("name", "Bob")]).unwrap();

        let fields = backend.load_indexed("e1").unwrap().unwrap();
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0], ("name".to_string(), "Bob".to_string()));
    }

    #[test]
    fn load_indexed_missing_returns_none() {
        let backend = HashMapBackend::new();
        assert_eq!(backend.load_indexed("missing").unwrap(), None);
    }

    #[test]
    fn temporal_store_and_query() {
        let backend = HashMapBackend::new();
        backend
            .store_indexed_temporal(
                "e1",
                &[("role", "engineer")],
                Some(100),
                Some(200),
                Some("src1"),
            )
            .unwrap();
        backend
            .store_indexed_temporal("e1", &[("role", "manager")], Some(200), None, Some("src2"))
            .unwrap();

        // At time 150, "engineer" is valid.
        let results = backend
            .query_indexed_at("role", "engineer", Some(150))
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id, "e1");
        assert_eq!(results[0].valid_from, Some(100));

        // At time 150, "manager" is not yet valid (starts at 200).
        let results = backend
            .query_indexed_at("role", "manager", Some(150))
            .unwrap();
        assert_eq!(results.len(), 0);

        // At time 250, "manager" is valid, "engineer" is not (ended at 200).
        let results = backend
            .query_indexed_at("role", "manager", Some(250))
            .unwrap();
        assert_eq!(results.len(), 1);

        let results = backend
            .query_indexed_at("role", "engineer", Some(250))
            .unwrap();
        assert_eq!(results.len(), 0);
    }

    #[test]
    fn temporal_query_no_timestamp_returns_all() {
        let backend = HashMapBackend::new();
        backend
            .store_indexed_temporal("e1", &[("k", "v")], Some(100), Some(200), None)
            .unwrap();
        backend
            .store_indexed_temporal("e2", &[("k", "v")], Some(300), None, None)
            .unwrap();

        let results = backend.query_indexed_at("k", "v", None).unwrap();
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn delete_removes_from_all_facets() {
        let backend = HashMapBackend::new();
        backend.store_blob("e1", b"data").unwrap();
        backend.store_embedding("e1", &[1.0, 2.0]).unwrap();
        backend.store_indexed("e1", &[("type", "thing")]).unwrap();
        backend
            .store_indexed_temporal("e1", &[("k", "v")], None, None, None)
            .unwrap();

        assert_eq!(backend.entity_count(), 1);

        backend.delete("e1").unwrap();

        assert_eq!(backend.load_blob("e1").unwrap(), None);
        assert_eq!(backend.load_embedding("e1").unwrap(), None);
        assert_eq!(backend.load_indexed("e1").unwrap(), None);
        let temporal = backend.query_indexed_at("k", "v", None).unwrap();
        assert!(temporal.is_empty());
        assert_eq!(backend.entity_count(), 0);
    }

    #[test]
    fn size_bytes_is_nonzero_when_populated() {
        let backend = HashMapBackend::new();
        assert_eq!(backend.size_bytes(), 0);

        backend.store_blob("b1", b"hello world").unwrap();
        backend.store_embedding("e1", &[1.0, 2.0, 3.0]).unwrap();

        assert!(backend.size_bytes() > 0);
    }

    #[test]
    fn entity_count_deduplicates_across_facets() {
        let backend = HashMapBackend::new();
        backend.store_blob("shared", b"blob").unwrap();
        backend.store_embedding("shared", &[1.0]).unwrap();
        backend.store_indexed("shared", &[("k", "v")]).unwrap();
        backend
            .store_indexed_temporal("shared", &[("k", "v")], None, None, None)
            .unwrap();

        // All four facets share the same ID.
        assert_eq!(backend.entity_count(), 1);

        backend.store_blob("other", b"x").unwrap();
        assert_eq!(backend.entity_count(), 2);
    }
}
