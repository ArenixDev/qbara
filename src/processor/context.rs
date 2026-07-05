use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::config::{AnalysisConfig, TelemetryConfig};
use crate::envelope::{Envelope, EventOrigin};
use crate::error::ProcessorError;
use crate::event::Event;
use crate::traits::{Encoder, GraphEngine, PersistenceBackend};
use crate::types::{Classification, EnrichedEntity, IndexedResult, Match, PublishResult};
use crate::util::cosine_similarity;

/// Internal chain publish mechanism. The concrete type varies by execution model.
/// Inline mode uses a shared VecDeque (no channel, no atomics).
/// SingleThread and WorkerPool modes use a crossbeam channel sender.
pub enum ChainSender<T: Event> {
    Inline(Arc<Mutex<VecDeque<Envelope<T>>>>),
    Channel(crossbeam::channel::Sender<Envelope<T>>),
}

impl<T: Event> Clone for ChainSender<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Inline(deque) => Self::Inline(Arc::clone(deque)),
            Self::Channel(sender) => Self::Channel(sender.clone()),
        }
    }
}

/// Context provided to Processor closures. Gives access to Memory, Analysis,
/// and the internal chain publish path without exposing runtime internals.
///
/// All fields are Arc clones from RuntimeState. No lifetime parameter, no HRTB
/// in closure signatures. Trivially Send across worker threads.
pub struct ProcessorContext<T: Event> {
    pub(crate) encoder: Option<Arc<dyn Encoder>>,
    pub(crate) store: Option<Arc<dyn PersistenceBackend>>,
    pub(crate) graph: Option<Arc<dyn GraphEngine>>,
    pub(crate) analysis_config: Option<AnalysisConfig>,
    pub(crate) current_origin_id: u64,
    pub(crate) current_chain_depth: u8,
    pub(crate) current_origin: EventOrigin,
    pub(crate) chain_sender: ChainSender<T>,
    /// Request-scoped metadata propagated through the cascade (Chain 10).
    pub(crate) baggage: Mutex<std::collections::HashMap<String, Vec<u8>>>,
    /// Contract resource ceilings for runtime enforcement.
    pub(crate) max_store_size: u64,
    pub(crate) max_graph_nodes: usize,
    pub(crate) max_graph_edges: usize,
    /// Optional telemetry config for reporting encode/classify latency and results.
    pub(crate) telemetry: Option<TelemetryConfig>,
}

impl<T: Event> ProcessorContext<T> {
    // ── Encoder methods ─────────────────────────────────────

    /// Encode text into an embedding vector. Requires Memory with an Encoder configured.
    pub fn encode(&self, text: &str) -> Result<Vec<f32>, ProcessorError> {
        let start = Instant::now();
        let result = self
            .encoder
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .encode(text)
            .map_err(|e| ProcessorError::ProcessingFailed(Box::new(e)));
        if let Some(ref telemetry) = self.telemetry {
            crate::telemetry::integration::report_query_latency(telemetry, "encode", start);
        }
        result
    }

    /// Batch encode texts into embedding vectors. Uses the Encoder's encode_batch()
    /// for ML runtimes where batching is faster than per-item encoding.
    pub fn encode_batch(&self, texts: &[&str]) -> Result<Vec<Vec<f32>>, ProcessorError> {
        self.encoder
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .encode_batch(texts)
            .map_err(|e| ProcessorError::ProcessingFailed(Box::new(e)))
    }

    // ── Storage write methods ───────────────────────────────

    /// Check that the store has not exceeded its size ceiling.
    fn check_store_size(
        store: &Arc<dyn PersistenceBackend>,
        max_store_size: u64,
    ) -> Result<(), ProcessorError> {
        let current = store.size_bytes();
        if current >= max_store_size {
            return Err(ProcessorError::ContractLimitExceeded(format!(
                "max_store_size ({max_store_size}) reached, current {current}",
            )));
        }
        Ok(())
    }

    /// Store arbitrary binary payload for an entity (upsert semantics).
    pub fn store_blob(&self, id: &str, data: &[u8]) -> Result<(), ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        Self::check_store_size(store, self.max_store_size)?;
        store
            .store_blob(id, data)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Store an embedding vector for an entity (upsert semantics).
    pub fn store_embedding(&self, id: &str, vector: &[f32]) -> Result<(), ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        Self::check_store_size(store, self.max_store_size)?;
        store
            .store_embedding(id, vector)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Store queryable key-value indexed fields for an entity (upsert semantics).
    pub fn store_indexed(&self, id: &str, fields: &[(&str, &str)]) -> Result<(), ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        Self::check_store_size(store, self.max_store_size)?;
        store
            .store_indexed(id, fields)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Store temporal indexed fields with validity window and provenance.
    pub fn store_indexed_temporal(
        &self,
        id: &str,
        fields: &[(&str, &str)],
        valid_from: Option<u64>,
        valid_to: Option<u64>,
        source_id: Option<&str>,
    ) -> Result<(), ProcessorError> {
        self.store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .store_indexed_temporal(id, fields, valid_from, valid_to, source_id)
            .map_err(ProcessorError::ProcessingFailed)
    }

    // ── Indexed lookup methods (Tier 1) ─────────────────────

    /// Exact indexed lookup. Tier 1 of the three-tier cascade: nanoseconds,
    /// zero ambiguity. Returns the first matching entity with all its indexed fields.
    /// Does NOT require Analysis; only requires Memory (store with indexed fields).
    pub fn lookup(
        &self,
        field: &str,
        value: &str,
    ) -> Result<Option<IndexedResult>, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let ids = store
            .query_indexed(field, value)
            .map_err(ProcessorError::ProcessingFailed)?;
        match ids.into_iter().next() {
            Some(id) => {
                let fields = store
                    .load_indexed(&id)
                    .map_err(ProcessorError::ProcessingFailed)?
                    .unwrap_or_default();
                Ok(Some(IndexedResult {
                    id,
                    fields,
                    valid_from: None,
                    valid_to: None,
                    source_id: None,
                }))
            }
            None => Ok(None),
        }
    }

    /// Temporal indexed lookup: query indexed fields at a specific point in time.
    pub fn lookup_at(
        &self,
        field: &str,
        value: &str,
        as_of: u64,
    ) -> Result<Vec<IndexedResult>, ProcessorError> {
        self.store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .query_indexed_at(field, value, Some(as_of))
            .map_err(ProcessorError::ProcessingFailed)
    }

    // ── Analysis methods ────────────────────────────────────

    /// Classification query. Requires both Persistence (store) and Analysis config.
    /// Finds the nearest entity in the store and returns its ID as the label.
    /// Score >= threshold produces Confident; below threshold produces Uncertain;
    /// no match at all produces Unknown.
    pub fn classify(&self, vector: &[f32]) -> Result<Classification, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::AnalysisNotEnabled)?;
        let config = self
            .analysis_config
            .as_ref()
            .ok_or(ProcessorError::AnalysisNotEnabled)?;
        let prefix = config.search_prefix.as_deref();
        let matches = store
            .nearest(vector, 1, prefix)
            .map_err(ProcessorError::ProcessingFailed)?;
        let result = match matches.first() {
            Some((id, score)) if *score >= config.similarity_threshold => {
                Classification::Confident {
                    label: id.clone(),
                    score: *score,
                }
            }
            Some((id, score)) => Classification::Uncertain {
                label: id.clone(),
                score: *score,
            },
            None => Classification::Unknown,
        };
        if let Some(ref telemetry) = self.telemetry {
            match &result {
                Classification::Confident { label, score, .. } => {
                    crate::telemetry::integration::report_classification(
                        telemetry, label, *score, false,
                    );
                }
                Classification::Uncertain { label, score, .. } => {
                    crate::telemetry::integration::report_classification(
                        telemetry, label, *score, false,
                    );
                }
                Classification::Unknown => {
                    crate::telemetry::integration::report_classification(
                        telemetry, "unknown", 0.0, false,
                    );
                }
            }
        }
        Ok(result)
    }

    /// Find entities similar to a query vector. Requires Persistence only.
    /// Uses search_prefix from AnalysisConfig if configured.
    pub fn similar(&self, vector: &[f32], k: usize) -> Result<Vec<Match>, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let prefix = self
            .analysis_config
            .as_ref()
            .and_then(|c| c.search_prefix.as_deref());
        store
            .nearest(vector, k, prefix)
            .map(|results| {
                results
                    .into_iter()
                    .map(|(id, score)| Match { id, score })
                    .collect()
            })
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Find graph neighbors whose embeddings are similar to a query vector.
    /// Requires both Persistence and Graph.
    /// Gets neighbors from the graph, loads each neighbor's embedding from
    /// the store, computes cosine similarity against the query, filters by
    /// threshold, and returns results sorted by descending score.
    pub fn related(
        &self,
        id: &str,
        query: &[f32],
        threshold: f32,
    ) -> Result<Vec<Match>, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let graph = self
            .graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let neighbors = graph
            .neighbors(id)
            .map_err(ProcessorError::ProcessingFailed)?;
        let mut results = Vec::new();
        for neighbor in neighbors {
            if let Some(embedding) = store
                .load_embedding(&neighbor)
                .map_err(ProcessorError::ProcessingFailed)?
            {
                let score = cosine_similarity(query, &embedding);
                if score >= threshold {
                    results.push(Match {
                        id: neighbor,
                        score,
                    });
                }
            }
        }
        results.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok(results)
    }

    /// Semantic walk: BFS from start node, scoring each hop's embedding against
    /// the query vector. Nodes meeting the relevance threshold are included in
    /// results and their neighbors are enqueued for exploration. Nodes below
    /// the threshold are pruned (their neighbors are not explored).
    /// Returns all visited nodes that met the threshold, sorted by descending score.
    ///
    /// Uses a visited set to prevent cycles. Stops when the queue is empty or
    /// max_depth is reached.
    pub fn semantic_walk(
        &self,
        start: &str,
        query: &[f32],
        min_relevance: f32,
        max_depth: usize,
    ) -> Result<Vec<Match>, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let graph = self
            .graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;

        let mut visited: HashSet<String> = HashSet::new();
        let mut results: Vec<Match> = Vec::new();
        // Queue entries: (node_id, current_depth)
        let mut queue: VecDeque<(String, usize)> = VecDeque::new();

        queue.push_back((start.to_string(), 0));
        visited.insert(start.to_string());

        while let Some((node_id, depth)) = queue.pop_front() {
            if depth > max_depth {
                continue;
            }

            // Load embedding for this node
            let embedding = store
                .load_embedding(&node_id)
                .map_err(ProcessorError::ProcessingFailed)?;

            if let Some(emb) = embedding {
                let score = cosine_similarity(query, &emb);

                if score >= min_relevance {
                    results.push(Match {
                        id: node_id.clone(),
                        score,
                    });

                    // Enqueue unvisited neighbors for further exploration
                    if depth < max_depth {
                        let neighbors = graph
                            .neighbors(&node_id)
                            .map_err(ProcessorError::ProcessingFailed)?;
                        for neighbor in neighbors {
                            if visited.insert(neighbor.clone()) {
                                queue.push_back((neighbor, depth + 1));
                            }
                        }
                    }
                }
                // If score < min_relevance: prune; do not explore neighbors
            }
            // If no embedding: skip this node (cannot score it)
        }

        results.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok(results)
    }

    /// Enriched lookup: load entity embedding, blob, neighbors, and all
    /// neighbor embeddings. Requires both Persistence and Graph.
    pub fn enriched(&self, id: &str) -> Result<EnrichedEntity, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let graph = self
            .graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;

        let embedding = store
            .load_embedding(id)
            .map_err(ProcessorError::ProcessingFailed)?;
        let blob = store
            .load_blob(id)
            .map_err(ProcessorError::ProcessingFailed)?;
        let neighbors = graph
            .neighbors(id)
            .map_err(ProcessorError::ProcessingFailed)?;

        let neighbor_embeddings: Vec<(String, Vec<f32>)> = neighbors
            .iter()
            .filter_map(|n| {
                store
                    .load_embedding(n)
                    .ok()
                    .flatten()
                    .map(|emb| (n.clone(), emb))
            })
            .collect();

        Ok(EnrichedEntity {
            id: id.to_string(),
            embedding,
            blob,
            neighbors,
            neighbor_embeddings,
        })
    }

    // ── Graph accessor methods ──────────────────────────────

    /// Get graph neighbors of an entity. Requires Graph.
    pub fn neighbors(&self, id: &str) -> Result<Vec<String>, ProcessorError> {
        self.graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .neighbors(id)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Get graph neighbors with edge weights. Requires Graph.
    pub fn weighted_neighbors(&self, id: &str) -> Result<Vec<(String, f32)>, ProcessorError> {
        self.graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .weighted_neighbors(id)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Load data stored on a graph node. Requires Graph.
    pub fn load_node_data(&self, id: &str) -> Result<Option<Vec<u8>>, ProcessorError> {
        self.graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .load_node_data(id)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Add a graph node. Required before add_edge; no auto-creation.
    pub fn add_node(&self, id: &str, data: Vec<u8>) -> Result<(), ProcessorError> {
        let graph = self
            .graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        if graph.node_count() >= self.max_graph_nodes {
            return Err(ProcessorError::ContractLimitExceeded(format!(
                "max_graph_nodes ({}) reached",
                self.max_graph_nodes,
            )));
        }
        graph
            .add_node(id.to_string(), data)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Add a graph edge between two existing nodes.
    pub fn add_edge(&self, from: &str, to: &str, weight: f32) -> Result<(), ProcessorError> {
        let graph = self
            .graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        if graph.edge_count() >= self.max_graph_edges {
            return Err(ProcessorError::ContractLimitExceeded(format!(
                "max_graph_edges ({}) reached",
                self.max_graph_edges,
            )));
        }
        graph
            .add_edge(from.to_string(), to.to_string(), weight)
            .map_err(ProcessorError::ProcessingFailed)
    }

    // ── Delete methods ──────────────────────────────────────

    /// Delete an entity from the store (all storage facets: embedding, indexed, blob).
    pub fn delete(&self, id: &str) -> Result<(), ProcessorError> {
        self.store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .delete(id)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Delete a graph node and all its edges. Does NOT delete storage facets
    /// for this ID. Full entity cleanup requires both delete() and delete_node().
    pub fn delete_node(&self, id: &str) -> Result<(), ProcessorError> {
        self.graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?
            .delete_node(id)
            .map_err(ProcessorError::ProcessingFailed)
    }

    // ── Chain publish ───────────────────────────────────────

    /// Publish a result event back into the processing chain.
    /// Creates an Envelope with depth+1, inheriting origin_id and origin from
    /// the parent event. Does NOT use the public Publisher (which creates
    /// depth-0 Envelopes for fresh inbound events).
    /// Publish a result event back into the processing chain.
    /// Baggage is propagated to the child envelope (Chain 10).
    pub fn publish(&self, event: T) -> PublishResult {
        let baggage = self.baggage.lock().expect("baggage poisoned").clone();
        let envelope = Envelope {
            event: Arc::new(event),
            chain_depth: self.current_chain_depth.saturating_add(1),
            origin_id: self.current_origin_id,
            origin: self.current_origin.clone(),
            // Chain 6, Chain 17: chain-publish path marks the event as
            // touched by a Processor. Used downstream to assign
            // Attestation::Processed on Bridge-origin events.
            processor_touched: true,
            timestamp: Instant::now(),
            baggage,
        };
        self.chain_publish(envelope)
    }

    /// Get the origin ID of the event that started this processing chain.
    pub fn origin_id(&self) -> u64 {
        self.current_origin_id
    }

    // ── v0.5 convenience methods ───────────────────────────

    /// Store an embedding + blob pair under the same entity ID.
    /// Convenience for the semantic caching pattern.
    pub fn store_pair(
        &self,
        id: &str,
        embedding: &[f32],
        response: &[u8],
    ) -> Result<(), ProcessorError> {
        self.store_embedding(id, embedding)?;
        self.store_blob(id, response)?;
        Ok(())
    }

    /// Find nearest embeddings and return with their associated blobs.
    /// Returns `Vec<(id, similarity_score, blob_bytes)>`. Entities without blobs are excluded.
    pub fn lookup_nearest_pair(
        &self,
        embedding: &[f32],
        k: usize,
    ) -> Result<Vec<(String, f32, Vec<u8>)>, ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let prefix = self
            .analysis_config
            .as_ref()
            .and_then(|c| c.search_prefix.as_deref());
        let matches = store
            .nearest(embedding, k, prefix)
            .map_err(ProcessorError::ProcessingFailed)?;
        let mut results = Vec::with_capacity(matches.len());
        for (id, score) in matches {
            if let Some(blob) = store
                .load_blob(&id)
                .map_err(ProcessorError::ProcessingFailed)?
            {
                results.push((id, score, blob));
            }
        }
        Ok(results)
    }

    /// Walk the graph from `root_id`, delete all reachable entities from the store.
    /// Returns the number of deleted entities. Primary cache invalidation tool.
    pub fn invalidate_subgraph(&self, root_id: &str) -> Result<usize, ProcessorError> {
        let graph = self
            .graph
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let mut visited = HashSet::new();
        let mut queue = VecDeque::new();
        visited.insert(root_id.to_string());
        queue.push_back(root_id.to_string());
        while let Some(node) = queue.pop_front() {
            if let Ok(neighbors) = graph.neighbors(&node) {
                for neighbor in neighbors {
                    if visited.insert(neighbor.clone()) {
                        queue.push_back(neighbor);
                    }
                }
            }
        }
        let mut deleted = 0;
        for id in &visited {
            if store.delete(id).is_ok() {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Annotate a stored entity with a flag. Stores flags as indexed fields
    /// with `flag:{name}` keys. Does not modify embeddings or graph.
    pub fn retroactive_flag(&self, entity_id: &str, flag: &str) -> Result<(), ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        let key = format!("flag:{flag}");
        store
            .store_indexed(entity_id, &[(&key, "true")])
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Attach opaque metadata that propagates through the processor chain (Chain 10).
    pub fn set_baggage(&self, key: &str, value: Vec<u8>) {
        let mut bag = self.baggage.lock().expect("baggage poisoned");
        bag.insert(key.to_string(), value);
    }

    /// Retrieve attached metadata from the cascade (Chain 10).
    pub fn get_baggage(&self, key: &str) -> Option<Vec<u8>> {
        let bag = self.baggage.lock().expect("baggage poisoned");
        bag.get(key).cloned()
    }

    /// Store an embedding with a TTL (Chain 11). Expired embeddings are
    /// automatically excluded from `nearest()` results.
    pub fn store_embedding_with_ttl(
        &self,
        id: &str,
        vector: &[f32],
        expires_at: u64,
    ) -> Result<(), ProcessorError> {
        let store = self
            .store
            .as_ref()
            .ok_or(ProcessorError::MemoryNotEnabled)?;
        Self::check_store_size(store, self.max_store_size)?;
        store
            .store_embedding_with_ttl(id, vector, expires_at)
            .map_err(ProcessorError::ProcessingFailed)
    }

    /// Internal: push an envelope through the chain publish path.
    fn chain_publish(&self, envelope: Envelope<T>) -> PublishResult {
        match &self.chain_sender {
            ChainSender::Inline(deque) => {
                // Inline mode: push to the shared VecDeque. Infallible.
                let mut guard = deque.lock().unwrap();
                guard.push_back(envelope);
                PublishResult::Enqueued
            }
            ChainSender::Channel(sender) => {
                // SingleThread/WorkerPool: send through the crossbeam channel.
                // If the channel is closed (bus shut down), the event is dropped.
                match sender.try_send(envelope) {
                    Ok(()) => PublishResult::Enqueued,
                    Err(_) => PublishResult::Dropped,
                }
            }
        }
    }
}
