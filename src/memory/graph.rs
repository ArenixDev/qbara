use std::collections::HashMap;
use std::sync::Mutex;

use petgraph::algo::dijkstra;
use petgraph::graph::NodeIndex;
use petgraph::stable_graph::StableGraph;
use petgraph::visit::EdgeRef;
use petgraph::Direction;
use serde::{Deserialize, Serialize};

use crate::error::BoxError;
use crate::traits::GraphEngine;

/// Data stored on each node in the graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeData {
    pub id: String,
    pub data: Vec<u8>,
}

/// Serializable snapshot of the graph, used by `serialize()`.
#[derive(Serialize, Deserialize)]
struct GraphSnapshot {
    graph: StableGraph<NodeData, f32, petgraph::Directed>,
    id_to_index: HashMap<String, usize>,
}

/// Interior state protected by a `Mutex`.
struct Inner {
    graph: StableGraph<NodeData, f32, petgraph::Directed>,
    id_to_index: HashMap<String, NodeIndex>,
}

/// Graph engine backed by petgraph's `StableGraph`.
///
/// All mutation methods take `&self` and use interior mutability via `Mutex`.
/// `StableGraph` is used (rather than `Graph`) so that node removal does not
/// invalidate existing `NodeIndex` values.
pub struct PetgraphEngine {
    inner: Mutex<Inner>,
}

impl PetgraphEngine {
    /// Create a new, empty graph engine.
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                graph: StableGraph::new(),
                id_to_index: HashMap::new(),
            }),
        }
    }
}

impl Default for PetgraphEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl GraphEngine for PetgraphEngine {
    /// Idempotent: if the node already exists, succeed silently without
    /// overwriting its data.
    fn add_node(&self, id: String, data: Vec<u8>) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        if inner.id_to_index.contains_key(&id) {
            return Ok(());
        }
        let node_data = NodeData {
            id: id.clone(),
            data,
        };
        let idx = inner.graph.add_node(node_data);
        inner.id_to_index.insert(id, idx);
        Ok(())
    }

    /// Add a directed edge from `from` to `to` with the given weight.
    /// Returns an error if either node does not exist (no auto-creation).
    fn add_edge(&self, from: String, to: String, weight: f32) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let from_idx = *inner
            .id_to_index
            .get(&from)
            .ok_or_else(|| format!("node '{}' not found", from))?;
        let to_idx = *inner
            .id_to_index
            .get(&to)
            .ok_or_else(|| format!("node '{}' not found", to))?;
        inner.graph.add_edge(from_idx, to_idx, weight);
        Ok(())
    }

    /// Return the IDs of all nodes reachable by outgoing edges from the given
    /// node.
    fn neighbors(&self, id: &str) -> Result<Vec<String>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let idx = *inner
            .id_to_index
            .get(id)
            .ok_or_else(|| format!("node '{}' not found", id))?;
        let neighbors: Vec<String> = inner
            .graph
            .neighbors_directed(idx, Direction::Outgoing)
            .filter_map(|ni| inner.graph.node_weight(ni).map(|nd| nd.id.clone()))
            .collect();
        Ok(neighbors)
    }

    /// Return (ID, edge_weight) pairs for all outgoing edges from the given
    /// node.
    fn weighted_neighbors(&self, id: &str) -> Result<Vec<(String, f32)>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let idx = *inner
            .id_to_index
            .get(id)
            .ok_or_else(|| format!("node '{}' not found", id))?;
        let results: Vec<(String, f32)> = inner
            .graph
            .edges_directed(idx, Direction::Outgoing)
            .filter_map(|edge| {
                let target = edge.target();
                inner
                    .graph
                    .node_weight(target)
                    .map(|nd| (nd.id.clone(), *edge.weight()))
            })
            .collect();
        Ok(results)
    }

    /// Load the raw data bytes stored on a node, or `None` if the node does
    /// not exist.
    fn load_node_data(&self, id: &str) -> Result<Option<Vec<u8>>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let result = inner
            .id_to_index
            .get(id)
            .and_then(|idx| inner.graph.node_weight(*idx))
            .map(|nd| nd.data.clone());
        Ok(result)
    }

    /// Compute the shortest path from `from` to `to` using Dijkstra's
    /// algorithm. Returns `Some((path_ids, total_cost))` or `None` if no path
    /// exists.
    fn shortest_path(&self, from: &str, to: &str) -> Result<Option<(Vec<String>, f32)>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        let from_idx = match inner.id_to_index.get(from) {
            Some(idx) => *idx,
            None => return Ok(None),
        };
        let to_idx = match inner.id_to_index.get(to) {
            Some(idx) => *idx,
            None => return Ok(None),
        };

        // Run Dijkstra from source, getting cost to every reachable node.
        let costs = dijkstra(&inner.graph, from_idx, Some(to_idx), |e| *e.weight());

        let total_cost = match costs.get(&to_idx) {
            Some(c) => *c,
            None => return Ok(None),
        };

        // Reconstruct the path by backtracking from `to_idx` to `from_idx`.
        // We run a BFS/Dijkstra-like parent reconstruction. Since petgraph's
        // dijkstra doesn't return predecessors, we rebuild them from the cost
        // map.
        let mut path_indices = vec![to_idx];
        let mut current = to_idx;

        while current != from_idx {
            // Find the predecessor: a node `p` with an edge to `current`
            // such that costs[p] + edge_weight == costs[current].
            let current_cost = costs[&current];
            let mut found_predecessor = false;

            for edge in inner.graph.edges_directed(current, Direction::Incoming) {
                let source = edge.source();
                if let Some(&source_cost) = costs.get(&source) {
                    let edge_weight = *edge.weight();
                    if (source_cost + edge_weight - current_cost).abs() < 1e-6 {
                        path_indices.push(source);
                        current = source;
                        found_predecessor = true;
                        break;
                    }
                }
            }

            if !found_predecessor {
                // Should not happen if dijkstra reported a cost, but guard
                // against floating-point edge cases.
                return Ok(None);
            }
        }

        path_indices.reverse();

        let path_ids: Vec<String> = path_indices
            .iter()
            .filter_map(|idx| inner.graph.node_weight(*idx).map(|nd| nd.id.clone()))
            .collect();

        Ok(Some((path_ids, total_cost)))
    }

    fn node_count(&self) -> usize {
        let inner = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        inner.graph.node_count()
    }

    fn edge_count(&self) -> usize {
        let inner = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        inner.graph.edge_count()
    }

    /// Remove a node and all its incident edges (both incoming and outgoing).
    fn delete_node(&self, id: &str) -> Result<(), BoxError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;
        if let Some(idx) = inner.id_to_index.remove(id) {
            inner.graph.remove_node(idx);
        }
        Ok(())
    }

    /// Serialize the full graph to JSON bytes.
    fn serialize(&self) -> Result<Vec<u8>, BoxError> {
        let inner = self
            .inner
            .lock()
            .map_err(|e| format!("lock poisoned: {e}"))?;

        // Convert NodeIndex -> usize for serialization since NodeIndex is not
        // directly serializable in a stable way.
        let index_map: HashMap<String, usize> = inner
            .id_to_index
            .iter()
            .map(|(id, idx)| (id.clone(), idx.index()))
            .collect();

        let snapshot = GraphSnapshot {
            graph: inner.graph.clone(),
            id_to_index: index_map,
        };

        let bytes = serde_json::to_vec(&snapshot)?;
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_node_is_idempotent() {
        let engine = PetgraphEngine::new();
        engine.add_node("n1".into(), b"first".to_vec()).unwrap();
        engine.add_node("n1".into(), b"second".to_vec()).unwrap();
        assert_eq!(engine.node_count(), 1);
        // Original data is preserved (not overwritten).
        let data = engine.load_node_data("n1").unwrap().unwrap();
        assert_eq!(data, b"first");
    }

    #[test]
    fn add_edge_requires_existing_nodes() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();

        // "b" does not exist.
        let result = engine.add_edge("a".into(), "b".into(), 1.0);
        assert!(result.is_err());

        // "c" does not exist either.
        let result = engine.add_edge("c".into(), "a".into(), 1.0);
        assert!(result.is_err());
    }

    #[test]
    fn neighbors_returns_outgoing() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        engine.add_node("c".into(), vec![]).unwrap();
        engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
        engine.add_edge("a".into(), "c".into(), 2.0).unwrap();
        engine.add_edge("b".into(), "a".into(), 0.5).unwrap();

        let mut neighbors = engine.neighbors("a").unwrap();
        neighbors.sort();
        assert_eq!(neighbors, vec!["b", "c"]);
    }

    #[test]
    fn weighted_neighbors_returns_weights() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        engine.add_edge("a".into(), "b".into(), 3.5).unwrap();

        let wn = engine.weighted_neighbors("a").unwrap();
        assert_eq!(wn.len(), 1);
        assert_eq!(wn[0].0, "b");
        assert!((wn[0].1 - 3.5).abs() < 1e-6);
    }

    #[test]
    fn load_node_data_missing_returns_none() {
        let engine = PetgraphEngine::new();
        assert_eq!(engine.load_node_data("missing").unwrap(), None);
    }

    #[test]
    fn shortest_path_simple_chain() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        engine.add_node("c".into(), vec![]).unwrap();
        engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
        engine.add_edge("b".into(), "c".into(), 2.0).unwrap();

        let (path, cost) = engine.shortest_path("a", "c").unwrap().unwrap();
        assert_eq!(path, vec!["a", "b", "c"]);
        assert!((cost - 3.0).abs() < 1e-6);
    }

    #[test]
    fn shortest_path_chooses_cheaper_route() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        engine.add_node("c".into(), vec![]).unwrap();
        // Direct expensive path.
        engine.add_edge("a".into(), "c".into(), 10.0).unwrap();
        // Cheaper path through b.
        engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
        engine.add_edge("b".into(), "c".into(), 2.0).unwrap();

        let (path, cost) = engine.shortest_path("a", "c").unwrap().unwrap();
        assert_eq!(path, vec!["a", "b", "c"]);
        assert!((cost - 3.0).abs() < 1e-6);
    }

    #[test]
    fn shortest_path_no_route() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        // No edges.
        assert_eq!(engine.shortest_path("a", "b").unwrap(), None);
    }

    #[test]
    fn shortest_path_missing_node_returns_none() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        assert_eq!(engine.shortest_path("a", "missing").unwrap(), None);
        assert_eq!(engine.shortest_path("missing", "a").unwrap(), None);
    }

    #[test]
    fn shortest_path_same_node() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        let (path, cost) = engine.shortest_path("a", "a").unwrap().unwrap();
        assert_eq!(path, vec!["a"]);
        assert!((cost - 0.0).abs() < 1e-6);
    }

    #[test]
    fn delete_node_removes_node_and_edges() {
        let engine = PetgraphEngine::new();
        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        engine.add_node("c".into(), vec![]).unwrap();
        engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
        engine.add_edge("b".into(), "c".into(), 2.0).unwrap();

        assert_eq!(engine.node_count(), 3);
        assert_eq!(engine.edge_count(), 2);

        engine.delete_node("b").unwrap();

        assert_eq!(engine.node_count(), 2);
        // Both edges involving "b" are removed.
        assert_eq!(engine.edge_count(), 0);
        assert_eq!(engine.load_node_data("b").unwrap(), None);
    }

    #[test]
    fn delete_nonexistent_node_succeeds() {
        let engine = PetgraphEngine::new();
        // Deleting a node that was never added should not error.
        engine.delete_node("nope").unwrap();
    }

    #[test]
    fn serialize_produces_valid_json() {
        let engine = PetgraphEngine::new();
        engine.add_node("x".into(), b"payload".to_vec()).unwrap();
        engine.add_node("y".into(), vec![]).unwrap();
        engine.add_edge("x".into(), "y".into(), 4.2).unwrap();

        let bytes = engine.serialize().unwrap();
        // Should be valid JSON.
        let _: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    }

    #[test]
    fn node_count_and_edge_count() {
        let engine = PetgraphEngine::new();
        assert_eq!(engine.node_count(), 0);
        assert_eq!(engine.edge_count(), 0);

        engine.add_node("a".into(), vec![]).unwrap();
        engine.add_node("b".into(), vec![]).unwrap();
        assert_eq!(engine.node_count(), 2);

        engine.add_edge("a".into(), "b".into(), 1.0).unwrap();
        assert_eq!(engine.edge_count(), 1);
    }
}
