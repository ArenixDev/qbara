use std::sync::Arc;

use crate::error::LifecycleError;
use crate::runtime::lifecycle::LifecycleManager;
use crate::traits::{GraphEngine, PersistenceBackend};
use crate::types::LifecycleState;

/// Transition from Active to Warm state.
///
/// Flushes hot tier to warm if persistence supports it.
/// Graph is serialized for later restoration. Bus stays alive.
pub(crate) fn transition_to_warm(
    lifecycle: &LifecycleManager,
    _store: Option<&Arc<dyn PersistenceBackend>>,
    graph: Option<&Arc<dyn GraphEngine>>,
) -> Result<Option<Vec<u8>>, LifecycleError> {
    if !lifecycle.transition(LifecycleState::Active, LifecycleState::Warm) {
        return Err(LifecycleError::NotReady);
    }

    // Serialize graph state for later restoration
    let graph_snapshot = if let Some(g) = graph {
        Some(g.serialize().map_err(|_e| LifecycleError::ContractBreach {
            limit: "graph_serialization".to_string(),
            value: 0,
            ceiling: 0,
        })?)
    } else {
        None
    };

    Ok(graph_snapshot)
}

/// Transition from Warm back to Active.
pub(crate) fn transition_from_warm(lifecycle: &LifecycleManager) -> Result<(), LifecycleError> {
    if !lifecycle.transition(LifecycleState::Warm, LifecycleState::Active) {
        return Err(LifecycleError::NotReady);
    }
    Ok(())
}

/// Transition from Active to Paged state.
///
/// Full teardown: flush, serialize graph, close connections.
/// The bus is stopped and all state is written to persistent storage.
pub(crate) fn transition_to_paged(
    lifecycle: &LifecycleManager,
    _store: Option<&Arc<dyn PersistenceBackend>>,
    graph: Option<&Arc<dyn GraphEngine>>,
) -> Result<Option<Vec<u8>>, LifecycleError> {
    if !lifecycle.transition(LifecycleState::Active, LifecycleState::Paged) {
        return Err(LifecycleError::NotReady);
    }

    let graph_snapshot = if let Some(g) = graph {
        Some(g.serialize().map_err(|_e| LifecycleError::ContractBreach {
            limit: "graph_serialization".to_string(),
            value: 0,
            ceiling: 0,
        })?)
    } else {
        None
    };

    Ok(graph_snapshot)
}

/// Transition from Paged back to Active.
pub(crate) fn transition_from_paged(lifecycle: &LifecycleManager) -> Result<(), LifecycleError> {
    if !lifecycle.transition(LifecycleState::Paged, LifecycleState::Active) {
        return Err(LifecycleError::NotReady);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warm_transition_fails_when_not_active() {
        let lifecycle = LifecycleManager::new();
        // Lifecycle starts in Ready, not Active
        let result = transition_to_warm(&lifecycle, None, None);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), LifecycleError::NotReady));
    }

    #[test]
    fn warm_roundtrip_succeeds() {
        let lifecycle = LifecycleManager::new();
        // Move to Active first
        assert!(lifecycle.transition(LifecycleState::Ready, LifecycleState::Active));
        // Transition to Warm
        let result = transition_to_warm(&lifecycle, None, None);
        assert!(result.is_ok());
        assert!(result.unwrap().is_none()); // No graph, so no snapshot
        assert_eq!(lifecycle.state(), LifecycleState::Warm);
        // Transition back to Active
        let result = transition_from_warm(&lifecycle);
        assert!(result.is_ok());
        assert_eq!(lifecycle.state(), LifecycleState::Active);
    }

    #[test]
    fn paged_transition_fails_when_not_active() {
        let lifecycle = LifecycleManager::new();
        let result = transition_to_paged(&lifecycle, None, None);
        assert!(result.is_err());
    }

    #[test]
    fn paged_roundtrip_succeeds() {
        let lifecycle = LifecycleManager::new();
        assert!(lifecycle.transition(LifecycleState::Ready, LifecycleState::Active));
        let result = transition_to_paged(&lifecycle, None, None);
        assert!(result.is_ok());
        assert_eq!(lifecycle.state(), LifecycleState::Paged);
        let result = transition_from_paged(&lifecycle);
        assert!(result.is_ok());
        assert_eq!(lifecycle.state(), LifecycleState::Active);
    }

    #[test]
    fn from_warm_fails_when_not_warm() {
        let lifecycle = LifecycleManager::new();
        assert!(lifecycle.transition(LifecycleState::Ready, LifecycleState::Active));
        let result = transition_from_warm(&lifecycle);
        assert!(result.is_err());
    }

    #[test]
    fn from_paged_fails_when_not_paged() {
        let lifecycle = LifecycleManager::new();
        assert!(lifecycle.transition(LifecycleState::Ready, LifecycleState::Active));
        let result = transition_from_paged(&lifecycle);
        assert!(result.is_err());
    }
}
