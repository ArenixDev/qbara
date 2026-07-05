use std::sync::Arc;

use crate::config::AnalysisConfig;
use crate::event::Event;
use crate::signal::Publisher;
use crate::traits::{Encoder, GraphEngine, PersistenceBackend};

/// Shared runtime state holding the ark's capability components.
/// Owned by QBara<T> behind an Arc; ProcessorContexts clone Arc references
/// from here. No lifetime parameter needed.
///
/// All trait objects use `&self` methods with interior mutability.
/// The runtime does not wrap RuntimeState in any lock; the trait
/// implementations are responsible for their own synchronization.
pub(crate) struct RuntimeState<T: Event> {
    pub encoder: Option<Arc<dyn Encoder>>,
    pub store: Option<Arc<dyn PersistenceBackend>>,
    pub graph: Option<Arc<dyn GraphEngine>>,
    pub analysis_config: Option<AnalysisConfig>,
    pub publisher: Publisher<T>,
}
