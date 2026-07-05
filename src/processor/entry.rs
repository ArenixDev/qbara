use std::sync::Arc;

use super::context::ProcessorContext;
use crate::error::ProcessorError;
use crate::event::Event;

pub(crate) struct ProcessorEntry<T: Event> {
    pub filter: Arc<dyn Fn(&T) -> bool + Send + Sync>,
    pub handler: ProcessorHandler<T>,
}

/// Per Chain 18 / D-Wasm-4: native and WASM processors coexist in
/// the same `Vec<ProcessorEntry<T>>`. Topic-match dispatch iterates
/// in registration order regardless of variant. Native handler
/// returns are subject to ErrorPolicy; WASM traps drop the event
/// and continue (no ErrorPolicy escalation).
pub(crate) enum ProcessorHandler<T: Event> {
    Native(Arc<dyn Fn(&T, &ProcessorContext<T>) -> Result<Vec<T>, ProcessorError> + Send + Sync>),
    #[cfg(feature = "wasm")]
    Wasm(Arc<crate::processor::wasm::WasmProcessor<T>>),
}

impl<T: Event> ProcessorHandler<T> {
    /// Invoke the handler with one event. Native variants pass the
    /// `ctx` reference through; WASM variants ignore it for now
    /// (Step F adds host bindings that consume `ctx` via the Store
    /// data attached at instantiation).
    pub fn invoke(&self, event: &T, ctx: &ProcessorContext<T>) -> Result<Vec<T>, ProcessorError> {
        match self {
            Self::Native(closure) => (closure)(event, ctx),
            #[cfg(feature = "wasm")]
            Self::Wasm(processor) => processor.invoke(event, ctx),
        }
    }
}

impl<T: Event> Clone for ProcessorHandler<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Native(c) => Self::Native(Arc::clone(c)),
            #[cfg(feature = "wasm")]
            Self::Wasm(p) => Self::Wasm(Arc::clone(p)),
        }
    }
}

impl<T: Event> Clone for ProcessorEntry<T> {
    fn clone(&self) -> Self {
        Self {
            filter: Arc::clone(&self.filter),
            handler: self.handler.clone(),
        }
    }
}
