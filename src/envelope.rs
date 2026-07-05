use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use crate::event::Event;

/// Internal envelope wrapping the deployer's event with runtime metadata.
/// Not part of the public API. Stripped before delivery to Processors and subscribers.
/// All metadata fields are present from day one (Decision Chain 6).
pub(crate) struct Envelope<T: Event> {
    pub event: Arc<T>,
    pub chain_depth: u8,
    pub origin_id: u64,
    pub origin: EventOrigin,
    /// True iff this event was emitted by a Processor via the chain-publish path.
    /// False on fresh inbound events (Publisher::publish, bridge recv thread).
    /// Required for the Bridge-origin Forwarded vs Processed Attestation
    /// distinction (Chain 6, Chain 17).
    pub processor_touched: bool,
    pub timestamp: Instant,
    /// Request-scoped metadata propagated through the cascade (Chain 10).
    pub baggage: HashMap<String, Vec<u8>>,
}

impl<T: Event> Clone for Envelope<T> {
    fn clone(&self) -> Self {
        Self {
            event: Arc::clone(&self.event),
            chain_depth: self.chain_depth,
            origin_id: self.origin_id,
            origin: self.origin.clone(),
            processor_touched: self.processor_touched,
            timestamp: self.timestamp,
            baggage: self.baggage.clone(),
        }
    }
}

/// Tracks how an event entered the ark. Used by the runtime to
/// assign Attestation levels on outbound bridge signing.
#[derive(Debug, Clone)]
pub(crate) enum EventOrigin {
    Local,
    Bridge { name: String },
}
