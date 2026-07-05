use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use super::bus::BusSender;
use super::pattern;
use crate::config::{DropPolicy, TelemetryConfig, TopicConfig};
use crate::envelope::{Envelope, EventOrigin};
use crate::error::SignalError;
use crate::event::Event;
use crate::types::PublishResult;

pub(crate) enum PublishSender<T: Event> {
    Bus(BusSender<T>),
    Channel(crossbeam::channel::Sender<Envelope<T>>),
}

impl<T: Event> Clone for PublishSender<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Bus(s) => Self::Bus(s.clone()),
            Self::Channel(s) => Self::Channel(s.clone()),
        }
    }
}

impl<T: Event> PublishSender<T> {
    fn send(&self, envelope: Envelope<T>) -> PublishResult {
        match self {
            Self::Bus(bus_sender) => bus_sender.send(envelope),
            Self::Channel(chan_sender) => match chan_sender.try_send(envelope) {
                Ok(()) => PublishResult::Enqueued,
                Err(_) => PublishResult::Dropped,
            },
        }
    }
}

#[derive(Clone)]
pub struct Publisher<T: Event> {
    pub(crate) sender: PublishSender<T>,
    pub(crate) topic_configs: Arc<Vec<(String, TopicConfig<T>)>>,
    pub(crate) default_buffer_size: usize,
    pub(crate) default_drop_policy: DropPolicy<T>,
    pub(crate) origin_counter: Arc<AtomicU64>,
    /// Per the v0.3.1 forge session
    /// (`qbara/docs/forge_sessions/v031_telemetry_event_count.md`):
    /// `report_event_count(topic, 1)` fires once per event accepted into
    /// the ark's processing queue. For threaded modes, "accepted" means
    /// `PublishResult::Enqueued`. Dropped events do NOT fire the
    /// callback (caller already knows; see also `report_event_dropped`
    /// which covers post-acceptance drops, not backpressure refusals).
    pub(crate) telemetry: Option<Arc<TelemetryConfig>>,
}

impl<T: Event> Publisher<T> {
    pub fn publish(&self, event: T) -> PublishResult {
        let origin_id = self.origin_counter.fetch_add(1, Ordering::Relaxed);
        let topic = event.topic();
        let envelope = Envelope {
            event: Arc::new(event),
            chain_depth: 0,
            origin_id,
            origin: EventOrigin::Local,
            processor_touched: false,
            timestamp: Instant::now(),
            baggage: std::collections::HashMap::new(),
        };
        let result = self.sender.send(envelope);
        if matches!(result, PublishResult::Enqueued) {
            if let Some(ref tcfg) = self.telemetry {
                crate::telemetry::integration::report_publish(tcfg, topic);
            }
        }
        result
    }

    pub fn publish_batch(&self, events: Vec<T>) -> Result<PublishResult, SignalError> {
        if events.is_empty() {
            return Ok(PublishResult::Enqueued);
        }
        let first_topic = events[0].topic();
        for e in &events[1..] {
            if e.topic() != first_topic {
                return Err(SignalError::BatchTopicMismatch);
            }
        }
        let origin_id = self.origin_counter.fetch_add(1, Ordering::Relaxed);
        for event in events {
            let topic = event.topic();
            let envelope = Envelope {
                event: Arc::new(event),
                chain_depth: 0,
                origin_id,
                origin: EventOrigin::Local,
                processor_touched: false,
                timestamp: Instant::now(),
                baggage: std::collections::HashMap::new(),
            };
            let result = self.sender.send(envelope);
            if result == PublishResult::Dropped {
                return Ok(PublishResult::Dropped);
            }
            if let Some(ref tcfg) = self.telemetry {
                crate::telemetry::integration::report_publish(tcfg, topic);
            }
        }
        Ok(PublishResult::Enqueued)
    }

    #[allow(dead_code)]
    pub(crate) fn resolve_config(&self, topic: &str) -> (usize, &DropPolicy<T>) {
        let patterns: Vec<(String, usize)> = self
            .topic_configs
            .iter()
            .enumerate()
            .map(|(i, (pat, _))| (pat.clone(), i))
            .collect();
        if let Some(idx) = pattern::resolve_topic_config(topic, &patterns) {
            let tc = &self.topic_configs[idx].1;
            (tc.buffer_size, &tc.drop_policy)
        } else {
            (self.default_buffer_size, &self.default_drop_policy)
        }
    }
}
