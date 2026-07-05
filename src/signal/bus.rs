use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use super::consumer_group::ConsumerGroup;
use super::delivery::deliver_to_subscriber;
use super::pattern::compile_pattern;
use super::subscription::{SubscriberSlot, Subscription};
use crate::config::{BusConfig, DropPolicy, TopicConfig};
use crate::envelope::Envelope;
use crate::event::Event;
use crate::types::{BusStats, PublishResult, TopicStats};

/// Internal mechanism for sending envelopes into the bus.
/// Cloneable. Used by Publisher<T> and ProcessorContext chain publish.
pub(crate) struct BusSender<T: Event> {
    inner: Arc<BusInner<T>>,
}

impl<T: Event> Clone for BusSender<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Event> BusSender<T> {
    pub fn send(&self, envelope: Envelope<T>) -> PublishResult {
        if self.inner.closed.load(Ordering::Acquire) {
            return PublishResult::Dropped;
        }
        self.inner.deliver(envelope)
    }
}

struct BroadcastSubscriber<T: Event> {
    slot: Arc<SubscriberSlot<T>>,
    filter: Box<dyn Fn(&T) -> bool + Send + Sync>,
    drop_policy: DropPolicy<T>,
}

struct BusInner<T: Event> {
    subscribers: Mutex<Vec<BroadcastSubscriber<T>>>,
    groups: Mutex<Vec<Arc<ConsumerGroup<T>>>>,
    stats: Mutex<BusStatsInner>,
    closed: AtomicBool,
    default_buffer_size: usize,
    default_drop_policy: DropPolicy<T>,
    topic_configs: Vec<(String, TopicConfig<T>)>,
    origin_counter: Arc<AtomicU64>,
}

#[derive(Default)]
struct BusStatsInner {
    total_published: u64,
    total_delivered: u64,
    total_dropped: u64,
    per_topic: HashMap<String, TopicStats>,
}

impl<T: Event> BusInner<T> {
    fn deliver(&self, envelope: Envelope<T>) -> PublishResult {
        let topic = envelope.event.topic().to_string();
        let (_buf_size, drop_policy) = self.resolve_topic_config(&topic);

        {
            let mut stats = self.stats.lock().unwrap();
            stats.total_published += 1;
            let ts = stats.per_topic.entry(topic.clone()).or_default();
            ts.published += 1;
        }

        let mut any_delivered = false;

        // Broadcast delivery
        {
            let subs = self.subscribers.lock().unwrap();
            for sub in subs.iter() {
                if !(sub.filter)(&envelope.event) {
                    continue;
                }
                let (delivered, dropped) =
                    deliver_to_subscriber(&sub.slot, &envelope.event, &sub.drop_policy);
                {
                    let mut stats = self.stats.lock().unwrap();
                    if delivered {
                        stats.total_delivered += 1;
                        any_delivered = true;
                    }
                    if dropped {
                        stats.total_dropped += 1;
                    }
                    let ts = stats.per_topic.entry(topic.clone()).or_default();
                    if delivered {
                        ts.delivered += 1;
                    }
                    if dropped {
                        ts.dropped += 1;
                    }
                }
            }
        }

        // Work-queue delivery to consumer groups
        {
            let groups = self.groups.lock().unwrap();
            for group in groups.iter() {
                if group.matches(&envelope.event) {
                    let delivered = group.deliver(&envelope.event);
                    let mut stats = self.stats.lock().unwrap();
                    if delivered {
                        stats.total_delivered += 1;
                        any_delivered = true;
                    } else {
                        stats.total_dropped += 1;
                    }
                    {
                        let ts = stats.per_topic.entry(topic.clone()).or_default();
                        if delivered {
                            ts.delivered += 1;
                        } else {
                            ts.dropped += 1;
                        }
                    }
                }
            }
        }

        // If no subscribers matched, check if DropNewest applies
        if !any_delivered {
            if matches!(drop_policy, DropPolicy::DropNewest) {
                return PublishResult::Dropped;
            }
        }

        PublishResult::Enqueued
    }

    fn resolve_topic_config(&self, topic: &str) -> (usize, &DropPolicy<T>) {
        let patterns: Vec<(String, usize)> = self
            .topic_configs
            .iter()
            .enumerate()
            .map(|(i, (pat, _))| (pat.clone(), i))
            .collect();
        if let Some(idx) = super::pattern::resolve_topic_config(topic, &patterns) {
            let tc = &self.topic_configs[idx].1;
            (tc.buffer_size, &tc.drop_policy)
        } else {
            (self.default_buffer_size, &self.default_drop_policy)
        }
    }
}

/// The internal topic-routed event bus.
/// Used internally by `QBara<T>` / `RuntimeState<T>`, and exposed for
/// `PolicyBus` construction and direct low-level use.
pub struct Bus<T: Event> {
    inner: Arc<BusInner<T>>,
}

impl<T: Event> Bus<T> {
    pub fn new() -> Self {
        Self::with_config(BusConfig {
            default_buffer_size: 1024,
            default_drop_policy: DropPolicy::DropOldest,
            topic_configs: Vec::new(),
        })
    }

    pub fn with_config(config: BusConfig<T>) -> Self {
        Self {
            inner: Arc::new(BusInner {
                subscribers: Mutex::new(Vec::new()),
                groups: Mutex::new(Vec::new()),
                stats: Mutex::new(BusStatsInner::default()),
                closed: AtomicBool::new(false),
                default_buffer_size: config.default_buffer_size,
                default_drop_policy: config.default_drop_policy,
                topic_configs: config.topic_configs,
                origin_counter: Arc::new(AtomicU64::new(1)),
            }),
        }
    }

    pub fn publish(&self, event: T) -> PublishResult {
        use crate::envelope::EventOrigin;
        use std::time::Instant;

        let origin_id = self.inner.origin_counter.fetch_add(1, Ordering::Relaxed);
        let envelope = Envelope {
            event: Arc::new(event),
            chain_depth: 0,
            origin_id,
            origin: EventOrigin::Local,
            processor_touched: false,
            timestamp: Instant::now(),
            baggage: std::collections::HashMap::new(),
        };
        self.inner.deliver(envelope)
    }

    pub fn deliver_envelope(&self, envelope: Envelope<T>) -> PublishResult {
        self.inner.deliver(envelope)
    }

    pub fn subscribe<F>(&self, filter: F) -> Subscription<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let slot = Arc::new(SubscriberSlot::new(self.inner.default_buffer_size));
        self.inner
            .subscribers
            .lock()
            .unwrap()
            .push(BroadcastSubscriber {
                slot: Arc::clone(&slot),
                filter: Box::new(filter),
                drop_policy: self.inner.default_drop_policy.clone(),
            });
        Subscription { slot }
    }

    pub fn subscribe_all(&self) -> Subscription<T> {
        self.subscribe(|_| true)
    }

    pub fn subscribe_with_policy<F>(
        &self,
        filter: F,
        capacity: usize,
        policy: DropPolicy<T>,
    ) -> Subscription<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let slot = Arc::new(SubscriberSlot::new(capacity));
        self.inner
            .subscribers
            .lock()
            .unwrap()
            .push(BroadcastSubscriber {
                slot: Arc::clone(&slot),
                filter: Box::new(filter),
                drop_policy: policy,
            });
        Subscription { slot }
    }

    pub fn subscribe_group<F>(&self, group_name: &str, filter: F) -> Subscription<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let mut groups = self.inner.groups.lock().unwrap();
        // Find existing group or create new one
        let group = groups.iter().find(|g| g.name == group_name);
        if let Some(group) = group {
            group.add_member(self.inner.default_buffer_size)
        } else {
            let group = Arc::new(ConsumerGroup::new(group_name.to_string(), Box::new(filter)));
            let sub = group.add_member(self.inner.default_buffer_size);
            groups.push(group);
            sub
        }
    }

    pub fn sender(&self) -> BusSender<T> {
        BusSender {
            inner: Arc::clone(&self.inner),
        }
    }

    pub fn origin_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.inner.origin_counter)
    }

    pub fn drain_and_close(&self, _timeout: Duration) {
        self.inner.closed.store(true, Ordering::Release);
        // Disconnect all subscribers
        let subs = self.inner.subscribers.lock().unwrap();
        for sub in subs.iter() {
            sub.slot.disconnected.store(true, Ordering::Release);
            sub.slot.notify.notify_all();
        }
        let groups = self.inner.groups.lock().unwrap();
        for group in groups.iter() {
            let members = group.members.lock().unwrap();
            for member in members.iter() {
                member.disconnected.store(true, Ordering::Release);
                member.notify.notify_all();
            }
        }
    }

    pub fn stats(&self) -> BusStats {
        let s = self.inner.stats.lock().unwrap();
        let subs = self.inner.subscribers.lock().unwrap();
        BusStats {
            total_published: s.total_published,
            total_delivered: s.total_delivered,
            total_dropped: s.total_dropped,
            subscriber_count: subs.len(),
            per_topic: s.per_topic.clone(),
        }
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Compile a pattern string into a filter closure.
    pub fn compile_topic_pattern(pattern: &str) -> Box<dyn Fn(&T) -> bool + Send + Sync> {
        let matcher = compile_pattern(pattern);
        Box::new(move |event: &T| matcher(event.topic()))
    }
}

impl<T: Event> Clone for Bus<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}
