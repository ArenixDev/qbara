use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use super::subscription::{SubscriberSlot, Subscription};
use crate::event::Event;

/// Internal state for a consumer group: a set of competing consumers.
/// Events are distributed round-robin to exactly one member.
pub(crate) struct ConsumerGroup<T: Event> {
    pub name: String,
    pub members: Mutex<Vec<Arc<SubscriberSlot<T>>>>,
    pub counter: Mutex<usize>,
    pub filter: Box<dyn Fn(&T) -> bool + Send + Sync>,
}

impl<T: Event> ConsumerGroup<T> {
    pub fn new(name: String, filter: Box<dyn Fn(&T) -> bool + Send + Sync>) -> Self {
        Self {
            name,
            members: Mutex::new(Vec::new()),
            counter: Mutex::new(0),
            filter,
        }
    }

    /// Add a new member to the group. Returns a Subscription handle.
    pub fn add_member(&self, capacity: usize) -> Subscription<T> {
        let slot = Arc::new(SubscriberSlot::new(capacity));
        self.members.lock().unwrap().push(Arc::clone(&slot));
        Subscription { slot }
    }

    /// Deliver an event to exactly one member via round-robin.
    /// Returns true if delivered, false if all members are disconnected or empty.
    pub fn deliver(&self, event: &Arc<T>) -> bool {
        let members = self.members.lock().unwrap();
        if members.is_empty() {
            return false;
        }

        let mut counter = self.counter.lock().unwrap();
        let len = members.len();
        // Try each member starting from current counter position
        for _ in 0..len {
            let idx = *counter % len;
            *counter = counter.wrapping_add(1);
            let slot = &members[idx];
            if slot.disconnected.load(Ordering::Acquire) {
                continue;
            }
            let mut buf = slot.buffer.lock().unwrap();
            if buf.len() < slot.capacity {
                buf.push_back(Arc::clone(event));
                drop(buf);
                slot.notify.notify_one();
                return true;
            }
            // Buffer full for this member; try next
        }
        false
    }

    /// Remove disconnected members.
    pub fn cleanup(&self) {
        let mut members = self.members.lock().unwrap();
        members.retain(|slot| !slot.disconnected.load(Ordering::Acquire));
    }

    /// Check if the filter matches this event.
    pub fn matches(&self, event: &T) -> bool {
        (self.filter)(event)
    }
}
