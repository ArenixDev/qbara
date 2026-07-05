use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::subscription::SubscriberSlot;
use crate::config::DropPolicy;
use crate::event::Event;

/// Deliver an event to a single subscriber slot, respecting its drop policy.
/// Returns (delivered: bool, dropped: bool).
pub(crate) fn deliver_to_subscriber<T: Event>(
    slot: &SubscriberSlot<T>,
    event: &Arc<T>,
    policy: &DropPolicy<T>,
) -> (bool, bool) {
    if slot.disconnected.load(Ordering::Acquire) {
        return (false, true);
    }

    let mut buf = slot.buffer.lock().unwrap();

    if buf.len() < slot.capacity {
        buf.push_back(Arc::clone(event));
        drop(buf);
        slot.notify.notify_one();
        return (true, false);
    }

    // Buffer is full; apply drop policy per Decision Chain 9.
    match policy {
        DropPolicy::DropOldest => {
            buf.pop_front();
            buf.push_back(Arc::clone(event));
            drop(buf);
            slot.notify.notify_one();
            (true, true) // delivered new, dropped oldest
        }
        DropPolicy::DropNewest => {
            // Reject the new event. Do NOT modify the buffer.
            (false, true)
        }
        DropPolicy::BlockProducer => {
            // Drop the buffer lock, wait, retry until space or disconnected.
            drop(buf);
            loop {
                std::thread::sleep(std::time::Duration::from_micros(100));
                if slot.disconnected.load(Ordering::Acquire) {
                    return (false, true);
                }
                let mut buf = slot.buffer.lock().unwrap();
                if buf.len() < slot.capacity {
                    buf.push_back(Arc::clone(event));
                    drop(buf);
                    slot.notify.notify_one();
                    return (true, false);
                }
            }
        }
        DropPolicy::Overflow(handler) => {
            // Call handler with the rejected event. The handler takes responsibility.
            drop(buf);
            handler(event.as_ref().clone());
            (false, true)
        }
    }
}
