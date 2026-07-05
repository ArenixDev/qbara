use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use crate::event::Event;

#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscriptionError {
    Disconnected,
}

impl std::fmt::Display for SubscriptionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disconnected => write!(f, "subscription disconnected"),
        }
    }
}

impl std::error::Error for SubscriptionError {}

/// Internal subscriber state shared between the bus delivery path and the Subscription handle.
pub(crate) struct SubscriberSlot<T: Event> {
    pub buffer: Mutex<VecDeque<Arc<T>>>,
    pub capacity: usize,
    pub disconnected: AtomicBool,
    pub notify: std::sync::Condvar,
    /// Lock used with the condvar for blocking recv.
    pub notify_lock: Mutex<()>,
}

impl<T: Event> SubscriberSlot<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            buffer: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
            disconnected: AtomicBool::new(false),
            notify: std::sync::Condvar::new(),
            notify_lock: Mutex::new(()),
        }
    }
}

/// A filtered view of the bus. Receives matching events.
pub struct Subscription<T: Event> {
    pub(crate) slot: Arc<SubscriberSlot<T>>,
}

impl<T: Event> Subscription<T> {
    /// Blocking receive. Returns `Disconnected` if bus is closed.
    pub fn recv(&self) -> Result<Arc<T>, SubscriptionError> {
        loop {
            // Try non-blocking first
            {
                let mut buf = self.slot.buffer.lock().unwrap();
                if let Some(event) = buf.pop_front() {
                    return Ok(event);
                }
                if self.slot.disconnected.load(Ordering::Acquire) {
                    return Err(SubscriptionError::Disconnected);
                }
            }
            // Block until notified
            let guard = self.slot.notify_lock.lock().unwrap();
            // Re-check after acquiring the lock to avoid races
            {
                let buf = self.slot.buffer.lock().unwrap();
                if !buf.is_empty() {
                    continue;
                }
                if self.slot.disconnected.load(Ordering::Acquire) {
                    return Err(SubscriptionError::Disconnected);
                }
            }
            let _guard = self.slot.notify.wait(guard).unwrap();
        }
    }

    /// Non-blocking. `Ok(None)` = no event ready. `Err(Disconnected)` = bus closed.
    pub fn try_recv(&self) -> Result<Option<Arc<T>>, SubscriptionError> {
        let mut buf = self.slot.buffer.lock().unwrap();
        if let Some(event) = buf.pop_front() {
            return Ok(Some(event));
        }
        if self.slot.disconnected.load(Ordering::Acquire) {
            return Err(SubscriptionError::Disconnected);
        }
        Ok(None)
    }

    /// Drain all buffered events.
    pub fn drain(&self) -> Vec<Arc<T>> {
        let mut buf = self.slot.buffer.lock().unwrap();
        buf.drain(..).collect()
    }
}
