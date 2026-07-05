use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use crate::event::Event;

/// Pre-allocated buffer pool for high-throughput bus operations.
///
/// Provides reusable `VecDeque` buffers to avoid allocation churn during
/// event delivery. Each buffer is cleared before being returned to the pool.
pub(crate) struct BusPool<T: Event> {
    buffers: Mutex<Vec<VecDeque<Arc<T>>>>,
    buffer_capacity: usize,
}

impl<T: Event> BusPool<T> {
    /// Create a new pool with `pool_size` pre-allocated buffers, each with
    /// the given capacity.
    pub fn new(pool_size: usize, buffer_capacity: usize) -> Self {
        let mut buffers = Vec::with_capacity(pool_size);
        for _ in 0..pool_size {
            buffers.push(VecDeque::with_capacity(buffer_capacity));
        }
        Self {
            buffers: Mutex::new(buffers),
            buffer_capacity,
        }
    }

    /// Acquire a buffer from the pool. Returns a new one if pool is empty.
    pub fn acquire(&self) -> VecDeque<Arc<T>> {
        self.buffers
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| VecDeque::with_capacity(self.buffer_capacity))
    }

    /// Return a buffer to the pool after clearing it.
    pub fn release(&self, mut buf: VecDeque<Arc<T>>) {
        buf.clear();
        self.buffers.lock().unwrap().push(buf);
    }
}
