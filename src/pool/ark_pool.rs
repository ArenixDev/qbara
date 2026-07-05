use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::builder::{QBara, QBaraBuilder};
use crate::error::LifecycleError;
use crate::event::Event;

/// A pool of pre-warmed `QBara` arks. Thread-safe.
///
/// Arks are created eagerly on pool construction and handed out via `acquire()`.
/// Stale arks (older than `max_idle`) are pruned on each acquire call.
/// When `replenish` is true, releasing an ark triggers creation of a fresh
/// replacement so the pool stays populated.
pub struct QBaraPool<T: Event> {
    builder: QBaraBuilder<T>,
    arks: Mutex<Vec<(QBara<T>, Instant)>>,
    max_idle: Duration,
    replenish: bool,
}

impl<T: Event> QBaraPool<T> {
    /// Create a pool with `count` pre-warmed arks.
    ///
    /// Each ark is built from a clone of the provided builder. If any build
    /// fails, the entire pool creation fails.
    pub fn new(
        builder: QBaraBuilder<T>,
        count: usize,
        max_idle: Duration,
        replenish: bool,
    ) -> Result<Self, LifecycleError> {
        let mut arks = Vec::with_capacity(count);
        for _ in 0..count {
            let mut b = builder.clone();
            let ark = b.build().map_err(LifecycleError::Build)?;
            arks.push((ark, Instant::now()));
        }
        Ok(Self {
            builder,
            arks: Mutex::new(arks),
            max_idle,
            replenish,
        })
    }

    /// Acquire a pre-warmed ark from the pool.
    ///
    /// Stale arks (older than `max_idle`) are pruned before selection.
    /// Returns `LifecycleError::PoolExhausted` immediately if no arks are
    /// available. This method never blocks.
    pub fn acquire(&self) -> Result<QBara<T>, LifecycleError> {
        let mut arks = self.arks.lock().unwrap();
        // Remove stale arks
        let max_idle = self.max_idle;
        arks.retain(|(_, created)| created.elapsed() < max_idle);

        match arks.pop() {
            Some((ark, _)) => Ok(ark),
            None => Err(LifecycleError::PoolExhausted),
        }
    }

    /// Release an ark back to the pool.
    ///
    /// The released ark is dropped. If `replenish` is enabled, a fresh ark
    /// is built from the builder and added to the pool. Build failures during
    /// replenishment are silently absorbed.
    pub fn release(&self, ark: QBara<T>) {
        drop(ark);
        if self.replenish {
            let mut b = self.builder.clone();
            if let Ok(new_ark) = b.build() {
                let mut arks = self.arks.lock().unwrap();
                arks.push((new_ark, Instant::now()));
            }
        }
    }

    /// Shutdown all arks in the pool.
    ///
    /// Each ark receives a graceful shutdown with the given timeout.
    /// Shutdown failures are silently absorbed.
    pub fn shutdown(&self, timeout: Duration) {
        let mut arks = self.arks.lock().unwrap();
        for (ark, _) in arks.drain(..) {
            let _ = ark.shutdown(timeout);
        }
    }

    /// Get the number of available arks in the pool.
    pub fn available(&self) -> usize {
        self.arks.lock().unwrap().len()
    }
}
