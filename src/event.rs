/// User-defined event type. Requires `Clone + Send + Sync + 'static`.
/// Sync is needed because `Arc<T>` is shared across worker threads.
/// The `topic()` method enables routing; `priority()` enables ordering.
pub trait Event: Clone + Send + Sync + 'static {
    /// Topic name for routing, metrics, debugging.
    fn topic(&self) -> &'static str;

    /// Priority metadata. Advisory: the bus delivers in FIFO order regardless
    /// of priority. Deployers can use Priority in Processor logic, subscriber
    /// filters, telemetry, or bridge routing decisions.
    fn priority(&self) -> Priority {
        Priority::Normal
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Priority {
    Low,
    Normal,
    High,
    Critical,
}
