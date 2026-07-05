use std::sync::Arc;

use super::subscription::Subscription;
use crate::event::Event;

impl<T: Event> Subscription<T> {
    /// Convert this subscription into an async `Stream`.
    ///
    /// Each poll attempts a non-blocking `try_recv()`. When no event is
    /// available, the stream yields to the async runtime briefly before
    /// retrying. The stream terminates when the subscription is disconnected
    /// (bus closed).
    #[cfg(feature = "async")]
    pub fn into_stream(self) -> impl tokio_stream::Stream<Item = Arc<T>> {
        async_stream::stream! {
            loop {
                match self.try_recv() {
                    Ok(Some(event)) => yield event,
                    Ok(None) => {
                        // Brief yield to avoid busy-spinning
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    Err(_disconnected) => {
                        // Subscription disconnected; bus is closed
                        break;
                    }
                }
            }
        }
    }
}
