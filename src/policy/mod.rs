use crate::config::PolicyConfig;
use crate::error::SignalError;
use crate::event::Event;
use crate::signal::bus::Bus;
use crate::signal::Subscription;
use crate::types::PublishResult;

/// `PolicyBus` wraps a `Bus` with publish/subscribe access control.
///
/// Each publish and subscribe operation is gated by an identity check
/// defined in the `PolicyConfig`. If the check fails, the operation
/// is rejected without reaching the underlying bus.
pub struct PolicyBus<T: Event> {
    inner: Bus<T>,
    policy: PolicyConfig<T>,
}

impl<T: Event> PolicyBus<T> {
    /// Create a new `PolicyBus` wrapping the given bus with the given policy.
    pub fn new(bus: Bus<T>, policy: PolicyConfig<T>) -> Self {
        Self { inner: bus, policy }
    }

    /// Publish with identity check.
    ///
    /// The identity string is checked against the policy's `publish_check`
    /// closure together with the event. If the check returns false, the
    /// event is dropped without being delivered to subscribers.
    pub fn publish_as(&self, identity: &str, event: T) -> PublishResult {
        if !(self.policy.publish_check)(identity, &event) {
            return PublishResult::Dropped;
        }
        self.inner.publish(event)
    }

    /// Subscribe with identity check.
    ///
    /// The identity string and topic pattern are checked against the policy's
    /// `subscribe_check` closure. If the check returns false, an error is
    /// returned and no subscription is created.
    pub fn subscribe_as<F>(
        &self,
        identity: &str,
        pattern: &str,
        filter: F,
    ) -> Result<Subscription<T>, SignalError>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        if !(self.policy.subscribe_check)(identity, pattern) {
            return Err(SignalError::BackpressureDropped {
                topic: format!("policy rejected subscribe for '{identity}' on '{pattern}'"),
            });
        }
        Ok(self.inner.subscribe(filter))
    }

    /// Subscribe to a consumer group with identity check.
    ///
    /// The identity string and topic pattern are checked against the policy's
    /// `subscribe_check` closure. If the check returns false, an error is
    /// returned and no subscription is created. On success, the subscription
    /// joins the named consumer group on the underlying bus.
    pub fn subscribe_group_as<F>(
        &self,
        identity: &str,
        group: &str,
        pattern: &str,
        filter: F,
    ) -> Result<Subscription<T>, SignalError>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        if !(self.policy.subscribe_check)(identity, pattern) {
            return Err(SignalError::BackpressureDropped {
                topic: format!("policy rejected subscribe for '{identity}' on '{pattern}'"),
            });
        }
        Ok(self.inner.subscribe_group(group, filter))
    }

    /// Publish as anonymous.
    ///
    /// Convenience method that uses the identity string "anonymous".
    pub fn publish(&self, event: T) -> PublishResult {
        self.publish_as("anonymous", event)
    }
}
