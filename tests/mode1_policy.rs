//! Mode 1 Positive Verification: Policy authorization tests.
//!
//! These tests verify that PolicyBus correctly gates publish and subscribe
//! operations based on identity checks defined in PolicyConfig.

mod common;

use std::sync::Arc;

use qbara::config::PolicyConfig;
use qbara::policy::PolicyBus;
use qbara::signal::bus::Bus;
use qbara::PublishResult;

use common::TestEvent;

// ── 100. publish_check_allows_authorized_rejects_unauthorized ──

#[test]
fn publish_check_allows_authorized_rejects_unauthorized() {
    let bus = Bus::<TestEvent>::new();

    let policy = PolicyConfig {
        publish_check: Arc::new(|identity: &str, _event: &TestEvent| identity == "admin"),
        subscribe_check: Arc::new(|_identity: &str, _pattern: &str| true),
    };

    let policy_bus = PolicyBus::new(bus, policy);

    let sub = policy_bus
        .subscribe_as("admin", "*", |_| true)
        .expect("admin subscribe should succeed");

    // Admin can publish.
    let result = policy_bus.publish_as("admin", TestEvent::new("a.b", "allowed"));
    assert!(
        matches!(result, PublishResult::Enqueued),
        "admin publish should be Enqueued, got {result:?}"
    );

    // Guest cannot publish.
    let result = policy_bus.publish_as("guest", TestEvent::new("a.b", "denied"));
    assert!(
        matches!(result, PublishResult::Dropped),
        "guest publish should be Dropped, got {result:?}"
    );

    // Only the admin's event should reach the subscriber.
    let events = sub.drain();
    assert_eq!(
        events.len(),
        1,
        "only the authorized event should be delivered"
    );
    assert_eq!(events[0].data, "allowed");
}

// ── 101. subscribe_check_allows_authorized_topic ───────────────

#[test]
fn subscribe_check_allows_authorized_topic() {
    let bus = Bus::<TestEvent>::new();

    let policy = PolicyConfig {
        publish_check: Arc::new(|_identity: &str, _event: &TestEvent| true),
        subscribe_check: Arc::new(|identity: &str, _pattern: &str| identity == "reader"),
    };

    let policy_bus = PolicyBus::new(bus, policy);

    // Authorized identity succeeds.
    let sub = policy_bus.subscribe_as("reader", "a.*", |_| true);
    assert!(sub.is_ok(), "authorized subscribe should succeed");

    // Publish an event and confirm delivery.
    let _ = policy_bus.publish_as("writer", TestEvent::new("a.b", "payload"));

    let events = sub.unwrap().drain();
    assert_eq!(events.len(), 1, "subscriber should receive the event");
    assert_eq!(events[0].data, "payload");
}

// ── 102. subscribe_check_rejects_unauthorized ──────────────────

#[test]
fn subscribe_check_rejects_unauthorized() {
    let bus = Bus::<TestEvent>::new();

    let policy = PolicyConfig {
        publish_check: Arc::new(|_identity: &str, _event: &TestEvent| true),
        subscribe_check: Arc::new(|identity: &str, _pattern: &str| identity == "reader"),
    };

    let policy_bus = PolicyBus::new(bus, policy);

    // Unauthorized identity is rejected.
    let result = policy_bus.subscribe_as("intruder", "a.*", |_| true);
    assert!(
        result.is_err(),
        "unauthorized subscribe should return an error"
    );

    let err = match result {
        Err(e) => e,
        Ok(_) => panic!("expected error but got Ok"),
    };
    let msg = format!("{err}");
    assert!(
        msg.contains("policy rejected subscribe"),
        "error message should indicate policy rejection, got: {msg}"
    );
}

// ── 103. subscriber_group_with_id_respects_policy ──────────────

#[test]
fn subscriber_group_with_id_respects_policy() {
    let bus = Bus::<TestEvent>::new();

    let policy = PolicyConfig {
        publish_check: Arc::new(|_identity: &str, _event: &TestEvent| true),
        subscribe_check: Arc::new(|identity: &str, _pattern: &str| identity == "worker"),
    };

    let policy_bus = PolicyBus::new(bus, policy);

    // Authorized group subscribe succeeds.
    let sub = policy_bus.subscribe_group_as("worker", "pool", "a.*", |_| true);
    assert!(sub.is_ok(), "authorized group subscribe should succeed");

    // Unauthorized group subscribe is rejected.
    let denied = policy_bus.subscribe_group_as("intruder", "pool", "a.*", |_| true);
    assert!(
        denied.is_err(),
        "unauthorized group subscribe should return an error"
    );

    // Publish and confirm the authorized member receives.
    let _ = policy_bus.publish_as("sender", TestEvent::new("a.b", "group-data"));

    let events = sub.unwrap().drain();
    assert_eq!(events.len(), 1, "group member should receive the event");
    assert_eq!(events[0].data, "group-data");
}

// ── 104. no_policy_allows_everything ───────────────────────────

#[test]
fn no_policy_allows_everything() {
    let bus = Bus::<TestEvent>::new();

    // Permissive policy: all operations allowed.
    let policy = PolicyConfig {
        publish_check: Arc::new(|_identity: &str, _event: &TestEvent| true),
        subscribe_check: Arc::new(|_identity: &str, _pattern: &str| true),
    };

    let policy_bus = PolicyBus::new(bus, policy);

    // Any identity can subscribe.
    let sub = policy_bus
        .subscribe_as("anyone", "*", |_| true)
        .expect("permissive subscribe should succeed");

    // Any identity can publish.
    let result = policy_bus.publish_as("anyone", TestEvent::new("x.y", "open"));
    assert!(
        matches!(result, PublishResult::Enqueued),
        "permissive publish should be Enqueued"
    );

    // Anonymous publish also works.
    let result = policy_bus.publish(TestEvent::new("x.y", "anon"));
    assert!(
        matches!(result, PublishResult::Enqueued),
        "anonymous publish should be Enqueued"
    );

    let events = sub.drain();
    assert_eq!(events.len(), 2, "all events should be delivered");
    assert_eq!(events[0].data, "open");
    assert_eq!(events[1].data, "anon");
}
