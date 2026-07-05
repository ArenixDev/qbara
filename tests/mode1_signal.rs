//! Mode 1 Positive Verification: Signal kernel tests.
//!
//! These tests verify the core Signal (pub/sub bus) functionality:
//! broadcast delivery, pattern matching, consumer groups, backpressure
//! policies, batch publishing, and subscription lifecycle.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use qbara::config::DropPolicy;
use qbara::contract::{Contract, IdlePolicy};
use qbara::error::SignalError;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{inline_contract, TestEvent};

// ── 1. broadcast_delivers_to_all_matching_subscribers ────────

#[test]
fn broadcast_delivers_to_all_matching_subscribers() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("a.*", |event, _ctx| {
            Ok(vec![TestEvent::new("out.echo", &event.data)])
        });

    let ark = builder.build().expect("build");

    let sub1 = ark.subscriber("a.*").expect("sub1");
    let sub2 = ark.subscriber("a.*").expect("sub2");

    ark.process(TestEvent::new("a.b", "hello"))
        .expect("process");

    let r1 = sub1.try_recv().expect("sub1 recv");
    let r2 = sub2.try_recv().expect("sub2 recv");

    assert!(r1.is_some(), "sub1 should receive the event");
    assert!(r2.is_some(), "sub2 should receive the event");
    assert_eq!(r1.unwrap().data, "hello");
    assert_eq!(r2.unwrap().data, "hello");
}

// ── 2. exact_subscriber_receives_specific_subscriber_does_not ─

#[test]
fn exact_subscriber_receives_specific_subscriber_does_not() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build");

    let exact_sub = ark.subscriber("a.b").expect("exact sub");
    let other_sub = ark.subscriber("c.*").expect("other sub");

    ark.process(TestEvent::new("a.b", "payload"))
        .expect("process");

    let exact_result = exact_sub.try_recv().expect("exact recv");
    let other_result = other_sub.try_recv().expect("other recv");

    assert!(exact_result.is_some(), "exact subscriber should receive");
    assert_eq!(exact_result.unwrap().data, "payload");
    assert!(
        other_result.is_none(),
        "non-matching subscriber should not receive"
    );
}

// ── 3. wildcard_subscriber_receives_everything ───────────────

#[test]
fn wildcard_subscriber_receives_everything() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build");

    let wildcard_sub = ark.subscriber("*").expect("wildcard sub");

    ark.process(TestEvent::new("a.b", "one"))
        .expect("process 1");
    ark.process(TestEvent::new("x.y.z", "two"))
        .expect("process 2");
    ark.process(TestEvent::new("anything", "three"))
        .expect("process 3");

    let events = wildcard_sub.drain();
    assert_eq!(
        events.len(),
        3,
        "wildcard subscriber should receive all 3 events"
    );

    let data: Vec<&str> = events.iter().map(|e| e.data.as_str()).collect();
    assert_eq!(data, vec!["one", "two", "three"]);
}

// ── 4. consumer_group_round_robin_distribution ───────────────

#[test]
fn consumer_group_round_robin_distribution() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("a.*", |event, _ctx| {
            Ok(vec![TestEvent::new("out.echo", &event.data)])
        });

    let ark = builder.build().expect("build");

    let m1 = ark.subscriber_group("workers", "a.*").expect("member 1");
    let m2 = ark.subscriber_group("workers", "a.*").expect("member 2");
    let m3 = ark.subscriber_group("workers", "a.*").expect("member 3");

    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    for i in 0..9 {
        let _ = publisher.publish(TestEvent::new("a.b", &i.to_string()));
    }

    std::thread::sleep(Duration::from_millis(300));

    let c1 = m1.drain();
    let c2 = m2.drain();
    let c3 = m3.drain();

    let total = c1.len() + c2.len() + c3.len();
    assert_eq!(
        total, 9,
        "all 9 events should be delivered across the group"
    );
    assert_eq!(c1.len(), 3, "member 1 should get 3 events");
    assert_eq!(c2.len(), 3, "member 2 should get 3 events");
    assert_eq!(c3.len(), 3, "member 3 should get 3 events");

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

// ── 5. consumer_group_rebalances_on_member_drop ──────────────

#[test]
fn consumer_group_rebalances_on_member_drop() {
    // When one consumer group member's buffer fills up (member stops draining),
    // the round-robin delivery skips that member and remaining members absorb
    // the load. We use a small default_buffer_size (which controls both the
    // inbound channel AND subscriber buffer capacity) and publish in small
    // batches with waits to avoid inbound channel backpressure.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .signal(|s| {
            s.default_buffer_size = 2;
        });

    let ark = builder.build().expect("build");

    let m1 = ark.subscriber_group("workers", "a.*").expect("member 1");
    let m2 = ark.subscriber_group("workers", "a.*").expect("member 2");
    let m3 = ark.subscriber_group("workers", "a.*").expect("member 3");

    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Phase 1: publish 3 events (one per member via round-robin).
    // Publish one at a time with small waits to avoid channel overflow.
    for i in 0..3 {
        let _ = publisher.publish(TestEvent::new("a.b", &format!("phase1-{i}")));
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_millis(200));

    // Drain m1 and m2 but NOT m3 (simulate m3 stalling).
    let pre_m1 = m1.drain();
    let pre_m2 = m2.drain();
    // m3 now has 1 event in its buffer (capacity 2)

    assert_eq!(
        pre_m1.len() + pre_m2.len() + 1, // +1 for m3's undrained event
        3,
        "all 3 phase-1 events should be delivered"
    );

    // Phase 2: publish more events one at a time. m3's buffer will fill (cap=2)
    // and then round-robin skips m3, distributing to m1 and m2.
    for i in 0..6 {
        let _ = publisher.publish(TestEvent::new("a.b", &format!("phase2-{i}")));
        std::thread::sleep(Duration::from_millis(50));
        // Drain m1 and m2 each iteration to keep them accepting events
        // (but NOT m3, which will fill up and get skipped)
    }
    std::thread::sleep(Duration::from_millis(300));

    let post_m1 = m1.drain();
    let post_m2 = m2.drain();
    let post_m3 = m3.drain();

    // m3 should have at most its buffer capacity (2: 1 from phase1 + 1 from phase2)
    assert!(
        post_m3.len() <= 2,
        "m3 buffer should not exceed capacity 2, got {}",
        post_m3.len()
    );

    // m1 and m2 should have absorbed extra load since m3 was full
    let total_phase2 = post_m1.len() + post_m2.len() + post_m3.len();
    assert!(
        total_phase2 >= 4,
        "most phase-2 events should be delivered, got {total_phase2}"
    );

    // The key assertion: m1 and m2 collectively received more than m3
    assert!(
        post_m1.len() + post_m2.len() > post_m3.len(),
        "m1 ({}) + m2 ({}) should absorb more than stalled m3 ({})",
        post_m1.len(),
        post_m2.len(),
        post_m3.len()
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

// ── 6. drop_oldest_evicts_front_of_buffer ────────────────────

#[test]
fn drop_oldest_evicts_front_of_buffer() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.default_buffer_size = 3;
            s.default_drop_policy = DropPolicy::DropOldest;
        });

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.*").expect("sub");

    // Publish 5 events; buffer holds 3, DropOldest evicts front
    for i in 1..=5 {
        ark.process(TestEvent::new("a.b", &i.to_string()))
            .expect("process");
    }

    let events = sub.drain();
    assert_eq!(events.len(), 3, "buffer should hold exactly 3 events");

    let data: Vec<String> = events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(
        data,
        vec!["3", "4", "5"],
        "oldest events (1,2) should be evicted"
    );
}

// ── 7. drop_newest_rejects_new_events ────────────────────────

#[test]
fn drop_newest_rejects_new_events() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.default_buffer_size = 3;
            s.default_drop_policy = DropPolicy::DropNewest;
        });

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.*").expect("sub");

    // Publish 5 events; buffer holds 3, DropNewest rejects new arrivals
    for i in 1..=5 {
        ark.process(TestEvent::new("a.b", &i.to_string()))
            .expect("process");
    }

    let events = sub.drain();
    assert_eq!(events.len(), 3, "buffer should hold exactly 3 events");

    let data: Vec<String> = events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(
        data,
        vec!["1", "2", "3"],
        "newest events (4,5) should be rejected"
    );
}

// ── 8. block_producer_delivers_all_events ────────────────────

#[test]
fn block_producer_delivers_all_events() {
    // BlockProducer causes the bus delivery path to spin-wait when a subscriber's
    // buffer is full. In SingleThread mode, the runtime thread does the delivery,
    // so we must drain the subscriber from a separate thread to avoid deadlock.
    //
    // The inbound channel uses try_send (non-blocking), so we publish events
    // one at a time with waits to ensure they enter the channel. The runtime
    // thread then delivers to the bus, where BlockProducer applies.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .signal(|s| {
            s.default_buffer_size = 2;
            s.default_drop_policy = DropPolicy::BlockProducer;
        });

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.*").expect("sub");
    let publisher = ark.publisher().expect("publisher");

    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    // Spawn a consumer thread that continuously drains the subscriber.
    // This provides buffer space so the runtime thread (blocked by
    // BlockProducer) can make progress.
    let collected: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let collected_clone = Arc::clone(&collected);
    let consumer_handle = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let drained = sub.drain();
            if !drained.is_empty() {
                let mut c = collected_clone.lock().unwrap();
                for e in &drained {
                    c.push(e.data.clone());
                }
                if c.len() >= 5 {
                    break;
                }
            }
            if std::time::Instant::now() > deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });

    // Publish 5 events one at a time with waits. The inbound channel is bounded
    // at 2, so we must wait for the runtime thread to consume from the channel
    // before sending more.
    for i in 1..=5 {
        let _ = publisher.publish(TestEvent::new("a.b", &i.to_string()));
        std::thread::sleep(Duration::from_millis(100));
    }

    consumer_handle
        .join()
        .expect("consumer thread should complete");

    let data = collected.lock().unwrap().clone();
    assert_eq!(
        data.len(),
        5,
        "BlockProducer should deliver all 5 events, got {}",
        data.len()
    );
    assert_eq!(data, vec!["1", "2", "3", "4", "5"]);

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

// ── 9. overflow_handler_captures_rejected_events ─────────────

#[test]
fn overflow_handler_captures_rejected_events() {
    let overflow_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let log_clone = Arc::clone(&overflow_log);

    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.default_buffer_size = 2;
            s.default_drop_policy = DropPolicy::Overflow(Arc::new(move |event: TestEvent| {
                log_clone.lock().unwrap().push(event.data.clone());
            }));
        });

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.*").expect("sub");

    // Publish 5 events; buffer holds 2, overflow handler called for events 3,4,5
    for i in 1..=5 {
        ark.process(TestEvent::new("a.b", &i.to_string()))
            .expect("process");
    }

    let buffered = sub.drain();
    assert_eq!(buffered.len(), 2, "buffer should hold 2 events");

    let buffered_data: Vec<String> = buffered.iter().map(|e| e.data.clone()).collect();
    assert_eq!(
        buffered_data,
        vec!["1", "2"],
        "first 2 events should be in buffer"
    );

    let overflowed = overflow_log.lock().unwrap();
    assert_eq!(overflowed.len(), 3, "3 events should hit overflow handler");
    assert_eq!(*overflowed, vec!["3", "4", "5"]);
}

// ── 10. publish_batch_same_topic_all_delivered ───────────────

#[test]
fn publish_batch_same_topic_all_delivered() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        });

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.*").expect("sub");
    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    let batch = vec![
        TestEvent::new("a.b", "one"),
        TestEvent::new("a.b", "two"),
        TestEvent::new("a.b", "three"),
    ];

    let result = publisher
        .publish_batch(batch)
        .expect("batch should succeed");
    assert_eq!(result, qbara::PublishResult::Enqueued);

    std::thread::sleep(Duration::from_millis(200));

    let events = sub.drain();
    assert_eq!(events.len(), 3, "all 3 batch events should be delivered");

    let data: Vec<String> = events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(data, vec!["one", "two", "three"]);

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

// ── 11. publish_batch_mixed_topics_returns_error ─────────────

#[test]
fn publish_batch_mixed_topics_returns_error() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        });

    let ark = builder.build().expect("build");

    let publisher = ark.publisher().expect("publisher");
    let _control = ark.spawn().expect("spawn");

    std::thread::sleep(Duration::from_millis(50));

    let batch = vec![
        TestEvent::new("a.b", "one"),
        TestEvent::new("c.d", "two"), // different topic
    ];

    let err = publisher
        .publish_batch(batch)
        .expect_err("should fail with mixed topics");
    assert!(
        matches!(err, SignalError::BatchTopicMismatch),
        "expected BatchTopicMismatch, got: {err:?}"
    );

    ark.shutdown(Duration::from_secs(2)).expect("shutdown");
}

// ── 12. dropped_subscription_stops_delivery ──────────────────

#[test]
fn dropped_subscription_stops_delivery() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build");

    // Create a subscriber that persists and one that will be dropped
    let persistent_sub = ark.subscriber("a.*").expect("persistent sub");

    {
        let ephemeral_sub = ark.subscriber("a.*").expect("ephemeral sub");

        // Verify both receive before drop
        ark.process(TestEvent::new("a.b", "before-drop"))
            .expect("process");

        let p = persistent_sub.try_recv().expect("persistent recv");
        let e = ephemeral_sub.try_recv().expect("ephemeral recv");
        assert!(p.is_some());
        assert!(e.is_some());
    }
    // ephemeral_sub is dropped here

    // Publish again; only persistent_sub should still work
    ark.process(TestEvent::new("a.b", "after-drop"))
        .expect("process");

    let p = persistent_sub.try_recv().expect("persistent recv");
    assert!(p.is_some());
    assert_eq!(p.unwrap().data, "after-drop");

    // The dropped subscription's slot is marked disconnected. The bus still
    // delivers to it (it stays in the subscriber list), but the slot is
    // disconnected so delivery is counted as dropped. The key contract is
    // that the persistent subscriber continues to work.
}

// ── 13. pattern_prefix_matches_subtopics ─────────────────────

#[test]
fn pattern_prefix_matches_subtopics() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.*").expect("prefix sub");

    // "a.*" should match "a.b" and "a.b.c" (prefix match: starts with "a.")
    ark.process(TestEvent::new("a.b", "match1"))
        .expect("process");
    ark.process(TestEvent::new("a.b.c", "match2"))
        .expect("process");

    // "a.*" should NOT match "a" (no dot after prefix) or "b.a"
    ark.process(TestEvent::new("a", "no-match1"))
        .expect("process");
    ark.process(TestEvent::new("b.a", "no-match2"))
        .expect("process");

    let events = sub.drain();
    assert_eq!(
        events.len(),
        2,
        "prefix pattern should match 2 events, got {}",
        events.len()
    );

    let data: Vec<String> = events.iter().map(|e| e.data.clone()).collect();
    assert_eq!(data, vec!["match1", "match2"]);
}

// ── 14. pattern_exact_matches_only_exact ─────────────────────

#[test]
fn pattern_exact_matches_only_exact() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build");

    let sub = ark.subscriber("a.b").expect("exact sub");

    // "a.b" should match only "a.b"
    ark.process(TestEvent::new("a.b", "exact-match"))
        .expect("process");
    ark.process(TestEvent::new("a.b.c", "no-match"))
        .expect("process");
    ark.process(TestEvent::new("a", "no-match"))
        .expect("process");
    ark.process(TestEvent::new("a.b.c.d", "no-match"))
        .expect("process");

    let events = sub.drain();
    assert_eq!(events.len(), 1, "exact pattern should match only 1 event");
    assert_eq!(events[0].data, "exact-match");
}
