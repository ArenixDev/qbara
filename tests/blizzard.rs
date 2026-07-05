//! Blizzard integration tests.
//!
//! Blizzard = pool of arks. Tests QBaraPool with pre-warming, acquire/release,
//! isolation between arks, and max_idle eviction.

mod common;

use std::sync::Arc;
use std::time::Duration;

use qbara::{ExecutionModel, QBaraBuilder, QBaraPool};

use common::{inline_contract, HashMapPersistenceConfig, MockEncoderConfig, TestEvent};

#[test]
fn blizzard_pool_acquire_process_release() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("sensor.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            Ok(vec![TestEvent::new("result.stored", &event.data)])
        });

    let pool = QBaraPool::new(builder, 5, Duration::from_secs(60), true).expect("pool creation");

    assert_eq!(pool.available(), 5);

    // Acquire an ark
    let ark = pool.acquire().expect("acquire");
    assert_eq!(pool.available(), 4);

    // Process an event
    let result = ark
        .process(TestEvent::new("sensor.temp", "42.5"))
        .expect("process");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "42.5");

    // Release the ark
    pool.release(ark);

    // With replenish=true, a new ark is created to replace the released one
    assert_eq!(pool.available(), 5);
}

#[test]
fn blizzard_pool_isolation() {
    // Each ark in the pool has its own isolated memory. Storing data in one
    // should NOT be visible in another.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("store.*", |event, ctx| {
            ctx.store_indexed(&event.data, &[("name", &event.data)])?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            if let Some(hit) = ctx.lookup("name", &event.data)? {
                Ok(vec![TestEvent::new("result.found", &hit.id)])
            } else {
                Ok(vec![TestEvent::new("result.not_found", &event.data)])
            }
        });

    let pool = QBaraPool::new(builder, 3, Duration::from_secs(60), false).expect("pool creation");

    // Acquire ark 1, store data
    let ark1 = pool.acquire().expect("acquire 1");
    ark1.process(TestEvent::new("store.entity", "alice"))
        .expect("store in ark1");

    // Verify data is in ark1
    let result = ark1
        .process(TestEvent::new("query.find", "alice"))
        .expect("query ark1");
    assert_eq!(result.events[0].topic, "result.found");

    // Acquire ark 2, query same data (should NOT find it)
    let ark2 = pool.acquire().expect("acquire 2");
    let result = ark2
        .process(TestEvent::new("query.find", "alice"))
        .expect("query ark2");
    assert_eq!(
        result.events[0].topic, "result.not_found",
        "ark2 should be isolated from ark1"
    );

    // Clean up without releasing (no replenish)
    drop(ark1);
    drop(ark2);
}

#[test]
fn blizzard_pool_exhaustion() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    let pool = QBaraPool::new(builder, 2, Duration::from_secs(60), false).expect("pool creation");

    let _ark1 = pool.acquire().expect("acquire 1");
    let _ark2 = pool.acquire().expect("acquire 2");

    // Pool is now empty
    let result = pool.acquire();
    assert!(result.is_err(), "should fail when pool is exhausted");
}

#[test]
fn blizzard_pool_max_idle_eviction() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    // max_idle of 100ms
    let pool =
        QBaraPool::new(builder, 3, Duration::from_millis(100), false).expect("pool creation");

    assert_eq!(pool.available(), 3);

    // Wait for arks to become stale
    std::thread::sleep(Duration::from_millis(200));

    // On acquire, stale arks are pruned first
    let result = pool.acquire();
    assert!(
        result.is_err(),
        "all arks should have been evicted due to max_idle"
    );
    assert_eq!(pool.available(), 0);
}

#[test]
fn blizzard_pool_replenish() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    // replenish = true
    let pool = QBaraPool::new(builder, 2, Duration::from_secs(60), true).expect("pool creation");

    assert_eq!(pool.available(), 2);

    let ark = pool.acquire().expect("acquire");
    assert_eq!(pool.available(), 1);

    pool.release(ark);
    // After release with replenish, a new ark is built
    assert_eq!(pool.available(), 2);
}

#[test]
fn blizzard_pool_shutdown() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    let pool = QBaraPool::new(builder, 5, Duration::from_secs(60), false).expect("pool creation");

    assert_eq!(pool.available(), 5);

    pool.shutdown(Duration::from_secs(2));

    assert_eq!(pool.available(), 0);
}

#[test]
fn blizzard_concurrent_access() {
    // Multiple threads acquiring and releasing from the same pool.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let pool = Arc::new(
        QBaraPool::new(builder, 10, Duration::from_secs(60), true).expect("pool creation"),
    );

    let handles: Vec<_> = (0..5)
        .map(|i| {
            let pool = Arc::clone(&pool);
            std::thread::spawn(move || {
                let ark = pool.acquire().expect("acquire in thread");
                let result = ark
                    .process(TestEvent::new("sensor.reading", &i.to_string()))
                    .expect("process in thread");
                assert_eq!(result.events.len(), 1);
                pool.release(ark);
            })
        })
        .collect();

    for h in handles {
        h.join().expect("thread join");
    }

    // Pool should still have arks available
    assert!(pool.available() >= 5, "pool should be replenished");
}
