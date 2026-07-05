//! Mode 1 Positive Verification: Pool operations tests.
//!
//! These tests verify that QBaraPool correctly pre-warms arks, hands them
//! out via acquire(), reports exhaustion, and replenishes on release().

mod common;

use std::time::Duration;

use qbara::{ExecutionModel, QBaraBuilder, QBaraPool};

use common::{inline_contract, TestEvent};

/// Helper: build a QBaraBuilder suitable for pooling (Inline + AlwaysHot).
fn pool_builder() -> QBaraBuilder<TestEvent> {
    let mut b = QBaraBuilder::<TestEvent>::new();
    b.execution(ExecutionModel::Inline)
        .contract(inline_contract());
    b
}

// ── 105. pool_prewarms_count_arks ──────────────────────────────

#[test]
fn pool_prewarms_count_arks() {
    let builder = pool_builder();
    let pool = QBaraPool::new(builder, 5, Duration::from_secs(60), false)
        .expect("pool creation should succeed");

    assert_eq!(
        pool.available(),
        5,
        "pool should contain exactly 5 pre-warmed arks"
    );
}

// ── 106. pool_acquire_returns_ark_size_decreases ───────────────

#[test]
fn pool_acquire_returns_ark_size_decreases() {
    let builder = pool_builder();
    let pool = QBaraPool::new(builder, 3, Duration::from_secs(60), false)
        .expect("pool creation should succeed");

    assert_eq!(pool.available(), 3);

    let ark = pool.acquire().expect("acquire should return an ark");
    assert_eq!(pool.available(), 2, "pool should shrink by 1 after acquire");

    // Verify the acquired ark is functional by processing an event.
    let result = ark.process(TestEvent::new("a.b", "pooled"));
    assert!(result.is_ok(), "acquired ark should be functional");
}

// ── 107. pool_acquire_empty_returns_error ──────────────────────

#[test]
fn pool_acquire_empty_returns_error() {
    let builder = pool_builder();
    let pool = QBaraPool::new(builder, 1, Duration::from_secs(60), false)
        .expect("pool creation should succeed");

    // Drain the pool.
    let _ark = pool.acquire().expect("first acquire should succeed");

    // Second acquire on empty pool should fail.
    let result = pool.acquire();
    assert!(
        result.is_err(),
        "acquire on exhausted pool should return an error"
    );

    let err = match result {
        Err(e) => e,
        Ok(_) => panic!("expected error but got Ok"),
    };
    assert!(
        matches!(err, qbara::LifecycleError::PoolExhausted),
        "error should be PoolExhausted, got: {err:?}"
    );
}

// ── 108. pool_release_replenishes ──────────────────────────────

#[test]
fn pool_release_replenishes() {
    let builder = pool_builder();
    let pool = QBaraPool::new(builder, 2, Duration::from_secs(60), true)
        .expect("pool creation should succeed with replenish=true");

    assert_eq!(pool.available(), 2);

    let ark = pool.acquire().expect("acquire should succeed");
    assert_eq!(pool.available(), 1, "pool should have 1 after acquire");

    // Release the ark back; replenish creates a fresh replacement.
    pool.release(ark);
    assert_eq!(
        pool.available(),
        2,
        "pool should replenish to 2 after release"
    );

    // Verify the replenished ark is functional.
    let fresh_ark = pool
        .acquire()
        .expect("acquire after replenish should succeed");
    let result = fresh_ark.process(TestEvent::new("a.b", "replenished"));
    assert!(result.is_ok(), "replenished ark should be functional");
}
