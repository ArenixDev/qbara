//! Mode 1 Positive Verification: Lifecycle state transitions.
//! Tests 74-81 from test plan.

mod common;

use std::time::Duration;

use qbara::contract::{Contract, IdlePolicy, Ttl, TtlMode};
use qbara::types::LifecycleState;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{inline_contract, TestEvent};

// ── Test 74: Ready → Active on first process ──

#[test]
fn ready_to_active_on_first_process() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", &event.data)])
        });

    let ark = builder.build().unwrap();

    // Before any processing, the ark is in Ready state.
    let handle = ark.control_handle();
    assert_eq!(handle.state(), LifecycleState::Ready);

    // process() transitions Ready -> Active -> Ready (synchronous round-trip).
    let result = ark.process(TestEvent::new("sensor.temp", "42.5")).unwrap();
    assert_eq!(result.events.len(), 1);

    // After process() completes, Inline mode returns to Ready.
    assert_eq!(handle.state(), LifecycleState::Ready);
}

// ── Test 75: Active → Warm on idle with WarmAfter policy ──

#[test]
fn active_to_warm_on_idle() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::WarmAfter(Duration::from_millis(200)),
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let control = ark.spawn().unwrap();

    // Wait for the runtime thread to be up
    control.wait_ready(Duration::from_secs(2)).unwrap();

    // No events sent. Wait for idle policy to trigger (200ms threshold + margin).
    std::thread::sleep(Duration::from_millis(500));

    assert_eq!(
        control.state(),
        LifecycleState::Warm,
        "idle ark should transition to Warm after WarmAfter threshold"
    );

    control.kill();
}

// ── Test 76: Warm → Active on wake ──

#[test]
fn warm_to_active_on_wake() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::WarmAfter(Duration::from_millis(200)),
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let publisher = ark.publisher().unwrap();
    let control = ark.spawn().unwrap();

    control.wait_ready(Duration::from_secs(2)).unwrap();

    // Wait for idle to trigger Warm
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(control.state(), LifecycleState::Warm);

    // Wake the ark via ControlHandle, then publish an event
    control.wake();
    let _ = publisher.publish(TestEvent::new("sensor.temp", "99.0"));
    std::thread::sleep(Duration::from_millis(100));

    assert_eq!(
        control.state(),
        LifecycleState::Active,
        "wake() should return ark from Warm to Active"
    );

    control.kill();
}

// ── Test 77: Active → Paged on idle with PageAfter policy ──

#[test]
fn active_to_paged_on_idle() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::PageAfter(Duration::from_millis(200)),
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let control = ark.spawn().unwrap();

    control.wait_ready(Duration::from_secs(2)).unwrap();

    // No events sent. Wait for idle policy to trigger (200ms threshold + margin).
    std::thread::sleep(Duration::from_millis(500));

    assert_eq!(
        control.state(),
        LifecycleState::Paged,
        "idle ark should transition to Paged after PageAfter threshold"
    );

    control.kill();
}

// ── Test 78: TTL hard deadline kills ark ──

#[test]
fn ttl_hard_deadline_kills_ark() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            ttl: Ttl::Duration {
                limit: Duration::from_millis(500),
                mode: TtlMode::HardDeadline,
            },
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let control = ark.spawn().unwrap();

    control.wait_ready(Duration::from_secs(2)).unwrap();

    // HardDeadline triggers shutdown at 90% of limit (450ms). Wait generously.
    std::thread::sleep(Duration::from_secs(2));

    assert!(
        !control.is_alive(),
        "ark should be dead after TTL hard deadline (state: {:?})",
        control.state()
    );
}

// ── Test 79: TTL soft deadline kills ark ──

#[test]
fn ttl_soft_deadline_kills_ark() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            ttl: Ttl::Duration {
                limit: Duration::from_millis(500),
                mode: TtlMode::SoftDeadline,
            },
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let control = ark.spawn().unwrap();

    control.wait_ready(Duration::from_secs(2)).unwrap();

    // SoftDeadline triggers at the full limit (500ms). Wait generously.
    std::thread::sleep(Duration::from_secs(2));

    assert!(
        !control.is_alive(),
        "ark should be dead after TTL soft deadline (state: {:?})",
        control.state()
    );
}

// ── Test 80: ControlHandle is_alive, state, kill ──

#[test]
fn control_handle_is_alive_state_kill() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::SingleThread)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("sensor.*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().unwrap();
    let control = ark.spawn().unwrap();

    control.wait_ready(Duration::from_secs(2)).unwrap();

    assert!(control.is_alive(), "freshly spawned ark should be alive");
    let state = control.state();
    assert!(
        state == LifecycleState::Ready || state == LifecycleState::Active,
        "freshly spawned ark should be Ready or Active, got {:?}",
        state
    );

    control.kill();

    // Give the runtime thread a moment to observe the kill flag and exit.
    std::thread::sleep(Duration::from_millis(300));

    assert!(
        !control.is_alive(),
        "killed ark should not be alive (state: {:?})",
        control.state()
    );

    let final_state = control.state();
    assert!(
        final_state == LifecycleState::ShuttingDown || final_state == LifecycleState::Dead,
        "killed ark should be ShuttingDown or Dead, got {:?}",
        final_state
    );
}

// ── Test 81: Drop joins all background threads ──

#[test]
fn drop_joins_all_background_threads() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let completed = Arc::new(AtomicBool::new(false));
    let completed_clone = Arc::clone(&completed);

    let handle = std::thread::spawn(move || {
        let mut builder = QBaraBuilder::<TestEvent>::new();
        builder
            .execution(ExecutionModel::SingleThread)
            .contract(Contract {
                idle_policy: IdlePolicy::AlwaysHot,
                ..Contract::defaults()
            })
            .processor("sensor.*", |_event, _ctx| Ok(vec![]));

        let ark = builder.build().unwrap();
        let _control = ark.spawn().unwrap();

        // The ark is dropped here at end of scope. Drop impl should join
        // all background threads without hanging.
        drop(ark);

        completed_clone.store(true, Ordering::SeqCst);
    });

    // Join with a generous timeout. If drop hangs, this will fail.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if completed.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        if std::time::Instant::now() >= deadline {
            panic!("drop() did not complete within 5 seconds; background threads likely hung");
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    let _ = handle.join();
}
