use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::LifecycleError;
use crate::types::LifecycleState;

// State encoding for AtomicU8. These match the LifecycleState enum order.
const STATE_READY: u8 = 0;
const STATE_ACTIVE: u8 = 1;
const STATE_PAUSED: u8 = 2;
const STATE_WARM: u8 = 3;
const STATE_PAGED: u8 = 4;
const STATE_SHUTTING_DOWN: u8 = 5;
const STATE_DEAD: u8 = 6;

/// Convert a u8 state value into the corresponding LifecycleState enum variant.
fn state_from_u8(value: u8) -> LifecycleState {
    match value {
        STATE_READY => LifecycleState::Ready,
        STATE_ACTIVE => LifecycleState::Active,
        STATE_PAUSED => LifecycleState::Paused,
        STATE_WARM => LifecycleState::Warm,
        STATE_PAGED => LifecycleState::Paged,
        STATE_SHUTTING_DOWN => LifecycleState::ShuttingDown,
        STATE_DEAD => LifecycleState::Dead,
        // Unknown state values are treated as Dead for safety.
        _ => LifecycleState::Dead,
    }
}

/// Internal shared state for lifecycle management. Uses atomics for
/// lock-free state transitions between the runtime thread(s) and
/// external ControlHandle holders.
///
/// Per Drop Protocol (docs/architecture/04_runtime.md "Kill flag
/// ownership"): the kill flag is a single Arc<AtomicBool> per ark,
/// owned here. Clones of the Arc are handed to every spawned
/// background thread (runtime/worker, bridge receive, schedule
/// timer, idle-detector timer) via `kill_flag()`. The flag is
/// monotonic: once set true, it stays true.
pub(crate) struct LifecycleManager {
    state: AtomicU8,
    kill_flag: Arc<AtomicBool>,
    pause_flag: AtomicBool,
    restart_flag: AtomicBool,
}

impl LifecycleManager {
    /// Create a new lifecycle manager in the Ready state.
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(STATE_READY),
            kill_flag: Arc::new(AtomicBool::new(false)),
            pause_flag: AtomicBool::new(false),
            restart_flag: AtomicBool::new(false),
        }
    }

    /// Read the current lifecycle state.
    pub fn state(&self) -> LifecycleState {
        state_from_u8(self.state.load(Ordering::Acquire))
    }

    /// Check whether the ark is still alive (not ShuttingDown or Dead).
    pub fn is_alive(&self) -> bool {
        let s = self.state.load(Ordering::Acquire);
        s != STATE_SHUTTING_DOWN && s != STATE_DEAD
    }

    /// Set the kill flag. The runtime thread checks this on each loop iteration.
    pub fn set_kill(&self) {
        self.kill_flag.store(true, Ordering::Release);
    }

    /// Check whether the kill flag has been raised.
    pub fn should_kill(&self) -> bool {
        self.kill_flag.load(Ordering::Acquire)
    }

    /// Clone of the kill-flag Arc, for handing to spawned background
    /// threads. Per Chain 17 / Drop Protocol: bridge receive threads,
    /// runtime/worker threads, schedule timer threads, and idle-detector
    /// timer threads all share this single flag.
    pub fn kill_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.kill_flag)
    }

    /// Set the pause flag. The runtime thread pauses processing when this is set.
    pub fn set_pause(&self) {
        self.pause_flag.store(true, Ordering::Release);
    }

    /// Clear the pause flag to resume processing.
    pub fn clear_pause(&self) {
        self.pause_flag.store(false, Ordering::Release);
    }

    /// Check whether the pause flag is set.
    pub fn is_paused(&self) -> bool {
        self.pause_flag.load(Ordering::Acquire)
    }

    /// Set the restart flag. The deployer's control plane checks this via
    /// `wants_restart()` on the ControlHandle and re-creates the ark.
    pub fn set_restart(&self) {
        self.restart_flag.store(true, Ordering::Release);
    }

    /// Check whether the restart flag has been raised.
    pub fn wants_restart(&self) -> bool {
        self.restart_flag.load(Ordering::Acquire)
    }

    /// Attempt a compare-and-swap state transition from `expected` to `new_state`.
    /// Returns true if the transition succeeded, false if the current state
    /// did not match `expected`.
    pub fn transition(&self, expected: LifecycleState, new_state: LifecycleState) -> bool {
        let expected_u8 = state_to_u8(expected);
        let new_u8 = state_to_u8(new_state);
        self.state
            .compare_exchange(expected_u8, new_u8, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Force-set the state. Used during shutdown where CAS is not needed.
    pub fn force_state(&self, new_state: LifecycleState) {
        self.state.store(state_to_u8(new_state), Ordering::Release);
    }

    /// Wait until the state transitions to Ready (or Active) or the timeout
    /// expires. Used after spawn() to wait for the runtime thread to initialize.
    pub fn wait_ready(&self, timeout: Duration) -> Result<(), LifecycleError> {
        let deadline = Instant::now() + timeout;
        loop {
            let current = self.state.load(Ordering::Acquire);
            match current {
                STATE_READY | STATE_ACTIVE => return Ok(()),
                STATE_DEAD => return Err(LifecycleError::AlreadyTerminated),
                STATE_SHUTTING_DOWN => return Err(LifecycleError::AlreadyTerminated),
                _ => {}
            }
            if Instant::now() >= deadline {
                return Err(LifecycleError::NotReady);
            }
            // Brief yield to avoid busy-spinning
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Initiate graceful shutdown. Transitions to ShuttingDown, then waits
    /// up to `timeout` for the state to reach Dead.
    pub fn shutdown(&self, timeout: Duration) -> Result<(), LifecycleError> {
        let current = self.state.load(Ordering::Acquire);
        if current == STATE_DEAD {
            return Ok(());
        }
        if current == STATE_SHUTTING_DOWN {
            // Already shutting down; just wait for Dead.
            return self.wait_for_dead(timeout);
        }

        // Transition to ShuttingDown from whatever current state.
        // Use a store rather than CAS since we accept any current live state.
        self.state.store(STATE_SHUTTING_DOWN, Ordering::Release);
        self.set_kill();
        self.clear_pause();

        self.wait_for_dead(timeout)
    }

    /// Block until the state becomes Dead or the timeout expires.
    fn wait_for_dead(&self, timeout: Duration) -> Result<(), LifecycleError> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.state.load(Ordering::Acquire) == STATE_DEAD {
                return Ok(());
            }
            if Instant::now() >= deadline {
                // Timed out waiting for death. Force it.
                self.state.store(STATE_DEAD, Ordering::Release);
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Convert a LifecycleState enum to its u8 encoding.
fn state_to_u8(state: LifecycleState) -> u8 {
    match state {
        LifecycleState::Ready => STATE_READY,
        LifecycleState::Active => STATE_ACTIVE,
        LifecycleState::Paused => STATE_PAUSED,
        LifecycleState::Warm => STATE_WARM,
        LifecycleState::Paged => STATE_PAGED,
        LifecycleState::ShuttingDown => STATE_SHUTTING_DOWN,
        LifecycleState::Dead => STATE_DEAD,
    }
}

/// Public, cloneable handle for external control of a running ark.
/// Multiple handles can exist for the same ark. Dropping a handle
/// has no effect on the ark.
#[derive(Clone)]
pub struct ControlHandle {
    inner: Arc<LifecycleManager>,
}

impl ControlHandle {
    /// Create a new ControlHandle wrapping the given lifecycle manager.
    pub(crate) fn new(manager: Arc<LifecycleManager>) -> Self {
        Self { inner: manager }
    }

    /// Request immediate termination. The runtime thread checks the kill flag
    /// on each loop iteration and exits when set.
    pub fn kill(&self) {
        self.inner.set_kill();
        // Transition directly to ShuttingDown so state() reflects the intent
        let current = self.inner.state.load(Ordering::Acquire);
        if current != STATE_DEAD && current != STATE_SHUTTING_DOWN {
            self.inner
                .state
                .store(STATE_SHUTTING_DOWN, Ordering::Release);
        }
    }

    /// Pause event processing. Events continue to accumulate in the inbound
    /// channel (subject to backpressure) but are not delivered to Processors.
    pub fn pause(&self) {
        self.inner.set_pause();
        // CAS: only transition to Paused if currently Active
        let _ = self.inner.state.compare_exchange(
            STATE_ACTIVE,
            STATE_PAUSED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Resume event processing after a pause.
    pub fn resume(&self) {
        self.inner.clear_pause();
        // CAS: only transition to Active if currently Paused
        let _ = self.inner.state.compare_exchange(
            STATE_PAUSED,
            STATE_ACTIVE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Wake the ark from a Warm or Paged state back to Active.
    pub fn wake(&self) {
        self.inner.clear_pause();
        // Try to transition from Warm or Paged to Active
        let _ = self.inner.state.compare_exchange(
            STATE_WARM,
            STATE_ACTIVE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        let _ = self.inner.state.compare_exchange(
            STATE_PAGED,
            STATE_ACTIVE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Read the current lifecycle state.
    pub fn state(&self) -> LifecycleState {
        self.inner.state()
    }

    /// Check whether the ark is alive (not ShuttingDown or Dead).
    pub fn is_alive(&self) -> bool {
        self.inner.is_alive()
    }

    /// Block until the ark reaches Ready or Active state, or timeout expires.
    /// Returns `LifecycleError::NotReady` on timeout, `AlreadyTerminated` if dead.
    pub fn wait_ready(&self, timeout: Duration) -> Result<(), LifecycleError> {
        self.inner.wait_ready(timeout)
    }

    /// Graceful shutdown: signal the runtime to drain its queue, flush
    /// persistence, close bridges, and join threads. Blocks until the ark
    /// reaches Dead state or the timeout expires.
    pub fn shutdown(&self, timeout: Duration) -> Result<(), LifecycleError> {
        self.inner.shutdown(timeout)
    }

    /// Check whether the restart flag has been set by an ErrorPolicy::Restart
    /// action. The deployer's control plane checks this and re-creates the ark.
    pub fn wants_restart(&self) -> bool {
        self.inner.wants_restart()
    }
}
