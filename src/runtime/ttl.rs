use std::sync::Arc;
use std::time::{Duration, Instant};

use super::lifecycle::LifecycleManager;
use crate::contract::{Contract, Ttl, TtlMode};

pub(crate) fn spawn_ttl_timer(
    contract: &Contract,
    lifecycle: Arc<LifecycleManager>,
) -> Option<std::thread::JoinHandle<()>> {
    let sleep_duration = match &contract.ttl {
        Ttl::Duration { limit, mode } => {
            let total = *limit;
            match mode {
                TtlMode::HardDeadline => {
                    // Decision Chain 8: start shutdown at 90% of limit
                    Duration::from_secs_f64(total.as_secs_f64() * 0.9)
                }
                TtlMode::SoftDeadline => total,
            }
        }
        Ttl::Manual | Ttl::Permanent => return None,
    };

    let handle = std::thread::Builder::new()
        .name("qbara-ttl".to_string())
        .spawn(move || {
            let start = Instant::now();
            let poll_interval = Duration::from_millis(100);

            loop {
                if lifecycle.should_kill() {
                    return;
                }
                if start.elapsed() >= sleep_duration {
                    lifecycle.set_kill();
                    return;
                }
                std::thread::sleep(poll_interval);
            }
        })
        .expect("failed to spawn TTL timer thread");

    Some(handle)
}
