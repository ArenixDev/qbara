use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::bridge::runtime::ActiveBridge;
use crate::config::SignalConfig;
use crate::contract::{Contract, IdlePolicy};
use crate::envelope::Envelope;
use crate::error::{ErrorAction, ErrorConfig, ErrorPolicy, ProcessorError, QBaraError};
use crate::event::Event;
use crate::processor::context::{ChainSender, ProcessorContext};
use crate::processor::entry::ProcessorEntry;
use crate::runtime::state::RuntimeState;
use crate::signal::bus::Bus;
use crate::traits::{InterceptAction, Interceptor};
use crate::types::LifecycleState;

use super::lifecycle::LifecycleManager;

pub(crate) fn spawn_worker_pool<T: Event>(
    n: usize,
    receiver: crossbeam::channel::Receiver<Envelope<T>>,
    bus: Bus<T>,
    state: Arc<RuntimeState<T>>,
    processors: Arc<Vec<ProcessorEntry<T>>>,
    interceptors: Arc<Vec<Arc<dyn Interceptor<T>>>>,
    error_config: Arc<ErrorConfig>,
    lifecycle: Arc<LifecycleManager>,
    signal_config: Arc<SignalConfig<T>>,
    contract: Arc<Contract>,
    origin_counter: Arc<AtomicU64>,
    active_bridges: Arc<Mutex<Vec<Arc<ActiveBridge<T>>>>>,
) -> Vec<std::thread::JoinHandle<()>> {
    let max_chain_depth = signal_config.max_chain_depth;
    let recv_timeout = Duration::from_millis(100);
    let pause_sleep = Duration::from_millis(10);

    // Shared last_event_time across all workers (atomics via Mutex<Instant>)
    let last_event_time: Arc<Mutex<Instant>> = Arc::new(Mutex::new(Instant::now()));

    lifecycle.transition(LifecycleState::Ready, LifecycleState::Active);

    let mut handles = Vec::with_capacity(n + 1);

    // Spawn N worker threads
    for i in 0..n {
        let receiver = receiver.clone();
        let bus = bus.clone();
        let state = Arc::clone(&state);
        let processors = Arc::clone(&processors);
        let interceptors = Arc::clone(&interceptors);
        let error_config = Arc::clone(&error_config);
        let lifecycle = Arc::clone(&lifecycle);
        let origin_counter = Arc::clone(&origin_counter);
        let last_event_time = Arc::clone(&last_event_time);
        let contract = Arc::clone(&contract);
        let active_bridges = Arc::clone(&active_bridges);

        let handle = std::thread::Builder::new()
            .name(format!("qbara-worker-{i}"))
            .spawn(move || {
                worker_loop(
                    &receiver,
                    &bus,
                    &state,
                    &processors,
                    &interceptors,
                    &error_config,
                    &lifecycle,
                    max_chain_depth,
                    recv_timeout,
                    pause_sleep,
                    &origin_counter,
                    &last_event_time,
                    &contract,
                    &active_bridges,
                );
            })
            .expect("failed to spawn worker thread");

        handles.push(handle);
    }

    // Spawn one idle timer thread
    {
        let lifecycle = Arc::clone(&lifecycle);
        let contract = Arc::clone(&contract);
        let last_event_time = Arc::clone(&last_event_time);

        let handle = std::thread::Builder::new()
            .name("qbara-idle-timer".to_string())
            .spawn(move || {
                idle_timer_loop(&lifecycle, &contract.idle_policy, &last_event_time);
            })
            .expect("failed to spawn idle timer thread");

        handles.push(handle);
    }

    handles
}

fn worker_loop<T: Event>(
    receiver: &crossbeam::channel::Receiver<Envelope<T>>,
    bus: &Bus<T>,
    state: &Arc<RuntimeState<T>>,
    processors: &Arc<Vec<ProcessorEntry<T>>>,
    interceptors: &Arc<Vec<Arc<dyn Interceptor<T>>>>,
    error_config: &Arc<ErrorConfig>,
    lifecycle: &Arc<LifecycleManager>,
    max_chain_depth: u8,
    recv_timeout: Duration,
    pause_sleep: Duration,
    origin_counter: &Arc<AtomicU64>,
    last_event_time: &Arc<Mutex<Instant>>,
    contract: &Contract,
    active_bridges: &Mutex<Vec<Arc<ActiveBridge<T>>>>,
) {
    loop {
        if lifecycle.should_kill() {
            break;
        }

        if lifecycle.is_paused() {
            std::thread::sleep(pause_sleep);
            continue;
        }

        match receiver.recv_timeout(recv_timeout) {
            Ok(envelope) => {
                {
                    let mut t = last_event_time.lock().unwrap();
                    *t = Instant::now();
                }

                process_envelope_with_catch(
                    envelope,
                    bus,
                    state,
                    processors,
                    interceptors,
                    error_config,
                    lifecycle,
                    max_chain_depth,
                    origin_counter,
                    contract,
                    active_bridges,
                );
            }
            Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                // Workers do not handle idle; the timer thread does that
            }
            Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                break;
            }
        }
    }
}

fn process_envelope_with_catch<T: Event>(
    envelope: Envelope<T>,
    bus: &Bus<T>,
    state: &Arc<RuntimeState<T>>,
    processors: &Arc<Vec<ProcessorEntry<T>>>,
    interceptors: &Arc<Vec<Arc<dyn Interceptor<T>>>>,
    error_config: &Arc<ErrorConfig>,
    lifecycle: &Arc<LifecycleManager>,
    max_chain_depth: u8,
    origin_counter: &Arc<AtomicU64>,
    contract: &Contract,
    active_bridges: &Mutex<Vec<Arc<ActiveBridge<T>>>>,
) {
    let chain_deque: Arc<Mutex<VecDeque<Envelope<T>>>> = Arc::new(Mutex::new(VecDeque::new()));

    {
        let mut deque = chain_deque.lock().unwrap();
        deque.push_back(envelope);
    }

    loop {
        if lifecycle.should_kill() {
            break;
        }

        let envelope = {
            let mut deque = chain_deque.lock().unwrap();
            deque.pop_front()
        };

        let envelope = match envelope {
            Some(env) => env,
            None => break,
        };

        if envelope.chain_depth > max_chain_depth {
            continue;
        }

        let event_ref = &*envelope.event;
        let intercepted = run_interceptors(interceptors, event_ref);
        let event_for_processing = match intercepted {
            Some(e) => e,
            None => continue,
        };

        let ctx = ProcessorContext {
            encoder: state.encoder.as_ref().map(Arc::clone),
            store: state.store.as_ref().map(Arc::clone),
            graph: state.graph.as_ref().map(Arc::clone),
            analysis_config: state.analysis_config.clone(),
            current_origin_id: envelope.origin_id,
            current_chain_depth: envelope.chain_depth,
            current_origin: envelope.origin.clone(),
            chain_sender: ChainSender::Inline(Arc::clone(&chain_deque)),
            baggage: Mutex::new(envelope.baggage.clone()),
            max_store_size: contract.max_store_size,
            max_graph_nodes: contract.max_graph_nodes,
            max_graph_edges: contract.max_graph_edges,
            telemetry: None,
        };

        for proc_entry in processors.iter() {
            if (proc_entry.filter)(&event_for_processing) {
                // Wrap processor invocation in catch_unwind for panic safety
                let handler = proc_entry.handler.clone();
                let event_clone = event_for_processing.clone();
                let ctx_ref = &ctx;
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    handler.invoke(&event_clone, ctx_ref)
                }));

                match result {
                    Ok(Ok(result_events)) => {
                        for result_event in result_events {
                            if let Some(evt) = run_interceptors(interceptors, &result_event) {
                                let out_origin_id = origin_counter.fetch_add(1, Ordering::Relaxed);
                                let out_envelope = Envelope {
                                    event: Arc::new(evt),
                                    chain_depth: envelope.chain_depth.saturating_add(1),
                                    origin_id: out_origin_id,
                                    origin: envelope.origin.clone(),
                                    // Chain 6, Chain 17: Processor produced this event;
                                    // mark touched so Bridge-origin events become Processed
                                    // attestation downstream.
                                    processor_touched: true,
                                    timestamp: Instant::now(),
                                    // Chain 10: propagate baggage including set_baggage() changes
                                    baggage: ctx.baggage.lock().expect("baggage poisoned").clone(),
                                };
                                // Chain 17: bus first, then bridges.
                                let envelope_for_bridges = out_envelope.clone();
                                let _ = bus.deliver_envelope(out_envelope);
                                forward_to_bridges(
                                    active_bridges,
                                    &envelope_for_bridges,
                                    interceptors,
                                );
                            }
                        }
                    }
                    Ok(Err(proc_err)) => {
                        let qbara_err = QBaraError::Processor(proc_err);
                        let policy = error_config.resolve(&qbara_err);
                        let action = resolve_error_action(policy, qbara_err);
                        match action {
                            ErrorAction::Continue => {}
                            ErrorAction::Kill => {
                                lifecycle.set_kill();
                                return;
                            }
                            ErrorAction::Restart => {
                                lifecycle.set_restart();
                                lifecycle.set_kill();
                                return;
                            }
                        }
                    }
                    Err(_panic) => {
                        // Processor panicked. Treat as a processing failure.
                        let proc_err =
                            ProcessorError::ProcessingFailed("processor panicked".into());
                        let qbara_err = QBaraError::Processor(proc_err);
                        let policy = error_config.resolve(&qbara_err);
                        let action = resolve_error_action(policy, qbara_err);
                        match action {
                            ErrorAction::Continue => {}
                            ErrorAction::Kill => {
                                lifecycle.set_kill();
                                return;
                            }
                            ErrorAction::Restart => {
                                lifecycle.set_restart();
                                lifecycle.set_kill();
                                return;
                            }
                        }
                    }
                }
            }
        }

        // Chain 17: original envelope to bus first, then to bridges.
        // Bridge-origin events with processor_touched == false take the
        // Forwarded path here.
        let envelope_for_bridges = envelope.clone();
        let _ = bus.deliver_envelope(envelope);
        forward_to_bridges(active_bridges, &envelope_for_bridges, interceptors);
    }
}

/// Forward event to each activated bridge whose filter matches. Errors
/// are non-fatal (Chain 17). Step 9 wires telemetry reporting.
fn forward_to_bridges<T: Event>(
    active_bridges: &Mutex<Vec<Arc<ActiveBridge<T>>>>,
    envelope: &Envelope<T>,
    interceptors: &[Arc<dyn Interceptor<T>>],
) {
    let bridges = match active_bridges.lock() {
        Ok(g) => g,
        Err(_) => return,
    };
    for bridge in bridges.iter() {
        let _ = bridge.send_event(
            &envelope.event,
            &envelope.origin,
            envelope.processor_touched,
            interceptors,
        );
    }
}

fn run_interceptors<T: Event>(interceptors: &[Arc<dyn Interceptor<T>>], event: &T) -> Option<T> {
    let mut current = event.clone();
    for interceptor in interceptors {
        match interceptor.on_publish(&current) {
            InterceptAction::Continue => {}
            InterceptAction::Drop => return None,
            InterceptAction::Transform(new_event) => {
                current = new_event;
            }
        }
    }
    Some(current)
}

fn resolve_error_action(policy: &ErrorPolicy, error: QBaraError) -> ErrorAction {
    match policy {
        ErrorPolicy::Ignore => ErrorAction::Continue,
        ErrorPolicy::Log => {
            let _ = error;
            ErrorAction::Continue
        }
        ErrorPolicy::Kill => ErrorAction::Kill,
        ErrorPolicy::Restart => ErrorAction::Restart,
        ErrorPolicy::Custom(f) => f(error),
    }
}

fn idle_timer_loop(
    lifecycle: &LifecycleManager,
    idle_policy: &IdlePolicy,
    last_event_time: &Arc<Mutex<Instant>>,
) {
    let poll_interval = Duration::from_millis(100);

    loop {
        if lifecycle.should_kill() {
            break;
        }

        std::thread::sleep(poll_interval);

        if lifecycle.should_kill() {
            break;
        }

        let idle_duration = {
            let t = last_event_time.lock().unwrap();
            t.elapsed()
        };

        match idle_policy {
            IdlePolicy::AlwaysHot => {}
            IdlePolicy::KillAfter(d) => {
                if idle_duration >= *d {
                    lifecycle.set_kill();
                    break;
                }
            }
            IdlePolicy::WarmAfter(d) => {
                if idle_duration >= *d {
                    lifecycle.transition(LifecycleState::Active, LifecycleState::Warm);
                }
            }
            IdlePolicy::PageAfter(d) => {
                if idle_duration >= *d {
                    lifecycle.transition(LifecycleState::Active, LifecycleState::Paged);
                }
            }
        }
    }
}
