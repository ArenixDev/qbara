use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::bridge::runtime::ActiveBridge;
use crate::config::SignalConfig;
use crate::contract::{Contract, IdlePolicy};
use crate::envelope::{Envelope, EventOrigin};
use crate::error::{ErrorAction, ErrorConfig, ErrorPolicy, QBaraError};
use crate::event::Event;
use crate::processor::context::{ChainSender, ProcessorContext};
use crate::processor::entry::ProcessorEntry;
use crate::runtime::state::RuntimeState;
use crate::signal::bus::Bus;
use crate::traits::{InterceptAction, Interceptor};
use crate::types::LifecycleState;

use super::lifecycle::LifecycleManager;

pub(crate) fn run_single_thread_loop<T: Event>(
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
) {
    let max_chain_depth = signal_config.max_chain_depth;
    let recv_timeout = Duration::from_millis(100);
    let pause_sleep = Duration::from_millis(10);

    let last_event_time: Arc<Mutex<Instant>> = Arc::new(Mutex::new(Instant::now()));
    let inbound_sender = {
        // We need a sender for chain publish. Reconstruct from the channel pair
        // by cloning the existing receiver's associated sender is not possible,
        // so we pass the chain sender through a different mechanism.
        // Actually, for SingleThread, chain events go back into the same channel.
        // We cannot get a sender from a receiver. The caller must provide it.
        // However, looking at the architecture: in SingleThread mode, chain events
        // should be processed in the same iteration via a local VecDeque, same as
        // Inline mode. The inbound channel is for external publishers only.
        // Chain publish in SingleThread uses ChainSender::Inline with a local deque.
        // This is correct because the single thread processes chains synchronously.
    };
    let _ = inbound_sender;

    lifecycle.transition(LifecycleState::Ready, LifecycleState::Active);

    loop {
        // 1. Check kill flag
        if lifecycle.should_kill() {
            break;
        }

        // 2. Check pause flag
        if lifecycle.is_paused() {
            lifecycle.transition(LifecycleState::Active, LifecycleState::Paused);
            std::thread::sleep(pause_sleep);
            continue;
        }

        // Restore Active from Paused if we were paused
        lifecycle.transition(LifecycleState::Paused, LifecycleState::Active);

        // 3. Try recv with timeout
        match receiver.recv_timeout(recv_timeout) {
            Ok(envelope) => {
                // Update last event time
                {
                    let mut t = last_event_time.lock().unwrap();
                    *t = Instant::now();
                }

                process_envelope(
                    envelope,
                    &bus,
                    &state,
                    &processors,
                    &interceptors,
                    &error_config,
                    &lifecycle,
                    max_chain_depth,
                    &origin_counter,
                    &contract,
                    &active_bridges,
                );
            }
            Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                // Check idle policy
                let idle_duration = {
                    let t = last_event_time.lock().unwrap();
                    t.elapsed()
                };
                handle_idle_policy(&contract.idle_policy, idle_duration, &lifecycle);
            }
            Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                break;
            }
        }
    }

    lifecycle.force_state(LifecycleState::Dead);
}

pub(crate) fn run_single_thread_with_source<T: Event>(
    source: &mut dyn Iterator<Item = T>,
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
) {
    let max_chain_depth = signal_config.max_chain_depth;
    let last_event_time: Arc<Mutex<Instant>> = Arc::new(Mutex::new(Instant::now()));

    lifecycle.transition(LifecycleState::Ready, LifecycleState::Active);

    // Phase 1: Pull from iterator, interleaved with channel draining
    for event in source {
        if lifecycle.should_kill() {
            break;
        }
        if lifecycle.is_paused() {
            let pause_sleep = Duration::from_millis(10);
            while lifecycle.is_paused() && !lifecycle.should_kill() {
                std::thread::sleep(pause_sleep);
            }
            if lifecycle.should_kill() {
                break;
            }
        }

        {
            let mut t = last_event_time.lock().unwrap();
            *t = Instant::now();
        }

        let origin_id = origin_counter.fetch_add(1, Ordering::Relaxed);
        let envelope = Envelope {
            event: Arc::new(event),
            chain_depth: 0,
            origin_id,
            origin: EventOrigin::Local,
            processor_touched: false,
            timestamp: Instant::now(),
            baggage: std::collections::HashMap::new(),
        };

        process_envelope(
            envelope,
            &bus,
            &state,
            &processors,
            &interceptors,
            &error_config,
            &lifecycle,
            max_chain_depth,
            &origin_counter,
            &contract,
            &active_bridges,
        );

        // Drain any inbound channel events between iterator items
        while let Ok(env) = receiver.try_recv() {
            if lifecycle.should_kill() {
                break;
            }
            {
                let mut t = last_event_time.lock().unwrap();
                *t = Instant::now();
            }
            process_envelope(
                env,
                &bus,
                &state,
                &processors,
                &interceptors,
                &error_config,
                &lifecycle,
                max_chain_depth,
                &origin_counter,
                &contract,
                &active_bridges,
            );
        }
    }

    // Phase 2: Iterator exhausted. Continue draining inbound channel until shutdown.
    let recv_timeout = Duration::from_millis(100);
    let pause_sleep = Duration::from_millis(10);

    loop {
        if lifecycle.should_kill() {
            break;
        }
        if lifecycle.is_paused() {
            lifecycle.transition(LifecycleState::Active, LifecycleState::Paused);
            std::thread::sleep(pause_sleep);
            continue;
        }
        lifecycle.transition(LifecycleState::Paused, LifecycleState::Active);

        match receiver.recv_timeout(recv_timeout) {
            Ok(envelope) => {
                {
                    let mut t = last_event_time.lock().unwrap();
                    *t = Instant::now();
                }
                process_envelope(
                    envelope,
                    &bus,
                    &state,
                    &processors,
                    &interceptors,
                    &error_config,
                    &lifecycle,
                    max_chain_depth,
                    &origin_counter,
                    &contract,
                    &active_bridges,
                );
            }
            Err(crossbeam::channel::RecvTimeoutError::Timeout) => {
                let idle_duration = {
                    let t = last_event_time.lock().unwrap();
                    t.elapsed()
                };
                handle_idle_policy(&contract.idle_policy, idle_duration, &lifecycle);
            }
            Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                break;
            }
        }
    }

    lifecycle.force_state(LifecycleState::Dead);
}

fn process_envelope<T: Event>(
    envelope: Envelope<T>,
    bus: &Bus<T>,
    state: &Arc<RuntimeState<T>>,
    processors: &[ProcessorEntry<T>],
    interceptors: &[Arc<dyn Interceptor<T>>],
    error_config: &ErrorConfig,
    lifecycle: &LifecycleManager,
    max_chain_depth: u8,
    origin_counter: &Arc<AtomicU64>,
    contract: &Contract,
    active_bridges: &Mutex<Vec<Arc<ActiveBridge<T>>>>,
) {
    // Use a local VecDeque for chain processing (same as Inline mode)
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

        // Run interceptors on the event
        let event_ref = &*envelope.event;
        let intercepted = run_interceptors(interceptors, event_ref);
        let event_for_processing = match intercepted {
            Some(e) => e,
            None => continue, // Dropped by interceptor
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

        for proc_entry in processors {
            if (proc_entry.filter)(&event_for_processing) {
                match proc_entry.handler.invoke(&event_for_processing, &ctx) {
                    Ok(result_events) => {
                        for result_event in result_events {
                            if let Some(evt) = run_interceptors(interceptors, &result_event) {
                                // Deliver output to bus for subscribers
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
                                // Chain 17: bus first, then bridges. The output
                                // ordering guarantee is that subscribers see the
                                // event no later than bridge consumers.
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
                    Err(proc_err) => {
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

        // Deliver the original envelope to the bus for subscribers, then to
        // outbound bridges (Chain 17 ordering). For Bridge-origin events with
        // processor_touched == false (no Processor matched, or all matched
        // Processors emitted no output), this is the path that produces the
        // Forwarded Attestation per Chain 6.
        let envelope_for_bridges = envelope.clone();
        let _ = bus.deliver_envelope(envelope);
        forward_to_bridges(active_bridges, &envelope_for_bridges, interceptors);
    }
}

/// Iterate the activated bridges in registration order and forward the event
/// over each whose filter matches. Per Chain 17, errors are non-fatal and
/// are reported via OperationalTelemetry (wired in Step 9).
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
            // Log the error (no-op without tracing feature, but we consume the error)
            let _ = error;
            ErrorAction::Continue
        }
        ErrorPolicy::Kill => ErrorAction::Kill,
        ErrorPolicy::Restart => ErrorAction::Restart,
        ErrorPolicy::Custom(f) => f(error),
    }
}

fn handle_idle_policy(
    idle_policy: &IdlePolicy,
    idle_duration: Duration,
    lifecycle: &LifecycleManager,
) {
    match idle_policy {
        IdlePolicy::AlwaysHot => {}
        IdlePolicy::KillAfter(d) => {
            if idle_duration >= *d {
                lifecycle.set_kill();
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
