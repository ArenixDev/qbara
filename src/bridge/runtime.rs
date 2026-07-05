use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::{BridgeConfig, TelemetryConfig};
use crate::envelope::{Envelope, EventOrigin};
use crate::error::BridgeError;
use crate::event::Event;
use crate::traits::{BridgeCodec, BridgeTransport, InterceptAction, Interceptor};
use crate::types::Attestation;

/// An active bridge instance created from a `BridgeConfig` during ark startup.
/// Owns the transport, codec, filter, and (optionally) signing state.
pub(crate) struct ActiveBridge<T: Event> {
    pub name: String,
    pub transport: Box<dyn BridgeTransport>,
    pub codec: Arc<dyn BridgeCodec<T>>,
    pub filter: Arc<dyn Fn(&T) -> bool + Send + Sync>,
    #[cfg(feature = "signing")]
    pub signing: Option<crate::config::SigningConfig>,
    #[cfg(feature = "signing")]
    pub replay_tracker: std::sync::Mutex<super::signing::ReplayTracker>,
    pub sequence: AtomicU64,
    /// Optional telemetry sink for reporting bridge errors per Chain 17
    /// "Bridge Error Handling". When `None`, errors are silently dropped
    /// (still non-fatal). When `Some`, recv decode failures and send
    /// transport failures call `report_bridge_failed(name, 1)`.
    pub telemetry: Option<Arc<TelemetryConfig>>,
}

impl<T: Event> ActiveBridge<T> {
    /// Send an event over this bridge.
    ///
    /// 1. Apply the bridge filter; silently skip events that do not match.
    /// 2. Run `on_bridge_out` interceptors; obey Drop/Transform actions.
    /// 3. Encode via the deployer-provided codec.
    /// 4. If signing is enabled, sign the encoded bytes and wrap them in a
    ///    `SignedEnvelope`, then serialize that envelope.
    /// 5. Transmit over the transport with a 5-second timeout.
    /// 6. Increment the per-bridge sequence counter.
    /// Send an event over this bridge. `processor_touched` reflects whether
    /// a Processor in this ark produced the event (true) or whether it is
    /// passing through unchanged from a fresh inbound source (false). The
    /// flag, combined with `origin`, determines the outbound Attestation
    /// per Chain 6 / Chain 17:
    ///
    /// - `Local`            -> `Originated`
    /// - `Bridge` + `false` -> `Forwarded`
    /// - `Bridge` + `true`  -> `Processed`
    pub fn send_event(
        &self,
        event: &T,
        origin: &EventOrigin,
        processor_touched: bool,
        interceptors: &[Arc<dyn Interceptor<T>>],
    ) -> Result<(), BridgeError> {
        // Step 1: filter
        if !(self.filter)(event) {
            return Ok(());
        }

        // Step 2: run interceptors (on_bridge_out)
        let outbound_event = {
            let mut current = event.clone();
            for interceptor in interceptors {
                match interceptor.on_bridge_out(&current) {
                    InterceptAction::Continue => {}
                    InterceptAction::Drop => return Ok(()),
                    InterceptAction::Transform(transformed) => {
                        current = transformed;
                    }
                }
            }
            current
        };

        // Step 3: encode
        let encoded = self
            .codec
            .encode(&outbound_event)
            .map_err(BridgeError::Transport)?;

        // Step 4 + 5: conditionally sign, then send
        let _seq = self.sequence.fetch_add(1, Ordering::Relaxed);

        #[cfg(feature = "signing")]
        let wire_bytes = {
            let seq = _seq;
            if let Some(ref signing_config) = self.signing {
                let attestation = determine_outbound_attestation(origin, processor_touched);
                let signed = super::signing::sign_envelope(
                    encoded,
                    &signing_config.signing_key,
                    seq,
                    attestation,
                );
                super::signing::serialize_signed(&signed)
            } else {
                encoded
            }
        };

        #[cfg(not(feature = "signing"))]
        let wire_bytes = {
            let _ = origin;
            let _ = processor_touched;
            encoded
        };

        // Step 5: send with 5s timeout. Per Chain 17, transport errors
        // are non-fatal; they propagate to the caller and are reported
        // via OperationalTelemetry::report_bridge_failed if configured.
        // Per F-V03-3 (Experiment 004): a panicking transport must
        // also be caught here. We wrap the send in catch_unwind and
        // convert any unwind to BridgeError::Transport with a
        // descriptive payload, identical telemetry path.
        let transport_ref = self.transport.as_ref();
        let send_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            transport_ref.send(&wire_bytes, Duration::from_secs(5))
        }));
        let send_outcome = match send_result {
            Ok(r) => r,
            Err(panic_payload) => {
                let panic_msg = panic_payload_to_string(&panic_payload);
                Err(format!("transport.send panic: {panic_msg}").into())
            }
        };
        if let Err(e) = send_outcome {
            if let Some(ref tcfg) = self.telemetry {
                crate::telemetry::integration::report_bridge_failed(tcfg, &self.name);
            }
            return Err(BridgeError::Transport(e));
        }

        Ok(())
    }

    /// Receive an event from this bridge.
    ///
    /// 1. Attempt to read from the transport with a 100ms timeout.
    /// 2. If the read times out, return `Ok(None)` (no data available).
    /// 3. If signing is enabled, deserialize the `SignedEnvelope`, verify the
    ///    signature against trusted keys, and check for replay.
    /// 4. Decode the payload via the deployer-provided codec.
    /// 5. Return `Some(event)`.
    pub fn recv_event(&self) -> Result<Option<T>, BridgeError> {
        // Step 1: try recv with 100ms timeout. Per F-V03-3 the recv
        // call is also wrapped in catch_unwind so a panicking transport
        // surfaces as a typed BridgeError instead of unwinding through
        // the recv thread (which would silently kill it).
        let transport_ref = self.transport.as_ref();
        let recv_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            transport_ref.recv(Duration::from_millis(100))
        }));
        let recv_outcome = match recv_result {
            Ok(r) => r,
            Err(panic_payload) => {
                let panic_msg = panic_payload_to_string(&panic_payload);
                Err(format!("transport.recv panic: {panic_msg}").into())
            }
        };
        let raw = match recv_outcome {
            Ok(bytes) => bytes,
            Err(e) => {
                // Treat any error whose message contains "timed out" or
                // "WouldBlock" as a benign timeout, returning None.
                let msg = e.to_string();
                if msg.contains("timed out")
                    || msg.contains("WouldBlock")
                    || msg.contains("would block")
                    || msg.contains("Resource temporarily unavailable")
                {
                    return Ok(None);
                }
                return Err(BridgeError::Transport(e));
            }
        };

        // Step 3: if signing is enabled, unwrap and verify
        #[cfg(feature = "signing")]
        let payload = if let Some(ref signing_config) = self.signing {
            let signed_env = super::signing::deserialize_signed(&raw)?;
            super::signing::verify_envelope(&signed_env, &signing_config.trusted_keys)?;

            // Replay check
            {
                let mut tracker = self.replay_tracker.lock().map_err(|e| {
                    BridgeError::Transport(format!("replay tracker lock poisoned: {e}").into())
                })?;
                if !tracker.check_and_record(signed_env.sequence) {
                    return Err(BridgeError::SequenceGap {
                        expected: 0,
                        got: signed_env.sequence,
                    });
                }
            }

            signed_env.payload
        } else {
            raw
        };

        #[cfg(not(feature = "signing"))]
        let payload = raw;

        // Step 4: decode
        let event = self
            .codec
            .decode(&payload)
            .map_err(BridgeError::Transport)?;

        Ok(Some(event))
    }
}

/// Best-effort extraction of a printable message from a panic
/// payload. `Box<dyn Any + Send>` doesn't implement Display, but in
/// the common case the payload is a `&'static str` or `String` from
/// the standard `panic!()` macro. Per F-V03-3 (Experiment 004) the
/// substrate's bridge runtime catches transport panics and surfaces
/// them as typed `BridgeError`; this helper produces a readable
/// description for the wrapped error.
fn panic_payload_to_string(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        return (*s).to_string();
    }
    if let Some(s) = payload.downcast_ref::<String>() {
        return s.clone();
    }
    "<panic payload was not a String or &str>".to_string()
}

/// Spawn a background thread that continuously receives events from a bridge
/// and forwards them into the ark's inbound envelope channel.
///
/// The thread runs until the `kill_flag` is set or the channel is disconnected.
/// Bridge receive errors are logged (consumed) but do not terminate the thread,
/// because bridge errors are non-fatal by default.
pub(crate) fn spawn_bridge_recv_thread<T: Event>(
    bridge: Arc<ActiveBridge<T>>,
    sender: crossbeam::channel::Sender<Envelope<T>>,
    kill_flag: Arc<AtomicBool>,
    origin_counter: Arc<AtomicU64>,
) -> std::thread::JoinHandle<()> {
    let bridge_name = bridge.name.clone();

    std::thread::Builder::new()
        .name(format!("bridge-recv-{bridge_name}"))
        .spawn(move || {
            loop {
                // Check kill flag
                if kill_flag.load(Ordering::Relaxed) {
                    break;
                }

                match bridge.recv_event() {
                    Ok(Some(event)) => {
                        let topic = event.topic();
                        let origin_id = origin_counter.fetch_add(1, Ordering::Relaxed);
                        let envelope = Envelope {
                            event: Arc::new(event),
                            chain_depth: 0,
                            origin_id,
                            origin: EventOrigin::Bridge {
                                name: bridge_name.clone(),
                            },
                            // Chain 6, Chain 17: fresh inbound from a bridge;
                            // not yet touched by any local Processor. Set true
                            // when (and only when) a Processor emits an event
                            // derived from this one.
                            processor_touched: false,
                            timestamp: Instant::now(),
                            baggage: std::collections::HashMap::new(),
                        };

                        // If the channel is disconnected, the ark is shutting down
                        if sender.send(envelope).is_err() {
                            break;
                        }

                        // Per the v0.3.1 forge session
                        // (qbara/docs/forge_sessions/v031_telemetry_event_count.md):
                        // bridge inbound events that successfully reach the
                        // ark's processing queue fire report_event_count just
                        // like Publisher::publish() Enqueued. The ark "accepted"
                        // this event into its queue.
                        if let Some(ref tcfg) = bridge.telemetry {
                            crate::telemetry::integration::report_publish(tcfg, topic);
                        }
                    }
                    Ok(None) => {
                        // Timeout, no data available. Continue polling.
                    }
                    Err(_bridge_err) => {
                        // Per Chain 17 / "Bridge Error Handling": non-fatal.
                        // Report via telemetry if configured; otherwise drop.
                        // The recv thread continues looping; only the kill
                        // flag terminates it.
                        if let Some(ref tcfg) = bridge.telemetry {
                            crate::telemetry::integration::report_bridge_failed(tcfg, &bridge_name);
                        }
                    }
                }
            }
        })
        .expect("failed to spawn bridge recv thread")
}

/// Determine the attestation level for an outbound bridge event based on
/// its origin and whether a Processor in this ark touched it.
///
/// Per Chain 6 / Chain 17:
///
/// - `Local` (regardless of touched) -> `Originated`: this ark produced the event.
/// - `Bridge` + `processor_touched == false` -> `Forwarded`: relayed unchanged.
/// - `Bridge` + `processor_touched == true`  -> `Processed`: a Processor
///   produced this event from a bridge-received parent.
///
/// `processor_touched` is the field on `Envelope<T>` set true by the
/// chain-publish path (`ProcessorContext::publish` and the runtime worker
/// loop after a Processor returns) and false by all fresh inbound paths
/// (`Publisher::publish`, `Publisher::publish_batch`, `Bus::publish`,
/// Inline `process()`, and the bridge receive thread).
fn determine_outbound_attestation(origin: &EventOrigin, processor_touched: bool) -> Attestation {
    match (origin, processor_touched) {
        (EventOrigin::Local, _) => Attestation::Originated,
        (EventOrigin::Bridge { .. }, false) => Attestation::Forwarded,
        (EventOrigin::Bridge { .. }, true) => Attestation::Processed,
    }
}

#[cfg(test)]
mod attestation_tests {
    use super::*;

    #[test]
    fn local_origin_yields_originated_regardless_of_touched() {
        assert!(matches!(
            determine_outbound_attestation(&EventOrigin::Local, false),
            Attestation::Originated
        ));
        assert!(matches!(
            determine_outbound_attestation(&EventOrigin::Local, true),
            Attestation::Originated
        ));
    }

    #[test]
    fn bridge_origin_untouched_yields_forwarded() {
        assert!(matches!(
            determine_outbound_attestation(
                &EventOrigin::Bridge {
                    name: "upstream".to_string()
                },
                false,
            ),
            Attestation::Forwarded
        ));
    }

    #[test]
    fn bridge_origin_touched_yields_processed() {
        assert!(matches!(
            determine_outbound_attestation(
                &EventOrigin::Bridge {
                    name: "upstream".to_string()
                },
                true,
            ),
            Attestation::Processed
        ));
    }
}

/// Construct an `ActiveBridge` from a `BridgeConfig` by invoking the transport
/// factory, extracting the codec and filter, and optionally performing a
/// handshake.
///
/// Returns `BridgeError::Transport` if the transport factory fails or the
/// handshake fails.
pub(crate) fn activate_bridge<T: Event>(
    name: String,
    config: &BridgeConfig<T>,
    telemetry: Option<Arc<TelemetryConfig>>,
) -> Result<ActiveBridge<T>, BridgeError> {
    // Invoke the transport factory to get a live transport
    let transport_factory = config
        .transport_factory
        .as_ref()
        .ok_or_else(|| BridgeError::Transport("bridge transport factory not configured".into()))?;

    let transport = transport_factory().map_err(BridgeError::Transport)?;

    // Extract codec (validated by builder, guaranteed Some)
    let codec = config
        .codec
        .as_ref()
        .ok_or_else(|| BridgeError::Transport("bridge codec not configured".into()))?
        .clone();

    // Extract filter (validated by builder, guaranteed Some)
    let filter = config
        .filter
        .as_ref()
        .ok_or_else(|| BridgeError::Transport("bridge filter not configured".into()))?
        .clone();

    // Perform handshake if configured
    match &config.handshake {
        crate::config::BridgeHandshake::None => {}
        #[cfg(feature = "signing")]
        crate::config::BridgeHandshake::MutualAuth => {
            let signing_config = config.signing.as_ref().ok_or_else(|| {
                BridgeError::Transport("MutualAuth handshake requires SigningConfig".into())
            })?;
            super::handshake::execute_mutual_auth(
                transport.as_ref(),
                &signing_config.signing_key,
                &signing_config.trusted_keys,
            )?;
        }
        crate::config::BridgeHandshake::Custom(protocol) => {
            protocol
                .execute(transport.as_ref())
                .map_err(BridgeError::Transport)?;
        }
    }

    Ok(ActiveBridge {
        name,
        transport,
        codec,
        filter,
        #[cfg(feature = "signing")]
        signing: config.signing.clone(),
        #[cfg(feature = "signing")]
        replay_tracker: std::sync::Mutex::new(super::signing::ReplayTracker::new(
            config.signing.as_ref().map_or(1024, |s| s.replay_window),
        )),
        sequence: AtomicU64::new(0),
        telemetry,
    })
}

/// Assign an attestation level to an inbound event based on whether a
/// processor has touched it.
///
/// This is called by the runtime after processor execution to tag envelopes
/// before they are forwarded out through bridges.
///
/// - `EventOrigin::Local` -> `Attestation::Originated`
/// - `EventOrigin::Bridge` + processor_touched -> `Attestation::Processed`
/// - `EventOrigin::Bridge` + untouched -> `Attestation::Forwarded`
pub(crate) fn assign_attestation(origin: &EventOrigin, processor_touched: bool) -> Attestation {
    match origin {
        EventOrigin::Local => Attestation::Originated,
        EventOrigin::Bridge { .. } => {
            if processor_touched {
                Attestation::Processed
            } else {
                Attestation::Forwarded
            }
        }
    }
}
