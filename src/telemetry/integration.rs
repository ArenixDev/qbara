use std::sync::Arc;
use std::time::Instant;

use crate::config::TelemetryConfig;

/// Report an event publish to telemetry.
pub(crate) fn report_publish(telemetry: &TelemetryConfig, topic: &str) {
    if let Some(ref op) = telemetry.operational {
        op.report_event_count(topic, 1);
    }
}

/// Report an event drop to telemetry.
pub(crate) fn report_drop(telemetry: &TelemetryConfig, topic: &str) {
    if let Some(ref op) = telemetry.operational {
        op.report_event_dropped(topic, 1);
    }
}

/// Report store size to telemetry.
pub(crate) fn report_store_size(telemetry: &TelemetryConfig, bytes: u64) {
    if let Some(ref op) = telemetry.operational {
        op.report_store_size(bytes);
    }
}

/// Report graph node count to telemetry.
pub(crate) fn report_graph_nodes(telemetry: &TelemetryConfig, count: usize) {
    if let Some(ref op) = telemetry.operational {
        op.report_graph_nodes(count);
    }
}

/// Report query latency to telemetry.
pub(crate) fn report_query_latency(telemetry: &TelemetryConfig, query_type: &str, start: Instant) {
    if let Some(ref op) = telemetry.operational {
        op.report_query_latency(query_type, start.elapsed());
    }
}

/// Report bridge operation to telemetry.
pub(crate) fn report_bridge_sent(telemetry: &TelemetryConfig, bridge: &str) {
    if let Some(ref op) = telemetry.operational {
        op.report_bridge_sent(bridge, 1);
    }
}

/// Report a failed bridge operation to telemetry.
pub(crate) fn report_bridge_failed(telemetry: &TelemetryConfig, bridge: &str) {
    if let Some(ref op) = telemetry.operational {
        op.report_bridge_failed(bridge, 1);
    }
}

/// Report classification result to data telemetry.
pub(crate) fn report_classification(
    telemetry: &TelemetryConfig,
    label: &str,
    confidence: f32,
    judgment_used: bool,
) {
    if let Some(ref data) = telemetry.data {
        data.report_classification(label, confidence, judgment_used);
    }
}

/// Spawn the operational telemetry sampling thread.
///
/// Periodically samples store size and graph node count, reporting to the
/// operational telemetry sink. The thread runs until the kill flag is set.
///
/// Returns `None` if no operational telemetry is configured.
pub(crate) fn spawn_telemetry_thread(
    telemetry: Arc<TelemetryConfig>,
    store: Option<Arc<dyn crate::traits::PersistenceBackend>>,
    graph: Option<Arc<dyn crate::traits::GraphEngine>>,
    kill_flag: Arc<std::sync::atomic::AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    let op = telemetry.operational.as_ref()?;
    let cadence = telemetry.operational_cadence;
    let op = Arc::clone(op);
    let store = store;
    let graph = graph;

    std::thread::Builder::new()
        .name("qbara-telemetry".to_string())
        .spawn(move || loop {
            std::thread::sleep(cadence);
            if kill_flag.load(std::sync::atomic::Ordering::Acquire) {
                break;
            }
            // Sample store metrics
            if let Some(ref s) = store {
                let size = s.size_bytes();
                op.report_store_size(size);
                // Use store size as an approximation for memory usage
                op.report_memory_usage(size);
            }
            // Sample graph metrics
            if let Some(ref g) = graph {
                op.report_graph_nodes(g.node_count());
            }
        })
        .ok()
}
