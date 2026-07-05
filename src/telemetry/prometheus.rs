//! Prometheus metrics exporter implementing `OperationalTelemetry`.
//!
//! Gated behind `#[cfg(feature = "metrics-prometheus")]`.

use std::time::Duration;

use crate::traits::OperationalTelemetry;

/// Prometheus metrics exporter implementing `OperationalTelemetry`.
///
/// Creates a prometheus registry with labeled counters, gauges, and histograms
/// for all operational metrics. The deployer integrates the registry with their
/// HTTP server for scraping.
pub struct PrometheusExporter {
    registry: prometheus::Registry,
    event_count: prometheus::IntCounterVec,
    event_dropped: prometheus::IntCounterVec,
    memory_usage: prometheus::IntGauge,
    store_size: prometheus::IntGauge,
    graph_nodes: prometheus::IntGauge,
    query_latency: prometheus::HistogramVec,
    bridge_sent: prometheus::IntCounterVec,
    bridge_failed: prometheus::IntCounterVec,
}

impl PrometheusExporter {
    /// Create a new exporter. The `port` parameter is informational only;
    /// the deployer is responsible for serving the metrics on their own HTTP
    /// server using the registry returned by `registry()`.
    pub fn new(port: u16) -> Self {
        let registry = prometheus::Registry::new_custom(
            Some("qbara".to_string()),
            Some(
                [("port".to_string(), port.to_string())]
                    .into_iter()
                    .collect(),
            ),
        )
        .expect("qbara prometheus registry creation must not fail");

        let event_count = prometheus::IntCounterVec::new(
            prometheus::Opts::new("event_count", "Total events published per topic"),
            &["topic"],
        )
        .expect("event_count metric creation must not fail");
        registry
            .register(Box::new(event_count.clone()))
            .expect("event_count registration must not fail");

        let event_dropped = prometheus::IntCounterVec::new(
            prometheus::Opts::new("event_dropped", "Total events dropped per topic"),
            &["topic"],
        )
        .expect("event_dropped metric creation must not fail");
        registry
            .register(Box::new(event_dropped.clone()))
            .expect("event_dropped registration must not fail");

        let memory_usage =
            prometheus::IntGauge::new("memory_usage_bytes", "Approximate memory usage in bytes")
                .expect("memory_usage metric creation must not fail");
        registry
            .register(Box::new(memory_usage.clone()))
            .expect("memory_usage registration must not fail");

        let store_size =
            prometheus::IntGauge::new("store_size_bytes", "Persistence store size in bytes")
                .expect("store_size metric creation must not fail");
        registry
            .register(Box::new(store_size.clone()))
            .expect("store_size registration must not fail");

        let graph_nodes =
            prometheus::IntGauge::new("graph_nodes", "Number of nodes in the knowledge graph")
                .expect("graph_nodes metric creation must not fail");
        registry
            .register(Box::new(graph_nodes.clone()))
            .expect("graph_nodes registration must not fail");

        let query_latency = prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new(
                "query_latency_seconds",
                "Query latency in seconds by type",
            )
            .buckets(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            ]),
            &["query_type"],
        )
        .expect("query_latency metric creation must not fail");
        registry
            .register(Box::new(query_latency.clone()))
            .expect("query_latency registration must not fail");

        let bridge_sent = prometheus::IntCounterVec::new(
            prometheus::Opts::new("bridge_sent", "Total events sent per bridge"),
            &["bridge"],
        )
        .expect("bridge_sent metric creation must not fail");
        registry
            .register(Box::new(bridge_sent.clone()))
            .expect("bridge_sent registration must not fail");

        let bridge_failed = prometheus::IntCounterVec::new(
            prometheus::Opts::new("bridge_failed", "Total bridge failures per bridge"),
            &["bridge"],
        )
        .expect("bridge_failed metric creation must not fail");
        registry
            .register(Box::new(bridge_failed.clone()))
            .expect("bridge_failed registration must not fail");

        Self {
            registry,
            event_count,
            event_dropped,
            memory_usage,
            store_size,
            graph_nodes,
            query_latency,
            bridge_sent,
            bridge_failed,
        }
    }

    /// Access the prometheus registry for integration with the deployer's
    /// HTTP server.
    pub fn registry(&self) -> &prometheus::Registry {
        &self.registry
    }

    /// Gather all metric families for scraping.
    pub fn gather(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.registry.gather()
    }
}

impl OperationalTelemetry for PrometheusExporter {
    fn report_event_count(&self, topic: &str, count: u64) {
        self.event_count.with_label_values(&[topic]).inc_by(count);
    }

    fn report_event_dropped(&self, topic: &str, count: u64) {
        self.event_dropped.with_label_values(&[topic]).inc_by(count);
    }

    fn report_memory_usage(&self, bytes: u64) {
        self.memory_usage.set(bytes as i64);
    }

    fn report_store_size(&self, bytes: u64) {
        self.store_size.set(bytes as i64);
    }

    fn report_graph_nodes(&self, count: usize) {
        self.graph_nodes.set(count as i64);
    }

    fn report_query_latency(&self, query_type: &str, duration: Duration) {
        self.query_latency
            .with_label_values(&[query_type])
            .observe(duration.as_secs_f64());
    }

    fn report_bridge_sent(&self, bridge: &str, count: u64) {
        self.bridge_sent.with_label_values(&[bridge]).inc_by(count);
    }

    fn report_bridge_failed(&self, bridge: &str, count: u64) {
        self.bridge_failed
            .with_label_values(&[bridge])
            .inc_by(count);
    }
}
