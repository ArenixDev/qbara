//! Amoeba archetype integration tests.
//!
//! Amoeba = Inline execution, Signal-only or Signal+Memory+Analysis.
//! No runtime thread, no bridges. process() is synchronous.

mod common;

use std::sync::Arc;

use qbara::config::GraphConfig;
use qbara::contract::{Contract, IdlePolicy};
use qbara::types::Classification;
use qbara::{ExecutionModel, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoderConfig, TestEvent,
};

// ── Amoeba: pure signal routing ────────────────────────────

#[test]
fn amoeba_inline_signal_only() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("sensor.*", |event, _ctx| {
            let output = TestEvent::new("result.echo", &event.data);
            Ok(vec![output])
        });

    let ark = builder.build().expect("build should succeed");

    // In Inline mode, subscribers receive the *original* envelope (the input
    // event delivered to the bus), not processor output events. Output events
    // are returned in ProcessResult.events.
    let sub = ark.subscriber("sensor.*").expect("subscribe");

    let input = TestEvent::new("sensor.temp", "42.5");
    let result = ark.process(input).expect("process should succeed");

    // Processor output is returned in ProcessResult
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.echo");
    assert_eq!(result.events[0].data, "42.5");

    // The original event was delivered to the bus
    let received = sub.try_recv().expect("try_recv should succeed");
    assert!(received.is_some());
    assert_eq!(received.unwrap().data, "42.5");
}

#[test]
fn amoeba_inline_no_processor_match() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("sensor.*", |_event, _ctx| {
            Ok(vec![TestEvent::new("result.echo", "should-not-appear")])
        });

    let ark = builder.build().expect("build");

    let input = TestEvent::new("other.topic", "hello");
    let result = ark.process(input).expect("process");

    assert!(result.events.is_empty());
}

#[test]
fn amoeba_inline_multiple_processors() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new(
                "result.upper",
                &event.data.to_uppercase(),
            )])
        })
        .processor("sensor.*", |event, _ctx| {
            Ok(vec![TestEvent::new(
                "result.len",
                &event.data.len().to_string(),
            )])
        });

    let ark = builder.build().expect("build");

    let input = TestEvent::new("sensor.temp", "hello");
    let result = ark.process(input).expect("process");

    assert_eq!(result.events.len(), 2);

    let topics: Vec<&str> = result.events.iter().map(|e| e.topic).collect();
    assert!(topics.contains(&"result.upper"));
    assert!(topics.contains(&"result.len"));
}

#[test]
fn amoeba_inline_chain_publish() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.max_chain_depth(4);
        })
        .processor("sensor.*", |event, ctx| {
            let chained = TestEvent::new("stage2.enriched", &format!("enriched:{}", event.data));
            ctx.publish(chained);
            Ok(vec![])
        })
        .processor("stage2.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.final", &event.data)])
        });

    let ark = builder.build().expect("build");

    let input = TestEvent::new("sensor.raw", "data");
    let result = ark.process(input).expect("process");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "enriched:data");
}

#[test]
fn amoeba_inline_chain_depth_limit() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.max_chain_depth(3);
        })
        .processor("*", |event, ctx| {
            let chained = TestEvent::new("loop.event", &format!("loop:{}", event.data));
            ctx.publish(chained);
            Ok(vec![TestEvent::new("result.tick", &event.data)])
        });

    let ark = builder.build().expect("build");

    let input = TestEvent::new("loop.event", "start");
    let result = ark.process(input).expect("process");

    assert!(result.events.len() <= 5);
    assert!(!result.events.is_empty());
}

// ── Amoeba with Analysis ───────────────────────────────────

#[test]
fn amoeba_with_analysis_classify_confident() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("ingest.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.store_indexed(&event.data, &[("type", "entity")])?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let classification = ctx.classify(&embedding)?;
            let result_data = match &classification {
                Classification::Confident { label, score } => {
                    format!("confident:{}:{:.2}", label, score)
                }
                Classification::Uncertain { label, score } => {
                    format!("uncertain:{}:{:.2}", label, score)
                }
                Classification::Unknown => "unknown".to_string(),
            };
            Ok(vec![TestEvent::new("result.classification", &result_data)])
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("ingest.entity", "alpha"))
        .expect("ingest alpha");
    ark.process(TestEvent::new("ingest.entity", "beta"))
        .expect("ingest beta");

    let result = ark
        .process(TestEvent::new("query.classify", "alpha"))
        .expect("classify alpha");

    assert_eq!(result.events.len(), 1);
    let data = &result.events[0].data;
    assert!(
        data.starts_with("confident:alpha:"),
        "expected confident classification for identical input, got: {data}"
    );
}

#[test]
fn amoeba_with_analysis_classify_unknown() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("query.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            let classification = ctx.classify(&embedding)?;
            let tag = match classification {
                Classification::Confident { .. } => "confident",
                Classification::Uncertain { .. } => "uncertain",
                Classification::Unknown => "unknown",
            };
            Ok(vec![TestEvent::new("result.classification", tag)])
        });

    let ark = builder.build().expect("build");

    let result = ark
        .process(TestEvent::new("query.classify", "anything"))
        .expect("classify");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "unknown");
}

#[test]
fn amoeba_lookup_hit_avoids_classify() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        })
        .processor("ingest.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.store_indexed(&event.data, &[("name", &event.data)])?;
            Ok(vec![])
        })
        .processor("query.*", |event, ctx| {
            // Tier 1: exact lookup
            if let Some(hit) = ctx.lookup("name", &event.data)? {
                return Ok(vec![TestEvent::new(
                    "result.lookup",
                    &format!("lookup:{}", hit.id),
                )]);
            }
            // Tier 2: classify (only reached if lookup misses)
            let embedding = ctx.encode(&event.data)?;
            let classification = ctx.classify(&embedding)?;
            let tag = match classification {
                Classification::Confident { label, .. } => format!("classify:{label}"),
                Classification::Uncertain { label, .. } => format!("uncertain:{label}"),
                Classification::Unknown => "unknown".to_string(),
            };
            Ok(vec![TestEvent::new("result.classify", &tag)])
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("ingest.entity", "alice"))
        .expect("ingest");

    let result = ark
        .process(TestEvent::new("query.find", "alice"))
        .expect("query");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].topic, "result.lookup");
    assert_eq!(result.events[0].data, "lookup:alice");
}

#[test]
fn amoeba_with_graph_related_query() {
    let graph_factory = petgraph_factory();
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
            m.graph(GraphConfig {
                max_nodes: 1000,
                max_edges: 10000,
                factory: Some(graph_factory),
            });
        })
        .analysis(|a| {
            a.similarity_threshold(0.5);
        })
        .processor("build.*", |event, ctx| {
            let embedding = ctx.encode(&event.data)?;
            ctx.store_embedding(&event.data, &embedding)?;
            ctx.add_node(&event.data, event.data.as_bytes().to_vec())?;
            Ok(vec![])
        })
        .processor("link.*", |event, ctx| {
            let parts: Vec<&str> = event.data.split("->").collect();
            if parts.len() == 2 {
                ctx.add_edge(parts[0], parts[1], 1.0)?;
            }
            Ok(vec![])
        })
        .processor("query.neighbors", |event, ctx| {
            let neighbors = ctx.neighbors(&event.data)?;
            let result = neighbors.join(",");
            Ok(vec![TestEvent::new("result.neighbors", &result)])
        });

    let ark = builder.build().expect("build");

    ark.process(TestEvent::new("build.node", "alice")).unwrap();
    ark.process(TestEvent::new("build.node", "bob")).unwrap();
    ark.process(TestEvent::new("build.node", "charlie"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "alice->bob"))
        .unwrap();
    ark.process(TestEvent::new("link.edge", "bob->charlie"))
        .unwrap();

    let result = ark
        .process(TestEvent::new("query.neighbors", "alice"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "bob");

    let result = ark
        .process(TestEvent::new("query.neighbors", "bob"))
        .unwrap();
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "charlie");
}

#[test]
fn amoeba_bus_stats_track_events() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .processor("*", |_event, _ctx| Ok(vec![]));

    let ark = builder.build().expect("build");
    let _sub = ark.subscriber("*").expect("subscribe");

    ark.process(TestEvent::new("sensor.a", "1")).unwrap();
    ark.process(TestEvent::new("sensor.b", "2")).unwrap();
    ark.process(TestEvent::new("sensor.a", "3")).unwrap();

    let stats = ark.stats();
    assert!(stats.total_published >= 3);
}

#[test]
fn amoeba_contract_inline_always_hot() {
    // Inline mode requires AlwaysHot. Verify it works.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract());

    let ark = builder.build().expect("build with AlwaysHot");
    let result = ark.process(TestEvent::new("test.ping", "pong"));
    assert!(result.is_ok());
}

#[test]
fn amoeba_builder_rejects_non_always_hot_inline() {
    // Inline mode with KillAfter should fail.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::KillAfter(std::time::Duration::from_secs(60)),
            ..Contract::defaults()
        });

    let result = builder.build();
    assert!(result.is_err(), "Inline + KillAfter should fail to build");
}

#[test]
fn amoeba_builder_rejects_bridges_in_inline_mode() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .bridge("test", |b| {
            b.codec(Arc::new(DummyCodec));
            b.filter(Arc::new(|_: &TestEvent| true));
        });

    let result = builder.build();
    assert!(result.is_err(), "Inline mode should reject bridges");
}

struct DummyCodec;

impl qbara::traits::BridgeCodec<TestEvent> for DummyCodec {
    fn encode(&self, event: &TestEvent) -> Result<Vec<u8>, qbara::BoxError> {
        Ok(event.data.as_bytes().to_vec())
    }
    fn decode(&self, bytes: &[u8]) -> Result<TestEvent, qbara::BoxError> {
        Ok(TestEvent::new("decoded", &String::from_utf8_lossy(bytes)))
    }
}
