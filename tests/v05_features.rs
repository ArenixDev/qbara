//! Tests for v0.5 features: baggage propagation, TTL expiration, convenience
//! methods, OOD detection, and cache telemetry.

mod common;

use std::sync::Arc;

use qbara::config::GraphConfig;
use qbara::types::{Classification, JudgmentContext, Verdict};
use qbara::{ExecutionModel, QBaraBuilder};

use common::{
    inline_contract, petgraph_factory, HashMapPersistenceConfig, MockEncoderConfig, TestEvent,
};

// ── store_pair + lookup_nearest_pair ──

#[test]
fn store_pair_and_lookup() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("ingest.*", |event, ctx| {
            if event.data.starts_with("store:") {
                let payload = &event.data[6..];
                let emb = ctx.encode(payload)?;
                ctx.store_pair(payload, &emb, payload.as_bytes())?;
                return Ok(vec![TestEvent::new("result.stored", "ok")]);
            }
            if event.data.starts_with("query:") {
                let query_text = &event.data[6..];
                let emb = ctx.encode(query_text)?;
                let pairs = ctx.lookup_nearest_pair(&emb, 1)?;
                let label = if let Some((id, score, blob)) = pairs.first() {
                    let blob_str = String::from_utf8_lossy(blob);
                    format!("{id}:{score:.2}:{blob_str}")
                } else {
                    "none".into()
                };
                return Ok(vec![TestEvent::new("result.queried", &label)]);
            }
            Ok(vec![])
        });

    let ark = builder.build().unwrap();

    let _ = ark
        .process(TestEvent::new("ingest.raw", "store:hello_world"))
        .unwrap();

    let r = ark
        .process(TestEvent::new("ingest.raw", "query:hello_world"))
        .unwrap();
    assert_eq!(r.events.len(), 1);
    assert!(
        r.events[0].data.contains("hello_world"),
        "got: {}",
        r.events[0].data
    );
    assert!(
        r.events[0].data.contains("1.00"),
        "should have high similarity: {}",
        r.events[0].data
    );
}

// ── invalidate_subgraph ──

#[test]
fn invalidate_subgraph_deletes_reachable() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            m.persistence(Arc::new(HashMapPersistenceConfig));
            m.graph(GraphConfig {
                factory: Some(petgraph_factory()),
                ..GraphConfig::default()
            });
        })
        .processor("ingest.*", |event, ctx| {
            if event.data == "setup" {
                ctx.add_node("root", b"root_data".to_vec())?;
                ctx.add_node("child1", b"c1".to_vec())?;
                ctx.add_node("child2", b"c2".to_vec())?;
                ctx.add_edge("root", "child1", 1.0)?;
                ctx.add_edge("child1", "child2", 1.0)?;
                ctx.store_blob("root", b"root_blob")?;
                ctx.store_blob("child1", b"child1_blob")?;
                ctx.store_blob("child2", b"child2_blob")?;
                return Ok(vec![TestEvent::new("result.setup", "ok")]);
            }
            if event.data == "invalidate" {
                let deleted = ctx.invalidate_subgraph("root")?;
                return Ok(vec![TestEvent::new(
                    "result.invalidated",
                    &format!("deleted:{deleted}"),
                )]);
            }
            Ok(vec![])
        });

    let ark = builder.build().unwrap();
    let _ = ark.process(TestEvent::new("ingest.raw", "setup")).unwrap();
    let r = ark
        .process(TestEvent::new("ingest.raw", "invalidate"))
        .unwrap();
    assert_eq!(r.events.len(), 1);
    assert!(
        r.events[0].data.starts_with("deleted:3"),
        "should delete 3 entities, got: {}",
        r.events[0].data
    );
}

// ── retroactive_flag ──

#[test]
fn retroactive_flag_stores_indexed_field() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.persistence(Arc::new(HashMapPersistenceConfig));
        })
        .processor("ingest.*", |event, ctx| {
            if event.data == "flag" {
                ctx.store_indexed("entity1", &[("type", "document")])?;
                ctx.retroactive_flag("entity1", "reviewed")?;
                return Ok(vec![TestEvent::new("result.flagged", "ok")]);
            }
            Ok(vec![])
        });

    let ark = builder.build().unwrap();
    let r = ark.process(TestEvent::new("ingest.raw", "flag")).unwrap();
    assert_eq!(r.events.len(), 1);
    assert_eq!(r.events[0].data, "ok");
}

// ── baggage propagation (Chain 10) ──

#[test]
fn baggage_propagates_through_chain() {
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .signal(|s| {
            s.max_chain_depth(2);
        })
        .processor("ingest.raw", |event, ctx| {
            ctx.set_baggage("request_id", b"req-42".to_vec());
            // Use ctx.publish() to chain the event (Inline mode collects via deque)
            let _ = ctx.publish(TestEvent::new("ingest.step2", &event.data));
            Ok(vec![])
        })
        .processor("ingest.step2", |_event, ctx| {
            let req_id = ctx.get_baggage("request_id");
            let label = match req_id {
                Some(v) => String::from_utf8_lossy(&v).to_string(),
                None => "missing".into(),
            };
            Ok(vec![TestEvent::new("result.chain", &label)])
        });

    let ark = builder.build().unwrap();
    let r = ark.process(TestEvent::new("ingest.raw", "test")).unwrap();

    let chain_output: Vec<_> = r
        .events
        .iter()
        .filter(|e| e.topic == "result.chain")
        .collect();
    assert_eq!(chain_output.len(), 1);
    assert_eq!(
        chain_output[0].data, "req-42",
        "baggage should propagate through chain"
    );
}

// ── store_embedding_with_ttl (Chain 11) ──

#[test]
fn ttl_expiration_excludes_from_nearest() {
    use qbara::memory::hashmap_backend::HashMapBackend;
    use qbara::traits::PersistenceBackend;

    let backend = HashMapBackend::new();
    backend.store_embedding("permanent", &[1.0, 0.0]).unwrap();
    backend
        .store_embedding_with_ttl("expired", &[1.0, 0.0], 1)
        .unwrap();
    backend
        .store_embedding_with_ttl("future", &[0.9, 0.1], u64::MAX)
        .unwrap();

    let results = backend.nearest(&[1.0, 0.0], 10, None).unwrap();
    let ids: Vec<&str> = results.iter().map(|(id, _)| id.as_str()).collect();

    assert!(ids.contains(&"permanent"));
    assert!(ids.contains(&"future"));
    assert!(
        !ids.contains(&"expired"),
        "expired embedding should be excluded"
    );
}

#[test]
fn ttl_zero_means_no_expiry() {
    use qbara::memory::hashmap_backend::HashMapBackend;
    use qbara::traits::PersistenceBackend;

    let backend = HashMapBackend::new();
    backend
        .store_embedding_with_ttl("zero_ttl", &[1.0, 0.0], 0)
        .unwrap();

    let results = backend.nearest(&[1.0, 0.0], 10, None).unwrap();
    assert_eq!(results.len(), 1, "expires_at=0 means no expiry");
}

// ── OOD detection / max_embedding_distance (Chain 13) ──

#[test]
fn ood_detection_rejects_distant_verdict() {
    use qbara::config::{JudgmentConfig, JudgmentFallback, JudgmentValidation};
    use qbara::error::JudgmentError;
    use qbara::traits::JudgmentModel;

    struct AlwaysConfidentModel;
    impl JudgmentModel for AlwaysConfidentModel {
        fn decide(&self, _ctx: JudgmentContext) -> Result<Verdict, JudgmentError> {
            Ok(Verdict {
                label: "model_says_yes".into(),
                confidence: 0.99,
                reasoning: None,
            })
        }
        fn decide_unknown(&self, _embedding: &[f32]) -> Result<Verdict, JudgmentError> {
            Ok(Verdict {
                label: "model_says_yes".into(),
                confidence: 0.99,
                reasoning: None,
            })
        }
    }

    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.5,
        classifier: Some(Arc::new(|_event: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "test".into(),
                    score: 0.4,
                },
                JudgmentContext {
                    analysis_label: "test".into(),
                    analysis_score: 0.4,
                    query_embedding: vec![1.0],
                    neighbors: vec![],
                    nearest_distance: Some(0.8), // far from training data
                },
            ))
        })),
        verdict_mapper: Some(Arc::new(|verdict: Verdict, _e: &TestEvent| {
            TestEvent::new("results", &format!("judged:{}", verdict.label))
        })),
        fallback: JudgmentFallback::ReturnUncertain,
        validation: Some(JudgmentValidation {
            check_label_in_graph: false,
            max_embedding_distance: Some(0.5),
        }),
        ..JudgmentConfig::default()
    };

    let model = AlwaysConfidentModel;
    let event = TestEvent::new("test", "original");

    let result = qbara::judgment::escalation::escalate(&event, &config, Some(&model)).unwrap();

    // OOD check: nearest_distance (0.8) > max (0.5), so fallback returns original
    assert!(result.is_some());
    assert_eq!(result.unwrap().data, "original");
}

#[test]
fn ood_passes_when_distance_below_threshold() {
    use qbara::config::{JudgmentConfig, JudgmentFallback, JudgmentValidation};
    use qbara::error::JudgmentError;
    use qbara::traits::JudgmentModel;

    struct AlwaysConfidentModel;
    impl JudgmentModel for AlwaysConfidentModel {
        fn decide(&self, _ctx: JudgmentContext) -> Result<Verdict, JudgmentError> {
            Ok(Verdict {
                label: "model_says_yes".into(),
                confidence: 0.99,
                reasoning: None,
            })
        }
        fn decide_unknown(&self, _embedding: &[f32]) -> Result<Verdict, JudgmentError> {
            Ok(Verdict {
                label: "model_says_yes".into(),
                confidence: 0.99,
                reasoning: None,
            })
        }
    }

    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.5,
        classifier: Some(Arc::new(|_event: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "test".into(),
                    score: 0.4,
                },
                JudgmentContext {
                    analysis_label: "test".into(),
                    analysis_score: 0.4,
                    query_embedding: vec![1.0],
                    neighbors: vec![],
                    nearest_distance: Some(0.3), // close to training data
                },
            ))
        })),
        verdict_mapper: Some(Arc::new(|verdict: Verdict, _e: &TestEvent| {
            TestEvent::new("results", &format!("judged:{}", verdict.label))
        })),
        fallback: JudgmentFallback::ReturnUncertain,
        validation: Some(JudgmentValidation {
            check_label_in_graph: false,
            max_embedding_distance: Some(0.5),
        }),
        ..JudgmentConfig::default()
    };

    let model = AlwaysConfidentModel;
    let event = TestEvent::new("test", "original");

    let result = qbara::judgment::escalation::escalate(&event, &config, Some(&model)).unwrap();

    // Distance (0.3) < threshold (0.5), verdict accepted
    assert!(result.is_some());
    assert!(result.unwrap().data.contains("judged:model_says_yes"));
}

// ── Cache telemetry methods exist ──

#[test]
fn cache_telemetry_trait_methods() {
    use qbara::traits::DataTelemetry;

    struct TestTel {
        hits: std::sync::Mutex<Vec<u8>>,
        misses: std::sync::Mutex<u32>,
    }
    impl DataTelemetry for TestTel {
        fn report_result(&self, _topic: &str, _summary: &str) {}
        fn report_judgment_used(&self, _query_type: &str, _was_needed: bool) {}
        fn report_classification(&self, _label: &str, _confidence: f32, _judgment: bool) {}
        fn report_cache_hit(&self, tier: u8) {
            self.hits.lock().unwrap().push(tier);
        }
        fn report_cache_miss(&self) {
            *self.misses.lock().unwrap() += 1;
        }
    }

    let tel = TestTel {
        hits: std::sync::Mutex::new(Vec::new()),
        misses: std::sync::Mutex::new(0),
    };

    tel.report_cache_hit(0);
    tel.report_cache_hit(1);
    tel.report_cache_miss();

    assert_eq!(*tel.hits.lock().unwrap(), vec![0, 1]);
    assert_eq!(*tel.misses.lock().unwrap(), 1);
}
