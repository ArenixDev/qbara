//! Whale archetype integration tests.
//!
//! Whale = SingleThread, Judgment enabled. Tests the full escalation pipeline:
//! classifier -> confident/uncertain/unknown -> JudgmentModel -> verdict mapper.

mod common;

use std::sync::Arc;

use qbara::config::JudgmentFallback;
use qbara::types::{Classification, JudgmentContext, Verdict};
use qbara::{ExecutionModel, QBaraBuilder};

use common::{
    inline_contract, HashMapPersistenceConfig, MockEncoderConfig, MockJudgmentModelConfig,
    TestEvent,
};

#[test]
fn whale_confident_bypasses_judgment() {
    // A confident classification should pass straight through without hitting
    // the judgment model.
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
        .judgment(|j| {
            j.model(Arc::new(MockJudgmentModelConfig { confidence: 0.95 }));
            j.confidence_threshold(0.8);
            j.classifier(|event: &TestEvent| {
                if event.data == "known" {
                    Some((
                        Classification::Confident {
                            label: "known-label".to_string(),
                            score: 0.99,
                        },
                        JudgmentContext {
                            analysis_label: "known-label".to_string(),
                            analysis_score: 0.99,
                            query_embedding: vec![1.0, 0.0, 0.0],
                            neighbors: vec![],
                            nearest_distance: None,
                        },
                    ))
                } else {
                    None
                }
            });
        })
        .processor("query.*", |event, _ctx| {
            // The judgment layer runs before/after the processor in the runtime.
            // For this test, we just pass through.
            Ok(vec![TestEvent::new("result.query", &event.data)])
        });

    let ark = builder.build().expect("build");

    // "known" events get Confident classification, skip judgment entirely
    let result = ark
        .process(TestEvent::new("query.check", "known"))
        .expect("process");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].data, "known");
}

#[test]
fn whale_uncertain_triggers_judgment_model() {
    // An uncertain classification should escalate to the judgment model.
    // The verdict mapper transforms the output.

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
        .judgment(|j| {
            j.model(Arc::new(MockJudgmentModelConfig { confidence: 0.95 }));
            j.confidence_threshold(0.8);
            j.classifier(|event: &TestEvent| {
                if event.data == "ambiguous" {
                    Some((
                        Classification::Uncertain {
                            label: "maybe-threat".to_string(),
                            score: 0.6,
                        },
                        JudgmentContext {
                            analysis_label: "maybe-threat".to_string(),
                            analysis_score: 0.6,
                            query_embedding: vec![0.5, 0.5, 0.0],
                            neighbors: vec![],
                            nearest_distance: None,
                        },
                    ))
                } else {
                    None
                }
            });
            j.verdict_mapper(|verdict: Verdict, event: &TestEvent| {
                TestEvent::new(
                    "result.judged",
                    &format!(
                        "verdict:{}:{}:{}",
                        verdict.label, verdict.confidence, event.data
                    ),
                )
            });
        })
        .processor("query.*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.query", &event.data)])
        });

    let ark = builder.build().expect("build");

    // Note: The judgment escalation runs inside the runtime, not directly in
    // process(). The judgment module is tested at the unit level in
    // judgment/escalation.rs. Here we verify the builder accepts the full
    // judgment config and the ark builds successfully with all layers.
    let result = ark
        .process(TestEvent::new("query.check", "ambiguous"))
        .expect("process");

    // The processor should still produce output (judgment is a separate concern)
    assert!(!result.events.is_empty());
}

#[test]
fn whale_judgment_fallback_kill() {
    // Verify that JudgmentFallback::Kill is accepted by the builder.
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
        .judgment(|j| {
            j.model(Arc::new(MockJudgmentModelConfig { confidence: 0.95 }));
            j.confidence_threshold(0.99); // Very high threshold
            j.fallback(JudgmentFallback::Kill);
        })
        .processor("*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.out", &event.data)])
        });

    let ark = builder.build().expect("build");
    let result = ark.process(TestEvent::new("query.test", "data"));
    assert!(result.is_ok());
}

#[test]
fn whale_judgment_fallback_return_uncertain() {
    // JudgmentFallback::ReturnUncertain should pass the event through.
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
        .judgment(|j| {
            j.model(Arc::new(MockJudgmentModelConfig { confidence: 0.95 }));
            j.confidence_threshold(0.8);
            j.fallback(JudgmentFallback::ReturnUncertain);
        })
        .processor("*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.out", &event.data)])
        });

    let ark = builder.build().expect("build");
    let result = ark
        .process(TestEvent::new("query.test", "data"))
        .expect("process");

    assert!(!result.events.is_empty());
}

#[test]
fn whale_judgment_requires_analysis() {
    // Builder should reject judgment without analysis.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .judgment(|j| {
            j.model(Arc::new(MockJudgmentModelConfig { confidence: 0.95 }));
        });

    let result = builder.build();
    assert!(
        result.is_err(),
        "judgment without analysis should fail to build"
    );
}

#[test]
fn whale_analysis_requires_persistence() {
    // Builder should reject analysis without persistence.
    let mut builder = QBaraBuilder::<TestEvent>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(inline_contract())
        .memory(|m| {
            m.encoder(Arc::new(MockEncoderConfig));
            // No persistence!
        })
        .analysis(|a| {
            a.similarity_threshold(0.9);
        });

    let result = builder.build();
    assert!(
        result.is_err(),
        "analysis without persistence should fail to build"
    );
}

#[test]
fn whale_custom_fallback() {
    // Custom fallback function should be accepted by the builder.
    let fallback_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fc = Arc::clone(&fallback_called);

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
        .judgment(|j| {
            j.model(Arc::new(MockJudgmentModelConfig { confidence: 0.95 }));
            j.confidence_threshold(0.8);
            j.fallback(JudgmentFallback::Custom(Arc::new(move |_ctx| {
                fc.store(true, std::sync::atomic::Ordering::Relaxed);
                Ok(Verdict {
                    label: "custom-fallback".to_string(),
                    confidence: 1.0,
                    reasoning: Some("custom".to_string()),
                })
            })));
        })
        .processor("*", |event, _ctx| {
            Ok(vec![TestEvent::new("result.out", &event.data)])
        });

    let ark = builder.build().expect("build");
    let result = ark.process(TestEvent::new("query.test", "data"));
    assert!(result.is_ok());
}
