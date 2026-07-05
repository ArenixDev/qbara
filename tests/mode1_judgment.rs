//! Mode 1 Positive Verification: Judgment layer.
//! Tests 54-64 from test plan.

mod common;

use std::sync::Arc;

use qbara::config::{JudgmentConfig, JudgmentFallback, JudgmentValidation};
use qbara::error::JudgmentError;
use qbara::judgment::escalation::escalate;
use qbara::traits::JudgmentModel;
use qbara::types::{Classification, JudgmentContext, Verdict};

use common::TestEvent;

struct FixedModel {
    confidence: f32,
}

impl JudgmentModel for FixedModel {
    fn decide(&self, ctx: JudgmentContext) -> Result<Verdict, JudgmentError> {
        Ok(Verdict {
            label: ctx.analysis_label,
            confidence: self.confidence,
            reasoning: None,
        })
    }
    fn decide_unknown(&self, _embedding: &[f32]) -> Result<Verdict, JudgmentError> {
        Ok(Verdict {
            label: "resolved-unknown".into(),
            confidence: self.confidence,
            reasoning: None,
        })
    }
}

fn make_context(label: &str, score: f32) -> JudgmentContext {
    JudgmentContext {
        analysis_label: label.into(),
        analysis_score: score,
        query_embedding: vec![1.0, 0.0],
        neighbors: vec![],
        nearest_distance: None,
    }
}

// ── Test 54: Confident classification, no escalation ──

#[test]
fn confident_classification_does_not_fire_judgment() {
    let config = JudgmentConfig::<TestEvent> {
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Confident {
                    label: "known".into(),
                    score: 0.99,
                },
                make_context("known", 0.99),
            ))
        })),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, None).unwrap();
    assert!(result.is_some());
    assert_eq!(result.unwrap().data, "original");
}

// ── Test 55: Uncertain, model decides, verdict mapped ──

#[test]
fn uncertain_escalates_to_model_and_maps_verdict() {
    let model = FixedModel { confidence: 0.95 };
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.8,
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "maybe".into(),
                    score: 0.5,
                },
                make_context("maybe", 0.5),
            ))
        })),
        verdict_mapper: Some(Arc::new(|verdict: Verdict, _e: &TestEvent| {
            TestEvent::new("result.judged", &format!("verdict:{}", verdict.label))
        })),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, Some(&model)).unwrap();
    assert!(result.is_some());
    let mapped = result.unwrap();
    assert_eq!(mapped.topic, "result.judged");
    assert!(mapped.data.contains("verdict:maybe"));
}

// ── Test 56: Unknown, decide_unknown called ──

#[test]
fn unknown_escalates_via_decide_unknown() {
    let model = FixedModel { confidence: 0.95 };
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.8,
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((Classification::Unknown, make_context("", 0.0)))
        })),
        verdict_mapper: Some(Arc::new(|verdict: Verdict, _e: &TestEvent| {
            TestEvent::new("result.judged", &verdict.label)
        })),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, Some(&model)).unwrap();
    assert!(result.is_some());
    assert_eq!(result.unwrap().data, "resolved-unknown");
}

// ── Test 57: Classifier returns None, passthrough ──

#[test]
fn classifier_returns_none_passes_through() {
    let config = JudgmentConfig::<TestEvent> {
        classifier: Some(Arc::new(|_e: &TestEvent| None)),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, None).unwrap();
    assert_eq!(result.unwrap().data, "original");
}

// ── Test 58: Above confidence threshold, verdict accepted ──

#[test]
fn above_confidence_threshold_accepts_verdict() {
    let model = FixedModel { confidence: 0.95 };
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.8,
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "test".into(),
                    score: 0.5,
                },
                make_context("test", 0.5),
            ))
        })),
        verdict_mapper: Some(Arc::new(|v: Verdict, _e: &TestEvent| {
            TestEvent::new("result", &format!("accepted:{:.2}", v.confidence))
        })),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, Some(&model)).unwrap();
    assert!(result.unwrap().data.contains("accepted:0.95"));
}

// ── Test 59: Below confidence threshold, fallback applied ──

#[test]
fn below_confidence_threshold_triggers_fallback() {
    let model = FixedModel { confidence: 0.3 };
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.8,
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "test".into(),
                    score: 0.5,
                },
                make_context("test", 0.5),
            ))
        })),
        verdict_mapper: Some(Arc::new(|_v: Verdict, _e: &TestEvent| {
            TestEvent::new("result", "should-not-reach")
        })),
        fallback: JudgmentFallback::ReturnUncertain,
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, Some(&model)).unwrap();
    // Fallback returns original unchanged
    assert_eq!(result.unwrap().data, "original");
}

// ── Test 60: Fallback ReturnUncertain ──

#[test]
fn fallback_return_uncertain_passes_original() {
    let event = TestEvent::new("test", "keep-me");
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 1.0, // impossible to meet
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "x".into(),
                    score: 0.5,
                },
                make_context("x", 0.5),
            ))
        })),
        fallback: JudgmentFallback::ReturnUncertain,
        ..JudgmentConfig::default()
    };

    let model = FixedModel { confidence: 0.5 };
    let result = escalate(&event, &config, Some(&model)).unwrap();
    assert_eq!(result.unwrap().data, "keep-me");
}

// ── Test 61: Fallback Kill returns error ──

#[test]
fn fallback_kill_returns_error() {
    let event = TestEvent::new("test", "data");
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 1.0,
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "x".into(),
                    score: 0.5,
                },
                make_context("x", 0.5),
            ))
        })),
        fallback: JudgmentFallback::Kill,
        ..JudgmentConfig::default()
    };

    let model = FixedModel { confidence: 0.5 };
    let result = escalate(&event, &config, Some(&model));
    assert!(result.is_err());
}

// ── Test 62: Fallback Custom handler called ──

#[test]
fn fallback_custom_handler_called() {
    let handler_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let handler_called_clone = Arc::clone(&handler_called);

    let event = TestEvent::new("test", "data");
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 1.0,
        classifier: Some(Arc::new(|_e: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "x".into(),
                    score: 0.5,
                },
                make_context("x", 0.5),
            ))
        })),
        fallback: JudgmentFallback::Custom(Arc::new(move |_ctx| {
            handler_called_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(Verdict {
                label: "custom".into(),
                confidence: 1.0,
                reasoning: None,
            })
        })),
        ..JudgmentConfig::default()
    };

    let model = FixedModel { confidence: 0.5 };
    let _ = escalate(&event, &config, Some(&model));
    assert!(handler_called.load(std::sync::atomic::Ordering::SeqCst));
}

// ── Test 63: OOD rejects distant verdict ──

#[test]
fn ood_nearest_distance_exceeds_max_triggers_fallback() {
    let model = FixedModel { confidence: 0.99 };
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.5,
        classifier: Some(Arc::new(|_e: &TestEvent| {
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
                    nearest_distance: Some(0.8), // far
                },
            ))
        })),
        verdict_mapper: Some(Arc::new(|v: Verdict, _e: &TestEvent| {
            TestEvent::new("result", &format!("judged:{}", v.label))
        })),
        fallback: JudgmentFallback::ReturnUncertain,
        validation: Some(JudgmentValidation {
            check_label_in_graph: false,
            max_embedding_distance: Some(0.5),
        }),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, Some(&model)).unwrap();
    assert_eq!(result.unwrap().data, "original"); // fallback, not verdict
}

// ── Test 64: OOD passes when within threshold ──

#[test]
fn ood_nearest_distance_within_threshold_accepts_verdict() {
    let model = FixedModel { confidence: 0.99 };
    let config = JudgmentConfig::<TestEvent> {
        confidence_threshold: 0.5,
        classifier: Some(Arc::new(|_e: &TestEvent| {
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
                    nearest_distance: Some(0.3), // close
                },
            ))
        })),
        verdict_mapper: Some(Arc::new(|v: Verdict, _e: &TestEvent| {
            TestEvent::new("result", &format!("judged:{}", v.label))
        })),
        fallback: JudgmentFallback::ReturnUncertain,
        validation: Some(JudgmentValidation {
            check_label_in_graph: false,
            max_embedding_distance: Some(0.5),
        }),
        ..JudgmentConfig::default()
    };

    let event = TestEvent::new("test", "original");
    let result = escalate(&event, &config, Some(&model)).unwrap();
    assert!(result.unwrap().data.contains("judged:test"));
}
