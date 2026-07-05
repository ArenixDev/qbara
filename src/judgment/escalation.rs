use crate::config::{JudgmentConfig, JudgmentFallback, JudgmentValidation};
use crate::error::JudgmentError;
use crate::event::Event;
use crate::traits::JudgmentModel;
use crate::types::{Classification, JudgmentContext, Verdict};

/// Run the judgment escalation pipeline on a processor result event.
/// Returns the (possibly replaced) event, or None if the event should be dropped.
pub fn escalate<T: Event>(
    event: &T,
    judgment_config: &JudgmentConfig<T>,
    model: Option<&dyn JudgmentModel>,
) -> Result<Option<T>, JudgmentError> {
    // Step 1: Call the classifier closure
    let classification = judgment_config.classifier.as_ref().map(|c| c(event));

    // Step 2: If classifier returns None, pass through (no judgment needed)
    let (classification, context) = match classification {
        None => return Ok(Some(event.clone())),
        Some(None) => return Ok(Some(event.clone())),
        Some(Some(pair)) => pair,
    };

    match classification {
        // Step 3: Confident classification, no escalation needed
        Classification::Confident { .. } => Ok(Some(event.clone())),

        // Step 4: Uncertain classification, escalate via model
        Classification::Uncertain { label: _, score: _ } => {
            let model = model.ok_or(JudgmentError::ModelUnavailable)?;
            let verdict = model.decide(context.clone())?;

            // Apply confidence threshold check
            if verdict.confidence < judgment_config.confidence_threshold {
                return apply_fallback(event, &judgment_config.fallback, context);
            }

            // Chain 13: OOD check via max_embedding_distance
            if let Some(ref validation) = judgment_config.validation {
                if let (Some(max_dist), Some(actual_dist)) =
                    (validation.max_embedding_distance, context.nearest_distance)
                {
                    if actual_dist > max_dist {
                        return apply_fallback(event, &judgment_config.fallback, context);
                    }
                }
            }

            // Apply verdict_mapper if configured
            let result_event = if let Some(ref mapper) = judgment_config.verdict_mapper {
                mapper(verdict.clone(), event)
            } else {
                event.clone()
            };

            // Apply validation if configured
            if let Some(ref validation) = judgment_config.validation {
                validate_verdict(&verdict, validation)?;
            }

            Ok(Some(result_event))
        }

        // Step 5: Unknown classification, escalate via model
        Classification::Unknown => {
            let model = model.ok_or(JudgmentError::ModelUnavailable)?;
            let verdict = model.decide_unknown(&context.query_embedding)?;

            // Apply confidence threshold check
            if verdict.confidence < judgment_config.confidence_threshold {
                return apply_fallback(event, &judgment_config.fallback, context);
            }

            // Chain 13: OOD check via max_embedding_distance
            if let Some(ref validation) = judgment_config.validation {
                if let (Some(max_dist), Some(actual_dist)) =
                    (validation.max_embedding_distance, context.nearest_distance)
                {
                    if actual_dist > max_dist {
                        return apply_fallback(event, &judgment_config.fallback, context);
                    }
                }
            }

            // Apply verdict_mapper if configured
            let result_event = if let Some(ref mapper) = judgment_config.verdict_mapper {
                mapper(verdict.clone(), event)
            } else {
                event.clone()
            };

            // Apply validation if configured
            if let Some(ref validation) = judgment_config.validation {
                validate_verdict(&verdict, validation)?;
            }

            Ok(Some(result_event))
        }
    }
}

/// Apply the configured fallback strategy when a verdict does not meet the
/// confidence threshold.
fn apply_fallback<T: Event>(
    event: &T,
    fallback: &JudgmentFallback,
    context: JudgmentContext,
) -> Result<Option<T>, JudgmentError> {
    match fallback {
        JudgmentFallback::ReturnUncertain => {
            // Pass through the original event unchanged
            Ok(Some(event.clone()))
        }
        JudgmentFallback::Kill => Err(JudgmentError::ValidationFailed {
            reason: "judgment fallback: kill".to_string(),
        }),
        JudgmentFallback::EscalateViaBridge { bridge_name: _ } => {
            // Bridge escalation is handled at the runtime level. At the
            // judgment layer we pass the event through so the runtime can
            // detect the escalation condition and route accordingly.
            Ok(Some(event.clone()))
        }
        JudgmentFallback::Custom(f) => {
            // Call the custom fallback function with the judgment context
            let _verdict = f(context)?;
            // Custom fallback returned a verdict successfully; pass through
            // the original event. The deployer's custom function can log,
            // record metrics, or trigger side effects as needed.
            Ok(Some(event.clone()))
        }
    }
}

/// Validate a verdict against the configured validation rules.
fn validate_verdict(
    verdict: &Verdict,
    validation: &JudgmentValidation,
) -> Result<(), JudgmentError> {
    // check_label_in_graph: full graph traversal is done at the runtime level.
    // At the judgment layer we validate the label is non-empty as a precondition.
    if validation.check_label_in_graph && verdict.label.is_empty() {
        return Err(JudgmentError::ValidationFailed {
            reason: "verdict label is empty; cannot check in graph".to_string(),
        });
    }

    // max_embedding_distance: OOD detection is now handled earlier in the
    // escalation pipeline (Chain 13) using context.nearest_distance. The
    // validate_verdict function no longer checks embedding distance.

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[derive(Clone, Debug)]
    struct TestEvent {
        data: String,
    }

    impl crate::event::Event for TestEvent {
        fn topic(&self) -> &'static str {
            "test"
        }
    }

    #[test]
    fn escalate_no_classifier_passes_through() {
        let config = JudgmentConfig::<TestEvent>::default();
        let event = TestEvent {
            data: "hello".to_string(),
        };
        let result = escalate(&event, &config, None).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().data, "hello");
    }

    #[test]
    fn escalate_classifier_returns_none_passes_through() {
        let mut config = JudgmentConfig::<TestEvent>::default();
        config.classifier = Some(Arc::new(|_event: &TestEvent| None));
        let event = TestEvent {
            data: "hello".to_string(),
        };
        let result = escalate(&event, &config, None).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn escalate_confident_passes_through() {
        let mut config = JudgmentConfig::<TestEvent>::default();
        config.classifier = Some(Arc::new(|_event: &TestEvent| {
            Some((
                Classification::Confident {
                    label: "known".to_string(),
                    score: 0.99,
                },
                JudgmentContext {
                    analysis_label: "known".to_string(),
                    analysis_score: 0.99,
                    query_embedding: vec![1.0, 0.0],
                    neighbors: vec![],
                    nearest_distance: None,
                },
            ))
        }));
        let event = TestEvent {
            data: "hello".to_string(),
        };
        let result = escalate(&event, &config, None).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn escalate_uncertain_no_model_returns_error() {
        let mut config = JudgmentConfig::<TestEvent>::default();
        config.classifier = Some(Arc::new(|_event: &TestEvent| {
            Some((
                Classification::Uncertain {
                    label: "maybe".to_string(),
                    score: 0.5,
                },
                JudgmentContext {
                    analysis_label: "maybe".to_string(),
                    analysis_score: 0.5,
                    query_embedding: vec![1.0, 0.0],
                    neighbors: vec![],
                    nearest_distance: None,
                },
            ))
        }));
        let event = TestEvent {
            data: "hello".to_string(),
        };
        let result = escalate(&event, &config, None);
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err(),
            JudgmentError::ModelUnavailable
        ));
    }

    #[test]
    fn fallback_kill_returns_error() {
        let event = TestEvent {
            data: "hello".to_string(),
        };
        let context = JudgmentContext {
            analysis_label: "test".to_string(),
            analysis_score: 0.5,
            query_embedding: vec![],
            neighbors: vec![],
            nearest_distance: None,
        };
        let result = apply_fallback(&event, &JudgmentFallback::Kill, context);
        assert!(result.is_err());
    }

    #[test]
    fn fallback_return_uncertain_passes_through() {
        let event = TestEvent {
            data: "hello".to_string(),
        };
        let context = JudgmentContext {
            analysis_label: "test".to_string(),
            analysis_score: 0.5,
            query_embedding: vec![],
            neighbors: vec![],
            nearest_distance: None,
        };
        let result = apply_fallback(&event, &JudgmentFallback::ReturnUncertain, context).unwrap();
        assert!(result.is_some());
    }

    #[test]
    fn validate_empty_label_fails() {
        let verdict = Verdict {
            label: String::new(),
            confidence: 0.9,
            reasoning: None,
        };
        let validation = JudgmentValidation {
            check_label_in_graph: true,
            max_embedding_distance: None,
        };
        let result = validate_verdict(&verdict, &validation);
        assert!(result.is_err());
    }

    #[test]
    fn validate_verdict_ignores_embedding_distance() {
        // OOD detection via max_embedding_distance is now handled in Chain 13
        // (before the verdict mapper), not in validate_verdict. The validation
        // function should pass regardless of confidence when only
        // max_embedding_distance is configured.
        let verdict = Verdict {
            label: "test".to_string(),
            confidence: 0.3,
            reasoning: None,
        };
        let validation = JudgmentValidation {
            check_label_in_graph: false,
            max_embedding_distance: Some(0.5),
        };
        let result = validate_verdict(&verdict, &validation);
        assert!(result.is_ok());
    }
}
