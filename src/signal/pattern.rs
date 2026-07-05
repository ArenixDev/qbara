/// Compile a topic pattern string into a filter closure.
///
/// Rules:
/// - `"*"` matches all topics
/// - `"foo.*"` is a prefix match (matches any topic starting with `"foo."`)
/// - Anything else is an exact match
pub fn compile_pattern(pattern: &str) -> Box<dyn Fn(&str) -> bool + Send + Sync> {
    if pattern == "*" {
        Box::new(|_: &str| true)
    } else if let Some(prefix) = pattern.strip_suffix(".*") {
        let prefix_dot = format!("{prefix}.");
        Box::new(move |topic: &str| topic.starts_with(&prefix_dot))
    } else {
        let exact = pattern.to_string();
        Box::new(move |topic: &str| topic == exact)
    }
}

/// Resolve a topic against a list of pattern configs.
/// Most-specific-wins: exact match > longest prefix > default index (returns None).
pub fn resolve_topic_config(topic: &str, patterns: &[(String, usize)]) -> Option<usize> {
    let mut best: Option<(usize, usize)> = None; // (pattern_length, config_index)
    let mut exact_match: Option<usize> = None;

    for (pattern, idx) in patterns {
        if pattern == topic {
            exact_match = Some(*idx);
        } else if let Some(prefix) = pattern.strip_suffix(".*") {
            let prefix_dot = format!("{prefix}.");
            if topic.starts_with(&prefix_dot) {
                let len = prefix.len();
                if best.map_or(true, |(best_len, _)| len > best_len) {
                    best = Some((len, *idx));
                }
            }
        }
    }

    exact_match.or(best.map(|(_, idx)| idx))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_matches_all() {
        let f = compile_pattern("*");
        assert!(f("anything"));
        assert!(f("foo.bar"));
        assert!(f(""));
    }

    #[test]
    fn prefix_match() {
        let f = compile_pattern("ingest.*");
        assert!(f("ingest.raw"));
        assert!(f("ingest.raw.batch"));
        assert!(!f("ingest"));
        assert!(!f("results.verdict"));
    }

    #[test]
    fn exact_match() {
        let f = compile_pattern("ingest.raw");
        assert!(f("ingest.raw"));
        assert!(!f("ingest.raw.batch"));
        assert!(!f("ingest"));
    }

    #[test]
    fn resolve_most_specific() {
        let patterns = vec![("ingest.*".to_string(), 0), ("ingest.raw".to_string(), 1)];
        assert_eq!(resolve_topic_config("ingest.raw", &patterns), Some(1));
        assert_eq!(resolve_topic_config("ingest.other", &patterns), Some(0));
        assert_eq!(resolve_topic_config("results.verdict", &patterns), None);
    }
}
