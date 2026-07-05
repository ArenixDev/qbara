//! Query a qBara seed file using the three-tier cascade.
//!
//! Demonstrates: indexed lookup (Tier 1), embedding similarity (Tier 2),
//! and cross-role semantic search against real Arenix Reflex conversation data.
//!
//! Usage: cargo run --features persistence --example query_seed

use qbara::memory::sqlite::SqliteBackend;
use qbara::traits::PersistenceBackend;
use qbara::{HotConfig, WarmConfig};

fn preview(blob: &[u8], max_len: usize) -> (String, String) {
    let text = String::from_utf8_lossy(blob);
    let parsed: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
    let role = parsed["role"].as_str().unwrap_or("?").to_string();
    let content = parsed["content"].as_str().unwrap_or("");
    let truncated = if content.len() > max_len {
        format!("{}...", &content[..max_len])
    } else {
        content.to_string()
    };
    (role, truncated)
}

fn main() {
    let seed_path = "experiments/reflex_messages.qbara";

    println!("=== qBara Seed Query Experiment ===\n");
    println!("Loading seed: {seed_path}");

    // Build a dual-tier backend with the seed as the warm tier
    let config = SqliteBackend::dual(HotConfig::memory(), WarmConfig::file(seed_path));
    let store = config.build().expect("failed to open seed");

    println!("Entities: {}", store.entity_count());
    println!("Store size: {} bytes\n", store.size_bytes());

    // ── Tier 1: Indexed Lookup ──────────────────────────
    println!("--- Tier 1: Indexed Lookup ---");
    println!("Query: role = 'curated'\n");

    let curated_ids = store
        .query_indexed("role", "curated")
        .expect("query failed");
    println!("Found {} curated messages\n", curated_ids.len());

    for id in curated_ids.iter().take(3) {
        if let Some(blob) = store.load_blob(id).expect("load failed") {
            let (role, content) = preview(&blob, 120);
            println!("  [{}] [{}] {}", &id[..8], role, content);
        }
    }

    // ── Tier 2: Embedding Similarity ────────────────────
    println!("\n--- Tier 2: Embedding Similarity ---");
    println!("Anchor: first curated message -> find 5 most similar\n");

    if let Some(anchor_id) = curated_ids.first() {
        if let Some(anchor_vec) = store.load_embedding(anchor_id).expect("load failed") {
            if let Some(blob) = store.load_blob(anchor_id).expect("load failed") {
                let (_, content) = preview(&blob, 100);
                println!("  ANCHOR: {}\n", content);
            }

            let start = std::time::Instant::now();
            let similar = store.nearest(&anchor_vec, 6, None).expect("nearest failed");
            let elapsed = start.elapsed();

            println!(
                "  nearest() across {} embeddings in {:?}\n",
                store.entity_count(),
                elapsed
            );

            for (id, score) in &similar {
                if id == anchor_id {
                    continue;
                }
                if let Some(blob) = store.load_blob(id).expect("load failed") {
                    let (role, content) = preview(&blob, 90);
                    println!("  [{:.4}] [{}] {}", score, role, content);
                }
            }
        }
    }

    // ── Tier 2: Cross-role similarity ───────────────────
    println!("\n--- Tier 2: Cross-Role Similarity ---");
    println!("Anchor: most recent user message -> find similar across all roles\n");

    let user_ids = store.query_indexed("role", "user").expect("query failed");

    if let Some(user_id) = user_ids.last() {
        if let Some(user_vec) = store.load_embedding(user_id).expect("load failed") {
            if let Some(blob) = store.load_blob(user_id).expect("load failed") {
                let (_, content) = preview(&blob, 100);
                println!("  ANCHOR: {}\n", content);
            }

            let start = std::time::Instant::now();
            let similar = store.nearest(&user_vec, 6, None).expect("nearest failed");
            let elapsed = start.elapsed();

            println!("  nearest() in {:?}\n", elapsed);

            for (id, score) in &similar {
                if id == user_id {
                    continue;
                }
                if let Some(blob) = store.load_blob(id).expect("load failed") {
                    let (role, content) = preview(&blob, 90);
                    println!("  [{:.4}] [{}] {}", score, role, content);
                }
            }
        }
    }

    // ── Combined: semantic search within curated ────────
    println!("\n--- Combined: Semantic search within curated messages ---");
    println!("Strategy: find user message about qBara, then find nearest curated\n");

    let all_user_ids = store.query_indexed("role", "user").expect("query failed");
    let mut qbara_anchor: Option<String> = None;

    for uid in &all_user_ids {
        if let Some(blob) = store.load_blob(uid).expect("load failed") {
            let text = String::from_utf8_lossy(&blob);
            if text.contains("qBara") || text.contains("qBit") || text.contains("qbit") {
                let (_, content) = preview(&blob, 100);
                println!("  ANCHOR (user, mentions qBara): {}\n", content);
                qbara_anchor = Some(uid.clone());
                break;
            }
        }
    }

    if let Some(ref anchor_id) = qbara_anchor {
        if let Some(anchor_vec) = store.load_embedding(anchor_id).expect("load failed") {
            let similar = store
                .nearest(&anchor_vec, 20, None)
                .expect("nearest failed");
            let curated_set: std::collections::HashSet<String> =
                curated_ids.iter().cloned().collect();

            let mut shown = 0;
            for (id, score) in &similar {
                if curated_set.contains(id) && id != anchor_id {
                    if let Some(blob) = store.load_blob(id).expect("load failed") {
                        let (_, content) = preview(&blob, 100);
                        println!("  [{:.4}] [curated] {}", score, content);
                        shown += 1;
                        if shown >= 3 {
                            break;
                        }
                    }
                }
            }
            if shown == 0 {
                println!("  (no curated messages in top 20 similar)");
            }
        }
    } else {
        println!("  (no user message mentioning qBara found)");
    }

    println!("\n=== Done ===");
}
