//! qBara quickstart: a Signal-only ark that classifies transactions
//! and routes them to either an approval or a review topic.
//!
//! Demonstrates the smallest end-to-end shape: define an Event, build
//! a QBara via QBaraBuilder, register a processor, process events,
//! observe the routed outputs.
//!
//! Usage: cargo run --example quickstart

use qbara::contract::{Contract, IdlePolicy};
use qbara::{Event, ExecutionModel, Priority, QBaraBuilder};

#[derive(Clone, Debug)]
struct Tx {
    topic: &'static str,
    amount_cents: u64,
}

impl Event for Tx {
    fn topic(&self) -> &'static str {
        self.topic
    }
    fn priority(&self) -> Priority {
        Priority::Normal
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut builder = QBaraBuilder::<Tx>::new();
    builder
        .execution(ExecutionModel::Inline)
        .contract(Contract {
            idle_policy: IdlePolicy::AlwaysHot,
            ..Contract::defaults()
        })
        .processor("tx.received", |tx, _ctx| {
            let next = if tx.amount_cents > 100_000 {
                "tx.review"
            } else {
                "tx.approved"
            };
            Ok(vec![Tx {
                topic: next,
                amount_cents: tx.amount_cents,
            }])
        });

    let ark = builder.build()?;

    for amount in [4_500_u64, 250_000, 38_000, 999_999] {
        let result = ark.process(Tx {
            topic: "tx.received",
            amount_cents: amount,
        })?;
        for emitted in &result.events {
            println!("{:>6}c -> {}", emitted.amount_cents, emitted.topic);
        }
    }

    Ok(())
}
