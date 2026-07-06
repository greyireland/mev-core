//! Minimal end-to-end pipeline, pure core (no `evm` feature needed).
//!
//! Run with: `cargo run --example minimal`
//!
//! Demonstrates the four stages wired together:
//! `PriceCollector -> ThresholdStrategy -> EchoBuilder -> LogExecutor`.

use anyhow::Result;
use async_trait::async_trait;

use mev_core::{BundleBuilder, Collector, CollectorStream, Engine, Executor, Strategy};

/// Event: a price tick.
#[derive(Debug, Clone)]
struct Tick(u64);

/// Signal: strategy decided this tick is worth acting on.
#[derive(Debug, Clone)]
struct Signal(u64);

/// Action: the sendable payload.
#[derive(Debug, Clone)]
struct Order(u64);

/// Collector: emits a few ticks then stops.
struct PriceCollector;

#[async_trait]
impl Collector<Tick> for PriceCollector {
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, Tick>> {
        let stream = tokio_stream::iter(vec![Tick(10), Tick(150), Tick(30), Tick(200)]);
        Ok(Box::pin(stream))
    }
}

/// Strategy: only ticks above a threshold become opportunities.
struct ThresholdStrategy {
    threshold: u64,
}

#[async_trait]
impl Strategy<Tick, Signal> for ThresholdStrategy {
    async fn process_event(&mut self, event: Tick) -> Vec<Signal> {
        if event.0 > self.threshold {
            vec![Signal(event.0)]
        } else {
            vec![]
        }
    }
}

/// Builder: turns a signal into an order (channel/gas/nonce would go here).
struct EchoBuilder;

#[async_trait]
impl BundleBuilder<Signal, Order> for EchoBuilder {
    async fn build(&self, opportunity: Signal) -> Result<Vec<Order>> {
        Ok(vec![Order(opportunity.0)])
    }
}

/// Executor: pure IO sink.
struct LogExecutor;

#[async_trait]
impl Executor<Order> for LogExecutor {
    async fn execute(&self, action: Order) -> Result<()> {
        println!("executed order: {}", action.0);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut engine: Engine<Tick, Signal, Order> = Engine::new();
    engine.add_collector(Box::new(PriceCollector));
    engine.add_strategy(Box::new(ThresholdStrategy { threshold: 100 }));
    engine.add_builder(Box::new(EchoBuilder));
    engine.add_executor(Box::new(LogExecutor));

    let mut set = engine.run().await?;

    // Let the pipeline drain, then stop. Expect orders 150 and 200 to print.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    set.shutdown().await;
    Ok(())
}
