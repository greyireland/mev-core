use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;

use mev_core::{
    Collector, CollectorStream, Engine, Executor, ExecutorMap, ReconnectingCollector, Strategy,
};
use tokio::sync::broadcast;
use tokio_stream::StreamExt;

/// Drain a running pipeline's tasks, failing if they don't all terminate — a
/// busy-looping task (the pre-fix `Closed` bug) would hang here.
async fn drain(mut set: tokio::task::JoinSet<()>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while set.join_next().await.is_some() {}
    })
    .await
    .expect("pipeline did not terminate — a task is busy-looping");
}

struct FiniteCollector(Vec<u64>);

#[async_trait]
impl Collector<u64> for FiniteCollector {
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, u64>> {
        Ok(Box::pin(tokio_stream::iter(self.0.clone())))
    }
}

struct PassStrategy;

#[async_trait]
impl Strategy<u64, u64> for PassStrategy {
    async fn process_event(&mut self, event: u64) -> Vec<u64> {
        vec![event]
    }
}

struct IdentityBuilder;

#[async_trait]
impl mev_core::BundleBuilder<u64, u64> for IdentityBuilder {
    async fn build(&self, signal: u64) -> Result<Vec<u64>> {
        Ok(vec![signal])
    }
}

struct CountExecutor(Arc<AtomicUsize>);

#[async_trait]
impl Executor<u64> for CountExecutor {
    async fn execute(&self, _action: u64) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// #1/#2: when the collector's stream ends, the close cascades and every task
/// exits cleanly instead of busy-looping on `Closed`.
#[tokio::test]
async fn pipeline_terminates_when_collector_ends() {
    let count = Arc::new(AtomicUsize::new(0));

    let mut engine: Engine<u64, u64, u64> = Engine::new();
    engine.add_collector(Box::new(FiniteCollector(vec![1, 2, 3])));
    engine.add_strategy(Box::new(PassStrategy));
    engine.add_builder(Box::new(IdentityBuilder));
    engine.add_executor(Box::new(CountExecutor(count.clone())));

    let set = engine.run().await.unwrap();
    drain(set).await;

    assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[derive(Clone)]
enum Action {
    Foo(u64),
    Bar(u64),
}

struct FanBuilder;

#[async_trait]
impl mev_core::BundleBuilder<u64, Action> for FanBuilder {
    async fn build(&self, signal: u64) -> Result<Vec<Action>> {
        // Even -> Foo, odd -> Bar.
        Ok(vec![if signal.is_multiple_of(2) {
            Action::Foo(signal)
        } else {
            Action::Bar(signal)
        }])
    }
}

struct Recorder(Arc<Mutex<Vec<u64>>>);

#[async_trait]
impl Executor<u64> for Recorder {
    async fn execute(&self, action: u64) -> Result<()> {
        self.0.lock().unwrap().push(action);
        Ok(())
    }
}

/// #3: with two executors behind `ExecutorMap`, each only handles the action
/// variant it accepts — no duplicate execution across the broadcast fan-out.
#[tokio::test]
async fn executor_map_routes_by_variant() {
    let foos = Arc::new(Mutex::new(Vec::new()));
    let bars = Arc::new(Mutex::new(Vec::new()));

    let foo_exec = ExecutorMap::new(
        Box::new(Recorder(foos.clone())),
        |a: Action| match a {
            Action::Foo(n) => Some(n),
            _ => None,
        },
    );
    let bar_exec = ExecutorMap::new(
        Box::new(Recorder(bars.clone())),
        |a: Action| match a {
            Action::Bar(n) => Some(n),
            _ => None,
        },
    );

    let mut engine: Engine<u64, u64, Action> = Engine::new();
    engine.add_collector(Box::new(FiniteCollector(vec![1, 2, 3, 4])));
    engine.add_strategy(Box::new(PassStrategy));
    engine.add_builder(Box::new(FanBuilder));
    engine.add_executor(Box::new(foo_exec));
    engine.add_executor(Box::new(bar_exec));

    let set = engine.run().await.unwrap();
    drain(set).await;

    let mut got_foos = foos.lock().unwrap().clone();
    let mut got_bars = bars.lock().unwrap().clone();
    got_foos.sort();
    got_bars.sort();
    assert_eq!(got_foos, vec![2, 4]);
    assert_eq!(got_bars, vec![1, 3]);
}

struct AsyncStrategy {
    tx: broadcast::Sender<u64>,
}

impl AsyncStrategy {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(16);
        Self { tx }
    }
}

#[async_trait]
impl Strategy<u64, u64> for AsyncStrategy {
    async fn process_event(&mut self, event: u64) -> Vec<u64> {
        // Produce the signal asynchronously (as a spawned search task would),
        // not via the return value.
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let _ = tx.send(event * 10);
        });
        vec![]
    }

    fn signal_stream(&mut self) -> Option<broadcast::Receiver<u64>> {
        Some(self.tx.subscribe())
    }
}

/// Strategy side channel: signals sent asynchronously (not returned from
/// process_event) still reach executors.
#[tokio::test]
async fn strategy_signal_stream_is_forwarded() {
    let got = Arc::new(Mutex::new(Vec::new()));

    let mut engine: Engine<u64, u64, u64> = Engine::new();
    engine.add_collector(Box::new(FiniteCollector(vec![1, 2, 3])));
    engine.add_strategy(Box::new(AsyncStrategy::new()));
    engine.add_builder(Box::new(IdentityBuilder));
    engine.add_executor(Box::new(Recorder(got.clone())));

    let set = engine.run().await.unwrap();
    drain(set).await;

    let mut vals = got.lock().unwrap().clone();
    vals.sort();
    assert_eq!(vals, vec![10, 20, 30]);
}

struct OneShot;

#[async_trait]
impl Collector<u64> for OneShot {
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, u64>> {
        Ok(Box::pin(tokio_stream::iter(vec![7])))
    }
}

/// ReconnectingCollector: a finite inner stream is resubscribed, so the wrapped
/// stream keeps producing across reconnects.
#[tokio::test]
async fn reconnecting_collector_resubscribes() {
    let rc = ReconnectingCollector::new(OneShot, Duration::from_millis(1));
    let stream = rc.get_event_stream().await.unwrap();
    let got: Vec<u64> = stream.take(3).collect().await;
    assert_eq!(got, vec![7, 7, 7]);
}
