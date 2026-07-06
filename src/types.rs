use std::pin::Pin;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use log::warn;
use tokio::sync::broadcast;
use tokio_stream::{Stream, StreamExt};

/// A stream of events emitted by a [`Collector`].
pub type CollectorStream<'a, E> = Pin<Box<dyn Stream<Item = E> + Send + 'a>>;

/// A source of events (mempool txs, new blocks, pool updates, ...).
///
/// Unchanged from the classic pattern, so existing collectors port over
/// directly.
#[async_trait]
pub trait Collector<E>: Send + Sync {
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, E>>;
}

/// The core decision logic.
///
/// A strategy consumes an event and emits zero or more *signals*. A signal is
/// already priced and already decided — the strategy has determined this is
/// worth doing. It carries no execution details (channel, gas, nonce, bid);
/// those belong to the [`BundleBuilder`].
///
/// `process_event` returns a `Vec` because a single event (e.g. one victim tx)
/// can yield several signals along different paths.
#[async_trait]
pub trait Strategy<E, S>: Send + Sync {
    /// Sync initial state if needed, usually by fetching onchain data.
    async fn sync_state(&mut self) -> Result<()> {
        Ok(())
    }

    async fn process_event(&mut self, event: E) -> Vec<S>;

    /// Optional side channel for signals produced *asynchronously* — from a
    /// background search task spawned inside `process_event`, a timer, or
    /// another source — rather than returned synchronously. The engine forwards
    /// whatever arrives here into the signal stream. Return a subscriber to an
    /// internal `broadcast::Sender<S>` the strategy sends on; the default is no
    /// side channel.
    fn signal_stream(&mut self) -> Option<broadcast::Receiver<S>> {
        None
    }
}

/// Turns a signal into sendable actions.
///
/// This is where channel selection, gas / nonce / bid pricing, and bundle
/// packing live — the work that otherwise leaks into strategies. One signal
/// may fan out to multiple actions (e.g. the same bundle sent to several
/// channels).
#[async_trait]
pub trait BundleBuilder<S, A>: Send + Sync {
    async fn build(&self, signal: S) -> Result<Vec<A>>;
}

/// Executes an action by sending it to a venue / private channel. Pure IO — it
/// does not construct transactions or compute gas.
#[async_trait]
pub trait Executor<A>: Send + Sync {
    async fn execute(&self, action: A) -> Result<()>;
}

// --- Routing adapters ---
//
// The engine broadcasts one unified `E` / `S` / `A` type to every component of
// each stage. These adapters let a component that speaks a narrower type plug
// into the unified stream: a `Fn` maps the unified type to the component's own,
// returning `None` to skip messages that aren't for it. This is how a bundle
// bound for the `Razor` channel reaches only the razor executor, even though
// every executor sees every action. (Modeled on artemis-core's
// `CollectorMap` / `ExecutorMap`.)

/// Wraps a [`Collector`] so its stream never ends: when the inner stream
/// finishes or fails to open, it waits `backoff` and reconnects. Use this for
/// long-lived sources (mempool / block subscriptions) where the underlying
/// connection can drop. Do *not* use it for finite sources (e.g. historical
/// replay) that are meant to end.
pub struct ReconnectingCollector<C> {
    collector: C,
    backoff: Duration,
}

impl<C> ReconnectingCollector<C> {
    pub fn new(collector: C, backoff: Duration) -> Self {
        Self { collector, backoff }
    }
}

#[async_trait]
impl<E, C> Collector<E> for ReconnectingCollector<C>
where
    E: Send + 'static,
    C: Collector<E>,
{
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, E>> {
        let collector = &self.collector;
        let backoff = self.backoff;
        let stream = async_stream::stream! {
            loop {
                match collector.get_event_stream().await {
                    Ok(mut inner) => {
                        while let Some(event) = inner.next().await {
                            yield event;
                        }
                        warn!("collector stream ended, reconnecting in {:?}", backoff);
                    }
                    Err(e) => warn!("collector connect failed: {}, retrying in {:?}", e, backoff),
                }
                tokio::time::sleep(backoff).await;
            }
        };
        Ok(Box::pin(stream))
    }
}

/// Adapts a [`Collector`] of `E1` into one of `E2` by mapping each event.
pub struct CollectorMap<E, F> {
    collector: Box<dyn Collector<E>>,
    f: F,
}

impl<E, F> CollectorMap<E, F> {
    pub fn new(collector: Box<dyn Collector<E>>, f: F) -> Self {
        Self { collector, f }
    }
}

#[async_trait]
impl<E1, E2, F> Collector<E2> for CollectorMap<E1, F>
where
    E1: Send + Sync + 'static,
    E2: Send + Sync + 'static,
    F: Fn(E1) -> E2 + Send + Sync + Clone + 'static,
{
    async fn get_event_stream(&self) -> Result<CollectorStream<'_, E2>> {
        let stream = self.collector.get_event_stream().await?;
        let f = self.f.clone();
        Ok(Box::pin(stream.map(f)))
    }
}

/// Adapts a [`BundleBuilder`] that consumes `S2` into one consuming `S1`,
/// filtering with `Fn(S1) -> Option<S2>`. A `None` skips the signal, so a
/// builder only handles the signal variants it recognizes.
pub struct BundleBuilderMap<S, A, F> {
    builder: Box<dyn BundleBuilder<S, A>>,
    f: F,
}

impl<S, A, F> BundleBuilderMap<S, A, F> {
    pub fn new(builder: Box<dyn BundleBuilder<S, A>>, f: F) -> Self {
        Self { builder, f }
    }
}

#[async_trait]
impl<S1, S2, A, F> BundleBuilder<S1, A> for BundleBuilderMap<S2, A, F>
where
    S1: Send + 'static,
    S2: Send + 'static,
    A: Send + 'static,
    F: Fn(S1) -> Option<S2> + Send + Sync + Clone + 'static,
{
    async fn build(&self, signal: S1) -> Result<Vec<A>> {
        match (self.f)(signal) {
            Some(s) => self.builder.build(s).await,
            None => Ok(vec![]),
        }
    }
}

/// Adapts an [`Executor`] of `A2` into one of `A1`, filtering with
/// `Fn(A1) -> Option<A2>`. A `None` skips the action, so an executor only sends
/// the actions meant for its channel.
pub struct ExecutorMap<A, F> {
    executor: Box<dyn Executor<A>>,
    f: F,
}

impl<A, F> ExecutorMap<A, F> {
    pub fn new(executor: Box<dyn Executor<A>>, f: F) -> Self {
        Self { executor, f }
    }
}

#[async_trait]
impl<A1, A2, F> Executor<A1> for ExecutorMap<A2, F>
where
    A1: Send + Sync + 'static,
    A2: Send + Sync + 'static,
    F: Fn(A1) -> Option<A2> + Send + Sync + Clone + 'static,
{
    async fn execute(&self, action: A1) -> Result<()> {
        match (self.f)(action) {
            Some(a) => self.executor.execute(a).await,
            None => Ok(()),
        }
    }
}
