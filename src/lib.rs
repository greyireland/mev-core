//! mev-core: a generic, chain-agnostic MEV trading framework.
//!
//! The pipeline is a four-stage, single-direction data flow:
//!
//! ```text
//! Collector ──E──▶ Strategy ──S──▶ BundleBuilder ──A──▶ Executor
//! ```
//!
//! Compared to the classic Collector/Strategy/Executor pattern, this framework
//! inserts a [`BundleBuilder`] stage between the strategy and the executor. The
//! strategy only emits a *signal* (already priced, already decided), and the
//! builder turns it into a sendable *action* — deciding the channel, gas,
//! nonce and bid. This keeps strategies thin.
//!
//! Everything here is generic over the event / signal / action types, with no
//! dependency on any chain. EVM- or Solana-specific types (bundles, channels,
//! market context) live in the downstream project or a per-chain adapter crate,
//! not in the framework.
//!
//! Alongside the pipeline, [`cache`] provides a centralized state layer: a
//! writer (collector / background task) updates it, strategies and builders
//! read it. The `cache` feature adds a mapx-backed implementation.
//!
//! When one component speaks a narrower type than the unified `E` / `S` / `A`,
//! wrap it with [`CollectorMap`], [`BundleBuilderMap`], or [`ExecutorMap`] to
//! map (and, for builders/executors, filter) into the unified stream.

pub mod cache;
pub mod engine;
pub mod types;

pub use cache::Cache;
pub use engine::Engine;
pub use types::{
    BundleBuilder, BundleBuilderMap, Collector, CollectorMap, CollectorStream, Executor,
    ExecutorMap, ReconnectingCollector, Strategy,
};
