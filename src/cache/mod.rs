//! Centralized state cache.
//!
//! A cache is the single source of truth for mutable state that outlives a
//! single event: pool reserves, balances, nonces, block info. A *writer* (a
//! collector or a background task) updates it; strategies and builders *read*
//! it. This is the horizontal layer alongside the four-stage pipeline, in the
//! spirit of nautilus_trader's `Cache`.
//!
//! [`Cache`] is the backend-agnostic contract (object-safe, so
//! `Box<dyn Cache<K, V>>` works). The `cache` feature adds mapx-backed
//! implementations under [`store`]: [`store::MapxCache`] (local redb
//! persistence) and [`store::SyncCache`] (Redis pub/sub remote sync). The key
//! type `K` is generic — binary keys like addresses and hashes work directly
//! (mapx encodes them), so there is no string-key indirection at this layer.

use std::collections::HashMap;

/// A concurrent, read-mostly state store keyed by `K`, holding values `V`.
pub trait Cache<K, V>: Send + Sync {
    fn get(&self, key: &K) -> Option<V>;
    fn set(&self, key: K, val: V);
    fn del(&self, key: &K);
    fn has(&self, key: &K) -> bool;
    /// A full snapshot of the current contents.
    fn snapshot(&self) -> HashMap<K, V>;
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(feature = "cache")]
pub mod store;

#[cfg(feature = "cache")]
pub use store::{MapxCache, SyncCache};

/// Re-export of the mapx backend, so downstream code can implement
/// [`mapx::Key`] for custom key types and build a [`store::SyncCache`]'s
/// underlying `SyncMap` (which needs a `redis::Client`) with matching versions.
#[cfg(feature = "cache")]
pub use ::mapx;
