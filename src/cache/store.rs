use std::collections::HashMap;
use std::path::Path;

use anyhow::Result;
use mapx::syncmap::SyncMap;
use mapx::{Key, Map};
use serde::{de::DeserializeOwned, Serialize};

use super::Cache;

/// Local, persistent cache backed by mapx's redb store.
///
/// Reads and writes hit an in-memory `DashMap`; writes are also queued to a
/// background thread that batches them to disk. On startup the store is loaded
/// back into memory, so state survives restarts. Suitable for single-process
/// state that must be recoverable.
pub struct MapxCache<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + 'static,
{
    inner: Map<K, V>,
}

impl<K, V> MapxCache<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + 'static,
{
    /// Open or create a cache at `path` (a redb file).
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            inner: Map::new(path)?,
        })
    }

    /// Wrap an existing `Map` (e.g. built with a custom store).
    pub fn from_map(map: Map<K, V>) -> Self {
        Self { inner: map }
    }
}

impl<K, V> Cache<K, V> for MapxCache<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn get(&self, key: &K) -> Option<V> {
        self.inner.get(key)
    }
    fn set(&self, key: K, val: V) {
        self.inner.set(key, val)
    }
    fn del(&self, key: &K) {
        self.inner.del(key)
    }
    fn has(&self, key: &K) -> bool {
        self.inner.has(key)
    }
    fn snapshot(&self) -> HashMap<K, V> {
        self.inner.items()
    }
    fn len(&self) -> usize {
        self.inner.len()
    }
}

/// Remote-synced cache backed by mapx's Redis pub/sub store.
///
/// A single writer (`is_pub = true`) fans state changes out to many readers
/// (`is_pub = false`) over Redis pub/sub; readers load a full snapshot on start
/// then apply live updates. Suitable for sharing read-only state across nodes.
/// Build the underlying `SyncMap` via [`crate::cache::mapx`] and wrap it here.
pub struct SyncCache<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    inner: SyncMap<K, V>,
}

impl<K, V> SyncCache<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub fn new(inner: SyncMap<K, V>) -> Self {
        Self { inner }
    }
}

impl<K, V> Cache<K, V> for SyncCache<K, V>
where
    K: Key,
    V: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    fn get(&self, key: &K) -> Option<V> {
        self.inner.get(key)
    }
    fn set(&self, key: K, val: V) {
        self.inner.set(key, val)
    }
    fn del(&self, key: &K) {
        self.inner.del(key)
    }
    fn has(&self, key: &K) -> bool {
        self.inner.has(key)
    }
    fn snapshot(&self) -> HashMap<K, V> {
        self.inner.items()
    }
    fn len(&self) -> usize {
        self.inner.len()
    }
}
