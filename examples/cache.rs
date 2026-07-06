//! Centralized cache demo, backed by mapx's local redb store.
//!
//! Run with: `cargo run --example cache --features cache`
//!
//! Shows the writer/reader split and native binary keys — a 20-byte address is
//! used directly as the key, no string wrapper.

use mev_core::cache::{Cache, MapxCache};

fn main() -> anyhow::Result<()> {
    let path = std::env::temp_dir().join("mev_core_cache_demo.redb");
    let _ = std::fs::remove_file(&path);

    // Writer side: a collector / background task would own this.
    let cache: MapxCache<[u8; 20], u64> = MapxCache::open(&path)?;
    let alice = [0x11u8; 20];
    let bob = [0x22u8; 20];
    cache.set(alice, 100); // e.g. address -> balance

    // Reader side: strategies / builders read it.
    println!("alice   = {:?}", cache.get(&alice));
    println!("has bob = {}", cache.has(&bob));
    println!("len     = {}", cache.len());

    Ok(())
}
