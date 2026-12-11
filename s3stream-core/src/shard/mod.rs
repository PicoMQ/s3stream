//! A shard: the unit that owns objects.
//!
//! A host splits its streams over shards and decides which node serves each
//! one. Everything durable about a shard is its list of objects, kept by the
//! host behind [`Manifest`]. Where a stream's records are, and where the
//! stream ends, is read from the objects themselves through [`Index`].

mod compact;
mod index;
mod manifest;
mod memory;
mod shards;

pub use compact::{CompactConfig, Compactor, Retention, RetentionPolicy, Unlimited, plan, sweep};
pub use index::{Extent, Index, ObjectBlocks, Readers};
pub use manifest::{Change, Manifest, Object, ShardChange, ShardContents, ShardEpoch, Trim, apply};
pub use memory::MemoryManifest;
pub use shards::{NewObject, Shard, Shards};
