//! The public stream API: what hosts embed and call.

pub mod error;
pub mod memory;
pub mod record;
pub mod results;
pub mod utilization;

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use crate::context::{AppendContext, FetchContext};
use crate::shard::{Extent, ShardEpoch};

pub use error::StreamError;
pub use memory::{Budget, Memory};
pub use record::RecordBatch;
pub use results::{AppendResult, FetchResult, PendingAppend, RecordBatchWithContext};
pub use utilization::Utilization;

/// A record stream inside a shard this engine serves.
///
/// Nothing durable happens to get one, and nothing has to be done to let go
/// of one. A stream exists from its first append.
#[async_trait]
pub trait Stream: Send + Sync {
    fn stream_id(&self) -> u64;

    fn shard_id(&self) -> u64;

    /// Highest durably-acked offset (readable watermark).
    fn confirm_offset(&self) -> u64;

    /// Next offset an append would receive.
    fn next_offset(&self) -> u64;

    /// Resolves once every record below `offset` is durable. Fails when the
    /// handle stops first, as it does after an append fails: what was
    /// submitted after that append may never be durable.
    async fn durable(&self, offset: u64) -> Result<(), StreamError>;

    /// The offset of the oldest record still readable.
    async fn start_offset(&self) -> Result<u64, StreamError>;

    /// The stream's share of each object that holds some of it, oldest
    /// first. Records not uploaded yet are not in it.
    async fn extents(&self) -> Result<Vec<Extent>, StreamError>;

    /// The bytes the stream takes up in objects. Records not uploaded yet
    /// are not counted.
    async fn size(&self) -> Result<u64, StreamError>;

    /// Cuts the stream short at its start. Records below `new_start_offset`
    /// stop being readable at once and their storage is reclaimed later. A
    /// stream cannot be trimmed past what is durable, and a trim never
    /// moves back. Returns the stream's start offset afterwards.
    async fn trim(&self, new_start_offset: u64) -> Result<u64, StreamError>;

    /// Append a record batch. Resolves when durable (WAL-confirmed).
    async fn append(
        &self,
        context: AppendContext,
        batch: RecordBatch,
    ) -> Result<AppendResult, StreamError>;

    /// Submit synchronously (offset/WAL enqueue before return) so submit order
    /// is offset order. Returns a [`PendingAppend`] for durability.
    ///
    /// Cancel-safe: confirm bookkeeping is detached, so dropping the pending
    /// handle cannot stall the stream.
    fn submit_append(
        self: Arc<Self>,
        context: AppendContext,
        batch: RecordBatch,
    ) -> Result<PendingAppend, StreamError>;

    /// Fetch `[start_offset, end_offset)` capped near `max_bytes_hint`.
    ///
    /// A batch straddling either boundary is returned whole. Result size may
    /// exceed the hint by up to one batch.
    async fn fetch(
        &self,
        context: FetchContext,
        start_offset: u64,
        end_offset: u64,
        max_bytes_hint: usize,
    ) -> Result<FetchResult, StreamError>;
}

/// What a host tells the engine to serve.
///
/// The host decides which node owns a shard. It adopts a shard here when
/// this node becomes the owner, replays the WAL once its shards are adopted,
/// and releases a shard before it hands ownership to another node.
#[async_trait]
pub trait StreamClient: Send + Sync {
    /// Starts serving the shards, each at the epoch the host gave this
    /// node for it, reading what they hold at once.
    async fn adopt(&self, shards: &[ShardEpoch]) -> Result<(), StreamError>;

    /// Uploads what the shards still have to write and stops serving them,
    /// all of them or none: one upload covers them, and no record lands in
    /// any of them once the release begins. A shard this node does not
    /// serve is passed over.
    async fn release(&self, shard_ids: &[u64]) -> Result<(), StreamError>;

    /// Replays this node's own WAL into the shards adopted so far.
    async fn recover(&self) -> Result<(), StreamError>;

    /// A stream of a served shard.
    async fn stream(&self, shard_id: u64, stream_id: u64) -> Result<Arc<dyn Stream>, StreamError>;

    /// Every stream a shard holds in its objects, with the offsets and
    /// bytes it takes up there. The shard does not have to be served here.
    async fn streams(&self, shard_id: u64) -> Result<HashMap<u64, Extent>, StreamError>;

    async fn shutdown(&self);
}
