//! The read path below the log cache: committed blocks read from a shard's
//! objects.

use std::sync::Arc;

use async_trait::async_trait;
use s3stream_object::decode_data_block;

use crate::api::StreamError;
use crate::api::results::CacheAccessType;
use crate::shard::Shard;
use crate::storage::ReadDataBlock;

/// The read-path cache facade S3Storage calls.
///
/// Returned records are offset-contiguous, cover `start_offset` (the first
/// record may start below it), and stop at `end_offset` or near the
/// `max_bytes` cap.
#[async_trait]
pub trait S3BlockCache: Send + Sync {
    async fn read(
        &self,
        shard: &Arc<Shard>,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<ReadDataBlock, StreamError>;
}

/// Reads through to object storage with no cache: finds the blocks in the
/// shard's index and range-GETs each one.
pub struct DirectBlockCache;

#[async_trait]
impl S3BlockCache for DirectBlockCache {
    async fn read(
        &self,
        shard: &Arc<Shard>,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<ReadDataBlock, StreamError> {
        let located = shard
            .index()
            .locate(stream_id, start_offset, end_offset, max_bytes)
            .await?;

        let mut records = Vec::new();
        let mut next_start = start_offset;
        let mut remaining = max_bytes;
        'located: for object in located {
            for index in &object.blocks {
                let block = object.reader.read_block(index).await?;
                for record in decode_data_block(&block)? {
                    if record.stream_id() != stream_id || record.last_offset() <= next_start {
                        continue;
                    }
                    if record.base_offset() >= end_offset || remaining == 0 {
                        break 'located;
                    }
                    next_start = record.last_offset();
                    remaining = remaining.saturating_sub(record.size());
                    records.push(record);
                }
            }
        }
        Ok(ReadDataBlock {
            records,
            cache_access: CacheAccessType::BlockCacheMiss,
        })
    }
}
