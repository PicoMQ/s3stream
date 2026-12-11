//! WAL recovery record filtering and block grouping.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::sync::Arc;

use futures::StreamExt;

use s3stream_wal::{RecoverResult, RecoverStream};

use crate::api::StreamError;
use crate::cache::log_cache::LogCacheBlock;

/// What recovery will take next for a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expected {
    /// The stream's shard is not served here. Its records are dropped.
    Unserved,
    /// The shard holds nothing of the stream. Its first record is taken
    /// wherever it starts.
    Any,
    /// The record that starts at this offset.
    Offset(u64),
}

/// Recover records from the WAL stream, grouping them into `LogCacheBlock`s.
///
/// `expect` is asked once for each stream, with the shard its first record
/// names. From then on a stream's records are taken while they continue
/// where the last one ended. A record below that point is already uploaded
/// and is dropped. A record above it leaves a gap and is dropped with a
/// warning.
///
/// When a block fills it is handed to `block_handler`, which uploads it, and
/// a new block starts.
pub async fn recover<E, EFut, F, Fut>(
    mut it: RecoverStream,
    max_cache_size: u64,
    mut expect: E,
    mut block_handler: F,
) -> Result<(), StreamError>
where
    E: FnMut(u64, u64) -> EFut,
    EFut: Future<Output = Result<Expected, StreamError>>,
    F: FnMut(Arc<LogCacheBlock>) -> Fut,
    Fut: Future<Output = Result<(), StreamError>>,
{
    let mut expected: HashMap<u64, Expected> = HashMap::new();
    let mut first = true;
    let mut pending: Option<RecoverResult> = None;
    let mut eof = false;
    loop {
        if pending.is_none() && eof {
            break;
        }
        let cache_block = Arc::new(LogCacheBlock::new(max_cache_size));
        let mut block_last_offset = None;
        if let Some(carried) = pending.take() {
            expected.insert(
                carried.record.stream_id(),
                Expected::Offset(carried.record.last_offset()),
            );
            block_last_offset = Some(carried.record_offset);
            cache_block.put(carried.record);
        }
        while !cache_block.is_full() {
            let result = match it.next().await {
                Some(result) => result?,
                None => {
                    eof = true;
                    break;
                }
            };
            if first {
                tracing::info!(offset = ?result.record_offset, "recover start offset");
                first = false;
            }
            let stream_id = result.record.stream_id();
            if let Entry::Vacant(unknown) = expected.entry(stream_id) {
                unknown.insert(expect(result.record.shard_id(), stream_id).await?);
            }
            let record_offset = result.record_offset;
            match process_record(result, &mut expected, &cache_block) {
                None => block_last_offset = Some(record_offset),
                Some(not_added) => {
                    pending = Some(not_added);
                    break;
                }
            }
        }
        let Some(offset) = block_last_offset else {
            continue;
        };
        cache_block.set_last_record_offset(offset);
        block_handler(cache_block).await?;
    }
    Ok(())
}

/// Returns `None` if the record was added or dropped, `Some(result)` when the block
/// was full and the record was NOT added.
fn process_record(
    result: RecoverResult,
    expected: &mut HashMap<u64, Expected>,
    cache_block: &LogCacheBlock,
) -> Option<RecoverResult> {
    let record = &result.record;
    let stream_id = record.stream_id();
    match expected.get(&stream_id).copied() {
        None | Some(Expected::Unserved) => return None,
        Some(Expected::Any) => {}
        Some(Expected::Offset(next)) if next > record.base_offset() => return None,
        Some(Expected::Offset(next)) if next < record.base_offset() => {
            tracing::warn!(
                stream_id,
                expected = next,
                actual = record.base_offset(),
                "[BUG] dropping discontinuous WAL record"
            );
            return None;
        }
        Some(Expected::Offset(_)) => {}
    }

    let last_offset = record.last_offset();
    if !cache_block.put(result.record.clone()) {
        return Some(result);
    }
    expected.insert(stream_id, Expected::Offset(last_offset));
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use s3stream_codec::StreamRecordBatch;
    use s3stream_wal::RecordOffset;

    fn result(stream_id: u64, shard_id: u64, base_offset: u64, wal_offset: u64) -> RecoverResult {
        RecoverResult {
            record: StreamRecordBatch::new(
                stream_id,
                shard_id,
                base_offset,
                1,
                Bytes::from(vec![0u8; 16]),
            ),
            record_offset: RecordOffset {
                epoch: 1,
                offset: wal_offset,
                size: 40,
            },
        }
    }

    fn recover_stream(items: Vec<RecoverResult>) -> RecoverStream {
        Box::pin(futures::stream::iter(items.into_iter().map(Ok)))
    }

    fn offsets(block: &LogCacheBlock, stream_id: u64) -> Vec<u64> {
        block
            .records()
            .get(&stream_id)
            .map(|records| records.iter().map(|r| r.base_offset()).collect())
            .unwrap_or_default()
    }

    /// Shard 1 is served and holds stream 1 up to offset 3. Shard 2 is not
    /// served. Stream 5 is in shard 1 with nothing uploaded yet.
    async fn expect(shard_id: u64, stream_id: u64) -> Result<Expected, StreamError> {
        Ok(match (shard_id, stream_id) {
            (1, 1) => Expected::Offset(3),
            (1, _) => Expected::Any,
            _ => Expected::Unserved,
        })
    }

    #[tokio::test]
    async fn keeps_only_what_continues_each_served_stream() {
        let items = vec![
            result(1, 1, 1, 0),
            result(1, 1, 2, 100),
            result(1, 1, 3, 200),
            result(1, 1, 4, 300),
            result(9, 2, 0, 400),
            result(1, 1, 6, 500),
            result(1, 1, 5, 600),
            result(5, 1, 40, 700),
            result(5, 1, 41, 800),
            result(5, 1, 43, 900),
        ];
        let mut blocks = Vec::new();
        recover(recover_stream(items), 1 << 29, expect, |block| {
            blocks.push(block);
            async { Ok(()) }
        })
        .await
        .unwrap();

        assert_eq!(blocks.len(), 1);
        assert_eq!(offsets(&blocks[0], 1), vec![3, 4, 5]);
        assert_eq!(offsets(&blocks[0], 5), vec![40, 41]);
        assert!(offsets(&blocks[0], 9).is_empty());
        assert_eq!(blocks[0].last_record_offset().unwrap().offset, 900);
    }

    #[tokio::test]
    async fn each_stream_is_asked_about_once() {
        let items = (0..4).map(|i| result(5, 1, i, i * 100)).collect();
        let mut asked = 0;
        recover(
            recover_stream(items),
            1 << 29,
            |shard_id, stream_id| {
                asked += 1;
                expect(shard_id, stream_id)
            },
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        assert_eq!(asked, 1);
    }

    #[tokio::test]
    async fn blocks_are_bounded_by_the_cache_size() {
        let items: Vec<RecoverResult> = (0..10).map(|i| result(5, 1, i, i * 100)).collect();
        let mut block_sizes = Vec::new();
        recover(recover_stream(items), 1, expect, |block| {
            block_sizes.push(block.records()[&5].len());
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_eq!(block_sizes.len(), 10);
        assert!(block_sizes.iter().all(|&n| n == 1));
    }

    #[tokio::test]
    async fn an_empty_wal_hands_over_no_block() {
        let mut blocks = 0;
        recover(recover_stream(Vec::new()), 1 << 29, expect, |_| {
            blocks += 1;
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_eq!(blocks, 0);
    }
}
