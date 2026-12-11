//! Registry of stream readers, striped over locks. The `S3BlockCache` entry point.
//!
//! A reader is REMOVED from the registry
//! `nextReadOffset`. Two consumers at the same progress collapse onto one reader
//! (the displaced one closes). Idle readers expire after 1 minute, checked lazily on
//! reads and by a background sweep.
//!
//! `std::sync::Mutex` maps (never held across awaits) and the sweep is a tokio task.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use async_trait::async_trait;

use crate::api::{Budget, StreamError};
use crate::cache::block_cache::S3BlockCache;
use crate::shard::Shard;
use crate::storage::ReadDataBlock;

use super::data_block::DataBlockCache;
use super::now_ms;
use super::stream_reader::{ReaderDeps, StreamReader};

const STREAM_READER_EXPIRED_MS: u64 = 60_000;
const STREAM_READER_EXPIRED_CHECK_INTERVAL_MS: u64 = 60_000;

type ReaderKey = (u64, u64); // (stream_id, start_offset)

struct Stripe {
    readers: HashMap<ReaderKey, Arc<StreamReader>>,
    last_expired_check_ms: u64,
}

pub struct StreamReaders {
    stripes: Vec<Mutex<Stripe>>,
    deps: Arc<ReaderDeps>,
    expired_ms: u64,
    check_interval_ms: u64,
}

impl StreamReaders {
    /// The bytes of data blocks held, against the cache's size.
    pub fn budget(&self) -> Budget {
        self.deps.data_block_cache.budget()
    }

    /// `cache_size` is the DataBlockCache budget in bytes.
    pub fn new(cache_size: u64, concurrency: usize) -> Arc<Self> {
        Self::with_config(
            cache_size,
            concurrency,
            STREAM_READER_EXPIRED_MS,
            STREAM_READER_EXPIRED_CHECK_INTERVAL_MS,
        )
    }

    pub fn with_config(
        cache_size: u64,
        concurrency: usize,
        expired_ms: u64,
        check_interval_ms: u64,
    ) -> Arc<Self> {
        let concurrency = concurrency.max(1);
        let deps = Arc::new(ReaderDeps {
            data_block_cache: DataBlockCache::new(cache_size, concurrency),
        });
        let this = Arc::new(Self {
            stripes: (0..concurrency)
                .map(|_| {
                    Mutex::new(Stripe {
                        readers: HashMap::new(),
                        last_expired_check_ms: now_ms(),
                    })
                })
                .collect(),
            deps,
            expired_ms,
            check_interval_ms,
        });
        // Threads.COMMON_SCHEDULER expiry sweep. Ends when the registry drops.
        let weak: Weak<Self> = Arc::downgrade(&this);
        let interval = check_interval_ms;
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(std::time::Duration::from_millis(interval.max(10)));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(this) = weak.upgrade() else { return };
                this.cleanup_all_expired().await;
            }
        });
        this
    }

    pub fn data_block_cache(&self) -> &Arc<DataBlockCache> {
        &self.deps.data_block_cache
    }

    fn stripe(&self, stream_id: u64) -> &Mutex<Stripe> {
        &self.stripes[(stream_id % self.stripes.len() as u64) as usize]
    }

    pub fn active_reader_count(&self) -> usize {
        self.stripes
            .iter()
            .map(|stripe| stripe.lock().expect("stripe poisoned").readers.len())
            .sum()
    }

    async fn cleanup_all_expired(&self) {
        for stripe in &self.stripes {
            let expired = {
                let mut stripe = stripe.lock().expect("stripe poisoned");
                Self::take_expired(&mut stripe, self.expired_ms)
            };
            for reader in expired {
                reader.close().await;
            }
        }
    }

    fn take_expired(stripe: &mut Stripe, expired_ms: u64) -> Vec<Arc<StreamReader>> {
        let now = now_ms();
        let mut expired = Vec::new();
        stripe.readers.retain(|_, reader| {
            if now > reader.last_access_ms() + expired_ms {
                expired.push(Arc::clone(reader));
                false
            } else {
                true
            }
        });
        expired
    }
}

#[async_trait]
impl S3BlockCache for StreamReaders {
    async fn read(
        &self,
        shard: &Arc<Shard>,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<ReadDataBlock, StreamError> {
        let (reader, expired, stale) = {
            let mut stripe = self.stripe(stream_id).lock().expect("stripe poisoned");
            let expired = {
                let now = now_ms();
                if now > stripe.last_expired_check_ms + self.check_interval_ms {
                    stripe.last_expired_check_ms = now;
                    Self::take_expired(&mut stripe, self.expired_ms)
                } else {
                    Vec::new()
                }
            };
            let held = stripe.readers.remove(&(stream_id, start_offset));
            let (kept, stale) = match held {
                Some(reader) if reader.serves(shard) => (Some(reader), None),
                other => (None, other),
            };
            let reader = kept.unwrap_or_else(|| {
                StreamReader::new(
                    Arc::clone(shard),
                    stream_id,
                    start_offset,
                    Arc::clone(&self.deps),
                )
            });
            (reader, expired, stale)
        };
        for old in expired.into_iter().chain(stale) {
            old.close().await;
        }

        let result = reader.read(start_offset, end_offset, max_bytes).await;
        match &result {
            Ok(_) => {
                let displaced = {
                    let mut stripe = self.stripe(stream_id).lock().expect("stripe poisoned");
                    stripe
                        .readers
                        .insert((stream_id, reader.next_read_offset()), Arc::clone(&reader))
                };
                // Two readers converged on the same progress: keep one.
                if let Some(old) = displaced {
                    old.close().await;
                }
            }
            Err(e) => {
                tracing::error!(
                    "read {stream_id} [{start_offset}, {end_offset}), maxBytes: {max_bytes} from block cache fail: {e}"
                );
                reader.close().await;
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use s3stream_codec::StreamRecordBatch;
    use s3stream_object::{
        MemoryObjectStorage, ObjectAttributes, ObjectStorage, ObjectWriter, WriteOptions,
    };

    use crate::api::results::CacheAccessType;
    use crate::shard::{MemoryManifest, NewObject, Readers, ShardEpoch, Shards};

    const SHARD: u64 = 1;

    struct Fixture {
        shard: Arc<Shard>,
        storage: Arc<MemoryObjectStorage>,
        stream_id: u64,
    }

    async fn fixture() -> Fixture {
        let manifest = Arc::new(MemoryManifest::new());
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let shared: Arc<dyn ObjectStorage> = storage.clone();
        let shards = Shards::new(manifest.clone(), Arc::new(Readers::new(shared, usize::MAX)));
        let shard = shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
        Fixture {
            shard,
            storage,
            stream_id: 7,
        }
    }

    /// Write `[start, end)` of the stream as one object.
    async fn write_object(
        f: &Fixture,
        object_id: u64,
        start: u64,
        end: u64,
        payload_len: usize,
        block_size: usize,
    ) -> NewObject {
        let records: Vec<StreamRecordBatch> = (start..end)
            .map(|o| {
                StreamRecordBatch::new(f.stream_id, SHARD, o, 1, vec![o as u8; payload_len].into())
            })
            .collect();
        let mut writer = ObjectWriter::open(
            object_id,
            f.storage.as_ref(),
            block_size,
            16 << 20,
            WriteOptions::default(),
        )
        .await
        .unwrap();
        writer.write(f.stream_id, &records).await.unwrap();
        let size = writer.close().await.unwrap();
        NewObject {
            object_id,
            size,
            attributes: ObjectAttributes::default(),
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream: f.stream_id,
            highest_stream: f.stream_id,
        }
    }

    /// Write `[start, end)` of the stream as the shard's newest object.
    async fn commit_stream_object(
        f: &Fixture,
        object_id: u64,
        start: u64,
        end: u64,
        payload_len: usize,
        block_size: usize,
    ) {
        let written = write_object(f, object_id, start, end, payload_len, block_size).await;
        f.shard.upload(written).await.unwrap();
    }

    fn readers(_f: &Fixture, cache_size: u64) -> Arc<StreamReaders> {
        StreamReaders::new(cache_size, 2)
    }

    fn offsets(block: &ReadDataBlock) -> Vec<u64> {
        block.records.iter().map(|r| r.base_offset()).collect()
    }

    /// Sequential reads across block and
    /// object boundaries return contiguous records. The follow-up read is served by
    /// the readahead-warmed cache.
    #[tokio::test]
    async fn sequential_read_warms_readahead() {
        let f = fixture().await;
        // Two objects x 32 records, small blocks so the window has many blocks.
        commit_stream_object(&f, 1, 0, 32, 64, 128).await;
        commit_stream_object(&f, 2, 32, 64, 64, 128).await;
        let readers = readers(&f, 64 << 20);

        let first = readers
            .read(&f.shard, f.stream_id, 0, 8, usize::MAX)
            .await
            .unwrap();
        assert_eq!(offsets(&first), (0..8).collect::<Vec<_>>());
        assert_eq!(first.cache_access, CacheAccessType::BlockCacheMiss);
        assert_eq!(readers.active_reader_count(), 1);

        // Give the spawned readahead a moment to prefetch.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let second = readers
            .read(&f.shard, f.stream_id, 8, 24, usize::MAX)
            .await
            .unwrap();
        assert_eq!(offsets(&second), (8..24).collect::<Vec<_>>());
        assert_eq!(
            second.cache_access,
            CacheAccessType::BlockCacheHit,
            "readahead should have prefetched the next blocks"
        );

        // Cross the object boundary.
        let third = readers
            .read(&f.shard, f.stream_id, 24, 64, usize::MAX)
            .await
            .unwrap();
        assert_eq!(offsets(&third), (24..64).collect::<Vec<_>>());
        assert_eq!(
            readers.active_reader_count(),
            1,
            "one reader tracks the progress"
        );
    }

    #[tokio::test]
    async fn max_bytes_caps_but_returns_progress() {
        let f = fixture().await;
        commit_stream_object(&f, 1, 0, 16, 128, 256).await;
        let readers = readers(&f, 64 << 20);

        let read = readers.read(&f.shard, f.stream_id, 0, 16, 1).await.unwrap();
        assert!(!read.records.is_empty());
        assert!(read.records.len() < 16);
        let next = read.records.last().unwrap().last_offset();
        let rest = readers
            .read(&f.shard, f.stream_id, next, 16, usize::MAX)
            .await
            .unwrap();
        assert_eq!(rest.records.last().unwrap().last_offset(), 16);
    }

    /// Object deleted by compaction between reads. The reader resets
    /// its window and retries against fresh metadata (recoverable path).
    #[tokio::test]
    async fn compaction_race_resets_and_retries() {
        let f = fixture().await;
        commit_stream_object(&f, 1, 0, 16, 64, 128).await;
        // Tiny data cache so nothing survives. Every read hits storage.
        let readers = readers(&f, 1);

        let first = readers
            .read(&f.shard, f.stream_id, 0, 4, usize::MAX)
            .await
            .unwrap();
        assert_eq!(offsets(&first), vec![0, 1, 2, 3]);

        // "Compaction": rewrite [0,16) into object 2, which replaces object 1
        // in the shard, and delete object 1's bytes.
        let merged = write_object(&f, 2, 0, 16, 64, 128).await;
        f.shard
            .replace(&[1], Some(merged), Vec::new())
            .await
            .unwrap();
        let key1 = s3stream_object::gen_object_key(0, 1);
        f.storage
            .delete(&[s3stream_object::ObjectPath {
                bucket_id: 0,
                key: key1,
            }])
            .await
            .unwrap();

        // Cached window still points at object 1. The 404 triggers reset + retry.
        let second = readers
            .read(&f.shard, f.stream_id, 4, 16, usize::MAX)
            .await
            .unwrap();
        assert_eq!(offsets(&second), (4..16).collect::<Vec<_>>());
    }

    /// Two consumers at the same progress collapse onto one reader. Non-sequential
    /// entry points get their own readers.
    #[tokio::test]
    async fn reader_registry_collapses_same_progress() {
        let f = fixture().await;
        commit_stream_object(&f, 1, 0, 32, 64, 512).await;
        let readers = readers(&f, 64 << 20);

        readers
            .read(&f.shard, f.stream_id, 0, 8, usize::MAX)
            .await
            .unwrap();
        assert_eq!(readers.active_reader_count(), 1);
        // A second consumer starting at 0 creates a second reader...
        readers
            .read(&f.shard, f.stream_id, 0, 8, usize::MAX)
            .await
            .unwrap();
        // ...but both now sit at offset 8, so the registry keeps only one.
        assert_eq!(readers.active_reader_count(), 1);

        // A cold entry point at offset 16 is a separate reader.
        readers
            .read(&f.shard, f.stream_id, 16, 20, usize::MAX)
            .await
            .unwrap();
        assert_eq!(readers.active_reader_count(), 2);
    }

    /// Idle readers expire after the TTL and are swept.
    #[tokio::test]
    async fn idle_readers_expire() {
        let f = fixture().await;
        commit_stream_object(&f, 1, 0, 8, 64, 512).await;
        let readers = StreamReaders::with_config(
            64 << 20,
            1,
            20, // expire after 20ms
            10, // sweep every 10ms
        );
        readers
            .read(&f.shard, f.stream_id, 0, 4, usize::MAX)
            .await
            .unwrap();
        assert_eq!(readers.active_reader_count(), 1);
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        assert_eq!(readers.active_reader_count(), 0, "idle reader swept");
    }
}
