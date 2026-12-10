//! The upload of a sealed LogCache block: an object for each shard, each
//! added to its shard's manifest.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use s3stream_codec::StreamRecordBatch;
use s3stream_object::{ObjectAttributes, ObjectStorage, ObjectWriter, WriteOptions};

use crate::api::StreamError;
use crate::shard::{Manifest, Shards, Written};
use crate::storage::s3_storage::S3StorageConfig;

const LEASE_MS: u64 = 60 * 60 * 1000;
const CREDIT: Duration = Duration::from_millis(100);

/// Async token-bucket rate limiter, permits = bytes.
///
/// An acquire reserves capacity and waits out earlier reservations. The cost
/// of the current acquire is charged to *future* acquirers. `burst` lifts
/// the limit for the rest of the task's life.
///
/// Time a caller was late by is kept as credit, up to `CREDIT`, so a timer
/// that wakes late does not lower the rate: many small acquires take the
/// time their bytes cost, not one timer tick each.
pub struct AsyncRateLimiter {
    state: std::sync::Mutex<LimiterState>,
}

struct LimiterState {
    /// Bytes per second.`f64::INFINITY` = unlimited.
    rate: f64,
    /// When the next acquire may proceed.
    next_free: Instant,
}

impl AsyncRateLimiter {
    pub fn new(rate: f64) -> Self {
        Self {
            state: std::sync::Mutex::new(LimiterState {
                rate,
                next_free: Instant::now(),
            }),
        }
    }

    /// Wait for `size` bytes of budget. Returns immediately if unlimited.
    pub async fn acquire(&self, size: usize) {
        let wait_until = {
            let mut state = self.state.lock().expect("limiter poisoned");
            if !state.rate.is_finite() || state.rate <= 0.0 {
                return;
            }
            let now = Instant::now();
            let earliest = now.checked_sub(CREDIT).unwrap_or(now);
            let start = state.next_free.max(earliest);
            let cost = Duration::from_secs_f64(size as f64 / state.rate);
            state.next_free = start + cost;
            if start <= now {
                return;
            }
            start
        };
        tokio::time::sleep_until(tokio::time::Instant::from_std(wait_until)).await;
    }

    pub fn burst(&self) {
        let mut state = self.state.lock().expect("limiter poisoned");
        state.rate = f64::INFINITY;
        state.next_free = Instant::now();
    }
}

/// One upload of a sealed block: an object for each shard with records in it.
///
/// `prepare`, `upload` and `commit` run once each, in that order. Within an
/// object, streams are written in id order.
pub struct UploadWalTask {
    shards: BTreeMap<u64, BTreeMap<u64, Vec<StreamRecordBatch>>>,
    object_block_size: usize,
    object_part_size: usize,
    limiter: Arc<AsyncRateLimiter>,
    oldest_ms: i64,
    newest_ms: i64,
    first_object_id: Option<u64>,
    written: Vec<(u64, Written)>,
}

impl UploadWalTask {
    /// Plans the upload of a sealed block's records, given by stream. The
    /// records were written between `oldest_ms` and `newest_ms`.
    pub fn plan(
        config: &S3StorageConfig,
        records: BTreeMap<u64, Vec<StreamRecordBatch>>,
        rate: f64,
        oldest_ms: i64,
        newest_ms: i64,
    ) -> Self {
        let mut shards: BTreeMap<u64, BTreeMap<u64, Vec<StreamRecordBatch>>> = BTreeMap::new();
        for (stream_id, stream_records) in records {
            let Some(first) = stream_records.first() else {
                continue;
            };
            shards
                .entry(first.shard_id())
                .or_default()
                .insert(stream_id, stream_records);
        }

        Self {
            shards,
            object_block_size: config.object_block_size,
            object_part_size: config.object_part_size,
            limiter: Arc::new(AsyncRateLimiter::new(rate)),
            oldest_ms,
            newest_ms,
            first_object_id: None,
            written: Vec::new(),
        }
    }

    pub fn object_count(&self) -> usize {
        self.shards.len()
    }

    /// Bypass the rate limit so the task finishes as fast as possible.
    pub fn burst(&self) {
        self.limiter.burst();
    }

    /// Handle to the task's limiter (S3Storage bursts inflight tasks without taking
    /// the task lock).
    pub fn limiter(&self) -> Arc<AsyncRateLimiter> {
        Arc::clone(&self.limiter)
    }

    pub async fn prepare(&mut self, manifest: &dyn Manifest) -> Result<(), StreamError> {
        if self.shards.is_empty() {
            return Ok(());
        }
        let count = u64::try_from(self.shards.len()).expect("shard count fits u64");
        self.first_object_id = Some(manifest.lease(count, LEASE_MS).await?);
        Ok(())
    }

    /// Writes the objects, one for each shard, at the same time. Object ids
    /// go to shards in ascending shard id order.
    pub async fn upload(
        &mut self,
        object_storage: Arc<dyn ObjectStorage>,
    ) -> Result<(), StreamError> {
        if self.shards.is_empty() {
            return Ok(());
        }
        let first_object_id = self.first_object_id.expect("prepare before upload");
        let limiter = &self.limiter;
        let block_size = self.object_block_size;
        let part_size = self.object_part_size;
        let (oldest_ms, newest_ms) = (self.oldest_ms, self.newest_ms);
        let writes =
            self.shards
                .iter()
                .zip(first_object_id..)
                .map(|((shard_id, streams), object_id)| {
                    let object_storage = Arc::clone(&object_storage);
                    async move {
                        let (size, attributes) = write_object(
                            object_storage,
                            limiter,
                            object_id,
                            streams,
                            block_size,
                            part_size,
                        )
                        .await?;
                        let written = Written {
                            object_id,
                            size,
                            attributes,
                            oldest_ms,
                            newest_ms,
                        };
                        Ok::<(u64, Written), StreamError>((*shard_id, written))
                    }
                });

        let written = futures::future::try_join_all(writes).await?;
        self.written = written;
        Ok(())
    }

    /// Adds each object to its shard. A shard that is no longer served, or
    /// whose epoch has moved on, fails the commit.
    pub async fn commit(&mut self, shards: &Shards) -> Result<(), StreamError> {
        for (shard_id, written) in &self.written {
            shards.get(*shard_id)?.upload(written.clone()).await?;
        }
        Ok(())
    }

    /// What `upload` wrote, by shard.
    pub fn written(&self) -> &[(u64, Written)] {
        &self.written
    }
}

async fn write_object(
    object_storage: Arc<dyn ObjectStorage>,
    limiter: &AsyncRateLimiter,
    object_id: u64,
    streams: &BTreeMap<u64, Vec<StreamRecordBatch>>,
    block_size: usize,
    part_size: usize,
) -> Result<(u64, ObjectAttributes), StreamError> {
    let mut writer = ObjectWriter::open(
        object_id,
        &*object_storage,
        block_size,
        part_size,
        WriteOptions::default(),
    )
    .await?;
    for (stream_id, records) in streams {
        let size: usize = records.iter().map(|record| record.size()).sum();
        limiter.acquire(size).await;
        writer.write(*stream_id, records).await?;
    }
    writer.close().await?;

    let attributes = ObjectAttributes::new(writer.bucket_id(), false, false);
    Ok((writer.size(), attributes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::{MemoryManifest, Readers};
    use bytes::Bytes;
    use s3stream_object::MemoryObjectStorage;

    fn record(stream_id: u64, shard_id: u64, base_offset: u64) -> StreamRecordBatch {
        StreamRecordBatch::new(
            stream_id,
            shard_id,
            base_offset,
            1,
            Bytes::from(vec![7u8; 16]),
        )
    }

    fn block(records: Vec<StreamRecordBatch>) -> BTreeMap<u64, Vec<StreamRecordBatch>> {
        let mut by_stream: BTreeMap<u64, Vec<StreamRecordBatch>> = BTreeMap::new();
        for record in records {
            by_stream
                .entry(record.stream_id())
                .or_default()
                .push(record);
        }
        by_stream
    }

    fn task(records: Vec<StreamRecordBatch>) -> UploadWalTask {
        let config = S3StorageConfig::test_defaults();
        UploadWalTask::plan(&config, block(records), f64::INFINITY, 100, 200)
    }

    fn shards(manifest: &Arc<MemoryManifest>, storage: &Arc<MemoryObjectStorage>) -> Shards {
        let storage: Arc<dyn ObjectStorage> = storage.clone();
        Shards::new(
            manifest.clone(),
            Arc::new(Readers::new(storage, usize::MAX)),
        )
    }

    #[tokio::test]
    async fn a_block_becomes_one_object_for_each_shard() {
        let manifest = Arc::new(MemoryManifest::new());
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let shards = shards(&manifest, &storage);
        let one = shards.adopt(1, manifest.assign(1)).await.unwrap();
        let two = shards.adopt(2, manifest.assign(2)).await.unwrap();

        let mut task = task(vec![
            record(10, 1, 0),
            record(10, 1, 1),
            record(11, 2, 0),
            record(12, 1, 0),
        ]);
        assert_eq!(task.object_count(), 2);
        task.prepare(manifest.as_ref()).await.unwrap();
        task.upload(storage.clone()).await.unwrap();
        task.commit(&shards).await.unwrap();

        assert_eq!(one.index().objects().len(), 1);
        assert_eq!(two.index().objects().len(), 1);
        assert_eq!(one.index().end(10).await.unwrap(), Some(2));
        assert_eq!(one.index().end(12).await.unwrap(), Some(1));
        assert_eq!(one.index().end(11).await.unwrap(), None);
        assert_eq!(two.index().end(11).await.unwrap(), Some(1));

        let object = &one.index().objects()[0];
        assert_eq!((object.oldest_ms, object.newest_ms), (100, 200));
    }

    #[tokio::test]
    async fn a_shard_that_is_no_longer_served_fails_the_commit() {
        let manifest = Arc::new(MemoryManifest::new());
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let shards = shards(&manifest, &storage);
        shards.adopt(1, manifest.assign(1)).await.unwrap();

        let mut released = task(vec![record(10, 1, 0)]);
        released.prepare(manifest.as_ref()).await.unwrap();
        released.upload(storage.clone()).await.unwrap();
        shards.release(1);
        assert!(matches!(
            released.commit(&shards).await,
            Err(StreamError::NotServed { shard_id: 1 })
        ));

        let old = shards.adopt(1, manifest.assign(1)).await.unwrap();
        manifest.assign(1);
        let mut fenced = task(vec![record(10, 1, 0)]);
        fenced.prepare(manifest.as_ref()).await.unwrap();
        fenced.upload(storage.clone()).await.unwrap();
        assert!(matches!(
            fenced.commit(&shards).await,
            Err(StreamError::ShardFenced { shard_id: 1, .. })
        ));
        assert!(old.index().objects().is_empty());
    }

    #[tokio::test]
    async fn an_empty_block_uploads_nothing() {
        let manifest = Arc::new(MemoryManifest::new());
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let shards = shards(&manifest, &storage);

        let mut task = task(Vec::new());
        task.prepare(manifest.as_ref()).await.unwrap();
        task.upload(storage.clone()).await.unwrap();
        task.commit(&shards).await.unwrap();
        assert!(task.written().is_empty());
    }

    /// The rate limiter delays acquisition. Burst releases it.
    #[tokio::test(start_paused = true)]
    async fn rate_limiter_paces_and_bursts() {
        let limiter = AsyncRateLimiter::new(1000.0); // 1000 B/s
        let start = tokio::time::Instant::now();
        limiter.acquire(500).await; // first acquire passes at t=0
        limiter.acquire(500).await; // waits ~0.5s (charged by the first)
        assert!(start.elapsed() >= Duration::from_millis(400));

        limiter.burst();
        let before = tokio::time::Instant::now();
        limiter.acquire(1_000_000).await;
        assert!(before.elapsed() < Duration::from_millis(10));
    }

    #[tokio::test]
    async fn many_small_acquires_take_the_time_their_bytes_cost() {
        let limiter = AsyncRateLimiter::new(10_000_000.0);
        let start = Instant::now();
        for _ in 0..10_000 {
            limiter.acquire(100).await;
        }
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(80), "took {elapsed:?}");
        assert!(elapsed < Duration::from_millis(300), "took {elapsed:?}");
    }
}
