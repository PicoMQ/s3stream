//! S3Stream: one stream of a served shard, over [`Storage`].
//!
//! It hands out offsets at append admission, tracks the offset up to which
//! appends are durable, and turns record batches into their encoded form
//! once.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use tokio::sync::Notify;

use s3stream_codec::StreamRecordBatch;

use crate::api::results::CacheAccessType;
use crate::api::{
    AppendResult, FetchResult, PendingAppend, RecordBatch, RecordBatchWithContext, Stream,
    StreamError,
};
use crate::context::{AppendContext, FetchContext};
use crate::shard::{Extent, Shard};
use crate::storage::Storage;

/// `(base_offset, record_count, durability)` from a synchronous append
/// admission ([`S3Stream::admit_append`]).
type AdmittedAppend = (
    u64,
    u32,
    futures::future::BoxFuture<'static, Result<(), StreamError>>,
);

/// Counts in-flight requests and lets waiters await the count reaching zero.
struct InflightTracker {
    count: AtomicU64,
    idle: Notify,
}

impl InflightTracker {
    fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            idle: Notify::new(),
        }
    }

    fn begin(self: &Arc<Self>) -> InflightGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        InflightGuard {
            tracker: Arc::clone(self),
        }
    }

    async fn wait_idle(&self) {
        loop {
            // Subscribe before checking to avoid a missed wakeup.
            let notified = self.idle.notified();
            if self.count.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

struct InflightGuard {
    tracker: Arc<InflightTracker>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if self.tracker.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.tracker.idle.notify_waiters();
        }
    }
}

pub struct S3Stream {
    shard: Arc<Shard>,
    stream_id: u64,
    /// Where the stream ended when this handle was made. Its start, while
    /// no object holds any of it.
    origin: u64,
    next_offset: AtomicU64,
    confirm_offset: AtomicU64,
    stopped: AtomicBool,
    storage: Arc<dyn Storage>,
    pending_appends: Arc<InflightTracker>,
    append_lock: std::sync::Mutex<()>,
}

impl S3Stream {
    /// A handle that continues the stream at `next_offset`.
    pub fn new(
        shard: Arc<Shard>,
        stream_id: u64,
        next_offset: u64,
        storage: Arc<dyn Storage>,
    ) -> Self {
        Self {
            shard,
            stream_id,
            origin: next_offset,
            next_offset: AtomicU64::new(next_offset),
            confirm_offset: AtomicU64::new(next_offset),
            stopped: AtomicBool::new(false),
            storage,
            pending_appends: Arc::new(InflightTracker::new()),
            append_lock: std::sync::Mutex::new(()),
        }
    }

    /// Refuses appends and fetches from here on. A handle stops when its
    /// shard is released and when an append fails, since offsets after a
    /// failed append would leave a hole.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    pub fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Resolves once no append is in flight.
    pub async fn settled(&self) {
        self.pending_appends.wait_idle().await;
    }

    fn closed(&self) -> StreamError {
        StreamError::Closed {
            stream_id: self.stream_id,
        }
    }

    /// Admission, offset reservation and synchronous WAL submit. After this
    /// returns, the offset range is reserved and the record is in the
    /// storage pipeline in call order.
    fn admit_append(
        &self,
        context: AppendContext,
        batch: RecordBatch,
    ) -> Result<AdmittedAppend, StreamError> {
        if self.stopped() {
            return Err(self.closed());
        }
        let count = batch.count;
        let encoded_count = i32::try_from(count)
            .map_err(|_| StreamError::Unexpected(format!("batch of {count} records")))?;
        // Nothing inside is awaited (`submit` only enqueues), so this never
        // holds across a suspension point and cannot serialize durability.
        let guard = self.append_lock.lock().expect("append lock poisoned");
        let offset = self
            .next_offset
            .fetch_add(u64::from(count), Ordering::AcqRel);
        let record = StreamRecordBatch::new(
            self.stream_id,
            self.shard.shard_id(),
            offset,
            encoded_count,
            batch.payload,
        );
        let durable = self.storage.submit(context, record);
        drop(guard);
        Ok((offset, count, durable))
    }

    fn complete_append(
        &self,
        offset: u64,
        count: u32,
        result: Result<(), StreamError>,
    ) -> Result<AppendResult, StreamError> {
        match result {
            Ok(()) => {
                self.confirm_offset
                    .fetch_max(offset + u64::from(count), Ordering::AcqRel);
                Ok(AppendResult {
                    base_offset: offset,
                })
            }
            Err(error) => {
                self.stop();
                tracing::warn!(stream_id = self.stream_id, %error, "stream append fail");
                Err(error)
            }
        }
    }

    async fn out_of_range(&self, start: u64, end: u64) -> StreamError {
        StreamError::OffsetOutOfRange {
            stream_id: self.stream_id,
            start,
            end,
            valid_start: self.start_offset().await.unwrap_or(self.origin),
            valid_end: self.confirm_offset(),
        }
    }
}

#[async_trait]
impl Stream for S3Stream {
    fn stream_id(&self) -> u64 {
        self.stream_id
    }

    fn shard_id(&self) -> u64 {
        self.shard.shard_id()
    }

    fn confirm_offset(&self) -> u64 {
        self.confirm_offset.load(Ordering::Acquire)
    }

    fn next_offset(&self) -> u64 {
        self.next_offset.load(Ordering::Acquire)
    }

    async fn start_offset(&self) -> Result<u64, StreamError> {
        let held = self.shard.index().start(self.stream_id).await?;
        let start = held.unwrap_or(self.origin);
        Ok(start.max(self.shard.trimmed(self.stream_id).unwrap_or(0)))
    }

    async fn extents(&self) -> Result<Vec<Extent>, StreamError> {
        self.shard.index().extents(self.stream_id).await
    }

    async fn size(&self) -> Result<u64, StreamError> {
        self.shard.index().size(self.stream_id).await
    }

    async fn trim(&self, new_start_offset: u64) -> Result<u64, StreamError> {
        if self.stopped() {
            return Err(self.closed());
        }
        let offset = new_start_offset.min(self.confirm_offset());
        self.shard.trim(self.stream_id, offset).await?;
        self.start_offset().await
    }

    async fn append(
        &self,
        context: AppendContext,
        batch: RecordBatch,
    ) -> Result<AppendResult, StreamError> {
        let start = std::time::Instant::now();
        let _guard = self.pending_appends.begin();
        let (offset, count, durable) = self.admit_append(context, batch)?;
        let result = self.complete_append(offset, count, durable.await);
        crate::metrics::record_operation_latency(
            crate::metrics::S3Operation::AppendStream,
            start.elapsed().as_nanos() as i64,
        );
        result
    }

    fn submit_append(
        self: Arc<Self>,
        context: AppendContext,
        batch: RecordBatch,
    ) -> Result<PendingAppend, StreamError> {
        let start = std::time::Instant::now();
        let guard = self.pending_appends.begin();
        let (offset, count, durable) = self.admit_append(context, batch)?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let this = Arc::clone(&self);
        tokio::spawn(async move {
            let result = durable.await;
            let outcome = this.complete_append(offset, count, result);
            crate::metrics::record_operation_latency(
                crate::metrics::S3Operation::AppendStream,
                start.elapsed().as_nanos() as i64,
            );
            drop(guard);
            // Receiver may be gone (caller cancelled). Bookkeeping above
            // already ran, which is the part that must not be lost.
            let _ = tx.send(outcome);
        });
        Ok(PendingAppend::new(offset, rx))
    }

    async fn fetch(
        &self,
        context: FetchContext,
        start_offset: u64,
        end_offset: u64,
        max_bytes_hint: usize,
    ) -> Result<FetchResult, StreamError> {
        if self.stopped() {
            return Err(self.closed());
        }
        if start_offset > end_offset {
            return Err(StreamError::Unexpected(format!(
                "fetch startOffset {start_offset} is greater than endOffset {end_offset}"
            )));
        }
        let trimmed = self.shard.trimmed(self.stream_id).unwrap_or(0);
        if end_offset > self.confirm_offset() || start_offset < trimmed {
            return Err(self.out_of_range(start_offset, end_offset).await);
        }
        if start_offset == end_offset {
            return Ok(FetchResult {
                records: Vec::new(),
                cache_access: CacheAccessType::DeltaWalCacheHit,
            });
        }

        let start = std::time::Instant::now();
        let block = self
            .storage
            .read(
                context,
                self.shard.shard_id(),
                self.stream_id,
                start_offset,
                end_offset,
                max_bytes_hint,
            )
            .await?;
        crate::metrics::record_operation_latency(
            crate::metrics::S3Operation::FetchStream,
            start.elapsed().as_nanos() as i64,
        );
        if block.records.is_empty() {
            return Err(self.out_of_range(start_offset, end_offset).await);
        }

        let records = block
            .records
            .iter()
            .map(|record| RecordBatchWithContext {
                stream_id: self.stream_id,
                base_offset: record.base_offset(),
                last_offset: record.last_offset(),
                count: record.count().unsigned_abs(),
                properties: std::collections::HashMap::new(),
                payload: record.payload(),
            })
            .collect();
        Ok(FetchResult {
            records,
            cache_access: block.cache_access,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use bytes::Bytes;
    use s3stream_object::{MemoryObjectStorage, ObjectStorage};

    use super::*;
    use crate::shard::{MemoryManifest, Readers, Shards};
    use crate::storage::ReadDataBlock;

    const SHARD: u64 = 4;
    const STREAM: u64 = 9;

    /// Keeps every submitted record and answers reads from them.
    #[derive(Default)]
    struct Kept {
        records: Mutex<Vec<StreamRecordBatch>>,
        failing: AtomicBool,
    }

    #[async_trait]
    impl Storage for Kept {
        async fn startup(&self) -> Result<(), StreamError> {
            Ok(())
        }

        async fn recover(&self) -> Result<(), StreamError> {
            Ok(())
        }

        async fn shutdown(&self) {}

        fn submit(
            &self,
            _context: AppendContext,
            record: StreamRecordBatch,
        ) -> futures::future::BoxFuture<'static, Result<(), StreamError>> {
            if self.failing.load(Ordering::Acquire) {
                return Box::pin(async { Err(StreamError::Unexpected("wal closed".into())) });
            }
            self.records.lock().unwrap().push(record);
            Box::pin(async { Ok(()) })
        }

        async fn read(
            &self,
            _context: FetchContext,
            _shard_id: u64,
            stream_id: u64,
            start_offset: u64,
            end_offset: u64,
            _max_bytes: usize,
        ) -> Result<ReadDataBlock, StreamError> {
            let records = self
                .records
                .lock()
                .unwrap()
                .iter()
                .filter(|record| record.stream_id() == stream_id)
                .filter(|r| r.last_offset() > start_offset && r.base_offset() < end_offset)
                .cloned()
                .collect();
            Ok(ReadDataBlock {
                records,
                cache_access: CacheAccessType::DeltaWalCacheHit,
            })
        }

        async fn force_upload(&self, _stream_id: u64) -> Result<(), StreamError> {
            Ok(())
        }
    }

    async fn stream(storage: &Arc<Kept>, next_offset: u64) -> Arc<S3Stream> {
        let manifest = Arc::new(MemoryManifest::new());
        let objects: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let shards = Shards::new(
            manifest.clone(),
            Arc::new(Readers::new(objects, usize::MAX)),
        );
        let shard = shards.adopt(SHARD, manifest.assign(SHARD)).await.unwrap();
        Arc::new(S3Stream::new(shard, STREAM, next_offset, storage.clone()))
    }

    fn batch(count: u32) -> RecordBatch {
        RecordBatch::new(count, 0, Bytes::from_static(b"payload"))
    }

    #[tokio::test]
    async fn appends_continue_where_the_stream_ended() {
        let storage = Arc::new(Kept::default());
        let stream = stream(&storage, 7).await;
        assert_eq!(stream.start_offset().await.unwrap(), 7);

        let first = stream.append(AppendContext::default(), batch(2)).await;
        let second = stream.append(AppendContext::default(), batch(1)).await;
        assert_eq!(first.unwrap().base_offset, 7);
        assert_eq!(second.unwrap().base_offset, 9);
        assert_eq!(stream.next_offset(), 10);
        assert_eq!(stream.confirm_offset(), 10);

        let records = storage.records.lock().unwrap();
        assert!(records.iter().all(|record| record.shard_id() == SHARD));
        assert!(records.iter().all(|record| record.stream_id() == STREAM));
    }

    #[tokio::test]
    async fn submitted_appends_take_offsets_in_call_order() {
        let storage = Arc::new(Kept::default());
        let stream = stream(&storage, 0).await;

        let pending: Vec<PendingAppend> = (0..5)
            .map(|_| {
                stream
                    .clone()
                    .submit_append(AppendContext::default(), batch(1))
                    .unwrap()
            })
            .collect();
        let offsets: Vec<u64> = pending.iter().map(|append| append.base_offset()).collect();
        assert_eq!(offsets, vec![0, 1, 2, 3, 4]);
        for append in pending {
            append.durable().await.unwrap();
        }
        stream.settled().await;
        assert_eq!(stream.confirm_offset(), 5);
    }

    #[tokio::test]
    async fn a_failed_append_stops_the_stream() {
        let storage = Arc::new(Kept::default());
        let stream = stream(&storage, 0).await;
        stream
            .append(AppendContext::default(), batch(1))
            .await
            .unwrap();

        storage.failing.store(true, Ordering::Release);
        assert!(
            stream
                .append(AppendContext::default(), batch(1))
                .await
                .is_err()
        );
        storage.failing.store(false, Ordering::Release);

        assert!(stream.stopped());
        assert!(matches!(
            stream.append(AppendContext::default(), batch(1)).await,
            Err(StreamError::Closed { stream_id: STREAM })
        ));
        assert!(matches!(
            stream
                .fetch(FetchContext::default(), 0, 1, usize::MAX)
                .await,
            Err(StreamError::Closed { .. })
        ));
        assert_eq!(stream.confirm_offset(), 1);
    }

    #[tokio::test]
    async fn a_trim_moves_the_start_and_refuses_reads_below_it() {
        let storage = Arc::new(Kept::default());
        let stream = stream(&storage, 0).await;
        for _ in 0..6 {
            stream
                .append(AppendContext::default(), batch(1))
                .await
                .unwrap();
        }

        assert_eq!(stream.trim(4).await.unwrap(), 4);
        assert_eq!(stream.start_offset().await.unwrap(), 4);
        assert_eq!(stream.trim(2).await.unwrap(), 4);
        let below = stream
            .fetch(FetchContext::default(), 3, 6, usize::MAX)
            .await;
        assert!(matches!(
            below,
            Err(StreamError::OffsetOutOfRange { valid_start: 4, .. })
        ));
        let kept = stream
            .fetch(FetchContext::default(), 4, 6, usize::MAX)
            .await
            .unwrap();
        assert_eq!(kept.records[0].base_offset, 4);

        assert_eq!(stream.trim(100).await.unwrap(), 6);
        assert_eq!(stream.next_offset(), 6);
    }

    #[tokio::test]
    async fn a_fetch_stays_within_what_the_stream_holds() {
        let storage = Arc::new(Kept::default());
        let stream = stream(&storage, 7).await;
        stream
            .append(AppendContext::default(), batch(3))
            .await
            .unwrap();

        let fetched = stream
            .fetch(FetchContext::default(), 7, 10, usize::MAX)
            .await
            .unwrap();
        assert_eq!(fetched.records[0].base_offset, 7);
        assert_eq!(fetched.records[0].count, 3);

        let empty = stream
            .fetch(FetchContext::default(), 8, 8, usize::MAX)
            .await
            .unwrap();
        assert!(empty.records.is_empty());

        let beyond = stream
            .fetch(FetchContext::default(), 7, 11, usize::MAX)
            .await;
        assert!(matches!(
            beyond,
            Err(StreamError::OffsetOutOfRange {
                valid_start: 7,
                valid_end: 10,
                ..
            })
        ));
        let before = stream
            .fetch(FetchContext::default(), 0, 5, usize::MAX)
            .await;
        assert!(matches!(before, Err(StreamError::OffsetOutOfRange { .. })));
        let backwards = stream
            .fetch(FetchContext::default(), 9, 8, usize::MAX)
            .await;
        assert!(matches!(backwards, Err(StreamError::Unexpected(_))));
    }
}
