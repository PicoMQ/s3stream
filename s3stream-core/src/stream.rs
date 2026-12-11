//! S3Stream: one stream of a served shard, over [`Storage`].
//!
//! It hands out offsets at append admission, tracks the offset up to which
//! appends are durable, and turns record batches into their encoded form
//! once.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use bytes::Bytes;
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

/// `(base_offset, record_count, stored payload, durability)` from a
/// synchronous append admission ([`S3Stream::admit_append`]).
type AdmittedAppend = (
    u64,
    u32,
    Bytes,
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

    fn idle(&self) -> bool {
        self.count.load(Ordering::Acquire) == 0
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
    /// The handle itself, so `append` can make its append the same way
    /// `submit_append` does.
    this: Weak<S3Stream>,
    shard: Arc<Shard>,
    stream_id: u64,
    /// Where the stream ended when this handle was made. Its start, while
    /// no object holds any of it.
    origin: u64,
    next_offset: AtomicU64,
    confirm_offset: AtomicU64,
    stopped: AtomicBool,
    /// Woken when the confirm offset moves or the handle stops.
    progress: tokio::sync::Notify,
    storage: Arc<dyn Storage>,
    pending_appends: Arc<InflightTracker>,
    append_lock: std::sync::Mutex<()>,
    start_offset: std::sync::Mutex<Option<StartOffset>>,
}

/// Where a stream starts in its shard's objects, and what the shard's
/// object list looked like when that was worked out: how many removals it
/// had seen and the sequence its next upload takes.
///
/// | answer    | an object is added | an object is removed |
/// |-----------|--------------------|----------------------|
/// | found     | holds              | looked for again     |
/// | not found | looked for again   | looked for again     |
///
/// Uploads only add newer records, so a start that was found stays. A
/// stream that no object holds yet stays that way until one is added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StartOffset {
    removals: u64,
    next: u64,
    offset: Option<u64>,
}

impl StartOffset {
    fn valid(&self, removals: u64, next: u64) -> bool {
        self.removals == removals && (self.offset.is_some() || self.next == next)
    }
}

impl S3Stream {
    /// A handle that continues the stream at `next_offset`.
    pub fn new(
        shard: Arc<Shard>,
        stream_id: u64,
        next_offset: u64,
        storage: Arc<dyn Storage>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            shard,
            stream_id,
            origin: next_offset,
            next_offset: AtomicU64::new(next_offset),
            confirm_offset: AtomicU64::new(next_offset),
            stopped: AtomicBool::new(false),
            progress: tokio::sync::Notify::new(),
            storage,
            pending_appends: Arc::new(InflightTracker::new()),
            append_lock: std::sync::Mutex::new(()),
            start_offset: std::sync::Mutex::new(None),
        })
    }

    /// Whether this handle writes to that shard, as it is served now.
    pub fn serves(&self, shard: &Arc<Shard>) -> bool {
        Arc::ptr_eq(&self.shard, shard)
    }

    /// The offset of the stream's first record in the shard's objects.
    async fn first_offset(&self) -> Result<Option<u64>, StreamError> {
        let index = self.shard.index();
        let (removals, next) = (index.removals(), index.next());
        let known = *self.start_offset.lock().expect("start offset poisoned");
        if let Some(known) = known
            && known.valid(removals, next)
        {
            return Ok(known.offset);
        }

        let offset = index.start(self.stream_id).await?;
        *self.start_offset.lock().expect("start offset poisoned") = Some(StartOffset {
            removals,
            next,
            offset,
        });
        Ok(offset)
    }

    /// Refuses appends and fetches from here on. A handle stops when its
    /// shard is released and when an append fails, since offsets after a
    /// failed append would leave a hole.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.progress.notify_waiters();
    }

    pub fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Whether no append is in flight.
    pub fn idle(&self) -> bool {
        self.pending_appends.idle()
    }

    /// Resolves once no append is in flight.
    pub async fn wait_idle(&self) {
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
        if self.stopped() || !self.shard.serving() {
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
        let payload = record.payload();
        let durable = self.storage.submit(context, record);
        drop(guard);
        Ok((offset, count, payload, durable))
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
                self.progress.notify_waiters();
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

    /// Records below this offset are gone for a reader: the stream was
    /// trimmed to it, or the retention policy keeps nothing below it.
    fn gone_below(&self) -> u64 {
        let trimmed = self.shard.trimmed(self.stream_id);
        let expired = self.shard.expired(self.stream_id);

        trimmed.max(expired).unwrap_or(0)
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

    async fn durable(&self, offset: u64) -> Result<(), StreamError> {
        loop {
            let progress = self.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();

            if self.confirm_offset() >= offset {
                return Ok(());
            }
            if self.stopped() {
                return Err(self.closed());
            }
            progress.await;
        }
    }

    async fn start_offset(&self) -> Result<u64, StreamError> {
        let first = self.first_offset().await?;
        let start = first.unwrap_or(self.origin);
        Ok(start.max(self.gone_below()))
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
        let this = self.this.upgrade().ok_or_else(|| self.closed())?;
        this.submit_append(context, batch)?.durable().await
    }

    fn submit_append(
        self: Arc<Self>,
        context: AppendContext,
        batch: RecordBatch,
    ) -> Result<PendingAppend, StreamError> {
        let start = std::time::Instant::now();
        let guard = self.pending_appends.begin();
        let (offset, count, payload, durable) = self.admit_append(context, batch)?;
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
        Ok(PendingAppend::new(offset, payload, rx))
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
        if end_offset > self.confirm_offset() || start_offset < self.gone_below() {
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
    use std::time::Duration;

    use s3stream_object::{MemoryObjectStorage, ObjectStorage};

    use super::*;
    use crate::cache::log_cache::Scope;
    use crate::shard::{MemoryManifest, Readers, ShardEpoch, Shards};
    use crate::storage::ReadDataBlock;

    const SHARD: u64 = 4;
    const STREAM: u64 = 9;

    /// Keeps every submitted record and answers reads from them. A held
    /// record is durable only once it is let go.
    #[derive(Default)]
    struct MemoryStorage {
        records: Mutex<Vec<StreamRecordBatch>>,
        failing: AtomicBool,
        holding: AtomicBool,
        held: Mutex<Vec<tokio::sync::oneshot::Sender<Result<(), StreamError>>>>,
    }

    impl MemoryStorage {
        fn let_go(&self, failed: bool) {
            for held in self.held.lock().unwrap().drain(..) {
                let result = match failed {
                    true => Err(StreamError::Unexpected("wal closed".into())),
                    false => Ok(()),
                };
                let _ = held.send(result);
            }
        }
    }

    #[async_trait]
    impl Storage for MemoryStorage {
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
            if self.holding.load(Ordering::Acquire) {
                let (tx, rx) = tokio::sync::oneshot::channel();
                self.held.lock().unwrap().push(tx);
                return Box::pin(async move { rx.await.unwrap_or(Ok(())) });
            }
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

        async fn force_upload(&self, _scope: Scope) -> Result<(), StreamError> {
            Ok(())
        }

        fn has_uncommitted(&self, _scope: Scope) -> bool {
            false
        }
    }

    async fn stream(storage: &Arc<MemoryStorage>, next_offset: u64) -> Arc<S3Stream> {
        let manifest = Arc::new(MemoryManifest::new());
        let objects: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let shards = Shards::new(
            manifest.clone(),
            Arc::new(Readers::new(objects, usize::MAX)),
        );
        let shard = shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
        S3Stream::new(shard, STREAM, next_offset, storage.clone())
    }

    fn batch(count: u32) -> RecordBatch {
        RecordBatch::new(count, 0, Bytes::from_static(b"payload"))
    }

    #[tokio::test]
    async fn a_pending_append_hands_out_the_payload_in_the_stored_records_buffer() {
        let storage = Arc::new(MemoryStorage::default());
        let stream = stream(&storage, 0).await;

        let pending = stream
            .clone()
            .submit_append(AppendContext::default(), batch(1))
            .unwrap();
        let payload = pending.payload();
        pending.durable().await.unwrap();

        let stored = storage.records.lock().unwrap()[0].encoded();
        let buffer = stored.as_ptr_range();
        assert_eq!(payload.as_ref(), b"payload");
        assert!(buffer.contains(&payload.as_ptr()));
    }

    #[tokio::test]
    async fn appends_continue_where_the_stream_ended() {
        let storage = Arc::new(MemoryStorage::default());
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
        let storage = Arc::new(MemoryStorage::default());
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
        stream.wait_idle().await;
        assert_eq!(stream.confirm_offset(), 5);
    }

    #[tokio::test]
    async fn an_append_whose_caller_stopped_waiting_still_counts_as_in_flight() {
        let storage = Arc::new(MemoryStorage::default());
        let stream = stream(&storage, 0).await;
        storage.holding.store(true, Ordering::Release);

        let append = stream.append(AppendContext::default(), batch(1));
        let abandoned = tokio::time::timeout(Duration::from_millis(20), append).await;
        assert!(abandoned.is_err());
        assert!(!stream.idle(), "the record is still on its way");

        storage.let_go(false);
        stream.wait_idle().await;
        assert_eq!(stream.confirm_offset(), 1);
    }

    #[tokio::test]
    async fn durable_waits_for_what_was_submitted_before_it() {
        let storage = Arc::new(MemoryStorage::default());
        let stream = stream(&storage, 0).await;
        storage.holding.store(true, Ordering::Release);
        let _pending = stream
            .clone()
            .submit_append(AppendContext::default(), batch(3))
            .unwrap();

        let mut durable = std::pin::pin!(stream.durable(3));
        let early = tokio::time::timeout(Duration::from_millis(50), &mut durable).await;
        assert!(early.is_err(), "not durable while the append is held");

        storage.let_go(false);
        durable.await.unwrap();
        assert!(stream.durable(2).await.is_ok());
    }

    #[tokio::test]
    async fn durable_fails_when_an_append_before_it_fails() {
        let storage = Arc::new(MemoryStorage::default());
        let stream = stream(&storage, 0).await;
        storage.holding.store(true, Ordering::Release);
        let _pending = stream
            .clone()
            .submit_append(AppendContext::default(), batch(1))
            .unwrap();
        let durable = tokio::spawn({
            let stream = stream.clone();
            async move { stream.durable(1).await }
        });
        tokio::task::yield_now().await;

        storage.let_go(true);

        let answer = tokio::time::timeout(Duration::from_secs(1), durable)
            .await
            .expect("answered once the append failed")
            .unwrap();
        assert!(matches!(answer, Err(StreamError::Closed { .. })));
    }

    #[tokio::test]
    async fn a_failed_append_stops_the_stream() {
        let storage = Arc::new(MemoryStorage::default());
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

    #[test]
    fn a_start_is_looked_for_again_only_when_the_objects_changed_in_a_way_that_matters() {
        let found = StartOffset {
            removals: 2,
            next: 7,
            offset: Some(40),
        };
        let not_found = StartOffset {
            offset: None,
            ..found
        };

        assert!(found.valid(2, 7));
        assert!(found.valid(2, 9), "an added object leaves a found start");
        assert!(!found.valid(3, 7), "a removed object may have held it");

        assert!(not_found.valid(2, 7), "nothing changed, still not found");
        assert!(!not_found.valid(2, 9), "the added object may hold it");
        assert!(!not_found.valid(3, 7));
    }

    #[tokio::test]
    async fn a_trim_moves_the_start_and_refuses_reads_below_it() {
        let storage = Arc::new(MemoryStorage::default());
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
    async fn records_the_policy_no_longer_keeps_are_gone_for_a_reader() {
        let storage = Arc::new(MemoryStorage::default());
        let stream = stream(&storage, 0).await;
        for _ in 0..6 {
            stream
                .append(AppendContext::default(), batch(1))
                .await
                .unwrap();
        }

        stream.shard.set_expired([(stream.stream_id, 4)].into());

        assert_eq!(stream.start_offset().await.unwrap(), 4);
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

        stream.shard.set_expired(Default::default());
        assert_eq!(stream.start_offset().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_fetch_stays_within_what_the_stream_holds() {
        let storage = Arc::new(MemoryStorage::default());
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
