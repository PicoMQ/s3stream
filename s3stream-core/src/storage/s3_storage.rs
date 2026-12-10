//! S3Storage: the heart of the engine. Two-log append, stitched reads, upload
//! orchestration, recovery.
//!
//! Specification: `specification/upload-protocol.md`.
//!
//! Cache puts happen in WAL confirm order: the storage registers itself as
//! the WAL's `AppendListener`, invoked from the WAL's ordered completion
//! loop. Backoff records queue behind a 100ms drain timer.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot, watch};

use s3stream_codec::StreamRecordBatch;
use s3stream_object::ObjectStorage;
use s3stream_wal::{RecordOffset, WalError, WriteAheadLog};

use crate::api::StreamError;
use crate::api::results::CacheAccessType;
use crate::cache::block_cache::S3BlockCache;
use crate::cache::log_cache::{LogCache, LogCacheBlock, MATCH_ALL_STREAMS};
use crate::context::{AppendContext, FetchContext};
use crate::shard::Shards;
use crate::storage::confirm::{ConfirmWal, LazyCommit};
use crate::storage::recovery::{self, Expected};
use crate::storage::upload::UploadWalTask;
use crate::storage::{ReadDataBlock, Storage};

pub use crate::failover::{LogStorageFailureHandler, StorageFailureHandler};

/// Configuration for the storage pipeline (subset of the facade `Config` it consumes).
#[derive(Debug, Clone)]
pub struct S3StorageConfig {
    pub wal_cache_size: u64,
    /// Seal threshold for LogCache blocks. Clamped to `<= 2/5 * wal_cache_size`
    /// append).
    pub wal_upload_threshold: u64,
    pub wal_upload_interval_ms: u64,
    pub object_block_size: usize,
    pub object_part_size: usize,
}

impl S3StorageConfig {
    /// Sensible defaults for tests (small thresholds so paths trigger quickly).
    pub fn test_defaults() -> Self {
        Self {
            wal_cache_size: 200 * 1024 * 1024,
            wal_upload_threshold: 16 * 1024 * 1024,
            wal_upload_interval_ms: 0,
            object_block_size: 1024 * 1024,
            object_part_size: 16 * 1024 * 1024,
        }
    }
}

#[derive(Clone)]
struct Completion {
    tx: Arc<watch::Sender<Option<Result<(), String>>>>,
}

impl Completion {
    fn new() -> Self {
        let (tx, _) = watch::channel(None);
        Self { tx: Arc::new(tx) }
    }

    fn completed() -> Self {
        let completion = Self::new();
        completion.complete(Ok(()));
        completion
    }

    fn complete(&self, result: Result<(), String>) {
        self.tx.send_if_modified(|value| {
            if value.is_none() {
                *value = Some(result);
                true
            } else {
                false
            }
        });
    }

    async fn wait(&self) -> Result<(), StreamError> {
        let mut rx = self.tx.subscribe();
        let value = rx
            .wait_for(|value| value.is_some())
            .await
            .map_err(|_| StreamError::Unexpected("completion dropped".into()))?;
        value.clone().unwrap().map_err(StreamError::Unexpected)
    }
}

struct WalWriteRequest {
    record: StreamRecordBatch,
    ack: oneshot::Sender<Result<(), StreamError>>,
}

struct TaskContext {
    cache: Arc<LogCacheBlock>,
    task: tokio::sync::Mutex<UploadWalTask>,
    /// Shared with the task's limiter so `burst` needs no task lock.
    burst: Box<dyn Fn() + Send + Sync>,
    cf: Completion,
    trim_cf: Completion,
    upload_done: Completion,
    force: AtomicBool,
}

struct LazyCommitState {
    commit_cf: Completion,
    trim_cf: Completion,
}

struct StorageInner {
    config: S3StorageConfig,
    wal: Arc<dyn WriteAheadLog>,
    confirm_wal: Arc<ConfirmWal>,
    log_cache: Arc<LogCache>,
    block_cache: Arc<dyn S3BlockCache>,
    object_storage: Arc<dyn ObjectStorage>,
    shards: Arc<Shards>,
    failure_handler: Arc<dyn StorageFailureHandler>,

    cache_put_lock: Mutex<()>,
    backoff: Mutex<VecDeque<WalWriteRequest>>,
    inflight_tasks: Mutex<Vec<Arc<TaskContext>>>,
    lazy_upload_queue: Mutex<Vec<Arc<LazyCommitState>>>,
    prepare_tx: mpsc::UnboundedSender<Arc<TaskContext>>,
    commit_tx: mpsc::UnboundedSender<Arc<TaskContext>>,
    force_upload_scheduled: AtomicBool,
    need_force_upload: AtomicBool,
    force_ticker_deadline: Mutex<Instant>,
    inflight_trims: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    max_data_write_rate: Mutex<f64>,
    shutdown: AtomicBool,
    background: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// The delta-WAL storage engine.
pub struct S3Storage {
    inner: Arc<StorageInner>,
}

impl S3Storage {
    /// Wire the pipeline (no I/O, `startup` opens the WAL).
    pub fn new(
        config: S3StorageConfig,
        wal: Arc<dyn WriteAheadLog>,
        block_cache: Arc<dyn S3BlockCache>,
        object_storage: Arc<dyn ObjectStorage>,
        shards: Arc<Shards>,
        failure_handler: Arc<dyn StorageFailureHandler>,
    ) -> Self {
        let mut config = config;
        let clamped = (config.wal_cache_size * 2 / 5).min(config.wal_upload_threshold);
        if clamped != config.wal_upload_threshold {
            tracing::info!(
                configured = config.wal_upload_threshold,
                adjusted = clamped,
                "walUploadThreshold too large, adjusted"
            );
            config.wal_upload_threshold = clamped;
        }
        let log_cache = Arc::new(LogCache::new(
            config.wal_cache_size,
            config.wal_upload_threshold.max(1),
        ));

        let (prepare_tx, prepare_rx) = mpsc::unbounded_channel();
        let (commit_tx, commit_rx) = mpsc::unbounded_channel();

        let inner = Arc::new_cyclic(|weak: &Weak<StorageInner>| {
            let commit_weak = weak.clone();
            let confirm_wal = Arc::new(ConfirmWal::new(
                Arc::clone(&wal),
                Arc::new(move |lazy: LazyCommit| {
                    let weak = commit_weak.clone();
                    Box::pin(async move {
                        match weak.upgrade() {
                            Some(inner) => inner.lazy_upload(lazy).await,
                            None => Err(StreamError::Unexpected("storage dropped".into())),
                        }
                    })
                        as futures::future::BoxFuture<'static, Result<(), StreamError>>
                }),
            ));
            StorageInner {
                config,
                wal: Arc::clone(&wal),
                confirm_wal,
                log_cache,
                block_cache,
                object_storage,
                shards,
                failure_handler,
                cache_put_lock: Mutex::new(()),
                backoff: Mutex::new(VecDeque::new()),
                inflight_tasks: Mutex::new(Vec::new()),
                lazy_upload_queue: Mutex::new(Vec::new()),
                prepare_tx,
                commit_tx,
                force_upload_scheduled: AtomicBool::new(false),
                need_force_upload: AtomicBool::new(false),
                force_ticker_deadline: Mutex::new(Instant::now()),
                inflight_trims: Mutex::new(Vec::new()),
                max_data_write_rate: Mutex::new(0.0),
                shutdown: AtomicBool::new(false),
                background: Mutex::new(Vec::new()),
            }
        });

        // The in-order confirm hook: cache put + ConfirmWAL fan-out happen in WAL
        {
            let weak = Arc::downgrade(&inner);
            wal.set_append_listener(Arc::new(move |record, offset, next| {
                if let Some(inner) = weak.upgrade() {
                    inner.handle_append_confirm(record, offset, next);
                }
            }));
        }

        let mut handles = Vec::new();
        handles.push(tokio::spawn(prepare_worker(
            Arc::downgrade(&inner),
            prepare_rx,
        )));
        handles.push(tokio::spawn(commit_worker(
            Arc::downgrade(&inner),
            commit_rx,
        )));
        {
            let weak = Arc::downgrade(&inner);
            handles.push(tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(100));
                loop {
                    interval.tick().await;
                    let Some(inner) = weak.upgrade() else { return };
                    if inner.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    inner.try_drain_backoff_records();
                }
            }));
        }
        if inner.config.wal_upload_interval_ms > 0 {
            let weak = Arc::downgrade(&inner);
            let interval_ms = inner.config.wal_upload_interval_ms;
            handles.push(tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));
                interval.tick().await; // skip the immediate first tick
                loop {
                    interval.tick().await;
                    let Some(inner) = weak.upgrade() else { return };
                    if inner.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    drop(inner.lazy_upload(LazyCommit {
                        lazy_linger_ms: interval_ms,
                        await_trim: false,
                    }));
                }
            }));
        }
        *inner.background.lock().expect("background poisoned") = handles;

        Self { inner }
    }

    /// The confirm-WAL side door for hosts.
    pub fn confirm_wal(&self) -> Arc<ConfirmWal> {
        Arc::clone(&self.inner.confirm_wal)
    }

    /// Replays a WAL into the shards this engine serves, then empties it.
    ///
    /// Works on this node's own WAL after a restart and on another node's WAL
    /// after its shards were adopted here. A record is kept when its shard is
    /// served and its stream has nothing at that offset yet. Records of
    /// shards that are not served are dropped: their owner released them
    /// with everything uploaded, or another node replays them.
    pub async fn recover(
        config: &S3StorageConfig,
        wal: &dyn WriteAheadLog,
        object_storage: &Arc<dyn ObjectStorage>,
        shards: &Arc<Shards>,
    ) -> Result<(), StreamError> {
        let iterator = wal.recover();
        recovery::recover(
            iterator,
            1 << 29,
            |shard_id: u64, stream_id: u64| {
                let shards = Arc::clone(shards);
                async move {
                    let shard = match shards.get(shard_id) {
                        Ok(shard) => shard,
                        Err(StreamError::NotServed { .. }) => return Ok(Expected::Nothing),
                        Err(error) => return Err(error),
                    };
                    Ok(match shard.index().end(stream_id).await? {
                        Some(end) => Expected::Offset(end),
                        None => Expected::Any,
                    })
                }
            },
            |block: Arc<LogCacheBlock>| {
                let object_storage = Arc::clone(object_storage);
                let shards = Arc::clone(shards);
                async move {
                    if block.size() == 0 {
                        return Ok(());
                    }
                    tracing::info!(bytes = block.size(), "recovering records from crash");
                    let records: BTreeMap<_, _> = block.records().into_iter().collect();
                    let now_ms = now_ms();
                    let mut task =
                        UploadWalTask::plan(config, records, f64::INFINITY, now_ms, now_ms);
                    task.prepare(shards.manifest().as_ref()).await?;
                    task.upload(object_storage).await?;
                    task.commit(&shards).await?;
                    Ok(())
                }
            },
        )
        .await?;

        wal.reset().await?;
        Ok(())
    }

    async fn read0(
        &self,
        context: FetchContext,
        shard_id: u64,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<ReadDataBlock, StreamError> {
        let inner = &self.inner;
        let log_cache_records = inner
            .log_cache
            .get(stream_id, start_offset, end_offset, max_bytes);
        if !log_cache_records.is_empty() && log_cache_records[0].base_offset() <= start_offset {
            return Ok(ReadDataBlock {
                records: log_cache_records,
                cache_access: CacheAccessType::DeltaWalCacheHit,
            });
        }
        if context.fast_read {
            // Fast read fails fast when it would touch the block cache.
            return Err(StreamError::FastReadFailFast);
        }
        let cache_end_offset = log_cache_records
            .first()
            .map(|r| r.base_offset())
            .unwrap_or(end_offset);
        let shard = inner.shards.get(shard_id)?;
        let block_result = inner
            .block_cache
            .read(&shard, stream_id, start_offset, cache_end_offset, max_bytes)
            .await?;
        let mut records = block_result.records;
        let mut remaining =
            max_bytes.saturating_sub(records.iter().map(|r| r.size()).sum::<usize>());
        for record in log_cache_records {
            if remaining == 0 {
                break;
            }
            remaining = remaining.saturating_sub(record.size());
            records.push(record);
        }
        continuous_check(&records)?;
        Ok(ReadDataBlock {
            records,
            cache_access: block_result.cache_access,
        })
    }
}

#[async_trait]
impl Storage for S3Storage {
    async fn startup(&self) -> Result<(), StreamError> {
        tracing::info!("S3Storage starting");
        self.inner.wal.start().await.map_err(StreamError::from)?;
        tracing::info!("S3Storage start completed");
        Ok(())
    }

    async fn recover(&self) -> Result<(), StreamError> {
        Self::recover(
            &self.inner.config,
            &*self.inner.wal,
            &self.inner.object_storage,
            &self.inner.shards,
        )
        .await
    }

    async fn shutdown(&self) {
        let inner = &self.inner;
        inner.shutdown.store(true, Ordering::Release);
        let drained: Vec<WalWriteRequest> = {
            let mut backoff = inner.backoff.lock().expect("backoff poisoned");
            backoff.drain(..).collect()
        };
        for request in drained {
            let _ = request
                .ack
                .send(Err(StreamError::Unexpected("S3Storage is shutdown".into())));
        }
        inner.finish_trims().await;
        inner.wal.shutdown_gracefully().await;
        for handle in inner
            .background
            .lock()
            .expect("background poisoned")
            .drain(..)
        {
            handle.abort();
        }
    }

    /// Protocol: admission check (LogCache capacity) -> WAL append -> on confirm the
    /// WAL listener puts into LogCache (in confirm order) and may seal + schedule an
    /// upload -> caller completes. OverCapacity from the WAL => backpressure + force
    /// upload.
    ///
    /// `S3Storage#append` enqueues on the calling thread and returns its
    /// future. So submit order is persistence order for pipelined callers.
    fn submit(
        &self,
        _context: AppendContext,
        record: StreamRecordBatch,
    ) -> futures::future::BoxFuture<'static, Result<(), StreamError>> {
        let start = std::time::Instant::now();
        let (ack, rx) = oneshot::channel();
        let request = WalWriteRequest { record, ack };
        self.inner.append0(request);
        Box::pin(async move {
            let result = rx
                .await
                .map_err(|_| StreamError::Unexpected("append dropped".into()))?;
            crate::metrics::record_operation_latency(
                crate::metrics::S3Operation::AppendStorage,
                start.elapsed().as_nanos() as i64,
            );
            result
        })
    }

    async fn read(
        &self,
        context: FetchContext,
        shard_id: u64,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<ReadDataBlock, StreamError> {
        let start = std::time::Instant::now();
        let result = self
            .read0(
                context,
                shard_id,
                stream_id,
                start_offset,
                end_offset,
                max_bytes,
            )
            .await;
        crate::metrics::record_operation_latency(
            crate::metrics::S3Operation::ReadStorage,
            start.elapsed().as_nanos() as i64,
        );
        result
    }

    /// 100ms grouped, then wait for every
    /// inflight task containing the stream.
    async fn force_upload(&self, stream_id: u64) -> Result<(), StreamError> {
        let inner = Arc::clone(&self.inner);
        if !inner.holds(stream_id) {
            return Ok(());
        }
        inner.force_tick().await;
        inner.upload_delta_wal(stream_id, true);
        let waits: Vec<Completion> = {
            let tasks = inner.inflight_tasks.lock().expect("inflight poisoned");
            tasks
                .iter()
                .filter(|t| t.cache.contains_stream(stream_id))
                .map(|t| t.cf.clone())
                .collect()
        };
        for cf in waits {
            cf.wait().await?;
        }
        Ok(())
    }
}

impl StorageInner {
    /// Whether records of the stream are confirmed but not committed yet.
    fn holds(&self, stream_id: u64) -> bool {
        if self.log_cache.holds(stream_id) {
            return true;
        }
        self.inflight_tasks
            .lock()
            .expect("inflight poisoned")
            .iter()
            .any(|task| task.cache.contains_stream(stream_id))
    }

    fn try_acquire_permit(&self) -> bool {
        self.log_cache.size() < self.log_cache.capacity()
    }

    /// Admit a fresh append. Returns true when the request was parked in the
    /// backoff queue instead of reaching the WAL.
    fn append0(self: &Arc<Self>, request: WalWriteRequest) -> bool {
        if !self.backoff.lock().expect("backoff poisoned").is_empty() {
            // Queue behind earlier waiting appends to keep stream order.
            self.backoff
                .lock()
                .expect("backoff poisoned")
                .push_back(request);
            return true;
        }
        if !self.try_acquire_permit() {
            self.backoff
                .lock()
                .expect("backoff poisoned")
                .push_back(request);
            tracing::warn!(
                size = self.log_cache.size(),
                capacity = self.log_cache.capacity(),
                "[BACKOFF] log cache full"
            );
            self.burst_inflight();
            return true;
        }
        // Place the record before returning, so callers that submitted in a
        // given order are in the log in that order. Deferring this into the
        // spawned task below would hand the ordering decision to the scheduler,
        // and the log cache rejects a batch that is not contiguous with the
        // previous one for its stream.
        match self.wal.submit(request.record.clone()) {
            Ok(pending) => {
                self.spawn_durable_ack(pending, request.ack);
                false
            }
            Err(WalError::OverCapacity { .. }) => {
                // WAL-full backpressure. Requeue and force upload.
                tracing::warn!("[BACKOFF] wal over capacity");
                self.maybe_force_upload();
                self.backoff
                    .lock()
                    .expect("backoff poisoned")
                    .push_back(request);
                true
            }
            Err(e) => {
                self.fail_request(request.ack, e);
                false
            }
        }
    }

    /// The 100 ms retry loop for backed-off appends.
    ///
    /// The head request stays queued until the WAL accepts it, like the Java
    /// `tryDrainBackoffRecords` peek-then-poll. Removing it first would drop
    /// the request on failed admission and let fresh appends overtake an
    /// empty-looking queue, leaving offset holes.
    fn try_drain_backoff_records(self: &Arc<Self>) {
        loop {
            let record = {
                let backoff = self.backoff.lock().expect("backoff poisoned");
                match backoff.front() {
                    Some(request) => request.record.clone(),
                    None => return,
                }
            };
            if !self.try_acquire_permit() {
                tracing::warn!("try drain backoff record fail, still backoff");
                self.burst_inflight();
                return;
            }
            let outcome = self.wal.submit(record);
            if matches!(outcome, Err(WalError::OverCapacity { .. })) {
                tracing::warn!("try drain backoff record fail, still backoff");
                self.maybe_force_upload();
                return;
            }
            let request = self
                .backoff
                .lock()
                .expect("backoff poisoned")
                .pop_front()
                .expect("only the drain task removes backoff entries");
            match outcome {
                Ok(pending) => self.spawn_durable_ack(pending, request.ack),
                Err(WalError::OverCapacity { .. }) => unreachable!("handled above"),
                Err(e) => self.fail_request(request.ack, e),
            }
        }
    }

    /// Complete the append once the WAL reports durability.
    fn spawn_durable_ack(
        self: &Arc<Self>,
        pending: s3stream_wal::PendingAppend,
        ack: oneshot::Sender<Result<(), StreamError>>,
    ) {
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            match pending.durable.await {
                Ok(_result) => {
                    // Cache put already happened in the WAL's in-order confirm hook.
                    let _ = ack.send(Ok(()));
                }
                Err(e) => {
                    tracing::error!(error = %e, "append WAL fail");
                    let error = StreamError::from(e);
                    inner.failure_handler.handle(&error).await;
                    let _ = ack.send(Err(error));
                }
            }
        });
    }

    /// A hard WAL error, not backpressure. Report and fail the append.
    fn fail_request(self: &Arc<Self>, ack: oneshot::Sender<Result<(), StreamError>>, e: WalError) {
        tracing::error!(error = %e, "append WAL fail");
        let error = StreamError::from(e);
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            inner.failure_handler.handle(&error).await;
            let _ = ack.send(Err(error));
        });
    }

    /// The in-order confirm hook. Runs in WAL confirm order by construction.
    fn handle_append_confirm(
        self: &Arc<Self>,
        record: &StreamRecordBatch,
        offset: RecordOffset,
        next: RecordOffset,
    ) {
        self.confirm_wal.on_append(record, offset, next);
        let (archived, added) = {
            let _guard = self.cache_put_lock.lock().expect("cache put poisoned");
            let mut added = self.log_cache.put(record.clone());
            let mut archived = false;
            if !added {
                if let Some(block) = self
                    .log_cache
                    .archive_current_block_if_contains(MATCH_ALL_STREAMS)
                {
                    self.submit_block_upload(block, false);
                    archived = true;
                }
                added = self.log_cache.put(record.clone());
            }
            self.log_cache.set_last_record_offset(offset);
            (archived, added)
        };
        if archived {
            self.notify_lazy_upload();
        }
        if !added {
            // Retry also failed (offset-span overflow): trigger another upload.
            self.upload_delta_wal(MATCH_ALL_STREAMS, false);
        }
    }

    fn maybe_force_upload(self: &Arc<Self>) {
        let has_inflight_force = self
            .inflight_tasks
            .lock()
            .expect("inflight poisoned")
            .iter()
            .any(|t| t.force.load(Ordering::Relaxed));
        if has_inflight_force {
            self.need_force_upload.store(true, Ordering::Release);
            return;
        }
        if self
            .force_upload_scheduled
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.force_upload_all();
        } else {
            self.need_force_upload.store(true, Ordering::Release);
        }
    }

    fn force_upload_all(self: &Arc<Self>) {
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            inner.force_tick().await;
            let cf = inner.upload_delta_wal(MATCH_ALL_STREAMS, true);
            let _ = cf.wait().await;
            inner.force_upload_scheduled.store(false, Ordering::Release);
            if inner
                .need_force_upload
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                inner.force_upload_all();
            }
        });
    }

    /// 100ms batching window shared across callers.
    async fn force_tick(&self) {
        let deadline = {
            let mut deadline = self.force_ticker_deadline.lock().expect("ticker poisoned");
            let now = Instant::now();
            if *deadline <= now {
                *deadline = now + Duration::from_millis(100);
            }
            *deadline
        };
        tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
    }

    fn lazy_upload(
        self: &Arc<Self>,
        lazy: LazyCommit,
    ) -> impl std::future::Future<Output = Result<(), StreamError>> + Send + 'static + use<> {
        let state = Arc::new(LazyCommitState {
            commit_cf: Completion::new(),
            trim_cf: Completion::new(),
        });
        self.lazy_upload_queue
            .lock()
            .expect("lazy poisoned")
            .push(Arc::clone(&state));
        let inner = Arc::clone(self);
        let queued = Arc::clone(&state);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(lazy.lazy_linger_ms)).await;
            let still_queued = inner
                .lazy_upload_queue
                .lock()
                .expect("lazy poisoned")
                .iter()
                .any(|s| Arc::ptr_eq(s, &queued));
            if still_queued {
                if lazy.lazy_linger_ms == 0 {
                    inner.force_upload_all();
                } else {
                    inner.upload_delta_wal(MATCH_ALL_STREAMS, false);
                }
            }
        });
        async move {
            if lazy.await_trim {
                state.trim_cf.wait().await
            } else {
                state.commit_cf.wait().await
            }
        }
    }

    fn upload_delta_wal(self: &Arc<Self>, stream_id: u64, force: bool) -> Completion {
        let cf = {
            let _guard = self.cache_put_lock.lock().expect("cache put poisoned");
            match self.log_cache.archive_current_block_if_contains(stream_id) {
                Some(block) => self.submit_block_upload(block, force),
                None => Completion::completed(),
            }
        };
        self.notify_lazy_upload();
        cf
    }

    /// Build the upload task (rate from write pressure), register it
    /// inflight, and feed the ordered prepare pipeline. Callers hold
    /// `cache_put_lock` from archiving the block until here, so a block is
    /// never out of the cache without being inflight, which `force_upload`
    /// relies on to wait for every block holding its stream.
    fn submit_block_upload(self: &Arc<Self>, block: Arc<LogCacheBlock>, force: bool) -> Completion {
        let elapsed_ms = block
            .first_record()
            .map_or(0, |at| at.elapsed().as_millis() as u64);
        let rate = if force || elapsed_ms <= 100 {
            f64::INFINITY
        } else {
            let mut max_rate = self.max_data_write_rate.lock().expect("rate poisoned");
            let rate = block.size() as f64 * 1000.0 / (elapsed_ms.min(20_000) as f64);
            if rate > *max_rate {
                *max_rate = rate;
            }
            *max_rate
        };
        let records: BTreeMap<_, _> = block.records().into_iter().collect();
        let newest_ms = now_ms();
        let oldest_ms = newest_ms.saturating_sub(i64::try_from(elapsed_ms).unwrap_or(i64::MAX));
        let task = UploadWalTask::plan(&self.config, records, rate, oldest_ms, newest_ms);
        let limiter_burst = {
            let task_burst: Arc<crate::storage::upload::AsyncRateLimiter> = task.limiter();
            Box::new(move || task_burst.burst()) as Box<dyn Fn() + Send + Sync>
        };
        let context = Arc::new(TaskContext {
            cache: block,
            task: tokio::sync::Mutex::new(task),
            burst: limiter_burst,
            cf: Completion::new(),
            trim_cf: Completion::new(),
            upload_done: Completion::new(),
            force: AtomicBool::new(force),
        });
        {
            let mut inflight = self.inflight_tasks.lock().expect("inflight poisoned");
            inflight.push(Arc::clone(&context));
            if force {
                burst(&inflight);
            }
        }
        let _ = self.prepare_tx.send(Arc::clone(&context));
        context.cf.clone()
    }

    fn notify_lazy_upload(self: &Arc<Self>) {
        let tasks: Vec<Arc<LazyCommitState>> = {
            let mut queue = self.lazy_upload_queue.lock().expect("lazy poisoned");
            queue.drain(..).collect()
        };
        if tasks.is_empty() {
            return;
        }
        let inflight: Vec<Arc<TaskContext>> = {
            let inflight = self.inflight_tasks.lock().expect("inflight poisoned");
            inflight.clone()
        };
        tokio::spawn(async move {
            let mut commit_result: Result<(), String> = Ok(());
            for ctx in &inflight {
                if let Err(e) = ctx.cf.wait().await {
                    commit_result = Err(e.to_string());
                    break;
                }
            }
            for task in &tasks {
                task.commit_cf.complete(commit_result.clone());
            }
            let mut trim_result: Result<(), String> = Ok(());
            for ctx in &inflight {
                if let Err(e) = ctx.trim_cf.wait().await {
                    trim_result = Err(e.to_string());
                    break;
                }
            }
            for task in &tasks {
                task.trim_cf.complete(trim_result.clone());
            }
        });
    }

    /// A full log cache parks appends until an upload frees a block, so the
    /// uploads in flight stop pacing themselves.
    fn burst_inflight(&self) {
        burst(&self.inflight_tasks.lock().expect("inflight poisoned"));
    }

    fn remove_inflight(&self, context: &Arc<TaskContext>) {
        let mut inflight = self.inflight_tasks.lock().expect("inflight poisoned");
        inflight.retain(|c| !Arc::ptr_eq(c, context));
    }

    fn trim(self: &Arc<Self>, offset: RecordOffset, cf: Completion) {
        tracing::info!(?offset, "try trim WAL");
        let inner = Arc::clone(self);
        let handle = tokio::spawn(async move {
            let result = inner.wal.trim(offset).await.map_err(|e| e.to_string());
            cf.complete(result);
        });
        let mut inflight = self.inflight_trims.lock().expect("trim tasks poisoned");
        inflight.retain(|h| !h.is_finished());
        inflight.push(handle);
    }

    /// Awaits spawned trims, so no trim task survives shutdown to delete
    /// objects under a successor's recovery.
    async fn finish_trims(self: &Arc<Self>) {
        let inflight: Vec<tokio::task::JoinHandle<()>> = {
            let mut tasks = self.inflight_trims.lock().expect("trim tasks poisoned");
            tasks.drain(..).collect()
        };
        for handle in inflight {
            let _ = handle.await;
        }
    }
}

fn burst(inflight: &[Arc<TaskContext>]) {
    for context in inflight {
        context.force.store(true, Ordering::Relaxed);
        (context.burst)();
    }
}

async fn prepare_worker(
    weak: Weak<StorageInner>,
    mut rx: mpsc::UnboundedReceiver<Arc<TaskContext>>,
) {
    while let Some(context) = rx.recv().await {
        let Some(inner) = weak.upgrade() else { return };
        let prepare_result = {
            let mut task = context.task.lock().await;
            task.prepare(inner.shards.manifest().as_ref()).await
        };
        if let Err(e) = prepare_result {
            tracing::error!(error = %e, "unexpected exception when prepare stream set object");
            context.cf.complete(Err(e.to_string()));
            context.trim_cf.complete(Err("prepare failed".into()));
            inner.remove_inflight(&context);
            continue;
        }
        // Upload concurrently. Completion signaled via upload_done.
        {
            let context = Arc::clone(&context);
            let object_storage = Arc::clone(&inner.object_storage);
            tokio::spawn(async move {
                let result = {
                    let mut task = context.task.lock().await;
                    task.upload(object_storage).await
                };
                context
                    .upload_done
                    .complete(result.map_err(|e| e.to_string()));
            });
        }
        let _ = inner.commit_tx.send(context);
    }
}

async fn commit_worker(
    weak: Weak<StorageInner>,
    mut rx: mpsc::UnboundedReceiver<Arc<TaskContext>>,
) {
    let mut poisoned: Option<String> = None;
    while let Some(context) = rx.recv().await {
        let Some(inner) = weak.upgrade() else { return };
        if let Some(reason) = &poisoned {
            context.cf.complete(Err(reason.clone()));
            context.trim_cf.complete(Err(reason.clone()));
            inner.remove_inflight(&context);
            continue;
        }
        let result = async {
            context
                .upload_done
                .wait()
                .await
                .map_err(|e| e.to_string())?;
            let mut task = context.task.lock().await;
            task.commit(&inner.shards).await.map_err(|e| e.to_string())
        }
        .await;
        match result {
            Ok(()) => {
                if let Some(offset) = context.cache.last_record_offset() {
                    inner.trim(offset, context.trim_cf.clone());
                } else {
                    context.trim_cf.complete(Ok(()));
                }
                // Transfer records ownership to the block cache era.
                inner.log_cache.mark_free(&context.cache);
                context.cf.complete(Ok(()));
                inner.remove_inflight(&context);
            }
            Err(reason) => {
                tracing::error!(%reason, "[FATAL] commit stream set object failed; poisoning commit pipeline");
                context.cf.complete(Err(reason.clone()));
                context.trim_cf.complete(Err(reason.clone()));
                inner.remove_inflight(&context);
                poisoned = Some(reason);
            }
        }
    }
}

fn now_ms() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// Verify a stitched read result is offset-contiguous. A violation is a
/// data-loss bug. Fail loudly.
pub fn continuous_check(records: &[StreamRecordBatch]) -> Result<(), StreamError> {
    let mut expected: Option<u64> = None;
    for record in records {
        match expected {
            None => expected = Some(record.last_offset()),
            Some(e) if record.base_offset() == e => expected = Some(record.last_offset()),
            Some(e) => {
                return Err(StreamError::Unexpected(format!(
                    "continuous check failed, expected offset: {e}, actual: {}",
                    record.base_offset()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::block_cache::DirectBlockCache;
    use crate::shard::{Manifest, MemoryManifest, Readers};
    use bytes::Bytes;
    use futures::StreamExt;
    use s3stream_object::MemoryObjectStorage;
    use s3stream_wal::memory::MemoryWriteAheadLog;
    use std::sync::atomic::AtomicU64;

    const SHARD: u64 = 1;

    fn record(stream_id: u64, base_offset: u64, count: i32, payload: &[u8]) -> StreamRecordBatch {
        StreamRecordBatch::new(
            stream_id,
            SHARD,
            base_offset,
            count,
            Bytes::copy_from_slice(payload),
        )
    }

    struct Harness {
        storage: S3Storage,
        manifest: Arc<MemoryManifest>,
        shards: Arc<Shards>,
        wal: Arc<MemoryWriteAheadLog>,
        streams: AtomicU64,
    }

    impl Harness {
        fn stream(&self) -> u64 {
            self.streams.fetch_add(1, Ordering::Relaxed)
        }

        async fn end(&self, stream_id: u64) -> u64 {
            let shard = self.shards.get(SHARD).unwrap();
            shard.index().end(stream_id).await.unwrap().unwrap_or(0)
        }
    }

    fn storage(
        config: S3StorageConfig,
        wal: Arc<dyn WriteAheadLog>,
        object_storage: Arc<dyn ObjectStorage>,
        manifest: &Arc<MemoryManifest>,
    ) -> (S3Storage, Arc<Shards>) {
        let readers = Arc::new(Readers::new(Arc::clone(&object_storage), usize::MAX));
        let shards = Arc::new(Shards::new(manifest.clone(), readers));
        let storage = S3Storage::new(
            config,
            wal,
            Arc::new(DirectBlockCache),
            object_storage,
            Arc::clone(&shards),
            Arc::new(LogStorageFailureHandler),
        );
        (storage, shards)
    }

    async fn harness(config: S3StorageConfig) -> Harness {
        let manifest = Arc::new(MemoryManifest::new());
        let object_storage = Arc::new(MemoryObjectStorage::new(0));
        let wal = Arc::new(MemoryWriteAheadLog::new(1, 1));
        let (storage, shards) = storage(config, wal.clone(), object_storage, &manifest);
        shards.adopt(SHARD, manifest.assign(SHARD)).await.unwrap();
        Harness {
            storage,
            manifest,
            shards,
            wal,
            streams: AtomicU64::new(1),
        }
    }

    async fn assert_wal_drained(wal: &dyn WriteAheadLog) {
        for _ in 0..200 {
            if wal.recover().collect::<Vec<_>>().await.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("WAL not trimmed empty within 2s");
    }

    /// End-to-end: append -> read (LogCache hit) -> force upload -> read (block path).
    #[tokio::test]
    async fn append_read_upload_read() {
        let h = harness(S3StorageConfig::test_defaults()).await;
        h.storage.startup().await.unwrap();
        let s1 = h.stream();
        let s2 = h.stream();

        for i in 0..10u64 {
            h.storage
                .append(AppendContext::default(), record(s1, i, 1, &[i as u8; 64]))
                .await
                .unwrap();
            h.storage
                .append(
                    AppendContext::default(),
                    record(s2, i * 2, 2, &[i as u8; 32]),
                )
                .await
                .unwrap();
        }

        // LogCache hit.
        let read = h
            .storage
            .read(FetchContext::default(), SHARD, s1, 0, 10, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.cache_access, CacheAccessType::DeltaWalCacheHit);
        assert_eq!(read.records.len(), 10);

        // Force upload, then the data must come from committed objects.
        h.storage.force_upload(MATCH_ALL_STREAMS).await.unwrap();
        // WAL trimmed to the confirm offset (asynchronously after commit).
        assert_wal_drained(&*h.wal).await;

        let read = h
            .storage
            .read(FetchContext::default(), SHARD, s2, 0, 20, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 10);
        continuous_check(&read.records).unwrap();
        assert_eq!(read.records[0].base_offset(), 0);
        assert_eq!(read.records.last().unwrap().last_offset(), 20);
        // Committed end offsets advanced in the metadata plane.
        assert_eq!(h.end(s2).await, 20);
        h.storage.shutdown().await;
    }

    /// Backpressure regression: appends parked in the backoff queue must all
    /// land. The drain used to pop before admission and destroy the request
    /// on failure, leaving offset holes that poisoned the commit pipeline.
    #[tokio::test]
    async fn backoff_appends_are_never_dropped() {
        let mut config = S3StorageConfig::test_defaults();
        // A cache small enough that the pipelined appends below overrun it.
        config.wal_cache_size = 32 * 1024;
        config.wal_upload_threshold = 8 * 1024;
        let h = harness(config).await;
        h.storage.startup().await.unwrap();
        let stream = h.stream();

        // Enqueue ~200 KiB against a 32 KiB cache. Submit enqueues on the
        // calling thread so offsets are deterministic.
        let pending: Vec<_> = (0..100u64)
            .map(|i| {
                h.storage.submit(
                    AppendContext::default(),
                    record(stream, i, 1, &[i as u8; 2048]),
                )
            })
            .collect();
        for (i, result) in futures::future::join_all(pending)
            .await
            .into_iter()
            .enumerate()
        {
            result.unwrap_or_else(|e| panic!("append {i} dropped: {e}"));
        }

        // Every record committed, no offset holes.
        h.storage.force_upload(MATCH_ALL_STREAMS).await.unwrap();
        assert_eq!(h.end(stream).await, 100);
        h.storage.shutdown().await;
    }

    /// A block that filled slowly uploads at that slow rate. Once the cache is
    /// full and appends are parked behind it, the upload must stop pacing.
    #[tokio::test]
    async fn full_cache_bursts_uploads_in_flight() {
        let mut config = S3StorageConfig::test_defaults();
        config.wal_cache_size = 32 * 1024;
        config.wal_upload_threshold = 8 * 1024;
        let h = harness(config).await;
        h.storage.startup().await.unwrap();
        let first = h.stream();
        let second = h.stream();

        h.storage
            .submit(AppendContext::default(), record(first, 0, 1, &[0; 1024]))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;

        let flood = Instant::now();
        let mut pending: Vec<_> = (1..6u64)
            .map(|i| {
                h.storage
                    .submit(AppendContext::default(), record(first, i, 1, &[0; 1024]))
            })
            .collect();
        pending.extend((0..40u64).map(|i| {
            h.storage
                .submit(AppendContext::default(), record(second, i, 1, &[0; 1024]))
        }));
        for result in futures::future::join_all(pending).await {
            result.unwrap();
        }
        let elapsed = flood.elapsed();
        assert!(elapsed < Duration::from_millis(900), "took {elapsed:?}");
        h.storage.shutdown().await;
    }

    /// Recovery drops what the shard already holds, uploads the rest and
    /// empties the WAL.
    #[tokio::test]
    async fn recovery_uploads_what_the_shard_does_not_hold() {
        let h = harness(S3StorageConfig::test_defaults()).await;
        h.storage.startup().await.unwrap();
        let stream_id = h.stream();
        for i in 0..3u64 {
            h.storage
                .append(
                    AppendContext::default(),
                    record(stream_id, i, 1, &[9u8; 16]),
                )
                .await
                .unwrap();
        }
        h.storage.force_upload(MATCH_ALL_STREAMS).await.unwrap();
        assert_eq!(h.end(stream_id).await, 3);

        // A crash leaves the whole stream in the WAL, half of it uploaded.
        for i in 0..6u64 {
            h.wal
                .append(record(stream_id, i, 1, &[9u8; 16]))
                .await
                .unwrap();
        }
        h.storage.recover().await.unwrap();

        assert_eq!(h.end(stream_id).await, 6);
        assert_eq!(h.wal.recover().collect::<Vec<_>>().await.len(), 0);
        let read = h
            .storage
            .read(FetchContext::default(), SHARD, stream_id, 0, 6, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 6);
        continuous_check(&read.records).unwrap();
        h.storage.shutdown().await;
    }

    /// A WAL record names its shard. Recovery leaves alone the records of a
    /// shard this engine does not serve.
    #[tokio::test]
    async fn recovery_skips_shards_that_are_not_served() {
        let h = harness(S3StorageConfig::test_defaults()).await;
        h.storage.startup().await.unwrap();
        let served = h.stream();
        let foreign = h.stream();
        h.wal
            .append(record(served, 0, 1, &[9u8; 16]))
            .await
            .unwrap();
        h.wal
            .append(StreamRecordBatch::new(
                foreign,
                SHARD + 1,
                0,
                1,
                Bytes::from_static(&[9u8; 16]),
            ))
            .await
            .unwrap();

        h.storage.recover().await.unwrap();
        assert_eq!(h.end(served).await, 1);
        assert_eq!(h.end(foreign).await, 0);
        assert!(h.manifest.load(SHARD + 1).await.unwrap().objects.is_empty());
        h.storage.shutdown().await;
    }

    /// A stream whose records all aged out starts again where the WAL says,
    /// not at zero.
    #[tokio::test]
    async fn recovery_takes_a_stream_with_no_objects_where_its_wal_starts() {
        let h = harness(S3StorageConfig::test_defaults()).await;
        h.storage.startup().await.unwrap();
        let stream_id = h.stream();
        for i in 40..43u64 {
            h.wal
                .append(record(stream_id, i, 1, &[9u8; 16]))
                .await
                .unwrap();
        }

        h.storage.recover().await.unwrap();
        assert_eq!(h.end(stream_id).await, 43);
        let read = h
            .storage
            .read(
                FetchContext::default(),
                SHARD,
                stream_id,
                40,
                43,
                usize::MAX,
            )
            .await
            .unwrap();
        assert_eq!(read.records[0].base_offset(), 40);
        h.storage.shutdown().await;
    }

    #[tokio::test]
    async fn fast_read_fails_fast_on_cache_miss() {
        let config = S3StorageConfig {
            wal_cache_size: 10, // anything cached is over 90% => real free on next put
            ..S3StorageConfig::test_defaults()
        };
        let h = harness(config).await;
        h.storage.startup().await.unwrap();
        let stream_id = h.stream();
        h.storage
            .append(
                AppendContext::default(),
                record(stream_id, 0, 1, &[1u8; 16]),
            )
            .await
            .unwrap();
        h.storage.force_upload(stream_id).await.unwrap();
        // A second confirmed append triggers try_real_free, releasing the freed block.
        h.storage
            .append(
                AppendContext::default(),
                record(stream_id, 1, 1, &[2u8; 16]),
            )
            .await
            .unwrap();

        let context = FetchContext { fast_read: true };
        let result = h
            .storage
            .read(context, SHARD, stream_id, 0, 1, usize::MAX)
            .await;
        assert!(matches!(result, Err(StreamError::FastReadFailFast)));
        h.storage.shutdown().await;
    }

    /// Full LogCache blocks archive and upload automatically once the seal threshold
    /// is crossed. Reads stitch block-cache head + LogCache tail.
    #[tokio::test]
    async fn seal_threshold_triggers_upload_and_stitched_read() {
        let config = S3StorageConfig {
            // Tiny threshold: every ~1KiB seals a block.
            wal_upload_threshold: 1024,
            ..S3StorageConfig::test_defaults()
        };
        let h = harness(config).await;
        h.storage.startup().await.unwrap();
        let stream_id = h.stream();
        for i in 0..64u64 {
            h.storage
                .append(
                    AppendContext::default(),
                    record(stream_id, i, 1, &[i as u8; 128]),
                )
                .await
                .unwrap();
        }
        // Wait for background uploads to commit.
        h.storage.force_upload(MATCH_ALL_STREAMS).await.unwrap();

        let read = h
            .storage
            .read(FetchContext::default(), SHARD, stream_id, 0, 64, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 64);
        continuous_check(&read.records).unwrap();
        h.storage.shutdown().await;
    }

    /// `force_upload(stream)` returns only once every record of that stream is
    /// committed, even when other streams' force uploads take the block first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_force_uploads_each_wait_for_their_stream() {
        let h = Arc::new(harness(S3StorageConfig::test_defaults()).await);
        h.storage.startup().await.unwrap();
        let mut streams = Vec::new();
        for _ in 0..4 {
            streams.push(h.stream());
        }

        for offset in 0..50u64 {
            for &stream_id in &streams {
                h.storage
                    .append(
                        AppendContext::default(),
                        record(stream_id, offset, 1, &[1; 128]),
                    )
                    .await
                    .unwrap();
            }

            let uploads = streams.iter().map(|&stream_id| {
                let h = Arc::clone(&h);
                tokio::spawn(async move {
                    h.storage.force_upload(stream_id).await.unwrap();
                    h.end(stream_id).await
                })
            });
            for committed in futures::future::join_all(uploads).await {
                assert_eq!(
                    committed.unwrap(),
                    offset + 1,
                    "force_upload returned early"
                );
            }
        }

        h.storage.shutdown().await;
    }

    /// End-to-end against the REAL object WAL (batching, pipelined PUTs, ordered
    /// confirm listener, trim of WAL objects) instead of the memory WAL.
    #[tokio::test]
    async fn append_upload_read_with_object_wal() {
        use s3stream_wal::object::{ObjectWalConfig, ObjectWalService};

        let manifest = Arc::new(MemoryManifest::new());
        let object_storage = Arc::new(MemoryObjectStorage::new(0));
        let wal_config = ObjectWalConfig {
            cluster_id: "cluster-t".into(),
            node_id: 7,
            epoch: 1,
            batch_interval: Duration::from_millis(5),
            ..ObjectWalConfig::defaults()
        };
        let wal = Arc::new(ObjectWalService::new(
            object_storage.clone() as Arc<dyn ObjectStorage>,
            wal_config,
        ));
        let (storage, shards) = storage(
            S3StorageConfig::test_defaults(),
            wal.clone(),
            object_storage,
            &manifest,
        );
        shards.adopt(SHARD, manifest.assign(SHARD)).await.unwrap();
        storage.startup().await.unwrap();
        let stream_id = 1;

        // Concurrent appends across the batch boundary.
        let mut handles = Vec::new();
        for i in 0..20u64 {
            let storage_record = record(stream_id, i, 1, &[i as u8; 100]);
            handles.push(storage.append(AppendContext::default(), storage_record));
        }
        for result in futures::future::join_all(handles).await {
            result.unwrap();
        }

        let read = storage
            .read(FetchContext::default(), SHARD, stream_id, 0, 20, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 20);
        continuous_check(&read.records).unwrap();

        storage.force_upload(MATCH_ALL_STREAMS).await.unwrap();
        // Everything committed + WAL trimmed: recovery is empty.
        assert_wal_drained(&*wal).await;
        // Read now stitches from committed objects.
        let read = storage
            .read(FetchContext::default(), SHARD, stream_id, 0, 20, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 20);
        continuous_check(&read.records).unwrap();
        storage.shutdown().await;
    }

    /// ConfirmWAL lazy commit resolves once the triggered upload commits (and trims).
    #[tokio::test]
    async fn lazy_commit_resolves_after_upload() {
        let h = harness(S3StorageConfig::test_defaults()).await;
        h.storage.startup().await.unwrap();
        let stream_id = h.stream();
        h.storage
            .append(
                AppendContext::default(),
                record(stream_id, 0, 1, &[1u8; 16]),
            )
            .await
            .unwrap();
        let confirm_wal = h.storage.confirm_wal();
        confirm_wal.commit(0, true).await.unwrap();
        assert_wal_drained(&*h.wal).await;
        h.storage.shutdown().await;
    }
}
