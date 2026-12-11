//! S3Storage: the heart of the engine. Appends on two write paths, stitched
//! reads, upload orchestration, recovery.
//!
//! A WAL append is put in the cache in WAL confirm order: the storage
//! registers itself as the WAL's `AppendListener`, invoked from the WAL's
//! ordered completion loop. A direct append is put in the cache when it is
//! submitted and acknowledged when its block is committed. Which path a
//! shard is on, and when it may change, is in `path.rs` and `pending.rs`.
//! Backoff records queue behind a 100ms drain timer.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot, watch};

use s3stream_codec::StreamRecordBatch;
use s3stream_object::ObjectStorage;
use s3stream_wal::{RecordOffset, WalError, WriteAheadLog};

use crate::api::results::CacheAccessType;
use crate::api::{Budget, StreamError};
use crate::cache::block_cache::S3BlockCache;
use crate::cache::log_cache::{LogCache, LogCacheBlock, Scope};
use crate::context::{AppendContext, FetchContext};
use crate::shard::Shards;
use crate::storage::confirm::{ConfirmWal, LazyCommit};
use crate::storage::path::{WritePath, WritePolicy};
use crate::storage::pending::Pending;
use crate::storage::recovery::{self, Expected};
use crate::storage::upload::UploadWalTask;
use crate::storage::{ReadDataBlock, Storage};

pub use crate::failover::{LogStorageFailureHandler, StorageFailureHandler};

/// Configuration for the storage pipeline (subset of the facade `Config` it consumes).
#[derive(Debug, Clone)]
pub struct S3StorageConfig {
    pub wal_cache_size: u64,
    /// Seal threshold for LogCache blocks. Clamped to `<= 2/5 * wal_cache_size`.
    pub wal_upload_threshold: u64,
    pub wal_upload_interval_ms: u64,
    /// How long a flush window is: how often each shard's write path is
    /// chosen again and direct appends are uploaded.
    pub flush_interval_ms: u64,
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
            flush_interval_ms: 250,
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

/// A direct flush is not left waiting for the window to end once this much
/// waits for an acknowledgement.
const DIRECT_FLUSH_BYTES: u64 = 8 * 1024 * 1024;

type Ack = oneshot::Sender<Result<(), StreamError>>;

/// Each shard's write path for the current flush window, and what the
/// shards have written in it so far.
struct Paths {
    default: WritePath,
    shards: HashMap<u64, WritePath>,
    written: HashMap<u64, u64>,
}

impl Paths {
    fn new(policy: &dyn WritePolicy) -> Self {
        Self {
            default: policy.choose(0),
            shards: HashMap::new(),
            written: HashMap::new(),
        }
    }

    /// Counts an append and returns the path its shard is on.
    fn append(&mut self, shard_id: u64, bytes: u64) -> WritePath {
        *self.written.entry(shard_id).or_default() += bytes;
        self.path(shard_id)
    }

    fn path(&self, shard_id: u64) -> WritePath {
        self.shards.get(&shard_id).copied().unwrap_or(self.default)
    }

    /// Ends the window: every shard's path for the next one follows from
    /// what this one wrote.
    fn end_window(&mut self, policy: &dyn WritePolicy) {
        self.default = policy.choose(0);
        self.shards = self
            .written
            .drain()
            .map(|(shard_id, bytes)| (shard_id, policy.choose(bytes)))
            .collect();
    }
}

/// The direct appends that wait for an acknowledgement.
#[derive(Default)]
struct Direct {
    /// The acknowledgements of direct appends, by the cache block
    /// their records are in and then by shard. They are sent when that
    /// block is committed.
    acks: HashMap<u64, HashMap<u64, Vec<Ack>>>,
    /// Bytes of direct appends in the block being filled.
    bytes: u64,
}

/// A shard's appends in the order they came: what is pending, and the
/// appends that wait for it to complete before they can take the other path.
#[derive(Default)]
struct Queue {
    pending: Pending,
    waiting: VecDeque<WalWriteRequest>,
    /// Set while the waiting appends are being let through, so that one
    /// that arrives meanwhile goes behind them.
    draining: bool,
}

struct TaskContext {
    cache: Arc<LogCacheBlock>,
    task: tokio::sync::Mutex<UploadWalTask>,
    cf: Completion,
    trim_cf: Completion,
    upload_done: Completion,
}

/// The upload the engine starts when the WAL has no space left: everything
/// in the log cache, so the WAL can be trimmed. One runs at a time. A request
/// that comes while one runs is kept, once, because the one that runs sealed
/// its block before the records behind the request were in it.
///
/// An upload is started whenever the next state is `Running`.
///
/// | state     | request   | finish    |
/// |-----------|-----------|-----------|
/// | `Idle`    | `Running` | `Idle`    |
/// | `Running` | `Queued`  | `Idle`    |
/// | `Queued`  | `Queued`  | `Running` |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForceUpload {
    Idle,
    Running,
    /// One runs, and another starts when it finishes.
    Queued,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForceUploadEvent {
    Request,
    Finish,
}

impl ForceUpload {
    fn next(self, event: ForceUploadEvent) -> ForceUpload {
        match (self, event) {
            (ForceUpload::Idle, ForceUploadEvent::Request) => ForceUpload::Running,
            (ForceUpload::Running | ForceUpload::Queued, ForceUploadEvent::Request) => {
                ForceUpload::Queued
            }
            (ForceUpload::Idle | ForceUpload::Running, ForceUploadEvent::Finish) => {
                ForceUpload::Idle
            }
            (ForceUpload::Queued, ForceUploadEvent::Finish) => ForceUpload::Running,
        }
    }
}

struct LazyCommitState {
    commit_cf: Completion,
    trim_cf: Completion,
}

struct StorageInner {
    config: S3StorageConfig,
    wal: Arc<dyn WriteAheadLog>,
    write_policy: Arc<dyn WritePolicy>,
    paths: Mutex<Paths>,
    direct: Mutex<Direct>,
    queues: Mutex<HashMap<u64, Queue>>,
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
    force_upload: Mutex<ForceUpload>,
    force_ticker_deadline: Mutex<Instant>,
    inflight_trims: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    shutdown: AtomicBool,
    /// Why uploads stopped, once one could not be committed.
    uploads_stopped: Mutex<Option<String>>,
    background: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// The delta-WAL storage engine.
pub struct S3Storage {
    inner: Arc<StorageInner>,
}

impl S3Storage {
    /// The bytes of records the cache holds, against its size. Records stay
    /// in it after their upload, for readers at the tail, until it is nine
    /// tenths full. So this says how full the cache is, not how much waits.
    pub fn log_cache_budget(&self) -> Budget {
        Budget {
            used: self.inner.log_cache.size(),
            limit: self.inner.log_cache.capacity(),
        }
    }

    /// The bytes the WAL has taken and not made durable yet, against the
    /// most it takes.
    pub fn wal_budget(&self) -> Budget {
        Budget {
            used: self.inner.wal.buffered_bytes(),
            limit: self.inner.wal.max_buffered_bytes(),
        }
    }

    /// How many WAL objects are being uploaded.
    pub fn wal_uploads(&self) -> usize {
        self.inner.wal.uploads()
    }

    /// Wire the pipeline (no I/O, `startup` opens the WAL).
    pub fn new(
        config: S3StorageConfig,
        wal: Arc<dyn WriteAheadLog>,
        block_cache: Arc<dyn S3BlockCache>,
        object_storage: Arc<dyn ObjectStorage>,
        shards: Arc<Shards>,
        failure_handler: Arc<dyn StorageFailureHandler>,
        write_policy: Arc<dyn WritePolicy>,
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
                paths: Mutex::new(Paths::new(write_policy.as_ref())),
                direct: Mutex::new(Direct::default()),
                queues: Mutex::new(HashMap::new()),
                write_policy,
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
                force_upload: Mutex::new(ForceUpload::Idle),
                force_ticker_deadline: Mutex::new(Instant::now()),
                inflight_trims: Mutex::new(Vec::new()),
                shutdown: AtomicBool::new(false),
                uploads_stopped: Mutex::new(None),
                background: Mutex::new(Vec::new()),
            }
        });

        // The in-order confirm hook: cache put + ConfirmWAL fan-out happen in WAL
        // confirm order.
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
        if inner.config.flush_interval_ms > 0 {
            let weak = Arc::downgrade(&inner);
            let window = Duration::from_millis(inner.config.flush_interval_ms);
            handles.push(tokio::spawn(async move {
                let mut interval = tokio::time::interval(window);
                loop {
                    interval.tick().await;
                    let Some(inner) = weak.upgrade() else { return };
                    if inner.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    inner.end_window();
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
                        Err(StreamError::NotServed { .. }) => return Ok(Expected::Unserved),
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
                    let mut task = UploadWalTask::plan(config, records, now_ms, now_ms);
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

    /// The append is queued for its shard on the calling thread, so submit
    /// order is persistence order for pipelined callers.
    ///
    /// WAL path: admission check (LogCache capacity) -> WAL append -> on
    /// confirm the WAL listener puts into LogCache (in confirm order) and may
    /// seal + schedule an upload -> caller completes. A WAL that cannot take
    /// the record now => the append waits its turn in the backoff queue.
    ///
    /// Direct path: put into LogCache at once -> the caller completes when
    /// the block that holds the record is committed.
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

    /// Uploads what `scope` still has in the cache, then waits for every
    /// inflight task that holds some of it.
    async fn force_upload(&self, scope: Scope) -> Result<(), StreamError> {
        let inner = Arc::clone(&self.inner);
        if inner.has_uncommitted(scope) {
            inner.force_tick().await;
            inner.upload_delta_wal(scope);
            let waits: Vec<Completion> = {
                let tasks = inner.inflight_tasks.lock().expect("inflight poisoned");
                tasks
                    .iter()
                    .filter(|t| t.cache.contains(scope))
                    .map(|t| t.cf.clone())
                    .collect()
            };
            for cf in waits {
                cf.wait().await?;
            }
        }
        // An upload that failed is no longer in flight, so it is not among
        // the ones waited for above. Uploads are marked stopped before a
        // failed one leaves, so this check sees it.
        inner.check_uploads()
    }

    fn has_uncommitted(&self, scope: Scope) -> bool {
        self.inner.has_uncommitted(scope)
    }
}

impl StorageInner {
    /// Fails once uploads have stopped. Records that are still only in the
    /// WAL then never reach an object here, so nothing may be built on the
    /// objects being complete.
    fn check_uploads(&self) -> Result<(), StreamError> {
        match self
            .uploads_stopped
            .lock()
            .expect("uploads stopped poisoned")
            .clone()
        {
            Some(reason) => Err(StreamError::UploadsStopped { reason }),
            None => Ok(()),
        }
    }

    /// Whether records in the scope are confirmed but not committed yet.
    fn has_uncommitted(&self, scope: Scope) -> bool {
        if self.log_cache.contains(scope) {
            return true;
        }
        self.inflight_tasks
            .lock()
            .expect("inflight poisoned")
            .iter()
            .any(|task| task.cache.contains(scope))
    }

    fn try_acquire_permit(&self) -> bool {
        self.log_cache.size() < self.log_cache.capacity()
    }

    /// Admit a fresh append on its shard's write path. Returns true when
    /// the request was parked instead of being written at once.
    fn append0(self: &Arc<Self>, request: WalWriteRequest) -> bool {
        // Once uploads have stopped a record could only ever be replayed
        // from the WAL, so none is taken.
        if let Err(stopped) = self.check_uploads() {
            let _ = request.ack.send(Err(stopped));
            return false;
        }
        let shard_id = request.record.shard_id();
        let bytes = request.record.occupied_size() as u64;
        let path = self
            .paths
            .lock()
            .expect("paths poisoned")
            .append(shard_id, bytes);
        let path = {
            let mut queues = self.queues.lock().expect("queues poisoned");
            let queue = queues.entry(shard_id).or_default();
            if queue.draining || !queue.waiting.is_empty() {
                queue.waiting.push_back(request);
                return true;
            }
            let path = self.permitted(path);
            match queue.pending.admit(path) {
                Some(pending) => queue.pending = pending,
                None => {
                    queue.waiting.push_back(request);
                    return true;
                }
            }
            path
        };
        self.write(request, path)
    }

    /// A direct append needs room in the cache. Without it the append
    /// takes the WAL path, which knows how to hold appends back.
    fn permitted(&self, path: WritePath) -> WritePath {
        match path {
            WritePath::Direct if !self.try_acquire_permit() => WritePath::Wal,
            path => path,
        }
    }

    /// Writes an append its shard's queue has admitted on `path`.
    fn write(self: &Arc<Self>, request: WalWriteRequest, path: WritePath) -> bool {
        match path {
            WritePath::Wal => self.append_wal(request),
            WritePath::Direct => {
                self.put_direct(request);
                false
            }
        }
    }

    /// One pending append of the shard has completed. When that leaves the
    /// shard with nothing pending, the appends that waited go through, in
    /// order, each on the path the shard is on now.
    fn complete(self: &Arc<Self>, shard_id: u64, path: WritePath) {
        {
            let mut queues = self.queues.lock().expect("queues poisoned");
            let Some(queue) = queues.get_mut(&shard_id) else {
                return;
            };
            queue.pending = queue.pending.complete(path);
            if queue.pending != Pending::Idle || queue.draining {
                return;
            }
            if queue.waiting.is_empty() {
                queues.remove(&shard_id);
                return;
            }
            queue.draining = true;
        }

        loop {
            let (request, path) = {
                let mut queues = self.queues.lock().expect("queues poisoned");
                let Some(queue) = queues.get_mut(&shard_id) else {
                    return;
                };
                if queue.waiting.is_empty() {
                    queue.draining = false;
                    if queue.pending == Pending::Idle {
                        queues.remove(&shard_id);
                    }
                    return;
                }
                let chosen = self.paths.lock().expect("paths poisoned").path(shard_id);
                let path = self.permitted(chosen);
                let Some(pending) = queue.pending.admit(path) else {
                    queue.draining = false;
                    return;
                };
                queue.pending = pending;
                let request = queue.waiting.pop_front().expect("checked above");
                (request, path)
            };
            self.write(request, path);
        }
    }

    fn put_direct(self: &Arc<Self>, request: WalWriteRequest) {
        let WalWriteRequest { record, ack } = request;
        let (shard_id, bytes) = (record.shard_id(), record.occupied_size() as u64);

        let _guard = self.cache_put_lock.lock().expect("cache put poisoned");
        let mut added = self.log_cache.put(record.clone());
        if !added {
            if let Some(block) = self.log_cache.archive_current_block_if_contains(Scope::All) {
                self.submit_block_upload(block);
                self.notify_lazy_upload();
            }
            added = self.log_cache.put(record);
        }
        if !added {
            drop(_guard);
            let _ = ack.send(Err(StreamError::Unexpected(
                "record does not fit the cache".into(),
            )));
            self.complete(shard_id, WritePath::Direct);
            return;
        }

        let block_id = self.log_cache.active_block_id();
        let mut direct = self.direct.lock().expect("direct poisoned");
        // Uploads are marked stopped before the direct appends that wait are
        // failed. An append that finds them stopped here may have come
        // after that, so it is failed on the spot. One that finds them
        // running is failed with the rest.
        if let Err(stopped) = self.check_uploads() {
            drop(direct);
            drop(_guard);
            let _ = ack.send(Err(stopped));
            self.complete(shard_id, WritePath::Direct);
            return;
        }
        let acks = direct.acks.entry(block_id).or_default();
        acks.entry(shard_id).or_default().push(ack);
        direct.bytes += bytes;
        if direct.bytes >= DIRECT_FLUSH_BYTES {
            self.flush_direct(&mut direct);
        }
    }

    /// Uploads the direct appends in the block being filled: the records
    /// of their shards are sealed as a block of their own and uploaded at
    /// once. Called with the cache put lock held.
    fn flush_direct(self: &Arc<Self>, direct: &mut Direct) {
        direct.bytes = 0;
        let active = self.log_cache.active_block_id();
        let Some(acks) = direct.acks.remove(&active) else {
            return;
        };
        let shards: HashSet<u64> = acks.keys().copied().collect();
        match self.log_cache.archive_shards(&shards) {
            Some(block) => {
                direct.acks.insert(block.block_id(), acks);
                self.submit_block_upload(block);
                self.notify_lazy_upload();
            }
            None => {
                direct.acks.insert(active, acks);
            }
        }
    }

    /// Ends a flush window: the direct appends that wait are uploaded,
    /// and each shard's path for the next window is chosen.
    fn end_window(self: &Arc<Self>) {
        {
            let _guard = self.cache_put_lock.lock().expect("cache put poisoned");
            let mut direct = self.direct.lock().expect("direct poisoned");
            self.flush_direct(&mut direct);
        }
        self.paths
            .lock()
            .expect("paths poisoned")
            .end_window(self.write_policy.as_ref());
    }

    /// Acknowledges the direct appends of a block that was committed.
    fn ack_direct(self: &Arc<Self>, block_id: u64) {
        let shards = self
            .direct
            .lock()
            .expect("direct poisoned")
            .acks
            .remove(&block_id);
        for (shard_id, acks) in shards.into_iter().flatten() {
            for ack in acks {
                let _ = ack.send(Ok(()));
                self.complete(shard_id, WritePath::Direct);
            }
        }
    }

    /// Fails every append that waits for the direct path to answer it or
    /// waits behind it, once uploads have stopped.
    fn fail_direct(&self) {
        let direct = std::mem::take(&mut self.direct.lock().expect("direct poisoned").acks);
        let queues = std::mem::take(&mut *self.queues.lock().expect("queues poisoned"));

        let direct = direct
            .into_values()
            .flat_map(HashMap::into_values)
            .flatten();
        let waiting = queues
            .into_values()
            .flat_map(|queue| queue.waiting)
            .map(|request| request.ack);
        for ack in direct.chain(waiting) {
            if let Err(stopped) = self.check_uploads() {
                let _ = ack.send(Err(stopped));
            }
        }
    }

    /// Takes an append on the WAL path. Returns true when the request was
    /// parked in the backoff queue instead of reaching the WAL.
    fn append_wal(self: &Arc<Self>, request: WalWriteRequest) -> bool {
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
            return true;
        }
        // Place the record before returning, so callers that submitted in a
        // given order are in the log in that order. Deferring this into the
        // spawned task below would hand the ordering decision to the scheduler,
        // and the log cache rejects a batch that is not contiguous with the
        // previous one for its stream.
        match self.wal.submit(request.record.clone()) {
            Ok(pending) => {
                self.spawn_durable_ack(request.record.shard_id(), pending, request.ack);
                false
            }
            Err(error @ (WalError::OverCapacity { .. } | WalError::NoSpace { .. })) => {
                tracing::warn!(%error, "[BACKOFF] wal full");
                self.force_upload_on(&error);
                self.backoff
                    .lock()
                    .expect("backoff poisoned")
                    .push_back(request);
                true
            }
            Err(e) => {
                self.fail_request(request.record.shard_id(), request.ack, e);
                false
            }
        }
    }

    /// Fails every append that waits, once uploads have stopped.
    fn fail_backoff(&self) {
        let waiting: Vec<WalWriteRequest> = self
            .backoff
            .lock()
            .expect("backoff poisoned")
            .drain(..)
            .collect();
        for request in waiting {
            self.wal_failed(request.record.shard_id());
            if let Err(stopped) = self.check_uploads() {
                let _ = request.ack.send(Err(stopped));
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
            if self.check_uploads().is_err() {
                self.fail_backoff();
                return;
            }
            let record = {
                let backoff = self.backoff.lock().expect("backoff poisoned");
                match backoff.front() {
                    Some(request) => request.record.clone(),
                    None => return,
                }
            };
            if !self.try_acquire_permit() {
                tracing::warn!("try drain backoff record fail, still backoff");
                return;
            }
            let outcome = self.wal.submit(record);
            if let Err(error @ (WalError::OverCapacity { .. } | WalError::NoSpace { .. })) =
                &outcome
            {
                tracing::warn!(%error, "try drain backoff record fail, still backoff");
                self.force_upload_on(error);
                return;
            }
            let request = self
                .backoff
                .lock()
                .expect("backoff poisoned")
                .pop_front()
                .expect("only the drain task removes backoff entries");
            match outcome {
                Ok(pending) => {
                    self.spawn_durable_ack(request.record.shard_id(), pending, request.ack)
                }
                Err(WalError::OverCapacity { .. } | WalError::NoSpace { .. }) => {
                    unreachable!("handled above")
                }
                Err(e) => self.fail_request(request.record.shard_id(), request.ack, e),
            }
        }
    }

    /// Complete the append once the WAL reports durability.
    fn spawn_durable_ack(
        self: &Arc<Self>,
        shard_id: u64,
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
                    inner.wal_failed(shard_id);
                    inner.failure_handler.handle(&error).await;
                    let _ = ack.send(Err(error));
                }
            }
        });
    }

    /// A WAL append of the shard failed, so its records are not all in the
    /// cache. Nothing of the shard that waited behind it can follow.
    fn wal_failed(&self, shard_id: u64) {
        let queue = self
            .queues
            .lock()
            .expect("queues poisoned")
            .remove(&shard_id);
        for request in queue.into_iter().flat_map(|queue| queue.waiting) {
            let _ = request.ack.send(Err(StreamError::Unexpected(
                "an earlier append of the shard failed".into(),
            )));
        }
    }

    /// A hard WAL error, not backpressure. Report and fail the append.
    fn fail_request(
        self: &Arc<Self>,
        shard_id: u64,
        ack: oneshot::Sender<Result<(), StreamError>>,
        e: WalError,
    ) {
        tracing::error!(error = %e, "append WAL fail");
        let error = StreamError::from(e);
        self.wal_failed(shard_id);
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
                if let Some(block) = self.log_cache.archive_current_block_if_contains(Scope::All) {
                    self.submit_block_upload(block);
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
            self.upload_delta_wal(Scope::All);
        }
        self.complete(record.shard_id(), WritePath::Wal);
    }

    /// What the engine does for a WAL that refused a record for lack of
    /// room. Only a WAL without space is helped by an upload. One that is
    /// over capacity clears by itself, and an upload on top of its writes
    /// would only slow them down.
    fn force_upload_on(self: &Arc<Self>, refusal: &WalError) {
        if matches!(refusal, WalError::NoSpace { .. }) {
            self.force_upload_all(ForceUploadEvent::Request);
        }
    }

    fn force_upload_all(self: &Arc<Self>, event: ForceUploadEvent) {
        let next = {
            let mut state = self.force_upload.lock().expect("force upload poisoned");
            *state = state.next(event);
            *state
        };
        if next != ForceUpload::Running {
            return;
        }

        let inner = Arc::clone(self);
        tokio::spawn(async move {
            inner.force_tick().await;
            let cf = inner.upload_delta_wal(Scope::All);
            let _ = cf.wait().await;
            inner.force_upload_all(ForceUploadEvent::Finish);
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
                    inner.force_tick().await;
                }
                inner.upload_delta_wal(Scope::All);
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

    fn upload_delta_wal(self: &Arc<Self>, scope: Scope) -> Completion {
        let cf = {
            let _guard = self.cache_put_lock.lock().expect("cache put poisoned");
            match self.log_cache.archive_current_block_if_contains(scope) {
                Some(block) => self.submit_block_upload(block),
                None => Completion::completed(),
            }
        };
        self.notify_lazy_upload();
        cf
    }

    /// Build the upload task, register it inflight, and feed the ordered
    /// prepare pipeline. Callers hold `cache_put_lock` from archiving the
    /// block until here, so a block is never out of the cache without being
    /// inflight, which `force_upload` relies on to wait for every block
    /// holding its stream.
    ///
    /// An upload is never slowed down. It holds its block in the log cache
    /// until it commits, so one that goes slower than records come in fills
    /// the cache and parks every append behind it.
    fn submit_block_upload(self: &Arc<Self>, block: Arc<LogCacheBlock>) -> Completion {
        let elapsed_ms = block
            .first_record()
            .map_or(0, |at| at.elapsed().as_millis() as u64);
        let records: BTreeMap<_, _> = block.records().into_iter().collect();
        let newest_ms = now_ms();
        let oldest_ms = newest_ms.saturating_sub(i64::try_from(elapsed_ms).unwrap_or(i64::MAX));
        let task = UploadWalTask::plan(&self.config, records, oldest_ms, newest_ms);
        let context = Arc::new(TaskContext {
            cache: block,
            task: tokio::sync::Mutex::new(task),
            cf: Completion::new(),
            trim_cf: Completion::new(),
            upload_done: Completion::new(),
        });
        self.inflight_tasks
            .lock()
            .expect("inflight poisoned")
            .push(Arc::clone(&context));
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
            // The block still goes to the commit worker, in its place in
            // line. A block that is skipped would let a later one trim the
            // WAL past records that were never uploaded.
            tracing::error!(error = %e, "upload not prepared");
            context.upload_done.complete(Err(e.to_string()));
            let _ = inner.commit_tx.send(context);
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
                inner.ack_direct(context.cache.block_id());
                inner.remove_inflight(&context);
            }
            Err(reason) => {
                // Every later block fails too, so the WAL is never trimmed
                // past this one and a replay finds all of it.
                tracing::error!(%reason, "upload not committed, uploads stop");
                // Marked before the block leaves the inflight list, so
                // nothing that finds the list empty takes it for uploaded.
                *inner
                    .uploads_stopped
                    .lock()
                    .expect("uploads stopped poisoned") = Some(reason.clone());
                context.cf.complete(Err(reason.clone()));
                context.trim_cf.complete(Err(reason.clone()));
                inner.fail_direct();
                inner.remove_inflight(&context);
                let stopped = StreamError::UploadsStopped {
                    reason: reason.clone(),
                };
                poisoned = Some(reason);
                inner.failure_handler.handle(&stopped).await;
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
    use crate::shard::{Manifest, MemoryManifest, Readers, ShardEpoch};
    use crate::storage::path::{Adaptive, Always};
    use bytes::Bytes;
    use futures::StreamExt;
    use s3stream_object::MemoryObjectStorage;
    use s3stream_wal::memory::MemoryWriteAheadLog;
    use std::sync::atomic::AtomicU64;

    const SHARD: u64 = 1;

    const OTHER_SHARD: u64 = SHARD + 1;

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
        let policy = Arc::new(Always(WritePath::Wal));
        storage_on(config, wal, object_storage, manifest, policy)
    }

    fn storage_on(
        config: S3StorageConfig,
        wal: Arc<dyn WriteAheadLog>,
        object_storage: Arc<dyn ObjectStorage>,
        manifest: &Arc<MemoryManifest>,
        policy: Arc<dyn WritePolicy>,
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
            policy,
        );
        (storage, shards)
    }

    /// A storage whose flush windows end only when a test ends them.
    async fn direct_harness(policy: Arc<dyn WritePolicy>) -> Harness {
        let config = S3StorageConfig {
            flush_interval_ms: 0,
            ..S3StorageConfig::test_defaults()
        };
        let manifest = Arc::new(MemoryManifest::new());
        let object_storage = Arc::new(MemoryObjectStorage::new(0));
        let wal = Arc::new(MemoryWriteAheadLog::new(1, 1));
        let (storage, shards) = storage_on(config, wal.clone(), object_storage, &manifest, policy);
        storage.startup().await.unwrap();
        for shard_id in [SHARD, OTHER_SHARD] {
            shards
                .adopt(&[ShardEpoch {
                    shard_id,
                    epoch: manifest.assign(shard_id),
                }])
                .await
                .unwrap()
                .remove(0);
        }
        Harness {
            storage,
            manifest,
            shards,
            wal,
            streams: AtomicU64::new(1),
        }
    }

    fn record_in(shard_id: u64, stream_id: u64, base_offset: u64) -> StreamRecordBatch {
        StreamRecordBatch::new(
            stream_id,
            shard_id,
            base_offset,
            1,
            Bytes::from(vec![7u8; 128]),
        )
    }

    async fn wal_records(wal: &dyn WriteAheadLog) -> usize {
        wal.recover().collect::<Vec<_>>().await.len()
    }

    /// Writes directly for a shard that wrote at least this much in the
    /// last window, and to the WAL for any other.
    struct Busy(u64);

    impl WritePolicy for Busy {
        fn choose(&self, shard_bytes: u64) -> WritePath {
            match shard_bytes >= self.0 {
                true => WritePath::Direct,
                false => WritePath::Wal,
            }
        }
    }

    type Confirmed = (StreamRecordBatch, RecordOffset, RecordOffset);

    /// A WAL whose confirmations reach the storage only when let through.
    struct Gated {
        wal: MemoryWriteAheadLog,
        listener: Arc<Mutex<Option<s3stream_wal::AppendListener>>>,
        held: Arc<Mutex<Vec<Confirmed>>>,
    }

    impl Gated {
        fn new() -> Self {
            Self {
                wal: MemoryWriteAheadLog::new(1, 1),
                listener: Arc::new(Mutex::new(None)),
                held: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn let_through(&self) {
            let listener = self.listener.lock().unwrap().clone().unwrap();
            let held: Vec<Confirmed> = self.held.lock().unwrap().drain(..).collect();
            for (record, offset, next) in held {
                listener(&record, offset, next);
            }
        }
    }

    #[async_trait]
    impl WriteAheadLog for Gated {
        async fn start(&self) -> Result<(), WalError> {
            self.wal.start().await
        }

        async fn shutdown_gracefully(&self) {
            self.wal.shutdown_gracefully().await
        }

        fn metadata(&self) -> s3stream_wal::WalMetadata {
            self.wal.metadata()
        }

        fn uri(&self) -> &str {
            self.wal.uri()
        }

        fn submit(
            &self,
            record: StreamRecordBatch,
        ) -> Result<s3stream_wal::PendingAppend, WalError> {
            self.wal.submit(record)
        }

        fn set_append_listener(&self, listener: s3stream_wal::AppendListener) {
            *self.listener.lock().unwrap() = Some(listener);
            let held = self.held.clone();
            self.wal
                .set_append_listener(Arc::new(move |record, offset, next| {
                    held.lock().unwrap().push((record.clone(), offset, next));
                }));
        }

        async fn get(&self, offset: RecordOffset) -> Result<StreamRecordBatch, WalError> {
            self.wal.get(offset).await
        }

        async fn get_range(
            &self,
            start: RecordOffset,
            end: RecordOffset,
        ) -> Result<Vec<StreamRecordBatch>, WalError> {
            self.wal.get_range(start, end).await
        }

        fn confirm_offset(&self) -> RecordOffset {
            self.wal.confirm_offset()
        }

        fn recover(&self) -> s3stream_wal::RecoverStream {
            self.wal.recover()
        }

        async fn reset(&self) -> Result<(), WalError> {
            self.wal.reset().await
        }

        async fn trim(&self, offset: RecordOffset) -> Result<(), WalError> {
            self.wal.trim(offset).await
        }
    }

    /// A WAL that refuses every record while a refusal is set.
    struct Refusing {
        wal: MemoryWriteAheadLog,
        refusal: Mutex<Option<fn() -> WalError>>,
    }

    impl Refusing {
        fn new() -> Self {
            Self {
                wal: MemoryWriteAheadLog::new(1, 1),
                refusal: Mutex::new(None),
            }
        }

        fn refuse(&self, refusal: Option<fn() -> WalError>) {
            *self.refusal.lock().unwrap() = refusal;
        }
    }

    #[async_trait]
    impl WriteAheadLog for Refusing {
        async fn start(&self) -> Result<(), WalError> {
            self.wal.start().await
        }

        async fn shutdown_gracefully(&self) {
            self.wal.shutdown_gracefully().await
        }

        fn metadata(&self) -> s3stream_wal::WalMetadata {
            self.wal.metadata()
        }

        fn uri(&self) -> &str {
            self.wal.uri()
        }

        fn submit(
            &self,
            record: StreamRecordBatch,
        ) -> Result<s3stream_wal::PendingAppend, WalError> {
            match *self.refusal.lock().unwrap() {
                Some(refusal) => Err(refusal()),
                None => self.wal.submit(record),
            }
        }

        fn set_append_listener(&self, listener: s3stream_wal::AppendListener) {
            self.wal.set_append_listener(listener);
        }

        async fn get(&self, offset: RecordOffset) -> Result<StreamRecordBatch, WalError> {
            self.wal.get(offset).await
        }

        async fn get_range(
            &self,
            start: RecordOffset,
            end: RecordOffset,
        ) -> Result<Vec<StreamRecordBatch>, WalError> {
            self.wal.get_range(start, end).await
        }

        fn confirm_offset(&self) -> RecordOffset {
            self.wal.confirm_offset()
        }

        fn recover(&self) -> s3stream_wal::RecoverStream {
            self.wal.recover()
        }

        async fn reset(&self) -> Result<(), WalError> {
            self.wal.reset().await
        }

        async fn trim(&self, offset: RecordOffset) -> Result<(), WalError> {
            self.wal.trim(offset).await
        }
    }

    /// A storage on a WAL that took one record and refuses the next.
    async fn refusing(refusal: fn() -> WalError) -> (S3Storage, Arc<Shards>, Arc<Refusing>) {
        let manifest = Arc::new(MemoryManifest::new());
        let wal = Arc::new(Refusing::new());
        let (storage, shards) = storage(
            S3StorageConfig::test_defaults(),
            wal.clone(),
            Arc::new(MemoryObjectStorage::new(0)),
            &manifest,
        );
        storage.startup().await.unwrap();
        shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);

        storage
            .submit(AppendContext::default(), record_in(SHARD, 5, 0))
            .await
            .unwrap();
        wal.refuse(Some(refusal));
        (storage, shards, wal)
    }

    fn uploads(shards: &Shards) -> usize {
        shards.get(SHARD).unwrap().index().objects().len()
    }

    #[test]
    fn one_forced_upload_runs_at_a_time_and_one_more_is_kept() {
        use ForceUpload::{Idle, Queued, Running};
        use ForceUploadEvent::{Finish, Request};

        let table = [
            (Idle, Request, Running),
            (Running, Request, Queued),
            (Queued, Request, Queued),
            (Idle, Finish, Idle),
            (Running, Finish, Idle),
            (Queued, Finish, Running),
        ];
        for (state, event, next) in table {
            assert_eq!(state.next(event), next, "{state:?} on {event:?}");
        }
    }

    #[tokio::test]
    async fn a_wal_without_space_gets_the_log_cache_uploaded() {
        let no_space = || WalError::NoSpace {
            used_bytes: 1,
            size_bytes: 1,
        };
        let (storage, shards, wal) = refusing(no_space).await;
        assert_eq!(uploads(&shards), 0);

        let waiting = storage.submit(AppendContext::default(), record_in(SHARD, 5, 1));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while uploads(&shards) == 0 {
            assert!(tokio::time::Instant::now() < deadline, "no upload");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        wal.refuse(None);
        waiting.await.unwrap();
    }

    #[tokio::test]
    async fn a_wal_over_capacity_is_waited_for_without_an_upload() {
        let over_capacity = || WalError::OverCapacity {
            unconfirmed_bytes: 1,
            cap_bytes: 1,
        };
        let (storage, shards, wal) = refusing(over_capacity).await;

        let waiting = storage.submit(AppendContext::default(), record_in(SHARD, 5, 1));
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(uploads(&shards), 0);

        wal.refuse(None);
        waiting.await.unwrap();
        assert_eq!(uploads(&shards), 0);
    }

    struct Switch(AtomicBool);

    impl WritePolicy for Switch {
        fn choose(&self, _shard_bytes: u64) -> WritePath {
            match self.0.load(Ordering::SeqCst) {
                true => WritePath::Direct,
                false => WritePath::Wal,
            }
        }
    }

    #[tokio::test]
    async fn a_direct_append_waits_for_the_shards_wal_appends_to_reach_the_cache() {
        let config = S3StorageConfig {
            flush_interval_ms: 0,
            ..S3StorageConfig::test_defaults()
        };
        let manifest = Arc::new(MemoryManifest::new());
        let wal = Arc::new(Gated::new());
        let policy = Arc::new(Switch(AtomicBool::new(false)));
        let (storage, shards) = storage_on(
            config,
            wal.clone(),
            Arc::new(MemoryObjectStorage::new(0)),
            &manifest,
            policy.clone(),
        );
        storage.startup().await.unwrap();
        shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
        let submit = |offset| storage.submit(AppendContext::default(), record_in(SHARD, 5, offset));

        submit(0).await.unwrap();
        policy.0.store(true, Ordering::SeqCst);
        storage.inner.end_window();
        let direct = submit(1);
        assert!(!storage.inner.log_cache.contains(Scope::Stream(5)));

        wal.let_through();
        storage.inner.end_window();
        direct.await.unwrap();

        let shard = shards.get(SHARD).unwrap();
        assert_eq!(shard.index().end(5).await.unwrap(), Some(2));
        let read = storage
            .read(FetchContext::default(), SHARD, 5, 0, 2, usize::MAX)
            .await
            .unwrap();
        let offsets: Vec<u64> = read.records.iter().map(|r| r.base_offset()).collect();
        assert_eq!(offsets, vec![0, 1]);
    }

    #[tokio::test]
    async fn a_wal_append_waits_for_the_shards_direct_appends_to_be_committed() {
        let policy = Arc::new(Switch(AtomicBool::new(true)));
        let h = direct_harness(policy.clone()).await;
        let submit = |offset| {
            h.storage
                .submit(AppendContext::default(), record_in(SHARD, 5, offset))
        };

        let direct = submit(0);
        policy.0.store(false, Ordering::SeqCst);
        h.storage
            .inner
            .paths
            .lock()
            .unwrap()
            .end_window(policy.as_ref());
        let mut after = submit(1);

        let waiting = tokio::time::timeout(Duration::from_millis(50), &mut after).await;
        assert!(waiting.is_err());
        assert_eq!(
            wal_records(h.wal.as_ref()).await,
            0,
            "a later record is not durable ahead of an earlier one"
        );

        h.storage.inner.end_window();
        direct.await.unwrap();
        after.await.unwrap();
        assert_eq!(wal_records(h.wal.as_ref()).await, 1);
        h.storage.force_upload(Scope::All).await.unwrap();
        assert_eq!(h.end(5).await, 2);
    }

    #[tokio::test]
    async fn appends_that_wait_go_through_in_the_order_they_came() {
        let config = S3StorageConfig {
            flush_interval_ms: 0,
            ..S3StorageConfig::test_defaults()
        };
        let manifest = Arc::new(MemoryManifest::new());
        let wal = Arc::new(Gated::new());
        let policy = Arc::new(Switch(AtomicBool::new(false)));
        let (storage, shards) = storage_on(
            config,
            wal.clone(),
            Arc::new(MemoryObjectStorage::new(0)),
            &manifest,
            policy.clone(),
        );
        storage.startup().await.unwrap();
        shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
        let submit = |offset| storage.submit(AppendContext::default(), record_in(SHARD, 5, offset));
        let roll = |direct: bool| {
            policy.0.store(direct, Ordering::SeqCst);
            storage
                .inner
                .paths
                .lock()
                .unwrap()
                .end_window(policy.as_ref());
        };

        let first = submit(0);
        roll(true);
        let second = submit(1);
        let third = submit(2);
        roll(false);
        let fourth = submit(3);

        wal.let_through();
        wal.let_through();
        first.await.unwrap();
        second.await.unwrap();
        third.await.unwrap();
        fourth.await.unwrap();

        let read = storage
            .read(FetchContext::default(), SHARD, 5, 0, 4, usize::MAX)
            .await
            .unwrap();
        let offsets: Vec<u64> = read.records.iter().map(|r| r.base_offset()).collect();
        assert_eq!(offsets, vec![0, 1, 2, 3]);
    }

    #[tokio::test]
    async fn a_direct_append_is_acknowledged_by_its_object_and_never_reaches_the_wal() {
        let h = direct_harness(Arc::new(Always(WritePath::Direct))).await;
        let submit = |offset| {
            h.storage
                .submit(AppendContext::default(), record_in(SHARD, 5, offset))
        };

        let mut first = submit(0);
        let second = submit(1);
        let waiting = tokio::time::timeout(Duration::from_millis(50), &mut first).await;
        assert!(waiting.is_err(), "not acknowledged before its object");
        assert!(
            h.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );

        h.storage.inner.end_window();
        first.await.unwrap();
        second.await.unwrap();

        assert_eq!(
            h.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .len(),
            1
        );
        assert_eq!(h.end(5).await, 2);
        assert_eq!(wal_records(h.wal.as_ref()).await, 0);
        let read = h
            .storage
            .read(FetchContext::default(), SHARD, 5, 0, 2, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 2);
    }

    #[tokio::test]
    async fn a_shard_that_goes_direct_takes_what_it_had_waiting_and_leaves_the_others() {
        let h = direct_harness(Arc::new(Busy(200))).await;
        let submit = |shard_id, stream_id, offset| {
            h.storage.submit(
                AppendContext::default(),
                record_in(shard_id, stream_id, offset),
            )
        };

        submit(SHARD, 5, 0).await.unwrap();
        submit(SHARD, 5, 1).await.unwrap();
        submit(OTHER_SHARD, 6, 0).await.unwrap();
        assert!(
            h.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
        h.storage.inner.end_window();

        let direct = submit(SHARD, 5, 2);
        submit(OTHER_SHARD, 6, 1).await.unwrap();
        h.storage.inner.end_window();
        direct.await.unwrap();

        assert_eq!(
            h.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .len(),
            1
        );
        assert_eq!(h.end(5).await, 3);
        assert!(
            h.manifest
                .load(&[OTHER_SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
        assert_eq!(wal_records(h.wal.as_ref()).await, 4);
    }

    #[tokio::test]
    async fn a_restart_after_a_shard_went_direct_takes_no_record_twice() {
        let config = S3StorageConfig {
            flush_interval_ms: 0,
            ..S3StorageConfig::test_defaults()
        };
        let manifest = Arc::new(MemoryManifest::new());
        let object_storage: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let wal = Arc::new(MemoryWriteAheadLog::new(1, 1));
        let (crashed, shards) = storage_on(
            config.clone(),
            wal.clone(),
            Arc::clone(&object_storage),
            &manifest,
            Arc::new(Busy(200)),
        );
        crashed.startup().await.unwrap();
        for shard_id in [SHARD, OTHER_SHARD] {
            let adopted = [ShardEpoch {
                shard_id,
                epoch: manifest.assign(shard_id),
            }];
            shards.adopt(&adopted).await.unwrap();
        }
        let submit = |shard_id, stream_id, offset| {
            crashed.submit(
                AppendContext::default(),
                record_in(shard_id, stream_id, offset),
            )
        };
        submit(SHARD, 5, 0).await.unwrap();
        submit(SHARD, 5, 1).await.unwrap();
        submit(OTHER_SHARD, 6, 0).await.unwrap();
        crashed.inner.end_window();
        let direct = submit(SHARD, 5, 2);
        crashed.inner.end_window();
        direct.await.unwrap();
        assert_eq!(wal_records(wal.as_ref()).await, 3);

        let (restarted, shards) = storage(config, wal.clone(), object_storage, &manifest);
        restarted.startup().await.unwrap();
        for shard_id in [SHARD, OTHER_SHARD] {
            let adopted = [ShardEpoch {
                shard_id,
                epoch: manifest.assign(shard_id),
            }];
            shards.adopt(&adopted).await.unwrap();
        }
        restarted.recover().await.unwrap();

        let end = |shard_id: u64, stream_id: u64| {
            let shard = shards.get(shard_id).unwrap();
            async move { shard.index().end(stream_id).await.unwrap() }
        };
        assert_eq!(end(SHARD, 5).await, Some(3));
        assert_eq!(end(OTHER_SHARD, 6).await, Some(1));
        let read = restarted
            .read(FetchContext::default(), SHARD, 5, 0, 3, usize::MAX)
            .await
            .unwrap();
        assert_eq!(read.records.len(), 3);
        continuous_check(&read.records).unwrap();
    }

    #[tokio::test]
    async fn a_direct_append_is_acknowledged_when_its_block_is_sealed_by_the_timer() {
        let h = direct_harness(Arc::new(Always(WritePath::Direct))).await;
        let appends: Vec<_> = (0..8u64)
            .map(|stream_id| {
                let record = StreamRecordBatch::new(
                    stream_id,
                    SHARD,
                    0,
                    1,
                    Bytes::from(vec![7u8; 512 << 10]),
                );
                h.storage.submit(AppendContext::default(), record)
            })
            .collect();

        let _ = h.storage.inner.upload_delta_wal(Scope::All);

        let acknowledged = futures::future::join_all(appends);
        let answers = tokio::time::timeout(Duration::from_millis(200), acknowledged)
            .await
            .expect("acknowledged without waiting for another upload");
        assert!(answers.iter().all(Result::is_ok));
    }

    #[tokio::test]
    async fn a_burst_after_a_quiet_window_takes_the_wal() {
        let h = direct_harness(Arc::new(Adaptive::default())).await;
        h.storage.inner.end_window();

        let first = h
            .storage
            .submit(AppendContext::default(), record_in(SHARD, 5, 0));
        let second = h
            .storage
            .submit(AppendContext::default(), record_in(OTHER_SHARD, 6, 0));
        h.storage.inner.end_window();
        first.await.unwrap();
        second.await.unwrap();

        assert_eq!(wal_records(h.wal.as_ref()).await, 2);
        assert!(
            h.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
        assert!(
            h.manifest
                .load(&[OTHER_SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_direct_append_fails_when_its_object_cannot_be_committed() {
        let h = direct_harness(Arc::new(Always(WritePath::Direct))).await;
        h.manifest.assign(SHARD);

        let append = h
            .storage
            .submit(AppendContext::default(), record_in(SHARD, 5, 0));
        h.storage.inner.end_window();

        assert!(matches!(
            append.await,
            Err(StreamError::UploadsStopped { .. })
        ));
        let refused = h
            .storage
            .submit(AppendContext::default(), record_in(SHARD, 5, 1))
            .await;
        assert!(matches!(refused, Err(StreamError::UploadsStopped { .. })));
    }

    #[tokio::test]
    async fn a_direct_append_that_finds_uploads_stopped_is_answered() {
        let h = direct_harness(Arc::new(Always(WritePath::Direct))).await;
        h.manifest.assign(SHARD);
        let failed = h
            .storage
            .submit(AppendContext::default(), record_in(SHARD, 5, 0));
        h.storage.inner.end_window();
        failed.await.unwrap_err();

        let (ack, answer) = oneshot::channel();
        h.storage.inner.put_direct(WalWriteRequest {
            record: record_in(OTHER_SHARD, 6, 0),
            ack,
        });

        let answer = tokio::time::timeout(Duration::from_secs(1), answer)
            .await
            .expect("answered")
            .unwrap();
        assert!(matches!(answer, Err(StreamError::UploadsStopped { .. })));
    }

    #[tokio::test]
    async fn a_shard_back_on_the_wal_keeps_its_records_in_order() {
        let h = direct_harness(Arc::new(Busy(200))).await;
        let submit = |offset| {
            h.storage
                .submit(AppendContext::default(), record_in(SHARD, 5, offset))
        };
        submit(0).await.unwrap();
        submit(1).await.unwrap();
        h.storage.inner.end_window();

        let direct = submit(2);
        h.storage.inner.end_window();
        direct.await.unwrap();
        submit(3).await.unwrap();

        h.storage.force_upload(Scope::All).await.unwrap();
        assert_eq!(h.end(5).await, 4);
        let read = h
            .storage
            .read(FetchContext::default(), SHARD, 5, 0, 4, usize::MAX)
            .await
            .unwrap();
        let offsets: Vec<u64> = read.records.iter().map(|r| r.base_offset()).collect();
        assert_eq!(offsets, vec![0, 1, 2, 3]);
    }

    async fn harness(config: S3StorageConfig) -> Harness {
        let manifest = Arc::new(MemoryManifest::new());
        let object_storage = Arc::new(MemoryObjectStorage::new(0));
        let wal = Arc::new(MemoryWriteAheadLog::new(1, 1));
        let (storage, shards) = storage(config, wal.clone(), object_storage, &manifest);
        shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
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
        h.storage.force_upload(Scope::All).await.unwrap();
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
        h.storage.force_upload(Scope::All).await.unwrap();
        assert_eq!(h.end(stream).await, 100);
        h.storage.shutdown().await;
    }

    /// A block that took long to fill is uploaded as fast as any other, so
    /// the appends a full cache parks behind it go through at once.
    #[tokio::test]
    async fn a_block_that_filled_slowly_does_not_hold_up_a_full_cache() {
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
        h.storage.force_upload(Scope::All).await.unwrap();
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
        assert!(
            h.manifest
                .load(&[SHARD + 1])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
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
        h.storage
            .force_upload(Scope::Stream(stream_id))
            .await
            .unwrap();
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
        h.storage.force_upload(Scope::All).await.unwrap();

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
                    h.storage
                        .force_upload(Scope::Stream(stream_id))
                        .await
                        .unwrap();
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
        shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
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

        storage.force_upload(Scope::All).await.unwrap();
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
