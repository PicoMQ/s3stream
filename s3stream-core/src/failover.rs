//! Failover: replay a dead node's WAL into the shards adopted from it.
//!
//! The host first gives the dead node's shards to this node and adopts them
//! here. Then:
//! 1. `wal = factory.get_wal(request)` takes the dead node's WAL reservation,
//!    so that node can acknowledge nothing more, then `wal.start()`.
//! 2. `wal.metadata()`: the node id must match and the request's epoch must
//!    not be older than the WAL's.
//! 3. Recover = `S3Storage::recover`: upload what the shards do not hold yet,
//!    then `wal.reset()`.
//! 4. `wal.shutdown_gracefully()`, whatever the outcome.

use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;
use s3stream_object::ObjectStorage;
use s3stream_wal::{
    AcquirePermissionOptions, BuildOptions, DefaultWalHandle, ObjectWalFactory, OpenMode, WalError,
    WalFactory, WalHandle, WriteAheadLog,
};
use tokio::sync::Mutex;

use crate::api::StreamError;
use crate::stream_client::S3StreamClient;

#[derive(Debug, Clone)]
pub struct FailoverRequest {
    pub node_id: u32,
    pub node_epoch: u64,
    /// WAL config URI of the dead node.
    pub wal_config: String,
}

#[derive(Debug, Clone)]
pub struct FailoverResponse {
    pub node_id: u32,
    pub node_epoch: u64,
}

#[async_trait]
pub trait FailoverFactory: Send + Sync {
    async fn get_wal(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLog>, StreamError>;
}

pub type WalRecover = Arc<
    dyn Fn(Arc<dyn WriteAheadLog>) -> BoxFuture<'static, Result<(), StreamError>> + Send + Sync,
>;

/// Default factory: acquire reservation with `failover=true`, then build the object WAL
/// in [`OpenMode::Recovery`].
///
/// `ConfirmWal` (acquire then `WalFactory.build(..., FAILOVER)`).
pub struct DefaultFailoverFactory {
    cluster_id: String,
    handle: DefaultWalHandle,
    wal_storage: Option<Arc<dyn ObjectStorage>>,
}

impl DefaultFailoverFactory {
    pub fn new(cluster_id: impl Into<String>) -> Self {
        let cluster_id = cluster_id.into();
        Self {
            handle: DefaultWalHandle::new(cluster_id.clone()),
            cluster_id,
            wal_storage: None,
        }
    }

    /// Shared object storage for handle + WAL (`mem://` is not a singleton).
    pub fn with_storage(cluster_id: impl Into<String>, storage: Arc<dyn ObjectStorage>) -> Self {
        let cluster_id = cluster_id.into();
        Self {
            handle: DefaultWalHandle::with_storage(cluster_id.clone(), Arc::clone(&storage)),
            cluster_id,
            wal_storage: Some(storage),
        }
    }
}

#[async_trait]
impl FailoverFactory for DefaultFailoverFactory {
    async fn get_wal(
        &self,
        request: &FailoverRequest,
    ) -> Result<Arc<dyn WriteAheadLog>, StreamError> {
        self.handle
            .acquire_permission(
                request.node_id,
                request.node_epoch,
                &request.wal_config,
                AcquirePermissionOptions {
                    failover_mode: true,
                    timeout_ms: 20_000,
                },
            )
            .await?;
        let wal_factory = match &self.wal_storage {
            Some(storage) => ObjectWalFactory::with_storage(
                self.cluster_id.clone(),
                request.node_id,
                Arc::clone(storage),
            ),
            None => ObjectWalFactory::new(self.cluster_id.clone(), request.node_id),
        };
        Ok(wal_factory.build(
            &request.wal_config,
            BuildOptions {
                node_epoch: request.node_epoch,
                open_mode: OpenMode::Recovery,
            },
        )?)
    }
}

pub struct Failover {
    factory: Arc<dyn FailoverFactory>,
    recover: WalRecover,
    lock: Mutex<()>,
}

impl Failover {
    pub fn new(factory: Arc<dyn FailoverFactory>, recover: WalRecover) -> Self {
        Self {
            factory,
            recover,
            lock: Mutex::new(()),
        }
    }

    /// Execute one failover.
    pub async fn failover(
        &self,
        request: FailoverRequest,
    ) -> Result<FailoverResponse, StreamError> {
        let _guard = self.lock.lock().await;
        tracing::info!(
            node_id = request.node_id,
            epoch = request.node_epoch,
            "failover start"
        );
        let resp = FailoverResponse {
            node_id: request.node_id,
            node_epoch: request.node_epoch,
        };

        let wal = self.factory.get_wal(&request).await?;
        match wal.start().await {
            Ok(()) => {}
            Err(WalError::NotInitialized) => {
                tracing::info!(node_id = request.node_id, "fail over empty wal");
                return Ok(resp);
            }
            Err(e) => return Err(e.into()),
        }

        let result = async {
            let metadata = wal.metadata();
            if request.node_id != metadata.node_id {
                return Err(StreamError::Unexpected(format!(
                    "nodeId mismatch, request node_id={} wal node_id={}",
                    request.node_id, metadata.node_id
                )));
            }
            if request.node_epoch < metadata.epoch {
                return Err(StreamError::Unexpected(format!(
                    "epoch mismatch, request epoch={} wal epoch={}",
                    request.node_epoch, metadata.epoch
                )));
            }
            tracing::info!(node_id = request.node_id, "failover recover");
            (self.recover)(Arc::clone(&wal)).await
        }
        .await;

        wal.shutdown_gracefully().await;
        result?;
        tracing::info!(node_id = request.node_id, "failover done");
        Ok(resp)
    }
}

/// What the node does when storage hits an unrecoverable failure (WAL fenced,
/// unexpected append/upload error).
///
/// The hook is async so [`ForceCloseStorageFailureHandler`] can await
/// `force_close` before [`HaltStorageFailureHandler`] runs. Handlers run in
/// add-order, and ForceClose completes before Halt.
#[async_trait]
pub trait StorageFailureHandler: Send + Sync {
    async fn handle(&self, error: &StreamError);
}

/// Default handler: log only. Tests and the facade use this unless a host installs a
/// [`StorageFailureHandlerChain`].
pub struct LogStorageFailureHandler;

#[async_trait]
impl StorageFailureHandler for LogStorageFailureHandler {
    async fn handle(&self, error: &StreamError) {
        tracing::error!(%error, "storage failure");
    }
}

pub struct StorageFailureHandlerChain {
    handlers: std::sync::Mutex<Vec<Arc<dyn StorageFailureHandler>>>,
}

impl StorageFailureHandlerChain {
    pub fn new() -> Self {
        Self {
            handlers: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub fn add_handler(&self, handler: Arc<dyn StorageFailureHandler>) {
        self.handlers
            .lock()
            .expect("handlers poisoned")
            .push(handler);
    }
}

impl Default for StorageFailureHandlerChain {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl StorageFailureHandler for StorageFailureHandlerChain {
    async fn handle(&self, error: &StreamError) {
        let handlers = self.handlers.lock().expect("handlers poisoned").clone();
        let message = error.to_string();
        tokio::spawn(async move {
            let error = StreamError::Unexpected(message);
            for handler in handlers {
                handler.handle(&error).await;
            }
        });
    }
}

pub struct ForceCloseStorageFailureHandler {
    stream_client: Arc<S3StreamClient>,
}

impl ForceCloseStorageFailureHandler {
    pub fn new(stream_client: Arc<S3StreamClient>) -> Self {
        Self { stream_client }
    }
}

#[async_trait]
impl StorageFailureHandler for ForceCloseStorageFailureHandler {
    async fn handle(&self, error: &StreamError) {
        tracing::error!(%error, "Encounter storage fail, try force to close the streams");
        self.stream_client.force_close();
        tracing::info!("Complete force to close the streams");
    }
}

pub struct HaltStorageFailureHandler;

#[async_trait]
impl StorageFailureHandler for HaltStorageFailureHandler {
    async fn handle(&self, _error: &StreamError) {
        std::process::abort();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use s3stream_wal::WalMetadata;
    use s3stream_wal::memory::MemoryWriteAheadLog;

    use super::*;

    const WAL_URI: &str = "0@mem://wal";

    struct StubFactory {
        wal: Arc<dyn WriteAheadLog>,
    }

    #[async_trait]
    impl FailoverFactory for StubFactory {
        async fn get_wal(
            &self,
            _request: &FailoverRequest,
        ) -> Result<Arc<dyn WriteAheadLog>, StreamError> {
            Ok(Arc::clone(&self.wal))
        }
    }

    struct NotInitializedWal;

    #[async_trait]
    impl WriteAheadLog for NotInitializedWal {
        async fn start(&self) -> Result<(), WalError> {
            Err(WalError::NotInitialized)
        }
        async fn shutdown_gracefully(&self) {}
        fn metadata(&self) -> WalMetadata {
            WalMetadata {
                node_id: 0,
                epoch: 0,
            }
        }
        fn uri(&self) -> &str {
            ""
        }
        fn submit(
            &self,
            _record: s3stream_codec::StreamRecordBatch,
        ) -> Result<s3stream_wal::PendingAppend, WalError> {
            Err(WalError::NotInitialized)
        }
        fn set_append_listener(&self, _listener: s3stream_wal::AppendListener) {}
        async fn get(
            &self,
            _offset: s3stream_wal::RecordOffset,
        ) -> Result<s3stream_codec::StreamRecordBatch, WalError> {
            Err(WalError::NotInitialized)
        }
        async fn get_range(
            &self,
            _start: s3stream_wal::RecordOffset,
            _end: s3stream_wal::RecordOffset,
        ) -> Result<Vec<s3stream_codec::StreamRecordBatch>, WalError> {
            Err(WalError::NotInitialized)
        }
        fn confirm_offset(&self) -> s3stream_wal::RecordOffset {
            s3stream_wal::RecordOffset {
                epoch: 0,
                offset: 0,
                size: 0,
            }
        }
        fn recover(&self) -> s3stream_wal::RecoverStream {
            Box::pin(futures::stream::empty())
        }
        async fn reset(&self) -> Result<(), WalError> {
            Ok(())
        }
        async fn trim(&self, _offset: s3stream_wal::RecordOffset) -> Result<(), WalError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn empty_wal_not_initialized_succeeds() {
        let recovered = Arc::new(AtomicUsize::new(0));
        let recovered_cb = Arc::clone(&recovered);
        let failover = Failover::new(
            Arc::new(StubFactory {
                wal: Arc::new(NotInitializedWal),
            }),
            Arc::new(move |_| {
                recovered_cb.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }),
        );
        let resp = failover
            .failover(FailoverRequest {
                node_id: 1,
                node_epoch: 1,
                wal_config: WAL_URI.into(),
            })
            .await
            .unwrap();
        assert_eq!(resp.node_id, 1);
        assert_eq!(recovered.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn node_id_mismatch_errors() {
        let wal = Arc::new(MemoryWriteAheadLog::new(99, 1));
        let failover = Failover::new(
            Arc::new(StubFactory { wal }),
            Arc::new(|_| Box::pin(async { Ok(()) })),
        );
        let err = failover
            .failover(FailoverRequest {
                node_id: 1,
                node_epoch: 1,
                wal_config: WAL_URI.into(),
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("nodeId mismatch"), "{err}");
    }

    #[tokio::test]
    async fn epoch_mismatch_errors() {
        let wal = Arc::new(MemoryWriteAheadLog::new(1, 5));
        let failover = Failover::new(
            Arc::new(StubFactory { wal }),
            Arc::new(|_| Box::pin(async { Ok(()) })),
        );
        let err = failover
            .failover(FailoverRequest {
                node_id: 1,
                node_epoch: 1,
                wal_config: WAL_URI.into(),
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("epoch mismatch"), "{err}");
    }

    struct RecordingHandler {
        name: &'static str,
        log: Arc<StdMutex<Vec<&'static str>>>,
        delay: Duration,
        started: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StorageFailureHandler for RecordingHandler {
        async fn handle(&self, _error: &StreamError) {
            self.started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            self.log.lock().unwrap().push(self.name);
        }
    }

    #[tokio::test]
    async fn chain_runs_handlers_in_order_off_caller() {
        let log = Arc::new(StdMutex::new(Vec::new()));
        let started = Arc::new(AtomicUsize::new(0));
        let chain = StorageFailureHandlerChain::new();
        chain.add_handler(Arc::new(RecordingHandler {
            name: "a",
            log: Arc::clone(&log),
            delay: Duration::from_millis(40),
            started: Arc::clone(&started),
        }));
        chain.add_handler(Arc::new(RecordingHandler {
            name: "b",
            log: Arc::clone(&log),
            delay: Duration::from_millis(0),
            started: Arc::clone(&started),
        }));

        let error = StreamError::Unexpected("boom".into());
        chain.handle(&error).await;
        assert!(
            log.lock().unwrap().is_empty(),
            "handle must return before handlers finish"
        );

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if log.lock().unwrap().as_slice() == ["a", "b"] {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("handlers did not complete in order");
        assert_eq!(started.load(Ordering::SeqCst), 2);
    }
}
