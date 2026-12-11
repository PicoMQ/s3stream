//! S3StreamClient: serves shards and hands out their streams.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use lru::LruCache;
use tokio::sync::OnceCell;

use crate::api::{Budget, Stream, StreamClient, StreamError};
use crate::cache::log_cache::Scope;
use crate::shard::{Extent, Shard, ShardEpoch, Shards};
use crate::storage::Storage;
use crate::stream::S3Stream;

type Handle = Arc<OnceCell<Arc<S3Stream>>>;

/// Lets closed shards take records again, after a release that did not go
/// through.
fn reopen(shards: &[Arc<Shard>]) {
    for shard in shards {
        if let Err(error) = shard.reopen() {
            tracing::warn!(%error, shard_id = shard.shard_id(), "shard not reopened");
        }
    }
}

/// How many of the least recently used handles one open looks at for
/// closing, so an open stays cheap when few handles are idle.
const EVICT_SCAN: usize = 8;

/// What one open stream handle holds in memory, about.
pub const OPEN_STREAM_BYTES: u64 = 1536;

pub struct S3StreamClient {
    storage: Arc<dyn Storage>,
    shards: Arc<Shards>,
    max_open_streams: usize,
    streams: Mutex<LruCache<u64, Handle>>,
}

impl S3StreamClient {
    pub fn open_stream_count(&self) -> usize {
        self.streams.lock().expect("streams poisoned").len()
    }

    /// The bytes the open stream handles hold, against what the most kept
    /// open would hold.
    pub fn open_streams(&self) -> Budget {
        Budget {
            used: self.open_stream_count() as u64 * OPEN_STREAM_BYTES,
            limit: self.max_open_streams as u64 * OPEN_STREAM_BYTES,
        }
    }

    pub fn new(storage: Arc<dyn Storage>, shards: Arc<Shards>, max_open_streams: usize) -> Self {
        Self {
            storage,
            shards,
            max_open_streams,
            streams: Mutex::new(LruCache::unbounded()),
        }
    }

    /// Stops every stream. Called when storage fails for good, so nothing
    /// is acknowledged after that.
    pub fn force_close(&self) {
        for stream in self.opened(|_| true) {
            stream.stop();
        }
    }

    fn opened(&self, keep: impl Fn(&S3Stream) -> bool) -> Vec<Arc<S3Stream>> {
        self.streams
            .lock()
            .expect("streams poisoned")
            .iter()
            .filter_map(|(_, handle)| handle.get().cloned())
            .filter(|stream| keep(stream))
            .collect()
    }

    fn handle(&self, stream_id: u64) -> Handle {
        let mut streams = self.streams.lock().expect("streams poisoned");
        if let Some(handle) = streams.get(&stream_id) {
            return handle.clone();
        }

        let handle = Handle::default();
        streams.put(stream_id, handle.clone());
        self.evict(&mut streams);
        handle
    }

    /// Closes idle handles over the limit, looking at a few of the least
    /// recently used ones. A handle stays while something holds it, while
    /// an append is in flight, and while its stream has records in no
    /// object yet, since opening it again would force their upload. Such
    /// a handle counts as used, so the next look starts past it.
    fn evict(&self, streams: &mut LruCache<u64, Handle>) {
        for _ in 0..EVICT_SCAN {
            if streams.len() <= self.max_open_streams {
                return;
            }
            let Some((&stream_id, handle)) = streams.peek_lru() else {
                return;
            };

            if self.idle(stream_id, handle) {
                streams.pop_lru();
            } else {
                streams.promote(&stream_id);
            }
        }
    }

    fn idle(&self, stream_id: u64, handle: &Handle) -> bool {
        let unused = Arc::strong_count(handle) == 1
            && handle
                .get()
                .is_none_or(|stream| Arc::strong_count(stream) == 1 && stream.idle());

        unused && !self.storage.has_uncommitted(Scope::Stream(stream_id))
    }

    fn remove(&self, stream_id: u64, handle: &Handle) {
        let mut streams = self.streams.lock().expect("streams poisoned");
        if streams
            .peek(&stream_id)
            .is_some_and(|current| Arc::ptr_eq(current, handle))
        {
            streams.pop(&stream_id);
        }
    }

    /// Opens the handle that continues a stream where its records end.
    ///
    /// Records of the stream that are not uploaded yet are uploaded first,
    /// so the shard's index holds the whole stream and its end is the next
    /// offset.
    async fn open(&self, shard_id: u64, stream_id: u64) -> Result<Arc<S3Stream>, StreamError> {
        let shard = self.shards.get(shard_id)?;
        self.storage.force_upload(Scope::Stream(stream_id)).await?;
        let next_offset = shard.index().end(stream_id).await?.unwrap_or(0);
        Ok(S3Stream::new(
            shard,
            stream_id,
            next_offset,
            Arc::clone(&self.storage),
        ))
    }
}

#[async_trait]
impl StreamClient for S3StreamClient {
    async fn adopt(&self, shards: &[ShardEpoch]) -> Result<(), StreamError> {
        self.shards.adopt(shards).await?;
        Ok(())
    }

    async fn release(&self, shard_ids: &[u64]) -> Result<(), StreamError> {
        let shards: Vec<Arc<Shard>> = shard_ids
            .iter()
            .filter_map(|shard_id| self.shards.get(*shard_id).ok())
            .collect();
        // From here the shards take no new record, so the upload below is
        // their last one.
        let mut closed = Vec::with_capacity(shards.len());
        for shard in &shards {
            if let Err(error) = shard.close() {
                reopen(&closed);
                return Err(error);
            }
            closed.push(shard.clone());
        }

        let released: HashSet<u64> = shards.iter().map(|shard| shard.shard_id()).collect();
        let streams = self.opened(|stream| released.contains(&stream.shard_id()));
        for stream in &streams {
            stream.stop();
        }
        for stream in &streams {
            stream.wait_idle().await;
        }
        // A stream handle can be gone while its records still wait, so the
        // handles say nothing about what has to be uploaded. One shard
        // uploads only its own records.
        let scope = match shards.as_slice() {
            [] => return Ok(()),
            [shard] => Scope::Shard(shard.shard_id()),
            _ => Scope::All,
        };
        if let Err(error) = self.storage.force_upload(scope).await {
            reopen(&closed);
            return Err(error);
        }

        for shard in &shards {
            self.shards.release(shard.shard_id())?;
        }
        let mut handles = self.streams.lock().expect("streams poisoned");
        for stream in &streams {
            handles.pop(&stream.stream_id());
        }
        Ok(())
    }

    async fn recover(&self) -> Result<(), StreamError> {
        self.storage.recover().await
    }

    async fn stream(&self, shard_id: u64, stream_id: u64) -> Result<Arc<dyn Stream>, StreamError> {
        loop {
            let shard = self.shards.get(shard_id)?;
            if !shard.serving() {
                return Err(StreamError::NotServed { shard_id });
            }
            let handle = self.handle(stream_id);
            let stream = handle
                .get_or_try_init(|| self.open(shard_id, stream_id))
                .await?;
            if stream.shard_id() != shard_id {
                return Err(StreamError::Unexpected(format!(
                    "stream {stream_id} is in shard {}, not {shard_id}",
                    stream.shard_id()
                )));
            }
            if !stream.stopped() && stream.serves(&shard) {
                return Ok(stream.clone());
            }

            // A handle opened for an earlier adoption of the shard writes at
            // an epoch that is over. It is stopped and opened again.
            stream.stop();
            stream.wait_idle().await;
            self.remove(stream_id, &handle);
        }
    }

    async fn streams(&self, shard_id: u64) -> Result<HashMap<u64, Extent>, StreamError> {
        self.shards.streams(shard_id).await
    }

    async fn shutdown(&self) {
        let streams = self.opened(|_| true);
        for stream in &streams {
            stream.stop();
        }
        for stream in &streams {
            stream.wait_idle().await;
        }
        if let Err(error) = self.storage.force_upload(Scope::All).await {
            tracing::warn!(%error, "upload on shutdown failed");
        }
        self.streams.lock().expect("streams poisoned").clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use s3stream_codec::StreamRecordBatch;
    use s3stream_object::{MemoryObjectStorage, ObjectStorage};
    use s3stream_wal::WriteAheadLog;
    use s3stream_wal::memory::MemoryWriteAheadLog;

    use super::*;
    use crate::api::RecordBatch;
    use crate::cache::block_cache::DirectBlockCache;
    use crate::context::{AppendContext, FetchContext};
    use crate::shard::{Manifest, MemoryManifest, Readers};
    use crate::storage::ReadDataBlock;
    use crate::storage::path::{Always, WritePath};
    use crate::storage::s3_storage::{LogStorageFailureHandler, S3Storage, S3StorageConfig};

    const SHARD: u64 = 4;
    const STREAM: u64 = 9;
    const MAX_OPEN_STREAMS: usize = 2;

    struct Node {
        client: S3StreamClient,
        manifest: Arc<MemoryManifest>,
    }

    async fn node() -> Node {
        let manifest = Arc::new(MemoryManifest::new());
        let objects: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let wal: Arc<dyn WriteAheadLog> = Arc::new(MemoryWriteAheadLog::new(1, 1));
        let readers = Arc::new(Readers::new(Arc::clone(&objects), usize::MAX));
        let shards = Arc::new(Shards::new(manifest.clone(), readers));
        let storage = Arc::new(S3Storage::new(
            S3StorageConfig::test_defaults(),
            wal,
            Arc::new(DirectBlockCache),
            objects,
            Arc::clone(&shards),
            Arc::new(LogStorageFailureHandler),
            Arc::new(Always(WritePath::Wal)),
        ));
        storage.startup().await.unwrap();
        Node {
            client: S3StreamClient::new(storage, shards, MAX_OPEN_STREAMS),
            manifest,
        }
    }

    struct Counted {
        storage: Arc<dyn Storage>,
        checks: AtomicUsize,
        uploads: AtomicUsize,
    }

    #[async_trait]
    impl Storage for Counted {
        async fn startup(&self) -> Result<(), StreamError> {
            self.storage.startup().await
        }

        async fn recover(&self) -> Result<(), StreamError> {
            self.storage.recover().await
        }

        async fn shutdown(&self) {
            self.storage.shutdown().await
        }

        fn submit(
            &self,
            context: AppendContext,
            record: StreamRecordBatch,
        ) -> BoxFuture<'static, Result<(), StreamError>> {
            self.storage.submit(context, record)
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
            self.storage
                .read(
                    context,
                    shard_id,
                    stream_id,
                    start_offset,
                    end_offset,
                    max_bytes,
                )
                .await
        }

        async fn force_upload(&self, scope: Scope) -> Result<(), StreamError> {
            self.uploads.fetch_add(1, Ordering::Relaxed);
            self.storage.force_upload(scope).await
        }

        fn has_uncommitted(&self, scope: Scope) -> bool {
            self.checks.fetch_add(1, Ordering::Relaxed);
            self.storage.has_uncommitted(scope)
        }
    }

    impl Node {
        async fn adopt(&self) {
            let epoch = self.manifest.assign(SHARD);
            self.client
                .adopt(&[ShardEpoch {
                    shard_id: SHARD,
                    epoch,
                }])
                .await
                .unwrap();
        }
    }

    async fn append(stream: &Arc<dyn Stream>, count: u64) {
        for _ in 0..count {
            let batch = RecordBatch::new(1, 0, Bytes::from_static(b"payload"));
            stream
                .append(AppendContext::default(), batch)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn a_stream_has_one_handle() {
        let node = node().await;
        node.adopt().await;

        let first = node.client.stream(SHARD, STREAM).await.unwrap();
        let second = node.client.stream(SHARD, STREAM).await.unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(first.shard_id(), SHARD);
        assert_eq!(first.next_offset(), 0);
    }

    #[tokio::test]
    async fn a_shard_that_is_not_served_has_no_streams() {
        let node = node().await;
        assert!(matches!(
            node.client.stream(SHARD, STREAM).await,
            Err(StreamError::NotServed { shard_id: SHARD })
        ));
    }

    #[tokio::test]
    async fn a_stopped_handle_is_replaced_without_repeating_offsets() {
        let node = node().await;
        node.adopt().await;
        let stopped = node.client.stream(SHARD, STREAM).await.unwrap();
        append(&stopped, 3).await;

        node.client.force_close();
        let fresh = node.client.stream(SHARD, STREAM).await.unwrap();
        assert!(!Arc::ptr_eq(&stopped, &fresh));
        assert_eq!(fresh.next_offset(), 3);

        append(&fresh, 2).await;
        let fetched = fresh
            .fetch(FetchContext::default(), 0, 5, usize::MAX)
            .await
            .unwrap();
        let offsets: Vec<u64> = fetched.records.iter().map(|r| r.base_offset).collect();
        assert_eq!(offsets, vec![0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn a_shard_that_is_closing_takes_no_new_record() {
        let node = node().await;
        node.adopt().await;
        let stream = node.client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 2).await;
        let shard = node.client.shards.get(SHARD).unwrap();
        let batch = || RecordBatch::new(1, 0, Bytes::from_static(b"payload"));

        shard.close().unwrap();
        assert!(matches!(
            stream.append(AppendContext::default(), batch()).await,
            Err(StreamError::Closed { .. })
        ));
        assert!(matches!(
            node.client.stream(SHARD, STREAM + 1).await,
            Err(StreamError::NotServed { .. })
        ));
        assert_eq!(stream.next_offset(), 2, "a refused record takes no offset");

        shard.reopen().unwrap();
        append(&stream, 1).await;
        let other = node.client.stream(SHARD, STREAM + 1).await.unwrap();
        append(&other, 1).await;
        assert_eq!(stream.next_offset(), 3);
    }

    #[tokio::test]
    async fn a_release_uploads_what_the_shard_has_even_without_a_stream_handle() {
        let node = node().await;
        node.adopt().await;
        let stream = node.client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 3).await;
        node.client.streams.lock().unwrap().clear();

        node.client.release(&[SHARD]).await.unwrap();
        let uploaded = node
            .manifest
            .load(&[SHARD])
            .await
            .unwrap()
            .remove(0)
            .objects;
        assert_eq!(uploaded.len(), 1, "uploaded before the shard is let go");

        node.adopt().await;
        let reopened = node.client.stream(SHARD, STREAM).await.unwrap();
        assert_eq!(reopened.next_offset(), 3);
    }

    #[tokio::test]
    async fn idle_handles_over_the_limit_are_closed_and_open_again_where_they_ended() {
        let node = node().await;
        node.adopt().await;
        let first = node.client.stream(SHARD, 1).await.unwrap();
        append(&first, 2).await;
        node.client.storage.force_upload(Scope::All).await.unwrap();
        drop(first);

        node.client.stream(SHARD, 2).await.unwrap();
        node.client.stream(SHARD, 3).await.unwrap();

        {
            let streams = node.client.streams.lock().unwrap();
            assert_eq!(streams.len(), MAX_OPEN_STREAMS);
            assert!(!streams.contains(&1));
        }
        let again = node.client.stream(SHARD, 1).await.unwrap();
        assert_eq!(again.next_offset(), 2);
    }

    #[tokio::test]
    async fn a_handle_in_use_or_with_records_waiting_stays_open() {
        let node = node().await;
        node.adopt().await;
        let in_use = node.client.stream(SHARD, 1).await.unwrap();
        let waiting = node.client.stream(SHARD, 2).await.unwrap();
        append(&waiting, 1).await;
        drop(waiting);

        node.client.stream(SHARD, 3).await.unwrap();
        node.client.stream(SHARD, 4).await.unwrap();

        let streams = node.client.streams.lock().unwrap();
        assert!(streams.contains(&1));
        assert!(streams.contains(&2));
        assert!(!streams.contains(&3));
        assert_eq!(in_use.stream_id(), 1);
    }

    #[tokio::test]
    async fn an_open_looks_at_few_handles_when_none_is_idle() {
        let node = node().await;
        node.adopt().await;
        let storage = Arc::new(Counted {
            storage: node.client.storage.clone(),
            checks: AtomicUsize::new(0),
            uploads: AtomicUsize::new(0),
        });
        let client = S3StreamClient::new(
            storage.clone(),
            node.client.shards.clone(),
            MAX_OPEN_STREAMS,
        );
        for stream_id in 0..40 {
            let stream = client.stream(SHARD, stream_id).await.unwrap();
            append(&stream, 1).await;
        }
        storage.checks.store(0, Ordering::Relaxed);

        client.stream(SHARD, 40).await.unwrap();

        assert!(storage.checks.load(Ordering::Relaxed) <= EVICT_SCAN);
        assert_eq!(client.streams.lock().unwrap().len(), 41);
    }

    #[tokio::test]
    async fn a_shard_is_sized_without_being_served() {
        let node = node().await;
        node.adopt().await;
        let stream = node.client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 3).await;
        node.client.release(&[SHARD]).await.unwrap();

        let streams = node.client.streams(SHARD).await.unwrap();
        assert_eq!(streams[&STREAM].end_offset, 3);
        assert!(matches!(
            node.client.stream(SHARD, STREAM).await,
            Err(StreamError::NotServed { shard_id: SHARD })
        ));
    }

    #[tokio::test]
    async fn a_release_uploads_nothing_of_another_shard() {
        let node = node().await;
        node.adopt().await;
        let other = SHARD + 1;
        let epoch = node.manifest.assign(other);
        node.client
            .adopt(&[ShardEpoch {
                shard_id: other,
                epoch,
            }])
            .await
            .unwrap();
        let stream = node.client.stream(other, STREAM).await.unwrap();
        append(&stream, 2).await;

        node.client.release(&[SHARD]).await.unwrap();

        assert!(
            node.manifest
                .load(&[other])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_release_uploads_the_shard_and_stops_its_streams() {
        let node = node().await;
        node.adopt().await;
        let stream = node.client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 3).await;
        assert!(
            node.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );

        node.client.release(&[SHARD]).await.unwrap();
        assert_eq!(
            node.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .len(),
            1
        );
        let batch = RecordBatch::new(1, 0, Bytes::from_static(b"payload"));
        assert!(matches!(
            stream.append(AppendContext::default(), batch).await,
            Err(StreamError::Closed { .. })
        ));
        assert!(matches!(
            node.client.stream(SHARD, STREAM).await,
            Err(StreamError::NotServed { .. })
        ));

        node.adopt().await;
        let again = node.client.stream(SHARD, STREAM).await.unwrap();
        assert_eq!(again.next_offset(), 3);
        assert_eq!(again.start_offset().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_release_of_many_shards_closes_them_all_and_uploads_once() {
        let node = node().await;
        let storage = Arc::new(Counted {
            storage: node.client.storage.clone(),
            checks: AtomicUsize::new(0),
            uploads: AtomicUsize::new(0),
        });
        let client = S3StreamClient::new(
            storage.clone(),
            node.client.shards.clone(),
            MAX_OPEN_STREAMS,
        );
        let shards = [SHARD, SHARD + 1, SHARD + 2];
        let mut streams = Vec::new();
        for shard_id in shards {
            let epoch = node.manifest.assign(shard_id);
            client
                .adopt(&[ShardEpoch { shard_id, epoch }])
                .await
                .unwrap();
            let stream = client.stream(shard_id, shard_id * 10).await.unwrap();
            append(&stream, 2).await;
            streams.push(stream);
        }
        storage.uploads.store(0, Ordering::Relaxed);

        client.release(&shards).await.unwrap();

        assert_eq!(storage.uploads.load(Ordering::Relaxed), 1);
        for (shard_id, stream) in shards.into_iter().zip(&streams) {
            assert_eq!(
                node.manifest
                    .load(&[shard_id])
                    .await
                    .unwrap()
                    .remove(0)
                    .objects
                    .len(),
                1
            );
            let batch = RecordBatch::new(1, 0, Bytes::from_static(b"payload"));
            assert!(matches!(
                stream.append(AppendContext::default(), batch).await,
                Err(StreamError::Closed { .. })
            ));
        }
    }
}
