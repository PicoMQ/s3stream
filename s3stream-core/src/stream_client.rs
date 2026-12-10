//! S3StreamClient: serves shards and hands out their streams.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::OnceCell;

use crate::api::{Stream, StreamClient, StreamError};
use crate::cache::log_cache::MATCH_ALL_STREAMS;
use crate::shard::{Extent, Shards};
use crate::storage::Storage;
use crate::stream::S3Stream;

type Handle = Arc<OnceCell<Arc<S3Stream>>>;

pub struct S3StreamClient {
    storage: Arc<dyn Storage>,
    shards: Arc<Shards>,
    streams: Mutex<HashMap<u64, Handle>>,
}

impl S3StreamClient {
    pub fn new(storage: Arc<dyn Storage>, shards: Arc<Shards>) -> Self {
        Self {
            storage,
            shards,
            streams: Mutex::new(HashMap::new()),
        }
    }

    /// Stops every stream. Called when storage fails for good, so nothing
    /// is acknowledged after that.
    pub fn force_close(&self) {
        for stream in self.made(|_| true) {
            stream.stop();
        }
    }

    fn made(&self, keep: impl Fn(&S3Stream) -> bool) -> Vec<Arc<S3Stream>> {
        self.streams
            .lock()
            .expect("streams poisoned")
            .values()
            .filter_map(|handle| handle.get().cloned())
            .filter(|stream| keep(stream))
            .collect()
    }

    fn handle(&self, stream_id: u64) -> Handle {
        self.streams
            .lock()
            .expect("streams poisoned")
            .entry(stream_id)
            .or_default()
            .clone()
    }

    fn forget(&self, stream_id: u64, handle: &Handle) {
        let mut streams = self.streams.lock().expect("streams poisoned");
        if streams
            .get(&stream_id)
            .is_some_and(|held| Arc::ptr_eq(held, handle))
        {
            streams.remove(&stream_id);
        }
    }

    /// Makes the handle that continues a stream where its records end.
    ///
    /// Records of the stream that are not uploaded yet are uploaded first,
    /// so the shard's index holds the whole stream and its end is the next
    /// offset.
    async fn make(&self, shard_id: u64, stream_id: u64) -> Result<Arc<S3Stream>, StreamError> {
        let shard = self.shards.get(shard_id)?;
        self.storage.force_upload(stream_id).await?;
        let next_offset = shard.index().end(stream_id).await?.unwrap_or(0);
        Ok(Arc::new(S3Stream::new(
            shard,
            stream_id,
            next_offset,
            Arc::clone(&self.storage),
        )))
    }
}

#[async_trait]
impl StreamClient for S3StreamClient {
    async fn adopt(&self, shard_id: u64, epoch: u64) -> Result<(), StreamError> {
        self.shards.adopt(shard_id, epoch).await?;
        Ok(())
    }

    async fn release(&self, shard_id: u64) -> Result<(), StreamError> {
        let streams = self.made(|stream| stream.shard_id() == shard_id);
        for stream in &streams {
            stream.stop();
        }
        for stream in &streams {
            stream.settled().await;
        }
        self.storage.force_upload(MATCH_ALL_STREAMS).await?;

        self.shards.release(shard_id);
        let mut held = self.streams.lock().expect("streams poisoned");
        for stream in &streams {
            held.remove(&stream.stream_id());
        }
        Ok(())
    }

    async fn recover(&self) -> Result<(), StreamError> {
        self.storage.recover().await
    }

    async fn stream(&self, shard_id: u64, stream_id: u64) -> Result<Arc<dyn Stream>, StreamError> {
        loop {
            let handle = self.handle(stream_id);
            let stream = handle
                .get_or_try_init(|| self.make(shard_id, stream_id))
                .await?;
            if stream.shard_id() != shard_id {
                return Err(StreamError::Unexpected(format!(
                    "stream {stream_id} is in shard {}, not {shard_id}",
                    stream.shard_id()
                )));
            }
            if !stream.stopped() {
                return Ok(stream.clone());
            }

            stream.settled().await;
            self.shards.get(shard_id)?;
            self.forget(stream_id, &handle);
        }
    }

    async fn streams(&self, shard_id: u64) -> Result<HashMap<u64, Extent>, StreamError> {
        self.shards.get(shard_id)?.index().streams().await
    }

    async fn shutdown(&self) {
        let streams = self.made(|_| true);
        for stream in &streams {
            stream.stop();
        }
        for stream in &streams {
            stream.settled().await;
        }
        if let Err(error) = self.storage.force_upload(MATCH_ALL_STREAMS).await {
            tracing::warn!(%error, "upload on shutdown failed");
        }
        self.streams.lock().expect("streams poisoned").clear();
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use s3stream_object::{MemoryObjectStorage, ObjectStorage};
    use s3stream_wal::WriteAheadLog;
    use s3stream_wal::memory::MemoryWriteAheadLog;

    use super::*;
    use crate::api::RecordBatch;
    use crate::cache::block_cache::DirectBlockCache;
    use crate::context::{AppendContext, FetchContext};
    use crate::shard::{Manifest, MemoryManifest, Readers};
    use crate::storage::s3_storage::{LogStorageFailureHandler, S3Storage, S3StorageConfig};

    const SHARD: u64 = 4;
    const STREAM: u64 = 9;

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
        ));
        storage.startup().await.unwrap();
        Node {
            client: S3StreamClient::new(storage, shards),
            manifest,
        }
    }

    impl Node {
        async fn adopt(&self) {
            let epoch = self.manifest.assign(SHARD);
            self.client.adopt(SHARD, epoch).await.unwrap();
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
    async fn a_release_uploads_the_shard_and_stops_its_streams() {
        let node = node().await;
        node.adopt().await;
        let stream = node.client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 3).await;
        assert!(node.manifest.load(SHARD).await.unwrap().objects.is_empty());

        node.client.release(SHARD).await.unwrap();
        assert_eq!(node.manifest.load(SHARD).await.unwrap().objects.len(), 1);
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
}
