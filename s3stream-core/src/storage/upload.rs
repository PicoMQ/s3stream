//! The upload of a sealed LogCache block: an object for each shard, each
//! added to its shard's manifest.

use std::collections::BTreeMap;
use std::sync::Arc;

use s3stream_codec::StreamRecordBatch;
use s3stream_object::{ObjectAttributes, ObjectStorage, ObjectWriter, WriteOptions};

use crate::api::StreamError;
use crate::shard::{Manifest, NewObject, Shards};
use crate::storage::s3_storage::S3StorageConfig;

const PREPARE_TTL_MS: u64 = 60 * 60 * 1000;
/// One upload of a sealed block: an object for each shard with records in it.
///
/// `prepare`, `upload` and `commit` run once each, in that order. Within an
/// object, streams are written in id order.
pub struct UploadWalTask {
    shards: BTreeMap<u64, BTreeMap<u64, Vec<StreamRecordBatch>>>,
    object_block_size: usize,
    object_part_size: usize,
    oldest_ms: i64,
    newest_ms: i64,
    first_object_id: Option<u64>,
    written: Vec<(u64, NewObject)>,
}

impl UploadWalTask {
    /// Plans the upload of a sealed block's records, given by stream. The
    /// records were written between `oldest_ms` and `newest_ms`.
    pub fn plan(
        config: &S3StorageConfig,
        records: BTreeMap<u64, Vec<StreamRecordBatch>>,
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
            oldest_ms,
            newest_ms,
            first_object_id: None,
            written: Vec::new(),
        }
    }

    pub fn object_count(&self) -> usize {
        self.shards.len()
    }

    pub async fn prepare(&mut self, manifest: &dyn Manifest) -> Result<(), StreamError> {
        if self.shards.is_empty() {
            return Ok(());
        }
        let count = u64::try_from(self.shards.len()).expect("shard count fits u64");
        self.first_object_id = Some(manifest.prepare(count, PREPARE_TTL_MS).await?);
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
                        let (size, attributes) =
                            write_object(object_storage, object_id, streams, block_size, part_size)
                                .await?;
                        let written = NewObject {
                            object_id,
                            size,
                            attributes,
                            oldest_ms,
                            newest_ms,
                            lowest_stream: streams.keys().next().copied().unwrap_or(0),
                            highest_stream: streams.keys().next_back().copied().unwrap_or(0),
                        };
                        Ok::<(u64, NewObject), StreamError>((*shard_id, written))
                    }
                });

        let written = futures::future::try_join_all(writes).await?;
        self.written = written;
        Ok(())
    }

    /// Adds each object to its shard. A shard that is no longer served, or
    /// whose epoch has moved on, fails the commit.
    pub async fn commit(&mut self, shards: &Shards) -> Result<(), StreamError> {
        shards.upload(self.written.clone()).await
    }

    /// What `upload` wrote, by shard.
    pub fn written(&self) -> &[(u64, NewObject)] {
        &self.written
    }
}

async fn write_object(
    object_storage: Arc<dyn ObjectStorage>,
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
        writer.write(*stream_id, records).await?;
    }
    writer.close().await?;

    let attributes = ObjectAttributes::new(writer.bucket_id());
    Ok((writer.size(), attributes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::{MemoryManifest, Readers, ShardEpoch};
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
        UploadWalTask::plan(&config, block(records), 100, 200)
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
        let one = shards
            .adopt(&[ShardEpoch {
                shard_id: 1,
                epoch: manifest.assign(1),
            }])
            .await
            .unwrap()
            .remove(0);
        let two = shards
            .adopt(&[ShardEpoch {
                shard_id: 2,
                epoch: manifest.assign(2),
            }])
            .await
            .unwrap()
            .remove(0);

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
        shards
            .adopt(&[ShardEpoch {
                shard_id: 1,
                epoch: manifest.assign(1),
            }])
            .await
            .unwrap()
            .remove(0);

        let mut released = task(vec![record(10, 1, 0)]);
        released.prepare(manifest.as_ref()).await.unwrap();
        released.upload(storage.clone()).await.unwrap();
        shards.release(1).unwrap();
        assert!(matches!(
            released.commit(&shards).await,
            Err(StreamError::NotServed { shard_id: 1 })
        ));

        let old = shards
            .adopt(&[ShardEpoch {
                shard_id: 1,
                epoch: manifest.assign(1),
            }])
            .await
            .unwrap()
            .remove(0);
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
}
