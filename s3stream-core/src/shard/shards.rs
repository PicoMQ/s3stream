use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use s3stream_object::ObjectAttributes;

use crate::api::StreamError;
use crate::shard::index::{Index, Readers};
use crate::shard::manifest::{Change, Manifest, Object, Trim};

/// An object just written, before the shard gives it a place in its order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    pub object_id: u64,
    pub size: u64,
    pub attributes: ObjectAttributes,
    pub oldest_ms: i64,
    pub newest_ms: i64,
}

/// A shard this engine serves, at the epoch it was adopted under.
pub struct Shard {
    shard_id: u64,
    epoch: u64,
    manifest: Arc<dyn Manifest>,
    index: Index,
    trims: Mutex<HashMap<u64, u64>>,
    committing: tokio::sync::Mutex<()>,
    released: AtomicBool,
}

impl Shard {
    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    pub fn manifest(&self) -> &Arc<dyn Manifest> {
        &self.manifest
    }

    /// Adds a fresh upload as the shard's newest object.
    pub async fn upload(&self, written: Written) -> Result<Object, StreamError> {
        let _committing = self.committing.lock().await;
        let sequence = self.index.next();
        let object = Object {
            object_id: written.object_id,
            size: written.size,
            attributes: written.attributes,
            first: sequence,
            last: sequence,
            oldest_ms: written.oldest_ms,
            newest_ms: written.newest_ms,
        };
        let change = Change {
            added: vec![object.clone()],
            removed: Vec::new(),
            ..Change::default()
        };
        self.commit(change).await?;
        Ok(object)
    }

    /// The offset the stream was trimmed to, if it was.
    pub fn trimmed(&self, stream_id: u64) -> Option<u64> {
        self.trims
            .lock()
            .expect("trims poisoned")
            .get(&stream_id)
            .copied()
    }

    /// Cuts a stream short at its start. Records below `offset` are gone
    /// from here on. Compaction drops their blocks later. A trim never
    /// moves backwards.
    pub async fn trim(&self, stream_id: u64, offset: u64) -> Result<(), StreamError> {
        let _committing = self.committing.lock().await;
        if self.trimmed(stream_id).is_some_and(|held| held >= offset) {
            return Ok(());
        }
        let change = Change {
            trimmed: vec![Trim { stream_id, offset }],
            ..Change::default()
        };
        self.commit(change).await
    }

    /// Swaps objects for one that holds what is kept of them, or for
    /// nothing when nothing is kept. `untrimmed` names the streams whose
    /// trim no object reaches below any more.
    pub async fn replace(
        &self,
        replaced: &[u64],
        written: Option<Written>,
        untrimmed: Vec<u64>,
    ) -> Result<Option<Object>, StreamError> {
        let _committing = self.committing.lock().await;
        let objects = self.index.objects();
        let spans: Vec<(u64, u64)> = objects
            .iter()
            .filter(|object| replaced.contains(&object.object_id))
            .map(|object| (object.first, object.last))
            .collect();
        let (Some(first), Some(last)) = (
            spans.iter().map(|span| span.0).min(),
            spans.iter().map(|span| span.1).max(),
        ) else {
            return Err(StreamError::Unexpected(
                "a rewrite replaces at least one object".into(),
            ));
        };

        let object = written.map(|written| Object {
            object_id: written.object_id,
            size: written.size,
            attributes: written.attributes,
            first,
            last,
            oldest_ms: written.oldest_ms,
            newest_ms: written.newest_ms,
        });
        let change = Change {
            added: object.iter().cloned().collect(),
            removed: replaced.to_vec(),
            untrimmed,
            ..Change::default()
        };
        self.commit(change).await?;
        Ok(object)
    }

    async fn commit(&self, change: Change) -> Result<(), StreamError> {
        if self.released.load(Ordering::Acquire) {
            return Err(StreamError::NotServed {
                shard_id: self.shard_id,
            });
        }
        let mut next = self.index.objects().as_ref().clone();
        crate::shard::manifest::apply(&mut next, &change)?;
        self.manifest
            .commit(self.shard_id, self.epoch, change.clone())
            .await?;
        {
            let mut trims = self.trims.lock().expect("trims poisoned");
            for trim in &change.trimmed {
                trims.insert(trim.stream_id, trim.offset);
            }
            for stream_id in &change.untrimmed {
                trims.remove(stream_id);
            }
        }
        self.index.apply(&change)
    }
}

/// The shards an engine serves.
///
/// The host decides which those are. It adopts a shard when it gives this
/// node ownership and releases it when it takes ownership away.
pub struct Shards {
    manifest: Arc<dyn Manifest>,
    readers: Arc<Readers>,
    held: Mutex<HashMap<u64, Arc<Shard>>>,
}

impl Shards {
    pub fn new(manifest: Arc<dyn Manifest>, readers: Arc<Readers>) -> Self {
        Self {
            manifest,
            readers,
            held: Mutex::new(HashMap::new()),
        }
    }

    pub fn manifest(&self) -> &Arc<dyn Manifest> {
        &self.manifest
    }

    /// Starts serving a shard. Reads its objects from the manifest and
    /// nothing from object storage.
    pub async fn adopt(&self, shard_id: u64, epoch: u64) -> Result<Arc<Shard>, StreamError> {
        let loaded = self.manifest.load(shard_id).await?;
        let trims = loaded
            .trims
            .iter()
            .map(|trim| (trim.stream_id, trim.offset))
            .collect();
        let shard = Arc::new(Shard {
            shard_id,
            epoch,
            manifest: self.manifest.clone(),
            index: Index::new(self.readers.clone(), loaded.objects)?,
            trims: Mutex::new(trims),
            committing: tokio::sync::Mutex::new(()),
            released: AtomicBool::new(false),
        });
        self.held
            .lock()
            .expect("shards poisoned")
            .insert(shard_id, shard.clone());
        Ok(shard)
    }

    /// Stops serving a shard. What it still had to write must be uploaded
    /// before this.
    pub fn release(&self, shard_id: u64) -> Option<Arc<Shard>> {
        let shard = self.held.lock().expect("shards poisoned").remove(&shard_id);
        if let Some(shard) = &shard {
            shard.released.store(true, Ordering::Release);
        }
        shard
    }

    pub fn get(&self, shard_id: u64) -> Result<Arc<Shard>, StreamError> {
        self.held
            .lock()
            .expect("shards poisoned")
            .get(&shard_id)
            .cloned()
            .ok_or(StreamError::NotServed { shard_id })
    }

    pub fn held(&self) -> Vec<Arc<Shard>> {
        self.held
            .lock()
            .expect("shards poisoned")
            .values()
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use s3stream_object::{MemoryObjectStorage, ObjectStorage};

    use super::*;
    use crate::shard::memory::MemoryManifest;

    fn written(object_id: u64) -> Written {
        Written {
            object_id,
            size: 1,
            attributes: ObjectAttributes::default(),
            oldest_ms: 0,
            newest_ms: 0,
        }
    }

    fn shards(manifest: &Arc<MemoryManifest>) -> Shards {
        let storage: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let readers = Arc::new(Readers::new(storage, usize::MAX));
        Shards::new(manifest.clone(), readers)
    }

    fn spans(shard: &Shard) -> Vec<(u64, u64, u64)> {
        shard
            .index()
            .objects()
            .iter()
            .map(|object| (object.object_id, object.first, object.last))
            .collect()
    }

    #[tokio::test]
    async fn uploads_take_the_next_place_in_the_shards_order() {
        let manifest = Arc::new(MemoryManifest::new());
        let shards = shards(&manifest);
        let shard = shards.adopt(3, manifest.assign(3)).await.unwrap();

        shard.upload(written(10)).await.unwrap();
        shard.upload(written(11)).await.unwrap();
        assert_eq!(spans(&shard), vec![(10, 0, 0), (11, 1, 1)]);
        assert_eq!(manifest.load(3).await.unwrap().objects.len(), 2);
    }

    #[tokio::test]
    async fn a_merge_takes_the_span_of_what_it_replaces() {
        let manifest = Arc::new(MemoryManifest::new());
        let shards = shards(&manifest);
        let shard = shards.adopt(3, manifest.assign(3)).await.unwrap();
        for object_id in 10..13 {
            shard.upload(written(object_id)).await.unwrap();
        }

        shard
            .replace(&[10, 11], Some(written(20)), Vec::new())
            .await
            .unwrap();
        assert_eq!(spans(&shard), vec![(20, 0, 1), (12, 2, 2)]);
        assert!(
            shard
                .replace(&[], Some(written(21)), Vec::new())
                .await
                .is_err()
        );
        assert!(
            shard
                .replace(&[20, 99], Some(written(21)), Vec::new())
                .await
                .is_err()
        );
        assert_eq!(spans(&shard), vec![(20, 0, 1), (12, 2, 2)]);
    }

    #[tokio::test]
    async fn the_next_owner_sees_what_the_last_one_committed() {
        let manifest = Arc::new(MemoryManifest::new());
        let first = shards(&manifest);
        let old = first.adopt(3, manifest.assign(3)).await.unwrap();
        old.upload(written(10)).await.unwrap();

        let second = shards(&manifest);
        let new = second.adopt(3, manifest.assign(3)).await.unwrap();
        assert_eq!(spans(&new), vec![(10, 0, 0)]);

        let refused = old.upload(written(11)).await;
        assert!(matches!(refused, Err(StreamError::ShardFenced { .. })));
        assert_eq!(spans(&old), vec![(10, 0, 0)]);

        new.upload(written(12)).await.unwrap();
        assert_eq!(spans(&new), vec![(10, 0, 0), (12, 1, 1)]);
    }

    #[tokio::test]
    async fn a_trim_is_kept_for_the_next_owner_and_never_moves_back() {
        let manifest = Arc::new(MemoryManifest::new());
        let first = shards(&manifest);
        let old = first.adopt(3, manifest.assign(3)).await.unwrap();
        assert_eq!(old.trimmed(8), None);
        old.trim(8, 40).await.unwrap();
        old.trim(8, 25).await.unwrap();
        assert_eq!(old.trimmed(8), Some(40));

        let second = shards(&manifest);
        let new = second.adopt(3, manifest.assign(3)).await.unwrap();
        assert_eq!(new.trimmed(8), Some(40));
        assert!(matches!(
            old.trim(8, 50).await,
            Err(StreamError::ShardFenced { .. })
        ));
        assert_eq!(old.trimmed(8), Some(40));

        new.upload(written(10)).await.unwrap();
        new.replace(&[10], None, vec![8]).await.unwrap();
        assert_eq!(new.trimmed(8), None);
        assert!(manifest.load(3).await.unwrap().trims.is_empty());
    }

    #[tokio::test]
    async fn a_released_shard_is_not_served() {
        let manifest = Arc::new(MemoryManifest::new());
        let shards = shards(&manifest);
        shards.adopt(3, manifest.assign(3)).await.unwrap();
        assert_eq!(shards.get(3).unwrap().shard_id(), 3);

        shards.release(3);
        assert!(matches!(
            shards.get(3),
            Err(StreamError::NotServed { shard_id: 3 })
        ));
        assert!(shards.held().is_empty());
    }
}
