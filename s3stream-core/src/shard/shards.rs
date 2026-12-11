use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use s3stream_object::ObjectAttributes;

use crate::api::StreamError;
use crate::shard::index::{Extent, Index, Readers};
use crate::shard::manifest::{Change, Manifest, Object, ShardChange, ShardEpoch, Trim};

/// An object just written, before the shard gives it a place in its order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewObject {
    pub object_id: u64,
    pub size: u64,
    pub attributes: ObjectAttributes,
    pub oldest_ms: i64,
    pub newest_ms: i64,
    pub lowest_stream: u64,
    pub highest_stream: u64,
}

/// Where a shard is between its adoption and its release.
///
/// | state      | close     | reopen    | release    |
/// |------------|-----------|-----------|------------|
/// | `Serving`  | `Closing` | refused   | `Released` |
/// | `Closing`  | refused   | `Serving` | `Released` |
/// | `Released` | refused   | refused   | `Released` |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Takes records, uploads them and commits.
    Serving,
    /// Takes no new record. What it already took is still uploaded and
    /// committed.
    Closing,
    /// Commits nothing more. A shard never leaves this state: serving it
    /// again is a new adoption.
    Released,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Close,
    Reopen,
    Release,
}

impl State {
    fn next(self, event: Event) -> Option<State> {
        match (self, event) {
            (State::Serving, Event::Close) => Some(State::Closing),
            (State::Closing, Event::Reopen) => Some(State::Serving),
            (_, Event::Release) => Some(State::Released),
            (State::Serving, Event::Reopen)
            | (State::Closing, Event::Close)
            | (State::Released, Event::Close | Event::Reopen) => None,
        }
    }
}

/// A shard this engine serves, at the epoch it was adopted under.
pub struct Shard {
    shard_id: u64,
    epoch: u64,
    manifest: Arc<dyn Manifest>,
    index: Index,
    trims: Mutex<HashMap<u64, u64>>,
    expired: Mutex<HashMap<u64, u64>>,
    changes: AtomicU64,
    committing: Arc<tokio::sync::Mutex<()>>,
    state: Mutex<State>,
}

impl Shard {
    /// Whether the shard takes new records.
    pub fn serving(&self) -> bool {
        self.state() == State::Serving
    }

    /// Stops the shard from taking new records, ahead of its release.
    pub fn close(&self) -> Result<(), StreamError> {
        self.transition(Event::Close)
    }

    /// Lets a closing shard take records again, when its release did not
    /// go through.
    pub fn reopen(&self) -> Result<(), StreamError> {
        self.transition(Event::Reopen)
    }

    fn state(&self) -> State {
        *self.state.lock().expect("state poisoned")
    }

    fn transition(&self, event: Event) -> Result<(), StreamError> {
        let mut state = self.state.lock().expect("state poisoned");
        let next = state.next(event).ok_or(StreamError::NotServed {
            shard_id: self.shard_id,
        })?;
        *state = next;
        Ok(())
    }

    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    /// How many changes of its objects and trims the shard has taken since
    /// it was adopted.
    pub fn changes(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    pub fn manifest(&self) -> &Arc<dyn Manifest> {
        &self.manifest
    }

    /// Adds a fresh upload as the shard's newest object.
    pub async fn upload(&self, written: NewObject) -> Result<Object, StreamError> {
        let _committing = self.committing.lock().await;
        let object = self.next_object(written);
        let change = Change {
            added: vec![object.clone()],
            ..Change::default()
        };
        self.commit(change).await?;
        Ok(object)
    }

    fn next_object(&self, written: NewObject) -> Object {
        let sequence = self.index.next();
        Object {
            object_id: written.object_id,
            size: written.size,
            attributes: written.attributes,
            first: sequence,
            last: sequence,
            oldest_ms: written.oldest_ms,
            newest_ms: written.newest_ms,
            lowest_stream: written.lowest_stream,
            highest_stream: written.highest_stream,
        }
    }

    /// The offset the stream was trimmed to, if it was.
    pub fn trimmed(&self, stream_id: u64) -> Option<u64> {
        self.trims
            .lock()
            .expect("trims poisoned")
            .get(&stream_id)
            .copied()
    }

    /// The offset the retention policy keeps the stream's records from,
    /// while the shard's objects still hold records below it. Those are
    /// gone for a reader, and a later rewrite drops them.
    ///
    /// Kept in memory only and set by each expire pass. A node that adopts
    /// the shard learns it at its first pass.
    pub fn expired(&self, stream_id: u64) -> Option<u64> {
        self.expired
            .lock()
            .expect("expired poisoned")
            .get(&stream_id)
            .copied()
    }

    pub(crate) fn set_expired(&self, expired: HashMap<u64, u64>) {
        *self.expired.lock().expect("expired poisoned") = expired;
    }

    /// Cuts a stream short at its start. Records below `offset` are gone
    /// from here on. Compaction drops their blocks later. A trim never
    /// moves backwards.
    pub async fn trim(&self, stream_id: u64, offset: u64) -> Result<(), StreamError> {
        let _committing = self.committing.lock().await;
        if self
            .trimmed(stream_id)
            .is_some_and(|current| current >= offset)
        {
            return Ok(());
        }
        let change = Change {
            trimmed: vec![Trim { stream_id, offset }],
            ..Change::default()
        };
        self.commit(change).await
    }

    /// Swaps objects for one that holds what is kept of them, or for
    /// nothing when nothing is kept. `finished_trims` are the trims no object
    /// reaches below any more. A stream trimmed further since the rewrite
    /// was planned keeps its trim.
    pub async fn replace(
        &self,
        replaced: &[u64],
        written: Option<NewObject>,
        finished_trims: Vec<Trim>,
    ) -> Result<Option<Object>, StreamError> {
        let _committing = self.committing.lock().await;
        let finished_trims: Vec<Trim> = finished_trims
            .into_iter()
            .filter(|trim| self.trimmed(trim.stream_id) == Some(trim.offset))
            .collect();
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
            lowest_stream: written.lowest_stream,
            highest_stream: written.highest_stream,
        });
        let change = Change {
            added: object.iter().cloned().collect(),
            removed: replaced.to_vec(),
            finished_trims,
            ..Change::default()
        };
        self.commit(change).await?;
        Ok(object)
    }

    async fn commit(&self, change: Change) -> Result<(), StreamError> {
        let staged = self.stage(change.clone())?;
        self.manifest.commit(vec![staged]).await?.remove(0)?;
        self.install(&change)
    }

    /// Checks that the change can be applied here and addresses it to the
    /// manifest.
    fn stage(&self, change: Change) -> Result<ShardChange, StreamError> {
        if self.state() == State::Released {
            return Err(StreamError::NotServed {
                shard_id: self.shard_id,
            });
        }
        let mut next = self.index.objects().as_ref().clone();
        crate::shard::manifest::apply(&mut next, &change)?;

        Ok(ShardChange {
            shard_id: self.shard_id,
            epoch: self.epoch,
            change,
        })
    }

    /// Takes in a change the manifest has committed.
    fn install(&self, change: &Change) -> Result<(), StreamError> {
        {
            let mut trims = self.trims.lock().expect("trims poisoned");
            for trim in &change.trimmed {
                trims.insert(trim.stream_id, trim.offset);
            }
            for trim in &change.finished_trims {
                trims.remove(&trim.stream_id);
            }
        }
        self.index.apply(change)?;
        self.changes.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}

/// The shards an engine serves.
///
/// The host decides which those are. It adopts a shard when it gives this
/// node ownership and releases it when it takes ownership away.
pub struct Shards {
    manifest: Arc<dyn Manifest>,
    readers: Arc<Readers>,
    shards: Mutex<HashMap<u64, Arc<Shard>>>,
}

impl Shards {
    pub fn new(manifest: Arc<dyn Manifest>, readers: Arc<Readers>) -> Self {
        Self {
            manifest,
            readers,
            shards: Mutex::new(HashMap::new()),
        }
    }

    pub fn manifest(&self) -> &Arc<dyn Manifest> {
        &self.manifest
    }

    /// Starts serving the shards, each at its epoch. Reads their objects
    /// from the manifest at once, and nothing from object storage.
    pub async fn adopt(&self, shards: &[ShardEpoch]) -> Result<Vec<Arc<Shard>>, StreamError> {
        let shard_ids: Vec<u64> = shards.iter().map(|shard| shard.shard_id).collect();
        let loaded = self.manifest.load(&shard_ids).await?;
        if loaded.len() != shards.len() {
            return Err(StreamError::Unexpected(format!(
                "the manifest answered {} of {} shards",
                loaded.len(),
                shards.len()
            )));
        }

        let mut adopted = Vec::with_capacity(shards.len());
        for (&ShardEpoch { shard_id, epoch }, loaded) in shards.iter().zip(loaded) {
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
                expired: Mutex::new(HashMap::new()),
                changes: AtomicU64::new(0),
                committing: Arc::new(tokio::sync::Mutex::new(())),
                state: Mutex::new(State::Serving),
            });
            let earlier = self
                .shards
                .lock()
                .expect("shards poisoned")
                .insert(shard_id, shard.clone());
            if let Some(earlier) = earlier {
                earlier.transition(Event::Release)?;
            }
            adopted.push(shard);
        }
        Ok(adopted)
    }

    /// Stops serving a shard. What it still had to write must be uploaded
    /// before this.
    pub fn release(&self, shard_id: u64) -> Result<Option<Arc<Shard>>, StreamError> {
        let shard = self
            .shards
            .lock()
            .expect("shards poisoned")
            .remove(&shard_id);
        if let Some(shard) = &shard {
            shard.transition(Event::Release)?;
        }
        Ok(shard)
    }

    pub fn get(&self, shard_id: u64) -> Result<Arc<Shard>, StreamError> {
        self.shards
            .lock()
            .expect("shards poisoned")
            .get(&shard_id)
            .cloned()
            .ok_or(StreamError::NotServed { shard_id })
    }

    /// Adds one fresh upload to each of the shards given, in one commit.
    /// Fails when any of them could not take its object. The others have
    /// theirs all the same.
    pub async fn upload(&self, mut written: Vec<(u64, NewObject)>) -> Result<(), StreamError> {
        written.sort_by_key(|(shard_id, _)| *shard_id);

        let mut staged = Vec::with_capacity(written.len());
        let mut changes = Vec::with_capacity(written.len());
        for (shard_id, written) in written {
            let shard = self.get(shard_id)?;
            let committing = shard.committing.clone().lock_owned().await;
            let change = Change {
                added: vec![shard.next_object(written)],
                ..Change::default()
            };
            changes.push(shard.stage(change.clone())?);
            staged.push((shard, change, committing));
        }

        let answers = self.manifest.commit(changes).await?;
        let mut failed = Ok(());
        for ((shard, change, _committing), answer) in staged.into_iter().zip(answers) {
            let installed = answer.and_then(|()| shard.install(&change));
            if failed.is_ok() {
                failed = installed;
            }
        }
        failed
    }

    /// Every stream a shard holds in its objects, with the offsets and
    /// bytes it takes up there. A shard served here answers from its index.
    /// Any other is read from the manifest as it is now, without being
    /// served.
    pub async fn streams(&self, shard_id: u64) -> Result<HashMap<u64, Extent>, StreamError> {
        if let Ok(shard) = self.get(shard_id) {
            return shard.index().streams().await;
        }
        let contents = self.manifest.load(&[shard_id]).await?.pop();
        Index::new(self.readers.clone(), contents.unwrap_or_default().objects)?
            .streams()
            .await
    }

    pub fn served(&self) -> Vec<Arc<Shard>> {
        self.shards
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

    fn new_object(object_id: u64) -> NewObject {
        NewObject {
            object_id,
            size: 1,
            attributes: ObjectAttributes::default(),
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream: 0,
            highest_stream: u64::MAX,
        }
    }

    fn shards(manifest: &Arc<MemoryManifest>) -> Shards {
        let storage: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let readers = Arc::new(Readers::new(storage, usize::MAX));
        Shards::new(manifest.clone(), readers)
    }

    struct CountingManifest {
        manifest: Arc<MemoryManifest>,
        commits: std::sync::atomic::AtomicUsize,
        loads: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Manifest for CountingManifest {
        async fn load(
            &self,
            shard_ids: &[u64],
        ) -> Result<Vec<crate::shard::ShardContents>, StreamError> {
            self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.manifest.load(shard_ids).await
        }

        async fn prepare(&self, count: u64, ttl_ms: u64) -> Result<u64, StreamError> {
            self.manifest.prepare(count, ttl_ms).await
        }

        async fn commit(
            &self,
            changes: Vec<ShardChange>,
        ) -> Result<Vec<Result<(), StreamError>>, StreamError> {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.manifest.commit(changes).await
        }

        async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StreamError> {
            self.manifest.removed(before_ms, limit).await
        }

        async fn delete(&self, object_ids: &[u64]) -> Result<(), StreamError> {
            self.manifest.delete(object_ids).await
        }
    }

    #[tokio::test]
    async fn many_shards_are_adopted_with_one_read_of_the_manifest() {
        let memory = Arc::new(MemoryManifest::new());
        let manifest = Arc::new(CountingManifest {
            manifest: memory.clone(),
            commits: 0.into(),
            loads: 0.into(),
        });
        let storage: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let shards = Shards::new(
            manifest.clone(),
            Arc::new(Readers::new(storage, usize::MAX)),
        );
        let taken: Vec<ShardEpoch> = (0..8)
            .map(|shard_id| ShardEpoch {
                shard_id,
                epoch: memory.assign(shard_id),
            })
            .collect();

        let adopted = shards.adopt(&taken).await.unwrap();

        assert_eq!(adopted.len(), 8);
        assert_eq!(manifest.loads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(shards.served().len(), 8);
    }

    #[tokio::test]
    async fn an_upload_to_many_shards_is_one_commit() {
        let memory = Arc::new(MemoryManifest::new());
        let manifest = Arc::new(CountingManifest {
            manifest: memory.clone(),
            commits: 0.into(),
            loads: 0.into(),
        });
        let storage: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
        let readers = Arc::new(Readers::new(storage, usize::MAX));
        let shards = Shards::new(manifest.clone(), readers);
        for shard_id in 0..8 {
            shards
                .adopt(&[ShardEpoch {
                    shard_id,
                    epoch: memory.assign(shard_id),
                }])
                .await
                .unwrap()
                .remove(0);
        }

        let written = (0..8)
            .map(|shard_id| (shard_id, new_object(shard_id)))
            .collect();
        shards.upload(written).await.unwrap();

        assert_eq!(
            manifest.commits.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        for shard_id in 0..8 {
            assert_eq!(spans(&shards.get(shard_id).unwrap()).len(), 1);
        }
    }

    #[tokio::test]
    async fn a_shard_that_refuses_its_object_does_not_hold_the_others_back() {
        let manifest = Arc::new(MemoryManifest::new());
        let shards = shards(&manifest);
        shards
            .adopt(&[ShardEpoch {
                shard_id: 1,
                epoch: manifest.assign(1),
            }])
            .await
            .unwrap()
            .remove(0);
        shards
            .adopt(&[ShardEpoch {
                shard_id: 2,
                epoch: manifest.assign(2),
            }])
            .await
            .unwrap()
            .remove(0);
        manifest.assign(2);

        let refused = shards
            .upload(vec![(1, new_object(1)), (2, new_object(2))])
            .await;

        assert!(matches!(
            refused,
            Err(StreamError::ShardFenced { shard_id: 2, .. })
        ));
        assert_eq!(spans(&shards.get(1).unwrap()).len(), 1);
        assert!(spans(&shards.get(2).unwrap()).is_empty());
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
        let shard = shards
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);

        shard.upload(new_object(10)).await.unwrap();
        shard.upload(new_object(11)).await.unwrap();
        assert_eq!(spans(&shard), vec![(10, 0, 0), (11, 1, 1)]);
        assert_eq!(
            manifest.load(&[3]).await.unwrap().remove(0).objects.len(),
            2
        );
    }

    #[tokio::test]
    async fn a_merge_takes_the_span_of_what_it_replaces() {
        let manifest = Arc::new(MemoryManifest::new());
        let shards = shards(&manifest);
        let shard = shards
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);
        for object_id in 10..13 {
            shard.upload(new_object(object_id)).await.unwrap();
        }

        shard
            .replace(&[10, 11], Some(new_object(20)), Vec::new())
            .await
            .unwrap();
        assert_eq!(spans(&shard), vec![(20, 0, 1), (12, 2, 2)]);
        assert!(
            shard
                .replace(&[], Some(new_object(21)), Vec::new())
                .await
                .is_err()
        );
        assert!(
            shard
                .replace(&[20, 99], Some(new_object(21)), Vec::new())
                .await
                .is_err()
        );
        assert_eq!(spans(&shard), vec![(20, 0, 1), (12, 2, 2)]);
    }

    #[tokio::test]
    async fn the_next_owner_sees_what_the_last_one_committed() {
        let manifest = Arc::new(MemoryManifest::new());
        let first = shards(&manifest);
        let old = first
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);
        old.upload(new_object(10)).await.unwrap();

        let second = shards(&manifest);
        let new = second
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);
        assert_eq!(spans(&new), vec![(10, 0, 0)]);

        let refused = old.upload(new_object(11)).await;
        assert!(matches!(refused, Err(StreamError::ShardFenced { .. })));
        assert_eq!(spans(&old), vec![(10, 0, 0)]);

        new.upload(new_object(12)).await.unwrap();
        assert_eq!(spans(&new), vec![(10, 0, 0), (12, 1, 1)]);
    }

    #[tokio::test]
    async fn a_trim_is_kept_for_the_next_owner_and_never_moves_back() {
        let manifest = Arc::new(MemoryManifest::new());
        let first = shards(&manifest);
        let old = first
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);
        assert_eq!(old.trimmed(8), None);
        old.trim(8, 40).await.unwrap();
        old.trim(8, 25).await.unwrap();
        assert_eq!(old.trimmed(8), Some(40));

        let second = shards(&manifest);
        let new = second
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);
        assert_eq!(new.trimmed(8), Some(40));
        assert!(matches!(
            old.trim(8, 50).await,
            Err(StreamError::ShardFenced { .. })
        ));
        assert_eq!(old.trimmed(8), Some(40));

        let trim = |offset| Trim {
            stream_id: 8,
            offset,
        };
        new.upload(new_object(10)).await.unwrap();
        new.upload(new_object(11)).await.unwrap();
        new.replace(&[10], None, vec![trim(25)]).await.unwrap();
        assert_eq!(new.trimmed(8), Some(40), "a trim that moved on is kept");
        assert_eq!(
            manifest.load(&[3]).await.unwrap().remove(0).trims,
            vec![trim(40)]
        );

        new.replace(&[11], None, vec![trim(40)]).await.unwrap();
        assert_eq!(new.trimmed(8), None);
        assert!(
            manifest
                .load(&[3])
                .await
                .unwrap()
                .remove(0)
                .trims
                .is_empty()
        );
    }

    #[test]
    fn a_shard_changes_state_only_as_the_table_allows() {
        use Event::{Close, Release, Reopen};
        use State::{Closing, Released, Serving};

        assert_eq!(Serving.next(Close), Some(Closing));
        assert_eq!(Serving.next(Reopen), None);
        assert_eq!(Serving.next(Release), Some(Released));

        assert_eq!(Closing.next(Close), None);
        assert_eq!(Closing.next(Reopen), Some(Serving));
        assert_eq!(Closing.next(Release), Some(Released));

        assert_eq!(Released.next(Close), None);
        assert_eq!(Released.next(Reopen), None);
        assert_eq!(Released.next(Release), Some(Released));
    }

    #[tokio::test]
    async fn a_released_shard_is_not_served() {
        let manifest = Arc::new(MemoryManifest::new());
        let shards = shards(&manifest);
        shards
            .adopt(&[ShardEpoch {
                shard_id: 3,
                epoch: manifest.assign(3),
            }])
            .await
            .unwrap()
            .remove(0);
        assert_eq!(shards.get(3).unwrap().shard_id(), 3);

        shards.release(3).unwrap();
        assert!(matches!(
            shards.get(3),
            Err(StreamError::NotServed { shard_id: 3 })
        ));
        assert!(shards.served().is_empty());
    }
}
