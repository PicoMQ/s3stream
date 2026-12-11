use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use crate::api::StreamError;
use crate::shard::manifest::{Manifest, Object, ShardChange, ShardContents, Trim, apply};

/// A [`Manifest`] held in memory, for tests and for hosts that need no store.
#[derive(Default)]
pub struct MemoryManifest {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    epochs: HashMap<u64, u64>,
    objects: HashMap<u64, Vec<Object>>,
    trims: HashMap<u64, HashMap<u64, u64>>,
    next_object_id: u64,
    prepared: BTreeMap<u64, i64>,
    removed: Vec<(i64, u64)>,
}

impl MemoryManifest {
    pub fn new() -> Self {
        Self::default()
    }

    /// Hands the shard to a new owner. Commits under an older epoch fail from
    /// here on.
    pub fn assign(&self, shard_id: u64) -> u64 {
        let mut inner = self.inner.lock().expect("manifest poisoned");
        let epoch = inner.epochs.entry(shard_id).or_default();
        *epoch += 1;
        *epoch
    }
}

fn now_ms() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

impl Inner {
    fn commit(&mut self, shard: ShardChange) -> Result<(), StreamError> {
        let ShardChange {
            shard_id,
            epoch,
            change,
        } = shard;
        if self.epochs.get(&shard_id) != Some(&epoch) {
            return Err(StreamError::ShardFenced { shard_id, epoch });
        }

        let mut objects = self.objects.get(&shard_id).cloned().unwrap_or_default();
        apply(&mut objects, &change)?;
        self.objects.insert(shard_id, objects);

        let trims = self.trims.entry(shard_id).or_default();
        for trim in &change.trimmed {
            trims.insert(trim.stream_id, trim.offset);
        }
        for trim in &change.finished_trims {
            if trims.get(&trim.stream_id) == Some(&trim.offset) {
                trims.remove(&trim.stream_id);
            }
        }

        let at_ms = now_ms();
        for object in &change.added {
            self.prepared.remove(&object.object_id);
        }
        for object_id in change.removed {
            self.removed.push((at_ms, object_id));
        }
        Ok(())
    }
}

#[async_trait]
impl Manifest for MemoryManifest {
    async fn load(&self, shard_ids: &[u64]) -> Result<Vec<ShardContents>, StreamError> {
        let inner = self.inner.lock().expect("manifest poisoned");
        let contents = shard_ids.iter().map(|shard_id| {
            let trims = inner.trims.get(shard_id).into_iter().flatten();
            ShardContents {
                objects: inner.objects.get(shard_id).cloned().unwrap_or_default(),
                trims: trims
                    .map(|(stream_id, offset)| Trim {
                        stream_id: *stream_id,
                        offset: *offset,
                    })
                    .collect(),
            }
        });
        Ok(contents.collect())
    }

    async fn prepare(&self, count: u64, ttl_ms: u64) -> Result<u64, StreamError> {
        let mut inner = self.inner.lock().expect("manifest poisoned");
        let first = inner.next_object_id;
        let deadline = now_ms().saturating_add(i64::try_from(ttl_ms).unwrap_or(i64::MAX));
        for object_id in first..first + count {
            inner.prepared.insert(object_id, deadline);
        }
        inner.next_object_id = first + count;
        Ok(first)
    }

    async fn commit(
        &self,
        changes: Vec<ShardChange>,
    ) -> Result<Vec<Result<(), StreamError>>, StreamError> {
        let mut inner = self.inner.lock().expect("manifest poisoned");
        Ok(changes
            .into_iter()
            .map(|change| inner.commit(change))
            .collect())
    }

    async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StreamError> {
        let inner = self.inner.lock().expect("manifest poisoned");
        let dropped = inner.removed.iter().copied();
        let expired = inner.prepared.iter().map(|(id, deadline)| (*deadline, *id));
        let mut due: Vec<(i64, u64)> = dropped
            .chain(expired)
            .filter(|(at_ms, _)| *at_ms <= before_ms)
            .collect();
        due.sort_unstable();
        Ok(due.into_iter().take(limit).map(|(_, id)| id).collect())
    }

    async fn delete(&self, object_ids: &[u64]) -> Result<(), StreamError> {
        let mut inner = self.inner.lock().expect("manifest poisoned");
        inner.removed.retain(|(_, id)| !object_ids.contains(id));
        for object_id in object_ids {
            inner.prepared.remove(object_id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::shard::manifest::Change;
    use s3stream_object::ObjectAttributes;

    use super::*;

    fn object(object_id: u64, first: u64, last: u64) -> Object {
        Object {
            object_id,
            size: 1,
            attributes: ObjectAttributes::default(),
            first,
            last,
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream: 0,
            highest_stream: u64::MAX,
        }
    }

    async fn commit(
        manifest: &MemoryManifest,
        shard_id: u64,
        epoch: u64,
        change: Change,
    ) -> Result<(), StreamError> {
        let change = ShardChange {
            shard_id,
            epoch,
            change,
        };
        manifest.commit(vec![change]).await?.remove(0)
    }

    fn adding(objects: Vec<Object>) -> Change {
        Change {
            added: objects,
            removed: Vec::new(),
            ..Change::default()
        }
    }

    #[tokio::test]
    async fn a_commit_under_an_old_epoch_is_refused() {
        let manifest = MemoryManifest::new();
        let old = manifest.assign(7);
        commit(&manifest, 7, old, adding(vec![object(0, 0, 0)]))
            .await
            .unwrap();

        let new = manifest.assign(7);
        let refused = commit(&manifest, 7, old, adding(vec![object(1, 1, 1)])).await;
        assert!(matches!(
            refused,
            Err(StreamError::ShardFenced { shard_id: 7, .. })
        ));

        commit(&manifest, 7, new, adding(vec![object(1, 1, 1)]))
            .await
            .unwrap();
        assert_eq!(
            manifest.load(&[7]).await.unwrap().remove(0).objects.len(),
            2
        );
    }

    #[tokio::test]
    async fn a_shard_nobody_was_given_takes_no_commit() {
        let manifest = MemoryManifest::new();
        let refused = commit(&manifest, 1, 0, adding(vec![object(0, 0, 0)])).await;
        assert!(matches!(refused, Err(StreamError::ShardFenced { .. })));
    }

    #[tokio::test]
    async fn one_commit_answers_for_each_shard() {
        let manifest = MemoryManifest::new();
        let one = manifest.assign(1);
        let stale = manifest.assign(2);
        manifest.assign(2);
        let change = |shard_id, epoch, object_id| ShardChange {
            shard_id,
            epoch,
            change: adding(vec![object(object_id, 0, 0)]),
        };

        let answers = manifest
            .commit(vec![change(1, one, 0), change(2, stale, 1)])
            .await
            .unwrap();

        assert!(answers[0].is_ok());
        assert!(matches!(
            answers[1],
            Err(StreamError::ShardFenced { shard_id: 2, .. })
        ));
        assert_eq!(
            manifest.load(&[1]).await.unwrap().remove(0).objects.len(),
            1
        );
        assert!(
            manifest
                .load(&[2])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
    }

    #[tokio::test]
    async fn shards_keep_separate_objects() {
        let manifest = MemoryManifest::new();
        let one = manifest.assign(1);
        let two = manifest.assign(2);
        commit(&manifest, 1, one, adding(vec![object(0, 0, 0)]))
            .await
            .unwrap();
        commit(&manifest, 2, two, adding(vec![object(1, 0, 0)]))
            .await
            .unwrap();

        assert_eq!(
            manifest.load(&[1]).await.unwrap().remove(0).objects[0].object_id,
            0
        );
        assert_eq!(
            manifest.load(&[2]).await.unwrap().remove(0).objects[0].object_id,
            1
        );
        assert!(
            manifest
                .load(&[3])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
    }

    #[tokio::test]
    async fn dropped_objects_and_unused_leases_wait_to_be_deleted() {
        let manifest = MemoryManifest::new();
        let epoch = manifest.assign(1);
        let first = manifest.prepare(3, 0).await.unwrap();
        commit(
            &manifest,
            1,
            epoch,
            adding(vec![object(first, 0, 0), object(first + 1, 1, 1)]),
        )
        .await
        .unwrap();
        commit(
            &manifest,
            1,
            epoch,
            Change {
                added: Vec::new(),
                removed: vec![first],
                ..Change::default()
            },
        )
        .await
        .unwrap();

        let mut due = manifest.removed(i64::MAX, 10).await.unwrap();
        due.sort_unstable();
        assert_eq!(due, vec![first, first + 2]);
        assert!(manifest.removed(0, 10).await.unwrap().is_empty());

        manifest.delete(&due).await.unwrap();
        assert!(manifest.removed(i64::MAX, 10).await.unwrap().is_empty());
    }
}
