use std::collections::HashSet;

use async_trait::async_trait;
use s3stream_object::ObjectAttributes;

use crate::api::StreamError;

/// One immutable object of a shard.
///
/// Every upload of a shard takes the next sequence number. A fresh object
/// covers one number, a merged object covers the span of the objects it
/// replaced. The spans of a shard's objects never overlap, so sorting by
/// `first` orders them oldest to newest, and a stream's offsets rise in that
/// same order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Object {
    pub object_id: u64,
    pub size: u64,
    pub attributes: ObjectAttributes,
    pub first: u64,
    pub last: u64,
    /// When the oldest and the newest record in it were written.
    pub oldest_ms: i64,
    pub newest_ms: i64,
}

/// A stream cut short at its start: records below `offset` are gone, even
/// while objects still hold them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trim {
    pub stream_id: u64,
    pub offset: u64,
}

/// What a shard durably is: its objects and the trims compaction has not
/// finished applying.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Loaded {
    pub objects: Vec<Object>,
    pub trims: Vec<Trim>,
}

/// What changes in a shard together.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Change {
    pub added: Vec<Object>,
    pub removed: Vec<u64>,
    /// Trims to record. A stream has one trim, and a later one replaces it.
    pub trimmed: Vec<Trim>,
    /// Streams whose trim no object reaches below any more.
    pub untrimmed: Vec<u64>,
}

/// A shard's objects and trims, kept by the host.
///
/// Contract:
/// - `load` returns every object and every trim of the shard, in any order.
/// - `lease` hands out `count` consecutive object ids and returns the first.
///   An id that no commit adds within `ttl_ms` is reported by `removed`.
/// - `commit` applies the whole change or none of it, and fails with
///   [`StreamError::ShardFenced`] when `epoch` is no longer the shard's epoch.
///   Comparing epochs is the host's job. The engine only passes on the number
///   it was given.
/// - `removed` lists object ids dropped at or before `before_ms`, oldest
///   first, at most `limit`. `forget` is called once their files are deleted.
#[async_trait]
pub trait Manifest: Send + Sync {
    async fn load(&self, shard_id: u64) -> Result<Loaded, StreamError>;

    async fn lease(&self, count: u64, ttl_ms: u64) -> Result<u64, StreamError>;

    async fn commit(&self, shard_id: u64, epoch: u64, change: Change) -> Result<(), StreamError>;

    async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, StreamError>;

    async fn forget(&self, object_ids: &[u64]) -> Result<(), StreamError>;
}

/// Applies a change to a shard's objects, kept sorted by `first`.
///
/// Refuses a change that removes an object the shard does not have, adds an
/// id twice, or leaves two spans overlapping. `objects` is untouched then.
pub fn apply(objects: &mut Vec<Object>, change: &Change) -> Result<(), StreamError> {
    let mut next: Vec<Object> = objects
        .iter()
        .filter(|object| !change.removed.contains(&object.object_id))
        .cloned()
        .collect();
    if objects.len() - next.len() != change.removed.len() {
        return Err(StreamError::Unexpected(format!(
            "change removes objects the shard does not have: {:?}",
            change.removed
        )));
    }

    next.extend(change.added.iter().cloned());
    let mut ids = HashSet::new();
    if let Some(object) = next.iter().find(|object| !ids.insert(object.object_id)) {
        return Err(StreamError::Unexpected(format!(
            "object {} is in the shard twice",
            object.object_id
        )));
    }

    next.sort_by_key(|object| object.first);
    for pair in next.windows(2) {
        if pair[0].last >= pair[1].first {
            return Err(StreamError::Unexpected(format!(
                "objects {} and {} overlap",
                pair[0].object_id, pair[1].object_id
            )));
        }
    }
    if let Some(object) = next.iter().find(|object| object.first > object.last) {
        return Err(StreamError::Unexpected(format!(
            "object {} has an empty span",
            object.object_id
        )));
    }

    *objects = next;
    Ok(())
}

#[cfg(test)]
mod tests {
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
        }
    }

    fn ids(objects: &[Object]) -> Vec<u64> {
        objects.iter().map(|object| object.object_id).collect()
    }

    #[test]
    fn added_objects_land_in_span_order() {
        let mut objects = vec![object(1, 0, 0), object(3, 2, 2)];
        let change = Change {
            added: vec![object(2, 1, 1)],
            removed: Vec::new(),
            ..Change::default()
        };

        apply(&mut objects, &change).unwrap();
        assert_eq!(ids(&objects), vec![1, 2, 3]);
    }

    #[test]
    fn a_merge_swaps_neighbours_for_one_object() {
        let mut objects = vec![object(1, 0, 0), object(2, 1, 1), object(3, 2, 2)];
        let change = Change {
            added: vec![object(4, 0, 1)],
            removed: vec![1, 2],
            ..Change::default()
        };

        apply(&mut objects, &change).unwrap();
        assert_eq!(ids(&objects), vec![4, 3]);
    }

    #[test]
    fn a_refused_change_leaves_the_objects_alone() {
        let mut objects = vec![object(1, 0, 0), object(2, 1, 1)];
        let before = objects.clone();

        let missing = Change {
            added: Vec::new(),
            removed: vec![9],
            ..Change::default()
        };
        assert!(apply(&mut objects, &missing).is_err());

        let overlapping = Change {
            added: vec![object(3, 1, 2)],
            removed: Vec::new(),
            ..Change::default()
        };
        assert!(apply(&mut objects, &overlapping).is_err());

        let twice = Change {
            added: vec![object(1, 5, 5)],
            removed: Vec::new(),
            ..Change::default()
        };
        assert!(apply(&mut objects, &twice).is_err());

        let empty = Change {
            added: vec![object(3, 4, 3)],
            removed: Vec::new(),
            ..Change::default()
        };
        assert!(apply(&mut objects, &empty).is_err());

        assert_eq!(objects, before);
    }
}
