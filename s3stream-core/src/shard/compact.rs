use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use s3stream_object::{
    DataBlockIndex, ObjectAttributes, ObjectPath, ObjectReader, ObjectStorage, ObjectWriter,
    WriteOptions, decode_data_block, gen_object_key,
};

use crate::api::{StreamError, Utilization};
use crate::shard::index::blocks_of;
use crate::shard::manifest::{Manifest, Object, Trim};
use crate::shard::shards::{NewObject, Shard, Shards};

const PREPARE_TTL_MS: u64 = 60 * 60 * 1000;

/// What of a stream compaction keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    /// Records older than `age_ms` and records beyond the newest `bytes`
    /// may be dropped. The stream's last block is kept whatever the limits
    /// say, so the stream always knows where it ends.
    Limits {
        age_ms: Option<u64>,
        bytes: Option<u64>,
    },
    /// The stream is deleted. Everything of it is dropped.
    Deleted,
}

impl Retention {
    pub const UNLIMITED: Self = Self::Limits {
        age_ms: None,
        bytes: None,
    };
}

/// The host's say on what compaction keeps.
#[async_trait]
pub trait RetentionPolicy: Send + Sync {
    async fn retention(&self, stream_id: u64) -> Result<Retention, StreamError>;
}

/// Keeps every stream forever.
pub struct Unlimited;

#[async_trait]
impl RetentionPolicy for Unlimited {
    async fn retention(&self, _stream_id: u64) -> Result<Retention, StreamError> {
        Ok(Retention::UNLIMITED)
    }
}

#[derive(Debug, Clone)]
pub struct CompactConfig {
    /// The fewest neighbouring objects worth merging.
    pub fan_in: usize,
    /// Neighbours are merged while the largest is at most this many times
    /// the smallest.
    pub ratio: u64,
    /// A merge never makes an object larger than this.
    pub max_object_size: u64,
    /// A merge never spans more time than this, so retention by age stays
    /// this precise.
    pub window_ms: i64,
    /// An object is rewritten once at least this share of its bytes, in
    /// percent, can be dropped.
    pub expired_percent: u64,
    /// The least time between two expire passes over a shard that changed.
    /// A pass reads the index block of each object of the shard and asks
    /// the policy once for each stream in them, so this bounds that cost
    /// for a shard that takes uploads all the time. Retention by bytes can
    /// run over by what is written in this time.
    pub expire_changed_interval_ms: i64,
    /// A shard that has not changed gets an expire pass again after this
    /// long. That pass is the one that notices a change of the policy
    /// there, such as a deleted stream.
    pub expire_unchanged_interval_ms: i64,
    /// While the node is under half utilized, one object a round is
    /// rewritten although less than `expired_percent` of it can be dropped:
    /// first one that holds records of a deleted stream, however few, and
    /// otherwise the one with the largest share that can be dropped, if
    /// that is at least this many percent.
    pub idle_percent: u64,
    pub object_block_size: usize,
    pub object_part_size: usize,
}

impl Default for CompactConfig {
    fn default() -> Self {
        Self {
            fan_in: 4,
            ratio: 4,
            max_object_size: 1024 * 1024 * 1024,
            window_ms: 24 * 60 * 60 * 1000,
            expired_percent: 50,
            expire_changed_interval_ms: 5 * 60 * 1000,
            expire_unchanged_interval_ms: 60 * 60 * 1000,
            idle_percent: 10,
            object_block_size: 1024 * 1024,
            object_part_size: 16 * 1024 * 1024,
        }
    }
}

fn age_limit(age_ms: u64) -> i64 {
    i64::try_from(age_ms).unwrap_or(i64::MAX)
}

/// Whether the object's newest record is older than the age limit. The
/// same test `Index::aged` makes with `now_ms - age_ms` as its time.
fn aged(object: &Object, now_ms: i64, age_ms: i64) -> bool {
    object.newest_ms < now_ms.saturating_sub(age_ms)
}

fn earliest(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The oldest run of neighbouring objects worth merging, as indexes into
/// `objects`, which are in span order.
pub fn plan(objects: &[Object], config: &CompactConfig) -> Option<Range<usize>> {
    let longest = config.fan_in.saturating_mul(4);
    for start in 0..objects.len() {
        let mut smallest = objects[start].size;
        let mut largest = objects[start].size;
        let mut total = objects[start].size;
        let mut oldest_ms = objects[start].oldest_ms;
        let mut newest_ms = objects[start].newest_ms;
        let mut end = start + 1;
        while end < objects.len() && end - start < longest {
            let next = &objects[end];
            let smallest_with = smallest.min(next.size);
            let largest_with = largest.max(next.size);
            let total_with = total.saturating_add(next.size);
            let oldest_with = oldest_ms.min(next.oldest_ms);
            let newest_with = newest_ms.max(next.newest_ms);
            let alike = largest_with <= smallest_with.saturating_mul(config.ratio);
            let fits = total_with <= config.max_object_size
                && newest_with.saturating_sub(oldest_with) <= config.window_ms;
            if !alike || !fits {
                break;
            }
            (smallest, largest, total) = (smallest_with, largest_with, total_with);
            (oldest_ms, newest_ms) = (oldest_with, newest_with);
            end += 1;
        }
        if end - start >= config.fan_in.max(2) {
            return Some(start..end);
        }
    }
    None
}

/// Rewrites a shard's objects: merges neighbours and drops what the policy
/// no longer keeps.
pub struct Compactor {
    storage: Arc<dyn ObjectStorage>,
    policy: Arc<dyn RetentionPolicy>,
    config: CompactConfig,
    expiries: Mutex<HashMap<u64, Expiry>>,
    utilization: AtomicU8,
}

/// The last expire pass over a shard, kept to tell when the next is due.
/// Nothing more can be dropped there until the shard changes, an age limit
/// comes due at `due_ms`, or the policy changes. The first two are known
/// here. The third is not, which is why an unchanged shard still gets a
/// pass `expire_unchanged_interval_ms` after `at_ms`.
///
/// A shard that changed gets its next pass `expire_changed_interval_ms` after
/// `at_ms`, not at once: a busy shard changes with every upload, and a
/// pass costs an index read for each object and a policy call for each
/// stream.
struct Expiry {
    epoch: u64,
    changes: u64,
    at_ms: i64,
    due_ms: Option<i64>,
    /// The objects the pass left alone although some of their bytes can be
    /// dropped.
    partly_expired: Vec<PartlyExpired>,
}

/// An object some of whose bytes can be dropped, but less than
/// `expired_percent` of them.
#[derive(Clone, Copy)]
struct PartlyExpired {
    object_id: u64,
    dropped: u64,
    total: u64,
    /// The bytes of `dropped` that belong to deleted streams.
    deleted: u64,
}

impl PartlyExpired {
    fn percent(&self) -> u64 {
        self.dropped.saturating_mul(100) / self.total.max(1)
    }
}

impl Expiry {
    fn due(&self, shard: &Shard, now_ms: i64, config: &CompactConfig) -> bool {
        let since_ms = now_ms.saturating_sub(self.at_ms);
        let interval_ms = if self.changes == shard.changes() {
            config.expire_unchanged_interval_ms
        } else {
            config.expire_changed_interval_ms
        };

        self.epoch != shard.epoch()
            || since_ms >= interval_ms
            || self.due_ms.is_some_and(|due_ms| now_ms >= due_ms)
    }
}

/// The blocks of one stream in one object that a rewrite keeps.
struct StreamBlocks {
    stream_id: u64,
    reader: Arc<ObjectReader>,
    blocks: Vec<DataBlockIndex>,
}

/// What a rewrite of some objects would keep, and how many bytes it drops.
struct Rewrite {
    blocks: Vec<StreamBlocks>,
    dropped: u64,
    total: u64,
    /// The bytes of `dropped` that belong to deleted streams.
    deleted: u64,
    /// For each stream that loses blocks, the offset its kept records start
    /// at here, or the end of what it loses when nothing of it is kept.
    expired: Vec<(u64, u64)>,
    /// Trims nothing reaches below once this is written.
    finished_trims: Vec<Trim>,
    /// When the first block that is kept now passes its age limit.
    due_ms: Option<i64>,
}

/// What a pass has worked out about a stream. It holds for the whole pass,
/// since a rewrite only drops what these already count as gone.
#[derive(Clone, Copy)]
struct Bounds {
    retention: Retention,
    /// The offset the limits keep the stream's records from. `None` when
    /// they keep all of them.
    kept_from: Option<u64>,
    end: Option<u64>,
}

impl Compactor {
    pub fn new(
        storage: Arc<dyn ObjectStorage>,
        policy: Arc<dyn RetentionPolicy>,
        config: CompactConfig,
    ) -> Self {
        Self {
            storage,
            policy,
            config,
            expiries: Mutex::new(HashMap::new()),
            utilization: AtomicU8::new(0),
        }
    }

    /// Tells the compactor how busy the node is. Until the host says, the
    /// node counts as idle.
    pub fn set_utilization(&self, utilization: Utilization) {
        self.utilization
            .store(utilization.percent(), Ordering::Relaxed);
    }

    pub fn utilization(&self) -> Utilization {
        Utilization::new(u64::from(self.utilization.load(Ordering::Relaxed)))
    }

    /// One round over every served shard: merges until no run is left worth
    /// merging, then rewrites what has mostly expired. While the node is
    /// under half utilized it then rewrites one object that has partly
    /// expired. Returns how many rewrites it made. A shard that fails is
    /// logged and skipped, so one shard cannot hold up the others.
    pub async fn run(&self, shards: &Shards, now_ms: i64) -> usize {
        let mut rewrites = 0;
        let served = shards.served();
        for shard in &served {
            match self.run_on(shard, now_ms).await {
                Ok(count) => rewrites += count,
                Err(error) => {
                    tracing::warn!(shard_id = shard.shard_id(), %error, "compaction failed");
                }
            }
        }

        let served_ids: HashSet<u64> = served.iter().map(|shard| shard.shard_id()).collect();
        self.expiries
            .lock()
            .expect("expiries poisoned")
            .retain(|shard_id, _| served_ids.contains(shard_id));

        if self.utilization() < Utilization::HALF {
            match self.expire_one(&served, now_ms).await {
                Ok(rewritten) => rewrites += usize::from(rewritten),
                Err(error) => tracing::warn!(%error, "compaction failed"),
            }
        }
        rewrites
    }

    async fn run_on(&self, shard: &Shard, now_ms: i64) -> Result<usize, StreamError> {
        let mut rewrites = 0;
        while self.compact(shard, now_ms).await? {
            rewrites += 1;
        }
        Ok(rewrites + self.expire(shard, now_ms).await?)
    }

    /// Merges the oldest run of neighbouring objects worth merging. Returns
    /// whether it merged anything.
    pub async fn compact(&self, shard: &Shard, now_ms: i64) -> Result<bool, StreamError> {
        let objects = shard.index().objects();
        let Some(run) = plan(&objects, &self.config) else {
            return Ok(false);
        };
        let inputs = &objects[run];
        let mut bounds = HashMap::new();
        let rewrite = self.select(shard, inputs, now_ms, &mut bounds).await?;
        self.rewrite(shard, inputs, rewrite).await?;
        Ok(true)
    }

    /// Rewrites each object that holds mostly records the policy no longer
    /// keeps, and tells the shard from where each stream's records are kept
    /// in the objects it leaves alone. Returns how many objects it rewrote
    /// or removed.
    pub async fn expire(&self, shard: &Shard, now_ms: i64) -> Result<usize, StreamError> {
        if !self.expiry_due(shard, now_ms) {
            return Ok(0);
        }

        let changes = shard.changes();
        let mut due_ms: Option<i64> = None;
        let mut rewritten = 0;
        let mut bounds = HashMap::new();
        let mut expired: HashMap<u64, u64> = HashMap::new();
        let mut partly_expired = Vec::new();
        for object in shard.index().objects().iter() {
            let inputs = std::slice::from_ref(object);
            let rewrite = self.select(shard, inputs, now_ms, &mut bounds).await?;
            due_ms = earliest(due_ms, rewrite.due_ms);
            if rewrite.dropped == 0 {
                continue;
            }

            let mostly = rewrite.dropped.saturating_mul(100)
                >= rewrite.total.saturating_mul(self.config.expired_percent);
            if mostly {
                self.rewrite(shard, inputs, rewrite).await?;
                rewritten += 1;
                continue;
            }
            for (stream_id, offset) in &rewrite.expired {
                let known = expired.entry(*stream_id).or_insert(*offset);
                *known = (*known).max(*offset);
            }
            partly_expired.push(PartlyExpired {
                object_id: object.object_id,
                dropped: rewrite.dropped,
                total: rewrite.total,
                deleted: rewrite.deleted,
            });
        }
        shard.set_expired(expired);

        // `changes` was read before the pass, so a rewrite above counts as
        // a change and the shard gets its next pass as a changed one.
        let expiry = Expiry {
            epoch: shard.epoch(),
            changes,
            at_ms: now_ms,
            due_ms,
            partly_expired,
        };
        self.expiries
            .lock()
            .expect("expiries poisoned")
            .insert(shard.shard_id(), expiry);
        Ok(rewritten)
    }

    fn expiry_due(&self, shard: &Shard, now_ms: i64) -> bool {
        let expiries = self.expiries.lock().expect("expiries poisoned");
        let last = expiries.get(&shard.shard_id());

        last.is_none_or(|last| last.due(shard, now_ms, &self.config))
    }

    /// Rewrites one object that has partly expired: the one with the most
    /// bytes of deleted streams, and when no object has any, the one with
    /// the largest share that can be dropped, from `idle_percent` up.
    /// Returns whether it rewrote one.
    async fn expire_one(&self, served: &[Arc<Shard>], now_ms: i64) -> Result<bool, StreamError> {
        let Some((shard_id, object_id)) = self.take_partly_expired() else {
            return Ok(false);
        };
        let Some(shard) = served.iter().find(|shard| shard.shard_id() == shard_id) else {
            return Ok(false);
        };
        let objects = shard.index().objects();
        let Some(object) = objects.iter().find(|object| object.object_id == object_id) else {
            return Ok(false);
        };

        let inputs = std::slice::from_ref(object);
        let rewrite = self
            .select(shard, inputs, now_ms, &mut HashMap::new())
            .await?;
        if rewrite.dropped == 0 {
            return Ok(false);
        }
        self.rewrite(shard, inputs, rewrite).await?;
        Ok(true)
    }

    fn take_partly_expired(&self) -> Option<(u64, u64)> {
        let mut expiries = self.expiries.lock().expect("expiries poisoned");
        let (shard_id, at) = expiries
            .iter()
            .flat_map(|(shard_id, expiry)| {
                let objects = expiry.partly_expired.iter().enumerate();
                objects.map(move |(at, object)| (*shard_id, at, object))
            })
            .filter(|(_, _, object)| {
                object.deleted > 0 || object.percent() >= self.config.idle_percent
            })
            .max_by_key(|(_, _, object)| (object.deleted, object.percent(), object.dropped))
            .map(|(shard_id, at, _)| (shard_id, at))?;

        let taken = expiries.get_mut(&shard_id)?.partly_expired.swap_remove(at);
        Some((shard_id, taken.object_id))
    }

    /// Decides, stream by stream, which blocks of the inputs are kept.
    async fn select(
        &self,
        shard: &Shard,
        inputs: &[Object],
        now_ms: i64,
        bounds: &mut HashMap<u64, Bounds>,
    ) -> Result<Rewrite, StreamError> {
        let mut readers = Vec::with_capacity(inputs.len());
        let mut streams = BTreeSet::new();
        for object in inputs {
            let reader = shard.index().reader(object).await?;
            let info = reader.basic_object_info().await?;
            streams.extend(info.index_block.entries().iter().map(|e| e.stream_id));
            readers.push(reader);
        }

        let mut rewrite = Rewrite {
            blocks: Vec::new(),
            dropped: 0,
            total: 0,
            deleted: 0,
            expired: Vec::new(),
            finished_trims: Vec::new(),
            due_ms: None,
        };
        for stream_id in streams {
            let Bounds {
                retention,
                kept_from,
                end,
            } = match bounds.get(&stream_id) {
                Some(known) => *known,
                None => {
                    let known = self.bounds(shard, stream_id, now_ms).await?;
                    bounds.insert(stream_id, known);
                    known
                }
            };
            let trimmed = shard.trimmed(stream_id);
            let floor = trimmed.max(kept_from);

            let mut oldest_here = None;
            let mut oldest_kept = None;
            for (object, reader) in inputs.iter().zip(&readers) {
                let info = reader.basic_object_info().await?;
                let blocks = blocks_of(&info.index_block, stream_id).to_vec();
                let (Some(first), Some(last)) = (blocks.first(), blocks.last().copied()) else {
                    continue;
                };
                oldest_here.get_or_insert(first.start_offset);
                let bytes: u64 = blocks.iter().map(|block| u64::from(block.size)).sum();
                rewrite.total += bytes;

                let blocks = match retention {
                    Retention::Deleted => Vec::new(),
                    Retention::Limits { age_ms, .. } => {
                        if let Some(age_ms) = age_ms.map(age_limit)
                            && !aged(object, now_ms, age_ms)
                        {
                            let at = object.newest_ms.saturating_add(age_ms).saturating_add(1);
                            rewrite.due_ms = earliest(rewrite.due_ms, Some(at));
                        }
                        let mut blocks: Vec<DataBlockIndex> = blocks
                            .into_iter()
                            .filter(|block| floor.is_none_or(|floor| block.end_offset() > floor))
                            .collect();
                        if blocks.is_empty() && end == Some(last.end_offset()) {
                            blocks.push(last);
                        }
                        blocks
                    }
                };

                let kept: u64 = blocks.iter().map(|block| u64::from(block.size)).sum();
                rewrite.dropped += bytes - kept;
                if retention == Retention::Deleted {
                    rewrite.deleted += bytes;
                }
                if kept < bytes && (retention == Retention::Deleted || kept_from.is_some()) {
                    let kept_from = blocks.first().map(|block| block.start_offset);
                    let offset = kept_from.unwrap_or(last.end_offset());
                    rewrite.expired.push((stream_id, offset));
                }
                if let Some(first) = blocks.first() {
                    oldest_kept.get_or_insert(first.start_offset);
                    rewrite.blocks.push(StreamBlocks {
                        stream_id,
                        reader: Arc::clone(reader),
                        blocks,
                    });
                }
            }

            let Some(trimmed) = trimmed else {
                continue;
            };
            let holds_start =
                oldest_here.is_some() && shard.index().start(stream_id).await? == oldest_here;
            if !holds_start {
                continue;
            }
            let newest = inputs.iter().map(|object| object.last).max().unwrap_or(0);
            let start = match oldest_kept {
                Some(start) => Some(start),
                None => shard.index().start_after(stream_id, newest).await?,
            };
            if start.is_none_or(|start| start >= trimmed) {
                rewrite.finished_trims.push(Trim {
                    stream_id,
                    offset: trimmed,
                });
            }
        }
        Ok(rewrite)
    }

    async fn bounds(
        &self,
        shard: &Shard,
        stream_id: u64,
        now_ms: i64,
    ) -> Result<Bounds, StreamError> {
        let index = shard.index();
        let retention = self.policy.retention(stream_id).await?;
        let kept_from = match retention {
            Retention::Limits { age_ms, bytes } => {
                let within_bytes = match bytes {
                    Some(bytes) => index.cutoff(stream_id, bytes).await?,
                    None => None,
                };
                let within_age = match age_ms.map(age_limit) {
                    Some(age_ms) => {
                        let before_ms = now_ms.saturating_sub(age_ms);
                        index.aged(stream_id, before_ms).await?
                    }
                    None => None,
                };
                within_bytes.max(within_age)
            }
            Retention::Deleted => None,
        };
        Ok(Bounds {
            retention,
            kept_from,
            end: index.end(stream_id).await?,
        })
    }

    /// Writes what is kept into one object and swaps it for the inputs. When
    /// nothing is kept the inputs are just removed.
    async fn rewrite(
        &self,
        shard: &Shard,
        inputs: &[Object],
        rewrite: Rewrite,
    ) -> Result<(), StreamError> {
        let replaced: Vec<u64> = inputs.iter().map(|object| object.object_id).collect();
        if rewrite.blocks.is_empty() {
            shard
                .replace(&replaced, None, rewrite.finished_trims)
                .await?;
            return Ok(());
        }

        let object_id = shard.manifest().prepare(1, PREPARE_TTL_MS).await?;
        let mut writer = ObjectWriter::open(
            object_id,
            &*self.storage,
            self.config.object_block_size,
            self.config.object_part_size,
            WriteOptions::default(),
        )
        .await?;
        for stream in &rewrite.blocks {
            for block in &stream.blocks {
                let data = stream.reader.read_block(block).await?;
                let records = decode_data_block(&data)?;
                writer.write(stream.stream_id, &records).await?;
            }
        }
        writer.close().await?;

        let kept = rewrite.blocks.iter().map(|stream| stream.stream_id);
        let written = NewObject {
            object_id,
            size: writer.size(),
            attributes: ObjectAttributes::new(writer.bucket_id()),
            oldest_ms: inputs.iter().map(|o| o.oldest_ms).min().unwrap_or(0),
            newest_ms: inputs.iter().map(|o| o.newest_ms).max().unwrap_or(0),
            lowest_stream: kept.clone().min().unwrap_or(0),
            highest_stream: kept.max().unwrap_or(0),
        };
        shard
            .replace(&replaced, Some(written), rewrite.finished_trims)
            .await?;
        Ok(())
    }
}

/// Deletes the files of objects no shard lists any more.
///
/// Takes up to `limit` objects dropped at or before `before_ms` and returns
/// how many it deleted. The host chooses the node that runs this and how
/// long a dropped object waits, so reads in flight can finish.
pub async fn sweep(
    manifest: &dyn Manifest,
    storage: &dyn ObjectStorage,
    before_ms: i64,
    limit: usize,
) -> Result<usize, StreamError> {
    let object_ids = manifest.removed(before_ms, limit).await?;
    if object_ids.is_empty() {
        return Ok(0);
    }
    let paths: Vec<ObjectPath> = object_ids
        .iter()
        .map(|object_id| ObjectPath {
            bucket_id: storage.bucket_id(),
            key: gen_object_key(0, *object_id),
        })
        .collect();
    storage.delete(&paths).await?;
    manifest.delete(&object_ids).await?;
    Ok(object_ids.len())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bytes::Bytes;
    use s3stream_codec::StreamRecordBatch;
    use s3stream_object::{MemoryObjectStorage, NOOP_OFFSET};

    use super::*;
    use crate::shard::index::Readers;
    use crate::shard::manifest::ShardEpoch;
    use crate::shard::memory::MemoryManifest;
    use crate::shard::shards::Shards;

    const SHARD: u64 = 1;
    const MINUTE: i64 = 60 * 1000;
    const HOUR: i64 = 60 * MINUTE;

    fn sized(object_id: u64, sequence: u64, size: u64, at_ms: i64) -> Object {
        Object {
            object_id,
            size,
            attributes: ObjectAttributes::default(),
            first: sequence,
            last: sequence,
            oldest_ms: at_ms,
            newest_ms: at_ms,
            lowest_stream: 0,
            highest_stream: u64::MAX,
        }
    }

    fn sizes(sizes: &[u64]) -> Vec<Object> {
        sizes
            .iter()
            .zip(0..)
            .map(|(size, at)| sized(at, at, *size, 0))
            .collect()
    }

    #[test]
    fn too_few_neighbours_are_left_alone() {
        let config = CompactConfig::default();
        assert_eq!(plan(&sizes(&[10, 10, 10]), &config), None);
        assert_eq!(plan(&[], &config), None);
    }

    #[test]
    fn the_oldest_run_of_alike_neighbours_is_merged() {
        let config = CompactConfig::default();
        assert_eq!(plan(&sizes(&[10, 12, 9, 11]), &config), Some(0..4));
        assert_eq!(
            plan(&sizes(&[1000, 10, 12, 9, 11, 10]), &config),
            Some(1..6)
        );
        assert_eq!(plan(&sizes(&[10, 10, 1000, 10, 10]), &config), None);
    }

    #[test]
    fn a_merge_stays_within_the_size_and_time_limits() {
        let config = CompactConfig {
            max_object_size: 35,
            ..CompactConfig::default()
        };
        assert_eq!(plan(&sizes(&[10, 10, 10, 10, 10]), &config), None);

        let config = CompactConfig {
            window_ms: HOUR,
            ..CompactConfig::default()
        };
        let mut objects = sizes(&[10, 10, 10, 10, 10, 10]);
        for (object, hours) in objects.iter_mut().zip([0, 0, 2, 2, 2, 2]) {
            object.oldest_ms = hours * HOUR;
            object.newest_ms = hours * HOUR;
        }
        assert_eq!(plan(&objects, &config), Some(2..6));
    }

    struct FixedPolicy(HashMap<u64, Retention>);

    #[async_trait]
    impl RetentionPolicy for FixedPolicy {
        async fn retention(&self, stream_id: u64) -> Result<Retention, StreamError> {
            Ok(*self.0.get(&stream_id).unwrap_or(&Retention::UNLIMITED))
        }
    }

    /// A policy that can be changed, and that counts how often it is asked.
    #[derive(Default)]
    struct Watched {
        retention: Mutex<HashMap<u64, Retention>>,
        asked: std::sync::atomic::AtomicUsize,
    }

    impl Watched {
        fn set(&self, stream_id: u64, retention: Retention) {
            self.retention.lock().unwrap().insert(stream_id, retention);
        }

        fn asked(&self) -> usize {
            self.asked.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl RetentionPolicy for Watched {
        async fn retention(&self, stream_id: u64) -> Result<Retention, StreamError> {
            self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let retention = self.retention.lock().unwrap();
            Ok(*retention.get(&stream_id).unwrap_or(&Retention::UNLIMITED))
        }
    }

    struct Fixture {
        manifest: Arc<MemoryManifest>,
        storage: Arc<MemoryObjectStorage>,
        shards: Shards,
        shard: Arc<Shard>,
        next_object_id: u64,
    }

    async fn fixture() -> Fixture {
        let manifest = Arc::new(MemoryManifest::new());
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let shared: Arc<dyn ObjectStorage> = storage.clone();
        let shards = Shards::new(manifest.clone(), Arc::new(Readers::new(shared, usize::MAX)));
        let shard = shards
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: manifest.assign(SHARD),
            }])
            .await
            .unwrap()
            .remove(0);
        Fixture {
            manifest,
            storage,
            shards,
            shard,
            next_object_id: 100,
        }
    }

    impl Fixture {
        /// Uploads an object holding `[start, end)` of each given stream,
        /// one record to an offset, written at `at_ms`.
        async fn upload(&mut self, streams: &[(u64, u64, u64)], at_ms: i64) -> u64 {
            let object_id = self.next_object_id;
            self.next_object_id += 1;
            let mut writer = ObjectWriter::open(
                object_id,
                self.storage.as_ref(),
                64,
                16 << 20,
                WriteOptions::default(),
            )
            .await
            .unwrap();
            for (stream_id, start, end) in streams {
                let records: Vec<StreamRecordBatch> = (*start..*end)
                    .map(|offset| {
                        StreamRecordBatch::new(
                            *stream_id,
                            SHARD,
                            offset,
                            1,
                            Bytes::from_static(&[7; 40]),
                        )
                    })
                    .collect();
                writer.write(*stream_id, &records).await.unwrap();
            }
            writer.close().await.unwrap();
            self.shard
                .upload(NewObject {
                    object_id,
                    size: writer.size(),
                    attributes: ObjectAttributes::default(),
                    oldest_ms: at_ms,
                    newest_ms: at_ms,
                    lowest_stream: streams.iter().map(|stream| stream.0).min().unwrap_or(0),
                    highest_stream: streams.iter().map(|stream| stream.0).max().unwrap_or(0),
                })
                .await
                .unwrap();
            object_id
        }

        fn compactor(&self, retention: &[(u64, Retention)]) -> Compactor {
            let storage: Arc<dyn ObjectStorage> = self.storage.clone();
            Compactor::new(
                storage,
                Arc::new(FixedPolicy(retention.iter().copied().collect())),
                CompactConfig::default(),
            )
        }

        fn watched(
            &self,
            expire_changed_interval_ms: i64,
            expire_unchanged_interval_ms: i64,
        ) -> (Compactor, Arc<Watched>) {
            let storage: Arc<dyn ObjectStorage> = self.storage.clone();
            let policy = Arc::new(Watched::default());
            let config = CompactConfig {
                expire_changed_interval_ms,
                expire_unchanged_interval_ms,
                ..CompactConfig::default()
            };
            (Compactor::new(storage, policy.clone(), config), policy)
        }

        fn ids(&self) -> Vec<u64> {
            self.shard
                .index()
                .objects()
                .iter()
                .map(|object| object.object_id)
                .collect()
        }

        /// The first and one past the last offset readable from `from`.
        async fn readable(&self, stream_id: u64, from: u64) -> Option<(u64, u64)> {
            let located = self
                .shard
                .index()
                .locate(stream_id, from, NOOP_OFFSET, usize::MAX)
                .await
                .unwrap();
            let mut records = Vec::new();
            for object in located {
                for block in &object.blocks {
                    let data = object.reader.read_block(block).await.unwrap();
                    records.extend(decode_data_block(&data).unwrap());
                }
            }
            for pair in records.windows(2) {
                assert_eq!(pair[0].last_offset(), pair[1].base_offset());
            }
            Some((
                records.first()?.base_offset(),
                records.last()?.last_offset(),
            ))
        }
    }

    #[tokio::test]
    async fn a_merge_keeps_every_record_in_one_object() {
        let mut f = fixture().await;
        let mut uploaded = Vec::new();
        for round in 0..4u64 {
            let streams = [(5, round * 3, round * 3 + 3), (9, round, round + 1)];
            uploaded.push(f.upload(&streams, 0).await);
        }

        let compactor = f.compactor(&[]);
        assert!(compactor.compact(&f.shard, 0).await.unwrap());
        assert!(!compactor.compact(&f.shard, 0).await.unwrap());

        let objects = f.shard.index().objects();
        assert_eq!(objects.len(), 1);
        assert_eq!((objects[0].first, objects[0].last), (0, 3));
        assert_eq!(f.readable(5, 0).await, Some((0, 12)));
        assert_eq!(f.readable(9, 0).await, Some((0, 4)));
        assert_eq!(
            f.manifest.load(&[SHARD]).await.unwrap().remove(0).objects,
            *objects
        );

        let mut dropped = f.manifest.removed(i64::MAX, 10).await.unwrap();
        dropped.sort_unstable();
        assert_eq!(dropped, uploaded);
    }

    #[tokio::test]
    async fn dropped_objects_are_deleted_once_swept() {
        let mut f = fixture().await;
        for round in 0..4u64 {
            f.upload(&[(5, round, round + 1)], 0).await;
        }
        f.compactor(&[]).compact(&f.shard, 0).await.unwrap();
        let kept = f.ids();

        assert_eq!(
            sweep(f.manifest.as_ref(), f.storage.as_ref(), 0, 10)
                .await
                .unwrap(),
            0
        );
        let deleted = sweep(f.manifest.as_ref(), f.storage.as_ref(), i64::MAX, 10)
            .await
            .unwrap();
        assert_eq!(deleted, 4);
        assert!(f.manifest.removed(i64::MAX, 10).await.unwrap().is_empty());
        assert_eq!(f.ids(), kept);
        assert_eq!(f.readable(5, 0).await, Some((0, 4)));
    }

    #[tokio::test]
    async fn aged_records_go_but_a_stream_keeps_its_last_block() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4), (9, 0, 4)], 0).await;
        f.upload(&[(9, 4, 8)], 10 * HOUR).await;
        let age = Retention::Limits {
            age_ms: Some(u64::try_from(HOUR).unwrap()),
            bytes: None,
        };
        let compactor = f.compactor(&[(5, age), (9, age)]);

        let rewritten = compactor.expire(&f.shard, 10 * HOUR).await.unwrap();
        assert_eq!(rewritten, 1);

        // Stream 5 ends in the aged object, so its last block stays and its
        // next offset is still 4. Stream 9 ends in the newer object, so the
        // aged object keeps nothing of it.
        assert_eq!(f.shard.index().end(5).await.unwrap(), Some(4));
        let start = f.shard.index().start(5).await.unwrap().unwrap();
        assert!(start > 0 && start < 4);
        assert_eq!(f.shard.index().start(9).await.unwrap(), Some(4));
        assert_eq!(f.readable(9, 4).await, Some((4, 8)));
    }

    #[tokio::test]
    async fn a_shard_that_did_not_change_gets_no_expire_pass_until_an_age_limit_is_due() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4)], 0).await;
        f.upload(&[(5, 4, 8)], 5 * HOUR).await;
        let (compactor, policy) = f.watched(i64::MAX, i64::MAX);
        policy.set(
            5,
            Retention::Limits {
                age_ms: Some(u64::try_from(10 * HOUR).unwrap()),
                bytes: None,
            },
        );

        assert_eq!(compactor.expire(&f.shard, HOUR).await.unwrap(), 0);
        let asked = policy.asked();
        assert!(asked > 0);

        assert_eq!(compactor.expire(&f.shard, 10 * HOUR).await.unwrap(), 0);
        assert_eq!(policy.asked(), asked);

        assert_eq!(compactor.expire(&f.shard, 10 * HOUR + 1).await.unwrap(), 1);
        assert_eq!(f.shard.index().start(5).await.unwrap(), Some(4));
    }

    #[tokio::test]
    async fn a_shard_that_changed_gets_its_next_expire_pass_after_the_interval() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4)], 0).await;
        let (compactor, policy) = f.watched(MINUTE, i64::MAX);
        compactor.expire(&f.shard, 0).await.unwrap();
        let asked = policy.asked();

        f.upload(&[(5, 4, 8)], 0).await;
        compactor.expire(&f.shard, MINUTE - 1).await.unwrap();
        assert_eq!(policy.asked(), asked);

        compactor.expire(&f.shard, MINUTE).await.unwrap();
        let after_upload = policy.asked();
        assert!(after_upload > asked);

        f.shard.trim(5, 4).await.unwrap();
        assert_eq!(compactor.expire(&f.shard, MINUTE + 1).await.unwrap(), 0);
        assert_eq!(policy.asked(), after_upload);

        assert_eq!(compactor.expire(&f.shard, 2 * MINUTE).await.unwrap(), 1);
        assert_eq!(f.shard.index().start(5).await.unwrap(), Some(4));
    }

    #[tokio::test]
    async fn a_change_of_the_policy_is_noticed_at_the_next_expire_pass_over_an_unchanged_shard() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4)], 0).await;
        let (compactor, policy) = f.watched(i64::MAX, HOUR);
        assert_eq!(compactor.expire(&f.shard, 0).await.unwrap(), 0);

        policy.set(5, Retention::Deleted);

        assert_eq!(compactor.expire(&f.shard, HOUR - 1).await.unwrap(), 0);
        assert_eq!(f.ids().len(), 1);

        assert_eq!(compactor.expire(&f.shard, HOUR).await.unwrap(), 1);
        assert!(f.ids().is_empty());
    }

    #[tokio::test]
    async fn a_deleted_stream_is_dropped_whole() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4)], 0).await;
        f.upload(&[(5, 4, 8), (9, 0, 1)], 0).await;
        let compactor = f.compactor(&[(5, Retention::Deleted)]);

        assert_eq!(compactor.expire(&f.shard, 0).await.unwrap(), 2);
        assert_eq!(f.shard.index().end(5).await.unwrap(), None);
        assert_eq!(f.readable(9, 0).await, Some((0, 1)));
        assert_eq!(f.ids().len(), 1);
    }

    #[tokio::test]
    async fn trimmed_blocks_go_and_the_trim_goes_with_them() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 8), (9, 0, 1)], 0).await;
        f.upload(&[(5, 8, 10)], 0).await;
        f.shard.trim(5, 8).await.unwrap();
        assert_eq!(f.shard.index().start(5).await.unwrap(), Some(0));

        let compactor = f.compactor(&[]);
        assert_eq!(compactor.expire(&f.shard, 0).await.unwrap(), 1);
        assert_eq!(f.shard.index().start(5).await.unwrap(), Some(8));
        assert_eq!(f.readable(5, 8).await, Some((8, 10)));
        assert_eq!(f.readable(9, 0).await, Some((0, 1)));
        assert_eq!(f.shard.trimmed(5), None);
        assert!(
            f.manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .trims
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_stream_trimmed_to_its_end_still_knows_where_it_ends() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 8)], 0).await;
        f.shard.trim(5, 8).await.unwrap();

        f.compactor(&[]).expire(&f.shard, 0).await.unwrap();
        assert_eq!(f.shard.index().end(5).await.unwrap(), Some(8));
        assert_eq!(f.shard.trimmed(5), Some(8));
    }

    #[tokio::test]
    async fn a_byte_limit_keeps_only_the_newest_blocks() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 20)], 0).await;
        f.upload(&[(5, 20, 22)], 0).await;
        let newest = f.shard.index().objects()[1].size;
        let limits = Retention::Limits {
            age_ms: None,
            bytes: Some(newest / 2),
        };

        let compactor = f.compactor(&[(5, limits)]);
        assert_eq!(compactor.expire(&f.shard, 0).await.unwrap(), 1);
        let start = f.shard.index().start(5).await.unwrap().unwrap();
        assert!(start >= 20, "start {start}");
        assert_eq!(f.shard.index().end(5).await.unwrap(), Some(22));
        assert_eq!(f.ids().len(), 1);
    }

    #[tokio::test]
    async fn an_object_with_little_to_drop_is_left_alone() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 1), (9, 0, 20)], 0).await;
        let before = f.ids();
        let compactor = f.compactor(&[(5, Retention::Deleted)]);

        assert_eq!(compactor.expire(&f.shard, 0).await.unwrap(), 0);
        assert_eq!(f.ids(), before);
    }

    const AGED: Retention = Retention::Limits {
        age_ms: Some(500),
        bytes: None,
    };

    #[tokio::test]
    async fn expired_records_are_gone_for_a_reader_before_their_object_is_rewritten() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4), (9, 0, 20)], 0).await;
        f.upload(&[(5, 4, 8)], 1_000).await;
        let before = f.ids();
        let compactor = f.compactor(&[(5, AGED)]);

        assert_eq!(compactor.expire(&f.shard, 1_000).await.unwrap(), 0);

        assert_eq!(f.ids(), before);
        assert_eq!(f.shard.expired(5), Some(4));
        assert_eq!(f.shard.expired(9), None);
    }

    #[tokio::test]
    async fn a_stream_that_aged_whole_keeps_its_last_block_for_a_reader() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 8), (9, 0, 20)], 0).await;
        let compactor = f.compactor(&[(5, AGED)]);

        assert_eq!(compactor.expire(&f.shard, 1_000).await.unwrap(), 0);
        let kept_from = f.shard.expired(5).unwrap();
        assert!((1..8).contains(&kept_from), "{kept_from}");

        assert_eq!(compactor.run(&f.shards, 1_000).await, 1);
        assert_eq!(f.readable(5, kept_from).await, Some((kept_from, 8)));
        assert_eq!(f.shard.index().start(5).await.unwrap(), Some(kept_from));
    }

    #[tokio::test]
    async fn an_idle_node_rewrites_one_partly_expired_object_a_round_and_deleted_streams_first() {
        let mut f = fixture().await;
        let aged = f.upload(&[(5, 0, 4), (9, 0, 20)], 0).await;
        let deleted = f.upload(&[(5, 4, 8), (7, 0, 1), (9, 20, 60)], 1_000).await;
        let compactor = f.compactor(&[(5, AGED), (7, Retention::Deleted)]);

        assert_eq!(compactor.run(&f.shards, 1_000).await, 1);
        assert!(f.ids().contains(&aged));
        assert!(!f.ids().contains(&deleted));

        assert_eq!(compactor.run(&f.shards, 1_000).await, 1);
        assert!(!f.ids().contains(&aged));

        assert_eq!(compactor.run(&f.shards, 1_000).await, 0);
        assert_eq!(f.readable(5, 4).await, Some((4, 8)));
        assert_eq!(f.readable(9, 0).await, Some((0, 60)));
        assert_eq!(f.shard.index().end(7).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_node_at_half_its_utilization_leaves_partly_expired_objects_alone() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 4), (9, 0, 20)], 0).await;
        f.upload(&[(5, 4, 8)], 1_000).await;
        let before = f.ids();
        let compactor = f.compactor(&[(5, AGED)]);

        compactor.set_utilization(Utilization::HALF);
        assert_eq!(compactor.run(&f.shards, 1_000).await, 0);
        assert_eq!(f.ids(), before);
        assert_eq!(f.shard.expired(5), Some(4));

        compactor.set_utilization(Utilization::new(49));
        assert_eq!(compactor.run(&f.shards, 1_000).await, 1);
        assert_eq!(f.shard.index().start(5).await.unwrap(), Some(4));
    }

    #[tokio::test]
    async fn an_idle_node_leaves_an_object_with_less_than_the_idle_percent_to_drop() {
        let mut f = fixture().await;
        f.upload(&[(5, 0, 1), (9, 0, 20)], 0).await;
        f.upload(&[(5, 1, 2)], 1_000).await;
        let before = f.ids();
        let compactor = f.compactor(&[(5, AGED)]);

        assert_eq!(compactor.run(&f.shards, 1_000).await, 0);
        assert_eq!(f.ids(), before);
        assert_eq!(f.shard.expired(5), Some(1));
    }

    #[tokio::test]
    async fn a_released_shard_takes_no_rewrite() {
        let mut f = fixture().await;
        for round in 0..4u64 {
            f.upload(&[(5, round, round + 1)], 0).await;
        }
        let before = f.ids();
        f.shards.release(SHARD).unwrap();

        let refused = f.compactor(&[]).compact(&f.shard, 0).await;
        assert!(matches!(refused, Err(StreamError::NotServed { .. })));
        assert_eq!(f.ids(), before);
    }
}
