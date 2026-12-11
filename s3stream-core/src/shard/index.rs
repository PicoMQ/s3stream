use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use lru::LruCache;
use s3stream_object::{DataBlockIndex, IndexBlock, ObjectReader, ObjectStorage, S3ObjectMetadata};

use crate::api::{Budget, StreamError};
use crate::shard::manifest::{Change, Object, apply};

/// Readers of objects, each holding its object's index block once read.
///
/// Index blocks are kept up to a byte budget, least recently used first out.
/// A reader that fell out is read again on its next use. Shared by every
/// shard of an engine.
pub struct Readers {
    storage: Arc<dyn ObjectStorage>,
    limit: usize,
    cache: Mutex<Cache>,
}

struct Cache {
    readers: LruCache<u64, Entry>,
    bytes: usize,
}

struct Entry {
    reader: Arc<ObjectReader>,
    bytes: usize,
}

impl Readers {
    /// The bytes of index blocks held, against the cache's size.
    pub fn budget(&self) -> Budget {
        Budget {
            used: self.cache.lock().expect("readers poisoned").bytes as u64,
            limit: self.limit as u64,
        }
    }

    pub fn new(storage: Arc<dyn ObjectStorage>, limit: usize) -> Self {
        Self {
            storage,
            limit,
            cache: Mutex::new(Cache {
                readers: LruCache::unbounded(),
                bytes: 0,
            }),
        }
    }

    /// The object's reader with its index block read.
    pub async fn open(&self, object: &Object) -> Result<Arc<ObjectReader>, StreamError> {
        let reader = self.reader(object);
        reader.basic_object_info().await?;
        self.account(object.object_id, &reader);
        Ok(reader)
    }

    pub fn remove(&self, object_id: u64) {
        let mut cache = self.cache.lock().expect("readers poisoned");
        if let Some(entry) = cache.readers.pop(&object_id) {
            cache.bytes -= entry.bytes;
        }
    }

    pub fn bytes(&self) -> usize {
        self.cache.lock().expect("readers poisoned").bytes
    }

    fn reader(&self, object: &Object) -> Arc<ObjectReader> {
        let mut cache = self.cache.lock().expect("readers poisoned");
        if let Some(entry) = cache.readers.get(&object.object_id) {
            return entry.reader.clone();
        }

        let metadata = S3ObjectMetadata {
            object_id: object.object_id,
            object_size: object.size,
            attributes: object.attributes,
        };
        let reader = Arc::new(ObjectReader::new(metadata, self.storage.clone()));
        cache.readers.put(
            object.object_id,
            Entry {
                reader: reader.clone(),
                bytes: 0,
            },
        );
        reader
    }

    fn account(&self, object_id: u64, reader: &Arc<ObjectReader>) {
        let mut cache = self.cache.lock().expect("readers poisoned");
        let Some(entry) = cache.readers.peek_mut(&object_id) else {
            return;
        };
        if !Arc::ptr_eq(&entry.reader, reader) || entry.bytes != 0 {
            return;
        }

        entry.bytes = reader.cached_index_bytes();
        cache.bytes += entry.bytes;
        while cache.bytes > self.limit && cache.readers.len() > 1 {
            let Some((_, evicted)) = cache.readers.pop_lru() else {
                break;
            };
            cache.bytes -= evicted.bytes;
        }
    }
}

/// A stream's share of one object, or of all the shard's objects: the
/// offsets held, their bytes, and when the newest record of the objects
/// that hold them was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub start_offset: u64,
    pub end_offset: u64,
    pub bytes: u64,
    pub newest_ms: i64,
}

/// Blocks of one object that hold part of a requested range.
pub struct ObjectBlocks {
    pub reader: Arc<ObjectReader>,
    pub blocks: Vec<DataBlockIndex>,
}

/// Where the streams of one shard are, read from the shard's objects.
///
/// A stream's offsets rise with the objects' spans, so the newest object that
/// holds a stream holds its end, and a range is found by walking back from
/// the newest object to the one that covers its start.
pub struct Index {
    readers: Arc<Readers>,
    objects: Mutex<Arc<Vec<Object>>>,
    /// How many changes removed objects. Only those can move where a
    /// stream starts: an upload adds newer records.
    removals: AtomicU64,
}

impl Index {
    pub fn new(readers: Arc<Readers>, objects: Vec<Object>) -> Result<Self, StreamError> {
        let mut sorted = Vec::new();
        apply(
            &mut sorted,
            &Change {
                added: objects,
                removed: Vec::new(),
                ..Change::default()
            },
        )?;

        Ok(Self {
            readers,
            objects: Mutex::new(Arc::new(sorted)),
            removals: AtomicU64::new(0),
        })
    }

    pub fn objects(&self) -> Arc<Vec<Object>> {
        self.objects.lock().expect("index poisoned").clone()
    }

    pub fn removals(&self) -> u64 {
        self.removals.load(Ordering::Acquire)
    }

    /// The sequence number the shard's next upload takes.
    pub fn next(&self) -> u64 {
        self.objects().last().map_or(0, |object| object.last + 1)
    }

    pub fn apply(&self, change: &Change) -> Result<(), StreamError> {
        let mut objects = self.objects.lock().expect("index poisoned");
        let mut next = objects.as_ref().clone();
        apply(&mut next, change)?;
        *objects = Arc::new(next);
        if !change.removed.is_empty() {
            self.removals.fetch_add(1, Ordering::AcqRel);
        }
        drop(objects);

        for object_id in &change.removed {
            self.readers.remove(*object_id);
        }
        Ok(())
    }

    /// The object's reader with its index block read.
    pub async fn reader(&self, object: &Object) -> Result<Arc<ObjectReader>, StreamError> {
        self.readers.open(object).await
    }

    /// The offset after the stream's last record, if the shard holds any.
    pub async fn end(&self, stream_id: u64) -> Result<Option<u64>, StreamError> {
        for object in self
            .objects()
            .iter()
            .rev()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            if let Some((_, end)) = extent(index_of(&reader).await?, stream_id) {
                return Ok(Some(end));
            }
        }
        Ok(None)
    }

    /// The offset of the stream's first record, if the shard holds any.
    pub async fn start(&self, stream_id: u64) -> Result<Option<u64>, StreamError> {
        for object in self
            .objects()
            .iter()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            if let Some((start, _)) = extent(index_of(&reader).await?, stream_id) {
                return Ok(Some(start));
            }
        }
        Ok(None)
    }

    /// The stream's share of each object that holds some of it, oldest
    /// first.
    pub async fn extents(&self, stream_id: u64) -> Result<Vec<Extent>, StreamError> {
        let mut extents = Vec::new();
        for object in self
            .objects()
            .iter()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            let mut blocks = blocks_of(index_of(&reader).await?, stream_id)
                .iter()
                .peekable();
            let Some(first) = blocks.peek() else {
                continue;
            };
            let mut extent = Extent {
                start_offset: first.start_offset,
                end_offset: first.start_offset,
                bytes: 0,
                newest_ms: object.newest_ms,
            };
            for block in blocks {
                extent.end_offset = block.end_offset();
                extent.bytes += u64::from(block.size);
            }
            extents.push(extent);
        }
        Ok(extents)
    }

    /// Every stream the shard's objects hold, with its share of them all.
    /// One pass over the objects' indexes, whatever the number of streams.
    pub async fn streams(&self) -> Result<HashMap<u64, Extent>, StreamError> {
        let mut streams: HashMap<u64, Extent> = HashMap::new();
        for object in self.objects().iter() {
            let reader = self.readers.open(object).await?;
            for block in index_of(&reader).await?.entries() {
                let extent = streams.entry(block.stream_id).or_insert(Extent {
                    start_offset: block.start_offset,
                    end_offset: block.end_offset(),
                    bytes: 0,
                    newest_ms: object.newest_ms,
                });
                extent.start_offset = extent.start_offset.min(block.start_offset);
                extent.end_offset = extent.end_offset.max(block.end_offset());
                extent.bytes += u64::from(block.size);
                extent.newest_ms = extent.newest_ms.max(object.newest_ms);
            }
        }
        Ok(streams)
    }

    /// The bytes the stream takes up in the shard's objects.
    pub async fn size(&self, stream_id: u64) -> Result<u64, StreamError> {
        let mut bytes = 0u64;
        for object in self
            .objects()
            .iter()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            let blocks = blocks_of(index_of(&reader).await?, stream_id);
            bytes += blocks
                .iter()
                .map(|block| u64::from(block.size))
                .sum::<u64>();
        }
        Ok(bytes)
    }

    /// The offset of the stream's first record in the objects that come
    /// after `sequence`, if they hold any.
    pub async fn start_after(
        &self,
        stream_id: u64,
        sequence: u64,
    ) -> Result<Option<u64>, StreamError> {
        let objects = self.objects();
        let later = objects.iter().filter(|object| object.first > sequence);
        for object in later.filter(|object| object.holds(stream_id)) {
            let reader = self.readers.open(object).await?;
            if let Some((start, _)) = extent(index_of(&reader).await?, stream_id) {
                return Ok(Some(start));
            }
        }
        Ok(None)
    }

    /// The offset after the stream's last record in the objects last
    /// written before `before_ms`, counted from the stream's oldest object
    /// up to the first that was written later. `None` when the oldest was.
    pub async fn aged(&self, stream_id: u64, before_ms: i64) -> Result<Option<u64>, StreamError> {
        let mut aged = None;
        for object in self
            .objects()
            .iter()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            let Some((_, end)) = extent(index_of(&reader).await?, stream_id) else {
                continue;
            };
            if object.newest_ms >= before_ms {
                break;
            }
            aged = Some(end);
        }
        Ok(aged)
    }

    /// The offset from which the stream's newest blocks add up to at least
    /// `bytes`. Everything below it is beyond that budget. `None` while the
    /// stream holds less than `bytes`.
    pub async fn cutoff(&self, stream_id: u64, bytes: u64) -> Result<Option<u64>, StreamError> {
        let mut total = 0u64;
        for object in self
            .objects()
            .iter()
            .rev()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            let blocks = blocks_of(index_of(&reader).await?, stream_id);
            for block in blocks.iter().rev() {
                total = total.saturating_add(u64::from(block.size));
                if total >= bytes {
                    return Ok(Some(block.start_offset));
                }
            }
        }
        Ok(None)
    }

    /// The blocks that hold `[start_offset, end_offset)` of the stream, in
    /// offset order, stopping near `max_bytes`. Empty when no object holds
    /// `start_offset`.
    pub async fn locate(
        &self,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<Vec<ObjectBlocks>, StreamError> {
        let objects = self.objects();
        let mut holders = Vec::new();
        let mut covered = false;
        for object in objects
            .iter()
            .rev()
            .filter(|object| object.holds(stream_id))
        {
            let reader = self.readers.open(object).await?;
            let Some((start, end)) = extent(index_of(&reader).await?, stream_id) else {
                continue;
            };
            if end <= start_offset {
                break;
            }
            holders.push(reader);
            if start <= start_offset {
                covered = true;
                break;
            }
        }
        if !covered {
            return Ok(Vec::new());
        }

        let mut located = Vec::new();
        let mut next_offset = start_offset;
        let mut budget = max_bytes;
        for reader in holders.into_iter().rev() {
            let found = index_of(&reader)
                .await?
                .find(stream_id, next_offset, end_offset, budget);
            if found.blocks.is_empty() {
                break;
            }
            next_offset = found.next_start_offset;
            budget = found.next_max_bytes;
            located.push(ObjectBlocks {
                reader,
                blocks: found.blocks,
            });
            if found.fulfilled {
                break;
            }
        }
        Ok(located)
    }
}

async fn index_of(reader: &ObjectReader) -> Result<&IndexBlock, StreamError> {
    Ok(&reader.basic_object_info().await?.index_block)
}

/// The stream's blocks in an index block, in offset order. Entries are
/// sorted by stream, so they are found by two binary searches.
pub(crate) fn blocks_of(index: &IndexBlock, stream_id: u64) -> &[DataBlockIndex] {
    let entries = index.entries();
    let from = entries.partition_point(|entry| entry.stream_id < stream_id);
    let to = entries.partition_point(|entry| entry.stream_id <= stream_id);
    &entries[from..to]
}

/// The first and one past the last offset of a stream in an index block.
fn extent(index: &IndexBlock, stream_id: u64) -> Option<(u64, u64)> {
    let blocks = blocks_of(index, stream_id);
    Some((blocks.first()?.start_offset, blocks.last()?.end_offset()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;
    use proptest::prelude::*;
    use s3stream_codec::StreamRecordBatch;
    use s3stream_object::{
        MemoryObjectStorage, NOOP_OFFSET, ObjectAttributes, ObjectWriter, WriteOptions,
    };

    use super::*;

    const BLOCK: usize = 64;
    const PART: usize = 16 * 1024 * 1024;

    type Records = BTreeMap<u64, Vec<StreamRecordBatch>>;

    fn record(stream_id: u64, base_offset: u64, count: u32) -> StreamRecordBatch {
        let count = i32::try_from(count).unwrap();
        StreamRecordBatch::new(
            stream_id,
            0,
            base_offset,
            count,
            Bytes::from_static(&[7; 40]),
        )
    }

    async fn write(
        storage: &Arc<MemoryObjectStorage>,
        object_id: u64,
        first: u64,
        last: u64,
        records: &Records,
    ) -> Object {
        let mut writer = ObjectWriter::open(
            object_id,
            storage.as_ref(),
            BLOCK,
            PART,
            WriteOptions::default(),
        )
        .await
        .unwrap();
        for (stream_id, records) in records {
            writer.write(*stream_id, records).await.unwrap();
        }
        writer.close().await.unwrap();

        Object {
            object_id,
            size: writer.size(),
            attributes: ObjectAttributes::new(writer.bucket_id()),
            first,
            last,
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream: records.keys().next().copied().unwrap_or(0),
            highest_stream: records.keys().next_back().copied().unwrap_or(0),
        }
    }

    fn index(storage: &Arc<MemoryObjectStorage>, budget: usize, objects: Vec<Object>) -> Index {
        let storage: Arc<dyn ObjectStorage> = storage.clone();
        Index::new(Arc::new(Readers::new(storage, budget)), objects).unwrap()
    }

    fn records(streams: &[(u64, u64, u32)]) -> Records {
        let mut records = Records::new();
        for (stream_id, base_offset, count) in streams {
            records
                .entry(*stream_id)
                .or_default()
                .push(record(*stream_id, *base_offset, *count));
        }
        records
    }

    fn span(located: &[ObjectBlocks]) -> Vec<(u64, u64)> {
        located
            .iter()
            .flat_map(|located| &located.blocks)
            .map(|block| (block.start_offset, block.end_offset()))
            .collect()
    }

    #[tokio::test]
    async fn a_stream_outside_an_objects_range_is_looked_up_without_reading_it() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let unwritten = |object_id: u64, lowest_stream: u64, highest_stream: u64| Object {
            object_id,
            size: 1,
            attributes: ObjectAttributes::new(0),
            first: object_id,
            last: object_id,
            oldest_ms: 0,
            newest_ms: 0,
            lowest_stream,
            highest_stream,
        };
        let objects = vec![unwritten(1, 3, 5), unwritten(2, 5, 8)];
        let index = index(&storage, usize::MAX, objects);

        assert_eq!(index.end(9).await.unwrap(), None);
        assert_eq!(index.start(9).await.unwrap(), None);
        assert_eq!(index.start_after(9, 0).await.unwrap(), None);
        assert!(index.extents(9).await.unwrap().is_empty());
        assert_eq!(index.size(9).await.unwrap(), 0);
        assert_eq!(index.cutoff(9, 1).await.unwrap(), None);
        assert!(index.locate(9, 0, 1, usize::MAX).await.unwrap().is_empty());
        assert!(index.end(4).await.is_err(), "an object in range is read");
    }

    #[tokio::test]
    async fn a_stream_ends_where_its_newest_object_ends() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let old = write(&storage, 1, 0, 0, &records(&[(5, 0, 10), (9, 0, 3)])).await;
        let new = write(&storage, 2, 1, 1, &records(&[(5, 10, 15)])).await;
        let index = index(&storage, usize::MAX, vec![new, old]);

        assert_eq!(index.end(5).await.unwrap(), Some(25));
        assert_eq!(index.end(9).await.unwrap(), Some(3));
        assert_eq!(index.end(7).await.unwrap(), None);
        assert_eq!(index.start(5).await.unwrap(), Some(0));
        assert_eq!(index.start(7).await.unwrap(), None);
        assert_eq!(index.next(), 2);

        let extents = index.extents(5).await.unwrap();
        let spans: Vec<(u64, u64)> = extents
            .iter()
            .map(|extent| (extent.start_offset, extent.end_offset))
            .collect();
        assert_eq!(spans, vec![(0, 10), (10, 25)]);
        assert_eq!(
            extents.iter().map(|extent| extent.bytes).sum::<u64>(),
            index.size(5).await.unwrap()
        );
        assert!(index.extents(7).await.unwrap().is_empty());

        assert_eq!(index.size(7).await.unwrap(), 0);
        let small = index.size(9).await.unwrap();
        let large = index.size(5).await.unwrap();
        assert!(small > 0 && large > small);

        let streams = index.streams().await.unwrap();
        assert_eq!(streams.len(), 2);
        let whole = streams[&5];
        assert_eq!((whole.start_offset, whole.end_offset), (0, 25));
        assert_eq!((whole.bytes, streams[&9].bytes), (large, small));
        assert_eq!(streams[&9].end_offset, 3);
    }

    #[tokio::test]
    async fn a_range_is_read_across_the_objects_that_hold_it() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let old = write(&storage, 1, 0, 0, &records(&[(5, 0, 10)])).await;
        let middle = write(&storage, 2, 1, 1, &records(&[(9, 0, 4)])).await;
        let new = write(&storage, 3, 2, 2, &records(&[(5, 10, 15)])).await;
        let index = index(&storage, usize::MAX, vec![old, middle, new]);

        let located = index.locate(5, 4, NOOP_OFFSET, usize::MAX).await.unwrap();
        assert_eq!(span(&located), vec![(0, 10), (10, 25)]);
        assert_eq!(located[0].reader.metadata().object_id, 1);
        assert_eq!(located[1].reader.metadata().object_id, 3);

        let tail = index.locate(5, 12, NOOP_OFFSET, usize::MAX).await.unwrap();
        assert_eq!(span(&tail), vec![(10, 25)]);

        let bounded = index.locate(5, 0, 10, usize::MAX).await.unwrap();
        assert_eq!(span(&bounded), vec![(0, 10)]);
    }

    #[tokio::test]
    async fn offsets_no_object_holds_are_not_located() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let only = write(&storage, 1, 0, 0, &records(&[(5, 10, 15)])).await;
        let index = index(&storage, usize::MAX, vec![only]);

        assert!(
            index
                .locate(5, 0, NOOP_OFFSET, usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            index
                .locate(5, 25, NOOP_OFFSET, usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            index
                .locate(6, 0, NOOP_OFFSET, usize::MAX)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_merge_keeps_every_answer() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let old = write(&storage, 1, 0, 0, &records(&[(5, 0, 10), (9, 0, 3)])).await;
        let new = write(&storage, 2, 1, 1, &records(&[(5, 10, 15)])).await;
        let index = index(&storage, usize::MAX, vec![old, new]);
        assert_eq!(index.end(5).await.unwrap(), Some(25));

        let merged = write(
            &storage,
            3,
            0,
            1,
            &records(&[(5, 0, 10), (5, 10, 15), (9, 0, 3)]),
        )
        .await;
        index
            .apply(&Change {
                added: vec![merged],
                removed: vec![1, 2],
                ..Change::default()
            })
            .unwrap();

        assert_eq!(index.objects().len(), 1);
        assert_eq!(index.end(5).await.unwrap(), Some(25));
        assert_eq!(index.end(9).await.unwrap(), Some(3));
        let located = index.locate(5, 4, NOOP_OFFSET, usize::MAX).await.unwrap();
        let blocks = span(&located);
        assert_eq!((blocks[0].0, blocks.last().unwrap().1), (0, 25));
        assert_eq!(located.len(), 1);
        assert_eq!(located[0].reader.metadata().object_id, 3);
        assert_eq!(index.next(), 2);
    }

    #[tokio::test]
    async fn index_blocks_stay_within_the_budget() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let mut objects = Vec::new();
        for sequence in 0..8u64 {
            let streams = records(&[(sequence, 0, 2), (100, sequence * 2, 2)]);
            objects.push(write(&storage, sequence, sequence, sequence, &streams).await);
        }
        let one = 2 * s3stream_object::BLOCK_INDEX_SIZE;
        let budget = 3 * one;
        let shared: Arc<dyn ObjectStorage> = storage.clone();
        let readers = Arc::new(Readers::new(shared, budget));
        let index = Index::new(readers.clone(), objects).unwrap();

        for stream_id in 0..8u64 {
            assert_eq!(index.end(stream_id).await.unwrap(), Some(2));
            assert!(readers.bytes() <= budget);
        }
        assert_eq!(index.end(100).await.unwrap(), Some(16));
        let located = index.locate(100, 0, NOOP_OFFSET, usize::MAX).await.unwrap();
        assert_eq!(span(&located).len(), 8);
        assert!(readers.bytes() <= budget);
    }

    #[derive(Debug, Clone)]
    enum Step {
        Upload(Vec<(u64, u32)>),
        Merge(usize),
    }

    fn steps() -> impl Strategy<Value = Vec<Step>> {
        let upload = prop::collection::vec((0..6u64, 1..5u32), 1..5).prop_map(Step::Upload);
        let merge = (0..8usize).prop_map(Step::Merge);
        prop::collection::vec(prop_oneof![3 => upload, 1 => merge], 1..24)
    }

    async fn replay(steps: Vec<Step>, probes: Vec<(u64, u64)>) {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let index = index(&storage, 4 * s3stream_object::BLOCK_INDEX_SIZE, Vec::new());
        let mut held: Vec<(Object, Records)> = Vec::new();
        let mut ends: BTreeMap<u64, u64> = BTreeMap::new();
        let mut object_id = 0;

        for step in steps {
            match step {
                Step::Upload(appends) => {
                    let mut uploaded = Records::new();
                    for (stream_id, count) in appends {
                        let end = ends.entry(stream_id).or_default();
                        uploaded
                            .entry(stream_id)
                            .or_default()
                            .push(record(stream_id, *end, count));
                        *end += u64::from(count);
                    }
                    let sequence = index.next();
                    let object = write(&storage, object_id, sequence, sequence, &uploaded).await;
                    object_id += 1;
                    index
                        .apply(&Change {
                            added: vec![object.clone()],
                            removed: Vec::new(),
                            ..Change::default()
                        })
                        .unwrap();
                    held.push((object, uploaded));
                }
                Step::Merge(at) => {
                    if at + 1 >= held.len() {
                        continue;
                    }
                    let (right, right_records) = held.remove(at + 1);
                    let (left, mut merged) = held.remove(at);
                    for (stream_id, records) in right_records {
                        merged.entry(stream_id).or_default().extend(records);
                    }
                    let object = write(&storage, object_id, left.first, right.last, &merged).await;
                    object_id += 1;
                    index
                        .apply(&Change {
                            added: vec![object.clone()],
                            removed: vec![left.object_id, right.object_id],
                            ..Change::default()
                        })
                        .unwrap();
                    held.insert(at, (object, merged));
                }
            }
        }

        for stream_id in 0..6u64 {
            let end = ends.get(&stream_id).copied();
            assert_eq!(index.end(stream_id).await.unwrap(), end);
            assert_eq!(index.start(stream_id).await.unwrap(), end.map(|_| 0));
        }
        for (stream_id, seed) in probes {
            let Some(end) = ends.get(&stream_id).copied() else {
                continue;
            };
            let from = seed % end;
            let located = index
                .locate(stream_id, from, NOOP_OFFSET, usize::MAX)
                .await
                .unwrap();
            let blocks = span(&located);
            assert!(blocks[0].0 <= from && from < blocks[0].1);
            for pair in blocks.windows(2) {
                assert_eq!(pair[0].1, pair[1].0);
            }
            assert_eq!(blocks.last().unwrap().1, end);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn the_index_agrees_with_what_was_uploaded(
            steps in steps(),
            probes in prop::collection::vec((0..6u64, 0..1000u64), 1..8),
        ) {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(replay(steps, probes));
        }
    }
}
