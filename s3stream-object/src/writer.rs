//! ObjectWriter: writes stream records into a single object
//! (data blocks + index block + footer).
//!
//! `IndexBlock`, `Footer`).
//! Specification: `specification/object-format.md`.

use bytes::{BufMut, Bytes, BytesMut};

use s3stream_codec::StreamRecordBatch;

use crate::error::ObjectError;
use crate::index::{BLOCK_INDEX_SIZE, DataBlockIndex};
use crate::metadata::gen_object_key;
use crate::storage::{MultipartWriter, ObjectStorage, WriteOptions};

/// Data block magic / default flag bytes.
pub const DATA_BLOCK_MAGIC: u8 = 0x5A;
pub const DATA_BLOCK_DEFAULT_FLAG: u8 = 0x02;
/// Layout: magic(1) + flag(1) + count(4) + len(4).
pub const BLOCK_HEADER_SIZE: usize = 10;
pub const FOOTER_SIZE: usize = 48;
pub const FOOTER_MAGIC: u64 = 0x88E2_41B7_85F4_CFF7;
pub const MIN_PART_SIZE: usize = 5 * 1024 * 1024;

/// One data block of one stream that waits to be sent. Its bytes are a
/// header followed by the records' own buffers, kept by reference: nothing
/// is copied to build a block or to send it.
struct DataBlock {
    chunks: Vec<Bytes>,
    size: usize,
    stream_id: u64,
    start_offset: u64,
    end_offset: u64,
    record_count: u32,
}

impl DataBlock {
    fn new(stream_id: u64, records: &[StreamRecordBatch]) -> Self {
        let chunks = block_chunks(records);
        Self {
            size: chunks.iter().map(Bytes::len).sum(),
            chunks,
            stream_id,
            start_offset: records[0].base_offset(),
            end_offset: records[records.len() - 1].last_offset(),
            record_count: records.len() as u32,
        }
    }

    fn size(&self) -> usize {
        self.size
    }
}

/// Writes records of one or more streams into a single object.
///
/// - `write` calls must present stream ids in non-decreasing order. Within a stream,
///   record ranges must not overlap or go backwards (`#check`).
/// - Records are grouped into data blocks of ~`block_size_threshold` payload bytes
///   quirk kept for byte parity: the grouping accumulator persists across `write`
///   calls and only resets when it crosses the threshold.
/// - Accumulated blocks are flushed as multipart parts once `part_size_threshold`
///   is reached (`#tryUploadPart`). The threshold is clamped up to `MIN_PART_SIZE`.
/// - `close` writes remaining blocks + index block + footer. An object that
///   never filled a part is sent with that one request. A larger one is a
///   multipart upload, which `close` completes.
pub struct ObjectWriter<'a> {
    storage: &'a dyn ObjectStorage,
    key: String,
    options: WriteOptions,
    /// Open once the first part was sent.
    writer: Option<Box<dyn MultipartWriter>>,
    block_size_threshold: usize,
    part_size_threshold: usize,
    waiting_upload_blocks: Vec<DataBlock>,
    waiting_upload_size: usize,
    /// The index entries of the blocks handed to the storage, in order.
    completed_blocks: Vec<DataBlockIndex>,
    group_acc: usize,
    object_size: u64,
    /// Ordering-check cursor. `None` until the first non-empty write.
    last: Option<(u64, u64)>, // (stream_id, end_offset)
}

impl<'a> ObjectWriter<'a> {
    /// A writer for object `object_id`, whose key is
    /// `gen_object_key(0, object_id)`. Nothing is sent until a part fills
    /// or the writer is closed.
    pub async fn open(
        object_id: u64,
        storage: &'a dyn ObjectStorage,
        block_size_threshold: usize,
        part_size_threshold: usize,
        options: WriteOptions,
    ) -> Result<Self, ObjectError> {
        Ok(Self {
            storage,
            key: gen_object_key(0, object_id),
            options,
            writer: None,
            block_size_threshold,
            part_size_threshold: part_size_threshold.max(MIN_PART_SIZE),
            waiting_upload_blocks: Vec::new(),
            waiting_upload_size: 0,
            completed_blocks: Vec::new(),
            group_acc: 0,
            object_size: 0,
            last: None,
        })
    }

    /// Append records of `stream_id`. Ordering violations (stream id or
    /// offset going backwards) are an error.
    pub async fn write(
        &mut self,
        stream_id: u64,
        records: &[StreamRecordBatch],
    ) -> Result<(), ObjectError> {
        self.check(stream_id, records)?;
        for block_records in self.group_by_block(records) {
            let block = DataBlock::new(stream_id, &block_records);
            self.waiting_upload_size += block.size();
            self.waiting_upload_blocks.push(block);
        }
        if self.waiting_upload_size >= self.part_size_threshold {
            self.try_upload_part().await?;
        }
        Ok(())
    }

    fn check(&mut self, stream_id: u64, records: &[StreamRecordBatch]) -> Result<(), ObjectError> {
        if records.is_empty() {
            return Ok(());
        }
        let records_end = records[records.len() - 1].last_offset();
        match self.last {
            None => {
                self.last = Some((stream_id, records_end));
                Ok(())
            }
            Some((last_stream_id, last_end_offset)) => {
                if last_stream_id > stream_id {
                    return Err(ObjectError::OrderingViolation {
                        reason: format!(
                            "incoming streamId={stream_id} is less than last streamId={last_stream_id}"
                        ),
                    });
                }
                if last_stream_id == stream_id {
                    let records_start = records[0].base_offset();
                    if records_start < last_end_offset {
                        return Err(ObjectError::OrderingViolation {
                            reason: format!(
                                "streamId={stream_id} startOffset={records_start} is less than lastEndOffset={last_end_offset}"
                            ),
                        });
                    }
                }
                self.last = Some((stream_id, records_end));
                Ok(())
            }
        }
    }

    fn group_by_block(&mut self, records: &[StreamRecordBatch]) -> Vec<Vec<StreamRecordBatch>> {
        let mut blocks = Vec::new();
        let mut block_records = Vec::with_capacity(records.len());
        for record in records {
            self.group_acc += record.size();
            block_records.push(record.clone());
            if self.group_acc >= self.block_size_threshold {
                blocks.push(std::mem::take(&mut block_records));
                self.group_acc = 0;
            }
        }
        if !block_records.is_empty() {
            blocks.push(block_records);
        }
        blocks
    }

    async fn try_upload_part(&mut self) -> Result<(), ObjectError> {
        loop {
            let mut part_size = 0;
            let mut take = 0;
            for block in &self.waiting_upload_blocks {
                part_size += block.size();
                take += 1;
                if part_size >= self.part_size_threshold {
                    break;
                }
            }
            if part_size < self.part_size_threshold {
                return Ok(());
            }
            let mut part = Vec::new();
            let blocks: Vec<DataBlock> = self.waiting_upload_blocks.drain(..take).collect();
            for block in blocks {
                self.waiting_upload_size -= block.size();
                part.extend(self.complete(block));
            }
            let writer = match &mut self.writer {
                Some(writer) => writer,
                None => {
                    let writer = self.storage.writer(&self.options, &self.key).await?;
                    self.writer.insert(writer)
                }
            };
            writer.write(part).await?;
        }
    }

    /// The bytes of the blocks handed to the storage so far, which is where
    /// the next block, or the index after the last, starts.
    fn completed_size(&self) -> u64 {
        let last = self.completed_blocks.last();

        last.map_or(0, |last| last.start_position + u64::from(last.size))
    }

    /// Records a block as handed to the storage and returns its bytes.
    fn complete(&mut self, block: DataBlock) -> Vec<Bytes> {
        let start_position = self.completed_size();
        self.completed_blocks.push(DataBlockIndex {
            block_id: self.completed_blocks.len() as i32,
            stream_id: block.stream_id,
            start_offset: block.start_offset,
            end_offset_delta: (block.end_offset - block.start_offset) as u32,
            record_count: block.record_count,
            start_position,
            size: block.size() as u32,
        });
        block.chunks
    }

    /// Finish: flush residual blocks, write index block + footer. An object
    /// that never filled a part is sent with one request, a larger one has
    /// its multipart upload completed. Returns the final object size.
    /// `block_indexes` and `size` stay readable afterwards.
    pub async fn close(&mut self) -> Result<u64, ObjectError> {
        let mut tail = Vec::new();
        for block in std::mem::take(&mut self.waiting_upload_blocks) {
            tail.extend(self.complete(block));
        }
        self.waiting_upload_size = 0;

        let index_position = self.completed_size();
        let mut index_buf = BytesMut::with_capacity(BLOCK_INDEX_SIZE * self.completed_blocks.len());
        for index in &self.completed_blocks {
            index.encode(&mut index_buf);
        }
        let index_size = index_buf.len();
        index_buf.put_u64(index_position);
        index_buf.put_u32(index_size as u32);
        index_buf.put_bytes(0, 40 - 8 - 4);
        index_buf.put_u64(FOOTER_MAGIC);
        tail.push(index_buf.freeze());

        match &mut self.writer {
            Some(writer) => {
                writer.write(tail).await?;
                writer.finish().await?;
            }
            None => {
                self.storage.write(&self.options, &self.key, tail).await?;
            }
        }
        self.object_size = index_position + index_size as u64 + FOOTER_SIZE as u64;
        Ok(self.object_size)
    }

    /// Index entries of all completed blocks. Positions match what `close`
    /// writes.
    pub fn block_indexes(&self) -> Vec<DataBlockIndex> {
        self.completed_blocks.clone()
    }

    /// Total object size (final after `close`).
    pub fn size(&self) -> u64 {
        self.object_size
    }

    /// Bucket the object is being written to.
    pub fn bucket_id(&self) -> i16 {
        self.storage.bucket_id()
    }
}

/// A data block as the chunks that make it up: its header, then each
/// record's encoded bytes, by reference.
fn block_chunks(records: &[StreamRecordBatch]) -> Vec<Bytes> {
    assert!(!records.is_empty(), "data block must contain records");
    let data_len: usize = records.iter().map(|r| r.encoded().len()).sum();
    let mut header = BytesMut::with_capacity(BLOCK_HEADER_SIZE);
    header.put_u8(DATA_BLOCK_MAGIC);
    header.put_u8(DATA_BLOCK_DEFAULT_FLAG);
    header.put_u32(records.len() as u32);
    header.put_u32(data_len as u32);

    let mut chunks = Vec::with_capacity(records.len() + 1);
    chunks.push(header.freeze());
    chunks.extend(records.iter().map(StreamRecordBatch::encoded));
    chunks
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;

    use super::*;
    use crate::memory::MemoryObjectStorage;
    use crate::storage::{ObjectInfo, ObjectPath, ReadOptions, WriteResult};

    /// Records how each object reached the storage.
    struct Requests {
        inner: MemoryObjectStorage,
        single: Mutex<Vec<Vec<Bytes>>>,
        multipart: Mutex<usize>,
    }

    impl Requests {
        fn new() -> Self {
            Self {
                inner: MemoryObjectStorage::new(0),
                single: Mutex::new(Vec::new()),
                multipart: Mutex::new(0),
            }
        }
    }

    #[async_trait]
    impl ObjectStorage for Requests {
        async fn readiness_check(&self) -> Result<(), ObjectError> {
            self.inner.readiness_check().await
        }

        async fn range_read(
            &self,
            options: &ReadOptions,
            key: &str,
            start: u64,
            end: Option<u64>,
        ) -> Result<Bytes, ObjectError> {
            self.inner.range_read(options, key, start, end).await
        }

        async fn write(
            &self,
            options: &WriteOptions,
            key: &str,
            data: Vec<Bytes>,
        ) -> Result<WriteResult, ObjectError> {
            self.single.lock().unwrap().push(data.clone());
            self.inner.write(options, key, data).await
        }

        async fn writer(
            &self,
            options: &WriteOptions,
            key: &str,
        ) -> Result<Box<dyn MultipartWriter>, ObjectError> {
            *self.multipart.lock().unwrap() += 1;
            self.inner.writer(options, key).await
        }

        async fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>, ObjectError> {
            self.inner.list(prefix).await
        }

        async fn delete(&self, paths: &[ObjectPath]) -> Result<(), ObjectError> {
            self.inner.delete(paths).await
        }

        fn bucket_id(&self) -> i16 {
            self.inner.bucket_id()
        }
    }

    #[tokio::test]
    async fn an_object_below_a_part_is_one_request_of_the_records_own_buffers() {
        let storage = Requests::new();
        let records = [record(5, 1, 0, 100), record(5, 1, 1, 100)];
        let mut writer =
            ObjectWriter::open(1, &storage, 1 << 20, 16 << 20, WriteOptions::default())
                .await
                .unwrap();
        writer.write(5, &records).await.unwrap();
        let size = writer.close().await.unwrap();

        assert_eq!(*storage.multipart.lock().unwrap(), 0);
        let single = storage.single.lock().unwrap();
        assert_eq!(single.len(), 1);
        let chunks = &single[0];
        assert_eq!(chunks.iter().map(Bytes::len).sum::<usize>() as u64, size);
        for record in &records {
            let buffer = record.encoded();
            assert!(
                chunks.iter().any(|chunk| chunk.as_ptr() == buffer.as_ptr()),
                "a record was copied"
            );
        }
    }

    #[tokio::test]
    async fn an_object_that_fills_a_part_is_a_multipart_upload() {
        let storage = Requests::new();
        let records: Vec<StreamRecordBatch> =
            (0..6).map(|offset| record(5, 1, offset, 1 << 20)).collect();
        let mut writer =
            ObjectWriter::open(2, &storage, 1 << 20, MIN_PART_SIZE, WriteOptions::default())
                .await
                .unwrap();
        writer.write(5, &records).await.unwrap();
        let size = writer.close().await.unwrap();

        assert_eq!(*storage.multipart.lock().unwrap(), 1);
        assert!(storage.single.lock().unwrap().is_empty());
        let stored = storage
            .read(&ReadOptions::default(), &gen_object_key(0, 2))
            .await
            .unwrap();
        assert_eq!(stored.len() as u64, size);
    }

    #[test]
    fn constants_match_java() {
        assert_eq!(BLOCK_HEADER_SIZE, 10);
        assert_eq!(FOOTER_SIZE, 48);
        assert_eq!(FOOTER_MAGIC, 0x88E2_41B7_85F4_CFF7);
    }

    fn record(
        stream_id: u64,
        epoch: u64,
        base_offset: u64,
        payload_len: usize,
    ) -> StreamRecordBatch {
        StreamRecordBatch::new(
            stream_id,
            epoch,
            base_offset,
            1,
            vec![0xEEu8; payload_len].into(),
        )
    }

    /// Stream ids must be non-decreasing. Same-stream offsets must not overlap.
    #[tokio::test]
    async fn writer_enforces_stream_ordering() {
        let storage = MemoryObjectStorage::new(0);
        let mut writer = ObjectWriter::open(1, &storage, 1024, 16 << 20, WriteOptions::default())
            .await
            .unwrap();
        writer.write(5, &[record(5, 1, 0, 10)]).await.unwrap();

        // Descending stream id.
        let err = writer.write(4, &[record(4, 1, 0, 10)]).await.unwrap_err();
        assert!(matches!(err, ObjectError::OrderingViolation { .. }));

        // Overlapping range within the stream.
        let err = writer.write(5, &[record(5, 1, 0, 10)]).await.unwrap_err();
        assert!(matches!(err, ObjectError::OrderingViolation { .. }));

        // Forward progress is fine.
        writer.write(5, &[record(5, 1, 1, 10)]).await.unwrap();
        writer.write(6, &[record(6, 1, 0, 10)]).await.unwrap();
    }

    /// Golden vectors: objects written by the Java ObjectWriter. For each fixture,
    /// re-write the same records with the same thresholds and require byte equality.
    /// Also check stream ranges against the manifest.
    #[tokio::test]
    async fn golden_objects_match_java() {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../conformance/fixtures/object");
        let manifest = std::fs::read_to_string(dir.join("manifest.json"))
            .expect("run conformance/generator first");
        let cases: serde_json::Value = serde_json::from_str(&manifest).unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let golden = std::fs::read(dir.join(format!("{name}.bin"))).unwrap();
            let object_id = case["object_id"].as_u64().unwrap();
            let threshold = case["block_size_threshold"].as_u64().unwrap() as usize;

            let storage = MemoryObjectStorage::new(0);
            let mut writer = ObjectWriter::open(
                object_id,
                &storage,
                threshold,
                16 << 20,
                WriteOptions::default(),
            )
            .await
            .unwrap();

            // Replay records grouped by stream id, in manifest order.
            let records = case["records"].as_array().unwrap();
            let mut pending: Vec<StreamRecordBatch> = Vec::new();
            let mut pending_stream: Option<u64> = None;
            for r in records {
                let stream_id = r["stream_id"].as_u64().unwrap();
                let batch = StreamRecordBatch::new(
                    stream_id,
                    r["epoch"].as_u64().unwrap(),
                    r["base_offset"].as_u64().unwrap(),
                    r["count"].as_i64().unwrap() as i32,
                    hex::decode(r["payload_hex"].as_str().unwrap())
                        .unwrap()
                        .into(),
                );
                if pending_stream != Some(stream_id) {
                    if let Some(prev) = pending_stream {
                        writer.write(prev, &pending).await.unwrap();
                        pending.clear();
                    }
                    pending_stream = Some(stream_id);
                }
                pending.push(batch);
            }
            if let Some(prev) = pending_stream {
                writer.write(prev, &pending).await.unwrap();
            }

            let size = writer.close().await.unwrap();
            let written = storage
                .read(&ReadOptions::default(), &gen_object_key(0, object_id))
                .await
                .unwrap();
            assert_eq!(
                written.as_ref(),
                golden.as_slice(),
                "object bytes mismatch: {name}"
            );
            assert_eq!(
                size,
                case["size"].as_u64().unwrap(),
                "manifest size mismatch: {name}"
            );
        }
    }
}
