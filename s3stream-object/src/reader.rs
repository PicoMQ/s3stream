//! ObjectReader: reads data blocks out of committed objects.
//!
//! `BasicObjectInfo`, `DataBlockGroup`, footer parsing).
//! Specification: `specification/object-format.md`.

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::OnceCell;

use s3stream_codec::{BLOCK_INDEX_SIZE, DataBlockIndex, FOOTER_SIZE, Footer};

use crate::error::ObjectError;
use crate::index::{FindIndexResult, IndexBlock};
use crate::metadata::S3ObjectMetadata;
use crate::storage::{ObjectStorage, ReadOptions, ThrottleStrategy};

/// Parsed footer + index of one object. Cheap to keep cached per object.
#[derive(Debug, Clone)]
pub struct BasicObjectInfo {
    /// Byte size of the data section (== index block start position).
    pub data_block_size: u64,
    pub index_block: IndexBlock,
}

/// Reader over one committed object. Interior caching replaces manual
/// retain/release.
pub struct ObjectReader {
    metadata: S3ObjectMetadata,
    storage: Arc<dyn ObjectStorage>,
    read_options: ReadOptions,
    info: OnceCell<BasicObjectInfo>,
}

impl ObjectReader {
    /// Open a reader (no I/O yet).
    ///
    /// Composite objects
    /// (attributes COMPOSITE bit) must be opened via `composite::CompositeObjectReader`
    pub fn new(metadata: S3ObjectMetadata, storage: Arc<dyn ObjectStorage>) -> Self {
        let read_options = ReadOptions {
            bucket_id: Some(metadata.attributes.bucket_id()),
            ..Default::default()
        };
        Self {
            metadata,
            storage,
            read_options,
            info: OnceCell::new(),
        }
    }

    /// Fetch and parse footer + index block (cached after first call). Two
    /// ranged GETs: footer, then index. (An over-read of the tail could
    /// usually save the second GET. That optimization is deferred.)
    pub async fn basic_object_info(&self) -> Result<&BasicObjectInfo, ObjectError> {
        self.info
            .get_or_try_init(|| async {
                let object_size = self.metadata.object_size;
                if object_size < FOOTER_SIZE as u64 {
                    return Err(ObjectError::InvalidFormat {
                        reason: format!("object size {object_size} smaller than footer"),
                    });
                }
                let key = self.metadata.key();
                let footer = self
                    .storage
                    .range_read(
                        &self.read_options,
                        &key,
                        object_size - FOOTER_SIZE as u64,
                        Some(object_size),
                    )
                    .await?;
                let footer = Footer::decode(&footer)?;
                let index_position = footer.index_position;
                let index_size = u64::from(footer.index_size);
                if index_position + index_size + FOOTER_SIZE as u64 != object_size {
                    return Err(ObjectError::InvalidFormat {
                        reason: format!(
                            "footer geometry: index at {index_position}+{index_size} + footer != size {object_size}"
                        ),
                    });
                }
                let index_bytes = self
                    .storage
                    .range_read(
                        &self.read_options,
                        &key,
                        index_position,
                        Some(index_position + index_size),
                    )
                    .await?;
                Ok(BasicObjectInfo {
                    data_block_size: index_position,
                    index_block: IndexBlock::parse(&index_bytes)?,
                })
            })
            .await
    }

    /// Find index entries covering the requested range.
    pub async fn find(
        &self,
        stream_id: u64,
        start_offset: u64,
        end_offset: u64,
        max_bytes: usize,
    ) -> Result<FindIndexResult, ObjectError> {
        let info = self.basic_object_info().await?;
        Ok(info
            .index_block
            .find(stream_id, start_offset, end_offset, max_bytes))
    }

    /// Range-GET one data block's bytes, with `ThrottleStrategy::Bypass`.
    pub async fn read_block(&self, index: &DataBlockIndex) -> Result<Bytes, ObjectError> {
        self.read_block_throttled(index, ThrottleStrategy::Bypass)
            .await
    }

    /// Range-GET one data block's bytes with an explicit throttle class.
    ///
    /// `DataBlockCache` passes CATCH_UP for readahead loads, BYPASS for sync reads.
    pub async fn read_block_throttled(
        &self,
        index: &DataBlockIndex,
        throttle: ThrottleStrategy,
    ) -> Result<Bytes, ObjectError> {
        let options = ReadOptions {
            throttle,
            ..self.read_options.clone()
        };
        self.storage
            .range_read(
                &options,
                &self.metadata.key(),
                index.start_position,
                Some(index.end_position()),
            )
            .await
    }

    pub fn metadata(&self) -> &S3ObjectMetadata {
        &self.metadata
    }

    /// Bytes held by the cached parsed index (0 before `basic_object_info`
    /// runs). Drives reader-cache eviction accounting.
    pub fn cached_index_bytes(&self) -> usize {
        self.info
            .get()
            .map(|info| info.index_block.entries().len() * BLOCK_INDEX_SIZE)
            .unwrap_or(0)
    }

    /// Read options used for block fetches (throttle class set by callers:
    /// tail vs catch-up vs compaction).
    pub fn read_options(&self) -> &ReadOptions {
        &self.read_options
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryObjectStorage;
    use crate::metadata::{NOOP_OFFSET, ObjectAttributes, S3ObjectType};
    use crate::storage::{ObjectStorage, WriteOptions};
    use crate::writer::ObjectWriter;
    use s3stream_codec::{StreamRecordBatch, decode_data_block, gen_object_key};

    fn record(stream_id: u64, base_offset: u64, payload: &[u8]) -> StreamRecordBatch {
        StreamRecordBatch::new(stream_id, 1, base_offset, 1, payload.to_vec().into())
    }

    fn object_metadata(object_id: u64, object_size: u64) -> S3ObjectMetadata {
        S3ObjectMetadata {
            object_id,
            object_type: S3ObjectType::StreamSet,
            offset_ranges: vec![],
            object_size,
            attributes: ObjectAttributes::new(0, false, false),
            committed_timestamp_ms: 0,
            data_timestamp_ms: 0,
        }
    }

    /// Full round trip against in-memory storage.
    #[tokio::test]
    async fn write_read_round_trip() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let inputs: Vec<StreamRecordBatch> = (0..20)
            .map(|i| record(7, i, format!("payload-{i}").as_bytes()))
            .collect();

        let mut writer =
            ObjectWriter::open(42, storage.as_ref(), 64, 16 << 20, WriteOptions::default())
                .await
                .unwrap();
        writer.write(7, &inputs).await.unwrap();
        let size = writer.close().await.unwrap();
        assert!(
            writer.block_indexes().len() > 1,
            "test should produce multiple blocks"
        );

        let reader = ObjectReader::new(object_metadata(42, size), storage.clone());
        let found = reader.find(7, 0, 20, usize::MAX).await.unwrap();
        assert!(found.fulfilled);

        let mut read_back = Vec::new();
        for index in &found.blocks {
            let block = reader.read_block(index).await.unwrap();
            read_back.extend(decode_data_block(&block).unwrap());
        }
        assert_eq!(read_back, inputs);
    }

    #[tokio::test]
    async fn reads_java_written_objects() {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../conformance/fixtures/object");
        let manifest = std::fs::read_to_string(dir.join("manifest.json"))
            .expect("run conformance/generator first");
        let cases: serde_json::Value = serde_json::from_str(&manifest).unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let golden = std::fs::read(dir.join(format!("{name}.bin"))).unwrap();
            let object_id = case["object_id"].as_u64().unwrap();

            let storage = Arc::new(MemoryObjectStorage::new(0));
            storage
                .write(
                    &WriteOptions::default(),
                    &gen_object_key(0, object_id),
                    golden.clone().into(),
                )
                .await
                .unwrap();
            let reader = ObjectReader::new(
                object_metadata(object_id, golden.len() as u64),
                storage.clone(),
            );

            // Decode every block of every stream and compare to manifest records.
            let expected: Vec<(u64, u64, u64, i64, Vec<u8>)> = case["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    (
                        r["stream_id"].as_u64().unwrap(),
                        r["epoch"].as_u64().unwrap(),
                        r["base_offset"].as_u64().unwrap(),
                        r["count"].as_i64().unwrap(),
                        hex::decode(r["payload_hex"].as_str().unwrap()).unwrap(),
                    )
                })
                .collect();

            let info = reader.basic_object_info().await.unwrap();
            let mut actual = Vec::new();
            for index in info.index_block.entries().to_vec() {
                let block = reader.read_block(&index).await.unwrap();
                let records = decode_data_block(&block).unwrap();
                assert_eq!(records.len() as u32, index.record_count, "{name}");
                for r in records {
                    actual.push((
                        r.stream_id(),
                        r.epoch(),
                        r.base_offset(),
                        r.count() as i64,
                        r.payload().to_vec(),
                    ));
                }
            }
            assert_eq!(actual, expected, "record mismatch: {name}");

            for range in case["stream_ranges"].as_array().unwrap() {
                let stream_id = range["stream_id"].as_u64().unwrap();
                let start = range["start_offset"].as_u64().unwrap();
                let end = range["end_offset"].as_u64().unwrap();
                let found = reader
                    .find(stream_id, start, end, usize::MAX)
                    .await
                    .unwrap();
                assert!(found.fulfilled, "{name} stream {stream_id}");
                assert_eq!(found.next_start_offset, end, "{name} stream {stream_id}");
            }
            let _ = NOOP_OFFSET;
        }
    }

    /// Corrupt footer magic must fail with InvalidFormat, not panic.
    #[tokio::test]
    async fn corrupt_footer_rejected() {
        let storage = Arc::new(MemoryObjectStorage::new(0));
        let mut writer =
            ObjectWriter::open(1, storage.as_ref(), 1024, 16 << 20, WriteOptions::default())
                .await
                .unwrap();
        writer.write(1, &[record(1, 0, b"x")]).await.unwrap();
        let size = writer.close().await.unwrap();

        // Corrupt the footer magic (last 8 bytes).
        let key = gen_object_key(0, 1);
        let mut bytes = storage
            .read(&ReadOptions::default(), &key)
            .await
            .unwrap()
            .to_vec();
        let n = bytes.len();
        bytes[n - 1] ^= 0xFF;
        storage
            .write(&WriteOptions::default(), &key, bytes.into())
            .await
            .unwrap();

        let reader = ObjectReader::new(object_metadata(1, size), storage.clone());
        let err = reader.basic_object_info().await.unwrap_err();
        assert!(matches!(err, ObjectError::InvalidFormat { .. }));
    }
}
