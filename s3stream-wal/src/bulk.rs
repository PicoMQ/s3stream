//! A bulk: one header followed by framed records, written together.
//!
//! Specification: `specification/wal-protocol.md` (object layout section).

use std::cmp::Ordering;

use bytes::{BufMut, Bytes, BytesMut};

use s3stream_codec::{
    RECORD_DATA_MAGIC, StreamRecordBatch, WAL_RECORD_HEADER_SIZE, WalRecordHeader, decode_record,
    wal_crc32,
};

use crate::{RecordOffset, RecoverResult, WalError};

pub const BULK_HEADER_MAGIC_V0: u32 = 0x1234_5678;
pub const BULK_HEADER_SIZE_V0: usize = 4 + 8 + 8 + 8 + 4 + 8; // 40
pub const BULK_HEADER_MAGIC_V1: u32 = 0xEDCB_A987;
pub const BULK_HEADER_SIZE_V1: usize = BULK_HEADER_SIZE_V0 + 8; // 48: + trimOffset
pub const MAX_BULK_HEADER_SIZE: usize = BULK_HEADER_SIZE_V1;

/// Trim offset value meaning "never trimmed". V0 headers always report `-1`.
pub const TRIM_OFFSET_NONE: i64 = -1;

/// Header of one bulk. New bulks are written v1. V0 is read-compatibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkHeader {
    pub magic: u32,
    /// Logical WAL offset of the first record in this bulk.
    pub start_offset: u64,
    /// Bytes of record data in this bulk.
    pub body_length: u64,
    /// Deprecated (always 0 in new bulks).
    pub sticky_record_length: u64,
    pub node_id: u32,
    pub epoch: u64,
    /// WAL trim watermark piggybacked at write time.`-1` before the first trim.
    pub trim_offset: i64,
}

impl BulkHeader {
    /// Build a v1 header.
    pub fn v1(
        start_offset: u64,
        body_length: u64,
        node_id: u32,
        epoch: u64,
        trim_offset: i64,
    ) -> Self {
        Self {
            magic: BULK_HEADER_MAGIC_V1,
            start_offset,
            body_length,
            sticky_record_length: 0,
            node_id,
            epoch,
            trim_offset,
        }
    }

    /// Serialized size for this header's version.
    pub fn size(&self) -> usize {
        match self.magic {
            BULK_HEADER_MAGIC_V1 => BULK_HEADER_SIZE_V1,
            _ => BULK_HEADER_SIZE_V0,
        }
    }

    /// Serialize (field order per the specification, big-endian).
    pub fn marshal(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(self.size());
        buf.put_u32(self.magic);
        buf.put_u64(self.start_offset);
        buf.put_u64(self.body_length);
        buf.put_u64(self.sticky_record_length);
        buf.put_u32(self.node_id);
        buf.put_u64(self.epoch);
        if self.magic == BULK_HEADER_MAGIC_V1 {
            buf.put_i64(self.trim_offset);
        }
        buf.freeze()
    }

    /// Parse + validate a header from the front of a bulk (does not
    /// consume). Dispatches on magic and verifies the buffer length.
    pub fn unmarshal(buf: &[u8]) -> Result<Self, WalError> {
        if buf.len() < 4 {
            return Err(WalError::Recovery(format!(
                "Insufficient bytes to read magic code, Recovered: [{}] expect: [4]",
                buf.len()
            )));
        }
        let magic = u32::from_be_bytes(buf[0..4].try_into().unwrap());
        let size = match magic {
            BULK_HEADER_MAGIC_V0 => BULK_HEADER_SIZE_V0,
            BULK_HEADER_MAGIC_V1 => BULK_HEADER_SIZE_V1,
            other => {
                return Err(WalError::Recovery(format!(
                    "WALHeader magic code not match, Recovered: [{other:#x}]"
                )));
            }
        };
        if buf.len() < size {
            return Err(WalError::Recovery(format!(
                "WALHeader does not have enough bytes, Recovered: [{}] expect: [{size}]",
                buf.len()
            )));
        }
        let start_offset = u64::from_be_bytes(buf[4..12].try_into().unwrap());
        let body_length = u64::from_be_bytes(buf[12..20].try_into().unwrap());
        let sticky_record_length = u64::from_be_bytes(buf[20..28].try_into().unwrap());
        let node_id = u32::from_be_bytes(buf[28..32].try_into().unwrap());
        let epoch = u64::from_be_bytes(buf[32..40].try_into().unwrap());
        let trim_offset = if magic == BULK_HEADER_MAGIC_V1 {
            i64::from_be_bytes(buf[40..48].try_into().unwrap())
        } else {
            TRIM_OFFSET_NONE
        };
        Ok(Self {
            magic,
            start_offset,
            body_length,
            sticky_record_length,
            node_id,
            epoch,
            trim_offset,
        })
    }
}

pub fn order(a: &StreamRecordBatch, b: &StreamRecordBatch) -> Ordering {
    a.stream_id()
        .cmp(&b.stream_id())
        .then(a.base_offset().cmp(&b.base_offset()))
}

pub fn frame_size(record: &StreamRecordBatch) -> u64 {
    (WAL_RECORD_HEADER_SIZE + record.encoded().len()) as u64
}

pub fn encoded_size(records: &[&StreamRecordBatch]) -> usize {
    let frames: u64 = records.iter().map(|record| frame_size(record)).sum();

    BULK_HEADER_SIZE_V1 + frames as usize
}

pub fn encode(
    buf: &mut impl BufMut,
    records: &[&StreamRecordBatch],
    start_offset: u64,
    node_id: u32,
    epoch: u64,
    trim_offset: i64,
) -> Vec<u64> {
    let body_length = encoded_size(records) - BULK_HEADER_SIZE_V1;
    let header = BulkHeader::v1(
        start_offset,
        body_length as u64,
        node_id,
        epoch,
        trim_offset,
    );
    buf.put(header.marshal());

    let mut offsets = Vec::with_capacity(records.len());
    let mut offset = start_offset;
    for record in records {
        let body = record.encoded();
        let frame_header = WalRecordHeader::data(offset, body.len() as u32, wal_crc32(&body));
        buf.put_slice(&frame_header.marshal());
        buf.put_slice(&body);

        offsets.push(offset);
        offset += frame_size(record);
    }

    offsets
}

pub fn decode(bulk: &Bytes) -> Option<Vec<RecoverResult>> {
    let header = BulkHeader::unmarshal(bulk).ok()?;
    if header.magic != BULK_HEADER_MAGIC_V1 {
        return None;
    }

    let body_end = BULK_HEADER_SIZE_V1.checked_add(usize::try_from(header.body_length).ok()?)?;
    let mut frames = bulk.slice(BULK_HEADER_SIZE_V1..body_end.min(bulk.len()));
    if frames.len() as u64 != header.body_length {
        return None;
    }

    let mut records = Vec::new();
    let mut offset = header.start_offset;
    while !frames.is_empty() {
        let frame_header = WalRecordHeader::unmarshal(&frames).ok()?;
        let placed = frame_header.magic == RECORD_DATA_MAGIC
            && frame_header.body_offset == offset + WAL_RECORD_HEADER_SIZE as u64;
        if !placed {
            return None;
        }

        let before = frames.len();
        let record = decode_record(&mut frames).ok()?;
        let size = (before - frames.len()) as u64;

        records.push(RecoverResult {
            record,
            record_offset: RecordOffset {
                epoch: header.epoch,
                offset,
                size: size as u32,
            },
        });
        offset += size;
    }

    Some(records)
}

#[cfg(test)]
mod tests {
    use crate::testing::record;

    use super::*;

    #[test]
    fn sizes_match_java() {
        assert_eq!(BULK_HEADER_SIZE_V0, 40);
        assert_eq!(BULK_HEADER_SIZE_V1, 48);
    }

    #[test]
    fn v1_round_trip() {
        let h = BulkHeader::v1(1024, 8192, 3, 7, 512);
        let bytes = h.marshal();
        assert_eq!(bytes.len(), BULK_HEADER_SIZE_V1);
        let parsed = BulkHeader::unmarshal(&bytes).unwrap();
        assert_eq!(parsed, h);
    }

    #[test]
    fn v1_never_trimmed_writes_minus_one() {
        let h = BulkHeader::v1(0, 100, 1, 1, TRIM_OFFSET_NONE);
        let bytes = h.marshal();
        assert_eq!(&bytes[40..48], &(-1i64).to_be_bytes());
        assert_eq!(BulkHeader::unmarshal(&bytes).unwrap().trim_offset, -1);
    }

    #[test]
    fn v0_parses_with_no_trim_offset() {
        // Hand-build a v0 header.
        let mut buf = Vec::new();
        buf.extend_from_slice(&BULK_HEADER_MAGIC_V0.to_be_bytes());
        buf.extend_from_slice(&123u64.to_be_bytes()); // start offset
        buf.extend_from_slice(&456u64.to_be_bytes()); // body length
        buf.extend_from_slice(&0u64.to_be_bytes()); // sticky
        buf.extend_from_slice(&9u32.to_be_bytes()); // node id
        buf.extend_from_slice(&2u64.to_be_bytes()); // epoch
        let parsed = BulkHeader::unmarshal(&buf).unwrap();
        assert_eq!(parsed.magic, BULK_HEADER_MAGIC_V0);
        assert_eq!(parsed.size(), BULK_HEADER_SIZE_V0);
        assert_eq!(parsed.start_offset, 123);
        assert_eq!(parsed.trim_offset, TRIM_OFFSET_NONE);
    }

    #[test]
    fn a_bulk_under_a_version_0_header_does_not_decode() {
        let only = record(1, 0, 100);
        let mut buf = BytesMut::new();
        encode(&mut buf, &[&only], 4096, 3, 7, -1);
        let mut bytes = buf.to_vec();
        bytes[..4].copy_from_slice(&BULK_HEADER_MAGIC_V0.to_be_bytes());

        assert!(decode(&Bytes::from(bytes)).is_none());
    }

    #[test]
    fn bad_magic_and_truncation_rejected() {
        assert!(BulkHeader::unmarshal(&[0u8; 2]).is_err());
        let mut bytes = BulkHeader::v1(0, 0, 0, 0, -1).marshal().to_vec();
        bytes[0] ^= 0xFF;
        assert!(BulkHeader::unmarshal(&bytes).is_err());
        let short = &BulkHeader::v1(0, 0, 0, 0, -1).marshal()[..20];
        assert!(BulkHeader::unmarshal(short).is_err());
    }

    #[test]
    fn order_is_by_stream_then_base_offset() {
        let mut records = [record(2, 0, 1), record(1, 5, 1), record(1, 4, 1)];

        records.sort_by(order);

        let keys: Vec<_> = records
            .iter()
            .map(|r| (r.stream_id(), r.base_offset()))
            .collect();
        assert_eq!(keys, [(1, 4), (1, 5), (2, 0)]);
    }

    #[test]
    fn a_bulk_is_a_header_then_one_frame_per_record_and_decodes_back() {
        let first = record(1, 0, 5);
        let second = record(1, 1, 13);
        let records = [&first, &second];
        let mut buf = BytesMut::new();

        let offsets = encode(&mut buf, &records, 4096, 3, 7, 512);

        assert_eq!(buf.len(), encoded_size(&records));
        let body_length = (buf.len() - BULK_HEADER_SIZE_V1) as u64;
        assert_eq!(
            BulkHeader::unmarshal(&buf).unwrap(),
            BulkHeader::v1(4096, body_length, 3, 7, 512)
        );
        assert_eq!(offsets, [4096, 4096 + frame_size(&first)]);

        let decoded = decode(&buf.freeze()).unwrap();
        assert_eq!(decoded.len(), 2);
        for ((decoded, expected), offset) in decoded.iter().zip(records).zip(offsets) {
            assert_eq!(decoded.record.encoded(), expected.encoded());
            assert_eq!(decoded.record_offset.offset, offset);
            assert_eq!(decoded.record_offset.epoch, 7);
            assert_eq!(u64::from(decoded.record_offset.size), frame_size(expected));
        }
    }

    #[test]
    fn a_bulk_whose_frames_are_cut_short_or_misplaced_does_not_decode() {
        let only = record(1, 0, 100);
        let mut buf = BytesMut::new();
        encode(&mut buf, &[&only], 4096, 3, 7, -1);
        let whole = buf.freeze();
        let mut misplaced = whole.to_vec();
        misplaced[4..12].copy_from_slice(&8192u64.to_be_bytes());

        assert!(decode(&whole).is_some());
        assert!(decode(&whole.slice(..whole.len() - 1)).is_none());
        assert!(decode(&Bytes::from(misplaced)).is_none());
    }

    #[test]
    fn a_bulk_that_ends_after_a_whole_frame_but_before_its_body_length_does_not_decode() {
        let first = record(1, 0, 100);
        let second = record(1, 1, 100);
        let mut buf = BytesMut::new();
        encode(&mut buf, &[&first, &second], 4096, 3, 7, -1);
        let whole = buf.freeze();
        let one_frame = BULK_HEADER_SIZE_V1 + frame_size(&first) as usize;

        assert!(decode(&whole.slice(..one_frame)).is_none());
    }

    /// Golden vectors from `conformance/fixtures/wal_object/headers.json`.
    #[test]
    fn golden_headers_match_java() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../conformance/fixtures/wal_object/headers.json");
        let manifest = std::fs::read_to_string(path).expect("run conformance/generator first");
        let cases: serde_json::Value = serde_json::from_str(&manifest).unwrap();
        let cases = cases.as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let golden = hex::decode(case["bytes_hex"].as_str().unwrap()).unwrap();
            let version = case["version"].as_u64().unwrap();
            let parsed = BulkHeader::unmarshal(&golden).unwrap();
            assert_eq!(parsed.start_offset, case["start_offset"].as_u64().unwrap());
            assert_eq!(parsed.body_length, case["length"].as_u64().unwrap());
            assert_eq!(parsed.node_id, case["node_id"].as_u64().unwrap() as u32);
            assert_eq!(parsed.epoch, case["epoch"].as_u64().unwrap());
            match version {
                0 => {
                    assert_eq!(parsed.magic, BULK_HEADER_MAGIC_V0);
                    assert_eq!(parsed.trim_offset, TRIM_OFFSET_NONE);
                }
                1 => {
                    assert_eq!(parsed.magic, BULK_HEADER_MAGIC_V1);
                    assert_eq!(parsed.trim_offset, case["trim_offset"].as_i64().unwrap());
                    // Re-marshal must be byte-identical to Java for v1 (the write path).
                    assert_eq!(parsed.marshal().as_ref(), golden.as_slice());
                }
                other => panic!("unknown version {other}"),
            }
        }
    }
}
