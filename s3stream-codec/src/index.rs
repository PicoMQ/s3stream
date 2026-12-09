use bytes::{BufMut, BytesMut};

use crate::error::CodecError;

pub const BLOCK_INDEX_SIZE: usize = 36;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DataBlockIndex {
    pub block_id: i32,
    pub stream_id: u64,
    pub start_offset: u64,
    pub end_offset_delta: u32,
    pub record_count: u32,
    pub start_position: u64,
    pub size: u32,
}

impl DataBlockIndex {
    pub fn end_offset(&self) -> u64 {
        self.start_offset + u64::from(self.end_offset_delta)
    }

    pub fn end_position(&self) -> u64 {
        self.start_position + u64::from(self.size)
    }

    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64(self.stream_id);
        buf.put_u64(self.start_offset);
        buf.put_u32(self.end_offset_delta);
        buf.put_u32(self.record_count);
        buf.put_u64(self.start_position);
        buf.put_u32(self.size);
    }

    pub fn decode(block_id: i32, buf: &[u8]) -> Result<Self, CodecError> {
        if buf.len() < BLOCK_INDEX_SIZE {
            return Err(CodecError::InvalidFormat {
                reason: format!(
                    "index entry needs {BLOCK_INDEX_SIZE} bytes, have {}",
                    buf.len()
                ),
            });
        }
        Ok(Self {
            block_id,
            stream_id: u64::from_be_bytes(buf[0..8].try_into().unwrap()),
            start_offset: u64::from_be_bytes(buf[8..16].try_into().unwrap()),
            end_offset_delta: u32::from_be_bytes(buf[16..20].try_into().unwrap()),
            record_count: u32::from_be_bytes(buf[20..24].try_into().unwrap()),
            start_position: u64::from_be_bytes(buf[24..32].try_into().unwrap()),
            size: u32::from_be_bytes(buf[32..36].try_into().unwrap()),
        })
    }
}

pub fn decode_index(data: &[u8]) -> Result<Vec<DataBlockIndex>, CodecError> {
    if !data.len().is_multiple_of(BLOCK_INDEX_SIZE) {
        return Err(CodecError::InvalidFormat {
            reason: format!(
                "index block length {} not a multiple of {BLOCK_INDEX_SIZE}",
                data.len()
            ),
        });
    }

    let mut entries = Vec::with_capacity(data.len() / BLOCK_INDEX_SIZE);
    for (block_id, entry) in (0..).zip(data.chunks_exact(BLOCK_INDEX_SIZE)) {
        entries.push(DataBlockIndex::decode(block_id, entry)?);
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_size_matches_java() {
        assert_eq!(BLOCK_INDEX_SIZE, 36);
    }

    #[test]
    fn entry_round_trip() {
        let e = DataBlockIndex {
            block_id: 0,
            stream_id: 9,
            start_offset: 100,
            end_offset_delta: 50,
            record_count: 5,
            start_position: 4096,
            size: 1024,
        };
        let mut buf = BytesMut::new();
        e.encode(&mut buf);
        assert_eq!(buf.len(), BLOCK_INDEX_SIZE);
        let d = DataBlockIndex::decode(0, &buf).unwrap();
        assert_eq!(d, e);
        assert_eq!(d.end_offset(), 150);
        assert_eq!(d.end_position(), 5120);
    }
}
