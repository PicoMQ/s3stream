use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::CodecError;
use crate::record::StreamRecordBatch;

pub const DATA_BLOCK_MAGIC: u8 = 0x5A;
pub const DATA_BLOCK_DEFAULT_FLAG: u8 = 0x02;
pub const BLOCK_HEADER_SIZE: usize = 10;

pub fn encode_data_block(records: &[StreamRecordBatch]) -> Result<Bytes, CodecError> {
    if records.is_empty() {
        return Err(CodecError::EmptyBlock);
    }
    let block_len = records
        .iter()
        .try_fold(BLOCK_HEADER_SIZE, |total, r| {
            total.checked_add(r.encoded().len())
        })
        .ok_or(CodecError::BlockTooLarge { len: usize::MAX })?;
    let data_length = u32::try_from(block_len - BLOCK_HEADER_SIZE)
        .map_err(|_| CodecError::BlockTooLarge { len: block_len })?;
    let record_count = u32::try_from(records.len()).map_err(|_| CodecError::TooManyRecords {
        count: records.len(),
    })?;

    let mut buf = BytesMut::with_capacity(block_len);
    buf.put_u8(DATA_BLOCK_MAGIC);
    buf.put_u8(DATA_BLOCK_DEFAULT_FLAG);
    buf.put_u32(record_count);
    buf.put_u32(data_length);
    for record in records {
        buf.put_slice(&record.encoded());
    }
    Ok(buf.freeze())
}

pub fn decode_data_block(block: &Bytes) -> Result<Vec<StreamRecordBatch>, CodecError> {
    let mut records = Vec::new();
    let mut buf = block.clone();
    while !buf.is_empty() {
        if buf.len() < BLOCK_HEADER_SIZE {
            return Err(CodecError::TruncatedBlock {
                need: BLOCK_HEADER_SIZE,
                have: buf.len(),
            });
        }
        let magic = buf[0];
        if magic != DATA_BLOCK_MAGIC {
            return Err(CodecError::BlockMagic { actual: magic });
        }
        let record_count = u32::from_be_bytes(buf[2..6].try_into().unwrap());
        let data_length = u32::from_be_bytes(buf[6..10].try_into().unwrap());
        let available = buf.len() - BLOCK_HEADER_SIZE;
        let data_length = usize::try_from(data_length)
            .ok()
            .filter(|&length| length <= available)
            .ok_or(CodecError::TruncatedBlock {
                need: usize::try_from(data_length).unwrap_or(usize::MAX),
                have: available,
            })?;

        buf.advance(BLOCK_HEADER_SIZE);
        let mut data = buf.split_to(data_length);
        for _ in 0..record_count {
            records.push(StreamRecordBatch::parse(&mut data)?);
        }
        if !data.is_empty() {
            return Err(CodecError::TrailingBytes { count: data.len() });
        }
    }
    Ok(records)
}
