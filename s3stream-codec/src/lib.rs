//! Record codec, WAL record framing and object format for s3stream.
//!
//! `specification/record-format.md`, `specification/wal-protocol.md` (record framing section)
//! and `specification/object-format.md`.
//!
//! This crate is deliberately free of async and object-storage concerns: it defines the
//! wire formats (the stream record batch, the WAL record frame, and the object's data
//! blocks, index, footer and key) plus the CRC used by the WAL.

pub mod block;
pub mod codec;
pub mod crc;
pub mod error;
pub mod footer;
pub mod index;
pub mod key;
pub mod record;
pub mod wal_record;

pub use block::{
    BLOCK_HEADER_SIZE, DATA_BLOCK_DEFAULT_FLAG, DATA_BLOCK_MAGIC, decode_data_block,
    encode_data_block,
};
pub use codec::*;
pub use crc::wal_crc32;
pub use error::CodecError;
pub use footer::{FOOTER_MAGIC, FOOTER_SIZE, Footer};
pub use index::{BLOCK_INDEX_SIZE, DataBlockIndex, decode_index};
pub use key::{DEFAULT_NAMESPACE, gen_object_key, gen_object_key_in};
pub use record::StreamRecordBatch;
pub use wal_record::{
    RECORD_DATA_MAGIC, WAL_RECORD_HEADER_SIZE, WalRecordHeader, decode_record, frame_record,
};
