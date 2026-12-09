use thiserror::Error;

/// Errors produced while encoding/decoding wire formats.
///
/// `StreamRecordBatch#parse` and `UnmarshalException` from WAL-side decoding. The Rust
/// port unifies both under a typed error.
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("invalid magic: expected {expected:#x}, got {actual:#x}")]
    InvalidMagic { expected: u64, actual: u64 },

    #[error("buffer too short: need {need} bytes, have {have}")]
    BufferTooShort { need: usize, have: usize },

    #[error("crc mismatch: expected {expected:#010x}, computed {computed:#010x}")]
    CrcMismatch { expected: u32, computed: u32 },

    #[error("data block has no records")]
    EmptyBlock,

    #[error("data block of {len} bytes exceeds the u32 length field")]
    BlockTooLarge { len: usize },

    #[error("data block of {count} records exceeds the u32 count field")]
    TooManyRecords { count: usize },

    #[error("data block magic {actual:#x} is not the data block magic")]
    BlockMagic { actual: u8 },

    #[error("data block truncated: need {need} bytes, have {have}")]
    TruncatedBlock { need: usize, have: usize },

    #[error("{count} trailing bytes after the records of a data block")]
    TrailingBytes { count: usize },

    #[error("index entry truncated: have {have} bytes")]
    ShortIndexEntry { have: usize },

    #[error("index block of {len} bytes is not a whole number of entries")]
    MisalignedIndex { len: usize },

    #[error("index block of {len} bytes exceeds the u32 size field")]
    IndexTooLarge { len: usize },

    #[error("footer is {len} bytes")]
    FooterLength { len: usize },

    #[error("footer magic {actual:#x} is not the footer magic")]
    FooterMagic { actual: u64 },
}
