//! What the engine holds in memory.

/// The bytes one holder has against the most it may have.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Budget {
    pub used: u64,
    pub limit: u64,
}

/// What the engine holds in memory, by holder. Each `Budget` is in bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Memory {
    /// Records taken and not yet evicted: those that wait to be uploaded
    /// as data objects, and uploaded ones kept for readers at the tail.
    pub log_cache: Budget,
    /// Data blocks read back from objects.
    pub block_cache: Budget,
    /// Index blocks of objects.
    pub index_cache: Budget,
    /// Records the WAL has taken and not made durable yet.
    pub wal: Budget,
    /// How many WAL objects are being uploaded. Each holds a copy of its
    /// records.
    pub wal_uploads: usize,
    /// Stream handles that are open, at `OPEN_STREAM_BYTES` each.
    pub open_streams: Budget,
    /// How many stream handles are open.
    pub open_stream_count: usize,
}

impl Memory {
    /// Each holder's budget under its name.
    pub fn budgets(&self) -> [(&'static str, Budget); 5] {
        [
            ("log_cache", self.log_cache),
            ("block_cache", self.block_cache),
            ("index_cache", self.index_cache),
            ("wal", self.wal),
            ("open_streams", self.open_streams),
        ]
    }
}
