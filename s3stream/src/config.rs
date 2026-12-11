//! Engine configuration. Field names and defaults are load-bearing: tests
//! and deployments rely on them.

use s3stream_core::api::StreamError;
pub use s3stream_core::throttle::NetworkBandwidthMode;

/// Engine configuration. URI fields use the s3stream IdURI format
#[derive(Debug, Clone)]
pub struct Config {
    pub cluster_id: String,
    pub node_id: u32,
    /// Node epoch from the metadata plane (fences older instances of this node).
    pub node_epoch: u64,

    /// WAL config URI (e.g. `0@s3://wal-bucket?batchInterval=250`).
    pub wal_config: String,
    pub data_buckets: Vec<String>,

    pub wal_cache_size: u64,
    /// (default 100 MiB, clamped to 2/5 of cache size at wiring).
    pub wal_upload_threshold: u64,
    /// Periodic upload interval (ms), 0 = disabled.
    pub wal_upload_interval_ms: u64,
    /// How long a flush window is: how often each shard's write path is
    /// chosen again and direct appends are uploaded.
    pub flush_interval_ms: u64,

    pub block_cache_size: u64,
    /// Bytes of object index blocks kept in memory, across all shards.
    pub index_cache_size: u64,
    /// Stream handles kept open. The least recently used idle ones are
    /// closed over this, and a stream is opened again when it is next used.
    pub max_open_streams: usize,

    pub object_block_size: usize,
    pub object_part_size: usize,
    /// How often each served shard is compacted. Zero turns compaction off.
    pub compaction_interval_ms: u64,

    pub network_baseline_bandwidth: u64,
    /// Separate vs shared inbound/outbound token buckets.
    pub network_bandwidth_mode: NetworkBandwidthMode,
    pub refill_period_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            cluster_id: String::new(),
            node_id: 0,
            node_epoch: 0,
            wal_config: String::new(),
            data_buckets: Vec::new(),
            wal_cache_size: 200 * 1024 * 1024,
            wal_upload_threshold: 100 * 1024 * 1024,
            wal_upload_interval_ms: 0,
            flush_interval_ms: 250,
            block_cache_size: 100 * 1024 * 1024,
            index_cache_size: 64 * 1024 * 1024,
            max_open_streams: 100_000,
            object_block_size: 1024 * 1024,
            object_part_size: 16 * 1024 * 1024,
            compaction_interval_ms: 60 * 1000,
            network_baseline_bandwidth: 1024 * 1024 * 1024,
            network_bandwidth_mode: NetworkBandwidthMode::Separate,
            refill_period_ms: 10,
        }
    }
}

impl Config {
    /// Validate the config before wiring the engine.
    ///
    /// - `walUploadThreshold > walCacheSize` → error.
    /// - `flushIntervalMs == 0` → error.
    pub fn validate(&self) -> Result<(), StreamError> {
        if self.wal_upload_threshold > self.wal_cache_size {
            return Err(StreamError::Unexpected(format!(
                "walUploadThreshold {} exceeds walCacheSize {}",
                self.wal_upload_threshold, self.wal_cache_size
            )));
        }
        if self.flush_interval_ms == 0 {
            return Err(StreamError::Unexpected(
                "flushIntervalMs must be above zero".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_threshold_above_cache() {
        let mut config = Config::default();
        assert!(config.validate().is_ok());
        config.wal_upload_threshold = config.wal_cache_size + 1;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("exceeds walCacheSize"));
    }

    #[test]
    fn validate_rejects_a_flush_interval_of_zero() {
        let config = Config {
            flush_interval_ms: 0,
            ..Config::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("flushIntervalMs"));
    }

    #[test]
    fn bandwidth_mode_parse() {
        assert_eq!(
            NetworkBandwidthMode::parse(" Shared ").unwrap(),
            NetworkBandwidthMode::Shared
        );
        assert_eq!(
            NetworkBandwidthMode::parse("SEPARATE").unwrap(),
            NetworkBandwidthMode::Separate
        );
        assert!(NetworkBandwidthMode::parse("bogus").is_err());
    }
}
