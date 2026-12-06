use s3stream_object::IdUri;

use crate::WalError;

pub const PROTOCOL: &str = "block";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockWalConfig {
    pub uri: String,
    pub path: String,
    pub cluster_id: String,
    pub node_id: u32,
    pub epoch: u64,
    pub capacity: Option<u64>,
    pub max_bytes_in_batch: u64,
    pub max_unflushed_bytes: u64,
}

impl BlockWalConfig {
    pub fn defaults() -> Self {
        Self {
            uri: String::new(),
            path: String::new(),
            cluster_id: String::new(),
            node_id: 0,
            epoch: 0,
            capacity: None,
            max_bytes_in_batch: 256 * 1024,
            max_unflushed_bytes: 256 * 1024 * 1024,
        }
    }

    pub fn from_uri(uri: &str) -> Result<Self, WalError> {
        let parsed = IdUri::parse(uri)?;
        if parsed.protocol != PROTOCOL {
            return Err(WalError::Refused(format!(
                "a block WAL location starts with {PROTOCOL}://, not {}://",
                parsed.protocol
            )));
        }

        let mut config = Self::defaults();

        config.uri = uri.to_owned();
        config.path = parsed.path.clone();
        config.capacity = parsed.extension_number("capacity");

        if let Some(bytes) = parsed.extension_number("maxBytesInBatch") {
            config.max_bytes_in_batch = bytes;
        }
        if let Some(bytes) = parsed.extension_number("maxUnflushedBytes") {
            config.max_unflushed_bytes = bytes;
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_uri_without_parameters_keeps_the_defaults() {
        let config = BlockWalConfig::from_uri("0@block:///dev/disk/by-id/wal").unwrap();

        assert_eq!(
            config,
            BlockWalConfig {
                uri: "0@block:///dev/disk/by-id/wal".into(),
                path: "/dev/disk/by-id/wal".into(),
                ..BlockWalConfig::defaults()
            }
        );
        assert_eq!(config.max_bytes_in_batch, 262_144);
        assert_eq!(config.max_unflushed_bytes, 268_435_456);
    }

    #[test]
    fn parameters_replace_the_defaults() {
        let config = BlockWalConfig::from_uri(
            "0@block:///dev/wal?capacity=8589934592&maxBytesInBatch=131072\
             &maxUnflushedBytes=1048576",
        )
        .unwrap();

        assert_eq!(config.path, "/dev/wal");
        assert_eq!(config.capacity, Some(8_589_934_592));
        assert_eq!(config.max_bytes_in_batch, 131_072);
        assert_eq!(config.max_unflushed_bytes, 1_048_576);
    }

    #[test]
    fn a_value_that_is_not_a_number_is_ignored() {
        let config =
            BlockWalConfig::from_uri("0@block:///dev/wal?capacity=8g&maxBytesInBatch=").unwrap();

        assert_eq!(config.capacity, None);
        assert_eq!(config.max_bytes_in_batch, 262_144);
    }

    #[test]
    fn a_uri_without_an_id_does_not_parse() {
        assert!(BlockWalConfig::from_uri("block:///dev/wal").is_err());
    }

    #[test]
    fn a_uri_of_another_protocol_is_refused() {
        assert!(matches!(
            BlockWalConfig::from_uri("0@s3://bucket"),
            Err(WalError::Refused(_))
        ));
    }
}
