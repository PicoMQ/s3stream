use std::time::Duration;

use s3stream_object::IdUri;

use crate::{OpenMode, WalError};

pub const PROTOCOL: &str = "block";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservationMode {
    Device,
    None,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockWalConfig {
    pub uri: String,
    pub path: String,
    pub cluster_id: String,
    pub node_id: u32,
    pub epoch: u64,
    pub open_mode: OpenMode,
    pub capacity: Option<u64>,
    pub max_bytes_in_batch: u64,
    pub max_unflushed_bytes: u64,
    pub verify_interval: Duration,
    pub settle_time: Duration,
    pub reservation_mode: ReservationMode,
}

impl BlockWalConfig {
    pub fn defaults() -> Self {
        Self {
            uri: String::new(),
            path: String::new(),
            cluster_id: String::new(),
            node_id: 0,
            epoch: 0,
            open_mode: OpenMode::ReadWrite,
            capacity: None,
            max_bytes_in_batch: 256 * 1024,
            max_unflushed_bytes: 256 * 1024 * 1024,
            verify_interval: Duration::from_millis(1000),
            settle_time: Duration::from_millis(5000),
            reservation_mode: ReservationMode::Device,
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

        if let Some(millis) = parsed.extension_number("verifyInterval") {
            config.verify_interval = Duration::from_millis(millis);
        }
        if let Some(millis) = parsed.extension_number("settleTime") {
            config.settle_time = Duration::from_millis(millis);
        }

        config.reservation_mode = match parsed.extension_str("reservation") {
            None | Some("device") => ReservationMode::Device,
            Some("none") => ReservationMode::None,
            Some(other) => {
                return Err(WalError::Refused(format!(
                    "reservation must be device or none, not {other}"
                )));
            }
        };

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
        assert_eq!(config.verify_interval, Duration::from_millis(1000));
        assert_eq!(config.settle_time, Duration::from_millis(5000));
        assert_eq!(config.reservation_mode, ReservationMode::Device);
    }

    #[test]
    fn parameters_replace_the_defaults() {
        let config = BlockWalConfig::from_uri(
            "0@block:///dev/wal?capacity=8589934592&maxBytesInBatch=131072\
             &maxUnflushedBytes=1048576&verifyInterval=250&settleTime=2000",
        )
        .unwrap();

        assert_eq!(config.path, "/dev/wal");
        assert_eq!(config.capacity, Some(8_589_934_592));
        assert_eq!(config.max_bytes_in_batch, 131_072);
        assert_eq!(config.max_unflushed_bytes, 1_048_576);
        assert_eq!(config.verify_interval, Duration::from_millis(250));
        assert_eq!(config.settle_time, Duration::from_millis(2000));
    }

    #[test]
    fn a_value_that_is_not_a_number_is_ignored() {
        let config =
            BlockWalConfig::from_uri("0@block:///dev/wal?capacity=8g&maxBytesInBatch=").unwrap();

        assert_eq!(config.capacity, None);
        assert_eq!(config.max_bytes_in_batch, 262_144);
    }

    #[test]
    fn a_reservation_is_device_unless_the_uri_says_none() {
        let reservation =
            |uri: &str| BlockWalConfig::from_uri(uri).map(|config| config.reservation_mode);

        assert_eq!(
            reservation("0@block:///dev/wal?reservation=device").unwrap(),
            ReservationMode::Device
        );
        assert_eq!(
            reservation("0@block:///dev/wal?reservation=none").unwrap(),
            ReservationMode::None
        );
        assert!(matches!(
            reservation("0@block:///dev/wal?reservation=off"),
            Err(WalError::Refused(_))
        ));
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
