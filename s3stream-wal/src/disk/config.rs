use s3stream_object::IdUri;

use crate::WalError;

pub const PROTOCOL: &str = "disk";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskWalConfig {
    pub uri: String,
    pub path: String,
    pub cluster_id: String,
    pub node_id: u32,
    pub epoch: u64,
    pub capacity: Option<u64>,
    pub max_bulk_bytes: u64,
    pub max_unflushed_bytes: u64,
}

impl DiskWalConfig {
    pub fn defaults() -> Self {
        Self {
            uri: String::new(),
            path: String::new(),
            cluster_id: String::new(),
            node_id: 0,
            epoch: 0,
            capacity: None,
            max_bulk_bytes: 256 * 1024,
            max_unflushed_bytes: 256 * 1024 * 1024,
        }
    }

    pub fn from_uri(uri: &str) -> Result<Self, WalError> {
        let parsed = IdUri::parse(uri)?;
        if parsed.protocol != PROTOCOL {
            return Err(WalError::Refused(format!(
                "a disk WAL location starts with {PROTOCOL}://, not {}://",
                parsed.protocol
            )));
        }

        let mut config = Self::defaults();

        config.uri = uri.to_owned();
        config.path = parsed.path.clone();
        config.capacity = size(&parsed, "capacity")?;

        if let Some(bytes) = size(&parsed, "maxBulkBytes")? {
            config.max_bulk_bytes = bytes;
        }
        if let Some(bytes) = size(&parsed, "maxUnflushedBytes")? {
            config.max_unflushed_bytes = bytes;
        }

        Ok(config)
    }
}

fn size(parsed: &IdUri, key: &str) -> Result<Option<u64>, WalError> {
    let Some(value) = parsed.extension_str(key) else {
        return Ok(None);
    };

    value
        .parse()
        .map(Some)
        .map_err(|_| WalError::Refused(format!("{key} must be a number of bytes, not {value:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_uri_without_parameters_keeps_the_defaults() {
        let config = DiskWalConfig::from_uri("0@disk:///dev/disk/by-id/wal").unwrap();

        assert_eq!(
            config,
            DiskWalConfig {
                uri: "0@disk:///dev/disk/by-id/wal".into(),
                path: "/dev/disk/by-id/wal".into(),
                ..DiskWalConfig::defaults()
            }
        );
        assert_eq!(config.max_bulk_bytes, 262_144);
        assert_eq!(config.max_unflushed_bytes, 268_435_456);
    }

    #[test]
    fn parameters_replace_the_defaults() {
        let config = DiskWalConfig::from_uri(
            "0@disk:///dev/wal?capacity=8589934592&maxBulkBytes=131072\
             &maxUnflushedBytes=1048576",
        )
        .unwrap();

        assert_eq!(config.path, "/dev/wal");
        assert_eq!(config.capacity, Some(8_589_934_592));
        assert_eq!(config.max_bulk_bytes, 131_072);
        assert_eq!(config.max_unflushed_bytes, 1_048_576);
    }

    #[test]
    fn a_value_that_is_not_a_number_is_refused() {
        for uri in [
            "0@disk:///dev/wal?capacity=8g",
            "0@disk:///dev/wal?maxBulkBytes=",
            "0@disk:///dev/wal?maxUnflushedBytes=-1",
        ] {
            let refused = DiskWalConfig::from_uri(uri).err().unwrap();

            assert!(
                refused.to_string().contains("must be a number of bytes"),
                "{uri}: {refused}"
            );
        }
    }

    #[test]
    fn a_uri_without_an_id_does_not_parse() {
        assert!(DiskWalConfig::from_uri("disk:///dev/wal").is_err());
    }

    #[test]
    fn a_uri_of_another_protocol_is_refused() {
        assert!(matches!(
            DiskWalConfig::from_uri("0@s3://bucket"),
            Err(WalError::Refused(_))
        ));
    }
}
