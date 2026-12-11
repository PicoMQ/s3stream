//! Object metadata types shared between the engine and the metadata plane.
//!

/// "No bound": an end offset that means unbounded.
pub const NOOP_OFFSET: u64 = u64::MAX;

/// Packed object attributes.
///
/// A bit-packed i32 that round-trips through the metadata plane. Bit layout:
/// - bits 0..=1: unused, always zero
/// - bits 2..=17: bucket index
/// - bits 18..=31: unused
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObjectAttributes(pub u32);

impl ObjectAttributes {
    pub fn new(bucket_id: i16) -> Self {
        Self(((bucket_id as u16) as u32) << 2)
    }

    pub fn bucket_id(self) -> i16 {
        ((self.0 >> 2) & 0xFFFF) as u16 as i16
    }
}

/// What a reader needs to know of an object: where it is and how large.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ObjectMetadata {
    pub object_id: u64,
    pub object_size: u64,
    pub attributes: ObjectAttributes,
}

impl S3ObjectMetadata {
    /// The object's storage key.
    pub fn key(&self) -> String {
        gen_object_key(0, self.object_id)
    }
}

/// The namespace baked into object keys. Hosts override it per call via
/// `gen_object_key_in`. There is no global mutable state.
pub const DEFAULT_NAMESPACE: &str = "DEFAULT";

/// Generate the storage key for a committed object (default namespace).
pub fn gen_object_key(version: u8, object_id: u64) -> String {
    gen_object_key_in(version, DEFAULT_NAMESPACE, object_id)
}

/// Generate the storage key for a committed object in `namespace`.
///
/// `reverse(format("%08x", objectId)) + "/" + namespace + "/" + objectId`.
/// whole hex string is reversed. Verified against `keys/object_keys.json` fixtures.
pub fn gen_object_key_in(version: u8, namespace: &str, object_id: u64) -> String {
    assert_eq!(
        version, 0,
        "only key scheme v0 exists (Java throws on others)"
    );
    let hex: String = format!("{object_id:08x}").chars().rev().collect();
    format!("{hex}/{namespace}/{object_id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keys must match Java `ObjectUtils.genKey` byte-for-byte.
    /// Fixtures: conformance/fixtures/keys/object_keys.json.
    #[test]
    fn object_keys_match_java() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../conformance/fixtures/keys/object_keys.json");
        let json = std::fs::read_to_string(path).expect("run conformance/generator first");
        let cases: serde_json::Value = serde_json::from_str(&json).unwrap();
        let cases = cases.as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let namespace = case["namespace"].as_str().unwrap();
            let object_id = case["object_id"].as_u64().unwrap();
            let expected = case["key"].as_str().unwrap();
            assert_eq!(gen_object_key_in(0, namespace, object_id), expected);
        }
    }

    #[test]
    fn attributes_keep_the_bucket_in_bits_2_to_17() {
        let attributes = ObjectAttributes::new(5);
        assert_eq!(attributes.0, 5 << 2);
        assert_eq!(attributes.bucket_id(), 5);

        assert_eq!(ObjectAttributes::new(0).0, 0);
    }
}
