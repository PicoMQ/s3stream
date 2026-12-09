pub const DEFAULT_NAMESPACE: &str = "DEFAULT";

pub fn gen_object_key(version: u8, object_id: u64) -> String {
    gen_object_key_in(version, DEFAULT_NAMESPACE, object_id)
}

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
}
