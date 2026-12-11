//! The two ways an append is made durable, and who picks between them.

/// How a shard's appends are made durable before they are acknowledged.
///
/// | path     | durable as                         | writes to object storage        |
/// |----------|------------------------------------|---------------------------------|
/// | `Wal`    | part of the node's next WAL object | one for the node, whatever the number of shards |
/// | `Direct` | the shard's next data object       | one for each shard with records |
///
/// A shard is on one path at a time. Going from `Wal` to `Direct` carries
/// what the shard still has waiting into its first direct object, and going
/// back takes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePath {
    Wal,
    Direct,
}

/// Picks each shard's write path for the coming flush window, from what
/// the last one wrote.
pub trait WritePolicy: Send + Sync {
    /// `shard_bytes` is what the shard wrote in the last window, zero for a
    /// shard that wrote nothing.
    fn choose(&self, shard_bytes: u64) -> WritePath;
}

/// The same path for every shard, always.
pub struct Always(pub WritePath);

impl WritePolicy for Always {
    fn choose(&self, _shard_bytes: u64) -> WritePath {
        self.0
    }
}

/// Writes directly where that costs no more writes than the WAL would.
///
/// A shard that wrote `shard_bytes` or more in a window would have filled
/// a WAL object of its own, so its data object takes that write's place.
/// Every other shard shares the WAL's one write, and is acknowledged by
/// it, which is sooner than by an upload and a commit of its own. A shard
/// that was quiet is on the WAL, so a burst never costs a write for each
/// shard.
pub struct Adaptive {
    pub shard_bytes: u64,
}

impl Default for Adaptive {
    fn default() -> Self {
        Self {
            shard_bytes: 8 * 1024 * 1024,
        }
    }
}

impl WritePolicy for Adaptive {
    fn choose(&self, shard_bytes: u64) -> WritePath {
        match shard_bytes >= self.shard_bytes {
            true => WritePath::Direct,
            false => WritePath::Wal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fixed_policy_never_changes_its_path() {
        assert_eq!(Always(WritePath::Wal).choose(u64::MAX), WritePath::Wal);
        assert_eq!(Always(WritePath::Direct).choose(0), WritePath::Direct);
    }

    #[test]
    fn the_adaptive_policy_writes_directly_only_where_it_costs_no_more() {
        let policy = Adaptive { shard_bytes: 100 };

        assert_eq!(policy.choose(100), WritePath::Direct);
        assert_eq!(policy.choose(99), WritePath::Wal);
        assert_eq!(policy.choose(0), WritePath::Wal);
    }
}
