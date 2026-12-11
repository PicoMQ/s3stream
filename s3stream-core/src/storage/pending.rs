//! What a shard has on its way, which decides the path its next append may
//! take.

use crate::storage::path::WritePath;

/// A stream's records must become durable in offset order, so that what is
/// acknowledged is always a prefix of the stream. Within one path that
/// holds by itself: the WAL is one ordered log, and blocks are committed in
/// order. Across the two it holds only if a shard never has appends on
/// both at once, so a shard changes path only when it has nothing pending.
///
/// | state       | WAL append  | direct append | one completes        |
/// |-------------|-------------|---------------|----------------------|
/// | `Idle`      | `Wal(1)`    | `Direct(1)`   | stays `Idle`         |
/// | `Wal(n)`    | `Wal(n+1)`  | waits         | `Wal(n-1)` or `Idle` |
/// | `Direct(n)` | waits       | `Direct(n+1)` | `Direct(n-1)` or `Idle` |
///
/// A WAL append is pending until its record is in the cache, which the WAL
/// puts there in its own order once the record is durable. A direct append
/// is pending until the block that holds it is committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Pending {
    #[default]
    Idle,
    Wal(usize),
    Direct(usize),
}

impl Pending {
    /// The state after one more append on `path`, or `None` when that
    /// append has to wait.
    pub(crate) fn admit(self, path: WritePath) -> Option<Pending> {
        match (self, path) {
            (Pending::Idle, WritePath::Wal) => Some(Pending::Wal(1)),
            (Pending::Idle, WritePath::Direct) => Some(Pending::Direct(1)),
            (Pending::Wal(count), WritePath::Wal) => Some(Pending::Wal(count + 1)),
            (Pending::Direct(count), WritePath::Direct) => Some(Pending::Direct(count + 1)),
            (Pending::Wal(_), WritePath::Direct) | (Pending::Direct(_), WritePath::Wal) => None,
        }
    }

    /// The state after one append on `path` is no longer pending.
    pub(crate) fn complete(self, path: WritePath) -> Pending {
        match (self, path) {
            (Pending::Wal(count), WritePath::Wal) if count > 1 => Pending::Wal(count - 1),
            (Pending::Direct(count), WritePath::Direct) if count > 1 => Pending::Direct(count - 1),
            (Pending::Wal(_), WritePath::Wal) | (Pending::Direct(_), WritePath::Direct) => {
                Pending::Idle
            }
            (state, _) => state,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Pending::{Direct, Idle, Wal};

    #[test]
    fn a_shard_takes_one_path_until_nothing_is_pending() {
        assert_eq!(Idle.admit(WritePath::Wal), Some(Wal(1)));
        assert_eq!(Idle.admit(WritePath::Direct), Some(Direct(1)));

        assert_eq!(Wal(1).admit(WritePath::Wal), Some(Wal(2)));
        assert_eq!(Wal(1).admit(WritePath::Direct), None);

        assert_eq!(Direct(1).admit(WritePath::Direct), Some(Direct(2)));
        assert_eq!(Direct(1).admit(WritePath::Wal), None);
    }

    #[test]
    fn a_shard_is_idle_once_everything_pending_has_completed() {
        assert_eq!(Wal(2).complete(WritePath::Wal), Wal(1));
        assert_eq!(Wal(1).complete(WritePath::Wal), Idle);
        assert_eq!(Direct(2).complete(WritePath::Direct), Direct(1));
        assert_eq!(Direct(1).complete(WritePath::Direct), Idle);

        assert_eq!(Idle.complete(WritePath::Wal), Idle);
        assert_eq!(Wal(1).complete(WritePath::Direct), Wal(1));
        assert_eq!(Direct(1).complete(WritePath::Wal), Direct(1));
    }
}
