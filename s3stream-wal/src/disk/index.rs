use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexedBulk {
    pub offset: u64,
    pub size: u64,
    pub last_record_offset: u64,
}

impl IndexedBulk {
    pub fn end_offset(&self) -> u64 {
        self.offset + self.size
    }
}

#[derive(Debug, Default)]
pub struct BulkIndex {
    bulks: VecDeque<IndexedBulk>,
}

impl BulkIndex {
    pub fn push(&mut self, bulk: IndexedBulk) {
        debug_assert!(
            self.bulks
                .back()
                .is_none_or(|last| last.end_offset() <= bulk.offset)
        );

        self.bulks.push_back(bulk);
    }

    pub fn end_offset(&self) -> Option<u64> {
        self.bulks.back().map(IndexedBulk::end_offset)
    }

    pub fn trim(&mut self, trim_offset: u64) -> Option<u64> {
        let end_offset = self.end_offset()?;
        let released = self
            .bulks
            .partition_point(|bulk| bulk.last_record_offset <= trim_offset);
        self.bulks.drain(..released);

        Some(self.bulks.front().map_or(end_offset, |bulk| bulk.offset))
    }

    pub fn between(&self, start: u64, end: u64) -> impl Iterator<Item = IndexedBulk> + '_ {
        let first = self
            .bulks
            .partition_point(|bulk| bulk.end_offset() <= start);

        self.bulks
            .iter()
            .skip(first)
            .take_while(move |bulk| bulk.offset < end)
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::super::device::BLOCK_SIZE;
    use super::*;

    fn entry(block: u64, blocks: u64, last_record_offset: u64) -> IndexedBulk {
        IndexedBulk {
            offset: block * BLOCK_SIZE,
            size: blocks * BLOCK_SIZE,
            last_record_offset,
        }
    }

    fn index() -> BulkIndex {
        let mut index = BulkIndex::default();
        index.push(entry(0, 1, 100));
        index.push(entry(1, 2, BLOCK_SIZE + 5000));
        index.push(entry(3, 1, 3 * BLOCK_SIZE + 48));
        index
    }

    #[test]
    fn an_empty_index_has_no_boundary() {
        let mut index = BulkIndex::default();

        assert_eq!(index.end_offset(), None);
        assert_eq!(index.trim(10), None);
        assert_eq!(index.between(0, u64::MAX).count(), 0);
    }

    #[test]
    fn a_trim_below_the_first_bulk_releases_nothing() {
        let mut index = index();

        assert_eq!(index.trim(47), Some(0));
        assert_eq!(index.between(0, u64::MAX).count(), 3);
    }

    #[test]
    fn a_trim_inside_a_bulk_keeps_that_bulk() {
        let mut index = index();

        assert_eq!(index.trim(BLOCK_SIZE + 100), Some(BLOCK_SIZE));
        assert_eq!(index.between(0, u64::MAX).count(), 2);
    }

    #[test]
    fn a_trim_at_a_bulks_last_record_releases_it() {
        let mut index = index();

        assert_eq!(index.trim(BLOCK_SIZE + 5000), Some(3 * BLOCK_SIZE));
        assert_eq!(index.between(0, u64::MAX).count(), 1);
    }

    #[test]
    fn a_trim_of_everything_leaves_the_end_of_the_log() {
        let mut index = index();

        assert_eq!(index.trim(u64::MAX), Some(4 * BLOCK_SIZE));
        assert_eq!(index.between(0, u64::MAX).count(), 0);
        assert_eq!(index.end_offset(), None);
    }

    #[test]
    fn between_yields_the_bulks_that_overlap_the_range() {
        let index = index();
        let offsets = |start, end| -> Vec<u64> {
            index
                .between(start, end)
                .map(|entry| entry.offset)
                .collect()
        };

        assert_eq!(
            offsets(BLOCK_SIZE + 9, u64::MAX),
            [BLOCK_SIZE, 3 * BLOCK_SIZE]
        );
        assert_eq!(offsets(48, 49), [0]);
        assert_eq!(offsets(0, 3 * BLOCK_SIZE), [0, BLOCK_SIZE]);
        assert_eq!(
            offsets(3 * BLOCK_SIZE - 1, 3 * BLOCK_SIZE + 1),
            [BLOCK_SIZE, 3 * BLOCK_SIZE]
        );
        assert!(offsets(4 * BLOCK_SIZE, u64::MAX).is_empty());
    }

    proptest! {
        #[test]
        fn the_boundary_never_moves_back(
            sizes in prop::collection::vec(1u64..8, 1..40),
            trims in prop::collection::vec(0u64..(400 * BLOCK_SIZE), 1..20),
        ) {
            let mut index = BulkIndex::default();
            let mut offset = 0;
            for blocks in sizes {
                let size = blocks * BLOCK_SIZE;
                index.push(IndexedBulk { offset, size, last_record_offset: offset + size - 1 });
                offset += size;
            }

            let mut boundary = 0;
            let mut watermark = 0;
            for trim in trims {
                watermark = watermark.max(trim);
                let Some(next) = index.trim(watermark) else { break };

                prop_assert!(next >= boundary);
                prop_assert!(index.between(0, u64::MAX).all(|entry| entry.last_record_offset > watermark));
                boundary = next;
            }
        }
    }
}
