use std::io;

use md5::{Digest, Md5};
use s3stream_codec::wal_crc32;

use super::device::{BLOCK_SIZE, Buffer, Device};

const DEVICE_HEADER_MAGIC: u32 = 0x4457_414C;
const DEVICE_HEADER_VERSION: u32 = 1;
const DEVICE_HEADER_SIZE: usize = 64;
pub const SLOT_COUNT: u64 = 2;

const CRC_OFFSET: usize = DEVICE_HEADER_SIZE - 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceHeader {
    pub sequence: u64,
    pub cluster: u64,
    pub node_id: u32,
    pub epoch: u64,
    pub capacity: u64,
    pub start_offset: u64,
    pub trim_offset: i64,
}

impl DeviceHeader {
    pub fn create(
        device: &dyn Device,
        cluster: u64,
        node_id: u32,
        capacity: u64,
        start_offset: u64,
    ) -> io::Result<Self> {
        let first = Self {
            sequence: 0,
            cluster,
            node_id,
            epoch: 0,
            capacity,
            start_offset,
            trim_offset: start_offset as i64 - 1,
        };
        let second = first.next();

        first.store(device)?;
        second.store(device)?;
        Ok(second)
    }

    pub fn load(device: &dyn Device) -> io::Result<Option<Self>> {
        let mut slots = Buffer::zeroed(SLOT_COUNT * BLOCK_SIZE);
        device.read(0, &mut slots)?;
        let (first, second) = slots.split_at(BLOCK_SIZE as usize);

        Ok(Self::current(first, second))
    }

    pub fn store(&self, device: &dyn Device) -> io::Result<()> {
        device.write(self.position(), &self.marshal())
    }

    fn current(first: &[u8], second: &[u8]) -> Option<Self> {
        [first, second]
            .into_iter()
            .filter_map(Self::unmarshal)
            .max_by_key(|header| header.sequence)
    }

    fn position(&self) -> u64 {
        (self.sequence % SLOT_COUNT) * BLOCK_SIZE
    }

    pub fn opened(&self, epoch: u64) -> Self {
        Self {
            epoch,
            ..self.next()
        }
    }

    pub fn trimmed(&self, start_offset: u64, trim_offset: i64) -> Self {
        Self {
            start_offset: self.start_offset.max(start_offset),
            trim_offset: self.trim_offset.max(trim_offset),
            ..self.next()
        }
    }

    pub fn reset(&self, start_offset: u64) -> Self {
        self.trimmed(start_offset, start_offset as i64 - 1)
    }

    fn marshal(&self) -> Buffer {
        let mut block = Buffer::zeroed(BLOCK_SIZE);
        block[0..4].copy_from_slice(&DEVICE_HEADER_MAGIC.to_be_bytes());
        block[4..8].copy_from_slice(&DEVICE_HEADER_VERSION.to_be_bytes());
        block[8..16].copy_from_slice(&self.sequence.to_be_bytes());
        block[16..24].copy_from_slice(&self.cluster.to_be_bytes());
        block[24..28].copy_from_slice(&self.node_id.to_be_bytes());
        block[28..36].copy_from_slice(&self.epoch.to_be_bytes());
        block[36..44].copy_from_slice(&self.capacity.to_be_bytes());
        block[44..52].copy_from_slice(&self.start_offset.to_be_bytes());
        block[52..60].copy_from_slice(&self.trim_offset.to_be_bytes());

        let crc = wal_crc32(&block[..CRC_OFFSET]);
        block[CRC_OFFSET..DEVICE_HEADER_SIZE].copy_from_slice(&crc.to_be_bytes());
        block
    }

    fn unmarshal(block: &[u8]) -> Option<Self> {
        let bytes = block.get(..DEVICE_HEADER_SIZE)?;
        let magic = u32::from_be_bytes(bytes[0..4].try_into().ok()?);
        let version = u32::from_be_bytes(bytes[4..8].try_into().ok()?);
        let crc = u32::from_be_bytes(bytes[CRC_OFFSET..].try_into().ok()?);
        if magic != DEVICE_HEADER_MAGIC
            || version != DEVICE_HEADER_VERSION
            || crc != wal_crc32(&bytes[..CRC_OFFSET])
        {
            return None;
        }

        Some(Self {
            sequence: u64::from_be_bytes(bytes[8..16].try_into().ok()?),
            cluster: u64::from_be_bytes(bytes[16..24].try_into().ok()?),
            node_id: u32::from_be_bytes(bytes[24..28].try_into().ok()?),
            epoch: u64::from_be_bytes(bytes[28..36].try_into().ok()?),
            capacity: u64::from_be_bytes(bytes[36..44].try_into().ok()?),
            start_offset: u64::from_be_bytes(bytes[44..52].try_into().ok()?),
            trim_offset: i64::from_be_bytes(bytes[52..60].try_into().ok()?),
        })
    }

    fn next(&self) -> Self {
        Self {
            sequence: self.sequence + 1,
            ..*self
        }
    }
}

pub fn cluster_hash(cluster_id: &str) -> u64 {
    let digest = Md5::digest(cluster_id.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);

    u64::from_be_bytes(first)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use crate::testing::{FaultyDevice, garbage, reopened, stored_header};

    use super::*;

    const ZERO: [u8; BLOCK_SIZE as usize] = [0u8; BLOCK_SIZE as usize];

    fn header() -> DeviceHeader {
        DeviceHeader {
            sequence: 9,
            cluster: cluster_hash("cluster"),
            node_id: 3,
            epoch: 7,
            capacity: 1 << 30,
            start_offset: 8 * BLOCK_SIZE,
            trim_offset: 8 * BLOCK_SIZE as i64 - 1,
        }
    }

    fn device() -> FaultyDevice {
        FaultyDevice::new(16 * BLOCK_SIZE)
    }

    #[test]
    fn the_crc_follows_sixty_bytes_of_fields() {
        assert_eq!(CRC_OFFSET, 4 + 4 + 8 + 8 + 4 + 8 + 8 + 8 + 8);
    }

    #[test]
    fn a_header_is_one_block_with_zeros_after_the_crc() {
        let block = header().marshal();

        assert_eq!(block.len(), BLOCK_SIZE as usize);
        assert!(block[DEVICE_HEADER_SIZE..].iter().all(|byte| *byte == 0));
        assert_eq!(DeviceHeader::unmarshal(&block), Some(header()));
    }

    #[test]
    fn a_format_writes_both_slots_for_a_log_never_opened() {
        let device = device();

        let formatted =
            DeviceHeader::create(&device, 1, 2, 16 * BLOCK_SIZE, 64 * BLOCK_SIZE).unwrap();

        assert_eq!(device.writes(), 2);
        assert_eq!(formatted.epoch, 0);
        assert_eq!(formatted.start_offset, 64 * BLOCK_SIZE);
        assert_eq!(formatted.trim_offset, 64 * BLOCK_SIZE as i64 - 1);
        assert_eq!(DeviceHeader::load(&device).unwrap(), Some(formatted));
        let bytes = device.bytes();
        assert!(DeviceHeader::unmarshal(&bytes[..BLOCK_SIZE as usize]).is_some());
        assert!(DeviceHeader::unmarshal(&bytes[BLOCK_SIZE as usize..]).is_some());
    }

    #[test]
    fn a_format_at_offset_zero_has_no_trimmed_record() {
        let formatted = DeviceHeader::create(&device(), 1, 2, 16 * BLOCK_SIZE, 0).unwrap();

        assert_eq!(formatted.trim_offset, -1);
    }

    #[test]
    fn a_format_cut_short_still_leaves_a_valid_header() {
        let device = device();
        device.crash_at(1, vec![]);

        DeviceHeader::create(&device, 1, 2, 16 * BLOCK_SIZE, 64 * BLOCK_SIZE).unwrap_err();

        let loaded = stored_header(reopened(&device).as_ref());
        assert_eq!(loaded.sequence, 0);
        assert_eq!(loaded.start_offset, 64 * BLOCK_SIZE);
    }

    #[test]
    fn a_device_without_a_header_loads_none() {
        let blank = device();
        let other = garbage(16);

        assert_eq!(DeviceHeader::load(&blank).unwrap(), None);
        assert_eq!(DeviceHeader::load(other.as_ref()).unwrap(), None);
    }

    #[test]
    fn a_stored_header_goes_to_its_slot_and_is_loaded_when_current() {
        let device = device();
        let older = header();
        let newer = older.opened(8);

        older.store(&device).unwrap();
        newer.store(&device).unwrap();

        assert_ne!(newer.position(), older.position());
        assert_eq!(DeviceHeader::load(&device).unwrap(), Some(newer));
    }

    #[test]
    fn a_read_error_is_not_a_missing_header() {
        let device = device();
        header().store(&device).unwrap();
        device.fail_reads(true);

        assert!(DeviceHeader::load(&device).is_err());
    }

    #[test]
    fn successive_headers_alternate_slots() {
        let current = header();

        let next = current.opened(8);

        assert_ne!(next.position(), current.position());
        assert_eq!(next.opened(9).position(), current.position());
        assert_eq!(next.epoch, 8);
        assert_eq!(next.start_offset, current.start_offset);
    }

    #[test]
    fn a_reset_sets_the_trim_one_below_the_start() {
        let reset = header().reset(64 * BLOCK_SIZE);

        assert_eq!(reset.start_offset, 64 * BLOCK_SIZE);
        assert_eq!(reset.trim_offset, 64 * BLOCK_SIZE as i64 - 1);
    }

    #[test]
    fn the_higher_sequence_is_the_current_header() {
        let older = header();
        let newer = older.trimmed(9 * BLOCK_SIZE, 9 * BLOCK_SIZE as i64);

        assert_eq!(
            DeviceHeader::current(&newer.marshal(), &older.marshal()),
            Some(newer)
        );
        assert_eq!(
            DeviceHeader::current(&older.marshal(), &newer.marshal()),
            Some(newer)
        );
    }

    #[test]
    fn a_torn_slot_leaves_the_other_one_current() {
        let older = header();
        let mut torn = older
            .trimmed(9 * BLOCK_SIZE, 9 * BLOCK_SIZE as i64)
            .marshal();
        torn[30] ^= 0xFF;

        assert_eq!(DeviceHeader::current(&older.marshal(), &torn), Some(older));
        assert_eq!(DeviceHeader::current(&torn, &ZERO), None);
    }

    #[test]
    fn the_cluster_field_is_the_first_eight_md5_bytes() {
        assert_eq!(cluster_hash("cluster"), cluster_hash("cluster"));
        assert_ne!(cluster_hash("cluster"), cluster_hash("other"));
        assert_eq!(cluster_hash(""), 0xD41D_8CD9_8F00_B204);
    }

    proptest! {
        #[test]
        fn any_flipped_bit_in_the_header_invalidates_it(
            byte in 0usize..DEVICE_HEADER_SIZE,
            bit in 0u8..8,
        ) {
            let mut block = header().marshal();
            block[byte] ^= 1 << bit;

            prop_assert_eq!(DeviceHeader::unmarshal(&block), None);
        }

        #[test]
        fn a_header_round_trips(
            sequence in any::<u64>(),
            cluster in any::<u64>(),
            node_id in any::<u32>(),
            epoch in any::<u64>(),
            capacity in any::<u64>(),
            start_offset in any::<u64>(),
            trim_offset in any::<i64>(),
        ) {
            let header = DeviceHeader {
                sequence,
                cluster,
                node_id,
                epoch,
                capacity,
                start_offset,
                trim_offset,
            };

            prop_assert_eq!(DeviceHeader::unmarshal(&header.marshal()), Some(header));
        }

        #[test]
        fn offsets_never_decrease(
            trims in prop::collection::vec((0u64..(1 << 40), -1i64..(1 << 40)), 1..30),
        ) {
            let mut current = header();
            for (start_offset, trim_offset) in trims {
                let next = current.trimmed(start_offset, trim_offset);

                prop_assert!(next.start_offset >= current.start_offset);
                prop_assert!(next.trim_offset >= current.trim_offset);
                prop_assert_eq!(next.sequence, current.sequence + 1);
                current = next;
            }
        }
    }
}
