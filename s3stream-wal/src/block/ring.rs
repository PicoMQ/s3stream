use std::io;
use std::ops::Range;

use crate::bulk::BULK_HEADER_SIZE_V1;

use super::device::{BLOCK, Buffer, Device, align};
use super::header::SLOTS;

pub const RING_START: u64 = SLOTS * BLOCK;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ring {
    capacity: u64,
}

impl Ring {
    pub fn new(capacity: u64) -> Option<Self> {
        let aligned = capacity.is_multiple_of(BLOCK);
        let holds_a_block = capacity >= RING_START + BLOCK;

        (aligned && holds_a_block).then_some(Self { capacity })
    }

    pub fn fit(capacity: u64, device: &dyn Device) -> io::Result<Self> {
        Self::new(capacity)
            .filter(|ring| ring.capacity <= device.size())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "a capacity of {capacity} bytes does not fit a device of {} bytes",
                        device.size()
                    ),
                )
            })
    }

    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    pub fn size(&self) -> u64 {
        self.capacity - RING_START
    }

    pub fn position(&self, offset: u64) -> u64 {
        RING_START + offset % self.size()
    }

    pub fn ranges(&self, offset: u64, length: u64) -> (Range<u64>, Option<Range<u64>>) {
        let start = self.position(offset);
        let to_end = self.capacity - start;
        if length <= to_end {
            return (start..start + length, None);
        }

        let wrapped = RING_START..RING_START + (length - to_end);
        (start..self.capacity, Some(wrapped))
    }

    pub fn read(&self, device: &dyn Device, offset: u64, length: u64) -> io::Result<Buffer> {
        let mut buffer = Buffer::zeroed(length);
        let (first, second) = self.ranges(offset, buffer.len() as u64);
        let split = (first.end - first.start) as usize;

        device.read(first.start, &mut buffer[..split])?;
        if let Some(second) = second {
            device.read(second.start, &mut buffer[split..])?;
        }

        Ok(buffer)
    }

    pub fn write(&self, device: &dyn Device, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let (first, second) = self.ranges(offset, bytes.len() as u64);
        let split = (first.end - first.start) as usize;

        device.write(first.start, &bytes[..split])?;
        if let Some(second) = second {
            device.write(second.start, &bytes[split..])?;
        }

        Ok(())
    }

    pub fn free(&self, start_offset: u64, next_offset: u64) -> u64 {
        self.size() - (next_offset - start_offset)
    }

    pub fn next_lap(&self, start_offset: u64) -> u64 {
        start_offset + self.size()
    }
}

pub fn bulk_size(body_length: u64) -> u64 {
    align(BULK_HEADER_SIZE_V1 as u64 + body_length)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::super::memory::MemoryDevice;
    use super::*;

    #[test]
    fn a_ring_fits_a_device_at_least_as_large_as_its_capacity() {
        let device = MemoryDevice::new(RING_START + 4 * BLOCK);

        assert!(Ring::fit(RING_START + 4 * BLOCK, &device).is_ok());
        assert!(Ring::fit(RING_START + 2 * BLOCK, &device).is_ok());
        assert!(Ring::fit(RING_START + 5 * BLOCK, &device).is_err());
        assert!(Ring::fit(RING_START, &device).is_err());
    }

    #[test]
    fn a_bulk_is_its_header_and_body_rounded_up_to_a_block() {
        assert_eq!(bulk_size(1), BLOCK);
        assert_eq!(bulk_size(BLOCK - 48), BLOCK);
        assert_eq!(bulk_size(BLOCK - 47), 2 * BLOCK);
    }

    #[test]
    fn a_write_that_reaches_the_device_end_is_read_back_across_it() {
        let ring = Ring::new(RING_START + 4 * BLOCK).unwrap();
        let device = MemoryDevice::new(ring.capacity());
        let mut written = Buffer::zeroed(2 * BLOCK);
        written[..BLOCK as usize].fill(1);
        written[BLOCK as usize..].fill(2);

        ring.write(&device, 3 * BLOCK, &written).unwrap();

        let read = ring.read(&device, 3 * BLOCK, 2 * BLOCK).unwrap();
        let bytes = device.bytes();
        assert_eq!(&read[..], &written[..]);
        assert_eq!(bytes[(RING_START + 3 * BLOCK) as usize], 1);
        assert_eq!(bytes[RING_START as usize], 2);
        assert_eq!(device.writes(), 2);
    }

    fn ring() -> impl Strategy<Value = Ring> {
        (1u64..4096).prop_map(|blocks| Ring::new(RING_START + blocks * BLOCK).unwrap())
    }

    fn offset() -> impl Strategy<Value = u64> {
        0u64..(1 << 62)
    }

    #[test]
    fn a_capacity_must_be_whole_blocks_and_hold_one_ring_block() {
        assert!(Ring::new(RING_START + BLOCK).is_some());
        assert!(Ring::new(RING_START).is_none());
        assert!(Ring::new(RING_START + BLOCK + 1).is_none());
        assert!(Ring::new(0).is_none());
    }

    #[test]
    fn a_range_that_reaches_the_device_end_continues_at_the_ring_start() {
        let ring = Ring::new(RING_START + 4 * BLOCK).unwrap();

        let (first, second) = ring.ranges(3 * BLOCK, 2 * BLOCK);

        assert_eq!(first, RING_START + 3 * BLOCK..RING_START + 4 * BLOCK);
        assert_eq!(second, Some(RING_START..RING_START + BLOCK));
    }

    #[test]
    fn a_range_that_ends_at_the_device_end_is_not_split() {
        let ring = Ring::new(RING_START + 4 * BLOCK).unwrap();

        let (first, second) = ring.ranges(2 * BLOCK, 2 * BLOCK);

        assert_eq!(first, RING_START + 2 * BLOCK..ring.capacity());
        assert_eq!(second, None);
    }

    proptest! {
        #[test]
        fn a_position_lies_in_the_ring(ring in ring(), offset in offset()) {
            let position = ring.position(offset);

            prop_assert!(position >= RING_START);
            prop_assert!(position < ring.capacity());
        }

        #[test]
        fn an_aligned_offset_has_an_aligned_position(ring in ring(), block in 0u64..(1 << 50)) {
            prop_assert!(ring.position(block * BLOCK).is_multiple_of(BLOCK));
        }

        #[test]
        fn one_lap_later_is_the_same_position(ring in ring(), offset in offset()) {
            prop_assert_eq!(ring.position(offset + ring.size()), ring.position(offset));
        }

        #[test]
        fn ranges_cover_the_length_inside_the_ring(
            ring in ring(),
            offset in offset(),
            fraction in 0.0f64..=1.0,
        ) {
            let length = (ring.size() as f64 * fraction) as u64;

            let (first, second) = ring.ranges(offset, length);

            let covered = (first.end - first.start)
                + second.as_ref().map_or(0, |range| range.end - range.start);
            prop_assert_eq!(covered, length);
            prop_assert_eq!(first.start, ring.position(offset));
            prop_assert!(first.end <= ring.capacity());
            if let Some(second) = second {
                prop_assert_eq!(first.end, ring.capacity());
                prop_assert_eq!(second.start, RING_START);
                prop_assert!(second.end <= first.start);
            }
        }

        #[test]
        fn the_next_lap_is_the_same_position_past_every_offset_the_ring_could_hold(
            ring in ring(),
            block in 0u64..(1 << 50),
            held in 0u64..4096,
        ) {
            let start = block * BLOCK;
            let last_held = start + (held * BLOCK).min(ring.size() - BLOCK);

            let next = ring.next_lap(start);

            prop_assert!(next > last_held);
            prop_assert_eq!(ring.position(next), ring.position(start));
        }

        #[test]
        fn free_space_is_the_ring_minus_what_is_held(
            ring in ring(),
            start in offset(),
            fraction in 0.0f64..=1.0,
        ) {
            let held = (ring.size() as f64 * fraction) as u64;

            prop_assert_eq!(ring.free(start, start + held), ring.size() - held);
        }
    }
}
