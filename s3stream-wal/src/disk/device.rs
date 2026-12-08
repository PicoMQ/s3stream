use std::io;
use std::ops::{Deref, DerefMut};

pub const BLOCK_SIZE: u64 = 4096;

pub fn ceil_align(length: u64) -> u64 {
    length.div_ceil(BLOCK_SIZE) * BLOCK_SIZE
}

pub fn floor_align(length: u64) -> u64 {
    length / BLOCK_SIZE * BLOCK_SIZE
}

pub trait Device: Send + Sync {
    fn size(&self) -> u64;

    fn read(&self, position: u64, bytes: &mut [u8]) -> io::Result<()>;

    fn write(&self, position: u64, bytes: &[u8]) -> io::Result<()>;
}

pub struct Buffer {
    bytes: Vec<u8>,
    start: usize,
    length: usize,
}

impl Buffer {
    pub fn zeroed(length: u64) -> Self {
        let block = BLOCK_SIZE as usize;
        let length = ceil_align(length) as usize;
        let bytes = vec![0u8; length + block];
        let start = bytes.as_ptr().align_offset(block);
        assert!(start < block, "a byte buffer can always be block aligned");

        Self {
            bytes,
            start,
            length,
        }
    }
}

impl Deref for Buffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes[self.start..self.start + self.length]
    }
}

impl DerefMut for Buffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[self.start..self.start + self.length]
    }
}

impl AsRef<[u8]> for Buffer {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

pub fn check_range(size: u64, position: u64, length: u64) -> io::Result<()> {
    if !position.is_multiple_of(BLOCK_SIZE) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("position {position} is not block aligned"),
        ));
    }
    if !length.is_multiple_of(BLOCK_SIZE) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("length {length} is not whole blocks"),
        ));
    }
    if position.checked_add(length).is_none_or(|end| end > size) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{length} bytes at position {position} exceed the device size {size}"),
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_is_block_aligned_whole_blocks_of_zeros() {
        for length in [
            0,
            1,
            BLOCK_SIZE - 1,
            BLOCK_SIZE,
            BLOCK_SIZE + 1,
            64 * BLOCK_SIZE,
        ] {
            let buffer = Buffer::zeroed(length);

            assert_eq!(buffer.len() as u64, ceil_align(length));
            assert_eq!(buffer.as_ptr().align_offset(BLOCK_SIZE as usize), 0);
            assert!(buffer.iter().all(|byte| *byte == 0));
        }
    }

    #[test]
    fn a_buffer_keeps_what_is_written_to_it() {
        let mut buffer = Buffer::zeroed(2 * BLOCK_SIZE);

        buffer[BLOCK_SIZE as usize] = 5;

        assert_eq!(buffer[BLOCK_SIZE as usize], 5);
        assert_eq!(buffer.iter().filter(|byte| **byte != 0).count(), 1);
    }

    #[test]
    fn check_range_rejects_overflowing_end() {
        let position = u64::MAX - BLOCK_SIZE + 1;
        let aligned = floor_align(position);

        let error = check_range(16 * BLOCK_SIZE, aligned, 2 * BLOCK_SIZE).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}
