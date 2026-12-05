use std::io;
use std::ops::{Deref, DerefMut};

pub const BLOCK: u64 = 4096;

pub fn align(length: u64) -> u64 {
    length.div_ceil(BLOCK) * BLOCK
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
        let block = BLOCK as usize;
        let length = align(length) as usize;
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
    if !position.is_multiple_of(BLOCK) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("position {position} is not block aligned"),
        ));
    }
    if !length.is_multiple_of(BLOCK) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("length {length} is not whole blocks"),
        ));
    }
    if position + length > size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{length} bytes at position {position} exceed the device size {size}"),
        ));
    }

    Ok(())
}

#[cfg(target_os = "linux")]
pub use raw::RawDevice;

#[cfg(target_os = "linux")]
mod raw {
    use std::fs::{File, OpenOptions, TryLockError};
    use std::io::{self, Seek, SeekFrom};
    use std::os::unix::fs::{FileExt, FileTypeExt, OpenOptionsExt};
    use std::path::Path;

    use super::{BLOCK, Device, check_range};

    pub struct RawDevice {
        file: File,
        size: u64,
    }

    impl RawDevice {
        pub fn open(path: &Path) -> io::Result<Self> {
            let block_device = std::fs::metadata(path)?.file_type().is_block_device();
            let exclusive = if block_device { libc::O_EXCL } else { 0 };

            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_DIRECT | libc::O_DSYNC | exclusive)
                .open(path)?;
            if !block_device {
                lock(&file)?;
            }

            Self::sized(file)
        }

        pub fn open_read_only(path: &Path) -> io::Result<Self> {
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECT)
                .open(path)?;

            Self::sized(file)
        }

        fn sized(file: File) -> io::Result<Self> {
            let end = (&file).seek(SeekFrom::End(0))?;
            let size = end / BLOCK * BLOCK;

            Ok(Self { file, size })
        }
    }

    impl Device for RawDevice {
        fn size(&self) -> u64 {
            self.size
        }

        fn read(&self, position: u64, bytes: &mut [u8]) -> io::Result<()> {
            check_range(self.size, position, bytes.len() as u64)?;

            self.file.read_exact_at(bytes, position)
        }

        fn write(&self, position: u64, bytes: &[u8]) -> io::Result<()> {
            check_range(self.size, position, bytes.len() as u64)?;

            self.file.write_all_at(bytes, position)
        }
    }

    fn lock(file: &File) -> io::Result<()> {
        match file.try_lock() {
            Ok(()) => Ok(()),
            Err(TryLockError::WouldBlock) => Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "the device is open in another process",
            )),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    #[cfg(test)]
    mod tests {
        use crate::testing::{DeviceFile, filled};

        use super::super::Buffer;
        use super::*;

        #[test]
        fn a_write_is_read_back_from_its_position() {
            let file = DeviceFile::new("roundtrip", 16);
            let device = RawDevice::open(file.path()).unwrap();

            device.write(3 * BLOCK, &filled(7, 2)).unwrap();

            let mut read = Buffer::zeroed(4 * BLOCK);
            device.read(2 * BLOCK, &mut read).unwrap();
            assert!(read[..BLOCK as usize].iter().all(|byte| *byte == 0));
            assert!(
                read[BLOCK as usize..3 * BLOCK as usize]
                    .iter()
                    .all(|byte| *byte == 7)
            );
            assert!(read[3 * BLOCK as usize..].iter().all(|byte| *byte == 0));
        }

        #[test]
        fn the_size_is_whole_blocks() {
            let file = DeviceFile::new("size", 16);
            File::options()
                .write(true)
                .open(file.path())
                .unwrap()
                .set_len(16 * BLOCK + 100)
                .unwrap();

            let device = RawDevice::open(file.path()).unwrap();

            assert_eq!(device.size(), 16 * BLOCK);
        }

        #[test]
        fn a_second_open_for_writing_is_refused() {
            let file = DeviceFile::new("exclusive", 16);
            let _first = RawDevice::open(file.path()).unwrap();

            let second = RawDevice::open(file.path()).err().unwrap();

            assert_eq!(second.kind(), io::ErrorKind::ResourceBusy);
        }

        #[test]
        fn a_read_only_open_reads_beside_the_writer_and_cannot_write() {
            let file = DeviceFile::new("readonly", 16);
            let writer = RawDevice::open(file.path()).unwrap();
            writer.write(BLOCK, &filled(9, 1)).unwrap();

            let reader = RawDevice::open_read_only(file.path()).unwrap();

            let mut read = Buffer::zeroed(BLOCK);
            reader.read(BLOCK, &mut read).unwrap();
            assert!(read.iter().all(|byte| *byte == 9));
            assert!(reader.write(BLOCK, &filled(1, 1)).is_err());
        }

        #[test]
        fn io_outside_the_device_or_off_a_block_is_refused() {
            let file = DeviceFile::new("bounds", 4);
            let device = RawDevice::open(file.path()).unwrap();

            let beyond = device.write(device.size(), &filled(1, 1)).err().unwrap();
            let unaligned = device.write(100, &filled(1, 1)).err().unwrap();

            assert_eq!(beyond.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(unaligned.kind(), io::ErrorKind::InvalidInput);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_is_block_aligned_whole_blocks_of_zeros() {
        for length in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 64 * BLOCK] {
            let buffer = Buffer::zeroed(length);

            assert_eq!(buffer.len() as u64, align(length));
            assert_eq!(buffer.as_ptr().align_offset(BLOCK as usize), 0);
            assert!(buffer.iter().all(|byte| *byte == 0));
        }
    }

    #[test]
    fn a_buffer_keeps_what_is_written_to_it() {
        let mut buffer = Buffer::zeroed(2 * BLOCK);

        buffer[BLOCK as usize] = 5;

        assert_eq!(buffer[BLOCK as usize], 5);
        assert_eq!(buffer.iter().filter(|byte| **byte != 0).count(), 1);
    }
}
