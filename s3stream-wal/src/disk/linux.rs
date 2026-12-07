use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Seek, SeekFrom};
use std::os::unix::fs::{FileExt, FileTypeExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::device::{Device, check_range, floor_align};
use super::host::Host;

pub struct RawDevice {
    file: File,
    size: u64,
}

impl RawDevice {
    pub fn open_exclusive(path: &Path) -> io::Result<Self> {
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

    fn sized(file: File) -> io::Result<Self> {
        let end = (&file).seek(SeekFrom::End(0))?;
        let size = floor_align(end);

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

pub struct LinuxHost;

impl Host for LinuxHost {
    fn open_exclusive(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        Ok(Arc::new(RawDevice::open_exclusive(path)?))
    }

    fn allocate(&self, path: &Path, size: u64) -> io::Result<()> {
        let pending = pending(path);
        let file = File::create(&pending)?;
        let allocated = rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, size)
            .map_err(io::Error::from)
            .and_then(|()| file.sync_all())
            .and_then(|()| std::fs::hard_link(&pending, path));
        std::fs::remove_file(&pending)?;
        allocated?;

        File::open(directory(path))?.sync_all()
    }
}

fn pending(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".allocating");

    PathBuf::from(name)
}

fn directory(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[cfg(test)]
mod tests {
    use crate::testing::{DeviceFile, filled};

    use super::super::device::{BLOCK_SIZE, Buffer};
    use super::*;

    #[test]
    fn a_write_is_read_back_from_its_position() {
        let file = DeviceFile::new("roundtrip", 16);
        let device = RawDevice::open_exclusive(file.path()).unwrap();

        device.write(3 * BLOCK_SIZE, &filled(7, 2)).unwrap();

        let mut read = Buffer::zeroed(4 * BLOCK_SIZE);
        device.read(2 * BLOCK_SIZE, &mut read).unwrap();
        assert!(read[..BLOCK_SIZE as usize].iter().all(|byte| *byte == 0));
        assert!(
            read[BLOCK_SIZE as usize..3 * BLOCK_SIZE as usize]
                .iter()
                .all(|byte| *byte == 7)
        );
        assert!(
            read[3 * BLOCK_SIZE as usize..]
                .iter()
                .all(|byte| *byte == 0)
        );
    }

    #[test]
    fn the_size_is_whole_blocks() {
        let file = DeviceFile::new("size", 16);
        File::options()
            .write(true)
            .open(file.path())
            .unwrap()
            .set_len(16 * BLOCK_SIZE + 100)
            .unwrap();

        let device = RawDevice::open_exclusive(file.path()).unwrap();

        assert_eq!(device.size(), 16 * BLOCK_SIZE);
    }

    #[test]
    fn a_second_exclusive_open_is_busy() {
        let file = DeviceFile::new("exclusive", 16);
        let _first = RawDevice::open_exclusive(file.path()).unwrap();

        let second = RawDevice::open_exclusive(file.path()).err().unwrap();

        assert_eq!(second.kind(), io::ErrorKind::ResourceBusy);
    }

    #[test]
    fn a_file_is_allocated_to_its_full_size() {
        use std::os::unix::fs::MetadataExt;

        let file = DeviceFile::absent("allocated");
        let size = 64 * BLOCK_SIZE;

        LinuxHost.allocate(file.path(), size).unwrap();

        let metadata = std::fs::metadata(file.path()).unwrap();
        assert_eq!(metadata.len(), size);
        assert!(metadata.blocks() * 512 >= size);
        assert!(!pending(file.path()).exists());
    }

    #[test]
    fn an_allocation_does_not_replace_a_file() {
        let file = DeviceFile::new("kept", 16);
        let before = std::fs::metadata(file.path()).unwrap().len();

        let refused = LinuxHost.allocate(file.path(), BLOCK_SIZE).err().unwrap();

        assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::metadata(file.path()).unwrap().len(), before);
        assert!(!pending(file.path()).exists());
    }

    #[test]
    fn io_outside_the_device_or_off_a_block_is_invalid() {
        let file = DeviceFile::new("bounds", 4);
        let device = RawDevice::open_exclusive(file.path()).unwrap();

        let beyond = device.write(device.size(), &filled(1, 1)).err().unwrap();
        let unaligned = device.write(100, &filled(1, 1)).err().unwrap();

        assert_eq!(beyond.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(unaligned.kind(), io::ErrorKind::InvalidInput);
    }
}
