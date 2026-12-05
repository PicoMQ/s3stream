use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Seek, SeekFrom};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, FileTypeExt, OpenOptionsExt};
use std::path::Path;
use std::sync::Arc;

use super::device::{CommandStatus, Device, PersistentReservation, check_range, floor_align};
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

    pub fn open_read_only(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECT)
            .open(path)?;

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

const WRITE_EXCLUSIVE_ALL_REGISTRANTS: u32 = 5;
const IGNORE_KEY: u32 = 1;
const RESERVATION_CONFLICT: i32 = 0x18;

const REGISTER: u64 = request(200, size_of::<RegisterArgument>());
const RESERVE: u64 = request(201, size_of::<ReserveArgument>());
const PREEMPT_ABORT: u64 = request(204, size_of::<PreemptArgument>());

#[repr(C)]
struct RegisterArgument {
    old_key: u64,
    new_key: u64,
    flags: u32,
    pad: u32,
}

#[repr(C)]
struct ReserveArgument {
    key: u64,
    kind: u32,
    flags: u32,
}

#[repr(C)]
struct PreemptArgument {
    old_key: u64,
    new_key: u64,
    kind: u32,
    flags: u32,
}

const fn request(number: u64, size: usize) -> u64 {
    (1 << 30) | ((size as u64) << 16) | ((b'p' as u64) << 8) | number
}

#[allow(unsafe_code)]
fn command<T>(file: &File, request: u64, argument: &T) -> io::Result<CommandStatus> {
    let status = unsafe { libc::ioctl(file.as_raw_fd(), request as _, argument as *const T) };

    match status {
        0 => Ok(CommandStatus::Accepted),
        RESERVATION_CONFLICT => Ok(CommandStatus::Conflict),
        status if status < 0 => Err(io::Error::last_os_error()),
        status => Err(io::Error::other(format!(
            "the device refused a reservation command with status {status:#x}"
        ))),
    }
}

fn register(file: &File, old_key: u64, new_key: u64, flags: u32) -> io::Result<CommandStatus> {
    let argument = RegisterArgument {
        old_key,
        new_key,
        flags,
        pad: 0,
    };

    command(file, REGISTER, &argument)
}

pub struct LinuxReservation {
    file: File,
}

impl LinuxReservation {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;

        Ok(Self { file })
    }
}

impl PersistentReservation for LinuxReservation {
    fn register(&self, key: u64) -> io::Result<CommandStatus> {
        register(&self.file, 0, key, 0)
    }

    fn replace(&self, key: u64) -> io::Result<CommandStatus> {
        register(&self.file, key, key, IGNORE_KEY)
    }

    fn reregister(&self, key: u64) -> io::Result<CommandStatus> {
        register(&self.file, key, key, 0)
    }

    fn reserve(&self, key: u64) -> io::Result<CommandStatus> {
        let argument = ReserveArgument {
            key,
            kind: WRITE_EXCLUSIVE_ALL_REGISTRANTS,
            flags: 0,
        };

        command(&self.file, RESERVE, &argument)
    }

    fn preempt_abort(&self, own_key: u64, victim_key: u64) -> io::Result<CommandStatus> {
        let argument = PreemptArgument {
            old_key: own_key,
            new_key: victim_key,
            kind: WRITE_EXCLUSIVE_ALL_REGISTRANTS,
            flags: 0,
        };

        command(&self.file, PREEMPT_ABORT, &argument)
    }
}

pub struct LinuxHost;

impl Host for LinuxHost {
    fn open_exclusive(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        Ok(Arc::new(RawDevice::open_exclusive(path)?))
    }

    fn open_read_only(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        Ok(Arc::new(RawDevice::open_read_only(path)?))
    }

    fn open_reservation(&self, path: &Path) -> io::Result<Arc<dyn PersistentReservation>> {
        Ok(Arc::new(LinuxReservation::open(path)?))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::testing::{DeviceFile, filled};

    use super::super::device::{BLOCK_SIZE, Buffer};
    use super::super::reservation::BlockReservationService;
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
    fn a_read_only_open_reads_beside_the_writer_and_cannot_write() {
        let file = DeviceFile::new("readonly", 16);
        let writer = RawDevice::open_exclusive(file.path()).unwrap();
        writer.write(BLOCK_SIZE, &filled(9, 1)).unwrap();

        let reader = RawDevice::open_read_only(file.path()).unwrap();

        let mut read = Buffer::zeroed(BLOCK_SIZE);
        reader.read(BLOCK_SIZE, &mut read).unwrap();
        assert!(read.iter().all(|byte| *byte == 9));
        assert!(reader.write(BLOCK_SIZE, &filled(1, 1)).is_err());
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

    #[test]
    fn the_requests_match_the_kernel_numbers() {
        assert_eq!(size_of::<RegisterArgument>(), 24);
        assert_eq!(size_of::<ReserveArgument>(), 16);
        assert_eq!(size_of::<PreemptArgument>(), 24);
        assert_eq!(REGISTER, 0x4018_70C8);
        assert_eq!(RESERVE, 0x4010_70C9);
        assert_eq!(PREEMPT_ABORT, 0x4018_70CC);
    }

    #[test]
    fn a_peer_opens_a_device_beside_its_owner_and_a_file_takes_no_reservation() {
        let file = DeviceFile::new("peer", 16);
        let _owner = RawDevice::open_exclusive(file.path()).unwrap();

        let reservation = Arc::new(LinuxReservation::open(file.path()).unwrap());
        let peer = BlockReservationService::new(reservation, "cluster", 2, 1, Duration::ZERO);

        assert!(peer.join().is_err());
    }
}
