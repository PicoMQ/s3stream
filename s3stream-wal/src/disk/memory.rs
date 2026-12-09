use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use super::device::{Device, check_range, floor_align};
use super::host::Host;

pub struct MemoryDevice {
    bytes: Mutex<Vec<u8>>,
}

impl MemoryDevice {
    pub fn new(size: u64) -> Self {
        Self::from_bytes(vec![0u8; floor_align(size) as usize])
    }

    pub(crate) fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(bytes),
        }
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> Vec<u8> {
        self.stored().clone()
    }

    fn stored(&self) -> MutexGuard<'_, Vec<u8>> {
        self.bytes.lock().expect("memory device poisoned")
    }
}

impl Device for MemoryDevice {
    fn size(&self) -> u64 {
        self.stored().len() as u64
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        let bytes = self.stored();
        check_range(bytes.len() as u64, position, buffer.len() as u64)?;

        let start = position as usize;
        buffer.copy_from_slice(&bytes[start..start + buffer.len()]);
        Ok(())
    }

    fn write(&self, position: u64, buffer: &[u8]) -> io::Result<()> {
        let mut bytes = self.stored();
        check_range(bytes.len() as u64, position, buffer.len() as u64)?;

        let start = position as usize;
        bytes[start..start + buffer.len()].copy_from_slice(buffer);
        Ok(())
    }
}

#[derive(Default)]
pub struct MemoryHost {
    attached: Mutex<HashMap<PathBuf, Arc<dyn Device>>>,
    process: Arc<Process>,
}

#[derive(Default)]
struct Process {
    exits: AtomicU64,
    exclusive: Mutex<HashSet<PathBuf>>,
}

impl Process {
    fn exclusive(&self) -> MutexGuard<'_, HashSet<PathBuf>> {
        self.exclusive.lock().expect("exclusive opens poisoned")
    }
}

impl MemoryHost {
    pub fn attach(&self, path: impl Into<PathBuf>, device: Arc<dyn Device>) {
        self.attached
            .lock()
            .expect("attachments poisoned")
            .insert(path.into(), device);
    }

    pub fn exit_process(&self) {
        self.process.exits.fetch_add(1, Ordering::SeqCst);
        self.process.exclusive().clear();
    }

    fn attached(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        self.attached
            .lock()
            .expect("attachments poisoned")
            .get(path)
            .cloned()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no device is attached at {}", path.display()),
                )
            })
    }
}

impl Host for MemoryHost {
    fn open_exclusive(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        let device = self.attached(path)?;
        let held = !self.process.exclusive().insert(path.to_owned());
        if held {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "the device is open in another process",
            ));
        }

        Ok(Arc::new(ExclusiveDevice {
            device,
            process: self.process.clone(),
            process_generation: self.process.exits.load(Ordering::SeqCst),
            path: path.to_owned(),
        }))
    }

    fn allocate(&self, path: &Path, size: u64) -> io::Result<()> {
        let mut attached = self.attached.lock().expect("attachments poisoned");
        if attached.contains_key(path) {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists));
        }
        attached.insert(path.to_owned(), Arc::new(MemoryDevice::new(size)));

        Ok(())
    }
}

struct ExclusiveDevice {
    device: Arc<dyn Device>,
    process: Arc<Process>,
    process_generation: u64,
    path: PathBuf,
}

impl ExclusiveDevice {
    fn check_open(&self) -> io::Result<()> {
        if self.process.exits.load(Ordering::SeqCst) != self.process_generation {
            return Err(io::Error::other(
                "the process that opened the device has exited",
            ));
        }

        Ok(())
    }
}

impl Device for ExclusiveDevice {
    fn size(&self) -> u64 {
        self.device.size()
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.check_open()?;

        self.device.read(position, buffer)
    }

    fn write(&self, position: u64, buffer: &[u8]) -> io::Result<()> {
        self.check_open()?;

        self.device.write(position, buffer)
    }
}

impl Drop for ExclusiveDevice {
    fn drop(&mut self) {
        if self.check_open().is_ok() {
            self.process.exclusive().remove(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::testing::{PATH, filled};

    use super::super::device::{BLOCK_SIZE, Buffer};
    use super::*;

    fn attached() -> MemoryHost {
        let host = MemoryHost::default();
        host.attach(PATH, Arc::new(MemoryDevice::new(8 * BLOCK_SIZE)));

        host
    }

    #[test]
    fn a_write_is_read_back_from_its_position() {
        let device = MemoryDevice::new(8 * BLOCK_SIZE);

        device.write(2 * BLOCK_SIZE, &filled(4, 2)).unwrap();

        let mut read = Buffer::zeroed(BLOCK_SIZE);
        device.read(3 * BLOCK_SIZE, &mut read).unwrap();
        assert!(read.iter().all(|byte| *byte == 4));
    }

    #[test]
    fn a_path_with_no_device_attached_does_not_open() {
        let host = MemoryHost::default();

        let missing = host.open_exclusive(Path::new(PATH)).err().unwrap();

        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn a_device_opens_once_until_it_is_closed() {
        let host = attached();
        let held = host.open_exclusive(Path::new(PATH)).unwrap();

        let beside = host.open_exclusive(Path::new(PATH)).err().unwrap();
        drop(held);
        let after = host.open_exclusive(Path::new(PATH));

        assert_eq!(beside.kind(), io::ErrorKind::ResourceBusy);
        assert!(after.is_ok());
    }

    #[test]
    fn an_exited_process_leaves_dead_handles_and_a_free_device() {
        let host = attached();
        let held = host.open_exclusive(Path::new(PATH)).unwrap();

        host.exit_process();
        let written = held.write(0, &filled(1, 1));
        let again = host.open_exclusive(Path::new(PATH));
        drop(held);
        let beside = host.open_exclusive(Path::new(PATH)).err().unwrap();

        assert!(written.is_err());
        assert!(again.is_ok());
        assert_eq!(beside.kind(), io::ErrorKind::ResourceBusy);
    }
}
