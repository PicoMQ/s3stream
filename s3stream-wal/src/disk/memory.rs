use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use super::device::{BLOCK_SIZE, Device, check_range, floor_align};
use super::host::Host;

struct Crash {
    write_index: u64,
    landed: Vec<u64>,
}

pub struct MemoryDevice {
    state: Mutex<State>,
}

struct State {
    bytes: Vec<u8>,
    writes: u64,
    crash: Option<Crash>,
    crashed: bool,
    failing_reads: bool,
}

impl MemoryDevice {
    pub fn new(size: u64) -> Self {
        Self::from_bytes(vec![0u8; floor_align(size) as usize])
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self {
            state: Mutex::new(State {
                bytes,
                writes: 0,
                crash: None,
                crashed: false,
                failing_reads: false,
            }),
        }
    }

    pub fn bytes(&self) -> Vec<u8> {
        self.state().bytes.clone()
    }

    pub fn writes(&self) -> u64 {
        self.state().writes
    }

    pub fn crash_at(&self, write_index: u64, landed: Vec<u64>) {
        self.state().crash = Some(Crash {
            write_index,
            landed,
        });
    }

    pub fn fail_reads(&self, failing: bool) {
        self.state().failing_reads = failing;
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("memory device poisoned")
    }
}

impl State {
    fn write(&mut self, position: u64, buffer: &[u8]) -> io::Result<()> {
        check_range(self.bytes.len() as u64, position, buffer.len() as u64)?;
        if self.crashed {
            return Err(io::Error::other("the memory device crashed"));
        }

        let write_index = self.writes;
        self.writes += 1;

        let crash = self.crash.take_if(|crash| crash.write_index == write_index);
        let block = BLOCK_SIZE as usize;
        for (index, bytes) in buffer.chunks(block).enumerate() {
            let lands = crash
                .as_ref()
                .is_none_or(|crash| crash.landed.contains(&(index as u64)));
            if lands {
                let start = position as usize + index * block;
                self.bytes[start..start + block].copy_from_slice(bytes);
            }
        }

        if crash.is_some() {
            self.crashed = true;
            return Err(io::Error::other("the memory device crashed"));
        }
        Ok(())
    }
}

impl Device for MemoryDevice {
    fn size(&self) -> u64 {
        self.state().bytes.len() as u64
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        let state = self.state();
        check_range(state.bytes.len() as u64, position, buffer.len() as u64)?;
        if state.crashed || state.failing_reads {
            return Err(io::Error::other("the memory device failed a read"));
        }

        let start = position as usize;
        let end = start + buffer.len();
        buffer.copy_from_slice(&state.bytes[start..end]);
        Ok(())
    }

    fn write(&self, position: u64, buffer: &[u8]) -> io::Result<()> {
        self.state().write(position, buffer)
    }
}

#[derive(Default)]
pub struct MemoryHost {
    attached: Mutex<HashMap<PathBuf, Arc<MemoryDevice>>>,
    process: Arc<Process>,
}

#[derive(Default)]
struct Process {
    exits: AtomicU64,
    exclusive: Mutex<HashSet<PathBuf>>,
}

struct Handle {
    device: Arc<MemoryDevice>,
    process: Arc<Process>,
    opened_after: u64,
}

impl Handle {
    fn check_open(&self) -> io::Result<()> {
        if self.process.exits.load(Ordering::SeqCst) != self.opened_after {
            return Err(io::Error::other(
                "the process that opened the device has exited",
            ));
        }

        Ok(())
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.check_open()?;

        self.device.read(position, buffer)
    }
}

impl Process {
    fn exclusive(&self) -> MutexGuard<'_, HashSet<PathBuf>> {
        self.exclusive.lock().expect("exclusive opens poisoned")
    }
}

impl MemoryHost {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn attach(&self, path: impl Into<PathBuf>, device: Arc<MemoryDevice>) {
        self.attached
            .lock()
            .expect("attachments poisoned")
            .insert(path.into(), device);
    }

    pub fn exit_process(&self) {
        self.process.exits.fetch_add(1, Ordering::SeqCst);
        self.process.exclusive().clear();
    }

    fn attached(&self, path: &Path) -> io::Result<Arc<MemoryDevice>> {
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

    fn handle(&self, path: &Path) -> io::Result<Handle> {
        Ok(Handle {
            device: self.attached(path)?,
            process: self.process.clone(),
            opened_after: self.process.exits.load(Ordering::SeqCst),
        })
    }
}

impl Host for MemoryHost {
    fn open_exclusive(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        let handle = self.handle(path)?;
        let held = !self.process.exclusive().insert(path.to_owned());
        if held {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "the device is open in another process",
            ));
        }

        Ok(Arc::new(ExclusiveDevice {
            handle,
            path: path.to_owned(),
        }))
    }
}

struct ExclusiveDevice {
    handle: Handle,
    path: PathBuf,
}

impl Device for ExclusiveDevice {
    fn size(&self) -> u64 {
        self.handle.device.size()
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.handle.read(position, buffer)
    }

    fn write(&self, position: u64, buffer: &[u8]) -> io::Result<()> {
        self.handle.check_open()?;

        self.handle.device.write(position, buffer)
    }
}

impl Drop for ExclusiveDevice {
    fn drop(&mut self) {
        if self.handle.check_open().is_ok() {
            self.handle.process.exclusive().remove(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::testing::{PATH, filled, host, reopened};

    use super::super::device::Buffer;
    use super::*;

    fn block(device: &MemoryDevice, index: u64) -> u8 {
        device.bytes()[(index * BLOCK_SIZE) as usize]
    }

    #[test]
    fn a_write_is_read_back_from_its_position() {
        let device = MemoryDevice::new(8 * BLOCK_SIZE);

        device.write(2 * BLOCK_SIZE, &filled(4, 2)).unwrap();

        let mut read = Buffer::zeroed(BLOCK_SIZE);
        device.read(3 * BLOCK_SIZE, &mut read).unwrap();
        assert!(read.iter().all(|byte| *byte == 4));
        assert_eq!(device.writes(), 1);
    }

    #[test]
    fn a_crash_lands_only_the_chosen_blocks_of_that_write() {
        let device = MemoryDevice::new(8 * BLOCK_SIZE);
        device.write(0, &filled(1, 1)).unwrap();
        device.crash_at(1, vec![0, 2]);

        let torn = device.write(BLOCK_SIZE, &filled(2, 3));

        assert!(torn.is_err());
        assert_eq!(
            [0, 1, 2, 3].map(|index| block(&device, index)),
            [1, 2, 0, 2]
        );
    }

    #[test]
    fn nothing_is_written_or_read_after_a_crash() {
        let device = MemoryDevice::new(8 * BLOCK_SIZE);
        device.crash_at(0, vec![]);
        device.write(0, &filled(1, 1)).unwrap_err();

        assert!(device.write(BLOCK_SIZE, &filled(2, 1)).is_err());
        assert!(device.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_err());
        assert!(device.bytes().iter().all(|byte| *byte == 0));
    }

    #[test]
    fn the_bytes_of_a_crashed_device_open_as_a_new_one() {
        let device = MemoryDevice::new(8 * BLOCK_SIZE);
        device.write(0, &filled(3, 1)).unwrap();
        device.crash_at(1, vec![]);
        device.write(BLOCK_SIZE, &filled(4, 1)).unwrap_err();

        let reopened = reopened(&device);

        let mut read = Buffer::zeroed(2 * BLOCK_SIZE);
        reopened.read(0, &mut read).unwrap();
        assert!(read[..BLOCK_SIZE as usize].iter().all(|byte| *byte == 3));
        assert!(read[BLOCK_SIZE as usize..].iter().all(|byte| *byte == 0));
    }

    #[test]
    fn failing_reads_can_be_switched_on_and_off() {
        let device = MemoryDevice::new(8 * BLOCK_SIZE);
        device.fail_reads(true);

        assert!(device.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_err());

        device.fail_reads(false);
        assert!(device.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_ok());
    }

    #[test]
    fn a_path_with_no_device_attached_does_not_open() {
        let host = MemoryHost::new();

        let missing = host.open_exclusive(Path::new(PATH)).err().unwrap();

        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn a_device_opens_for_writing_once_per_host_until_it_is_closed() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        let (first, second) = (host(&device), host(&device));
        let held = first.open_exclusive(Path::new(PATH)).unwrap();

        let beside = first.open_exclusive(Path::new(PATH)).err().unwrap();
        let elsewhere = second.open_exclusive(Path::new(PATH));
        drop(held);
        let after = first.open_exclusive(Path::new(PATH));

        assert_eq!(beside.kind(), io::ErrorKind::ResourceBusy);
        assert!(elsewhere.is_ok());
        assert!(after.is_ok());
    }

    #[test]
    fn an_exited_process_leaves_dead_handles_and_a_free_device() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        let host = host(&device);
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
