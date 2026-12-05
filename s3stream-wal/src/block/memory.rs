use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use super::device::{
    BLOCK_SIZE, CommandStatus, Device, PersistentReservation, check_range, floor_align,
};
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
    registrants: Registrants,
}

#[derive(Default)]
struct Registrants {
    keys: BTreeMap<u32, u64>,
    reserved: bool,
}

impl Registrants {
    fn admits(&self, host: u32) -> bool {
        !self.reserved || self.keys.contains_key(&host)
    }

    fn hold(&mut self, host: u32, key: u64, accepted: bool) -> CommandStatus {
        if !accepted {
            return CommandStatus::Conflict;
        }

        self.keys.insert(host, key);
        CommandStatus::Accepted
    }

    fn register(&mut self, host: u32, key: u64) -> CommandStatus {
        let current = self.keys.get(&host).copied();

        self.hold(host, key, current.is_none_or(|current| current == key))
    }

    fn replace(&mut self, host: u32, key: u64) -> CommandStatus {
        let current = self.keys.get(&host).copied();

        self.hold(host, key, current.is_some())
    }

    fn reregister(&mut self, host: u32, key: u64) -> CommandStatus {
        let current = self.keys.get(&host).copied();

        self.hold(host, key, current == Some(key))
    }

    fn reserve(&mut self, host: u32, key: u64) -> CommandStatus {
        if self.keys.get(&host) != Some(&key) {
            return CommandStatus::Conflict;
        }

        self.reserved = true;
        CommandStatus::Accepted
    }

    fn preempt_abort(&mut self, host: u32, own_key: u64, victim_key: u64) -> CommandStatus {
        if self.keys.get(&host) != Some(&own_key) {
            return CommandStatus::Conflict;
        }

        let before = self.keys.len();
        self.keys.retain(|_, key| *key != victim_key);
        if self.keys.len() == before {
            return CommandStatus::Conflict;
        }
        CommandStatus::Accepted
    }

    fn remove(&mut self, host: u32) {
        self.keys.remove(&host);
        if self.keys.is_empty() {
            self.reserved = false;
        }
    }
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
                registrants: Registrants::default(),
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

    fn write_from(&self, host: u32, position: u64, buffer: &[u8]) -> io::Result<()> {
        let mut state = self.state();
        if !state.registrants.admits(host) {
            return Err(io::Error::other(
                "the host is not registered on the reserved device",
            ));
        }

        state.write(position, buffer)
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

pub struct MemoryHost {
    id: u32,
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
    host: u32,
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
    pub fn new(id: u32) -> Self {
        Self {
            id,
            attached: Mutex::new(HashMap::new()),
            process: Arc::new(Process::default()),
        }
    }

    pub fn attach(&self, path: impl Into<PathBuf>, device: Arc<MemoryDevice>) {
        self.attached
            .lock()
            .expect("attachments poisoned")
            .insert(path.into(), device);
    }

    pub fn registration(&self, path: &Path) -> io::Result<Option<u64>> {
        let device = self.attached(path)?;
        let key = device.state().registrants.keys.get(&self.id).copied();

        Ok(key)
    }

    pub fn can_write(&self, path: &Path) -> io::Result<bool> {
        let device = self.attached(path)?;
        let admitted = device.state().registrants.admits(self.id);

        Ok(admitted)
    }

    pub fn controller_reset(&self, path: &Path) -> io::Result<()> {
        self.attached(path)?.state().registrants.remove(self.id);

        Ok(())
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
            host: self.id,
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

    fn open_read_only(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        Ok(Arc::new(ReadOnlyDevice(self.handle(path)?)))
    }

    fn open_reservation(&self, path: &Path) -> io::Result<Arc<dyn PersistentReservation>> {
        Ok(Arc::new(MemoryReservation(self.handle(path)?)))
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

        self.handle
            .device
            .write_from(self.handle.host, position, buffer)
    }
}

impl Drop for ExclusiveDevice {
    fn drop(&mut self) {
        if self.handle.check_open().is_ok() {
            self.handle.process.exclusive().remove(&self.path);
        }
    }
}

struct ReadOnlyDevice(Handle);

impl Device for ReadOnlyDevice {
    fn size(&self) -> u64 {
        self.0.device.size()
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.0.read(position, buffer)
    }

    fn write(&self, _: u64, _: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the device is open read only",
        ))
    }
}

struct MemoryReservation(Handle);

impl MemoryReservation {
    fn command(
        &self,
        apply: impl FnOnce(&mut Registrants, u32) -> CommandStatus,
    ) -> io::Result<CommandStatus> {
        self.0.check_open()?;
        let mut state = self.0.device.state();

        Ok(apply(&mut state.registrants, self.0.host))
    }
}

impl PersistentReservation for MemoryReservation {
    fn register(&self, key: u64) -> io::Result<CommandStatus> {
        self.command(|registrants, host| registrants.register(host, key))
    }

    fn replace(&self, key: u64) -> io::Result<CommandStatus> {
        self.command(|registrants, host| registrants.replace(host, key))
    }

    fn reregister(&self, key: u64) -> io::Result<CommandStatus> {
        self.command(|registrants, host| registrants.reregister(host, key))
    }

    fn reserve(&self, key: u64) -> io::Result<CommandStatus> {
        self.command(|registrants, host| registrants.reserve(host, key))
    }

    fn preempt_abort(&self, own_key: u64, victim_key: u64) -> io::Result<CommandStatus> {
        self.command(|registrants, host| registrants.preempt_abort(host, own_key, victim_key))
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
        let host = MemoryHost::new(1);

        let missing = host.open_exclusive(Path::new(PATH)).err().unwrap();

        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn a_device_opens_for_writing_once_per_host_until_it_is_closed() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        let (first, second) = (host(1, &device), host(2, &device));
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
    fn a_reserved_device_takes_writes_only_from_registered_hosts_and_reads_from_all() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        let (first, second) = (host(1, &device), host(2, &device));
        let registered = first.open_exclusive(Path::new(PATH)).unwrap();
        let stranger = second.open_exclusive(Path::new(PATH)).unwrap();
        let reservation = first.open_reservation(Path::new(PATH)).unwrap();

        let before = stranger.write(0, &filled(1, 1));
        reservation.register(7).unwrap();
        reservation.reserve(7).unwrap();
        let refused = stranger.write(0, &filled(2, 1));
        let accepted = registered.write(BLOCK_SIZE, &filled(3, 1));

        assert!(before.is_ok());
        assert!(refused.is_err());
        assert!(accepted.is_ok());
        assert!(stranger.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_ok());
        assert_eq!([0, 1].map(|index| block(&device, index)), [1, 3]);
    }

    #[test]
    fn a_read_only_open_reads_and_never_writes() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        device.write(0, &filled(5, 1)).unwrap();
        let reader = host(1, &device).open_read_only(Path::new(PATH)).unwrap();

        let mut read = Buffer::zeroed(BLOCK_SIZE);
        reader.read(0, &mut read).unwrap();
        let written = reader.write(0, &filled(6, 1)).err().unwrap();

        assert!(read.iter().all(|byte| *byte == 5));
        assert_eq!(written.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(block(&device, 0), 5);
    }

    #[test]
    fn a_controller_reset_removes_only_that_hosts_registration() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        let (first, second) = (host(1, &device), host(2, &device));
        for (host, key) in [(&first, 7), (&second, 8)] {
            let reservation = host.open_reservation(Path::new(PATH)).unwrap();
            reservation.register(key).unwrap();
            reservation.reserve(key).unwrap();
        }

        first.controller_reset(Path::new(PATH)).unwrap();

        assert_eq!(first.registration(Path::new(PATH)).unwrap(), None);
        assert_eq!(second.registration(Path::new(PATH)).unwrap(), Some(8));
        assert!(!first.can_write(Path::new(PATH)).unwrap());
    }

    #[test]
    fn an_exited_process_leaves_dead_handles_a_free_device_and_its_registration() {
        let device = Arc::new(MemoryDevice::new(8 * BLOCK_SIZE));
        let host = host(1, &device);
        let held = host.open_exclusive(Path::new(PATH)).unwrap();
        let reservation = host.open_reservation(Path::new(PATH)).unwrap();
        reservation.register(7).unwrap();

        host.exit_process();
        let written = held.write(0, &filled(1, 1));
        let commanded = reservation.reregister(7);
        let again = host.open_exclusive(Path::new(PATH));
        drop(held);
        let beside = host.open_exclusive(Path::new(PATH)).err().unwrap();

        assert!(written.is_err());
        assert!(commanded.is_err());
        assert!(again.is_ok());
        assert_eq!(beside.kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(host.registration(Path::new(PATH)).unwrap(), Some(7));
    }
}
