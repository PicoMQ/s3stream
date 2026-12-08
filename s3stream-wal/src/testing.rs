use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures::StreamExt;

use s3stream_codec::StreamRecordBatch;

use crate::bulk::BULK_HEADER_SIZE_V1;
use crate::disk::device::{BLOCK_SIZE, Buffer, Device, check_range};
use crate::disk::header::DeviceHeader;
use crate::disk::index::BulkIndex;
use crate::disk::memory::{MemoryDevice, MemoryHost};
use crate::disk::recover::Scan;
use crate::disk::ring::{RING_START, Ring};
use crate::{RecoverResult, WriteAheadLog};

pub const JAVA_NAMESPACE: &str = "_kafka_";
pub const PATH: &str = "/dev/wal";
pub const NODE: u32 = 3;
pub const START: u64 = 40 * BLOCK_SIZE;
pub const BULK_HEADER: u64 = BULK_HEADER_SIZE_V1 as u64;

pub struct FaultyDevice {
    memory: MemoryDevice,
    faults: Mutex<Faults>,
}

#[derive(Default)]
struct Faults {
    writes: u64,
    crash: Option<Crash>,
    crashed: bool,
    failing_reads: bool,
}

struct Crash {
    write_index: u64,
    landed: Vec<u64>,
}

impl FaultyDevice {
    pub fn new(size: u64) -> Self {
        Self::over(MemoryDevice::new(size))
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self::over(MemoryDevice::from_bytes(bytes))
    }

    fn over(memory: MemoryDevice) -> Self {
        Self {
            memory,
            faults: Mutex::new(Faults::default()),
        }
    }

    pub fn bytes(&self) -> Vec<u8> {
        self.memory.bytes()
    }

    pub fn writes(&self) -> u64 {
        self.faults().writes
    }

    pub fn crash_at(&self, write_index: u64, landed: Vec<u64>) {
        self.faults().crash = Some(Crash {
            write_index,
            landed,
        });
    }

    pub fn fail_reads(&self, failing: bool) {
        self.faults().failing_reads = failing;
    }

    fn faults(&self) -> MutexGuard<'_, Faults> {
        self.faults.lock().expect("device faults poisoned")
    }
}

impl Device for FaultyDevice {
    fn size(&self) -> u64 {
        self.memory.size()
    }

    fn read(&self, position: u64, buffer: &mut [u8]) -> io::Result<()> {
        let faults = self.faults();
        check_range(self.memory.size(), position, buffer.len() as u64)?;
        if faults.crashed || faults.failing_reads {
            return Err(io::Error::other("the memory device failed a read"));
        }

        self.memory.read(position, buffer)
    }

    fn write(&self, position: u64, buffer: &[u8]) -> io::Result<()> {
        let mut faults = self.faults();
        check_range(self.memory.size(), position, buffer.len() as u64)?;
        if faults.crashed {
            return Err(io::Error::other("the memory device crashed"));
        }

        let write_index = faults.writes;
        faults.writes += 1;
        let Some(crash) = faults
            .crash
            .take_if(|crash| crash.write_index == write_index)
        else {
            return self.memory.write(position, buffer);
        };

        let block = BLOCK_SIZE as usize;
        for (index, bytes) in buffer.chunks(block).enumerate() {
            if crash.landed.contains(&(index as u64)) {
                self.memory
                    .write(position + (index * block) as u64, bytes)?;
            }
        }
        faults.crashed = true;
        Err(io::Error::other("the memory device crashed"))
    }
}

pub fn device(blocks: u64) -> Arc<FaultyDevice> {
    Arc::new(FaultyDevice::new(RING_START + blocks * BLOCK_SIZE))
}

pub fn garbage(blocks: u64) -> Arc<FaultyDevice> {
    let bytes = vec![0xA5u8; (RING_START + blocks * BLOCK_SIZE) as usize];

    Arc::new(FaultyDevice::from_bytes(bytes))
}

pub fn reopened(device: &FaultyDevice) -> Arc<FaultyDevice> {
    Arc::new(FaultyDevice::from_bytes(device.bytes()))
}

pub fn host(device: &Arc<FaultyDevice>) -> MemoryHost {
    let host = MemoryHost::default();
    host.attach(PATH, device.clone());

    host
}

pub fn stored_header(device: &dyn Device) -> DeviceHeader {
    DeviceHeader::load(device).unwrap().unwrap()
}

pub fn record(stream_id: u64, base_offset: u64, length: usize) -> StreamRecordBatch {
    let payload = vec![(base_offset % 251) as u8; length];

    StreamRecordBatch::new(stream_id, 1, base_offset, 1, Bytes::from(payload))
}

pub fn base_offsets(records: &[RecoverResult]) -> Vec<u64> {
    records
        .iter()
        .map(|recovered| recovered.record.base_offset())
        .collect()
}

pub fn filled(byte: u8, blocks: u64) -> Buffer {
    let mut buffer = Buffer::zeroed(blocks * BLOCK_SIZE);
    buffer.fill(byte);
    buffer
}

pub fn scan(
    device: Arc<dyn Device>,
    header: DeviceHeader,
) -> io::Result<(Vec<RecoverResult>, BulkIndex)> {
    let ring = Ring::new(header.capacity).unwrap();
    let mut scan = Scan::new(device, ring, header);

    let mut records = Vec::new();
    for bulk in scan.by_ref() {
        records.extend(bulk?);
    }

    Ok((records, scan.into_index()))
}

pub async fn drain(wal: &dyn WriteAheadLog) -> Vec<RecoverResult> {
    wal.recover().map(|record| record.unwrap()).collect().await
}

#[cfg(target_os = "linux")]
pub struct DeviceFile(std::path::PathBuf);

#[cfg(target_os = "linux")]
impl DeviceFile {
    pub fn new(name: &str, blocks: u64) -> Self {
        let file = Self::absent(name);
        std::fs::File::create(file.path())
            .unwrap()
            .set_len(RING_START + blocks * BLOCK_SIZE)
            .unwrap();

        file
    }

    pub fn absent(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("s3stream-disk-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);

        Self(path)
    }

    pub fn path(&self) -> &std::path::Path {
        &self.0
    }
}

#[cfg(target_os = "linux")]
impl Drop for DeviceFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

mod tests {
    use super::*;

    fn block(device: &FaultyDevice, index: u64) -> u8 {
        device.bytes()[(index * BLOCK_SIZE) as usize]
    }

    #[test]
    fn every_write_is_counted() {
        let device = FaultyDevice::new(8 * BLOCK_SIZE);

        device.write(2 * BLOCK_SIZE, &filled(4, 2)).unwrap();

        assert_eq!(device.writes(), 1);
    }

    #[test]
    fn a_crash_lands_only_the_chosen_blocks_of_that_write() {
        let device = FaultyDevice::new(8 * BLOCK_SIZE);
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
        let device = FaultyDevice::new(8 * BLOCK_SIZE);
        device.crash_at(0, vec![]);
        device.write(0, &filled(1, 1)).unwrap_err();

        assert!(device.write(BLOCK_SIZE, &filled(2, 1)).is_err());
        assert!(device.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_err());
        assert!(device.bytes().iter().all(|byte| *byte == 0));
    }

    #[test]
    fn the_bytes_of_a_crashed_device_open_as_a_new_one() {
        let device = FaultyDevice::new(8 * BLOCK_SIZE);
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
        let device = FaultyDevice::new(8 * BLOCK_SIZE);
        device.fail_reads(true);

        assert!(device.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_err());

        device.fail_reads(false);
        assert!(device.read(0, &mut Buffer::zeroed(BLOCK_SIZE)).is_ok());
    }
}
