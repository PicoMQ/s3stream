use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;

use s3stream_codec::StreamRecordBatch;

use crate::bulk::BULK_HEADER_SIZE_V1;
use crate::disk::device::{BLOCK_SIZE, Buffer, Device};
use crate::disk::header::DeviceHeader;
use crate::disk::index::BulkIndex;
use crate::disk::memory::{MemoryDevice, MemoryHost};
use crate::disk::recover::Scan;
use crate::disk::ring::{RING_START, Ring};
use crate::{RecoverResult, WriteAheadLog};

pub const PATH: &str = "/dev/wal";
pub const NODE: u32 = 3;
pub const START: u64 = 40 * BLOCK_SIZE;
pub const BULK_HEADER: u64 = BULK_HEADER_SIZE_V1 as u64;

pub fn device(blocks: u64) -> Arc<MemoryDevice> {
    Arc::new(MemoryDevice::new(RING_START + blocks * BLOCK_SIZE))
}

pub fn garbage(blocks: u64) -> Arc<MemoryDevice> {
    let bytes = vec![0xA5u8; (RING_START + blocks * BLOCK_SIZE) as usize];

    Arc::new(MemoryDevice::from_bytes(bytes))
}

pub fn reopened(device: &MemoryDevice) -> Arc<MemoryDevice> {
    Arc::new(MemoryDevice::from_bytes(device.bytes()))
}

pub fn host(device: &Arc<MemoryDevice>) -> MemoryHost {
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
        let path =
            std::env::temp_dir().join(format!("s3stream-disk-{name}-{}", std::process::id()));
        std::fs::File::create(&path)
            .unwrap()
            .set_len(RING_START + blocks * BLOCK_SIZE)
            .unwrap();

        Self(path)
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
