use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;

use s3stream_codec::StreamRecordBatch;

use crate::block::{
    BLOCK, Buffer, Device, DeviceHeader, MemoryDevice, RING_START, Ring, Scan, Scanned,
};
use crate::{RecoverResult, WriteAheadLog};

pub fn device(blocks: u64) -> Arc<MemoryDevice> {
    Arc::new(MemoryDevice::new(RING_START + blocks * BLOCK))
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
    let mut buffer = Buffer::zeroed(blocks * BLOCK);
    buffer.fill(byte);
    buffer
}

pub fn scan(
    device: Arc<dyn Device>,
    header: DeviceHeader,
) -> io::Result<(Vec<RecoverResult>, Scanned)> {
    let ring = Ring::fit(header.capacity, device.as_ref())?;
    let mut scan = Scan::new(device, ring, header);

    let mut records = Vec::new();
    for bulk in scan.by_ref() {
        records.extend(bulk?);
    }

    Ok((records, scan.finish()?))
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
            std::env::temp_dir().join(format!("s3stream-block-{name}-{}", std::process::id()));
        std::fs::File::create(&path)
            .unwrap()
            .set_len(RING_START + blocks * BLOCK)
            .unwrap();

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
