use std::io;
use std::sync::Arc;

use bytes::Bytes;

use crate::RecoverResult;
use crate::bulk::{self, BULK_HEADER_MAGIC_V1, BULK_HEADER_SIZE_V1, BulkHeader};

use super::device::{BLOCK, Device};
use super::header::DeviceHeader;
use super::index::{Entry, Index};
use super::ring::{Ring, bulk_size};

const READ_AHEAD: u64 = 1024 * 1024;

pub struct Scan {
    device: Arc<dyn Device>,
    ring: Ring,
    header: DeviceHeader,
    offset: u64,
    epoch: u64,
    read_ahead: Bytes,
    read_ahead_offset: u64,
    index: Index,
    progress: Progress,
}

pub struct Scanned {
    pub end: u64,
    pub index: Index,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Progress {
    Scanning,
    Ended,
    Failed,
}

struct ScannedBulk {
    entry: Entry,
    epoch: u64,
    records: Vec<RecoverResult>,
}

impl Scan {
    pub fn new(device: Arc<dyn Device>, ring: Ring, header: DeviceHeader) -> Self {
        Self {
            device,
            ring,
            header,
            offset: header.start_offset,
            epoch: 0,
            read_ahead: Bytes::new(),
            read_ahead_offset: header.start_offset,
            index: Index::default(),
            progress: Progress::Scanning,
        }
    }

    pub fn finish(mut self) -> io::Result<Scanned> {
        for records in self.by_ref() {
            records?;
        }
        if self.progress == Progress::Failed {
            return Err(io::Error::other("the scan stopped on a read error"));
        }

        Ok(Scanned {
            end: self.offset,
            index: self.index,
        })
    }

    fn next_bulk(&mut self) -> io::Result<Option<ScannedBulk>> {
        let remaining = self.header.start_offset + self.ring.size() - self.offset;
        if remaining < BLOCK {
            return Ok(None);
        }

        let first_block = self.read(BLOCK, remaining)?;
        let Ok(bulk) = BulkHeader::unmarshal(&first_block) else {
            return Ok(None);
        };
        let expected = bulk.magic == BULK_HEADER_MAGIC_V1
            && bulk.start_offset == self.offset + BULK_HEADER_SIZE_V1 as u64
            && bulk.node_id == self.header.node_id
            && bulk.epoch >= self.epoch
            && bulk.epoch <= self.header.epoch
            && bulk.body_length > 0
            && bulk.body_length <= remaining - BULK_HEADER_SIZE_V1 as u64;
        if !expected {
            return Ok(None);
        }

        let size = bulk_size(bulk.body_length);
        let whole = self.read(size, remaining)?;
        let Some(mut records) = bulk::decode(&whole) else {
            return Ok(None);
        };
        let last_record = records
            .last()
            .map_or(bulk.start_offset, |record| record.record_offset.offset);
        records.retain(|record| record.record_offset.offset as i64 > self.header.trim_offset);

        Ok(Some(ScannedBulk {
            entry: Entry {
                offset: self.offset,
                size,
                last_record,
            },
            epoch: bulk.epoch,
            records,
        }))
    }

    fn read(&mut self, length: u64, remaining: u64) -> io::Result<Bytes> {
        let read_ahead_end = self.read_ahead_offset + self.read_ahead.len() as u64;
        if self.offset < self.read_ahead_offset || self.offset + length > read_ahead_end {
            let ahead = length.max(READ_AHEAD).min(remaining / BLOCK * BLOCK);
            let buffer = self.ring.read(self.device.as_ref(), self.offset, ahead)?;

            self.read_ahead = Bytes::from_owner(buffer);
            self.read_ahead_offset = self.offset;
        }

        let start = (self.offset - self.read_ahead_offset) as usize;
        Ok(self.read_ahead.slice(start..start + length as usize))
    }
}

impl Iterator for Scan {
    type Item = io::Result<Vec<RecoverResult>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.progress != Progress::Scanning {
            return None;
        }

        match self.next_bulk() {
            Ok(Some(bulk)) => {
                self.index.push(bulk.entry);
                self.epoch = bulk.epoch;
                self.offset = bulk.entry.end();
                Some(Ok(bulk.records))
            }
            Ok(None) => {
                self.progress = Progress::Ended;
                None
            }
            Err(error) => {
                self.progress = Progress::Failed;
                Some(Err(error))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use s3stream_codec::{StreamRecordBatch, WAL_RECORD_HEADER_SIZE, frame_record};

    use crate::testing::{base_offsets, device, record, scan};

    use super::super::device::Buffer;
    use super::super::memory::MemoryDevice;
    use super::*;

    const BULK_HEADER: u64 = BULK_HEADER_SIZE_V1 as u64;

    const NODE: u32 = 3;
    const EPOCH: u64 = 5;
    const BLOCKS: u64 = 16;
    const START: u64 = 40 * BLOCK;

    fn header(device: &MemoryDevice) -> DeviceHeader {
        DeviceHeader {
            sequence: 1,
            cluster: 1,
            node_id: NODE,
            epoch: EPOCH,
            capacity: device.size(),
            start_offset: START,
            trim_offset: START as i64 - 1,
        }
    }

    fn write_bytes(device: &MemoryDevice, offset: u64, bytes: &[u8]) -> u64 {
        let ring = Ring::new(device.size()).unwrap();
        let mut buffer = Buffer::zeroed(bytes.len() as u64);
        buffer[..bytes.len()].copy_from_slice(bytes);

        ring.write(device, offset, &buffer).unwrap();
        buffer.len() as u64
    }

    fn write_bulk(
        device: &MemoryDevice,
        offset: u64,
        node_id: u32,
        epoch: u64,
        records: &[StreamRecordBatch],
    ) -> u64 {
        let ordered: Vec<&StreamRecordBatch> = records.iter().collect();
        let mut bytes = Vec::new();
        bulk::encode(
            &mut bytes,
            &ordered,
            offset + BULK_HEADER_SIZE_V1 as u64,
            node_id,
            epoch,
            -1,
        );

        write_bytes(device, offset, &bytes)
    }

    #[test]
    fn an_empty_ring_has_no_records_and_ends_at_its_start() {
        let device = device(BLOCKS);

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
        assert_eq!(end, START);
    }

    #[test]
    fn bulks_are_read_in_order_with_their_offsets_and_epoch() {
        let device = device(BLOCKS);
        let first = write_bulk(
            &device,
            START,
            NODE,
            4,
            &[record(1, 0, 10), record(1, 1, 10)],
        );
        let second = write_bulk(&device, START + first, NODE, EPOCH, &[record(1, 2, 5000)]);

        let (records, Scanned { end, index }) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0, 1, 2]);
        assert_eq!(records[0].record_offset.offset, START + BULK_HEADER);
        assert_eq!(records[0].record_offset.epoch, 4);
        assert_eq!(records[2].record_offset.offset, START + first + BULK_HEADER);
        assert_eq!(records[2].record_offset.epoch, EPOCH);
        assert_eq!(end, START + first + second);
        assert_eq!(index.between(0, u64::MAX).count(), 2);
        assert_eq!(
            index
                .between(START + first + 100, u64::MAX)
                .next()
                .unwrap()
                .size,
            second
        );
    }

    #[test]
    fn a_bulk_that_reaches_the_device_end_is_read_across_it() {
        let device = device(BLOCKS);
        let offset = START + (BLOCKS - 1) * BLOCK - (START % (BLOCKS * BLOCK));
        let header = DeviceHeader {
            start_offset: offset,
            trim_offset: offset as i64 - 1,
            ..header(&device)
        };
        let size = write_bulk(&device, offset, NODE, EPOCH, &[record(1, 0, 6000)]);

        let (records, Scanned { end, .. }) = scan(device.clone(), header).unwrap();

        assert_eq!(size, 2 * BLOCK);
        assert_eq!(base_offsets(&records), [0]);
        assert_eq!(records[0].record.encoded(), record(1, 0, 6000).encoded());
        assert_eq!(end, offset + size);
    }

    #[test]
    fn records_at_or_below_the_trim_offset_are_skipped() {
        let device = device(BLOCKS);
        write_bulk(
            &device,
            START,
            NODE,
            EPOCH,
            &[record(1, 0, 10), record(1, 1, 10), record(1, 2, 10)],
        );
        let second = START
            + BULK_HEADER
            + WAL_RECORD_HEADER_SIZE as u64
            + record(1, 0, 10).encoded().len() as u64;
        let header = DeviceHeader {
            trim_offset: second as i64,
            ..header(&device)
        };

        let (records, _) = scan(device.clone(), header).unwrap();

        assert_eq!(base_offsets(&records), [2]);
    }

    #[test]
    fn a_bulk_of_another_node_ends_the_log() {
        let device = device(BLOCKS);
        let first = write_bulk(&device, START, NODE, EPOCH, &[record(1, 0, 10)]);
        write_bulk(&device, START + first, NODE + 1, EPOCH, &[record(1, 1, 10)]);

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0]);
        assert_eq!(end, START + first);
    }

    #[test]
    fn a_bulk_above_the_header_epoch_ends_the_log() {
        let device = device(BLOCKS);
        write_bulk(&device, START, NODE, EPOCH + 1, &[record(1, 0, 10)]);

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
        assert_eq!(end, START);
    }

    #[test]
    fn a_bulk_from_an_earlier_epoch_after_a_later_one_ends_the_log() {
        let device = device(BLOCKS);
        let first = write_bulk(&device, START, NODE, EPOCH, &[record(1, 0, 10)]);
        write_bulk(&device, START + first, NODE, EPOCH - 1, &[record(1, 1, 10)]);

        let (records, _) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0]);
    }

    #[test]
    fn bytes_from_an_earlier_lap_end_the_log() {
        let device = device(BLOCKS);
        let ring = Ring::new(device.size()).unwrap();
        write_bulk(
            &device,
            START - ring.size(),
            NODE,
            EPOCH,
            &[record(1, 0, 10)],
        );

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
        assert_eq!(end, START);
    }

    #[test]
    fn a_frame_at_the_wrong_offset_ends_the_log() {
        let device = device(BLOCKS);
        let body = record(1, 0, 10).encoded();
        let frame = frame_record(START + BULK_HEADER + 4096, &body);
        let mut bytes =
            bulk::BulkHeader::v1(START + BULK_HEADER, frame.len() as u64, NODE, EPOCH, -1)
                .marshal()
                .to_vec();
        bytes.extend_from_slice(&frame);
        write_bytes(&device, START, &bytes);

        let (records, _) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
    }

    #[test]
    fn a_body_length_the_frames_do_not_fill_ends_the_log() {
        let device = device(BLOCKS);
        let body = record(1, 0, 10).encoded();
        let frame = frame_record(START + BULK_HEADER, &body);
        let mut bytes =
            bulk::BulkHeader::v1(START + BULK_HEADER, frame.len() as u64 + 8, NODE, EPOCH, -1)
                .marshal()
                .to_vec();
        bytes.extend_from_slice(&frame);
        write_bytes(&device, START, &bytes);

        let (records, _) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
    }

    #[test]
    fn a_corrupt_record_body_ends_the_log_at_its_bulk() {
        let device = device(BLOCKS);
        let first = write_bulk(&device, START, NODE, EPOCH, &[record(1, 0, 10)]);
        write_bulk(
            &device,
            START + first,
            NODE,
            EPOCH,
            &[record(1, 1, 5000), record(1, 2, 10)],
        );
        let mut bytes = device.bytes();
        let ring = Ring::new(device.size()).unwrap();
        bytes[ring.position(START + first) as usize + 2000] ^= 0xFF;
        let device = Arc::new(MemoryDevice::from_bytes(bytes));

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0]);
        assert_eq!(end, START + first);
    }

    #[test]
    fn a_scan_indexes_each_bulk_by_its_offset_size_and_last_record() {
        let device = device(BLOCKS);
        let pair = [record(1, 0, 10), record(1, 1, 10)];
        let first = write_bulk(&device, START, NODE, EPOCH, &pair);
        let second = write_bulk(&device, START + first, NODE, EPOCH, &[record(1, 2, 5000)]);

        let (records, Scanned { index, .. }) = scan(device.clone(), header(&device)).unwrap();

        let entries: Vec<Entry> = index.between(START, START + first + second).collect();
        assert_eq!(
            entries,
            [
                Entry {
                    offset: START,
                    size: first,
                    last_record: records[1].record_offset.offset,
                },
                Entry {
                    offset: START + first,
                    size: second,
                    last_record: records[2].record_offset.offset,
                },
            ]
        );
    }

    #[test]
    fn a_full_ring_ends_where_it_started() {
        let device = device(BLOCKS);
        let mut offset = START;
        for base_offset in 0..BLOCKS {
            offset += write_bulk(&device, offset, NODE, EPOCH, &[record(1, base_offset, 10)]);
        }

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(records.len() as u64, BLOCKS);
        assert_eq!(end, START + BLOCKS * BLOCK);
    }

    #[test]
    fn a_long_log_is_read_through_more_than_one_window() {
        let blocks = 2 * READ_AHEAD / BLOCK + 8;
        let device = Arc::new(MemoryDevice::new((2 + blocks) * BLOCK));
        let mut offset = START;
        for base_offset in 0..blocks - 3 {
            offset += write_bulk(&device, offset, NODE, EPOCH, &[record(1, base_offset, 100)]);
        }

        let (records, Scanned { end, .. }) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(records.len() as u64, blocks - 3);
        assert_eq!(base_offsets(&records), (0..blocks - 3).collect::<Vec<_>>());
        assert_eq!(end, offset);
    }

    #[test]
    fn a_read_error_fails_the_scan_and_never_ends_the_log() {
        let device = device(BLOCKS);
        write_bulk(&device, START, NODE, EPOCH, &[record(1, 0, 10)]);
        device.fail_reads(true);

        let ring = Ring::new(device.size()).unwrap();
        let mut scan = Scan::new(device.clone(), ring, header(&device));

        assert!(scan.next().unwrap().is_err());
        assert!(scan.next().is_none());
        assert!(scan.finish().is_err());
    }
}
