use std::io;
use std::sync::Arc;

use bytes::Bytes;

use crate::RecoverResult;
use crate::bulk::{self, BULK_HEADER_SIZE_V1, BulkHeader};

use super::device::{BLOCK_SIZE, Device};
use super::header::DeviceHeader;
use super::index::{BulkIndex, IndexedBulk};
use super::ring::{Ring, bulk_size, first_record_offset};

const READ_AHEAD: u64 = 1024 * 1024;

pub struct Scan {
    device: Arc<dyn Device>,
    ring: Ring,
    header: DeviceHeader,
    offset: u64,
    last_epoch: u64,
    read_ahead: Bytes,
    read_ahead_offset: u64,
    index: BulkIndex,
    phase: Phase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Scanning,
    Ended,
    Failed,
}

struct ScannedBulk {
    bulk: IndexedBulk,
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
            last_epoch: 0,
            read_ahead: Bytes::new(),
            read_ahead_offset: header.start_offset,
            index: BulkIndex::default(),
            phase: Phase::Scanning,
        }
    }

    pub fn finish(mut self) -> io::Result<BulkIndex> {
        for records in self.by_ref() {
            records?;
        }
        if self.phase == Phase::Failed {
            return Err(io::Error::other("the scan stopped on a read error"));
        }

        Ok(self.index)
    }

    fn next_bulk(&mut self) -> io::Result<Option<ScannedBulk>> {
        let remaining = self.ring.free(self.header.start_offset, self.offset);
        if remaining == 0 {
            return Ok(None);
        }

        let first_block = self.read(BLOCK_SIZE, remaining)?;
        let Ok(bulk_header) = BulkHeader::unmarshal(&first_block) else {
            return Ok(None);
        };
        if !self.expects(&bulk_header, remaining) {
            return Ok(None);
        }

        let size = bulk_size(bulk_header.body_length);
        let whole = self.read(size, remaining)?;
        let Some(mut records) = bulk::decode(&whole) else {
            return Ok(None);
        };
        let last_record_offset = records.last().map_or(bulk_header.start_offset, |record| {
            record.record_offset.offset
        });
        records.retain(|record| record.record_offset.offset as i64 > self.header.trim_offset);

        Ok(Some(ScannedBulk {
            bulk: IndexedBulk {
                offset: self.offset,
                size,
                last_record_offset,
            },
            epoch: bulk_header.epoch,
            records,
        }))
    }

    fn expects(&self, bulk_header: &BulkHeader, remaining: u64) -> bool {
        bulk_header.start_offset == first_record_offset(self.offset)
            && bulk_header.node_id == self.header.node_id
            && bulk_header.epoch >= self.last_epoch
            && bulk_header.epoch <= self.header.epoch
            && bulk_header.body_length > 0
            && bulk_header.body_length <= remaining - BULK_HEADER_SIZE_V1 as u64
    }

    fn read(&mut self, length: u64, remaining: u64) -> io::Result<Bytes> {
        let read_ahead_end = self.read_ahead_offset + self.read_ahead.len() as u64;
        if self.offset < self.read_ahead_offset || self.offset + length > read_ahead_end {
            let ahead = length.max(READ_AHEAD).min(remaining);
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
        if self.phase != Phase::Scanning {
            return None;
        }

        match self.next_bulk() {
            Ok(Some(scanned)) => {
                self.index.push(scanned.bulk);
                self.last_epoch = scanned.epoch;
                self.offset = scanned.bulk.end_offset();
                Some(Ok(scanned.records))
            }
            Ok(None) => {
                self.phase = Phase::Ended;
                None
            }
            Err(error) => {
                self.phase = Phase::Failed;
                Some(Err(error))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use s3stream_codec::{StreamRecordBatch, frame_record};

    use crate::testing::{BULK_HEADER, NODE, START, base_offsets, device, record, scan};

    use super::super::device::Buffer;
    use super::super::memory::MemoryDevice;
    use super::*;

    const EPOCH: u64 = 5;
    const BLOCKS: u64 = 16;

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

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
        assert_eq!(index.end_offset(), None);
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

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0, 1, 2]);
        assert_eq!(records[0].record_offset.offset, START + BULK_HEADER);
        assert_eq!(records[0].record_offset.epoch, 4);
        assert_eq!(records[2].record_offset.offset, START + first + BULK_HEADER);
        assert_eq!(records[2].record_offset.epoch, EPOCH);
        assert_eq!(index.end_offset(), Some(START + first + second));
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
        let offset = START + (BLOCKS - 1) * BLOCK_SIZE - (START % (BLOCKS * BLOCK_SIZE));
        let header = DeviceHeader {
            start_offset: offset,
            trim_offset: offset as i64 - 1,
            ..header(&device)
        };
        let size = write_bulk(&device, offset, NODE, EPOCH, &[record(1, 0, 6000)]);

        let (records, index) = scan(device.clone(), header).unwrap();

        assert_eq!(size, 2 * BLOCK_SIZE);
        assert_eq!(base_offsets(&records), [0]);
        assert_eq!(records[0].record.encoded(), record(1, 0, 6000).encoded());
        assert_eq!(index.end_offset(), Some(offset + size));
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
        let second = START + BULK_HEADER + bulk::frame_size(&record(1, 0, 10));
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

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0]);
        assert_eq!(index.end_offset(), Some(START + first));
    }

    #[test]
    fn a_bulk_above_the_header_epoch_ends_the_log() {
        let device = device(BLOCKS);
        write_bulk(&device, START, NODE, EPOCH + 1, &[record(1, 0, 10)]);

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
        assert_eq!(index.end_offset(), None);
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

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert!(records.is_empty());
        assert_eq!(index.end_offset(), None);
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

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(base_offsets(&records), [0]);
        assert_eq!(index.end_offset(), Some(START + first));
    }

    #[test]
    fn a_scan_indexes_each_bulk_by_its_offset_size_and_last_record() {
        let device = device(BLOCKS);
        let pair = [record(1, 0, 10), record(1, 1, 10)];
        let first = write_bulk(&device, START, NODE, EPOCH, &pair);
        let second = write_bulk(&device, START + first, NODE, EPOCH, &[record(1, 2, 5000)]);

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        let entries: Vec<IndexedBulk> = index.between(START, START + first + second).collect();
        assert_eq!(
            entries,
            [
                IndexedBulk {
                    offset: START,
                    size: first,
                    last_record_offset: records[1].record_offset.offset,
                },
                IndexedBulk {
                    offset: START + first,
                    size: second,
                    last_record_offset: records[2].record_offset.offset,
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

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(records.len() as u64, BLOCKS);
        assert_eq!(index.end_offset(), Some(START + BLOCKS * BLOCK_SIZE));
    }

    #[test]
    fn a_long_log_is_read_through_more_than_one_read_ahead() {
        let blocks = 2 * READ_AHEAD / BLOCK_SIZE + 8;
        let device = Arc::new(MemoryDevice::new((2 + blocks) * BLOCK_SIZE));
        let mut offset = START;
        for base_offset in 0..blocks - 3 {
            offset += write_bulk(&device, offset, NODE, EPOCH, &[record(1, base_offset, 100)]);
        }

        let (records, index) = scan(device.clone(), header(&device)).unwrap();

        assert_eq!(records.len() as u64, blocks - 3);
        assert_eq!(base_offsets(&records), (0..blocks - 3).collect::<Vec<_>>());
        assert_eq!(index.end_offset(), Some(offset));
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
