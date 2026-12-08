use std::hash::{BuildHasher, Hasher};
use std::io;
use std::path::Path;
use std::sync::{Arc, OnceLock, RwLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream;
use tokio::sync::{Mutex, mpsc};

use s3stream_codec::StreamRecordBatch;

use crate::bulk;
use crate::{
    AppendListener, PendingAppend, RecordOffset, RecoverResult, RecoverStream, WalError,
    WalMetadata, WriteAheadLog,
};

use super::config::DiskWalConfig;
use super::device::{Device, floor_align};
use super::header::{self, DeviceHeader};
use super::host::Host;
use super::index::IndexedBulk;
use super::recover::Scan;
use super::ring::{Ring, first_record_offset};
use super::writer::DiskWalWriter;

pub struct DiskWalService {
    device: Arc<dyn Device>,
    config: DiskWalConfig,
    starting: Mutex<()>,
    opened: OnceLock<Opened>,
    listener: Arc<RwLock<Option<AppendListener>>>,
}

struct Opened {
    ring: Ring,
    writer: Arc<DiskWalWriter>,
}

impl DiskWalService {
    pub fn new(device: Arc<dyn Device>, config: DiskWalConfig) -> Self {
        Self {
            device,
            config,
            starting: Mutex::new(()),
            opened: OnceLock::new(),
            listener: Arc::new(RwLock::new(None)),
        }
    }

    pub fn open(host: &dyn Host, config: DiskWalConfig) -> io::Result<Self> {
        let path = Path::new(&config.path);
        let device = match host.open_exclusive(path) {
            Err(missing) if missing.kind() == io::ErrorKind::NotFound => {
                create(host, path, config.capacity)?;
                host.open_exclusive(path)?
            }
            opened => opened?,
        };

        Ok(Self::new(device, config))
    }

    pub async fn formatted(&self) -> Result<bool, WalError> {
        let Some(header) = self.load_header().await? else {
            return Ok(false);
        };
        self.check_identity(&header)?;

        Ok(true)
    }

    pub async fn format(&self) -> Result<(), WalError> {
        if self.formatted().await? {
            return Ok(());
        }

        let capacity = floor_align(self.config.capacity.unwrap_or(self.device.size()));
        Ring::fit(capacity, self.device.as_ref())?;

        let device = self.device.clone();
        let cluster = self.cluster();
        let node_id = self.config.node_id;
        blocking(move || {
            DeviceHeader::create(device.as_ref(), cluster, node_id, capacity, random_offset())
        })
        .await?;

        Ok(())
    }

    async fn open_log(&self) -> Result<Opened, WalError> {
        let epoch = self.config.epoch;

        let earlier = self.require_header().await?;
        if earlier.epoch >= epoch {
            return Err(WalError::Refused(format!(
                "the log was opened at epoch {}, not below {epoch}",
                earlier.epoch
            )));
        }
        let ring = Ring::fit(earlier.capacity, self.device.as_ref())?;

        let header = earlier.opened(epoch);
        self.store_header(header).await?;

        let writer = DiskWalWriter::new(
            self.device.clone(),
            ring,
            header,
            self.listener.clone(),
            self.config.clone(),
        )?;

        Ok(Opened {
            ring,
            writer: Arc::new(writer),
        })
    }

    async fn require_header(&self) -> Result<DeviceHeader, WalError> {
        let header = self
            .load_header()
            .await?
            .ok_or_else(|| WalError::Refused("the device is not formatted".into()))?;
        self.check_identity(&header)?;

        Ok(header)
    }

    fn check_identity(&self, header: &DeviceHeader) -> Result<(), WalError> {
        if header.cluster != self.cluster() || header.node_id != self.config.node_id {
            return Err(WalError::Refused(format!(
                "the log belongs to node {} or to another cluster, not to node {}",
                header.node_id, self.config.node_id
            )));
        }

        Ok(())
    }

    fn cluster(&self) -> u64 {
        header::cluster_hash(&self.config.cluster_id)
    }

    async fn load_header(&self) -> Result<Option<DeviceHeader>, WalError> {
        let device = self.device.clone();

        blocking(move || DeviceHeader::load(device.as_ref())).await
    }

    async fn store_header(&self, header: DeviceHeader) -> Result<(), WalError> {
        let device = self.device.clone();

        blocking(move || header.store(device.as_ref())).await
    }

    async fn read_bulk(
        &self,
        opened: &Opened,
        indexed: IndexedBulk,
    ) -> Result<Vec<RecoverResult>, WalError> {
        let device = self.device.clone();
        let ring = opened.ring;
        let buffer =
            blocking(move || ring.read(device.as_ref(), indexed.offset, indexed.size)).await?;

        bulk::decode(&Bytes::from_owner(buffer))
            .filter(|records| {
                records.first().is_some_and(|first| {
                    first.record_offset.offset == first_record_offset(indexed.offset)
                })
            })
            .ok_or_else(|| {
                WalError::Recovery(format!(
                    "the bulk at {} is damaged or was overwritten",
                    indexed.offset
                ))
            })
    }

    fn opened(&self) -> Result<&Opened, WalError> {
        self.opened.get().ok_or(WalError::NotInitialized)
    }
}

#[async_trait]
impl WriteAheadLog for DiskWalService {
    async fn start(&self) -> Result<(), WalError> {
        let already_started = || WalError::Refused("the WAL was already started".into());
        let _starting = self.starting.lock().await;
        if self.opened.get().is_some() {
            return Err(already_started());
        }
        let opened = self.open_log().await?;

        self.opened.set(opened).map_err(|_| already_started())
    }

    async fn shutdown_gracefully(&self) {
        let Some(writer) = self.opened.get().map(|opened| opened.writer.clone()) else {
            return;
        };

        let _ = tokio::task::spawn_blocking(move || writer.shutdown()).await;
    }

    fn metadata(&self) -> WalMetadata {
        WalMetadata {
            node_id: self.config.node_id,
            epoch: self.config.epoch,
        }
    }

    fn uri(&self) -> &str {
        &self.config.uri
    }

    fn submit(&self, record: StreamRecordBatch) -> Result<PendingAppend, WalError> {
        self.opened()?.writer.submit(record)
    }

    fn set_append_listener(&self, listener: AppendListener) {
        *self.listener.write().expect("listener poisoned") = Some(listener);
    }

    async fn get(&self, offset: RecordOffset) -> Result<StreamRecordBatch, WalError> {
        let opened = self.opened()?;
        let missing = || WalError::Refused(format!("no record at offset {}", offset.offset));
        let end = offset.offset.checked_add(1).ok_or_else(missing)?;
        let indexed = opened
            .writer
            .bulks_between(offset.offset, end)
            .into_iter()
            .next()
            .ok_or_else(missing)?;

        self.read_bulk(opened, indexed)
            .await?
            .into_iter()
            .find(|record| record.record_offset.offset == offset.offset)
            .map(|record| record.record)
            .ok_or_else(missing)
    }

    async fn get_range(
        &self,
        start: RecordOffset,
        end: RecordOffset,
    ) -> Result<Vec<StreamRecordBatch>, WalError> {
        let opened = self.opened()?;
        let range = start.offset..end.offset;

        let mut found = Vec::new();
        for indexed in opened.writer.bulks_between(start.offset, end.offset) {
            let records = self.read_bulk(opened, indexed).await?;
            let within = records
                .into_iter()
                .filter(|record| range.contains(&record.record_offset.offset));

            found.extend(within.map(|record| record.record));
        }

        Ok(found)
    }

    fn confirm_offset(&self) -> RecordOffset {
        match self.opened.get() {
            Some(opened) => opened.writer.confirm_offset(),
            None => RecordOffset {
                epoch: self.config.epoch,
                offset: 0,
                size: 0,
            },
        }
    }

    fn recover(&self) -> RecoverStream {
        let Some(opened) = self.opened.get() else {
            return Box::pin(stream::once(async { Err(WalError::NotInitialized) }));
        };

        let mut scan = Scan::new(self.device.clone(), opened.ring, opened.writer.header());
        let writer = opened.writer.clone();
        let (sender, receiver) = mpsc::channel(64);
        tokio::task::spawn_blocking(move || {
            for scanned in scan.by_ref() {
                let records = match scanned {
                    Ok(records) => records,
                    Err(error) => {
                        let _ = sender.blocking_send(Err(WalError::from(error)));
                        return;
                    }
                };

                for record in records {
                    if sender.blocking_send(Ok(record)).is_err() {
                        return;
                    }
                }
            }

            writer.adopt(scan.into_index());
        });

        Box::pin(stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        }))
    }

    async fn reset(&self) -> Result<(), WalError> {
        self.opened()?.writer.reset().await
    }

    async fn trim(&self, offset: RecordOffset) -> Result<(), WalError> {
        self.opened()?.writer.trim(offset.offset).await
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, WalError> {
    let done = tokio::task::spawn_blocking(work)
        .await
        .map_err(io::Error::other)?;

    Ok(done?)
}

fn create(host: &dyn Host, path: &Path, capacity: Option<u64>) -> io::Result<()> {
    let Some(capacity) = capacity else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "{} does not exist. Give the location a capacity to create it as a file",
                path.display()
            ),
        ));
    };
    let size = floor_align(capacity);
    if Ring::new(size).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "a capacity of {capacity} bytes cannot hold a disk WAL, so {} was not created",
                path.display()
            ),
        ));
    }

    match host.allocate(path, size) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        allocated => allocated,
    }
}

fn random_offset() -> u64 {
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();

    floor_align(random >> 2)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::StreamExt;

    use crate::testing::{
        FaultyDevice, NODE, PATH, base_offsets, device, drain, garbage, host, record, stored_header,
    };

    use super::super::device::BLOCK_SIZE;
    use super::super::memory::MemoryHost;
    use super::super::ring::RING_START;
    use super::*;

    fn config(epoch: u64) -> DiskWalConfig {
        DiskWalConfig {
            cluster_id: "cluster".into(),
            node_id: NODE,
            epoch,
            max_bulk_bytes: 4 * BLOCK_SIZE,
            ..DiskWalConfig::defaults()
        }
    }

    fn service(device: &Arc<FaultyDevice>, config: DiskWalConfig) -> DiskWalService {
        DiskWalService::new(device.clone(), config)
    }

    fn other_node() -> DiskWalConfig {
        DiskWalConfig {
            node_id: NODE + 1,
            ..config(2)
        }
    }

    fn other_cluster() -> DiskWalConfig {
        DiskWalConfig {
            cluster_id: "other".into(),
            ..config(2)
        }
    }

    fn owner(device: &Arc<FaultyDevice>, epoch: u64) -> DiskWalService {
        service(device, config(epoch))
    }

    async fn format_and_reset(wal: &DiskWalService) -> Vec<u64> {
        wal.format().await.unwrap();
        wal.start().await.unwrap();
        let recovered = base_offsets(&drain(wal).await);
        wal.reset().await.unwrap();

        recovered
    }

    async fn append_records(wal: &DiskWalService, count: u64) {
        for base_offset in 0..count {
            wal.append(record(1, base_offset, 100)).await.unwrap();
        }
    }

    async fn reset_owner(device: &Arc<FaultyDevice>, epoch: u64) -> (DiskWalService, Vec<u64>) {
        let wal = owner(device, epoch);
        let recovered = format_and_reset(&wal).await;

        (wal, recovered)
    }

    async fn write_records(device: &Arc<FaultyDevice>, epoch: u64, count: u64) {
        let (wal, _) = reset_owner(device, epoch).await;
        append_records(&wal, count).await;
        wal.shutdown_gracefully().await;
    }

    #[tokio::test]
    async fn a_formatted_device_keeps_its_log_across_a_reopen() {
        let device = device(16);
        write_records(&device, 1, 3).await;

        let (wal, recovered) = reset_owner(&device, 2).await;

        assert_eq!(recovered, [0, 1, 2]);
        assert_eq!(wal.metadata().node_id, NODE);
        assert_eq!(wal.metadata().epoch, 2);
    }

    #[tokio::test]
    async fn appends_before_start_are_not_initialized() {
        let wal = owner(&device(16), 1);

        assert!(matches!(
            wal.submit(record(1, 0, 100)),
            Err(WalError::NotInitialized)
        ));
        assert!(matches!(wal.reset().await, Err(WalError::NotInitialized)));
    }

    #[tokio::test]
    async fn a_device_is_never_formatted_by_starting_it() {
        let blank = device(16);
        let other = garbage(16);

        let on_blank = owner(&blank, 1).start().await;
        let on_other = owner(&other, 1).start().await;

        assert!(matches!(on_blank, Err(WalError::Refused(_))));
        assert!(matches!(on_other, Err(WalError::Refused(_))));
        assert_eq!(blank.writes() + other.writes(), 0);
    }

    #[tokio::test]
    async fn a_format_writes_a_header_for_a_log_never_opened() {
        let device = device(16);

        owner(&device, 1).format().await.unwrap();

        let formatted = stored_header(device.as_ref());
        assert_eq!(formatted.epoch, 0);
        assert_eq!(formatted.node_id, NODE);
        assert_eq!(formatted.capacity, device.size());
        assert!(formatted.start_offset.is_multiple_of(BLOCK_SIZE));
    }

    #[tokio::test]
    async fn a_format_never_replaces_a_header() {
        let device = device(16);
        write_records(&device, 1, 2).await;
        let before = stored_header(device.as_ref());
        let writes = device.writes();

        let same = owner(&device, 2).format().await;
        let node = service(&device, other_node()).format().await;
        let cluster = service(&device, other_cluster()).format().await;

        assert!(same.is_ok());
        assert!(node.is_err());
        assert!(cluster.is_err());
        assert_eq!(stored_header(device.as_ref()), before);
        assert_eq!(device.writes(), writes);
    }

    #[tokio::test]
    async fn two_formats_start_at_different_offsets() {
        let first = device(16);
        let second = device(16);

        owner(&first, 1).format().await.unwrap();
        owner(&second, 1).format().await.unwrap();

        assert_ne!(
            stored_header(first.as_ref()).start_offset,
            stored_header(second.as_ref()).start_offset
        );
    }

    #[tokio::test]
    async fn a_log_of_another_node_or_cluster_is_refused() {
        let device = device(16);
        write_records(&device, 1, 1).await;

        let writes = device.writes();
        let node = service(&device, other_node()).start().await;
        let cluster = service(&device, other_cluster()).start().await;

        assert!(node.is_err());
        assert!(cluster.is_err());
        assert_eq!(device.writes(), writes);
    }

    #[tokio::test]
    async fn an_epoch_that_is_not_higher_is_refused() {
        let device = device(16);
        write_records(&device, 5, 1).await;

        assert!(owner(&device, 5).start().await.is_err());
        assert!(owner(&device, 4).start().await.is_err());
        assert!(owner(&device, 6).start().await.is_ok());
    }

    #[tokio::test]
    async fn the_capacity_is_fixed_when_the_device_is_formatted() {
        let device = device(32);
        let small = DiskWalConfig {
            capacity: Some(RING_START + 8 * BLOCK_SIZE),
            ..config(1)
        };
        service(&device, small).format().await.unwrap();

        let (wal, _) = reset_owner(&device, 2).await;
        for base_offset in 0..8 {
            wal.append(record(1, base_offset, 100)).await.unwrap();
        }

        assert!(matches!(
            wal.submit(record(1, 8, 100)),
            Err(WalError::OverCapacity { cap_bytes, .. }) if cap_bytes == 8 * BLOCK_SIZE
        ));
    }

    #[tokio::test]
    async fn a_missing_file_is_allocated_at_the_capacity() {
        let host = MemoryHost::default();
        let sized = DiskWalConfig {
            capacity: Some(RING_START + 16 * BLOCK_SIZE),
            ..config(1)
        };

        let created = DiskWalService::open(&host, sized).unwrap();
        created.format().await.unwrap();

        assert_eq!(created.device.size(), RING_START + 16 * BLOCK_SIZE);
        assert!(created.formatted().await.unwrap());
    }

    #[test]
    fn a_capacity_that_cannot_hold_the_wal_creates_nothing() {
        let host = MemoryHost::default();
        let small = DiskWalConfig {
            capacity: Some(RING_START),
            ..config(1)
        };

        let refused = DiskWalService::open(&host, small).err().unwrap();
        let after = DiskWalService::open(&host, config(1)).err().unwrap();

        assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(after.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn a_capacity_off_a_block_creates_whole_blocks() {
        let host = MemoryHost::default();
        let unaligned = DiskWalConfig {
            capacity: Some(RING_START + 16 * BLOCK_SIZE + 100),
            ..config(1)
        };

        let created = DiskWalService::open(&host, unaligned).unwrap();

        assert_eq!(created.device.size(), RING_START + 16 * BLOCK_SIZE);
    }

    #[test]
    fn a_missing_device_without_a_capacity_is_not_found() {
        let host = MemoryHost::default();

        let missing = DiskWalService::open(&host, config(1)).err().unwrap();

        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
        assert!(missing.to_string().contains("capacity"), "{missing}");
    }

    #[tokio::test]
    async fn a_capacity_beyond_the_device_is_refused() {
        let device = device(16);
        let large = DiskWalConfig {
            capacity: Some(RING_START + 17 * BLOCK_SIZE),
            ..config(1)
        };

        assert!(service(&device, large).format().await.is_err());
        assert_eq!(device.writes(), 0);
    }

    #[tokio::test]
    async fn a_recovery_after_a_reset_returns_only_what_was_written_since() {
        let device = device(16);
        let (first, _) = reset_owner(&device, 1).await;
        first.append(record(1, 0, 100)).await.unwrap();
        first.shutdown_gracefully().await;

        let (wal, before) = reset_owner(&device, 2).await;
        wal.append(record(1, 9, 100)).await.unwrap();
        let after = base_offsets(&drain(&wal).await);

        assert_eq!(before, [0]);
        assert_eq!(after, [9]);
    }

    #[tokio::test]
    async fn reset_does_not_need_the_recovery_stream_and_starts_one_lap_later() {
        let device = device(16);
        let (first, _) = reset_owner(&device, 1).await;
        let earliest = first.append(record(1, 0, 100)).await.unwrap();
        first.append(record(1, 1, 100)).await.unwrap();
        first.shutdown_gracefully().await;

        let wal = owner(&device, 2);
        wal.start().await.unwrap();
        wal.reset().await.unwrap();
        let appended = wal.append(record(1, 9, 100)).await.unwrap();
        wal.shutdown_gracefully().await;

        let (_, recovered) = reset_owner(&device, 3).await;
        assert_eq!(
            appended.record_offset.offset,
            earliest.record_offset.offset + 16 * BLOCK_SIZE
        );
        assert_eq!(recovered, [9]);
    }

    #[tokio::test]
    async fn an_owner_writes_its_epoch_to_the_device_before_it_recovers() {
        let device = device(16);
        write_records(&device, 1, 2).await;

        let wal = owner(&device, 2);
        wal.start().await.unwrap();

        assert_eq!(stored_header(device.as_ref()).epoch, 2);
        assert_eq!(base_offsets(&drain(&wal).await), [0, 1]);
    }

    #[tokio::test]
    async fn a_listener_set_before_start_hears_appends() {
        let device = device(16);
        let wal = owner(&device, 1);
        let heard = Arc::new(Mutex::new(Vec::new()));
        let sink = heard.clone();
        wal.set_append_listener(Arc::new(move |record, _, _| {
            sink.lock().unwrap().push(record.base_offset());
        }));

        wal.format().await.unwrap();
        wal.start().await.unwrap();
        wal.reset().await.unwrap();
        wal.append(record(1, 4, 100)).await.unwrap();

        assert_eq!(*heard.lock().unwrap(), [4]);
    }

    #[tokio::test]
    async fn a_recovered_record_is_read_by_offset_before_the_reset() {
        let device = device(16);
        write_records(&device, 1, 3).await;

        let wal = owner(&device, 2);
        wal.start().await.unwrap();
        let recovered = drain(&wal).await;
        let read = wal.get(recovered[1].record_offset).await.unwrap();

        assert_eq!(read.base_offset(), 1);
    }

    #[tokio::test]
    async fn a_read_at_an_offset_with_no_record_is_refused() {
        let device = device(16);
        let (wal, _) = reset_owner(&device, 1).await;
        let last = wal.append(record(1, 0, 100)).await.unwrap();

        let beyond = RecordOffset {
            offset: last.next_offset.offset + BLOCK_SIZE,
            ..last.record_offset
        };
        let between = RecordOffset {
            offset: last.record_offset.offset + 1,
            ..last.record_offset
        };

        assert!(matches!(wal.get(beyond).await, Err(WalError::Refused(_))));
        assert!(matches!(wal.get(between).await, Err(WalError::Refused(_))));
    }

    async fn opened_and_reset(device: &Arc<FaultyDevice>, epoch: u64) -> Result<(), WalError> {
        let wal = owner(device, epoch);
        wal.start().await?;
        wal.recover().collect::<Vec<_>>().await;

        wal.reset().await
    }

    #[tokio::test]
    async fn a_crash_at_any_write_of_an_opening_keeps_the_log_or_resets_it_whole() {
        let written_to = device(16);
        write_records(&written_to, 1, 3).await;

        for write in 0..3 {
            for landed in [vec![], vec![0]] {
                let crashing = Arc::new(FaultyDevice::from_bytes(written_to.bytes()));
                crashing.crash_at(write, landed.clone());
                let reset = opened_and_reset(&crashing, 2).await;

                let after = Arc::new(FaultyDevice::from_bytes(crashing.bytes()));
                let wal = owner(&after, 3);
                wal.start().await.unwrap();
                let recovered = base_offsets(&drain(&wal).await);

                let reset_landed = (write, landed.as_slice()) == (1, &[0][..]);
                let expected: &[u64] = if reset.is_ok() || reset_landed {
                    &[]
                } else {
                    &[0, 1, 2]
                };
                assert_eq!(recovered, expected, "write {write}, landed {landed:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_crash_at_any_write_of_a_format_leaves_a_device_that_formats_and_opens() {
        for write in 0..2 {
            for landed in [vec![], vec![0]] {
                let crashing = device(16);
                crashing.crash_at(write, landed.clone());
                let crashed = owner(&crashing, 1).format().await;

                let after = Arc::new(FaultyDevice::from_bytes(crashing.bytes()));
                let wal = owner(&after, 1);
                wal.format().await.unwrap();
                wal.start().await.unwrap();

                assert!(crashed.is_err(), "write {write}, landed {landed:?}");
                assert!(drain(&wal).await.is_empty());
            }
        }
    }

    fn host_config(epoch: u64) -> DiskWalConfig {
        DiskWalConfig {
            path: PATH.into(),
            ..config(epoch)
        }
    }

    async fn owner_with_records(host: &MemoryHost, epoch: u64, count: u64) -> DiskWalService {
        let wal = DiskWalService::open(host, host_config(epoch)).unwrap();
        format_and_reset(&wal).await;
        append_records(&wal, count).await;

        wal
    }

    #[tokio::test]
    async fn a_second_owner_on_the_host_is_refused_until_the_first_has_closed() {
        let device = device(16);
        let first = host(&device);
        let owner = owner_with_records(&first, 1, 1).await;

        let beside = DiskWalService::open(&first, host_config(2)).err();
        owner.shutdown_gracefully().await;
        drop(owner);
        let after = DiskWalService::open(&first, host_config(2));

        assert_eq!(beside.unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert!(after.is_ok());
    }

    #[tokio::test]
    async fn a_device_is_formatted_once_it_holds_this_nodes_header() {
        let device = device(16);
        let wal = owner(&device, 1);
        let before = wal.formatted().await.unwrap();

        wal.format().await.unwrap();

        assert!(!before);
        assert!(wal.formatted().await.unwrap());
    }

    #[tokio::test]
    async fn a_device_formatted_for_another_node_is_refused() {
        let device = device(16);
        owner(&device, 1).format().await.unwrap();
        let other = DiskWalService::new(
            device.clone(),
            DiskWalConfig {
                node_id: NODE + 1,
                ..config(1)
            },
        );

        assert!(matches!(other.formatted().await, Err(WalError::Refused(_))));
    }

    #[tokio::test]
    async fn an_owner_restarted_on_its_host_recovers_its_log() {
        let device = device(16);
        let first = host(&device);
        let owner = owner_with_records(&first, 1, 2).await;
        owner.shutdown_gracefully().await;
        drop(owner);

        let again = DiskWalService::open(&first, host_config(2)).unwrap();
        again.start().await.unwrap();

        assert_eq!(base_offsets(&drain(&again).await), [0, 1]);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_log_on_a_device_path_is_owned_closed_and_owned_again() {
        use crate::testing::DeviceFile;

        use super::super::linux::LinuxHost;

        let file = DeviceFile::new("uri", 64);
        let file_config = |epoch| {
            let uri = format!("0@disk://{}", file.path().display());
            DiskWalConfig {
                cluster_id: "cluster".into(),
                node_id: NODE,
                epoch,
                ..DiskWalConfig::from_uri(&uri).unwrap()
            }
        };

        let owner = DiskWalService::open(&LinuxHost, file_config(1)).unwrap();
        let unformatted = owner.start().await;
        owner.format().await.unwrap();
        owner.start().await.unwrap();
        owner.reset().await.unwrap();
        for base_offset in 0..5 {
            owner.append(record(1, base_offset, 500)).await.unwrap();
        }
        let beside = DiskWalService::open(&LinuxHost, file_config(2)).err();
        owner.shutdown_gracefully().await;
        drop(owner);

        let again = DiskWalService::open(&LinuxHost, file_config(2)).unwrap();
        again.start().await.unwrap();
        let recovered = base_offsets(&drain(&again).await);
        again.shutdown_gracefully().await;

        assert!(matches!(unformatted, Err(WalError::Refused(_))));
        assert_eq!(beside.unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(recovered, [0, 1, 2, 3, 4]);
    }
}
