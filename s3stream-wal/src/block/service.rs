use std::hash::{BuildHasher, Hasher};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream;
use tokio::sync::mpsc;

use s3stream_codec::StreamRecordBatch;

use crate::bulk;
use crate::{
    AppendListener, NoopReservationService, OpenMode, PendingAppend, RecordOffset, RecoverResult,
    RecoverStream, ReservationService, WalError, WalMetadata, WriteAheadLog,
};

use super::config::{BlockWalConfig, ReservationMode};
use super::device::{Device, floor_align};
use super::header::{self, DeviceHeader};
use super::host::Host;
use super::index::{BulkIndex, IndexedBulk};
use super::recover::Scan;
use super::reservation::BlockReservationService;
use super::ring::Ring;
use super::writer::BlockWalWriter;

const TAKEOVER_ATTEMPTS: usize = 3;

pub struct BlockWalService {
    device: Arc<dyn Device>,
    reservation_service: Arc<dyn ReservationService>,
    config: BlockWalConfig,
    opened: OnceLock<Opened>,
    scanned: Arc<Mutex<Option<BulkIndex>>>,
    listener: Arc<RwLock<Option<AppendListener>>>,
}

struct Opened {
    header: DeviceHeader,
    ring: Ring,
    writer: Option<Arc<BlockWalWriter>>,
}

impl BlockWalService {
    pub fn new(
        device: Arc<dyn Device>,
        reservation_service: Arc<dyn ReservationService>,
        config: BlockWalConfig,
    ) -> Self {
        Self {
            device,
            reservation_service,
            config,
            opened: OnceLock::new(),
            scanned: Arc::new(Mutex::new(None)),
            listener: Arc::new(RwLock::new(None)),
        }
    }

    pub fn open_owner(host: &dyn Host, mut config: BlockWalConfig) -> io::Result<Self> {
        let path = Path::new(&config.path);
        let device = host.open_exclusive(path)?;
        let reservation_service: Arc<dyn ReservationService> = match config.reservation_mode {
            ReservationMode::Device => Arc::new(BlockReservationService::new(
                host.open_reservation(path)?,
                &config.cluster_id,
                config.node_id,
                config.epoch,
                config.settle_time,
            )),
            ReservationMode::None => Arc::new(NoopReservationService),
        };
        config.open_mode = OpenMode::ReadWrite;

        Ok(Self::new(device, reservation_service, config))
    }

    pub fn open_takeover(
        host: &dyn Host,
        mut config: BlockWalConfig,
        reservation_service: Arc<dyn ReservationService>,
    ) -> io::Result<Self> {
        let device = host.open_read_only(Path::new(&config.path))?;
        config.open_mode = OpenMode::Recovery;

        Ok(Self::new(device, reservation_service, config))
    }

    pub async fn format(&self) -> Result<(), WalError> {
        if let Some(header) = self.load_header().await? {
            return self.check_identity(&header);
        }

        let capacity = floor_align(self.config.capacity.unwrap_or(self.device.size()));
        Ring::fit(capacity, self.device.as_ref())?;
        self.join().await?;

        let device = self.device.clone();
        let cluster = header::cluster(&self.config.cluster_id);
        let node_id = self.config.node_id;
        blocking(move || {
            DeviceHeader::create(device.as_ref(), cluster, node_id, capacity, random_offset())
        })
        .await?;

        Ok(())
    }

    async fn start_owner(&self) -> Result<Opened, WalError> {
        let epoch = self.config.epoch;
        self.join().await?;

        let earlier = self.require_header().await?;
        if earlier.epoch >= epoch {
            return Err(WalError::Refused(format!(
                "the log was opened at epoch {}, not below {epoch}",
                earlier.epoch
            )));
        }
        let ring = Ring::fit(earlier.capacity, self.device.as_ref())?;
        self.remove_registration(earlier.epoch).await?;

        let header = earlier.opened(epoch);
        self.store_header(header).await?;

        let writer = BlockWalWriter::new(
            self.device.clone(),
            ring,
            header,
            self.reservation_service.clone(),
            self.listener.clone(),
            self.config.clone(),
        )?;

        Ok(Opened {
            header,
            ring,
            writer: Some(Arc::new(writer)),
        })
    }

    async fn start_takeover(&self) -> Result<Opened, WalError> {
        let epoch = self.config.epoch;

        for _ in 0..TAKEOVER_ATTEMPTS {
            let header = self.require_header().await?;
            if header.epoch > epoch {
                return Err(WalError::Refused(format!(
                    "the log was opened at epoch {}, above the requested {epoch}",
                    header.epoch
                )));
            }

            self.remove_registration(header.epoch).await?;
            if header.epoch != epoch {
                self.remove_registration(epoch).await?;
            }

            let unchanged = self.load_header().await? == Some(header);
            if unchanged {
                let ring = Ring::fit(header.capacity, self.device.as_ref())?;

                return Ok(Opened {
                    header,
                    ring,
                    writer: None,
                });
            }
        }

        Err(WalError::Refused("the device header kept changing".into()))
    }

    async fn join(&self) -> Result<(), WalError> {
        let BlockWalConfig { node_id, epoch, .. } = self.config;

        self.reservation_service
            .acquire(node_id, epoch, false)
            .await
    }

    async fn remove_registration(&self, epoch: u64) -> Result<(), WalError> {
        if epoch == 0 {
            return Ok(());
        }

        self.reservation_service
            .acquire(self.config.node_id, epoch, true)
            .await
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
        let cluster = header::cluster(&self.config.cluster_id);
        if header.cluster != cluster || header.node_id != self.config.node_id {
            return Err(WalError::Refused(format!(
                "the log belongs to node {} or to another cluster, not to node {}",
                header.node_id, self.config.node_id
            )));
        }

        Ok(())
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
            .ok_or_else(|| WalError::Recovery(format!("the bulk at {} is damaged", indexed.offset)))
    }

    fn bulks_between(&self, opened: &Opened, start: u64, end: u64) -> Vec<IndexedBulk> {
        if let Some(index) = self.scanned().as_ref() {
            return index.between(start, end).collect();
        }

        match &opened.writer {
            Some(writer) => writer.bulks_between(start, end),
            None => Vec::new(),
        }
    }

    fn opened(&self) -> Result<&Opened, WalError> {
        self.opened.get().ok_or(WalError::NotInitialized)
    }

    fn scanned(&self) -> MutexGuard<'_, Option<BulkIndex>> {
        self.scanned.lock().expect("scan result poisoned")
    }
}

#[async_trait]
impl WriteAheadLog for BlockWalService {
    async fn start(&self) -> Result<(), WalError> {
        let opened = match self.config.open_mode {
            OpenMode::ReadWrite => self.start_owner().await?,
            OpenMode::Recovery => self.start_takeover().await?,
        };

        self.opened
            .set(opened)
            .map_err(|_| WalError::Refused("the WAL was already started".into()))
    }

    async fn shutdown_gracefully(&self) {
        let Some(writer) = self.opened.get().and_then(|opened| opened.writer.clone()) else {
            return;
        };

        let _ = tokio::task::spawn_blocking(move || writer.close()).await;
    }

    fn metadata(&self) -> WalMetadata {
        match self.opened.get() {
            Some(opened) => WalMetadata {
                node_id: opened.header.node_id,
                epoch: opened.header.epoch,
            },
            None => WalMetadata {
                node_id: self.config.node_id,
                epoch: self.config.epoch,
            },
        }
    }

    fn uri(&self) -> &str {
        &self.config.uri
    }

    fn submit(&self, record: StreamRecordBatch) -> Result<PendingAppend, WalError> {
        match &self.opened()?.writer {
            Some(writer) => writer.submit(record),
            None => Err(WalError::Refused(
                "a takeover never writes the device".into(),
            )),
        }
    }

    fn set_append_listener(&self, listener: AppendListener) {
        *self.listener.write().expect("listener poisoned") = Some(listener);
    }

    async fn get(&self, offset: RecordOffset) -> Result<StreamRecordBatch, WalError> {
        let opened = self.opened()?;
        let missing = || WalError::Refused(format!("no record at offset {}", offset.offset));
        let indexed = self
            .bulks_between(opened, offset.offset, offset.offset + 1)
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
        for indexed in self.bulks_between(opened, start.offset, end.offset) {
            let records = self.read_bulk(opened, indexed).await?;
            let within = records
                .into_iter()
                .filter(|record| range.contains(&record.record_offset.offset));

            found.extend(within.map(|record| record.record));
        }

        Ok(found)
    }

    fn confirm_offset(&self) -> RecordOffset {
        let Some(opened) = self.opened.get() else {
            return RecordOffset {
                epoch: self.config.epoch,
                offset: 0,
                size: 0,
            };
        };
        if let Some(writer) = &opened.writer {
            return writer.confirm_offset();
        }

        let end_offset = self.scanned().as_ref().and_then(BulkIndex::end_offset);
        RecordOffset {
            epoch: opened.header.epoch,
            offset: end_offset.unwrap_or(opened.header.start_offset),
            size: 0,
        }
    }

    fn recover(&self) -> RecoverStream {
        let Some(opened) = self.opened.get() else {
            return Box::pin(stream::once(async { Err(WalError::NotInitialized) }));
        };

        let mut scan = Scan::new(self.device.clone(), opened.ring, opened.header);
        let scanned = self.scanned.clone();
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

            if let Ok(index) = scan.finish() {
                *scanned.lock().expect("scan result poisoned") = Some(index);
            }
        });

        Box::pin(stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        }))
    }

    async fn reset(&self) -> Result<(), WalError> {
        let Some(writer) = &self.opened()?.writer else {
            return Ok(());
        };

        writer.reset().await?;
        *self.scanned() = None;

        Ok(())
    }

    async fn trim(&self, offset: RecordOffset) -> Result<(), WalError> {
        match &self.opened()?.writer {
            Some(writer) => writer.trim(offset.offset).await,
            None => Ok(()),
        }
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

fn random_offset() -> u64 {
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();

    floor_align(random >> 2)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use futures::StreamExt;

    use crate::bulk::BULK_HEADER_SIZE_V1;
    use crate::testing::{
        NODE, PATH, base_offsets, device, drain, garbage, host, record, stored_header,
    };

    use super::super::device::BLOCK_SIZE;
    use super::super::memory::{MemoryDevice, MemoryHost};
    use super::super::reservation::reservation_key;
    use super::super::ring::RING_START;
    use super::*;

    #[derive(Default)]
    struct Recording {
        calls: Mutex<Vec<(u32, u64, bool)>>,
        failing: AtomicBool,
    }

    #[async_trait]
    impl ReservationService for Recording {
        async fn acquire(&self, node_id: u32, epoch: u64, failover: bool) -> Result<(), WalError> {
            self.calls.lock().unwrap().push((node_id, epoch, failover));
            if self.failing.load(Ordering::SeqCst) {
                return Err(WalError::Fenced {
                    node_id,
                    our_epoch: epoch,
                });
            }
            Ok(())
        }

        async fn verify(&self, _: u32, _: u64, _: bool) -> Result<bool, WalError> {
            Ok(true)
        }
    }

    struct Interfering {
        device: Arc<MemoryDevice>,
        next: DeviceHeader,
        interfered: AtomicBool,
        calls: Mutex<usize>,
    }

    #[async_trait]
    impl ReservationService for Interfering {
        async fn acquire(&self, _: u32, _: u64, _: bool) -> Result<(), WalError> {
            *self.calls.lock().unwrap() += 1;
            if !self.interfered.swap(true, Ordering::SeqCst) {
                self.next.store(self.device.as_ref()).unwrap();
            }
            Ok(())
        }

        async fn verify(&self, _: u32, _: u64, _: bool) -> Result<bool, WalError> {
            Ok(true)
        }
    }

    fn config(epoch: u64, open_mode: OpenMode) -> BlockWalConfig {
        BlockWalConfig {
            cluster_id: "cluster".into(),
            node_id: NODE,
            epoch,
            open_mode,
            max_bytes_in_batch: 4 * BLOCK_SIZE,
            ..BlockWalConfig::defaults()
        }
    }

    fn service(device: &Arc<MemoryDevice>, config: BlockWalConfig) -> BlockWalService {
        BlockWalService::new(device.clone(), Arc::new(NoopReservationService), config)
    }

    fn service_with(
        device: &Arc<MemoryDevice>,
        reservation_service: Arc<dyn ReservationService>,
        config: BlockWalConfig,
    ) -> BlockWalService {
        BlockWalService::new(device.clone(), reservation_service, config)
    }

    fn other_node() -> BlockWalConfig {
        BlockWalConfig {
            node_id: NODE + 1,
            ..config(2, OpenMode::ReadWrite)
        }
    }

    fn other_cluster() -> BlockWalConfig {
        BlockWalConfig {
            cluster_id: "other".into(),
            ..config(2, OpenMode::ReadWrite)
        }
    }

    fn owner(device: &Arc<MemoryDevice>, epoch: u64) -> BlockWalService {
        service(device, config(epoch, OpenMode::ReadWrite))
    }

    fn takeover(device: &Arc<MemoryDevice>, epoch: u64) -> BlockWalService {
        service(device, config(epoch, OpenMode::Recovery))
    }

    async fn format_and_reset(wal: &BlockWalService) -> Vec<u64> {
        wal.format().await.unwrap();
        wal.start().await.unwrap();
        let recovered = base_offsets(&drain(wal).await);
        wal.reset().await.unwrap();

        recovered
    }

    async fn append_records(wal: &BlockWalService, count: u64) {
        for base_offset in 0..count {
            wal.append(record(1, base_offset, 100)).await.unwrap();
        }
    }

    async fn reset_owner(device: &Arc<MemoryDevice>, epoch: u64) -> (BlockWalService, Vec<u64>) {
        let wal = owner(device, epoch);
        let recovered = format_and_reset(&wal).await;

        (wal, recovered)
    }

    async fn write_records(device: &Arc<MemoryDevice>, epoch: u64, count: u64) {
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
        let taken = takeover(&blank, 1).start().await;

        assert!(on_blank.is_err());
        assert!(on_other.is_err());
        assert!(matches!(taken, Err(WalError::Refused(_))));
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
        let small = BlockWalConfig {
            capacity: Some(RING_START + 8 * BLOCK_SIZE),
            ..config(1, OpenMode::ReadWrite)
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
    async fn a_capacity_beyond_the_device_is_refused() {
        let device = device(16);
        let large = BlockWalConfig {
            capacity: Some(RING_START + 17 * BLOCK_SIZE),
            ..config(1, OpenMode::ReadWrite)
        };

        assert!(service(&device, large).format().await.is_err());
        assert_eq!(device.writes(), 0);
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

        assert!(takeover(&device, 1).start().await.is_err());
        assert!(takeover(&device, 2).start().await.is_ok());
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

    async fn taken_over(device: &Arc<MemoryDevice>) -> (BlockWalService, Vec<RecoverResult>) {
        let wal = takeover(device, 1);
        wal.start().await.unwrap();
        let recovered = drain(&wal).await;

        (wal, recovered)
    }

    #[tokio::test]
    async fn a_takeover_recovers_the_owners_log_and_never_writes_the_device() {
        let device = device(16);
        write_records(&device, 1, 3).await;
        let writes = device.writes();

        let (wal, recovered) = taken_over(&device).await;
        wal.reset().await.unwrap();
        wal.trim(recovered[2].record_offset).await.unwrap();
        wal.shutdown_gracefully().await;

        assert_eq!(base_offsets(&recovered), [0, 1, 2]);
        assert_eq!(device.writes(), writes);
    }

    #[tokio::test]
    async fn a_takeover_refuses_appends() {
        let device = device(16);
        write_records(&device, 1, 3).await;
        let (wal, _) = taken_over(&device).await;

        let refused = wal.submit(record(1, 9, 100));

        assert!(matches!(refused, Err(WalError::Refused(_))));
    }

    #[tokio::test]
    async fn a_takeover_reads_a_record_by_its_offset() {
        let device = device(16);
        write_records(&device, 1, 3).await;
        let (wal, recovered) = taken_over(&device).await;

        let read = wal.get(recovered[1].record_offset).await.unwrap();

        assert_eq!(read.encoded(), record(1, 1, 100).encoded());
    }

    #[tokio::test]
    async fn a_takeover_reports_the_owners_epoch_and_the_end_of_the_log() {
        let device = device(16);
        write_records(&device, 1, 3).await;

        let (wal, recovered) = taken_over(&device).await;

        assert_eq!(wal.metadata().epoch, 1);
        assert_eq!(
            wal.confirm_offset().offset,
            recovered[2].record_offset.offset - BULK_HEADER_SIZE_V1 as u64 + BLOCK_SIZE
        );
    }

    #[tokio::test]
    async fn a_takeover_can_be_repeated_and_the_owner_then_recovers_the_same_log() {
        let device = device(16);
        write_records(&device, 1, 3).await;

        for _ in 0..2 {
            let wal = takeover(&device, 1);
            wal.start().await.unwrap();
            assert_eq!(base_offsets(&drain(&wal).await), [0, 1, 2]);
            wal.reset().await.unwrap();
        }
        let (wal, recovered) = reset_owner(&device, 2).await;
        wal.shutdown_gracefully().await;
        let (_, after) = reset_owner(&device, 3).await;

        assert_eq!(recovered, [0, 1, 2]);
        assert!(after.is_empty());
    }

    #[tokio::test]
    async fn a_takeover_of_a_log_never_opened_finds_it_empty() {
        let device = device(16);
        owner(&device, 1).format().await.unwrap();
        let reservation = Arc::new(Recording::default());

        let wal = service_with(&device, reservation.clone(), config(1, OpenMode::Recovery));
        wal.start().await.unwrap();

        assert!(drain(&wal).await.is_empty());
        assert_eq!(*reservation.calls.lock().unwrap(), [(NODE, 1, true)]);
    }

    #[tokio::test]
    async fn a_takeover_refuses_a_log_opened_at_a_later_epoch() {
        let device = device(16);
        write_records(&device, 5, 1).await;

        assert!(takeover(&device, 4).start().await.is_err());
        assert!(takeover(&device, 5).start().await.is_ok());
    }

    #[tokio::test]
    async fn the_owner_joins_then_removes_the_earlier_epoch() {
        let device = device(16);
        let reservation = Arc::new(Recording::default());
        let open = |epoch| {
            service_with(
                &device,
                reservation.clone(),
                config(epoch, OpenMode::ReadWrite),
            )
        };
        owner(&device, 1).format().await.unwrap();

        open(1).start().await.unwrap();
        let first = std::mem::take(&mut *reservation.calls.lock().unwrap());
        open(2).start().await.unwrap();
        let second = reservation.calls.lock().unwrap().clone();

        assert_eq!(first, [(NODE, 1, false)]);
        assert_eq!(second, [(NODE, 2, false), (NODE, 1, true)]);
    }

    #[tokio::test]
    async fn a_takeover_removes_the_header_epoch_and_the_requested_epoch() {
        let device = device(16);
        write_records(&device, 1, 1).await;
        let reservation = Arc::new(Recording::default());
        let take = |epoch| {
            service_with(
                &device,
                reservation.clone(),
                config(epoch, OpenMode::Recovery),
            )
        };

        take(1).start().await.unwrap();
        let same = std::mem::take(&mut *reservation.calls.lock().unwrap());
        take(2).start().await.unwrap();
        let later = reservation.calls.lock().unwrap().clone();

        assert_eq!(same, [(NODE, 1, true)]);
        assert_eq!(later, [(NODE, 1, true), (NODE, 2, true)]);
    }

    #[tokio::test]
    async fn a_failed_reservation_fails_the_start_before_any_write() {
        let device = device(16);
        owner(&device, 1).format().await.unwrap();
        let writes = device.writes();
        let reservation = Arc::new(Recording::default());
        reservation.failing.store(true, Ordering::SeqCst);

        let started = service_with(&device, reservation, config(1, OpenMode::ReadWrite))
            .start()
            .await;

        assert!(matches!(started, Err(WalError::Fenced { .. })));
        assert_eq!(device.writes(), writes);
    }

    #[tokio::test]
    async fn a_takeover_starts_again_when_the_header_changes_under_it() {
        let device = device(16);
        write_records(&device, 1, 2).await;
        let current = stored_header(device.as_ref());
        let reservation = Arc::new(Interfering {
            device: device.clone(),
            next: current.trimmed(current.start_offset, current.trim_offset),
            interfered: AtomicBool::new(false),
            calls: Mutex::new(0),
        });

        let wal = service_with(&device, reservation.clone(), config(1, OpenMode::Recovery));
        wal.start().await.unwrap();

        assert_eq!(*reservation.calls.lock().unwrap(), 2);
        assert_eq!(wal.opened().unwrap().header, reservation.next);
        assert_eq!(base_offsets(&drain(&wal).await), [0, 1]);
    }

    async fn opened_and_reset(device: &Arc<MemoryDevice>, epoch: u64) -> Result<(), WalError> {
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
                let crashing = Arc::new(MemoryDevice::from_bytes(written_to.bytes()));
                crashing.crash_at(write, landed.clone());
                let reset = opened_and_reset(&crashing, 2).await;

                let after = Arc::new(MemoryDevice::from_bytes(crashing.bytes()));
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

                let after = Arc::new(MemoryDevice::from_bytes(crashing.bytes()));
                let wal = owner(&after, 1);
                wal.format().await.unwrap();
                wal.start().await.unwrap();

                assert!(crashed.is_err(), "write {write}, landed {landed:?}");
                assert!(drain(&wal).await.is_empty());
            }
        }
    }

    const SETTLE: Duration = Duration::from_secs(2);

    fn host_config(epoch: u64) -> BlockWalConfig {
        BlockWalConfig {
            path: PATH.into(),
            settle_time: SETTLE,
            verify_interval: Duration::ZERO,
            ..config(epoch, OpenMode::ReadWrite)
        }
    }

    async fn owner_with_records(host: &MemoryHost, epoch: u64, count: u64) -> BlockWalService {
        let wal = BlockWalService::open_owner(host, host_config(epoch)).unwrap();
        format_and_reset(&wal).await;
        append_records(&wal, count).await;

        wal
    }

    #[tokio::test]
    async fn a_peer_on_another_host_takes_the_log_over_and_the_owner_is_fenced() {
        let device = device(16);
        let (first, second) = (host(1, &device), host(2, &device));
        let owner = owner_with_records(&first, 1, 3).await;
        let writes = device.writes();

        let handle = second.open_reservation(Path::new(PATH)).unwrap();
        let peer = Arc::new(BlockReservationService::new(
            handle, "cluster", 4, 1, SETTLE,
        ));
        peer.join().unwrap();
        let takeover = BlockWalService::open_takeover(&second, host_config(1), peer).unwrap();
        takeover.start().await.unwrap();
        let taken = base_offsets(&drain(&takeover).await);
        let fenced = owner.append(record(1, 3, 100)).await;

        assert_eq!(taken, [0, 1, 2]);
        assert!(matches!(fenced, Err(WalError::Fenced { .. })));
        assert_eq!(device.writes(), writes);
        assert_eq!(first.registration(Path::new(PATH)).unwrap(), None);
    }

    #[tokio::test]
    async fn a_device_its_peers_already_reserved_is_formatted_by_joining_first() {
        let device = device(16);
        let (first, second) = (host(1, &device), host(2, &device));
        let handle = second.open_reservation(Path::new(PATH)).unwrap();
        BlockReservationService::new(handle, "cluster", 4, 1, SETTLE)
            .join()
            .unwrap();

        let owner = BlockWalService::open_owner(&first, host_config(1)).unwrap();
        owner.format().await.unwrap();
        owner.start().await.unwrap();

        assert_eq!(
            first.registration(Path::new(PATH)).unwrap(),
            Some(reservation_key("cluster", NODE, 1))
        );
        assert!(stored_header(device.as_ref()).epoch == 1);
    }

    #[tokio::test]
    async fn a_second_owner_on_the_host_is_refused_until_the_first_has_closed() {
        let device = device(16);
        let first = host(1, &device);
        let owner = owner_with_records(&first, 1, 1).await;

        let beside = BlockWalService::open_owner(&first, host_config(2)).err();
        let registered = first.registration(Path::new(PATH)).unwrap();
        owner.shutdown_gracefully().await;
        drop(owner);
        let after = BlockWalService::open_owner(&first, host_config(2));

        assert_eq!(beside.unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(registered, Some(reservation_key("cluster", NODE, 1)));
        assert!(after.is_ok());
    }

    #[tokio::test]
    async fn an_owner_restarted_on_its_host_recovers_without_waiting_to_settle() {
        let device = device(16);
        let first = host(1, &device);
        let owner = owner_with_records(&first, 1, 2).await;
        owner.shutdown_gracefully().await;
        drop(owner);

        let started = Instant::now();
        let again = BlockWalService::open_owner(&first, host_config(2)).unwrap();
        again.start().await.unwrap();
        let recovered = base_offsets(&drain(&again).await);

        assert_eq!(recovered, [0, 1]);
        assert!(started.elapsed() < SETTLE);
        assert_eq!(
            first.registration(Path::new(PATH)).unwrap(),
            Some(reservation_key("cluster", NODE, 2))
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_log_on_a_device_path_is_owned_taken_over_and_owned_again() {
        use crate::testing::DeviceFile;

        use super::super::linux::LinuxHost;

        let file = DeviceFile::new("uri", 64);
        let file_config = |epoch| {
            let uri = format!("0@block://{}?reservation=none", file.path().display());
            BlockWalConfig {
                cluster_id: "cluster".into(),
                node_id: NODE,
                epoch,
                ..BlockWalConfig::from_uri(&uri).unwrap()
            }
        };

        let owner = BlockWalService::open_owner(&LinuxHost, file_config(1)).unwrap();
        let unformatted = owner.start().await;
        owner.format().await.unwrap();
        owner.start().await.unwrap();
        owner.reset().await.unwrap();
        for base_offset in 0..5 {
            owner.append(record(1, base_offset, 500)).await.unwrap();
        }
        let beside = BlockWalService::open_owner(&LinuxHost, file_config(2)).err();
        owner.shutdown_gracefully().await;
        drop(owner);

        let takeover = BlockWalService::open_takeover(
            &LinuxHost,
            file_config(1),
            Arc::new(NoopReservationService),
        )
        .unwrap();
        takeover.start().await.unwrap();
        let taken = base_offsets(&drain(&takeover).await);
        let refused = takeover.submit(record(1, 9, 500)).is_err();
        drop(takeover);

        let again = BlockWalService::open_owner(&LinuxHost, file_config(2)).unwrap();
        again.start().await.unwrap();
        let own = base_offsets(&drain(&again).await);
        again.shutdown_gracefully().await;

        assert!(matches!(unformatted, Err(WalError::Refused(_))));
        assert_eq!(beside.unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(taken, [0, 1, 2, 3, 4]);
        assert!(refused);
        assert_eq!(own, [0, 1, 2, 3, 4]);
    }
}
