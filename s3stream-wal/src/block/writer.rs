use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::JoinHandle;
use std::time::Instant;

use futures::FutureExt;
use tokio::sync::oneshot;

use s3stream_codec::StreamRecordBatch;

use crate::bulk::{self, BULK_HEADER_SIZE_V1};
use crate::{
    AppendListener, AppendResult, PendingAppend, RecordOffset, ReservationService, WalError,
};

use super::config::BlockWalConfig;
use super::device::{Buffer, Device};
use super::header::DeviceHeader;
use super::index::{Entry, Index};
use super::ring::{Ring, bulk_size};

type Ack = oneshot::Sender<Result<AppendResult, WalError>>;
type Completion = oneshot::Sender<Result<(), WalError>>;

pub struct BlockWalWriter {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

struct Shared {
    device: Arc<dyn Device>,
    ring: Ring,
    reservation: Arc<dyn ReservationService>,
    config: BlockWalConfig,
    state: Mutex<State>,
    wake: Condvar,
    listener: RwLock<Option<AppendListener>>,
    verified_at: Mutex<Option<Instant>>,
}

struct State {
    phase: Phase,
    header: DeviceHeader,
    next_offset: u64,
    confirm_offset: u64,
    active: Active,
    sealed: VecDeque<Sealed>,
    unflushed: u64,
    index: Index,
    trims: Vec<Trim>,
    reset: Option<Completion>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Opening,
    Open,
    Fenced,
    Closing,
}

#[derive(Default)]
struct Active {
    records: Vec<PendingRecord>,
    body_length: u64,
}

struct PendingRecord {
    record: StreamRecordBatch,
    size: u64,
    ack: Ack,
}

struct Sealed {
    offset: u64,
    size: u64,
    body_length: u64,
    records: Vec<PendingRecord>,
}

struct Trim {
    trim_offset: i64,
    completion: Completion,
}

enum Work {
    Bulk { sealed: Sealed, trim_offset: i64 },
    Trim(Vec<Trim>),
    Reset(Completion),
    Stop,
}

#[derive(Default)]
struct Waiters {
    acks: Vec<Ack>,
    completions: Vec<Completion>,
}

impl BlockWalWriter {
    pub fn new(
        device: Arc<dyn Device>,
        ring: Ring,
        header: DeviceHeader,
        reservation: Arc<dyn ReservationService>,
        config: BlockWalConfig,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            device,
            ring,
            reservation,
            config,
            state: Mutex::new(State {
                phase: Phase::Opening,
                header,
                next_offset: header.start_offset,
                confirm_offset: header.start_offset,
                active: Active::default(),
                sealed: VecDeque::new(),
                unflushed: 0,
                index: Index::default(),
                trims: Vec::new(),
                reset: None,
            }),
            wake: Condvar::new(),
            listener: RwLock::new(None),
            verified_at: Mutex::new(None),
        });

        let worker = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name("block-wal-writer".into())
            .spawn(move || worker.run())?;

        Ok(Self {
            shared,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub fn submit(&self, record: StreamRecordBatch) -> Result<PendingAppend, WalError> {
        let shared = &self.shared;
        let limit = shared.config.max_unflushed_bytes;
        let size = bulk::frame_size(&record);
        if size > limit {
            return Err(WalError::RecordTooLarge { size, max: limit });
        }

        let alone = bulk_size(size);
        let half = shared.ring.size() / 2;
        if alone > half {
            return Err(WalError::RecordTooLarge {
                size: alone,
                max: half,
            });
        }

        let mut state = shared.state();
        match state.phase {
            Phase::Opening => return Err(WalError::NotInitialized),
            Phase::Open => {}
            Phase::Fenced => return Err(shared.fenced_error()),
            Phase::Closing => return Err(WalError::Shutdown),
        }
        if state.unflushed + size > limit {
            return Err(WalError::OverCapacity {
                unconfirmed_bytes: state.unflushed,
                cap_bytes: limit,
            });
        }

        let grown = bulk_size(state.active.body_length + size);
        if !state.active.records.is_empty() && grown > shared.config.max_bytes_in_batch {
            state.seal();
        }

        let bulk = bulk_size(state.active.body_length + size);
        let free = shared
            .ring
            .free(state.header.start_offset, state.next_offset);
        if bulk > free {
            return Err(WalError::OverCapacity {
                unconfirmed_bytes: shared.ring.size() - free + bulk,
                cap_bytes: shared.ring.size(),
            });
        }

        let (ack, durable) = oneshot::channel();
        state
            .active
            .records
            .push(PendingRecord { record, size, ack });
        state.active.body_length += size;
        state.unflushed += size;
        drop(state);
        shared.wake.notify_all();

        Ok(PendingAppend {
            durable: durable
                .map(|result| result.unwrap_or(Err(WalError::Shutdown)))
                .boxed(),
        })
    }

    pub async fn trim(&self, offset: u64) -> Result<(), WalError> {
        self.request(|state, completion| {
            state.trims.push(Trim {
                trim_offset: offset as i64,
                completion,
            });
            Ok(())
        })
        .await
    }

    pub async fn reset(&self) -> Result<(), WalError> {
        self.request(|state, completion| {
            let idle = state.active.records.is_empty() && state.sealed.is_empty();
            if !idle || state.reset.is_some() {
                return Err(WalError::Refused(
                    "a reset needs a log with no append in flight".into(),
                ));
            }

            state.reset = Some(completion);
            Ok(())
        })
        .await
    }

    pub fn set_append_listener(&self, listener: AppendListener) {
        *self.shared.listener.write().expect("listener poisoned") = Some(listener);
    }

    pub fn confirm_offset(&self) -> RecordOffset {
        RecordOffset {
            epoch: self.shared.config.epoch,
            offset: self.shared.state().confirm_offset,
            size: 0,
        }
    }

    pub fn entries(&self, start: u64, end: u64) -> Vec<Entry> {
        self.shared.state().index.between(start, end).collect()
    }

    pub fn close(&self) {
        self.shared.close();

        let thread = self.thread.lock().expect("writer thread poisoned").take();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }

    async fn request(
        &self,
        enqueue: impl FnOnce(&mut State, Completion) -> Result<(), WalError>,
    ) -> Result<(), WalError> {
        let (completion, completed) = oneshot::channel();
        {
            let mut state = self.shared.state();
            match state.phase {
                Phase::Opening | Phase::Open => {}
                Phase::Fenced => return Err(self.shared.fenced_error()),
                Phase::Closing => return Err(WalError::Shutdown),
            }

            enqueue(&mut state, completion)?;
        }
        self.shared.wake.notify_all();

        completed.await.unwrap_or(Err(WalError::Shutdown))
    }
}

impl Drop for BlockWalWriter {
    fn drop(&mut self) {
        self.shared.close();
    }
}

impl State {
    fn seal(&mut self) {
        let active = std::mem::take(&mut self.active);
        let size = bulk_size(active.body_length);
        self.sealed.push_back(Sealed {
            offset: self.next_offset,
            size,
            body_length: active.body_length,
            records: active.records,
        });

        self.next_offset += size;
    }

    fn fence(&mut self) -> Waiters {
        self.phase = Phase::Fenced;

        let sealed = self.sealed.drain(..).flat_map(|sealed| sealed.records);
        let active = std::mem::take(&mut self.active).records;
        let acks = sealed.chain(active).map(|pending| pending.ack).collect();

        let trims = self.trims.drain(..).map(|trim| trim.completion);
        let completions = trims.chain(self.reset.take()).collect();

        Waiters { acks, completions }
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("writer state poisoned")
    }

    fn close(&self) {
        let mut state = self.state();
        if state.phase != Phase::Fenced {
            state.phase = Phase::Closing;
        }
        drop(state);

        self.wake.notify_all();
    }

    fn fenced_error(&self) -> WalError {
        WalError::Fenced {
            node_id: self.config.node_id,
            our_epoch: self.config.epoch,
        }
    }

    fn run(&self) {
        loop {
            match self.next_work() {
                Work::Bulk {
                    sealed,
                    trim_offset,
                } => self.write_bulk(sealed, trim_offset),
                Work::Trim(trims) => self.write_trim(trims),
                Work::Reset(completion) => self.write_reset(completion),
                Work::Stop => return,
            }
        }
    }

    fn next_work(&self) -> Work {
        let mut state = self.state();
        loop {
            if state.phase == Phase::Fenced {
                return Work::Stop;
            }

            if let Some(completion) = state.reset.take() {
                return Work::Reset(completion);
            }
            if !state.trims.is_empty() {
                return Work::Trim(std::mem::take(&mut state.trims));
            }
            if state.sealed.is_empty() && !state.active.records.is_empty() {
                state.seal();
            }
            if let Some(sealed) = state.sealed.pop_front() {
                let trim_offset = state.header.trim_offset;
                return Work::Bulk {
                    sealed,
                    trim_offset,
                };
            }

            if state.phase == Phase::Closing {
                return Work::Stop;
            }
            state = self.wake.wait(state).expect("writer state poisoned");
        }
    }

    fn write_bulk(&self, mut sealed: Sealed, trim_offset: i64) {
        sealed
            .records
            .sort_by(|a, b| bulk::order(&a.record, &b.record));
        let ordered: Vec<&StreamRecordBatch> = sealed
            .records
            .iter()
            .map(|pending| &pending.record)
            .collect();

        let mut buffer = Buffer::zeroed(sealed.size);
        let mut bytes = &mut buffer[..];
        let offsets = bulk::encode(
            &mut bytes,
            &ordered,
            sealed.offset + BULK_HEADER_SIZE_V1 as u64,
            self.config.node_id,
            self.config.epoch,
            trim_offset,
        );

        let written = self
            .ring
            .write(self.device.as_ref(), sealed.offset, &buffer);
        if written.is_err() || !self.verified() {
            let mut waiters = self.state().fence();
            waiters
                .acks
                .extend(sealed.records.into_iter().map(|pending| pending.ack));
            self.fail(waiters);
            return;
        }

        let end = sealed.offset + sealed.size;
        {
            let mut state = self.state();
            state.index.push(Entry {
                offset: sealed.offset,
                size: sealed.size,
                last_record: offsets.last().copied().unwrap_or(sealed.offset),
            });
            state.confirm_offset = end;
            state.unflushed -= sealed.body_length;
        }
        self.acknowledge(sealed.records, &offsets, end);
    }

    fn acknowledge(&self, records: Vec<PendingRecord>, offsets: &[u64], end: u64) {
        let listener = self.listener.read().expect("listener poisoned").clone();
        let epoch = self.config.epoch;

        for (index, pending) in records.into_iter().enumerate() {
            let next = offsets.get(index + 1).copied().unwrap_or(end);
            let result = AppendResult {
                record_offset: RecordOffset {
                    epoch,
                    offset: offsets[index],
                    size: pending.size as u32,
                },
                next_offset: RecordOffset {
                    epoch,
                    offset: next,
                    size: 0,
                },
            };

            if let Some(listener) = &listener {
                listener(&pending.record, result.record_offset, result.next_offset);
            }
            let _ = pending.ack.send(Ok(result));
        }
    }

    fn write_trim(&self, trims: Vec<Trim>) {
        let trim_offset = trims
            .iter()
            .map(|trim| trim.trim_offset)
            .max()
            .unwrap_or(-1);

        let next = {
            let mut state = self.state();
            if trim_offset <= state.header.trim_offset {
                None
            } else {
                let start_offset = state
                    .index
                    .trim(trim_offset as u64)
                    .unwrap_or(state.header.start_offset);
                Some(state.header.trimmed(start_offset, trim_offset))
            }
        };

        let written = match next {
            Some(header) => self.store(header),
            None => Ok(()),
        };
        self.complete(trims.into_iter().map(|trim| trim.completion), written);
    }

    fn write_reset(&self, completion: Completion) {
        let header = {
            let state = self.state();
            let start_offset = self.ring.next_lap(state.header.start_offset);
            state.header.reset(start_offset)
        };

        let written = self.store(header);
        if written.is_ok() {
            let mut state = self.state();
            state.next_offset = header.start_offset;
            state.confirm_offset = header.start_offset;
            state.index = Index::default();
            if state.phase == Phase::Opening {
                state.phase = Phase::Open;
            }
        }
        self.complete(std::iter::once(completion), written);
    }

    fn store(&self, header: DeviceHeader) -> io::Result<()> {
        header.store(self.device.as_ref())?;
        self.state().header = header;

        Ok(())
    }

    fn complete(&self, completions: impl Iterator<Item = Completion>, written: io::Result<()>) {
        match written {
            Ok(()) => completions.for_each(|completion| {
                let _ = completion.send(Ok(()));
            }),
            Err(_) => {
                let mut waiters = self.state().fence();
                waiters.completions.extend(completions);
                self.fail(waiters);
            }
        }
    }

    fn verified(&self) -> bool {
        let mut verified_at = self.verified_at.lock().expect("verification poisoned");
        let recent = verified_at.is_some_and(|at| at.elapsed() <= self.config.verify_interval);
        if recent {
            return true;
        }

        let started = Instant::now();
        let verified = futures::executor::block_on(self.reservation.verify(
            self.config.node_id,
            self.config.epoch,
            false,
        ));
        if !matches!(verified, Ok(true)) {
            return false;
        }

        *verified_at = Some(started);
        true
    }

    fn fail(&self, waiters: Waiters) {
        for ack in waiters.acks {
            let _ = ack.send(Err(self.fenced_error()));
        }
        for completion in waiters.completions {
            let _ = completion.send(Err(self.fenced_error()));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::executor::block_on;
    use proptest::prelude::*;

    use crate::testing::{base_offsets, device, record, scan};
    use crate::{NoopReservationService, RecoverResult};

    use super::super::device::BLOCK;
    use super::super::memory::MemoryDevice;
    use super::super::ring::RING_START;
    use super::*;

    const NODE: u32 = 3;
    const START: u64 = 40 * BLOCK;
    const BULK_HEADER: u64 = BULK_HEADER_SIZE_V1 as u64;

    struct Log {
        device: Arc<dyn Device>,
        writer: BlockWalWriter,
        recovered: Vec<RecoverResult>,
    }

    impl Log {
        fn header(&self) -> DeviceHeader {
            DeviceHeader::load(self.device.as_ref()).unwrap().unwrap()
        }
    }

    struct Gated {
        inner: MemoryDevice,
        gate: Mutex<Gate>,
        changed: Condvar,
    }

    struct Gate {
        open: bool,
        entered: u64,
    }

    impl Gated {
        fn new(blocks: u64) -> Arc<Self> {
            Arc::new(Self {
                inner: MemoryDevice::new(RING_START + blocks * BLOCK),
                gate: Mutex::new(Gate {
                    open: true,
                    entered: 0,
                }),
                changed: Condvar::new(),
            })
        }

        fn hold(&self) {
            self.gate.lock().unwrap().open = false;
        }

        fn release(&self) {
            self.gate.lock().unwrap().open = true;
            self.changed.notify_all();
        }

        fn entered(&self) -> u64 {
            self.gate.lock().unwrap().entered
        }

        fn wait_entered(&self, count: u64) {
            let mut gate = self.gate.lock().unwrap();
            while gate.entered < count {
                gate = self.changed.wait(gate).unwrap();
            }
        }
    }

    impl Device for Gated {
        fn size(&self) -> u64 {
            self.inner.size()
        }

        fn read(&self, position: u64, bytes: &mut [u8]) -> io::Result<()> {
            self.inner.read(position, bytes)
        }

        fn write(&self, position: u64, bytes: &[u8]) -> io::Result<()> {
            let mut gate = self.gate.lock().unwrap();
            gate.entered += 1;
            self.changed.notify_all();
            while !gate.open {
                gate = self.changed.wait(gate).unwrap();
            }
            drop(gate);

            self.inner.write(position, bytes)
        }
    }

    fn config(epoch: u64) -> BlockWalConfig {
        BlockWalConfig {
            node_id: NODE,
            epoch,
            max_bytes_in_batch: 4 * BLOCK,
            max_unflushed_bytes: 1 << 20,
            ..BlockWalConfig::defaults()
        }
    }

    fn open_header(device: &dyn Device, epoch: u64, start: u64) -> io::Result<DeviceHeader> {
        let earlier = match DeviceHeader::load(device)? {
            Some(header) => header,
            None => DeviceHeader::format(device, 1, NODE, device.size(), start)?,
        };
        let header = earlier.opened(epoch);
        header.store(device)?;

        Ok(header)
    }

    fn open_reserved(
        device: Arc<dyn Device>,
        start: u64,
        reservation: Arc<dyn ReservationService>,
        config: BlockWalConfig,
    ) -> Result<Log, WalError> {
        let header = open_header(device.as_ref(), config.epoch, start)?;
        let (recovered, _) = scan(device.clone(), header)?;

        let ring = Ring::new(header.capacity).unwrap();
        let writer = BlockWalWriter::new(device.clone(), ring, header, reservation, config)?;
        block_on(writer.reset())?;

        Ok(Log {
            device,
            writer,
            recovered,
        })
    }

    fn open_with(device: Arc<dyn Device>, start: u64, config: BlockWalConfig) -> Log {
        open_reserved(device, start, Arc::new(NoopReservationService), config).unwrap()
    }

    fn open(device: Arc<dyn Device>, epoch: u64) -> Log {
        open_with(device, START, config(epoch))
    }

    fn append(log: &Log, record: StreamRecordBatch) -> Result<AppendResult, WalError> {
        block_on(log.writer.submit(record)?.durable)
    }

    fn reopened(device: &MemoryDevice) -> Arc<MemoryDevice> {
        Arc::new(MemoryDevice::from_bytes(device.bytes()))
    }

    #[test]
    fn appends_are_refused_before_the_first_reset() {
        let device = device(16);
        let header = open_header(device.as_ref(), 1, START).unwrap();
        let ring = Ring::new(header.capacity).unwrap();

        let writer = BlockWalWriter::new(
            device,
            ring,
            header,
            Arc::new(NoopReservationService),
            config(1),
        )
        .unwrap();

        assert!(matches!(
            writer.submit(record(1, 0, 10)),
            Err(WalError::NotInitialized)
        ));
    }

    #[test]
    fn an_acknowledged_append_is_recovered_with_its_offset_and_bytes() {
        let device = device(16);
        let log = open(device.clone(), 1);

        let results: Vec<_> = (0..3)
            .map(|base| append(&log, record(1, base, 100)).unwrap())
            .collect();
        log.writer.close();

        let again = open(reopened(&device), 2);
        assert_eq!(base_offsets(&again.recovered), [0, 1, 2]);
        for (recovered, result) in again.recovered.iter().zip(&results) {
            assert_eq!(recovered.record_offset, result.record_offset);
            assert_eq!(recovered.record_offset.epoch, 1);
        }
        assert_eq!(
            again.recovered[1].record.encoded(),
            record(1, 1, 100).encoded()
        );
    }

    #[test]
    fn the_first_bulk_starts_one_lap_after_the_start() {
        let device = device(16);
        let log = open(device, 1);

        let result = append(&log, record(1, 0, 100)).unwrap();

        let start = START + 16 * BLOCK;
        assert_eq!(log.header().start_offset, start);
        assert_eq!(result.record_offset.offset, start + BULK_HEADER);
        assert_eq!(result.next_offset.offset, start + BLOCK);
        assert_eq!(log.writer.confirm_offset().offset, start + BLOCK);
    }

    #[test]
    fn records_submitted_during_a_write_share_the_next_bulk() {
        let device = Gated::new(16);
        let log = open(device.clone(), 1);
        let before = device.entered();

        device.hold();
        let first = log.writer.submit(record(1, 0, 100)).unwrap();
        device.wait_entered(before + 1);
        let second = log.writer.submit(record(1, 1, 100)).unwrap();
        let third = log.writer.submit(record(1, 2, 100)).unwrap();
        device.release();

        let first = block_on(first.durable).unwrap();
        let second = block_on(second.durable).unwrap();
        let third = block_on(third.durable).unwrap();
        assert_eq!(
            second.record_offset.offset,
            first.next_offset.offset + BULK_HEADER
        );
        assert_eq!(third.record_offset.offset, second.next_offset.offset);
        assert_eq!(device.entered(), before + 2);
    }

    #[test]
    fn a_reset_is_refused_while_a_record_waits_to_be_written() {
        let device = Gated::new(16);
        let log = open(device.clone(), 1);
        let before = device.entered();

        device.hold();
        let first = log.writer.submit(record(1, 0, 100)).unwrap();
        device.wait_entered(before + 1);
        let second = log.writer.submit(record(1, 1, 100)).unwrap();
        let reset = log.writer.reset().now_or_never();
        device.release();

        assert!(matches!(reset, Some(Err(WalError::Refused(_)))));
        block_on(first.durable).unwrap();
        block_on(second.durable).unwrap();
    }

    #[test]
    fn a_bulk_is_sealed_before_it_would_pass_the_limit() {
        let device = Gated::new(32);
        let log = open_with(
            device.clone(),
            START,
            BlockWalConfig {
                max_bytes_in_batch: 2 * BLOCK,
                ..config(1)
            },
        );
        let before = device.entered();

        device.hold();
        let first = log.writer.submit(record(1, 0, 100)).unwrap();
        device.wait_entered(before + 1);
        let pending: Vec<_> = (1..4)
            .map(|base| log.writer.submit(record(1, base, 3000)).unwrap())
            .collect();
        device.release();

        let first = block_on(first.durable).unwrap();
        let results: Vec<_> = pending
            .into_iter()
            .map(|pending| block_on(pending.durable).unwrap())
            .collect();
        let second_bulk = first.next_offset.offset;
        assert_eq!(results[0].record_offset.offset, second_bulk + BULK_HEADER);
        assert_eq!(results[1].next_offset.offset, second_bulk + 2 * BLOCK);
        assert_eq!(
            results[2].record_offset.offset,
            second_bulk + 2 * BLOCK + BULK_HEADER
        );
    }

    #[test]
    fn records_in_a_bulk_are_ordered_by_stream_and_acknowledged_in_that_order() {
        let device = Gated::new(16);
        let log = open(device.clone(), 1);
        let heard = Arc::new(Mutex::new(Vec::new()));
        let sink = heard.clone();
        log.writer
            .set_append_listener(Arc::new(move |record, offset, _| {
                sink.lock().unwrap().push((
                    record.stream_id(),
                    record.base_offset(),
                    offset.offset,
                ));
            }));
        let before = device.entered();

        device.hold();
        let first = log.writer.submit(record(9, 0, 10)).unwrap();
        device.wait_entered(before + 1);
        let later = log.writer.submit(record(2, 0, 10)).unwrap();
        let earlier = log.writer.submit(record(1, 5, 10)).unwrap();
        device.release();

        block_on(first.durable).unwrap();
        let later = block_on(later.durable).unwrap();
        let earlier = block_on(earlier.durable).unwrap();
        assert!(earlier.record_offset.offset < later.record_offset.offset);
        let heard = heard.lock().unwrap().clone();
        assert_eq!(
            heard
                .iter()
                .map(|(stream, base, _)| (*stream, *base))
                .collect::<Vec<_>>(),
            [(9, 0), (1, 5), (2, 0)]
        );
        assert!(heard.windows(2).all(|pair| pair[0].2 < pair[1].2));
    }

    #[test]
    fn a_bulk_that_reaches_the_device_end_wraps_and_is_recovered() {
        let device = device(8);
        let log = open_with(device.clone(), 6 * BLOCK, config(1));

        let result = append(&log, record(1, 0, 10_000)).unwrap();
        log.writer.close();

        let ring = Ring::new(device.size()).unwrap();
        assert_eq!(
            ring.position(result.record_offset.offset - BULK_HEADER),
            RING_START + 6 * BLOCK
        );
        let again = open_with(reopened(&device), 6 * BLOCK, config(2));
        assert_eq!(base_offsets(&again.recovered), [0]);
        assert_eq!(
            again.recovered[0].record.encoded(),
            record(1, 0, 10_000).encoded()
        );
    }

    #[test]
    fn a_full_ring_refuses_appends_until_a_trim_frees_space() {
        let device = device(8);
        let log = open(device, 1);
        let results: Vec<_> = (0..8)
            .map(|base| append(&log, record(1, base, 100)).unwrap())
            .collect();

        let full = log.writer.submit(record(1, 8, 100)).err().unwrap();
        block_on(log.writer.trim(results[1].record_offset.offset)).unwrap();

        assert!(matches!(full, WalError::OverCapacity { .. }));
        append(&log, record(1, 8, 100)).unwrap();
        append(&log, record(1, 9, 100)).unwrap();
        assert!(matches!(
            log.writer.submit(record(1, 10, 100)),
            Err(WalError::OverCapacity { .. })
        ));
    }

    #[test]
    fn space_is_not_reused_while_its_trim_is_still_being_written() {
        let device = Gated::new(8);
        let log = Arc::new(open(device.clone(), 1));
        let results: Vec<_> = (0..8)
            .map(|base| append(&log, record(1, base, 100)).unwrap())
            .collect();
        let before = device.entered();

        device.hold();
        let trimming = {
            let log = log.clone();
            let offset = results[3].record_offset.offset;
            std::thread::spawn(move || block_on(log.writer.trim(offset)))
        };
        device.wait_entered(before + 1);
        let during = log.writer.submit(record(1, 8, 100)).err().unwrap();
        device.release();
        trimming.join().unwrap().unwrap();

        assert!(matches!(during, WalError::OverCapacity { .. }));
        append(&log, record(1, 8, 100)).unwrap();
    }

    #[test]
    fn unconfirmed_bytes_are_capped() {
        let device = Gated::new(64);
        let frame = 24 + record(1, 0, 1000).encoded().len() as u64;
        let log = open_with(
            device.clone(),
            START,
            BlockWalConfig {
                max_unflushed_bytes: 3 * frame,
                ..config(1)
            },
        );
        let before = device.entered();

        device.hold();
        let first = log.writer.submit(record(1, 0, 1000)).unwrap();
        device.wait_entered(before + 1);
        let second = log.writer.submit(record(1, 1, 1000)).unwrap();
        let third = log.writer.submit(record(1, 2, 1000)).unwrap();
        let capped = log.writer.submit(record(1, 3, 1000)).err().unwrap();
        device.release();

        assert!(matches!(
            capped,
            WalError::OverCapacity { cap_bytes, .. } if cap_bytes == 3 * frame
        ));
        for pending in [first, second, third] {
            block_on(pending.durable).unwrap();
        }
        append(&log, record(1, 3, 1000)).unwrap();
    }

    #[test]
    fn a_record_larger_than_half_the_ring_is_refused() {
        let device = device(8);
        let log = open(device, 1);

        let refused = log
            .writer
            .submit(record(1, 0, 5 * BLOCK as usize))
            .err()
            .unwrap();

        assert!(matches!(
            refused,
            WalError::RecordTooLarge { max, .. } if max == 4 * BLOCK
        ));
        append(&log, record(1, 0, 3 * BLOCK as usize)).unwrap();
    }

    #[test]
    fn trims_out_of_order_never_move_the_start_back() {
        let device = device(16);
        let log = open(device.clone(), 1);
        let results: Vec<_> = (0..4)
            .map(|base| append(&log, record(1, base, 100)).unwrap())
            .collect();

        block_on(log.writer.trim(results[2].record_offset.offset)).unwrap();
        let ahead = log.header();
        block_on(log.writer.trim(results[0].record_offset.offset)).unwrap();

        assert_eq!(log.header(), ahead);
        assert_eq!(
            ahead.start_offset,
            results[3].record_offset.offset - BULK_HEADER
        );
        assert_eq!(ahead.trim_offset, results[2].record_offset.offset as i64);
        log.writer.close();
        let again = open(reopened(&device), 2);
        assert_eq!(base_offsets(&again.recovered), [3]);
    }

    #[test]
    fn a_trim_inside_a_bulk_keeps_the_bulk_and_recovery_skips_what_was_trimmed() {
        let device = Gated::new(16);
        let log = open(device.clone(), 1);
        let before = device.entered();
        device.hold();
        let first = log.writer.submit(record(1, 0, 100)).unwrap();
        device.wait_entered(before + 1);
        let second = log.writer.submit(record(1, 1, 100)).unwrap();
        let third = log.writer.submit(record(1, 2, 100)).unwrap();
        device.release();
        block_on(first.durable).unwrap();
        let second = block_on(second.durable).unwrap();
        block_on(third.durable).unwrap();

        block_on(log.writer.trim(second.record_offset.offset)).unwrap();

        assert_eq!(
            log.header().start_offset,
            second.record_offset.offset - BULK_HEADER
        );
        log.writer.close();
        let again = open(Arc::new(MemoryDevice::from_bytes(device.inner.bytes())), 2);
        assert_eq!(base_offsets(&again.recovered), [2]);
    }

    #[test]
    fn a_trim_of_everything_moves_the_start_to_the_end_of_the_log() {
        let device = device(16);
        let log = open(device.clone(), 1);
        let last = (0..3)
            .map(|base| append(&log, record(1, base, 100)).unwrap())
            .last()
            .unwrap();

        block_on(log.writer.trim(last.record_offset.offset)).unwrap();

        assert_eq!(
            log.header().start_offset,
            log.writer.confirm_offset().offset
        );
        log.writer.close();
        assert!(open(reopened(&device), 2).recovered.is_empty());
    }

    #[test]
    fn a_write_error_fences_the_log() {
        let device = device(16);
        let log = open(device.clone(), 1);
        append(&log, record(1, 0, 100)).unwrap();
        device.crash_at(device.writes(), vec![]);

        let failed = append(&log, record(1, 1, 100)).err().unwrap();

        assert!(matches!(
            failed,
            WalError::Fenced {
                node_id: NODE,
                our_epoch: 1
            }
        ));
        assert!(matches!(
            log.writer.submit(record(1, 2, 100)),
            Err(WalError::Fenced { .. })
        ));
        assert!(matches!(
            block_on(log.writer.trim(0)),
            Err(WalError::Fenced { .. })
        ));
    }

    #[test]
    fn a_failed_header_write_fences_the_log() {
        let device = device(16);
        let log = open(device.clone(), 1);
        let result = append(&log, record(1, 0, 100)).unwrap();
        device.crash_at(device.writes(), vec![]);

        let failed = block_on(log.writer.trim(result.record_offset.offset))
            .err()
            .unwrap();

        assert!(matches!(failed, WalError::Fenced { .. }));
        assert!(matches!(
            log.writer.submit(record(1, 1, 100)),
            Err(WalError::Fenced { .. })
        ));
    }

    #[test]
    fn a_torn_bulk_is_not_recovered_and_the_bulks_before_it_are() {
        for landed in [vec![0], vec![1, 2], vec![0, 2], vec![]] {
            let device = device(16);
            let log = open(device.clone(), 1);
            append(&log, record(1, 0, 100)).unwrap();
            append(&log, record(1, 1, 100)).unwrap();
            device.crash_at(device.writes(), landed.clone());

            append(&log, record(1, 2, 10_000)).unwrap_err();

            let again = open(reopened(&device), 2);
            assert_eq!(base_offsets(&again.recovered), [0, 1], "landed {landed:?}");
        }
    }

    #[test]
    fn an_unacknowledged_bulk_that_landed_whole_is_recovered() {
        let device = device(16);
        let log = open(device.clone(), 1);
        append(&log, record(1, 0, 100)).unwrap();
        device.crash_at(device.writes(), vec![0, 1, 2]);

        append(&log, record(1, 1, 10_000)).unwrap_err();

        let again = open(reopened(&device), 2);
        assert_eq!(base_offsets(&again.recovered), [0, 1]);
    }

    #[test]
    fn after_a_reset_no_earlier_bytes_are_recovered() {
        let device = device(16);
        let log = open(device.clone(), 1);
        append(&log, record(1, 0, 100)).unwrap();
        append(&log, record(1, 1, 100)).unwrap();
        log.writer.close();

        let device = reopened(&device);
        let second = open(device.clone(), 2);
        let recovered = base_offsets(&second.recovered);
        second.writer.close();
        let third = open(reopened(&device), 3);

        assert_eq!(recovered, [0, 1]);
        assert!(third.recovered.is_empty());
    }

    #[test]
    fn a_write_from_before_a_reset_that_lands_late_is_never_recovered() {
        let device = device(16);
        let ring = Ring::new(device.size()).unwrap();
        let log = open(device.clone(), 1);
        let early = append(&log, record(1, 0, 100)).unwrap();
        log.writer.close();
        let position = ring.position(early.record_offset.offset - BULK_HEADER) as usize;
        let stale = device.bytes()[position..position + BLOCK as usize].to_vec();

        let second = reopened(&device);
        let log = open(second.clone(), 2);
        let fresh = append(&log, record(1, 1, 100)).unwrap();
        log.writer.close();
        let mut bytes = second.bytes();
        bytes[position..position + BLOCK as usize].copy_from_slice(&stale);

        let third = open(Arc::new(MemoryDevice::from_bytes(bytes)), 3);

        assert_eq!(
            ring.position(fresh.record_offset.offset - BULK_HEADER) as usize,
            position
        );
        assert!(third.recovered.is_empty());
    }

    #[test]
    fn a_log_recovered_but_not_reset_is_recovered_again() {
        let device = device(16);
        let log = open(device.clone(), 1);
        append(&log, record(1, 0, 100)).unwrap();
        log.writer.close();

        let device = reopened(&device);
        let header = open_header(device.as_ref(), 2, START).unwrap();
        let (first, _) = scan(device.clone(), header).unwrap();
        let again = open(reopened(&device), 3);

        assert_eq!(base_offsets(&first), [0]);
        assert_eq!(base_offsets(&again.recovered), [0]);
    }

    #[test]
    fn a_format_at_another_offset_does_not_replay_a_bulk_left_at_the_same_position() {
        let device = device(16);
        let ring = Ring::new(device.size()).unwrap();
        let log = open(device.clone(), 1);
        let left = append(&log, record(1, 0, 100)).unwrap();
        log.writer.close();
        let mut bytes = device.bytes();
        bytes[..RING_START as usize].fill(0);
        let left_at = left.record_offset.offset - BULK_HEADER;
        let another = left_at + 2 * ring.size();

        let again = open_with(
            Arc::new(MemoryDevice::from_bytes(bytes)),
            another,
            config(2),
        );

        assert_eq!(ring.position(another), ring.position(left_at));
        assert!(again.recovered.is_empty());
    }

    #[test]
    fn closing_writes_the_active_bulk() {
        let device = device(16);
        let log = open(device.clone(), 1);

        let pending = log.writer.submit(record(1, 0, 100)).unwrap();
        log.writer.close();

        block_on(pending.durable).unwrap();
        assert!(matches!(
            log.writer.submit(record(1, 1, 100)),
            Err(WalError::Shutdown)
        ));
        assert_eq!(base_offsets(&open(reopened(&device), 2).recovered), [0]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_log_on_a_raw_device_is_written_trimmed_and_recovered() {
        use crate::testing::DeviceFile;

        use super::super::device::RawDevice;

        let file = DeviceFile::new("log", 64);
        let device = Arc::new(RawDevice::open(file.path()).unwrap());
        let log = open(device.clone(), 1);
        let results: Vec<_> = (0..6)
            .map(|base| append(&log, record(1, base, 3000 * (base as usize % 3 + 1))).unwrap())
            .collect();
        block_on(log.writer.trim(results[1].record_offset.offset)).unwrap();
        log.writer.close();
        drop(log);
        drop(device);

        let again = open(Arc::new(RawDevice::open(file.path()).unwrap()), 2);
        again.writer.close();

        assert_eq!(base_offsets(&again.recovered), [2, 3, 4, 5]);
    }

    struct Verifying {
        verified: Mutex<Result<bool, ()>>,
        calls: Mutex<usize>,
    }

    impl Verifying {
        fn new(verified: Result<bool, ()>) -> Arc<Self> {
            Arc::new(Self {
                verified: Mutex::new(verified),
                calls: Mutex::new(0),
            })
        }

        fn log(self: &Arc<Self>, device: Arc<dyn Device>, interval: Duration) -> Log {
            let verifying = BlockWalConfig {
                verify_interval: interval,
                ..config(1)
            };

            open_reserved(device, START, self.clone(), verifying).unwrap()
        }
    }

    #[async_trait::async_trait]
    impl ReservationService for Verifying {
        async fn acquire(&self, _: u32, _: u64, _: bool) -> Result<(), WalError> {
            Ok(())
        }

        async fn verify(&self, _: u32, _: u64, _: bool) -> Result<bool, WalError> {
            *self.calls.lock().unwrap() += 1;

            self.verified
                .lock()
                .unwrap()
                .map_err(|()| WalError::Recovery("the device did not answer".into()))
        }
    }

    #[test]
    fn a_registration_is_verified_once_within_the_interval() {
        let reservation = Verifying::new(Ok(true));
        let log = reservation.log(device(16), Duration::from_secs(3600));

        for base in 0..3 {
            append(&log, record(1, base, 100)).unwrap();
        }

        assert_eq!(*reservation.calls.lock().unwrap(), 1);
    }

    #[test]
    fn a_stale_verification_is_renewed_before_the_next_acknowledgement() {
        let reservation = Verifying::new(Ok(true));
        let log = reservation.log(device(16), Duration::ZERO);

        for base in 0..3 {
            append(&log, record(1, base, 100)).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }

        assert_eq!(*reservation.calls.lock().unwrap(), 3);
    }

    #[test]
    fn an_owner_that_lost_its_registration_never_acknowledges() {
        let reservation = Verifying::new(Ok(true));
        let log = reservation.log(device(16), Duration::ZERO);
        append(&log, record(1, 0, 100)).unwrap();
        *reservation.verified.lock().unwrap() = Ok(false);

        let refused = append(&log, record(1, 1, 100)).err().unwrap();

        assert!(matches!(refused, WalError::Fenced { .. }));
        assert!(matches!(
            log.writer.submit(record(1, 2, 100)),
            Err(WalError::Fenced { .. })
        ));
    }

    #[test]
    fn a_verification_that_fails_fences_the_log() {
        let reservation = Verifying::new(Err(()));
        let log = reservation.log(device(16), Duration::ZERO);

        let refused = append(&log, record(1, 0, 100)).err().unwrap();

        assert!(matches!(refused, WalError::Fenced { .. }));
    }

    #[derive(Debug, Clone)]
    enum Op {
        Burst(Vec<usize>),
        Trim(usize),
    }

    #[derive(Debug, Clone)]
    struct Generation {
        ops: Vec<Op>,
        crash_write: u64,
        landed: Vec<u64>,
    }

    fn generation() -> impl Strategy<Value = Generation> {
        let op = prop_oneof![
            3 => prop::collection::vec(1usize..9000, 1..4).prop_map(Op::Burst),
            1 => (0usize..100).prop_map(Op::Trim),
        ];
        (
            prop::collection::vec(op, 1..25),
            0u64..45,
            prop::collection::vec(0u64..4, 0..4),
        )
            .prop_map(|(ops, crash_write, landed)| Generation {
                ops,
                crash_write,
                landed,
            })
    }

    #[derive(Default)]
    struct Model {
        required: BTreeMap<u64, Bytes>,
        allowed: BTreeMap<u64, Bytes>,
        unplaced: Vec<Bytes>,
        next_base: u64,
    }

    impl Model {
        fn check(&self, recovered: &[RecoverResult]) -> Result<(), TestCaseError> {
            let offsets: Vec<u64> = recovered.iter().map(|r| r.record_offset.offset).collect();
            prop_assert!(offsets.windows(2).all(|pair| pair[0] < pair[1]));

            for (offset, bytes) in &self.required {
                let found = recovered.iter().find(|r| r.record_offset.offset == *offset);
                prop_assert!(
                    found.is_some(),
                    "acknowledged record at {} is missing",
                    offset
                );
                prop_assert_eq!(&found.unwrap().record.encoded(), bytes);
            }
            for record in recovered {
                let bytes = record.record.encoded();
                let known = self.allowed.get(&record.record_offset.offset) == Some(&bytes)
                    || self.unplaced.contains(&bytes);
                prop_assert!(known, "recovered a record that was never written");
            }
            Ok(())
        }

        fn recovered(&mut self, recovered: &[RecoverResult]) {
            self.required.clear();
            self.unplaced.clear();
            self.allowed = recovered
                .iter()
                .map(|r| (r.record_offset.offset, r.record.encoded()))
                .collect();
        }

        fn reset(&mut self) {
            self.allowed.clear();
        }

        fn records(&mut self, lengths: Vec<usize>) -> Vec<StreamRecordBatch> {
            lengths
                .into_iter()
                .map(|length| {
                    let base_offset = self.next_base;
                    self.next_base += 1;
                    record(1 + base_offset % 2, base_offset, length)
                })
                .collect()
        }

        fn written(&mut self, writes: Writes) {
            self.unplaced.extend(writes.unplaced);

            for (offset, bytes) in writes.acknowledged {
                if Some(offset) > writes.attempted {
                    self.required.insert(offset, bytes.clone());
                }
                if Some(offset) > writes.trimmed {
                    self.allowed.insert(offset, bytes);
                }
            }
        }
    }

    #[derive(Default)]
    struct Writes {
        acknowledged: Vec<(u64, Bytes)>,
        unplaced: Vec<Bytes>,
        attempted: Option<u64>,
        trimmed: Option<u64>,
    }

    impl Writes {
        fn apply(&mut self, writer: &BlockWalWriter, model: &mut Model, op: Op) -> bool {
            match op {
                Op::Burst(lengths) => self.burst(writer, model.records(lengths)),
                Op::Trim(choice) => match self.acknowledged.len() {
                    0 => true,
                    count => self.trim(writer, self.acknowledged[choice % count].0),
                },
            }
        }

        fn burst(&mut self, writer: &BlockWalWriter, records: Vec<StreamRecordBatch>) -> bool {
            let mut pending = Vec::new();
            let mut full = false;
            for record in records {
                match writer.submit(record.clone()) {
                    Ok(append) => pending.push((record, append)),
                    Err(WalError::OverCapacity { .. }) => full = true,
                    Err(_) => break,
                }
            }

            let mut writable = true;
            for (record, append) in pending {
                match block_on(append.durable) {
                    Ok(result) => self
                        .acknowledged
                        .push((result.record_offset.offset, record.encoded())),
                    Err(_) => {
                        self.unplaced.push(record.encoded());
                        writable = false;
                    }
                }
            }

            match self.acknowledged.last() {
                Some((offset, _)) if writable && full => self.trim(writer, *offset),
                _ => writable,
            }
        }

        fn trim(&mut self, writer: &BlockWalWriter, offset: u64) -> bool {
            self.attempted = self.attempted.max(Some(offset));
            if block_on(writer.trim(offset)).is_err() {
                return false;
            }

            self.trimmed = self.trimmed.max(Some(offset));
            true
        }
    }

    fn live(
        device: &Arc<MemoryDevice>,
        epoch: u64,
        ops: Vec<Op>,
        model: &mut Model,
    ) -> Result<(), TestCaseError> {
        let opened = open_header(device.as_ref(), epoch, START)
            .and_then(|header| Ok((header, scan(device.clone(), header)?)));
        let Ok((header, (recovered, _))) = opened else {
            return Ok(());
        };
        model.check(&recovered)?;
        model.recovered(&recovered);

        let writer = BlockWalWriter::new(
            device.clone(),
            Ring::new(header.capacity).unwrap(),
            header,
            Arc::new(NoopReservationService),
            config(epoch),
        )
        .unwrap();
        if block_on(writer.reset()).is_err() {
            return Ok(());
        }
        model.reset();

        let mut writes = Writes::default();
        for op in ops {
            if !writes.apply(&writer, model, op) {
                break;
            }
        }
        writer.close();
        model.written(writes);

        Ok(())
    }

    fn run(generations: Vec<Generation>) -> Result<(), TestCaseError> {
        let mut bytes = vec![0u8; (RING_START + 16 * BLOCK) as usize];
        let mut model = Model::default();

        for (number, generation) in generations.into_iter().enumerate() {
            let device = Arc::new(MemoryDevice::from_bytes(bytes));
            device.crash_at(generation.crash_write, generation.landed);

            live(&device, number as u64 + 1, generation.ops, &mut model)?;

            bytes = device.bytes();
        }

        let device = Arc::new(MemoryDevice::from_bytes(bytes));
        let header = open_header(device.as_ref(), 99, START).unwrap();
        let (recovered, _) = scan(device, header).unwrap();
        model.check(&recovered)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]

        #[test]
        fn every_acknowledged_record_survives_any_crash(
            generations in prop::collection::vec(generation(), 1..5),
        ) {
            run(generations)?;
        }
    }
}
