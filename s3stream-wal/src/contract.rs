use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use s3stream_object::MemoryObjectStorage;

use crate::disk::{DiskWalConfig, DiskWalService};
use crate::memory::MemoryWriteAheadLog;
use crate::object::{ObjectWalConfig, ObjectWalService};
use crate::testing::{FaultyDevice, base_offsets, device, drain, record};
use crate::{AppendResult, RecoverResult, WriteAheadLog};

#[async_trait]
trait Backing: Send + Sync {
    async fn open(&self, epoch: u64) -> Arc<dyn WriteAheadLog>;
}

struct Memory(Arc<MemoryWriteAheadLog>);

#[async_trait]
impl Backing for Memory {
    async fn open(&self, _: u64) -> Arc<dyn WriteAheadLog> {
        self.0.start().await.unwrap();
        self.0.clone()
    }
}

struct Object(Arc<MemoryObjectStorage>);

#[async_trait]
impl Backing for Object {
    async fn open(&self, epoch: u64) -> Arc<dyn WriteAheadLog> {
        let mut config = ObjectWalConfig::defaults();
        config.cluster_id = "contract".into();
        config.node_id = 7;
        config.epoch = epoch;
        config.batch_interval = Duration::from_millis(5);

        let wal = ObjectWalService::new(self.0.clone(), config);
        wal.start().await.unwrap();
        Arc::new(wal)
    }
}

struct Disk(Arc<FaultyDevice>);

#[async_trait]
impl Backing for Disk {
    async fn open(&self, epoch: u64) -> Arc<dyn WriteAheadLog> {
        let config = DiskWalConfig {
            cluster_id: "contract".into(),
            node_id: 7,
            epoch,
            ..DiskWalConfig::defaults()
        };

        let wal = DiskWalService::new(self.0.clone(), config);
        wal.format().await.unwrap();
        wal.start().await.unwrap();
        Arc::new(wal)
    }
}

fn memory() -> Memory {
    Memory(Arc::new(MemoryWriteAheadLog::new(7, 1)))
}

fn object() -> Object {
    Object(Arc::new(MemoryObjectStorage::new(0)))
}

fn disk() -> Disk {
    Disk(device(256))
}

async fn ready(backing: &dyn Backing, epoch: u64) -> (Arc<dyn WriteAheadLog>, Vec<RecoverResult>) {
    let wal = backing.open(epoch).await;
    let recovered = drain(wal.as_ref()).await;
    wal.reset().await.unwrap();

    (wal, recovered)
}

async fn appended(wal: &dyn WriteAheadLog, count: u64) -> Vec<AppendResult> {
    let mut results = Vec::new();
    for base_offset in 0..count {
        results.push(wal.append(record(9, base_offset, 64)).await.unwrap());
    }
    results
}

async fn acknowledged_appends_are_recovered_in_order_at_their_offsets(backing: &dyn Backing) {
    let (wal, empty) = ready(backing, 1).await;
    let results = appended(wal.as_ref(), 5).await;
    wal.shutdown_gracefully().await;

    let recovered = drain(backing.open(2).await.as_ref()).await;

    assert!(empty.is_empty());
    assert_eq!(base_offsets(&recovered), [0, 1, 2, 3, 4]);
    for (recovered, result) in recovered.iter().zip(&results) {
        assert_eq!(recovered.record_offset.offset, result.record_offset.offset);
        assert_eq!(recovered.record_offset.size, result.record_offset.size);
    }
    assert_eq!(recovered[3].record.encoded(), record(9, 3, 64).encoded());
}

async fn a_reset_leaves_nothing_to_recover(backing: &dyn Backing) {
    let (wal, _) = ready(backing, 1).await;
    appended(wal.as_ref(), 3).await;
    wal.shutdown_gracefully().await;

    let (wal, recovered) = ready(backing, 2).await;
    wal.shutdown_gracefully().await;
    let (_, after) = ready(backing, 3).await;

    assert_eq!(base_offsets(&recovered), [0, 1, 2]);
    assert!(after.is_empty());
}

async fn trimmed_records_are_not_recovered(backing: &dyn Backing) {
    let (wal, _) = ready(backing, 1).await;
    let results = appended(wal.as_ref(), 5).await;

    wal.trim(results[1].record_offset).await.unwrap();
    wal.shutdown_gracefully().await;

    let (_, recovered) = ready(backing, 2).await;
    assert_eq!(base_offsets(&recovered), [2, 3, 4]);
}

async fn offsets_follow_the_order_of_the_calls(backing: &dyn Backing) {
    let (wal, _) = ready(backing, 1).await;

    let pending: Vec<_> = (0..20)
        .map(|base_offset| wal.submit(record(9, base_offset, 64)).unwrap())
        .collect();
    let mut offsets = Vec::new();
    for append in pending {
        offsets.push(append.durable.await.unwrap().record_offset.offset);
    }

    assert!(offsets.windows(2).all(|pair| pair[0] < pair[1]));
}

async fn the_listener_can_spawn_tasks(backing: &dyn Backing) {
    let wal = backing.open(1).await;
    let (spawned, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    wal.set_append_listener(Arc::new(move |record, _, _| {
        let (spawned, base_offset) = (spawned.clone(), record.base_offset());
        tokio::spawn(async move {
            let _ = spawned.send(base_offset);
        });
    }));
    wal.reset().await.unwrap();

    appended(wal.as_ref(), 2).await;

    let mut heard = vec![tasks.recv().await.unwrap(), tasks.recv().await.unwrap()];
    heard.sort_unstable();
    assert_eq!(heard, [0, 1]);
}

async fn the_listener_hears_every_record_in_offset_order(backing: &dyn Backing) {
    let wal = backing.open(1).await;
    let heard = Arc::new(Mutex::new(Vec::new()));
    let sink = heard.clone();
    wal.set_append_listener(Arc::new(move |record, offset, next| {
        sink.lock()
            .unwrap()
            .push((record.base_offset(), offset.offset, next.offset));
    }));
    wal.reset().await.unwrap();

    let results = appended(wal.as_ref(), 6).await;

    let heard = heard.lock().unwrap().clone();
    assert_eq!(
        heard.iter().map(|(base, _, _)| *base).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 5]
    );
    for ((_, offset, next), result) in heard.iter().zip(&results) {
        assert_eq!(*offset, result.record_offset.offset);
        assert_eq!(*next, result.next_offset.offset);
        assert!(next > offset);
    }
}

async fn the_confirm_offset_covers_every_acknowledged_record(backing: &dyn Backing) {
    let (wal, _) = ready(backing, 1).await;

    for base_offset in 0..4 {
        let result = wal.append(record(9, base_offset, 64)).await.unwrap();

        assert!(wal.confirm_offset().offset >= result.record_offset.end_offset());
    }
}

async fn records_are_read_back_by_offset(backing: &dyn Backing) {
    let (wal, _) = ready(backing, 1).await;
    let results = appended(wal.as_ref(), 5).await;

    let one = wal.get(results[2].record_offset).await.unwrap();
    let range = wal
        .get_range(results[1].record_offset, results[4].record_offset)
        .await
        .unwrap();

    assert_eq!(one.encoded(), record(9, 2, 64).encoded());
    assert_eq!(
        range.iter().map(|r| r.base_offset()).collect::<Vec<_>>(),
        [1, 2, 3]
    );
}

async fn appends_after_shutdown_fail(backing: &dyn Backing) {
    let (wal, _) = ready(backing, 1).await;
    appended(wal.as_ref(), 1).await;

    wal.shutdown_gracefully().await;

    assert!(wal.submit(record(9, 1, 64)).is_err());
}

macro_rules! contract {
    ($name:ident, $backing:expr) => {
        mod $name {
            use super::*;

            #[tokio::test]
            async fn acknowledged_appends_are_recovered_in_order_at_their_offsets() {
                super::acknowledged_appends_are_recovered_in_order_at_their_offsets(&$backing)
                    .await;
            }

            #[tokio::test]
            async fn a_reset_leaves_nothing_to_recover() {
                super::a_reset_leaves_nothing_to_recover(&$backing).await;
            }

            #[tokio::test]
            async fn trimmed_records_are_not_recovered() {
                super::trimmed_records_are_not_recovered(&$backing).await;
            }

            #[tokio::test]
            async fn offsets_follow_the_order_of_the_calls() {
                super::offsets_follow_the_order_of_the_calls(&$backing).await;
            }

            #[tokio::test]
            async fn the_listener_can_spawn_tasks() {
                super::the_listener_can_spawn_tasks(&$backing).await;
            }

            #[tokio::test]
            async fn the_listener_hears_every_record_in_offset_order() {
                super::the_listener_hears_every_record_in_offset_order(&$backing).await;
            }

            #[tokio::test]
            async fn the_confirm_offset_covers_every_acknowledged_record() {
                super::the_confirm_offset_covers_every_acknowledged_record(&$backing).await;
            }

            #[tokio::test]
            async fn records_are_read_back_by_offset() {
                super::records_are_read_back_by_offset(&$backing).await;
            }

            #[tokio::test]
            async fn appends_after_shutdown_fail() {
                super::appends_after_shutdown_fail(&$backing).await;
            }
        }
    };
}

contract!(memory_wal, memory());
contract!(object_wal, object());
contract!(disk_wal, disk());
