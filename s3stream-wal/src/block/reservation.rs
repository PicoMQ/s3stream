use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{ReservationService, WalError};

use super::config::BlockWalConfig;
use super::device::{CommandStatus, PersistentReservation};
use super::digest;
use super::host::Host;

const REMOVE_ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinResult {
    Fresh,
    Replaced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoveResult {
    Removed,
    Absent,
    Lost,
}

pub struct BlockReservationService {
    handle: Arc<dyn PersistentReservation>,
    cluster_id: String,
    node_id: u32,
    epoch: u64,
    settle_time: Duration,
    joined: Mutex<Option<Joined>>,
}

#[derive(Clone, Copy)]
struct Joined {
    at: Instant,
    result: JoinResult,
}

impl BlockReservationService {
    pub fn open(host: &dyn Host, config: &BlockWalConfig) -> io::Result<Self> {
        let handle = host.open_reservation(Path::new(&config.path))?;

        Ok(Self::new(
            handle,
            &config.cluster_id,
            config.node_id,
            config.epoch,
            config.settle_time,
        ))
    }

    pub fn new(
        handle: Arc<dyn PersistentReservation>,
        cluster_id: &str,
        node_id: u32,
        epoch: u64,
        settle_time: Duration,
    ) -> Self {
        Self {
            handle,
            cluster_id: cluster_id.to_owned(),
            node_id,
            epoch,
            settle_time,
            joined: Mutex::new(None),
        }
    }

    pub fn join(&self) -> io::Result<JoinResult> {
        let own_key = self.own_key();
        let result = match self.handle.register(own_key)? {
            CommandStatus::Accepted => JoinResult::Fresh,
            CommandStatus::Conflict => match self.handle.replace(own_key)? {
                CommandStatus::Accepted => JoinResult::Replaced,
                CommandStatus::Conflict => {
                    return Err(io::Error::other("the device refused the registration"));
                }
            },
        };
        if self.handle.reserve(own_key)? == CommandStatus::Conflict {
            return Err(io::Error::other("the device refused the reservation"));
        }

        let joined = Joined {
            at: Instant::now(),
            result,
        };
        *self.joined.lock().expect("join record poisoned") = Some(joined);
        Ok(result)
    }

    pub fn verify_registration(&self) -> io::Result<bool> {
        Ok(self.handle.reregister(self.own_key())? == CommandStatus::Accepted)
    }

    fn remove(&self, node_id: u32, epoch: u64) -> io::Result<RemoveResult> {
        let victim_key = reservation_key(&self.cluster_id, node_id, epoch);
        if self.handle.preempt_abort(self.own_key(), victim_key)? == CommandStatus::Accepted {
            return Ok(RemoveResult::Removed);
        }

        if self.verify_registration()? {
            Ok(RemoveResult::Absent)
        } else {
            Ok(RemoveResult::Lost)
        }
    }

    fn own_key(&self) -> u64 {
        reservation_key(&self.cluster_id, self.node_id, self.epoch)
    }

    fn ensure_joined(&self) -> io::Result<Joined> {
        let joined = *self.joined.lock().expect("join record poisoned");
        if let Some(joined) = joined {
            return Ok(joined);
        }

        self.join()?;
        self.ensure_joined()
    }

    fn unsettled(&self, joined: Joined, own_log: bool) -> Duration {
        if own_log && joined.result == JoinResult::Replaced {
            return Duration::ZERO;
        }

        self.settle_time.saturating_sub(joined.at.elapsed())
    }

    async fn remove_behind_barrier(&self, node_id: u32, epoch: u64) -> Result<(), WalError> {
        let own_log = node_id == self.node_id;

        for _ in 0..REMOVE_ATTEMPTS {
            let joined = self.ensure_joined()?;

            match self.remove(node_id, epoch)? {
                RemoveResult::Removed => return Ok(()),
                RemoveResult::Lost => {
                    self.join()?;
                }
                RemoveResult::Absent => {
                    let unsettled = self.unsettled(joined, own_log);
                    if unsettled.is_zero() {
                        return Ok(());
                    }
                    if !own_log {
                        return Err(WalError::Refused(format!(
                            "the registration on the log of node {node_id} settles in {unsettled:?}"
                        )));
                    }

                    tokio::time::sleep(unsettled).await;
                }
            }
        }

        Err(WalError::Refused(format!(
            "the registration on the log of node {node_id} kept being lost"
        )))
    }
}

#[async_trait]
impl ReservationService for BlockReservationService {
    async fn acquire(&self, node_id: u32, epoch: u64, failover: bool) -> Result<(), WalError> {
        if failover {
            return self.remove_behind_barrier(node_id, epoch).await;
        }
        if (node_id, epoch) != (self.node_id, self.epoch) {
            return Err(WalError::Refused(format!(
                "node {} at epoch {} cannot join as node {node_id} at epoch {epoch}",
                self.node_id, self.epoch
            )));
        }

        self.join()?;
        Ok(())
    }

    async fn verify(&self, _: u32, _: u64, _: bool) -> Result<bool, WalError> {
        Ok(self.verify_registration()?)
    }
}

pub fn reservation_key(cluster_id: &str, node_id: u32, epoch: u64) -> u64 {
    digest(&format!("{cluster_id}/{node_id}/{epoch}")).max(1)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use crate::testing::{PATH, device, host};

    use super::super::host::Host;
    use super::super::memory::{MemoryDevice, MemoryHost};
    use super::*;

    const CLUSTER: &str = "cluster";
    const SETTLE: Duration = Duration::from_millis(200);

    struct Attached {
        host: MemoryHost,
        reservation: BlockReservationService,
    }

    impl Attached {
        fn registration(&self) -> Option<u64> {
            self.host.registration(Path::new(PATH)).unwrap()
        }

        fn can_write(&self) -> bool {
            self.host.can_write(Path::new(PATH)).unwrap()
        }

        fn controller_reset(&self) {
            self.host.controller_reset(Path::new(PATH)).unwrap();
        }
    }

    fn attach(device: &Arc<MemoryDevice>, host_id: u32, node_id: u32, epoch: u64) -> Attached {
        let host = host(host_id, device);
        let reservation = BlockReservationService::new(
            host.open_reservation(Path::new(PATH)).unwrap(),
            CLUSTER,
            node_id,
            epoch,
            SETTLE,
        );

        Attached { host, reservation }
    }

    #[test]
    fn a_key_is_the_first_eight_md5_bytes_of_cluster_node_and_epoch() {
        assert_eq!(reservation_key("cluster", 3, 7), 0x2F81_1714_A71C_50BD);
        assert_eq!(reservation_key("cluster", 3, 8), 0xD0B5_0408_554F_F751);
        assert_eq!(reservation_key("cluster", 4, 7), 0x6CB7_EA88_CA2E_37CE);
        assert_eq!(reservation_key("other", 3, 7), 0xD840_F130_B3F7_0BC5);
    }

    #[test]
    fn joining_a_fresh_device_registers_and_reserves() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let stranger = attach(&device, 2, 4, 1);

        let joined = owner.reservation.join().unwrap();

        assert_eq!(joined, JoinResult::Fresh);
        assert_eq!(owner.registration(), Some(reservation_key(CLUSTER, 3, 7)));
        assert!(owner.can_write());
        assert!(!stranger.can_write());
    }

    struct RefusedReserve(Arc<dyn PersistentReservation>);

    impl PersistentReservation for RefusedReserve {
        fn register(&self, key: u64) -> io::Result<CommandStatus> {
            self.0.register(key)
        }

        fn replace(&self, key: u64) -> io::Result<CommandStatus> {
            self.0.replace(key)
        }

        fn reregister(&self, key: u64) -> io::Result<CommandStatus> {
            self.0.reregister(key)
        }

        fn reserve(&self, _key: u64) -> io::Result<CommandStatus> {
            Ok(CommandStatus::Conflict)
        }

        fn preempt_abort(&self, own_key: u64, victim_key: u64) -> io::Result<CommandStatus> {
            self.0.preempt_abort(own_key, victim_key)
        }
    }

    #[test]
    fn a_join_fails_when_the_device_refuses_the_reserve() {
        let device = device(1);
        let host = host(1, &device);
        let handle = host.open_reservation(Path::new(PATH)).unwrap();
        let reservation =
            BlockReservationService::new(Arc::new(RefusedReserve(handle)), CLUSTER, 3, 7, SETTLE);

        let refused = reservation.join().unwrap_err();

        assert!(refused.to_string().contains("refused the reservation"));
        assert!(reservation.joined.lock().unwrap().is_none());
    }

    #[test]
    fn joining_again_from_the_same_host_replaces_the_older_key() {
        let device = device(1);
        attach(&device, 1, 3, 7).reservation.join().unwrap();
        let restarted = attach(&device, 1, 3, 8);

        let joined = restarted.reservation.join().unwrap();

        assert_eq!(joined, JoinResult::Replaced);
        assert_eq!(
            restarted.registration(),
            Some(reservation_key(CLUSTER, 3, 8))
        );
    }

    #[test]
    fn a_host_is_registered_until_it_is_removed_or_its_controller_resets() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let peer = attach(&device, 2, 4, 1);
        owner.reservation.join().unwrap();
        peer.reservation.join().unwrap();

        let held = owner.reservation.verify_registration().unwrap();
        peer.reservation.remove(3, 7).unwrap();
        let removed = owner.reservation.verify_registration().unwrap();
        peer.controller_reset();
        let lapsed = peer.reservation.verify_registration().unwrap();

        assert!(held);
        assert!(!removed);
        assert!(!lapsed);
        assert!(owner.can_write());
    }

    #[test]
    fn remove_tells_a_removed_victim_from_an_absent_one_and_a_lost_registration() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let peer = attach(&device, 2, 4, 1);
        owner.reservation.join().unwrap();
        peer.reservation.join().unwrap();

        let removed = peer.reservation.remove(3, 7).unwrap();
        let absent = peer.reservation.remove(3, 7).unwrap();
        peer.controller_reset();
        let lost = peer.reservation.remove(3, 7).unwrap();

        assert_eq!(removed, RemoveResult::Removed);
        assert_eq!(absent, RemoveResult::Absent);
        assert_eq!(lost, RemoveResult::Lost);
        assert_eq!(owner.registration(), None);
    }

    #[tokio::test]
    async fn only_the_nodes_own_identity_can_join() {
        let owner = attach(&device(1), 1, 3, 7);

        assert!(owner.reservation.acquire(3, 8, false).await.is_err());
        assert!(owner.reservation.acquire(4, 7, false).await.is_err());
        assert!(owner.reservation.acquire(3, 7, false).await.is_ok());
    }

    #[tokio::test]
    async fn removing_a_registered_owner_is_a_barrier_at_once() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let peer = attach(&device, 2, 4, 1);
        owner.reservation.join().unwrap();

        peer.reservation.acquire(3, 7, true).await.unwrap();

        assert!(!owner.can_write());
        assert!(!owner.reservation.verify(3, 7, false).await.unwrap());
    }

    #[tokio::test]
    async fn an_absent_owner_is_a_barrier_only_once_the_peer_has_settled() {
        let device = device(1);
        let peer = attach(&device, 2, 4, 1);
        peer.reservation.join().unwrap();

        let early = peer.reservation.acquire(3, 7, true).await;
        tokio::time::sleep(SETTLE + Duration::from_millis(20)).await;
        let settled = peer.reservation.acquire(3, 7, true).await;

        assert!(early.is_err());
        assert!(settled.is_ok());
    }

    #[tokio::test]
    async fn a_peer_that_lost_its_registration_joins_again_and_starts_settling_over() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let peer = attach(&device, 2, 4, 1);
        owner.reservation.join().unwrap();
        peer.reservation.join().unwrap();
        tokio::time::sleep(SETTLE + Duration::from_millis(20)).await;
        peer.controller_reset();

        peer.reservation.acquire(3, 7, true).await.unwrap();

        assert_eq!(owner.registration(), None);
        assert!(peer.registration().is_some());
        assert!(peer.reservation.acquire(9, 9, true).await.is_err());
    }

    #[tokio::test]
    async fn a_peer_restarted_on_its_host_still_waits_to_settle_on_another_nodes_log() {
        let device = device(1);
        attach(&device, 2, 4, 1).reservation.join().unwrap();
        let restarted = attach(&device, 2, 4, 2);
        let joined = restarted.reservation.join().unwrap();

        let refused = restarted.reservation.acquire(3, 7, true).await;

        assert_eq!(joined, JoinResult::Replaced);
        assert!(matches!(refused, Err(WalError::Refused(_))));
    }

    #[tokio::test]
    async fn an_owner_restarted_on_its_host_removes_its_earlier_epoch_without_waiting() {
        let device = device(1);
        attach(&device, 1, 3, 7).reservation.join().unwrap();
        let restarted = attach(&device, 1, 3, 8);
        restarted.reservation.acquire(3, 8, false).await.unwrap();

        let started = Instant::now();
        restarted.reservation.acquire(3, 7, true).await.unwrap();

        assert!(started.elapsed() < SETTLE);
    }

    #[tokio::test]
    async fn an_owner_on_a_fresh_registration_waits_until_it_has_settled() {
        let device = device(1);
        let rebooted = attach(&device, 1, 3, 8);
        rebooted.reservation.acquire(3, 8, false).await.unwrap();

        let started = Instant::now();
        rebooted.reservation.acquire(3, 7, true).await.unwrap();

        assert!(started.elapsed() >= SETTLE - Duration::from_millis(5));
    }

    #[tokio::test]
    async fn an_owner_removes_its_earlier_epoch_on_another_host_at_once() {
        let device = device(1);
        let earlier = attach(&device, 1, 3, 7);
        earlier.reservation.join().unwrap();
        let moved = attach(&device, 2, 3, 8);
        moved.reservation.acquire(3, 8, false).await.unwrap();

        let started = Instant::now();
        moved.reservation.acquire(3, 7, true).await.unwrap();

        assert!(started.elapsed() < SETTLE);
        assert!(!earlier.can_write());
    }

    #[tokio::test]
    async fn a_fenced_owner_stays_fenced_while_any_peer_remains_registered() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let first = attach(&device, 2, 4, 1);
        let second = attach(&device, 3, 5, 1);
        owner.reservation.join().unwrap();
        first.reservation.join().unwrap();
        second.reservation.join().unwrap();
        first.reservation.acquire(3, 7, true).await.unwrap();

        first.controller_reset();
        let with_one_peer = owner.can_write();
        second.controller_reset();
        let with_none = owner.can_write();

        assert!(!with_one_peer);
        assert!(with_none);
        assert!(!owner.reservation.verify_registration().unwrap());
    }
}
