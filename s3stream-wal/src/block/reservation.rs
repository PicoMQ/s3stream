use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::{ReservationService, WalError};

use super::digest;

const REMOVE_ATTEMPTS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Accepted,
    Conflict,
}

pub trait PersistentReservation: Send + Sync {
    fn register(&self, key: u64) -> io::Result<Status>;

    fn replace(&self, key: u64) -> io::Result<Status>;

    fn reregister(&self, key: u64) -> io::Result<Status>;

    fn reserve(&self, key: u64) -> io::Result<Status>;

    fn preempt_abort(&self, own_key: u64, victim_key: u64) -> io::Result<Status>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Join {
    Fresh,
    Replaced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removal {
    Removed,
    Absent,
    Lost,
}

pub struct BlockReservationService {
    device: Arc<dyn PersistentReservation>,
    cluster_id: String,
    node_id: u32,
    epoch: u64,
    settle_time: Duration,
    registration: Mutex<Option<Registration>>,
}

#[derive(Clone, Copy)]
struct Registration {
    since: Instant,
    join: Join,
}

impl BlockReservationService {
    pub fn new(
        device: Arc<dyn PersistentReservation>,
        cluster_id: &str,
        node_id: u32,
        epoch: u64,
        settle_time: Duration,
    ) -> Self {
        Self {
            device,
            cluster_id: cluster_id.to_owned(),
            node_id,
            epoch,
            settle_time,
            registration: Mutex::new(None),
        }
    }

    pub fn join(&self) -> io::Result<Join> {
        let own_key = self.own_key();
        let join = match self.device.register(own_key)? {
            Status::Accepted => Join::Fresh,
            Status::Conflict => match self.device.replace(own_key)? {
                Status::Accepted => Join::Replaced,
                Status::Conflict => {
                    return Err(io::Error::other("the device refused the registration"));
                }
            },
        };
        self.device.reserve(own_key)?;

        let registration = Registration {
            since: Instant::now(),
            join,
        };
        *self.registration.lock().expect("registration poisoned") = Some(registration);
        Ok(join)
    }

    pub fn registered(&self) -> io::Result<bool> {
        Ok(self.device.reregister(self.own_key())? == Status::Accepted)
    }

    pub fn remove(&self, node_id: u32, epoch: u64) -> io::Result<Removal> {
        let victim_key = key(&self.cluster_id, node_id, epoch);
        if self.device.preempt_abort(self.own_key(), victim_key)? == Status::Accepted {
            return Ok(Removal::Removed);
        }

        if self.registered()? {
            Ok(Removal::Absent)
        } else {
            Ok(Removal::Lost)
        }
    }

    fn own_key(&self) -> u64 {
        key(&self.cluster_id, self.node_id, self.epoch)
    }

    fn registration(&self) -> io::Result<Registration> {
        let current = *self.registration.lock().expect("registration poisoned");
        if let Some(registration) = current {
            return Ok(registration);
        }

        self.join()?;
        self.registration()
    }

    async fn remove_behind_barrier(&self, node_id: u32, epoch: u64) -> Result<(), WalError> {
        for _ in 0..REMOVE_ATTEMPTS {
            let registration = self.registration()?;

            match self.remove(node_id, epoch)? {
                Removal::Removed => return Ok(()),
                Removal::Lost => {
                    self.join()?;
                }
                Removal::Absent => {
                    let own_log = node_id == self.node_id;
                    if own_log && registration.join == Join::Replaced {
                        return Ok(());
                    }

                    let unsettled = self
                        .settle_time
                        .saturating_sub(registration.since.elapsed());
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
        Ok(self.registered()?)
    }
}

pub fn key(cluster_id: &str, node_id: u32, epoch: u64) -> u64 {
    digest(&format!("{cluster_id}/{node_id}/{epoch}")).max(1)
}

#[cfg(target_os = "linux")]
pub use linux::LinuxReservation;

#[cfg(target_os = "linux")]
mod linux {
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::os::fd::AsRawFd;
    use std::path::Path;

    use super::{PersistentReservation, Status};

    const WRITE_EXCLUSIVE_ALL_REGISTRANTS: u32 = 5;
    const IGNORE_KEY: u32 = 1;
    const RESERVATION_CONFLICT: i32 = 0x18;

    const REGISTER: u64 = request(200, size_of::<RegisterArgument>());
    const RESERVE: u64 = request(201, size_of::<ReserveArgument>());
    const PREEMPT_ABORT: u64 = request(204, size_of::<PreemptArgument>());

    #[repr(C)]
    struct RegisterArgument {
        old_key: u64,
        new_key: u64,
        flags: u32,
        pad: u32,
    }

    #[repr(C)]
    struct ReserveArgument {
        key: u64,
        kind: u32,
        flags: u32,
    }

    #[repr(C)]
    struct PreemptArgument {
        old_key: u64,
        new_key: u64,
        kind: u32,
        flags: u32,
    }

    const fn request(number: u64, size: usize) -> u64 {
        (1 << 30) | ((size as u64) << 16) | ((b'p' as u64) << 8) | number
    }

    #[allow(unsafe_code)]
    fn command<T>(file: &File, request: u64, argument: &T) -> io::Result<Status> {
        let status = unsafe { libc::ioctl(file.as_raw_fd(), request as _, argument as *const T) };

        match status {
            0 => Ok(Status::Accepted),
            RESERVATION_CONFLICT => Ok(Status::Conflict),
            status if status < 0 => Err(io::Error::last_os_error()),
            status => Err(io::Error::other(format!(
                "the device refused a reservation command with status {status:#x}"
            ))),
        }
    }

    fn register(file: &File, old_key: u64, new_key: u64, flags: u32) -> io::Result<Status> {
        let argument = RegisterArgument {
            old_key,
            new_key,
            flags,
            pad: 0,
        };

        command(file, REGISTER, &argument)
    }

    pub struct LinuxReservation {
        file: File,
    }

    impl LinuxReservation {
        pub fn open(path: &Path) -> io::Result<Self> {
            let file = OpenOptions::new().read(true).write(true).open(path)?;

            Ok(Self { file })
        }
    }

    impl PersistentReservation for LinuxReservation {
        fn register(&self, key: u64) -> io::Result<Status> {
            register(&self.file, 0, key, 0)
        }

        fn replace(&self, key: u64) -> io::Result<Status> {
            register(&self.file, key, key, IGNORE_KEY)
        }

        fn reregister(&self, key: u64) -> io::Result<Status> {
            register(&self.file, key, key, 0)
        }

        fn reserve(&self, key: u64) -> io::Result<Status> {
            let argument = ReserveArgument {
                key,
                kind: WRITE_EXCLUSIVE_ALL_REGISTRANTS,
                flags: 0,
            };

            command(&self.file, RESERVE, &argument)
        }

        fn preempt_abort(&self, own_key: u64, victim_key: u64) -> io::Result<Status> {
            let argument = PreemptArgument {
                old_key: own_key,
                new_key: victim_key,
                kind: WRITE_EXCLUSIVE_ALL_REGISTRANTS,
                flags: 0,
            };

            command(&self.file, PREEMPT_ABORT, &argument)
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::Arc;
        use std::time::Duration;

        use crate::testing::DeviceFile;

        use super::super::super::device::RawDevice;
        use super::super::BlockReservationService;
        use super::*;

        #[test]
        fn the_requests_match_the_kernel_numbers() {
            assert_eq!(size_of::<RegisterArgument>(), 24);
            assert_eq!(size_of::<ReserveArgument>(), 16);
            assert_eq!(size_of::<PreemptArgument>(), 24);
            assert_eq!(REGISTER, 0x4018_70C8);
            assert_eq!(RESERVE, 0x4010_70C9);
            assert_eq!(PREEMPT_ABORT, 0x4018_70CC);
        }

        #[test]
        fn a_peer_opens_a_device_beside_its_owner_and_a_file_takes_no_reservation() {
            let file = DeviceFile::new("peer", 16);
            let _owner = RawDevice::open(file.path()).unwrap();

            let reservation = Arc::new(LinuxReservation::open(file.path()).unwrap());
            let peer = BlockReservationService::new(reservation, "cluster", 2, 1, Duration::ZERO);

            assert!(peer.join().is_err());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use crate::testing::device;

    use super::super::host::Host;
    use super::super::memory::{MemoryDevice, MemoryHost};
    use super::*;

    const CLUSTER: &str = "cluster";
    const SETTLE: Duration = Duration::from_millis(200);
    const PATH: &str = "/dev/wal";

    struct Attached {
        host: MemoryHost,
        reservation: BlockReservationService,
    }

    impl Attached {
        fn registered(&self) -> Option<u64> {
            self.host.registered(Path::new(PATH)).unwrap()
        }

        fn can_write(&self) -> bool {
            self.host.can_write(Path::new(PATH)).unwrap()
        }

        fn controller_reset(&self) {
            self.host.controller_reset(Path::new(PATH)).unwrap();
        }
    }

    fn attach(device: &Arc<MemoryDevice>, host: u32, node_id: u32, epoch: u64) -> Attached {
        let host = MemoryHost::new(host);
        host.attach(PATH, device.clone());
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
        assert_eq!(key("cluster", 3, 7), 0x2F81_1714_A71C_50BD);
        assert_eq!(key("cluster", 3, 8), 0xD0B5_0408_554F_F751);
        assert_eq!(key("cluster", 4, 7), 0x6CB7_EA88_CA2E_37CE);
        assert_eq!(key("other", 3, 7), 0xD840_F130_B3F7_0BC5);
    }

    #[test]
    fn joining_a_fresh_device_registers_and_reserves() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let stranger = attach(&device, 2, 4, 1);

        let joined = owner.reservation.join().unwrap();

        assert_eq!(joined, Join::Fresh);
        assert_eq!(owner.registered(), Some(key(CLUSTER, 3, 7)));
        assert!(owner.can_write());
        assert!(!stranger.can_write());
    }

    #[test]
    fn joining_again_from_the_same_host_replaces_the_older_key() {
        let device = device(1);
        attach(&device, 1, 3, 7).reservation.join().unwrap();
        let restarted = attach(&device, 1, 3, 8);

        let joined = restarted.reservation.join().unwrap();

        assert_eq!(joined, Join::Replaced);
        assert_eq!(restarted.registered(), Some(key(CLUSTER, 3, 8)));
    }

    #[test]
    fn a_host_is_registered_until_it_is_removed_or_its_controller_resets() {
        let device = device(1);
        let owner = attach(&device, 1, 3, 7);
        let peer = attach(&device, 2, 4, 1);
        owner.reservation.join().unwrap();
        peer.reservation.join().unwrap();

        let held = owner.reservation.registered().unwrap();
        peer.reservation.remove(3, 7).unwrap();
        let removed = owner.reservation.registered().unwrap();
        peer.controller_reset();
        let lapsed = peer.reservation.registered().unwrap();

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

        assert_eq!(removed, Removal::Removed);
        assert_eq!(absent, Removal::Absent);
        assert_eq!(lost, Removal::Lost);
        assert_eq!(owner.registered(), None);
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

        assert_eq!(owner.registered(), None);
        assert!(peer.registered().is_some());
        assert!(peer.reservation.acquire(9, 9, true).await.is_err());
    }

    #[tokio::test]
    async fn a_peer_restarted_on_its_host_still_waits_to_settle_on_another_nodes_log() {
        let device = device(1);
        attach(&device, 2, 4, 1).reservation.join().unwrap();
        let restarted = attach(&device, 2, 4, 2);
        let joined = restarted.reservation.join().unwrap();

        let refused = restarted.reservation.acquire(3, 7, true).await;

        assert_eq!(joined, Join::Replaced);
        assert!(matches!(refused, Err(WalError::Refused(_))));
    }

    #[tokio::test]
    async fn an_owner_restarted_on_its_host_needs_no_wait_to_drop_its_earlier_epoch() {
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
    async fn an_owner_removes_an_earlier_incarnation_on_another_host_at_once() {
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
        assert!(!owner.reservation.registered().unwrap());
    }
}
