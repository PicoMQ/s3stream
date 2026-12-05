pub(crate) mod config;
pub(crate) mod device;
pub(crate) mod header;
pub(crate) mod host;
pub(crate) mod index;
#[cfg(target_os = "linux")]
pub(crate) mod linux;
pub(crate) mod memory;
pub(crate) mod recover;
pub(crate) mod reservation;
pub(crate) mod ring;
pub(crate) mod service;
pub(crate) mod writer;

use md5::{Digest, Md5};

pub use config::{BlockWalConfig, PROTOCOL, ReservationMode};
pub use device::{BLOCK_SIZE, CommandStatus, Device, PersistentReservation};
pub use host::{Host, current_host};
pub use memory::{MemoryDevice, MemoryHost};
pub use reservation::{BlockReservationService, JoinResult, reservation_key};
pub use ring::RING_START;
pub use service::BlockWalService;

fn digest(text: &str) -> u64 {
    let digest = Md5::digest(text.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);

    u64::from_be_bytes(first)
}
