pub mod config;
pub mod device;
pub mod header;
pub mod host;
pub mod index;
pub mod memory;
pub mod recover;
pub mod reservation;
pub mod ring;
pub mod service;
pub mod writer;

use md5::{Digest, Md5};

pub use config::{BlockWalConfig, PROTOCOL, Reservation};
#[cfg(target_os = "linux")]
pub use device::RawDevice;
pub use device::{BLOCK, Buffer, Device};
pub use header::DeviceHeader;
pub use host::Host;
#[cfg(target_os = "linux")]
pub use host::LinuxHost;
pub use index::{Entry, Index};
pub use memory::{MemoryDevice, MemoryHost};
pub use recover::{Scan, Scanned};
#[cfg(target_os = "linux")]
pub use reservation::LinuxReservation;
pub use reservation::{BlockReservationService, PersistentReservation};
pub use ring::{RING_START, Ring};
pub use service::BlockWalService;
pub use writer::BlockWalWriter;

fn digest(text: &str) -> u64 {
    let digest = Md5::digest(text.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);

    u64::from_be_bytes(first)
}
