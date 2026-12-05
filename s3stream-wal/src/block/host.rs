use std::io;
use std::path::Path;
use std::sync::Arc;

use super::device::Device;
use super::reservation::PersistentReservation;

pub trait Host: Send + Sync {
    fn open(&self, path: &Path) -> io::Result<Arc<dyn Device>>;

    fn open_read_only(&self, path: &Path) -> io::Result<Arc<dyn Device>>;

    fn open_reservation(&self, path: &Path) -> io::Result<Arc<dyn PersistentReservation>>;
}

#[cfg(target_os = "linux")]
pub fn current() -> io::Result<Arc<dyn Host>> {
    Ok(Arc::new(LinuxHost))
}

#[cfg(not(target_os = "linux"))]
pub fn current() -> io::Result<Arc<dyn Host>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the block WAL needs Linux",
    ))
}

#[cfg(target_os = "linux")]
pub struct LinuxHost;

#[cfg(target_os = "linux")]
impl Host for LinuxHost {
    fn open(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        Ok(Arc::new(super::device::RawDevice::open(path)?))
    }

    fn open_read_only(&self, path: &Path) -> io::Result<Arc<dyn Device>> {
        Ok(Arc::new(super::device::RawDevice::open_read_only(path)?))
    }

    fn open_reservation(&self, path: &Path) -> io::Result<Arc<dyn PersistentReservation>> {
        Ok(Arc::new(super::reservation::LinuxReservation::open(path)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_current_host_opens_devices_only_on_linux() {
        let supported = current().is_ok();

        assert_eq!(supported, cfg!(target_os = "linux"));
    }
}
