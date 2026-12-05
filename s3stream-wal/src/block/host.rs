use std::io;
use std::path::Path;
use std::sync::Arc;

use super::device::{Device, PersistentReservation};

pub trait Host: Send + Sync {
    fn open_exclusive(&self, path: &Path) -> io::Result<Arc<dyn Device>>;

    fn open_read_only(&self, path: &Path) -> io::Result<Arc<dyn Device>>;

    fn open_reservation(&self, path: &Path) -> io::Result<Arc<dyn PersistentReservation>>;
}

#[cfg(target_os = "linux")]
pub fn current_host() -> io::Result<Arc<dyn Host>> {
    Ok(Arc::new(super::linux::LinuxHost))
}

#[cfg(not(target_os = "linux"))]
pub fn current_host() -> io::Result<Arc<dyn Host>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the block WAL needs Linux",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_current_host_opens_devices_only_on_linux() {
        let supported = current_host().is_ok();

        assert_eq!(supported, cfg!(target_os = "linux"));
    }
}
