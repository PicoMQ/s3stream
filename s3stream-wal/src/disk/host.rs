use std::io;
use std::path::Path;
use std::sync::Arc;

use super::device::Device;

pub trait Host: Send + Sync {
    fn open_exclusive(&self, path: &Path) -> io::Result<Arc<dyn Device>>;

    fn allocate(&self, path: &Path, size: u64) -> io::Result<()>;
}

#[cfg(target_os = "linux")]
pub fn current_host() -> io::Result<Arc<dyn Host>> {
    Ok(Arc::new(super::linux::LinuxHost))
}

#[cfg(not(target_os = "linux"))]
pub fn current_host() -> io::Result<Arc<dyn Host>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the disk WAL needs Linux",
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
