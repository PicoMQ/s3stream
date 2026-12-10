//! Per-request context for appends and fetches.

#[derive(Debug, Clone, Copy, Default)]
pub struct AppendContext {}

#[derive(Debug, Clone, Copy, Default)]
pub struct FetchContext {
    /// Fail fast instead of reading from object storage, for tail readers
    /// that retry on a slower path.
    pub fast_read: bool,
}
