//! Object writer, reader and object-storage abstraction for s3stream.
//!
//! Contains the object writer and reader over the object format owned by
//! `s3stream-codec`, composite objects, object metadata types, and the
//! `ObjectStorage` trait that everything above uses to talk to S3-compatible storage.
//!
//! Layering rule: crates above (`s3stream-wal`, `s3stream-core`) depend on the
//! `ObjectStorage` trait here and never on `object_store` directly, so test backends
//! (in-memory, fault-injecting, deterministic-simulation) are swappable everywhere.

pub mod composite;
pub mod error;
pub mod index;
pub mod memory;
pub mod metadata;
pub mod reader;
pub mod retry;
pub mod storage;
pub mod writer;

pub use error::ObjectError;
pub use index::{FindIndexResult, IndexBlock};
pub use memory::MemoryObjectStorage;
pub use metadata::{
    NOOP_OBJECT_ID, NOOP_OFFSET, ObjectAttributes, S3ObjectMetadata, S3ObjectType,
    StreamOffsetRange, gen_index_key, gen_index_key_in,
};
pub use reader::ObjectReader;
pub use retry::{RetryConfig, RetryingObjectStorage};
pub use storage::{
    IdUri, MultipartWriter, ObjectInfo, ObjectPath, ObjectStorage, ObjectStoreAdapter, ReadOptions,
    ThrottleStrategy, WriteOptions, WriteResult,
};
pub use writer::{ObjectStreamRange, ObjectWriter};
