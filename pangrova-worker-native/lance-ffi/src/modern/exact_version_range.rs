//! Forward the existing C ABI's exact source and artifact implementation
//! to the format-neutral Native filesystem crate. All admission remains
//! with the current StorageContext and original Worker-local owner.
pub(crate) use pangrova_native_filesystem::{
    require_s3_scope, ExactStatFailure, ExactVersionReader, MAX_RANGE_BYTES,
};

// Retain the existing official signer/HTTP fixture and run it against the
// shared crate rather than duplicating the implementation or fixture.
#[cfg(test)]
use {object_store::path::Path, std::time::Duration};
#[cfg(test)]
#[path = "../../sdk-tests/modern-catalog/src/exact_version_range_tests.rs"]
pub(crate) mod tests;
