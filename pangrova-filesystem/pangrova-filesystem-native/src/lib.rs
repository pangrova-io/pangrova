//! Format-neutral exact original version transport. This crate deliberately
//! has no Lance, Arrow, table format or Catalog admission dependency. The
//! caller supplies an already scoped official provider, immutable receipt,
//! and owns the task and joined-call lifecycle. One Cargo graph is resolved
//! by the Native archive, without another signer or runtime.
pub mod canonical {
    include!(concat!(env!("OUT_DIR"), "/canonical.rs"));
}
mod source_context;
pub use source_context::FilesystemSourceContext;
mod source;
mod ordinary;
pub use source::{require_catalog, valid_version};
mod exact_range_policy;
mod exact_s3_transport;
mod exact_version_range;

pub use exact_range_policy::{ExactStatFailure, ExactVersionStat, MAX_RANGE_BYTES};
pub use exact_s3_transport::{client as s3_http_client, require_s3_scope};
pub use exact_version_range::ExactVersionReader;

mod runtime;
pub mod ffi;
pub use runtime::{runtime, shutdown};

mod s3_trust;
pub use s3_trust::client_options as s3_client_options;
mod s3_session;
pub use s3_session::{S3Session, location};
pub mod payload;
