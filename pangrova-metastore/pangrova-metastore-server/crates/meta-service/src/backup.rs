//! Root backup operations share one typed boundary for immutable references,
//! admission proofs and coverage claims. Only the provider performs object I/O.
mod archive;
mod authority;
mod codec;
mod provider;
mod spool;
mod supervisor;

pub use archive::RootArchiveAuthority;
pub use authority::BackupAuthorityService;
pub(crate) use codec::reference;
pub use provider::{BackupProviderClient, RootProviderResolver};
pub use spool::{
    WitnessSpoolPool, MAX_CANONICAL_ADMISSION_SPOOL_BYTES, MAX_CANONICAL_WITNESS_BYTES,
};
pub use supervisor::{RootBackupRunResult, RootBackupSupervisor};
