//! Candidate local durable group storage primitives (no network or domain authority).
//! The typed Meta model supplies canonical identity and commands. This crate
//! never creates a group on ordinary open or interprets an opaque identity.
mod batch;
mod group;
mod identity;

pub use batch::{AtomicBatch, BatchError, BatchLimits, Family};
pub use group::{
    CommitOutcome, GroupDb, GroupError, OrderedCursor, ReadView, ScanPage, ScanRecord, ScanStart,
    StateFamily,
};
pub use identity::{GroupDirectory, IdentityError, StorageIdentity};

mod snapshot {
    pub(super) mod artifact;
}
pub use snapshot::artifact::{ArtifactStore, SnapshotData, SnapshotTransferSource, StagingFile};
