//! Durable group storage, bounded reads and physical snapshot artifacts.
//! The typed Meta model supplies canonical identity and commands. This crate
//! never creates a group on ordinary open or interprets an opaque identity.
mod batch;
mod group;
mod identity;
mod snapshot;

pub use batch::{AtomicBatch, BatchError, BatchLimits, Family, LogRecordLayout};
pub use group::{
    CommitOutcome, GroupDb, GroupError, OrderedCursor, ReadView, ScanPage, ScanRecord, ScanStart,
    StateFamily,
};
pub use identity::{GroupDirectory, IdentityError, StorageIdentity};

pub use snapshot::{ArtifactStore, SnapshotData, SnapshotTransferSource, StagingFile};
