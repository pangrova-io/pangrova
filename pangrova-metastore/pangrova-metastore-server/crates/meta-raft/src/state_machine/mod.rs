mod apply_core;
mod snapshot_lifecycle;
pub use meta_storage::{SnapshotData,SnapshotTransferSource};
pub use snapshot_lifecycle::{StateMachine,SnapshotBuilder,SnapshotRuntimeLimits};
pub use meta_state_machine::ApplyLimits;
pub(crate) use snapshot_lifecycle::{physical_identity,StartupStateReader,SnapshotReceiver,SnapshotReceive};

#[cfg(test)]
mod native_qualification;

#[cfg(test)]
mod read_index_qualification;
#[cfg(test)]
mod read_deadline;

#[cfg(test)]
mod worker_state_native_qualification;

#[cfg(test)]
pub(crate) mod archive_fixture;
#[cfg(test)]
mod worker_read;
