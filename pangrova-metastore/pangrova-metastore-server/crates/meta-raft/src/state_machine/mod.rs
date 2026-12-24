mod apply_core;
mod snapshot_lifecycle;
mod snapshot_install_data;
pub use snapshot_install_data::{SnapshotData,SnapshotArchiveAuthority,SnapshotArchiveSession,SnapshotGrantIdentity};
pub use snapshot_lifecycle::{StateMachine,SnapshotBuilder,SnapshotRuntimeLimits};
pub use meta_state_machine::ApplyLimits;
pub(crate) use snapshot_lifecycle::{physical_identity,StartupStateReader,SnapshotReceiver,SnapshotReceive};

#[cfg(test)]
mod native_qualification;

#[cfg(test)]
mod read_index_qualification;
pub mod read_deadline;
mod current_anchor_read;
pub use current_anchor_read::{ReadFailure,ReadOutcome,ReadRequest,TrustedReadClock};

#[cfg(test)]
mod worker_state_native_qualification;

#[cfg(test)]
pub(crate) mod archive_fixture;
#[cfg(test)]
mod worker_read;

mod authority_read;
pub(crate) use authority_read::{read_authorized_current_anchor,local_root_peer_descriptor,local_root_genesis_ack,read_directory_group,read_directory_scope};

mod authority_snapshot;

#[cfg(test)]
pub(crate) mod snapshot_install_qualification;

#[cfg(test)]
pub(crate) mod snapshot_admin_qualification;

mod root_recovery_local;
pub use root_recovery_local::{RootRecoveryArchiveSession,RootRecoveryBackupReader,LocalRootRecoveryIdentity,RootBackupSessionFacts};
pub(crate) use root_recovery_local::qualify_root_recovery;

pub(crate) mod root_control_read;
pub(crate) mod root_backup_read;

pub use root_control_read::RootControlOperationStatus;
pub(crate) use root_recovery_local::read_completed_root_backup;

pub(crate) use root_recovery_local::root_backup_session_cut;

mod root_recovery_capture;
pub(crate) use root_recovery_capture::{capture_ready_root,recovery_status};
pub use root_recovery_capture::RootBackupRecoveryStatus;
pub use snapshot_lifecycle::{RootBackupPlan,RootRecoveryCapture};

#[derive(Clone,Debug)]
pub struct RootBackupActionResult{pub id:meta_protocol::storage_model::PersistedLogId,pub outcome:meta_protocol::receipt_archive_model::control::ArchiveControlOutcome}
