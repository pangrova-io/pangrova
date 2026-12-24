//! Single deterministic committed domain transition and closure owner.
//! No Raft, network, clock generation or independent storage commit.
mod typed_apply;
mod worker_apply;
mod worker_snapshot;

pub use typed_apply::{ApplyLimits,stage};
pub use worker_apply::WorkerApplyLimits;
pub use worker_snapshot::{WorkerSnapshotProof,require_member,require_retired_relationship};

mod archive_admission_apply;
mod archive_apply;
mod archive_control_apply;
mod watch_stage;
pub use archive_admission_apply::{decide_selected,OperationIdentity};

mod root_actor_apply;

pub mod root_genesis_apply;

mod snapshot_admin_apply;
pub use snapshot_admin_apply::{require_current_admin,AdminPreimages};

mod root_backup_apply;
pub use root_backup_apply::{require_capture_grants,require_floor_read_grants};
mod root_admin_apply;
mod root_scope_apply;

mod coordinator_membership_apply;

mod root_recovery_anchor_apply;
