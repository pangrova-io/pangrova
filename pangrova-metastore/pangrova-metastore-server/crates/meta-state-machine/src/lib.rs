//! Deterministic command application against a single pinned view and batch.
//! Raft, time sampling, external I/O and commit remain outside this crate.
mod apply;
pub mod archive;
mod capacity;
pub mod catalog;
pub mod coordinator;
mod error;
mod execution;
pub mod log_budget;
mod plan;
mod preimage;
pub mod recovery;
pub mod root;
pub mod scope;
pub mod shuffle;
pub mod snapshot;
pub mod source;
pub mod task;
mod watch;
pub mod worker;

pub use apply::{validate_command, ApplyLimits};
pub use capacity::{
    protocol_max_key_bytes, protocol_max_value_bytes, CommittedCapacity,
    PROTOCOL_MEMBERSHIP_LIMITS, PROTOCOL_SELECTED_BYTES, PROTOCOL_SELECTED_RECORDS,
    PROTOCOL_SUPPORTED_FEATURES,
};
pub use error::ApplyError;
pub use execution::retirement_ready;
pub use shuffle::resumable_shuffle;
pub use shuffle::terminal::require_shuffle_journal;
pub use plan::{
    plan, selected_hard_state, ApplyInput, NewGroupMarker, PlanContext, PlanOutput, Planned,
    SelectedHardState, SnapshotGrantInput, SnapshotPlanContext, SnapshotPlanOutcome,
    SnapshotSelectAuthorization, SnapshotSelectInput, SnapshotStageBatch,
};
