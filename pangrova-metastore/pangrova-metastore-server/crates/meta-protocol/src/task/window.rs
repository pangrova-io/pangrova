//! V17 S28 bounded TaskWindow and scope-recovery runtime model.
//!
//! A TaskWindow binds one exact execution/window identity, issuing
//! ExecutionAnchor owner fence, execution-scope fence, immutable roster root,
//! finite quota envelope charged to the existing execution budget and expiry.
//! Only bounded root/coverage/fence/quota/manifest references live in Meta;
//! plans, results and evidence stay in immutable data frames/manifests.
//!
//! Every transition is an explicit typed command and a shared operation
//! receipt. Coverage is a bounded 64-bit bitmap with a strict contiguous
//! frontier; maximum slot, completion count or latest receipt never proves a
//! missing prior completion. Resource release requires proven worker drain or
//! terminal custody, never expiry, TTL, slot maximum or restart.

use crate::command::FEATURE_RENEW_OWNED;

mod action;
mod attempt;
mod codec;
mod command;
mod coverage;
mod identity;
mod receipt;
mod record;
mod report;
mod roster;
mod slot;

pub use action::TaskWindowAction;
pub use attempt::{
    TaskWindowAttempt, TaskWindowAttemptState, TaskWindowDispatch, TaskWindowSinkContract,
};
pub use codec::{manifest_ref_canonical_bytes, read_manifest_ref_bytes};
pub use command::{TaskWindowCommand, TaskWindowIntent};
pub use coverage::{TaskWindowCoverage, TaskWindowInterval};
pub use identity::{TaskWindowIdentity, TaskWindowOwnerFence, TaskWindowScopeFence};
pub use receipt::{TaskWindowReceipt, TaskWindowReceiptOutcome, TaskWindowRejection};
pub use record::{
    execution_roots_range, shuffle_roots_range, task_window_attempts_range, task_window_root_key,
    task_window_slot_key, task_window_slots_range, SHUFFLE_WINDOW_PREFIX,
    validate_relative_record, TaskWindowRelativeRecord, TaskWindowRelativeValue,
};
pub use report::{
    completion_report_digest, TaskWindowAttemptTerminal, TaskWindowDrainState, TaskWindowOutcome,
};
pub use roster::{
    TaskWindowQuotaEnvelope, TaskWindowRoot, TaskWindowRosterRoot, TaskWindowSnapshot,
    TaskWindowState,
};
pub use slot::TaskWindowSlot;

pub const FEATURE_TASK_WINDOW: u64 = 512;
pub const TASK_WINDOW_FEATURES: u64 = FEATURE_TASK_WINDOW | FEATURE_RENEW_OWNED;
pub const MAX_TASK_WINDOW_SLOTS: u32 = 64;
pub const MAX_TASK_WINDOW_ATTEMPTS: usize = 4;
pub const MAX_TASK_WINDOW_INTERVALS: usize = 64;
pub const MAX_TASK_WINDOW_INTENT_BYTES: usize = 8192;
pub const MAX_TASK_WINDOW_ROOT_PAYLOAD: usize = 8192;
pub const MAX_TASK_WINDOW_SLOT_PAYLOAD: usize = 8192;
pub const MAX_TASK_WINDOW_RECEIPT_PAYLOAD: usize = 16384;
pub const MAX_TASK_WINDOW_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_TASK_WINDOW_CREDITS: u64 = 1_000_000;
pub const MAX_TASK_WINDOW_TASK_ID_CHARS: usize = 256;

#[cfg(test)]
mod tests;

/// Two disjoint, single-use task purposes for borrowed quality reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QualityReadStage {
    Counts,
    Samples,
}

impl QualityReadStage {
    pub const fn window(self) -> &'static [u8] {
        match self {
            Self::Counts => b"quality-counts-output/v1",
            Self::Samples => b"quality-samples-output/v1",
        }
    }
    pub fn for_window(id: &[u8]) -> Option<Self> {
        [Self::Counts, Self::Samples]
            .into_iter()
            .find(|stage| id == stage.window())
    }
}
