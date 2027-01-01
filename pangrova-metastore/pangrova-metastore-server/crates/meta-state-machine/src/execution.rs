//! Execution authority and lease changes from a single selected state.
mod owner;
mod tenant;
mod transition;

pub(crate) use tenant::{charged_queries, quality_task_allowed};

pub use owner::retirement_ready;
pub(crate) use owner::{authorize, shuffle_drained, require_bulk_renewal_policy, require_execution_policy, stage};
