//! Execution authority and lease changes from a single selected state.
mod owner;
mod tenant;
mod transition;

pub use owner::retirement_ready;
pub(crate) use owner::{authorize, require_bulk_renewal_policy, require_execution_policy, stage};
