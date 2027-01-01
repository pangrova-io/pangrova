//! Window selection and transitions use the same rejection and storage semantics.
use meta_protocol::task::window::TaskWindowRejection;
use std::io;

mod apply;
mod attempt;
mod custody;
mod quality;
mod retirement;
mod selection;
mod transition;

pub(crate) use apply::{stage, WindowWrite};
pub(crate) use retirement::withdraw_unissued_read;
pub use selection::{compaction_successor, read_window};
pub(crate) use selection::{execution_drained, execution_unissued, execution_windows};

// Invalid selected state aborts apply. A rejected operation returns a typed result.
type Plan<T> = io::Result<Result<T, TaskWindowRejection>>;

#[cfg(test)]
mod tests;
