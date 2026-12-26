//! Actual strongly consistent typed reads, shared by the real group owner.
//! No cached watch, detached source or public generic KV path.
mod barrier;
mod clock;
mod diagnostics;
mod scope;

pub(super) use barrier::{with_verified_view, PinnedResult};
mod operation_clock;
pub use operation_clock::OperationClock;
pub use clock::{ReadPublication, check_publication, TrustedReadClock};
pub(super) use clock::{checked_clock, deadline_check};
pub use diagnostics::{install_read_diagnostics, ReadDiagnostic};
pub(super) use scope::exact_scope;

use std::io;

#[cfg(test)]
tokio::task_local! {
    pub(super) static BARRIER_ATTEMPTS: std::cell::Cell<usize>;
}


#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadFailure {
    PermissionDenied,
    StaleRoute,
    DeadlineExceeded,
    NoQuorum,
    Unavailable,
}
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
