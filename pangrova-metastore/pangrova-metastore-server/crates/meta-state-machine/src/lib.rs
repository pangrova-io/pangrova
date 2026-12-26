//! Deterministic command application against a single pinned view and batch.
//! Raft, time sampling, external I/O and commit remain outside this crate.
mod apply;
pub mod archive;
pub mod catalog;
mod preimage;
mod coordinator {
    pub(crate) mod membership {
        pub(crate) mod apply;
    }
}
pub mod execution;
pub mod recovery;
pub mod root;
pub mod scope;
pub mod snapshot;
pub mod source;
pub mod task;
mod watch {
    pub(crate) mod stage;
}
pub mod worker;

pub use apply::{stage, ApplyLimits};
