//! Canonical command, storage and transport contracts.
mod codec;
pub mod command;
pub mod coordinator;
#[cfg(feature = "rpc")]
pub mod rpc;
/// Execution ownership, lease fences and protected read windows.
pub mod execution {
    mod coordinator_work;
    mod maintenance;
    pub mod owner;
    pub mod tenant;
}
pub mod group;
pub mod index;
pub mod journal;
pub mod managed;
pub mod object;
pub mod receipt;
pub mod root;
pub mod scope;
pub mod shuffle;
pub mod snapshot;
pub mod source;
pub mod state;
pub mod storage;
/// Bounded task execution windows, attempts and completion reports.
pub mod task {
    pub mod window;
}
pub mod watch;
pub mod worker;
