//! Canonical command, storage and transport contracts.
mod codec;
#[cfg(feature = "capability-ingress")]
pub mod original_v2 {
    include!(concat!(env!("OUT_DIR"), "/original_v2.rs"));
}
#[cfg(feature = "capability-ingress")]
pub mod capability;
pub mod command;
pub mod coordinator;
#[cfg(feature = "rpc")]
pub mod rpc;
/// Execution ownership, lease fences and protected read windows.
pub mod execution {
    pub mod owner;
}
pub mod group;
pub mod index;
pub mod journal;
pub mod managed;
pub mod object;
pub mod receipt;
pub mod root;
pub mod scope;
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
