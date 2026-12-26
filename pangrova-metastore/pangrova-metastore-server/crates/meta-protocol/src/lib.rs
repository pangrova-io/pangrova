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
pub mod execution {
    pub mod owner;
}
pub mod group {
    pub mod floor;
    pub mod provision;
}
pub mod index;
pub mod journal {
    pub mod acceptance;
    pub mod command;
    pub mod provider;
}
pub mod managed {
    pub mod format;
    pub mod iceberg;
    pub mod names;
    pub mod origin;
    pub mod policy;
    pub mod slots;
}
pub mod object;
pub mod receipt;
pub mod root {
    pub mod actor;
    pub mod anchor;
    pub mod bootstrap;
    pub mod directory;
    pub mod emergency;
    pub mod genesis;
    pub mod scope;
}
pub mod scope {
    pub mod local;
    pub mod recovery {
        pub mod release;
        pub mod roster;
        pub mod slots;
    }
}
pub mod snapshot;
pub mod source;
pub mod state;
pub mod storage;
pub mod task {
    pub mod window;
}
pub mod watch;
pub mod worker;
