//! Local operator commands. Network commands use a pinned mTLS endpoint
//! without starting a local Raft owner.
pub mod emergency;
pub mod genesis;
pub mod group;
pub mod readiness;
mod transport;
