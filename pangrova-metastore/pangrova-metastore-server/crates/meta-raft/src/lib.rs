//! Replicated group lifecycle and OpenRaft storage.
//! The log and the applied replica share the physical group owned by meta-storage.
//! Only meta-state-machine decides the deterministic result of an application command.
pub mod codec;
pub mod live_horizon;
pub mod log_store;
pub mod node;
pub mod peer;
mod recovery_floor;
pub mod replica;

type ActualRaft = openraft::Raft<codec::MetaConfig, replica::RaftReplica>;
