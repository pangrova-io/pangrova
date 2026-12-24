//! Single typed Meta model: canonical durable values and commands. No Raft,
//! network, storage backend, service or runtime authority dependency.
pub mod storage_model;
pub mod command_model;
pub mod entry_model;
