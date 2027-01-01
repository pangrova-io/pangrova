//! Typed gRPC endpoints own authentication, admission, wire limits and error mapping.
//! The host installs these services on listeners. Live group handles own state access.
pub mod backup;
mod codec;
pub mod directory;
pub mod error;
pub mod execution;
pub mod group;
pub mod peer;
pub mod query;
pub mod registry;
pub mod root;
pub mod source;
pub mod task;
pub mod transport;
