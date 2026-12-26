//! Shared socket admission and TLS identity for both Meta listeners and their clients.
//! Authorization and operation-specific limits stay with each service.
pub mod cursor;
pub mod listener;
pub mod tls;
