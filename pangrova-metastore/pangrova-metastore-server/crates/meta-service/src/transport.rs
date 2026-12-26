//! Shared socket admission and TLS identity for both Meta listeners and their clients.
//! Authorization and operation-specific limits stay with each service.
mod cursor;
mod listener;
mod tls;

pub use cursor::ReadCursorSeal;
pub use listener::{bounded_incoming, payload_charge, ListenerMetrics, CONNECTION_OVERHEAD};
pub(crate) use tls::{certificate, PeerGeneration};
pub use tls::{ClientIdentity, PinnedPeerVerifier};

/// Upper bound for an ordinary user-listener message.
pub(crate) const ORDINARY_WIRE_BYTES: usize = 16 * 1024;
/// Largest user-listener message reserved in both directions by host admission.
pub const LARGE_WIRE_BYTES: usize = 8 * 1024 * 1024;
