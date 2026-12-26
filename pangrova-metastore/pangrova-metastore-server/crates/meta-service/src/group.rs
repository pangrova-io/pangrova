//! Bounded root group administration over the existing authenticated user listener.
mod client;
mod reply;
mod server;
pub use client::{GroupCommand, GroupOperation, GroupReply};
pub use reply::{GroupStatus, State as GroupState};
pub use server::RootGroupProvisionService;

use crate::codec::{invalid, require_sha256_bytes};
const MAX_RESPONSE_BYTES: usize = 16_384;

fn hash(value: Vec<u8>) -> Result<[u8; 32], tonic::Status> {
    let digest = require_sha256_bytes(value)?;
    if digest == [0; 32] {
        return Err(invalid("zero root group hash"));
    }
    Ok(digest)
}

#[cfg(test)]
mod tests;
