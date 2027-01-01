//! Private peer protocol, root placement discovery and authenticated Raft transport.
mod authority;
mod bootstrap;
mod codec;
mod directory;
mod network;
mod service;

pub use authority::{
    descriptor_endpoint, CommittedPeerResolver, PeerAssignment, PeerEndpoint, PeerEndpointResolver,
};
pub use bootstrap::{
    GroupBootstrapClient, GroupBootstrapCollectorClaim, PendingGroupBootstrapAuthority,
};
pub use directory::{
    max_directory_response_bytes, RemoteDirectoryClient, RootDirectorySeed,
    VerifiedActivePlacement, VerifiedPendingPlacement,
};
pub use network::{PeerConnection, PeerNetworkFactory, RootRecoveryPeerClient};
pub use service::PeerService;

#[cfg(test)]
#[path = "../../testing/peer_transport.rs"]
mod transport_fixture;

use std::{io, time::Duration};
use tokio::time::Instant;
type Client =
    meta_protocol::rpc::meta_peer_service_client::MetaPeerServiceClient<tonic::transport::Channel>;

fn remaining(end: Instant) -> io::Result<Duration> {
    end.checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| io::Error::other("peer RPC absolute deadline expired"))
}
fn unavailable() -> io::Error {
    io::Error::other("current authenticated peer route unavailable")
}
fn required<T>(v: Option<T>) -> io::Result<T> {
    v.ok_or_else(|| io::Error::other("incomplete canonical peer response"))
}
