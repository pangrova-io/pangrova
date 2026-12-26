//! Private peer protocol, root placement discovery and authenticated Raft transport.
pub mod authority;
pub mod bootstrap;
mod codec;
pub mod directory;
pub mod network;
pub mod service;
#[cfg(test)]
use directory::{RemoteDirectoryClient, RootDirectorySeed};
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
