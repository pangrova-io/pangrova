//! Exact inbound identity and outbound endpoint resolution on a committed roster.
use super::unavailable;
use meta_protocol::{state_model::GroupPlacementIdentity, storage_model::PersistedLogId};
use meta_raft::peer::{PeerRole, VerifiedPeer};
use std::{future::Future, io, sync::Arc};
use tonic::transport::Endpoint;

/// The actual committed directory resolver is supplied at trusted server
/// composition. This port is intentionally not implemented with a static
/// config roster, cached caller claims, SQL identity or default grant.
pub struct PeerAssignment {
    pub peer: VerifiedPeer,
    pub target: GroupPlacementIdentity,
}
pub trait CommittedPeerResolver: Send + Sync + 'static {
    fn resolve_peer<'a>(
        &'a self,
        verified_leaf_sha256: [u8; 32],
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<PeerAssignment>> + Send + 'a;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerEndpoint {
    pub local: GroupPlacementIdentity,
    pub remote: GroupPlacementIdentity,
    pub membership_log_id: PersistedLogId,
    pub remote_role: PeerRole,
    pub https_uri: String,
    pub dns_name: String,
    pub server_leaf_sha256: [u8; 32],
}
/// One exact transport endpoint conversion for both the signed initial
/// roster and actual current committed group descriptor. The caller holds
/// original placement/process authority; this helper never mints it.
pub fn descriptor_endpoint(
    descriptor: &meta_protocol::root_directory_model::GroupDescriptor,
    local: &GroupPlacementIdentity,
    target: u64,
) -> io::Result<PeerEndpoint> {
    descriptor.validate().map_err(|_| unavailable())?;
    if target == local.node_id
        || descriptor.cluster_incarnation != local.cluster_incarnation
        || descriptor.group_id != local.group_id
        || !descriptor
            .replica_nodes
            .iter()
            .any(|n| &n.placement == local)
    {
        return Err(unavailable());
    }
    let peer = descriptor
        .replica_nodes
        .iter()
        .find(|n| n.placement.node_id == target)
        .ok_or_else(unavailable)?;
    let endpoint = Endpoint::from_shared(peer.peer_endpoint.clone()).map_err(|_| unavailable())?;
    let uri = endpoint.uri();
    if uri.scheme_str() != Some("https")
        || uri.path() != "/"
        || uri.query().is_some()
        || uri.authority().is_none_or(|a| a.as_str().contains('@'))
    {
        return Err(unavailable());
    }
    let dns_name = uri
        .host()
        .filter(|v| !v.is_empty())
        .ok_or_else(unavailable)?
        .to_owned();
    Ok(PeerEndpoint {
        local: local.clone(),
        remote: peer.placement.clone(),
        membership_log_id: descriptor.membership_log_id,
        remote_role: if peer.voter {
            PeerRole::Voter
        } else {
            PeerRole::Learner
        },
        https_uri: peer.peer_endpoint.clone(),
        dns_name,
        server_leaf_sha256: peer.peer_certificate_sha256,
    })
}
/// Return only current trusted committed directory assignment, never an
/// unverified redirect. Availability of local exact revision is required.
pub trait PeerEndpointResolver: Send + Sync + 'static {
    fn resolve_endpoint<'a>(
        &'a self,
        local: &'a GroupPlacementIdentity,
        target: u64,
    ) -> impl Future<Output = io::Result<PeerEndpoint>> + Send + 'a;
}
impl<R: PeerEndpointResolver> PeerEndpointResolver for Arc<R> {
    fn resolve_endpoint<'a>(
        &'a self,
        local: &'a GroupPlacementIdentity,
        target: u64,
    ) -> impl Future<Output = io::Result<PeerEndpoint>> + Send + 'a {
        self.as_ref().resolve_endpoint(local, target)
    }
}
