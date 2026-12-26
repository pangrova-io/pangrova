//! Local startup checks a qualified placement independently of peer routing.
//! The issuer owns the I/O, freshness checks and validation of the root witness.
mod local;
mod remote;

pub(crate) use local::transition::RootPeerTransition;
pub use local::LocalRootAuthority;
pub(crate) use remote::RemoteHostAuthority;
pub use remote::{RemotePendingRootAuthority, RemoteRootAuthority};

use meta_protocol::{
    root::directory::GroupDescriptor,
    state::GroupPlacementIdentity,
    storage::{PersistedMembership, PersistedStoredMembership},
};
use meta_service::peer::VerifiedActivePlacement;
use std::{future::Future, io};

/// Only authorities for active groups can authorize a local durable open.
/// Neither a signed pending roster nor an endpoint lookup grants this capability.
pub(crate) trait LocalPlacementAuthorizer: Send + Sync + 'static {
    fn authorize_local<'a>(
        &'a self,
        placement: &'a GroupPlacementIdentity,
        actual_peer_leaf_sha256: [u8; 32],
    ) -> impl Future<Output = io::Result<VerifiedActivePlacement>> + Send + 'a;
}

/// Every checkpoint makes a fresh observation, even if it must agree with
/// an earlier one. Compare against the actual host as well as the issuer.
pub(super) async fn require_placement(
    authority: &impl LocalPlacementAuthorizer,
    placement: &GroupPlacementIdentity,
    leaf: [u8; 32],
    process: &[u8],
    previous: Option<&VerifiedActivePlacement>,
    mismatch: &'static str,
) -> io::Result<VerifiedActivePlacement> {
    let current = authority.authorize_local(placement, leaf).await?;
    if !current.descriptor.replica_nodes.iter().any(|node| {
        &node.placement == placement
            && node.peer_certificate_sha256 == leaf
            && node.process_incarnation == process
    }) || previous.is_some_and(|prior| !same_enrollment(prior, &current))
    {
        return Err(io::Error::other(mismatch));
    }
    Ok(current)
}

// The descriptor includes the exact membership log ID, ordered configurations,
// endpoints and every physical replica. Its leaf certificates are unique.
fn same_enrollment(prior: &VerifiedActivePlacement, current: &VerifiedActivePlacement) -> bool {
    prior.descriptor == current.descriptor
        && prior.qualified == current.qualified
        && prior.root_applied.at_or_before(current.root_applied)
}

/// Project only at the durable membership check. Earlier startup checks
/// already hold this information in the verified group descriptor.
pub(super) fn expected_membership(descriptor: &GroupDescriptor) -> PersistedStoredMembership {
    PersistedStoredMembership {
        log_id: Some(descriptor.membership_log_id),
        membership: PersistedMembership {
            configs: descriptor.voter_configs.clone(),
            nodes: descriptor
                .replica_nodes
                .iter()
                .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
                .collect(),
        },
    }
}
