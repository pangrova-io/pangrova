//! One-way initial signed root peer authorization to the actual local
//! committed directory. No fresh root quorum is required for its own election.
//! No fallback to the initial signature after the exact durable marker consumes.
use super::LocalRootAuthority;
use meta_protocol::{root::bootstrap::VerifiedRootBootstrap, state::GroupPlacementIdentity};
use meta_raft::{
    node::{RootBootstrapStatus, RunningGroup},
    peer::{PeerRole, VerifiedPeer},
    replica::TrustedReadClock,
};
use meta_service::peer::{
    descriptor_endpoint, CommittedPeerResolver, PeerAssignment, PeerEndpoint, PeerEndpointResolver,
};
use std::{
    io,
    sync::{Arc, OnceLock},
};
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "exact current root peer authority denied",
    )
}

/// Starts with an exact signed enrollment and binds the sole actual root
/// group owner exactly once. Current is the existing local committed
/// directory resolver, never a static fallback.
pub(crate) struct RootPeerTransition {
    verified: Arc<VerifiedRootBootstrap>,
    local: GroupPlacementIdentity,
    local_leaf: [u8; 32],
    current: Arc<LocalRootAuthority>,
    bound: OnceLock<()>,
    clock: Arc<dyn TrustedReadClock>,
}
impl RootPeerTransition {
    pub(crate) fn new(
        verified: Arc<VerifiedRootBootstrap>,
        local: GroupPlacementIdentity,
        local_leaf: [u8; 32],
        actual_process_incarnation: &[u8],
        current: Arc<LocalRootAuthority>,
        clock: Arc<dyn TrustedReadClock>,
    ) -> io::Result<Self> {
        verified
            .require_current(clock.now()?)
            .map_err(|_| denied())?;
        verified
            .require_process(&local, local_leaf, actual_process_incarnation)
            .map_err(|_| denied())?;
        Ok(Self {
            verified,
            local,
            local_leaf,
            current,
            bound: OnceLock::new(),
            clock,
        })
    }
    pub(crate) async fn bind(&self, group: &Arc<RunningGroup>) -> io::Result<()> {
        if group.placement() != &self.local {
            return Err(denied());
        }
        // Both actual physical pending/consumed states can be recognized,
        // but never a different marker or a different group owner.
        group.bootstrap_marker_status(&self.verified).await?;
        // Every attempt binds the same one-shot weak owner. A concurrent
        // loser cannot mutate a second resolver. Only this transition's
        // successful bind permits publication, even with a prebound input.
        self.current.bind_local_root(group)?;
        self.bound.set(()).map_err(|_| denied())
    }
    async fn committed(&self) -> io::Result<Option<&LocalRootAuthority>> {
        self.bound.get().ok_or_else(denied)?;
        let current = &self.current;
        let group = current.root().map_err(|_| denied())?;
        match group.bootstrap_marker_status(&self.verified).await? {
            RootBootstrapStatus::Committed(_) => Ok(Some(current.as_ref())),
            RootBootstrapStatus::Pending => {
                self.verified
                    .require_current(self.clock.now()?)
                    .map_err(|_| denied())?;
                self.verified
                    .require_local(&self.local, self.local_leaf)
                    .map_err(|_| denied())?;
                Ok(None)
            }
        }
    }
}
impl CommittedPeerResolver for RootPeerTransition {
    async fn resolve_peer(
        &self,
        verified_leaf_sha256: [u8; 32],
        target: &GroupPlacementIdentity,
    ) -> io::Result<PeerAssignment> {
        if target != &self.local {
            return Err(denied());
        }
        if let Some(current) = self.committed().await? {
            return CommittedPeerResolver::resolve_peer(current, verified_leaf_sha256, target)
                .await;
        }
        let descriptor = &self.verified.manifest().descriptor;
        let peer = descriptor
            .replica_nodes
            .iter()
            .find(|n| n.peer_certificate_sha256 == verified_leaf_sha256)
            .filter(|n| n.voter && n.placement.node_id != target.node_id)
            .ok_or_else(denied)?;
        let result = PeerAssignment {
            peer: VerifiedPeer {
                placement: peer.placement.clone(),
                process_incarnation: peer.process_incarnation.clone(),
                role: PeerRole::Voter,
                membership_log_id: descriptor.membership_log_id,
            },
            target: target.clone(),
        };
        // If genesis committed while reading the signed roster, discard
        // the old answer and resolve only actual current directory.
        if let Some(current) = self.committed().await? {
            return CommittedPeerResolver::resolve_peer(current, verified_leaf_sha256, target)
                .await;
        }
        Ok(result)
    }
}
impl PeerEndpointResolver for RootPeerTransition {
    async fn resolve_endpoint(
        &self,
        local: &GroupPlacementIdentity,
        target: u64,
    ) -> io::Result<PeerEndpoint> {
        if local != &self.local || target == local.node_id {
            return Err(denied());
        }
        if let Some(current) = self.committed().await? {
            return PeerEndpointResolver::resolve_endpoint(current, local, target).await;
        }
        let descriptor = &self.verified.manifest().descriptor;
        let result = descriptor_endpoint(descriptor, local, target)?;
        if result.remote_role != PeerRole::Voter {
            return Err(denied());
        }
        if let Some(current) = self.committed().await? {
            return PeerEndpointResolver::resolve_endpoint(current, local, target).await;
        }
        Ok(result)
    }
}
