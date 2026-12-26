//! Local committed root authority for the same host's consensus
//! transport and trusted local placement startup. There is no configuration
//! roster or cached route fallback. Root election uses local committed state;
//! nonroot placement always obtains a fresh root quorum ReadIndex.
pub(crate) mod transition;
use super::LocalPlacementAuthorizer;
use meta_protocol::{
    command::InstantValue,
    group::provision::GroupProvisionWitness,
    root::directory::{GroupDescriptor, ReplicaNode},
    state::GroupPlacementIdentity,
};
use meta_raft::{
    node::RunningGroup,
    peer::{PeerRole, VerifiedPeer},
    replica::{ReadDeadline, TrustedReadClock},
};
use meta_service::peer::{
    descriptor_endpoint, CommittedPeerResolver, PeerAssignment, PeerEndpoint, PeerEndpointResolver,
    VerifiedActivePlacement,
};
use std::{
    future::Future,
    io,
    sync::{Arc, OnceLock, Weak},
};
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "exact current root directory authority denied",
    )
}
fn unavailable() -> io::Error {
    io::Error::other("current root directory authority unavailable")
}
pub struct LocalRootAuthority {
    root: OnceLock<Weak<RunningGroup>>,
    clock: Arc<dyn TrustedReadClock>,
}
impl LocalRootAuthority {
    pub fn new(clock: Arc<dyn TrustedReadClock>) -> Self {
        Self {
            root: OnceLock::new(),
            clock,
        }
    }
    pub(crate) fn bind_local_root(&self, group: &Arc<RunningGroup>) -> io::Result<()> {
        self.root.set(Arc::downgrade(group)).map_err(|_| denied())
    }
    // Once-bound nonowning backreference: RunningHost owns the actual group.
    fn root(&self) -> io::Result<Arc<RunningGroup>> {
        self.root
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(unavailable)
    }
    fn deadline(&self) -> io::Result<ReadDeadline> {
        let now = self.clock.now()?;
        let end = InstantValue {
            epoch_second: now.epoch_second.checked_add(5).ok_or_else(unavailable)?,
            nano: now.nano,
        };
        ReadDeadline::start(now, end).map_err(|_| unavailable())
    }
    async fn descriptor(&self, group: &[u8], cluster: &[u8]) -> io::Result<GroupDescriptor> {
        let root = self.root()?;
        if root.placement().cluster_incarnation != cluster {
            return Err(denied());
        }
        let descriptor = if root.placement().group_id == group {
            root.local_root_peer_descriptor().await?
        } else {
            root.read_directory_group(group.to_vec(), self.deadline()?, self.clock.clone())
                .await
                .map_err(|_| unavailable())?
        };
        descriptor.validate().map_err(|_| denied())?;
        if descriptor.cluster_incarnation != cluster || descriptor.group_id != group {
            return Err(denied());
        }
        Ok(descriptor)
    }
    fn exact_node<'a>(
        d: &'a GroupDescriptor,
        p: &GroupPlacementIdentity,
    ) -> io::Result<&'a ReplicaNode> {
        d.replica_nodes
            .iter()
            .find(|n| n.placement == *p)
            .ok_or_else(denied)
    }
}
impl CommittedPeerResolver for LocalRootAuthority {
    fn resolve_peer<'a>(
        &'a self,
        leaf: [u8; 32],
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<PeerAssignment>> + Send + 'a {
        async move {
            let d = self
                .descriptor(&target.group_id, &target.cluster_incarnation)
                .await?;
            Self::exact_node(&d, target)?;
            let peer = d
                .replica_nodes
                .iter()
                .find(|n| {
                    n.peer_certificate_sha256 == leaf && n.placement.node_id != target.node_id
                })
                .ok_or_else(denied)?;
            Ok(PeerAssignment {
                target: target.clone(),
                peer: VerifiedPeer {
                    placement: peer.placement.clone(),
                    process_incarnation: peer.process_incarnation.clone(),
                    role: if peer.voter {
                        PeerRole::Voter
                    } else {
                        PeerRole::Learner
                    },
                    membership_log_id: d.membership_log_id,
                },
            })
        }
    }
}
impl PeerEndpointResolver for LocalRootAuthority {
    fn resolve_endpoint<'a>(
        &'a self,
        local: &'a GroupPlacementIdentity,
        target: u64,
    ) -> impl Future<Output = io::Result<PeerEndpoint>> + Send + 'a {
        async move {
            let d = self
                .descriptor(&local.group_id, &local.cluster_incarnation)
                .await?;
            Self::exact_node(&d, local)?;
            descriptor_endpoint(&d, local, target)
        }
    }
}
impl LocalPlacementAuthorizer for LocalRootAuthority {
    async fn authorize_local(
        &self,
        placement: &GroupPlacementIdentity,
        actual_peer_leaf_sha256: [u8; 32],
    ) -> io::Result<VerifiedActivePlacement> {
        let root = self.root()?;
        let local = root.local_root_peer_descriptor().await?;
        let own = Self::exact_node(&local, root.placement())?;
        if own.peer_certificate_sha256 != actual_peer_leaf_sha256 {
            return Err(denied());
        }
        let cut = root
            .current_colocated_placement(
                placement.clone(),
                own.process_incarnation.clone(),
                actual_peer_leaf_sha256,
                self.deadline()?,
                self.clock.clone(),
            )
            .await
            .map_err(|_| unavailable())?;
        let (_, descriptor) =
            GroupDescriptor::decode(&cut.group_descriptor).map_err(|_| denied())?;
        let GroupProvisionWitness::Qualified(qualified) =
            GroupProvisionWitness::decode(cut.qualified_witness.as_deref().ok_or_else(denied)?)
                .map_err(|_| denied())?
        else {
            return Err(denied());
        };
        qualified
            .require_descriptor(&descriptor, cut.applied)
            .map_err(|_| denied())?;
        let node = Self::exact_node(&descriptor, placement)?;
        if node.peer_certificate_sha256 != actual_peer_leaf_sha256
            || node.process_incarnation != own.process_incarnation
        {
            return Err(denied());
        }
        Ok(VerifiedActivePlacement {
            descriptor,
            qualified,
            root_applied: cut.applied,
        })
    }
}
