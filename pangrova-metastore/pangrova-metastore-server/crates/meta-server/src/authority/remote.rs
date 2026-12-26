//! Exact remote-only root placement authority. Every real use obtains one
//! current root quorum observation over the authenticated peer role; no
//! cached directory or locally minted membership/placement grant.
use super::LocalPlacementAuthorizer;
use meta_protocol::{
    root::directory::{GroupDescriptor, ReplicaNode},
    state::GroupPlacementIdentity,
};
use meta_raft::peer::{PeerRole, VerifiedPeer};
use meta_service::peer::{
    descriptor_endpoint, CommittedPeerResolver, PeerAssignment, PeerEndpoint, PeerEndpointResolver,
    RemoteDirectoryClient, VerifiedActivePlacement,
};
use std::{future::Future, io, sync::Arc};
fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "exact current original remote placement denied",
    )
}
pub struct RemoteRootAuthority {
    client: Arc<RemoteDirectoryClient>,
    local: Vec<GroupPlacementIdentity>,
}
impl RemoteRootAuthority {
    pub fn new(
        client: Arc<RemoteDirectoryClient>,
        local: Vec<GroupPlacementIdentity>,
        maximum: usize,
    ) -> io::Result<Self> {
        if local.is_empty() || local.len() > maximum {
            return Err(denied());
        }
        for (i, p) in local.iter().enumerate() {
            p.encode().map_err(|_| denied())?;
            if local[..i].iter().any(|x| x.group_id == p.group_id) {
                return Err(denied());
            }
        }
        Ok(Self { client, local })
    }
    pub async fn current_qualified(
        &self,
        local: &GroupPlacementIdentity,
    ) -> io::Result<VerifiedActivePlacement> {
        self.current_qualified_until(local, self.client.deadline()?)
            .await
    }
    pub(crate) async fn current_qualified_until(
        &self,
        local: &GroupPlacementIdentity,
        deadline: meta_raft::replica::ReadDeadline,
    ) -> io::Result<VerifiedActivePlacement> {
        if !self.local.contains(local) {
            return Err(denied());
        }
        self.client.current(local, deadline).await
    }
    async fn descriptor(&self, local: &GroupPlacementIdentity) -> io::Result<GroupDescriptor> {
        if !self.local.contains(local) {
            return Err(denied());
        }
        Ok(self
            .client
            .current(local, self.client.deadline()?)
            .await?
            .descriptor)
    }
    fn self_node<'a>(
        &self,
        d: &'a GroupDescriptor,
        local: &GroupPlacementIdentity,
    ) -> io::Result<&'a ReplicaNode> {
        d.replica_nodes
            .iter()
            .find(|n| {
                n.placement == *local
                    && n.peer_certificate_sha256 == self.client.certificate()
                    && n.process_incarnation == self.client.process()
            })
            .ok_or_else(denied)
    }
}
impl PeerEndpointResolver for RemoteRootAuthority {
    fn resolve_endpoint<'a>(
        &'a self,
        local: &'a GroupPlacementIdentity,
        target: u64,
    ) -> impl Future<Output = io::Result<PeerEndpoint>> + Send + 'a {
        async move {
            let d = self.descriptor(local).await?;
            self.self_node(&d, local)?;
            descriptor_endpoint(&d, local, target)
        }
    }
}
impl CommittedPeerResolver for RemoteRootAuthority {
    fn resolve_peer<'a>(
        &'a self,
        leaf: [u8; 32],
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<PeerAssignment>> + Send + 'a {
        async move {
            let d = self.descriptor(target).await?;
            self.self_node(&d, target)?;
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
                    membership_log_id: d.membership_log_id,
                    role: if peer.voter {
                        PeerRole::Voter
                    } else {
                        PeerRole::Learner
                    },
                },
            })
        }
    }
}
impl LocalPlacementAuthorizer for RemoteRootAuthority {
    async fn authorize_local(
        &self,
        placement: &GroupPlacementIdentity,
        actual_peer_leaf_sha256: [u8; 32],
    ) -> io::Result<VerifiedActivePlacement> {
        if actual_peer_leaf_sha256 != self.client.certificate() {
            return Err(denied());
        }
        let current = self.current_qualified(placement).await?;
        self.self_node(&current.descriptor, placement)?;
        Ok(current)
    }
}

/// Explicit pending target transport owner. The same RemoteDirectoryClient
/// performs fresh original root quorum lookup and independent signed witness
/// verification. This role cannot obtain active placement on denial and
/// cannot authorize ordinary source/target scope traffic or log purge.
pub struct RemotePendingRootAuthority {
    client: Arc<RemoteDirectoryClient>,
    local: GroupPlacementIdentity,
    operator_pin: [u8; 32],
    membership_limits: meta_protocol::storage::MembershipLimits,
    root_created: meta_protocol::storage::PersistedLogId,
    manifest_sha256: [u8; 32],
}
impl RemotePendingRootAuthority {
    pub fn new(
        client: Arc<RemoteDirectoryClient>,
        local: GroupPlacementIdentity,
        operator_pin: [u8; 32],
        membership_limits: meta_protocol::storage::MembershipLimits,
        root_created: meta_protocol::storage::PersistedLogId,
        manifest_sha256: [u8; 32],
    ) -> io::Result<Self> {
        local.encode().map_err(|_| denied())?;
        if operator_pin == [0; 32] || manifest_sha256 == [0; 32] || root_created.index == 0 {
            return Err(denied());
        }
        Ok(Self {
            client,
            local,
            operator_pin,
            membership_limits,
            root_created,
            manifest_sha256,
        })
    }
    pub fn placement(&self) -> &GroupPlacementIdentity {
        &self.local
    }
    pub async fn current_pending(
        &self,
        deadline: meta_raft::replica::ReadDeadline,
    ) -> io::Result<meta_service::peer::VerifiedPendingPlacement> {
        self.client
            .pending(
                &self.local,
                self.root_created,
                self.manifest_sha256,
                self.operator_pin,
                self.membership_limits,
                deadline,
            )
            .await
    }
    async fn descriptor(&self, placement: &GroupPlacementIdentity) -> io::Result<GroupDescriptor> {
        if placement != &self.local {
            return Err(denied());
        }
        Ok(self
            .current_pending(self.client.deadline()?)
            .await?
            .verified
            .pending()
            .original
            .manifest
            .descriptor
            .clone())
    }
}
impl PeerEndpointResolver for RemotePendingRootAuthority {
    fn resolve_endpoint<'a>(
        &'a self,
        local: &'a GroupPlacementIdentity,
        target: u64,
    ) -> impl Future<Output = io::Result<PeerEndpoint>> + Send + 'a {
        async move {
            let d = self.descriptor(local).await?;
            descriptor_endpoint(&d, local, target)
        }
    }
}
impl CommittedPeerResolver for RemotePendingRootAuthority {
    fn resolve_peer<'a>(
        &'a self,
        leaf: [u8; 32],
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<PeerAssignment>> + Send + 'a {
        async move {
            let d = self.descriptor(target).await?;
            let peer = d
                .replica_nodes
                .iter()
                .find(|n| {
                    n.voter
                        && n.peer_certificate_sha256 == leaf
                        && n.placement.node_id != target.node_id
                })
                .ok_or_else(denied)?;
            Ok(PeerAssignment {
                target: target.clone(),
                peer: VerifiedPeer {
                    placement: peer.placement.clone(),
                    process_incarnation: peer.process_incarnation.clone(),
                    membership_log_id: d.membership_log_id,
                    role: PeerRole::Voter,
                },
            })
        }
    }
}
impl meta_service::peer::PendingGroupBootstrapAuthority for RemotePendingRootAuthority {
    fn authorize<'a>(
        &'a self,
        claim: &'a meta_service::peer::GroupBootstrapCollectorClaim,
        deadline: meta_raft::replica::ReadDeadline,
    ) -> std::pin::Pin<
        Box<
            dyn Future<
                    Output = io::Result<
                        meta_protocol::group::provision::VerifiedPendingGroupBootstrap,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if claim.target != self.local
                || claim.root_created != self.root_created
                || claim.manifest_sha256 != self.manifest_sha256
            {
                return Err(denied());
            }
            let current = self.current_pending(deadline).await?;
            if current
                .verified
                .pending()
                .authorization_sha256()
                .map_err(|_| denied())?
                != claim.authorization_sha256
                || current.current_root.membership_log_id != claim.root_membership
                || current.current_root.cluster_incarnation != claim.root.cluster_incarnation
                || current.current_root.group_id != claim.root.group_id
                || !current.current_root.replica_nodes.iter().any(|n| {
                    n.voter
                        && n.placement == claim.root
                        && n.process_incarnation == claim.root_process
                        && n.peer_certificate_sha256 == claim.root_certificate
                })
            {
                return Err(denied());
            }
            Ok(current.verified)
        })
    }
}

/// An explicitly bootstrapping host owns exactly one target. Before Ready
/// its only peer authority is the current signed pending witness. After the
/// root and local marker checks, only a fresh qualified placement is valid.
/// A refusal, failed handshake or missing reply never selects a different role.
pub(crate) struct RemoteHostAuthority {
    pub(crate) active: Arc<RemoteRootAuthority>,
    pub(crate) pending: Arc<RemotePendingRootAuthority>,
    pub(crate) monitor: crate::runtime::HostMonitor,
}

impl PeerEndpointResolver for RemoteHostAuthority {
    async fn resolve_endpoint(
        &self,
        local: &GroupPlacementIdentity,
        target: u64,
    ) -> io::Result<PeerEndpoint> {
        let activated = self.monitor.target_activated()?;
        let result = if activated {
            PeerEndpointResolver::resolve_endpoint(self.active.as_ref(), local, target).await?
        } else {
            PeerEndpointResolver::resolve_endpoint(self.pending.as_ref(), local, target).await?
        };
        if self.monitor.target_activated()? != activated {
            return Err(denied());
        }
        Ok(result)
    }
}
impl CommittedPeerResolver for RemoteHostAuthority {
    async fn resolve_peer(
        &self,
        leaf: [u8; 32],
        target: &GroupPlacementIdentity,
    ) -> io::Result<PeerAssignment> {
        let activated = self.monitor.target_activated()?;
        let result = if activated {
            CommittedPeerResolver::resolve_peer(self.active.as_ref(), leaf, target).await?
        } else {
            CommittedPeerResolver::resolve_peer(self.pending.as_ref(), leaf, target).await?
        };
        if self.monitor.target_activated()? != activated {
            return Err(denied());
        }
        Ok(result)
    }
}
impl meta_service::peer::PendingGroupBootstrapAuthority for RemoteHostAuthority {
    fn authorize<'a>(
        &'a self,
        claim: &'a meta_service::peer::GroupBootstrapCollectorClaim,
        deadline: meta_raft::replica::ReadDeadline,
    ) -> std::pin::Pin<
        Box<
            dyn Future<
                    Output = io::Result<
                        meta_protocol::group::provision::VerifiedPendingGroupBootstrap,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if self.monitor.target_activated()? {
                return Err(denied());
            }
            let current = self.pending.authorize(claim, deadline).await?;
            if self.monitor.target_activated()? {
                return Err(denied());
            }
            Ok(current)
        })
    }
}
