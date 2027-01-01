//! Independently check the wire evidence used by remote startup and activation.
use super::*;
use meta_protocol::{
    group::provision::{GroupProvisionWitness, PendingGroupProvision, QualifiedGroupProvision},
    root::directory::ScopeRoute,
    rpc::meta_peer_service_client::MetaPeerServiceClient as Client,
};
use tonic::Code;

pub(super) struct Placement<'a> {
    pub dir: &'a Path,
    pub clock: &'a dyn TrustedReadClock,
    pub root_peer: SocketAddr,
    pub root: &'a ReplicaNode,
    pub pending: PendingGroupProvision,
}

#[track_caller]
fn denied<T: std::fmt::Debug>(result: Result<T, Status>) {
    assert_eq!(result.unwrap_err().code(), Code::PermissionDenied);
}

impl Placement<'_> {
    fn request(&self, node: usize) -> wire::PeerDirectoryPlacementRequest {
        let target = &self.pending.original.manifest.descriptor.replica_nodes[node];
        wire::PeerDirectoryPlacementRequest {
            cluster_incarnation: CLUSTER.to_vec(),
            root_group_id: ROOT_GROUP.to_vec(),
            root_node_id: Some(self.root.placement.node_id),
            root_storage_generation: Some(self.root.placement.storage_generation),
            requester_group_id: TARGET_GROUP.to_vec(),
            requester_node_id: Some(target.placement.node_id),
            requester_storage_generation: Some(target.placement.storage_generation),
            requester_process_incarnation: target.process_incarnation.clone(),
            absolute_deadline: Some(wire_time(shift(self.clock.now().unwrap(), 5))),
        }
    }

    fn pending_request(&self, node: usize) -> wire::PeerPendingGroupPlacementRequest {
        wire::PeerPendingGroupPlacementRequest {
            placement: Some(self.request(node)),
            root_created: Some(wire_log(self.pending.created)),
            original_manifest_sha256: self.pending.original.manifest.digest().unwrap().to_vec(),
        }
    }

    fn check_root(&self, descriptor: &[u8], process: &[u8], certificate: &[u8]) {
        assert_eq!(
            Sha256::digest(descriptor)[..],
            self.pending.original.manifest.root_descriptor_sha256
        );
        assert_eq!(process, self.root.process_incarnation.as_slice());
        assert_eq!(certificate, self.root.peer_certificate_sha256.as_slice());
    }

    pub(super) async fn check_pending(&self, cert: &str) {
        let mut client = Client::new(mtls_channel(self.dir, self.root_peer, cert).await);
        denied(client.read_directory_placement(self.request(0)).await);
        let mut stale = self.pending_request(0);
        stale.root_created = Some(wire_log(PersistedLogId {
            term: self.pending.created.term + 1,
            ..self.pending.created
        }));
        denied(client.read_pending_group_placement(stale).await);
        let mut foreign = self.pending_request(0);
        foreign.original_manifest_sha256[0] ^= 1;
        denied(client.read_pending_group_placement(foreign).await);
        let mut admin = Client::new(mtls_channel(self.dir, self.root_peer, "admin").await);
        denied(
            admin
                .read_pending_group_placement(self.pending_request(0))
                .await,
        );

        let request = self.pending_request(0);
        let reply = client
            .read_pending_group_placement(request.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.original, Some(request));
        self.check_root(
            &reply.canonical_root_descriptor,
            &reply.responder_process_incarnation,
            &reply.responder_certificate_sha256,
        );
        let applied = from_wire_log(reply.root_applied.as_ref().unwrap());
        assert!(self.pending.created.at_or_before(applied));
        let scope = ScopeRoute::decode(&reply.canonical_root_scope).unwrap();
        assert_eq!(
            scope.binding().unwrap(),
            self.pending.original.manifest.body.root_route
        );
        assert_eq!(
            reply.canonical_pending_group_witness,
            GroupProvisionWitness::Pending(self.pending.clone())
                .encode()
                .unwrap()
        );
    }

    pub(super) async fn check_active(
        &self,
        node: usize,
        cert: &str,
        qualified: &QualifiedGroupProvision,
        peer: SocketAddr,
    ) {
        let mut client = Client::new(mtls_channel(self.dir, self.root_peer, cert).await);
        denied(
            client
                .read_pending_group_placement(self.pending_request(node))
                .await,
        );
        let mut wrong = self.request(node);
        wrong.requester_process_incarnation.push(b'x');
        denied(client.read_directory_placement(wrong).await);
        let mut expired = self.request(node);
        expired.absolute_deadline = Some(wire_time(self.clock.now().unwrap()));
        assert_eq!(
            client
                .read_directory_placement(expired)
                .await
                .unwrap_err()
                .code(),
            Code::DeadlineExceeded
        );

        let request = self.request(node);
        let reply = client
            .read_directory_placement(request.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.original, Some(request));
        self.check_root(
            &reply.canonical_root_descriptor,
            &reply.responder_process_incarnation,
            &reply.responder_certificate_sha256,
        );
        let applied = from_wire_log(reply.root_applied.as_ref().unwrap());
        assert!(qualified.activated.at_or_before(applied));
        assert_eq!(
            reply.canonical_requester_group_descriptor,
            self.pending
                .original
                .manifest
                .descriptor
                .encode(qualified.activated.index)
                .unwrap()
        );
        assert_eq!(
            reply.canonical_qualified_group_witness,
            GroupProvisionWitness::Qualified(qualified.clone())
                .encode()
                .unwrap()
        );

        let descriptor = &self.pending.original.manifest.descriptor;
        let target = &descriptor.replica_nodes[node];
        let claim = wire::PeerLocalGroupReadinessRequest {
            cluster_incarnation: target.placement.cluster_incarnation.clone(),
            group_id: target.placement.group_id.clone(),
            node_id: Some(target.placement.node_id),
            storage_generation: Some(target.placement.storage_generation),
            process_incarnation: target.process_incarnation.clone(),
            root_applied: Some(wire_log(applied)),
            qualification_sha256: Sha256::digest(&reply.canonical_qualified_group_witness).to_vec(),
            absolute_deadline: Some(wire_time(shift(self.clock.now().unwrap(), 5))),
        };
        let mut local = Client::new(mtls_channel(self.dir, peer, cert).await);
        let mut stale = claim.clone();
        stale.qualification_sha256[0] ^= 1;
        denied(local.read_local_group_readiness(stale).await);
        let mut other = Client::new(mtls_channel(self.dir, peer, "admin").await);
        denied(other.read_local_group_readiness(claim.clone()).await);
        let ready = local
            .read_local_group_readiness(claim.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(ready.original, Some(claim));
        assert_eq!(
            ready.responder_certificate_sha256,
            target.peer_certificate_sha256
        );
        assert_eq!(
            ready.group_membership,
            Some(wire_log(descriptor.membership_log_id))
        );
        assert_eq!(
            ready.bootstrap_committed,
            Some(wire_log(qualified.bootstrap_committed))
        );
        assert!(applied.at_or_before(from_wire_log(ready.root_applied.as_ref().unwrap())));
        assert!(qualified
            .bootstrap_committed
            .at_or_before(from_wire_log(ready.local_applied.as_ref().unwrap())));
    }

    fn collector(&self, node: usize) -> wire::PeerGroupBootstrapAppliedRequest {
        let manifest = &self.pending.original.manifest;
        let target = &manifest.descriptor.replica_nodes[node].placement;
        wire::PeerGroupBootstrapAppliedRequest {
            cluster_incarnation: CLUSTER.to_vec(),
            root_group_id: ROOT_GROUP.to_vec(),
            root_node_id: Some(self.root.placement.node_id),
            root_storage_generation: Some(self.root.placement.storage_generation),
            root_process_incarnation: self.root.process_incarnation.clone(),
            target_group_id: TARGET_GROUP.to_vec(),
            target_node_id: Some(target.node_id),
            target_storage_generation: Some(target.storage_generation),
            root_created: Some(wire_log(self.pending.created)),
            original_manifest_sha256: manifest.digest().unwrap().to_vec(),
            bootstrap_body_sha256: manifest.body.digest().unwrap().to_vec(),
            initial_membership_sha256: manifest.body.initial_membership_sha256.to_vec(),
            absolute_deadline: Some(wire_time(shift(self.clock.now().unwrap(), 5))),
            authorization_sha256: self.pending.authorization_sha256().unwrap().to_vec(),
            root_membership: Some(wire_log(manifest.root_membership)),
        }
    }

    /// The root cannot activate this group until the third voter starts.
    pub(super) async fn check_applied(&self, node: usize, peer: SocketAddr) -> PersistedLogId {
        let mut client = Client::new(mtls_channel(self.dir, peer, "peer-0").await);
        let mut wrong = self.collector(node);
        wrong.bootstrap_body_sha256[0] ^= 1;
        denied(client.read_group_bootstrap_applied(wrong).await);
        let mut admin = Client::new(mtls_channel(self.dir, peer, "admin").await);
        denied(
            admin
                .read_group_bootstrap_applied(self.collector(node))
                .await,
        );

        let request = self.collector(node);
        let reply = client
            .read_group_bootstrap_applied(request.clone())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.original, Some(request));
        let descriptor = &self.pending.original.manifest.descriptor;
        let target = &descriptor.replica_nodes[node];
        assert_eq!(
            reply.responder_process_incarnation,
            target.process_incarnation
        );
        assert_eq!(
            reply.responder_certificate_sha256,
            target.peer_certificate_sha256
        );
        assert_eq!(
            reply.authorization_sha256,
            self.pending.authorization_sha256().unwrap()
        );
        assert_eq!(
            reply.initial_membership,
            Some(wire_log(descriptor.membership_log_id))
        );
        let committed = from_wire_log(reply.bootstrap_committed.as_ref().unwrap());
        assert!(committed.index > 0 && descriptor.membership_log_id.at_or_before(committed));
        assert!(committed.at_or_before(from_wire_log(reply.local_applied.as_ref().unwrap())));
        committed
    }

    pub(super) async fn check_revoked(&self, node: usize, peer: SocketAddr) {
        let mut client = Client::new(mtls_channel(self.dir, peer, "peer-0").await);
        denied(
            client
                .read_group_bootstrap_applied(self.collector(node))
                .await,
        );
    }
}
