//! Active and signed pending placement reads, and target bootstrap ACKs.
use super::*;
impl<R: CommittedPeerResolver> PeerService<R> {
    /// Remote-only nonroot placement authority. Unlike same-group
    /// consensus RPCs, actual root strong-consistency verifies this
    /// requester is currently enrolled in its own requested group.
    async fn directory_placement_observation(
        &self,
        raw: &wire::PeerDirectoryPlacementRequest,
        leaf: [u8; 32],
        pending: Option<(meta_protocol::storage::PersistedLogId, [u8; 32])>,
    ) -> Result<meta_raft::replica::DirectoryPlacementObservation, Status> {
        let root = GroupPlacementIdentity {
            cluster_incarnation: raw.cluster_incarnation.clone(),
            group_id: raw.root_group_id.clone(),
            node_id: required(raw.root_node_id, "root node presence")?,
            storage_generation: required(raw.root_storage_generation, "root storage generation")?,
        };
        let requester = GroupPlacementIdentity {
            cluster_incarnation: raw.cluster_incarnation.clone(),
            group_id: raw.requester_group_id.clone(),
            node_id: required(raw.requester_node_id, "nonroot requester node presence")?,
            storage_generation: required(
                raw.requester_storage_generation,
                "nonroot storage generation",
            )?,
        };
        root.encode()
            .map_err(|_| invalid("root placement identity"))?;
        requester
            .encode()
            .map_err(|_| invalid("requester placement identity"))?;
        if requester.group_id == root.group_id
            || raw.requester_process_incarnation.is_empty()
            || raw.requester_process_incarnation.len() > 128
        {
            return Err(Status::permission_denied(
                "exact nonroot requester role required",
            ));
        }
        let slot = {
            let map = self
                .groups
                .read()
                .map_err(|_| Status::unavailable("root directory listener unavailable"))?;
            map.get(&root.group_id)
                .filter(|g| g.placement == root)
                .cloned()
                .ok_or_else(|| {
                    Status::permission_denied("exact root responder placement required")
                })?
        };
        let absolute = crate::codec::time(required(
            raw.absolute_deadline.clone(),
            "root directory deadline",
        )?)?;
        let deadline = meta_raft::replica::ReadDeadline::start(
            self.clock.now().map_err(peer_error)?,
            absolute,
        )
        .map_err(|_| Status::deadline_exceeded("root directory deadline"))?;
        let result = match pending {
            None => {
                slot.ingress
                    .directory_placement(
                        requester,
                        raw.requester_process_incarnation.clone(),
                        leaf,
                        self.local_recovery.clone(),
                        deadline,
                        self.clock.clone(),
                    )
                    .await
            }
            Some((created, digest)) => {
                slot.ingress
                    .pending_directory_placement(
                        requester,
                        raw.requester_process_incarnation.clone(),
                        leaf,
                        self.local_recovery.clone(),
                        created,
                        digest,
                        deadline,
                        self.clock.clone(),
                    )
                    .await
            }
        }
        .map_err(|e| match e {
            meta_raft::replica::ReadFailure::PermissionDenied => {
                Status::permission_denied("current exact nonroot enrollment denied")
            }
            meta_raft::replica::ReadFailure::DeadlineExceeded => {
                Status::deadline_exceeded("root placement deadline")
            }
            _ => Status::unavailable("fresh current root placement unavailable"),
        })?;
        let root_bound = meta_protocol::root::directory::max_group_encoded_bytes()
            .map_err(|_| Status::internal("root directory bound"))?;
        let group_bound = if pending.is_some() {
            meta_protocol::group::provision::GroupProvisionWitness::max_encoded_bytes()
                .map_err(|_| Status::internal("pending group witness bound"))?
        } else {
            root_bound
        };
        if result.root_descriptor.len() > root_bound
            || result.group_descriptor.len() > group_bound
            || result.qualified_witness.as_ref().is_some_and(|v| {
                v.len()
                    > meta_protocol::group::provision::GroupProvisionWitness::max_encoded_bytes()
                        .unwrap_or(0)
            })
        {
            return Err(Status::internal(
                "actual root directory descriptor bound exceeded",
            ));
        }
        Ok(result)
    }
    pub(super) async fn directory_placement_request(
        &self,
        request: Request<wire::PeerDirectoryPlacementRequest>,
    ) -> Result<wire::PeerDirectoryPlacementResponse, Status> {
        let leaf = certificate(&request)?;
        let raw = request.into_inner();
        let result = self
            .directory_placement_observation(&raw, leaf, None)
            .await?;
        Ok(wire::PeerDirectoryPlacementResponse {
            original: Some(raw),
            canonical_root_descriptor: result.root_descriptor,
            canonical_requester_group_descriptor: result.group_descriptor,
            canonical_qualified_group_witness: result
                .qualified_witness
                .ok_or_else(|| Status::internal("exact current qualified witness missing"))?,
            root_applied: Some(crate::codec::wire_log(result.applied)),
            responder_process_incarnation: self.local_recovery.process_incarnation.clone(),
            responder_certificate_sha256: self.local_recovery.certificate_sha256.to_vec(),
        })
    }
    pub(super) async fn group_bootstrap_applied_request(
        &self,
        request: Request<wire::PeerGroupBootstrapAppliedRequest>,
    ) -> Result<wire::PeerGroupBootstrapAppliedResponse, Status> {
        let root_certificate = certificate(&request)?;
        let raw = request.into_inner();
        let group = |group_id: Vec<u8>,
                     node: Option<u64>,
                     generation: Option<u64>|
         -> Result<GroupPlacementIdentity, Status> {
            let value = GroupPlacementIdentity {
                cluster_incarnation: raw.cluster_incarnation.clone(),
                group_id,
                node_id: required(node, "bootstrap peer node")?,
                storage_generation: required(generation, "bootstrap peer storage generation")?,
            };
            value
                .encode()
                .map_err(|_| invalid("exact bootstrap peer placement"))?;
            Ok(value)
        };
        let root = group(
            raw.root_group_id.clone(),
            raw.root_node_id,
            raw.root_storage_generation,
        )?;
        let target = group(
            raw.target_group_id.clone(),
            raw.target_node_id,
            raw.target_storage_generation,
        )?;
        if root.group_id == target.group_id
            || raw.root_process_incarnation.is_empty()
            || raw.root_process_incarnation.len() > 128
        {
            return Err(invalid("exact distinct root collector role"));
        }
        let log =
            |v: Option<wire::RaftLogId>| -> Result<meta_protocol::storage::PersistedLogId, Status> {
                crate::codec::log(required(v, "exact bootstrap full LogId")?)
            };
        let hash = |v: &[u8]| -> Result<[u8; 32], Status> {
            let h: [u8; 32] = v
                .try_into()
                .map_err(|_| invalid("exact bootstrap digest"))?;
            if h == [0; 32] {
                return Err(invalid("zero bootstrap digest"));
            }
            Ok(h)
        };
        let claim = GroupBootstrapCollectorClaim {
            root,
            root_process: raw.root_process_incarnation.clone(),
            root_certificate,
            root_membership: log(raw.root_membership.clone())?,
            target: target.clone(),
            root_created: log(raw.root_created.clone())?,
            manifest_sha256: hash(&raw.original_manifest_sha256)?,
            authorization_sha256: hash(&raw.authorization_sha256)?,
        };
        let body = hash(&raw.bootstrap_body_sha256)?;
        let initial = hash(&raw.initial_membership_sha256)?;
        let absolute = crate::codec::time(required(
            raw.absolute_deadline.clone(),
            "bootstrap witness absolute deadline",
        )?)?;
        let deadline = meta_raft::replica::ReadDeadline::start(
            self.clock.now().map_err(peer_error)?,
            absolute,
        )
        .map_err(|_| Status::deadline_exceeded("bootstrap witness deadline"))?;
        let authority = self.bootstrap_authority.as_ref().ok_or_else(|| {
            Status::permission_denied("listener has no explicit pending target bootstrap role")
        })?;
        let slot = {
            let map = self
                .groups
                .read()
                .map_err(|_| Status::unavailable("target group routing unavailable"))?;
            map.get(&target.group_id)
                .filter(|v| v.placement == target)
                .cloned()
                .ok_or_else(|| Status::permission_denied("actual pending target group absent"))?
        };
        let verified = authority
            .authorize(&claim, deadline)
            .await
            .map_err(peer_error)?;
        if verified.marker().body_sha256 != body
            || verified.marker().initial_membership_sha256 != initial
        {
            return Err(Status::permission_denied(
                "exact original bootstrap digests differ",
            ));
        }
        let ack = slot
            .ingress
            .group_bootstrap_applied(verified, self.local_recovery.clone())
            .await
            .map_err(peer_error)?;
        // Fresh same-root current pending selection after actual disk witness.
        let rechecked = authority
            .authorize(&claim, deadline)
            .await
            .map_err(peer_error)?;
        if ack.root_created != claim.root_created
            || ack.manifest_sha256 != claim.manifest_sha256
            || ack.body_sha256 != body
            || ack.initial_membership_sha256 != initial
            || ack.authorization_sha256 != claim.authorization_sha256
            || rechecked
                .pending()
                .authorization_sha256()
                .map_err(|_| invalid("current pending authorization digest"))?
                != ack.authorization_sha256
            || ack.placement != target
            || ack.process_incarnation != self.local_recovery.process_incarnation
            || ack.certificate_sha256 != self.local_recovery.certificate_sha256
        {
            return Err(Status::permission_denied(
                "current bootstrap applied witness differs",
            ));
        }
        let witness_now = self.clock.now().map_err(peer_error)?;
        if witness_now >= rechecked.pending().expires_at() {
            return Err(Status::deadline_exceeded(
                "bootstrap witness authority expired",
            ));
        }
        deadline
            .check(witness_now, None)
            .map_err(|_| Status::deadline_exceeded("bootstrap witness authority expired"))?;
        let lid = |v| Some(crate::codec::wire_log(v));
        Ok(wire::PeerGroupBootstrapAppliedResponse {
            original: Some(raw),
            responder_process_incarnation: ack.process_incarnation,
            responder_certificate_sha256: ack.certificate_sha256.to_vec(),
            initial_membership: lid(ack.initial_membership),
            bootstrap_committed: lid(ack.committed_at),
            local_applied: lid(ack.applied),
            authorization_sha256: ack.authorization_sha256.to_vec(),
        })
    }
    pub(super) async fn pending_placement_request(
        &self,
        request: Request<wire::PeerPendingGroupPlacementRequest>,
    ) -> Result<wire::PeerPendingGroupPlacementResponse, Status> {
        let leaf = certificate(&request)?;
        let raw = request.into_inner();
        let placement = raw
            .placement
            .as_ref()
            .ok_or_else(|| invalid("exact pending requester placement"))?;
        let created = crate::codec::log(required(
            raw.root_created.clone(),
            "exact pending root creation LogId",
        )?)?;
        let digest: [u8; 32] = raw
            .original_manifest_sha256
            .as_slice()
            .try_into()
            .map_err(|_| invalid("exact original signed group manifest SHA"))?;
        if digest == [0; 32] || created.index == 0 {
            return Err(invalid("invalid pending root identity"));
        }
        let result = self
            .directory_placement_observation(placement, leaf, Some((created, digest)))
            .await?;
        Ok(wire::PeerPendingGroupPlacementResponse {
            original: Some(raw),
            canonical_root_descriptor: result.root_descriptor,
            canonical_pending_group_witness: result.group_descriptor,
            canonical_root_scope: result.root_scope,
            root_applied: Some(crate::codec::wire_log(result.applied)),
            responder_process_incarnation: self.local_recovery.process_incarnation.clone(),
            responder_certificate_sha256: self.local_recovery.certificate_sha256.to_vec(),
        })
    }
}
