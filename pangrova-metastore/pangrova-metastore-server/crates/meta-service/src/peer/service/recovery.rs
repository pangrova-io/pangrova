//! Original root genesis, recovery and provider role attestations.
use super::*;
impl<R: CommittedPeerResolver> PeerService<R> {
    pub(super) async fn genesis_applied_request(
        &self,
        request: Request<wire::PeerRootGenesisAppliedRequest>,
    ) -> Result<wire::PeerRootGenesisAppliedAck, Status> {
        let leaf = certificate(&request)?;
        let req = request.into_inner();
        let route = required(req.route, "peer root route presence")?;
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(route.clone())?,
        };
        let hash = |v: Vec<u8>| -> Result<[u8; 32], Status> {
            v.try_into()
                .map_err(|_| invalid("root genesis exact SHA-256 length"))
        };
        let signed = hash(req.signed_manifest_sha256)?;
        let genesis = hash(req.root_genesis_sha256)?;
        let membership = hash(req.initial_membership_sha256)?;
        let genesis_id = crate::codec::log(required(
            req.genesis_committed_at,
            "root committed genesis presence",
        )?)?;
        let slot = self.group(&context.claim)?;
        let (ack, initial) = slot
            .ingress
            .root_genesis_applied(&context, signed, genesis, membership, genesis_id)
            .await
            .map_err(peer_error)?;
        if ack.node_id != context.claim.target.node_id
            || ack.storage_generation != context.claim.target.storage_generation
        {
            return Err(Status::permission_denied(
                "root responder placement differs",
            ));
        }
        Ok(wire::PeerRootGenesisAppliedAck {
            reversed_route: Some(reverse_route(route)),
            process_incarnation: ack.process_incarnation,
            peer_certificate_sha256: ack.peer_certificate_sha256.to_vec(),
            initial_membership_log_id: Some(crate::codec::wire_log(initial)),
            genesis_committed_at: Some(crate::codec::wire_log(ack.genesis_applied)),
            applied: Some(crate::codec::wire_log(ack.local_applied)),
            signed_manifest_sha256: ack.signed_manifest_sha256.to_vec(),
            root_genesis_sha256: ack.root_genesis_sha256.to_vec(),
            initial_membership_sha256: ack.initial_membership_sha256.to_vec(),
        })
    }
    pub(super) async fn root_recovery_request(
        &self,
        request: Request<wire::PeerRootRecoveryRequest>,
    ) -> Result<wire::PeerRootRecoveryAck, Status> {
        let leaf = certificate(&request)?;
        let req = request.into_inner();
        let route = required(req.route, "peer root recovery route")?;
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(route.clone())?,
        };
        let slot = self.group(&context.claim)?;
        if req.canonical_snapshot_manifest.is_empty()
            || req.canonical_snapshot_manifest.len() > slot.limits.snapshot.max_manifest_bytes
        {
            return Err(invalid("root recovery manifest exceeds actual group bound"));
        }
        let commitment: [u8; 32] = req
            .backup_proof_sha256
            .try_into()
            .map_err(|_| invalid("exact backup proof SHA-256"))?;
        if commitment == [0; 32] {
            return Err(invalid("zero root backup proof"));
        }
        let completion =
            crate::codec::log(required(req.completed_at, "original completed full LogId")?)?;
        let absolute = crate::codec::time(required(
            req.absolute_deadline,
            "root recovery absolute deadline",
        )?)?;
        let deadline = meta_raft::state_machine::read::deadline::ReadDeadline::start_recovery(
            self.clock.now().map_err(peer_error)?,
            absolute,
            self.recovery_timeout,
        )
        .map_err(|_| Status::deadline_exceeded("root recovery deadline"))?;
        let ack = slot
            .ingress
            .root_recovery_ack(
                &context,
                self.local_recovery.clone(),
                completion,
                commitment,
                req.canonical_snapshot_manifest,
                self.clock.clone(),
                deadline,
            )
            .await
            .map_err(peer_error)?;
        if ack.node_id != context.claim.target.node_id
            || ack.storage_generation != context.claim.target.storage_generation
            || ack.peer_certificate_sha256 != self.local_recovery.certificate_sha256
            || ack.process_incarnation != self.local_recovery.process_incarnation
            || ack.immutable_archive_proof_sha256 != commitment
        {
            return Err(Status::permission_denied(
                "root recovery local responder identity differs",
            ));
        }
        let log = |v| Some(crate::codec::wire_log(v));
        Ok(wire::PeerRootRecoveryAck {
            reversed_route: Some(reverse_route(route)),
            process_incarnation: ack.process_incarnation,
            peer_certificate_sha256: ack.peer_certificate_sha256.to_vec(),
            ready_at: log(ack.ready_at),
            local_applied: log(ack.local_applied),
            grant_issued_at: log(ack.grant_issued_at),
            grant_sha256: ack.grant_sha256.to_vec(),
            role_sha256: ack.role_sha256.to_vec(),
            recoverable_snapshot_applied: log(ack.recoverable_snapshot_applied),
            snapshot_manifest_sha256: ack.snapshot_manifest_sha256.to_vec(),
            immutable_archive_proof_sha256: ack.immutable_archive_proof_sha256.to_vec(),
            retained_through: Some(crate::codec::wire_time(ack.retained_through)),
        })
    }
    pub(super) async fn scope_recovery_request(
        &self,
        request: Request<wire::PeerRootRecoveryRequest>,
    ) -> Result<wire::PeerScopeRecoveryAck, Status> {
        let leaf = certificate(&request)?;
        let req = request.into_inner();
        let route = required(req.route, "peer scope recovery route")?;
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(route.clone())?,
        };
        let slot = self.group(&context.claim)?;
        if req.canonical_snapshot_manifest.is_empty()
            || req.canonical_snapshot_manifest.len() > slot.limits.snapshot.max_manifest_bytes
        {
            return Err(invalid(
                "scope recovery manifest exceeds actual group bound",
            ));
        }
        let commitment: [u8; 32] = req
            .backup_proof_sha256
            .try_into()
            .map_err(|_| invalid("exact backup proof SHA-256"))?;
        if commitment == [0; 32] {
            return Err(invalid("zero scope backup proof"));
        }
        let completion =
            crate::codec::log(required(req.completed_at, "original completed full LogId")?)?;
        let absolute = crate::codec::time(required(
            req.absolute_deadline,
            "scope recovery absolute deadline",
        )?)?;
        let deadline = meta_raft::state_machine::read::deadline::ReadDeadline::start_recovery(
            self.clock.now().map_err(peer_error)?,
            absolute,
            self.recovery_timeout,
        )
        .map_err(|_| Status::deadline_exceeded("scope recovery deadline"))?;
        let ack = slot
            .ingress
            .scope_recovery_ack(
                &context,
                self.local_recovery.clone(),
                completion,
                commitment,
                req.canonical_snapshot_manifest,
                self.clock.clone(),
                deadline,
            )
            .await
            .map_err(peer_error)?;
        if ack.node_id != context.claim.target.node_id
            || ack.storage_generation != context.claim.target.storage_generation
            || ack.peer_certificate_sha256 != self.local_recovery.certificate_sha256
            || ack.process_incarnation != self.local_recovery.process_incarnation
            || ack.immutable_backup_sha256 != commitment
        {
            return Err(Status::permission_denied(
                "scope recovery responder identity differs",
            ));
        }
        Ok(wire::PeerScopeRecoveryAck {
            reversed_route: Some(reverse_route(route)),
            process_incarnation: ack.process_incarnation,
            peer_certificate_sha256: ack.peer_certificate_sha256.to_vec(),
            local_applied: Some(crate::codec::wire_log(ack.local_applied)),
            complete_grant_roster_sha256: ack.complete_grant_roster_sha256.to_vec(),
            complete_grant_roster_count: Some(u32::from(ack.complete_grant_roster_count)),
            immutable_backup_sha256: ack.immutable_backup_sha256.to_vec(),
            retained_through: Some(crate::codec::wire_time(ack.retained_through)),
        })
    }
    pub(super) async fn backup_provider_role_request(
        &self,
        request: Request<wire::PeerBackupProviderRoleRequest>,
    ) -> Result<wire::PeerBackupProviderRoleResponse, Status> {
        let leaf = certificate(&request)?;
        let req = request.into_inner();
        let route = required(req.route, "backup provider root peer route")?;
        let context = TlsPeerContext {
            leaf,
            claim: ClaimedRoute::decode(route.clone())?,
        };
        let slot = self.group(&context.claim)?;
        let cert: [u8; 32] = req
            .provider_certificate_sha256
            .try_into()
            .map_err(|_| invalid("exact provider SHA"))?;
        if cert == [0; 32] {
            return Err(invalid("zero provider certificate"));
        }
        let absolute = crate::codec::time(required(
            req.absolute_deadline,
            "backup provider role absolute deadline",
        )?)?;
        let deadline = meta_raft::state_machine::read::deadline::ReadDeadline::start(
            self.clock.now().map_err(peer_error)?,
            absolute,
        )
        .map_err(|_| Status::deadline_exceeded("provider role deadline"))?;
        let (applied, p) = slot
            .ingress
            .backup_provider_role(&context, cert, deadline, self.clock.clone())
            .await
            .map_err(peer_error)?;
        if p.certificate_sha256 != cert {
            return Err(Status::permission_denied(
                "current provider identity differs",
            ));
        }
        Ok(wire::PeerBackupProviderRoleResponse {
            reversed_route: Some(reverse_route(route)),
            process_incarnation: self.local_recovery.process_incarnation.clone(),
            peer_certificate_sha256: self.local_recovery.certificate_sha256.to_vec(),
            applied: Some(crate::codec::wire_log(applied)),
            provider_certificate_sha256: p.certificate_sha256.to_vec(),
            provider_enrollment_revision: Some(p.enrollment_revision),
            provider_enrollment_sha256: p.enrollment_sha256.to_vec(),
            permanent_process_sha256: p.process_sha256.to_vec(),
        })
    }
}
