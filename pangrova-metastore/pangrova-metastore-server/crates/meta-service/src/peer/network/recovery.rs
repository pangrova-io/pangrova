//! Genesis ACKs, recovery attestations and provider role on the original peer factory.
use super::*;

fn decode_id(value: Option<wire::RaftLogId>) -> io::Result<PersistedLogId> {
    crate::codec::log(required(value)?).map_err(|_| unavailable())
}

impl<R: PeerEndpointResolver> PeerNetworkFactory<R> {
    /// Read the actual endpoint and match the expected voter before sending.
    /// The caller rechecks it after receiving the reply under the same budget.
    async fn voter_client(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
    ) -> io::Result<(PeerConnection<R>, PeerEndpoint, Client)> {
        let mut connection = PeerConnection {
            settings: self.settings.clone(),
            target: remote.placement.node_id,
            membership_address: remote.peer_endpoint.clone(),
            channel: None,
        };
        let (endpoint, transport) = connection.client().await?;
        if endpoint.remote != remote.placement
            || endpoint.remote_role != PeerRole::Voter
            || endpoint.membership_log_id != membership
            || endpoint.server_leaf_sha256 != remote.peer_certificate_sha256
        {
            return Err(unavailable());
        }
        Ok((connection, endpoint, transport.client))
    }

    /// Exact same trusted directory/connection verifier as Raft transport.
    /// A root bootstrap collector does not construct a second TLS policy.
    pub async fn collect_root_genesis_applied(
        &self,
        remote: &ReplicaNode,
        expected_membership: PersistedLogId,
        signed: [u8; 32],
        genesis: [u8; 32],
        membership: [u8; 32],
        genesis_id: PersistedLogId,
        end: Instant,
    ) -> io::Result<meta_protocol::root::genesis::RootGenesisAppliedAck> {
        if !remote.voter || remote.placement.node_id == self.settings.local.node_id {
            return Err(unavailable());
        }
        tokio::time::timeout_at(end, async {
            let (mut connection, endpoint, mut client) =
                self.voter_client(remote, expected_membership).await?;
            let route = wire_route(&endpoint);
            let mut req = tonic::Request::new(wire::PeerRootGenesisAppliedRequest {
                route: Some(route.clone()),
                signed_manifest_sha256: signed.to_vec(),
                root_genesis_sha256: genesis.to_vec(),
                initial_membership_sha256: membership.to_vec(),
                genesis_committed_at: Some(crate::codec::wire_log(genesis_id)),
            });
            req.set_timeout(remaining(end)?);
            let ack = client
                .read_root_genesis_applied(req)
                .await
                .map_err(|_| unavailable())?
                .into_inner();
            connection.require_current(&endpoint).await?;
            remaining(end)?;
            let reverse = reverse_route(route);
            if ack.reversed_route != Some(reverse)
                || ack.process_incarnation != remote.process_incarnation
                || ack.peer_certificate_sha256 != remote.peer_certificate_sha256
                || ack.signed_manifest_sha256 != signed
                || ack.root_genesis_sha256 != genesis
                || ack.initial_membership_sha256 != membership
                || decode_id(ack.initial_membership_log_id)? != expected_membership
                || decode_id(ack.genesis_committed_at)? != genesis_id
            {
                return Err(unavailable());
            }
            let applied = decode_id(ack.applied)?;
            if !genesis_id.at_or_before(applied) {
                return Err(unavailable());
            }
            Ok(meta_protocol::root::genesis::RootGenesisAppliedAck {
                node_id: remote.placement.node_id,
                storage_generation: remote.placement.storage_generation,
                process_incarnation: remote.process_incarnation.clone(),
                peer_certificate_sha256: remote.peer_certificate_sha256,
                signed_manifest_sha256: signed,
                root_genesis_sha256: genesis,
                initial_membership_sha256: membership,
                genesis_applied: genesis_id,
                local_applied: applied,
            })
        })
        .await
        .map_err(|_| unavailable())?
    }
}
#[tonic::async_trait]
impl<R: PeerEndpointResolver> RootRecoveryPeerClient for PeerNetworkFactory<R> {
    /// Actual current root leader role read; local leader observation only
    /// names one authenticated peer endpoint. A stale leader returns failure.
    async fn provider_role(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
        certificate: [u8; 32],
        deadline: ReadDeadline,
    ) -> io::Result<ProviderIdentity> {
        if !remote.voter
            || remote.placement.node_id == self.settings.local.node_id
            || certificate == [0; 32]
        {
            return Err(unavailable());
        }
        let end = deadline.monotonic_end();
        tokio::time::timeout_at(end, async {
            let (mut connection, endpoint, mut client) =
                self.voter_client(remote, membership).await?;
            let route = wire_route(&endpoint);
            let mut req = Request::new(wire::PeerBackupProviderRoleRequest {
                route: Some(route.clone()),
                provider_certificate_sha256: certificate.to_vec(),
                absolute_deadline: Some(crate::codec::wire_time(deadline.absolute_deadline())),
            });
            req.set_timeout(remaining(end)?);
            let ack = client
                .read_backup_provider_role(req)
                .await
                .map_err(|_| unavailable())?
                .into_inner();
            connection.require_current(&endpoint).await?;
            remaining(end)?;
            let reverse = reverse_route(route);
            let applied = decode_id(ack.applied)?;
            if ack.reversed_route != Some(reverse)
                || ack.process_incarnation != remote.process_incarnation
                || ack.peer_certificate_sha256 != remote.peer_certificate_sha256
                || ack.provider_certificate_sha256 != certificate
                || !membership.at_or_before(applied)
            {
                return Err(unavailable());
            }
            let hash = |v: Vec<u8>| -> io::Result<[u8; 32]> {
                let v: [u8; 32] = v.try_into().map_err(|_| unavailable())?;
                if v == [0; 32] {
                    return Err(unavailable());
                }
                Ok(v)
            };
            let rev = required(ack.provider_enrollment_revision)?;
            if rev == 0 || rev > applied.index {
                return Err(unavailable());
            }
            Ok(ProviderIdentity {
                certificate_sha256: certificate,
                enrollment_revision: rev,
                enrollment_sha256: hash(ack.provider_enrollment_sha256)?,
                process_sha256: hash(ack.permanent_process_sha256)?,
            })
        })
        .await
        .map_err(|_| unavailable())?
    }
    /// Same exact committed peer resolver/pinned TLS connection for the
    /// current original all-voter recovery backup qualification. No bearer
    /// proof or generic caller authority; each voter checks own provider bytes.
    async fn recover(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
        ready: PersistedLogId,
        completed: PersistedLogId,
        backup: &VerifiedBackupCoverage,
        manifest: &[u8],
        deadline: ReadDeadline,
    ) -> io::Result<RootGenesisRecoveryAck> {
        use sha2::{Digest, Sha256};
        let end = deadline.monotonic_end();
        let absolute = deadline.absolute_deadline();
        if !remote.voter || remote.placement.node_id == self.settings.local.node_id {
            return Err(unavailable());
        }
        backup
            .require_selected_manifest(manifest, self.settings.limits.snapshot)
            .map_err(|_| unavailable())?;
        let commitment = backup.commitment().map_err(|_| unavailable())?;
        let manifest_sha: [u8; 32] = Sha256::digest(manifest).into();
        tokio::time::timeout_at(end, async {
            let (mut connection, endpoint, mut client) =
                self.voter_client(remote, membership).await?;
            let route = wire_route(&endpoint);
            let mut req = Request::new(wire::PeerRootRecoveryRequest {
                route: Some(route.clone()),
                completed_at: Some(crate::codec::wire_log(completed)),
                backup_proof_sha256: commitment.to_vec(),
                canonical_snapshot_manifest: manifest.to_vec(),
                absolute_deadline: Some(crate::codec::wire_time(absolute)),
            });
            req.set_timeout(remaining(end)?);
            let ack = client
                .read_root_recovery(req)
                .await
                .map_err(|_| unavailable())?
                .into_inner();
            connection.require_current(&endpoint).await?;
            remaining(end)?;
            let reverse = reverse_route(route);
            let hash = |v: Vec<u8>| -> io::Result<[u8; 32]> {
                let v: [u8; 32] = v.try_into().map_err(|_| unavailable())?;
                if v == [0; 32] {
                    return Err(unavailable());
                }
                Ok(v)
            };
            let local_applied = decode_id(ack.local_applied)?;
            let grant_issued_at = decode_id(ack.grant_issued_at)?;
            let retained_through =
                crate::codec::time(required(ack.retained_through)?).map_err(|_| unavailable())?;
            if ack.reversed_route != Some(reverse)
                || ack.process_incarnation != remote.process_incarnation
                || ack.peer_certificate_sha256 != remote.peer_certificate_sha256
                || decode_id(ack.ready_at)? != ready
                || decode_id(ack.recoverable_snapshot_applied)? != backup.applied()
                || ack.snapshot_manifest_sha256 != manifest_sha
                || ack.immutable_archive_proof_sha256 != commitment
                || !completed.at_or_before(local_applied)
                || !ready.at_or_before(grant_issued_at)
                || ready.index >= grant_issued_at.index
                || !grant_issued_at.at_or_before(backup.applied())
                || retained_through < backup.required_horizon()
            {
                return Err(unavailable());
            }
            Ok(RootGenesisRecoveryAck {
                node_id: remote.placement.node_id,
                storage_generation: remote.placement.storage_generation,
                process_incarnation: remote.process_incarnation.clone(),
                peer_certificate_sha256: remote.peer_certificate_sha256,
                ready_at: ready,
                local_applied,
                grant_issued_at,
                grant_sha256: hash(ack.grant_sha256)?,
                role_sha256: hash(ack.role_sha256)?,
                recoverable_snapshot_applied: backup.applied(),
                snapshot_manifest_sha256: manifest_sha,
                immutable_archive_proof_sha256: commitment,
                retained_through,
            })
        })
        .await
        .map_err(|_| unavailable())?
    }
    async fn recover_scope(
        &self,
        remote: &ReplicaNode,
        membership: PersistedLogId,
        completed: PersistedLogId,
        backup: &VerifiedBackupCoverage,
        manifest: &[u8],
        deadline: ReadDeadline,
    ) -> io::Result<ScopeRecoveryVoterAck> {
        if !remote.voter || remote.placement.node_id == self.settings.local.node_id {
            return Err(unavailable());
        }
        backup
            .require_selected_manifest(manifest, self.settings.limits.snapshot)
            .map_err(|_| unavailable())?;
        let commitment = backup.commitment().map_err(|_| unavailable())?;
        let end = deadline.monotonic_end();
        tokio::time::timeout_at(end, async {
            let (mut connection, endpoint, mut client) =
                self.voter_client(remote, membership).await?;
            let route = wire_route(&endpoint);
            let mut req = Request::new(wire::PeerRootRecoveryRequest {
                route: Some(route.clone()),
                completed_at: Some(crate::codec::wire_log(completed)),
                backup_proof_sha256: commitment.to_vec(),
                canonical_snapshot_manifest: manifest.to_vec(),
                absolute_deadline: Some(crate::codec::wire_time(deadline.absolute_deadline())),
            });
            req.set_timeout(remaining(end)?);
            let ack = client
                .read_scope_recovery(req)
                .await
                .map_err(|_| unavailable())?
                .into_inner();
            connection.require_current(&endpoint).await?;
            remaining(end)?;
            let reverse = reverse_route(route);
            let local_applied = decode_id(ack.local_applied)?;
            let retained_through =
                crate::codec::time(required(ack.retained_through)?).map_err(|_| unavailable())?;
            let roster: [u8; 32] = ack
                .complete_grant_roster_sha256
                .try_into()
                .map_err(|_| unavailable())?;
            let count = u16::try_from(required(ack.complete_grant_roster_count)?)
                .map_err(|_| unavailable())?;
            if ack.reversed_route != Some(reverse)
                || ack.process_incarnation != remote.process_incarnation
                || ack.peer_certificate_sha256 != remote.peer_certificate_sha256
                || ack.immutable_backup_sha256 != commitment
                || !completed.at_or_before(local_applied)
                || retained_through < backup.required_horizon()
                || roster == [0; 32]
                || !(2..=64).contains(&count)
            {
                return Err(unavailable());
            }
            Ok(ScopeRecoveryVoterAck {
                node_id: remote.placement.node_id,
                storage_generation: remote.placement.storage_generation,
                process_incarnation: remote.process_incarnation.clone(),
                peer_certificate_sha256: remote.peer_certificate_sha256,
                local_applied,
                complete_grant_roster_sha256: roster,
                complete_grant_roster_count: count,
                immutable_backup_sha256: commitment,
                retained_through,
            })
        })
        .await
        .map_err(|_| unavailable())?
    }
}
