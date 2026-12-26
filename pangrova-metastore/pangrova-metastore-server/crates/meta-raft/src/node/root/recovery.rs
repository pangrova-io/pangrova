//! Actual local voter recovery evidence and one-shot release through the
//! same root proposal owner. No public network submission of arbitrary proof.
use crate::node::RunningGroup;
use crate::{
    peer::{PeerRole, VerifiedPeer},
    replica::{
        read::deadline::{ReadDeadline, RecoveryMaintenanceWindow},
        LocalRootRecoveryIdentity, RootRecoveryAuthority, TrustedReadClock,
    },
};
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    receipt::archive::backup::proof::VerifiedBackupCoverage,
    root::genesis::{
        RootGenesisRecoveryAck, RootGenesisRetentionCommand, RootGenesisRetentionProof,
    },
    storage::PersistedLogId,
};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
impl RunningGroup {
    pub async fn qualify_local_root_recovery(
        &self,
        local: LocalRootRecoveryIdentity,
        completed: PersistedLogId,
        backup: &VerifiedBackupCoverage,
        manifest: Vec<u8>,
        authority: Arc<dyn RootRecoveryAuthority>,
        clock: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
    ) -> io::Result<RootGenesisRecoveryAck> {
        let descriptor = self.local_root_peer_descriptor().await?;
        let member = descriptor
            .replica_nodes
            .iter()
            .find(|n| n.placement == self.placement && n.voter)
            .ok_or_else(|| err("actual local root voter absent"))?;
        if member.process_incarnation != local.process_incarnation
            || member.peer_certificate_sha256 != local.certificate_sha256
        {
            return Err(err("actual host root process identity differs"));
        }
        let peer = VerifiedPeer {
            placement: self.placement.clone(),
            process_incarnation: member.process_incarnation.clone(),
            role: PeerRole::Voter,
            membership_log_id: descriptor.membership_log_id,
        };
        let selected = crate::replica::read_completed_root_backup(
            &self.raft,
            self.placement.clone(),
            local.clone(),
            peer.clone(),
            completed,
            backup.commitment().map_err(err)?,
            self.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        if &selected != backup {
            return Err(err(
                "actual local selected backup differs from requested current completion",
            ));
        }
        let result = crate::replica::qualify_root_recovery(
            &self.raft,
            self.placement.clone(),
            local,
            peer,
            selected,
            manifest,
            authority,
            self.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        let now = clock.now()?;
        if now.nano % 1000 != 0
            || now >= result.expires
            || deadline.check(now, Some(result.observed)).is_err()
        {
            return Err(err(
                "actual local recovery evidence expired before collection",
            ));
        }
        Ok(result.ack)
    }
    pub async fn qualify_local_scope_recovery(
        &self,
        local: LocalRootRecoveryIdentity,
        completed: PersistedLogId,
        backup: &VerifiedBackupCoverage,
        manifest: Vec<u8>,
        authority: Arc<dyn RootRecoveryAuthority>,
        clock: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
    ) -> io::Result<meta_protocol::scope::recovery::release::ScopeRecoveryVoterAck> {
        let descriptor = self.local_root_peer_descriptor().await?;
        let member = descriptor
            .replica_nodes
            .iter()
            .find(|n| n.placement == self.placement && n.voter)
            .ok_or_else(|| err("actual local root voter absent"))?;
        if member.process_incarnation != local.process_incarnation
            || member.peer_certificate_sha256 != local.certificate_sha256
        {
            return Err(err("actual host root process identity differs"));
        }
        let peer = VerifiedPeer {
            placement: self.placement.clone(),
            process_incarnation: member.process_incarnation.clone(),
            role: PeerRole::Voter,
            membership_log_id: descriptor.membership_log_id,
        };
        let selected = crate::replica::read_completed_root_backup(
            &self.raft,
            self.placement.clone(),
            local.clone(),
            peer.clone(),
            completed,
            backup.commitment().map_err(err)?,
            self.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        if &selected != backup {
            return Err(err("actual selected pending scope completion differs"));
        }
        let result = crate::replica::qualify_scope_recovery(
            &self.raft,
            self.placement.clone(),
            local,
            peer,
            selected,
            manifest,
            authority,
            self.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        let now = clock.now()?;
        if now.nano % 1000 != 0
            || now >= result.expires
            || deadline.check(now, Some(result.observed)).is_err()
        {
            return Err(err(
                "actual scope recovery evidence expired before collection",
            ));
        }
        Ok(result.ack)
    }
    pub async fn declare_scope_recovery(
        &self,
        proof: meta_protocol::scope::recovery::release::ScopeRecoveryReleaseProof,
        clock: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
    ) -> io::Result<PersistedLogId> {
        let now = clock.now()?;
        deadline
            .check(now, None)
            .map_err(|_| err("scope recovery release deadline"))?;
        let expected = proof.completed_at;
        let command =
            meta_protocol::scope::recovery::release::ScopeRecoveryReleaseCommand::from_proof(
                &proof, now,
            )
            .map_err(err)?;
        let (id, response) = self
            .submit_root_control_with_id(
                TypedCommand::ScopeRecoveryRelease(command),
                deadline,
                clock,
            )
            .await
            .map_err(|e| err(format!("original scope release outcome unavailable: {e:?}")))?;
        if !matches!(response,TypedResponse::ControlApplied{applied_revision} if applied_revision==id.index)
            || !expected.at_or_before(id)
            || expected.index >= id.index
        {
            return Err(err("actual scope recovery proof not committed"));
        }
        Ok(id)
    }
    /// Actual internal leader-only bounded renewal/role/grant staging.
    /// The service never receives raw proposal permission and each phase is
    /// independently reselected after the known original committed response.
    pub async fn prepare_floor_maintenance(
        &self,
        credential: [u8; 32],
        clock: Arc<dyn TrustedReadClock>,
        window: RecoveryMaintenanceWindow,
        deadline: ReadDeadline,
    ) -> io::Result<bool> {
        use crate::replica::root::maintenance::{self, NextFloorMaintenance};
        use meta_protocol::snapshot::role::AdminOutcome;
        loop {
            let now = clock.now()?;
            deadline
                .check(now, None)
                .map_err(|_| err("floor maintenance deadline"))?;
            if !self.is_local_leader().await {
                return Err(err(
                    "floor maintenance requires current actual local leader",
                ));
            }
            let pressure = self.log_read.floor_log_pressure().await?;
            match maintenance::next(
                &self.raft,
                credential,
                pressure,
                window,
                deadline,
                clock.clone(),
            )
            .await?
            {
                NextFloorMaintenance::NotDue => return Ok(false),
                NextFloorMaintenance::NoFloor | NextFloorMaintenance::Ready => return Ok(true),
                NextFloorMaintenance::Submit(command) => {
                    let (id, response) = self
                        .submit_root_control_with_id(command, deadline, clock.clone())
                        .await
                        .map_err(|e| {
                            err(format!(
                                "original maintenance control outcome unavailable: {e:?}"
                            ))
                        })?;
                    let committed = match response {
                        TypedResponse::ControlApplied { applied_revision } => {
                            applied_revision == id.index
                        }
                        TypedResponse::RootRecoveryAnchor(r) => r.applied_revision == id.index,
                        TypedResponse::SnapshotAdmin {
                            applied_revision,
                            outcome:
                                AdminOutcome::Updated {
                                    record_revision, ..
                                },
                        } => applied_revision == id.index && record_revision == id.index,
                        _ => false,
                    };
                    if !committed {
                        return Err(err("maintenance control not newly committed; resolve existing selected state before continuing"));
                    }
                }
            }
        }
    }
    /// Same selected route, current exact root admin and full all-voter proof.
    pub async fn declare_floor_advance(
        &self,
        proof: meta_protocol::group::floor::advance::FloorAdvanceReleaseProof,
        owner: meta_protocol::receipt::archive::transfer::ArchiveAuthority,
        clock: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
    ) -> io::Result<PersistedLogId> {
        use meta_protocol::group::floor::advance::{FloorAdvanceAction, FloorAdvanceCommand};
        let now = clock.now()?;
        deadline
            .check(now, None)
            .map_err(|_| err("floor advance release deadline"))?;
        let expected = proof.completed_at;
        let command = FloorAdvanceCommand::new(
            proof.pending.route.clone(),
            now,
            &owner,
            &FloorAdvanceAction::Release(proof),
        )
        .map_err(err)?;
        let (id, response) = self
            .submit_root_control_with_id(TypedCommand::FloorAdvance(command), deadline, clock)
            .await
            .map_err(|e| err(format!("original floor advance outcome unavailable: {e:?}")))?;
        if !matches!(response,TypedResponse::ControlApplied{applied_revision} if applied_revision==id.index)
            || !expected.at_or_before(id)
            || expected.index >= id.index
        {
            return Err(err("actual floor advance proof not committed"));
        }
        Ok(id)
    }
    /// Internal trusted host collector only; deterministic apply rechecks
    /// every current actual original voter/grant/root backup and floor CAS.
    pub async fn declare_root_recovery_retention(
        &self,
        proof: RootGenesisRetentionProof,
        clock: Arc<dyn TrustedReadClock>,
        deadline: ReadDeadline,
    ) -> io::Result<PersistedLogId> {
        let now = clock.now()?;
        deadline
            .check(now, None)
            .map_err(|_| err("root recovery release deadline"))?;
        let expected = proof.completed_at;
        let command = RootGenesisRetentionCommand::from_proof(&proof, now).map_err(err)?;
        let (id, response) = self
            .submit_root_control_with_id(
                TypedCommand::RootGenesisRetention(command),
                deadline,
                clock,
            )
            .await
            .map_err(|e| {
                err(format!(
                    "original root retention outcome unavailable: {e:?}"
                ))
            })?;
        if !matches!(response,TypedResponse::ControlApplied{applied_revision} if applied_revision==id.index)
            || !expected.at_or_before(id)
            || expected.index >= id.index
        {
            return Err(err("actual root retention proof not committed"));
        }
        Ok(id)
    }
}
