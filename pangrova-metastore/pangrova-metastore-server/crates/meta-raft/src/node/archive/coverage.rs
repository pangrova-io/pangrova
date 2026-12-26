//! Only the actual root proposal owner can authorize a fresh original
//! immutable version retention extension. No generic proposal or replay.
use crate::node::RunningGroup;
pub use crate::replica::archive::coverage::{
    CoverageExtensionAdmitted, CoverageExtensionAuthorityClaim,
    CoverageExtensionAuthorityObservation, CoverageExtensionReconcileClaim,
    CoverageExtensionStartClaim,
};
use crate::replica::{
    archive::coverage::{read_after_known_coverage_admit, read_current_coverage_extension},
    read::deadline::{ReadDeadline, RecoveryMaintenanceWindow},
    ReadFailure, TrustedReadClock,
};
use meta_protocol::{
    command::{TypedCommand, TypedResponse},
    receipt::archive::{
        control::ArchiveControlOutcome, index::coverage::extension::ExtensionAdmission,
    },
    storage::PersistedLogId,
};
use std::{io, sync::Arc};
impl RunningGroup {
    pub async fn read_coverage_extension_authority(
        &self,
        claim: CoverageExtensionAuthorityClaim,
        provider: [u8; 32],
        original_peer: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        (
            CoverageExtensionAuthorityObservation,
            crate::replica::ReadPublication,
        ),
        ReadFailure,
    > {
        let cut = read_current_coverage_extension(
            &self.raft,
            claim,
            provider,
            original_peer,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await?;
        Ok((cut.observation, cut.publication))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_coverage_extension(
        &self,
        start: CoverageExtensionStartClaim,
        provider: [u8; 32],
        original_peer: [u8; 32],
        claim_id: [u8; 32],
        provider_revision: u64,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CoverageExtensionAdmitted, ReadFailure> {
        let before = read_current_coverage_extension(
            &self.raft,
            CoverageExtensionAuthorityClaim::Preview(start.clone()),
            provider,
            original_peer,
            self.limits.snapshot,
            deadline,
            clock.clone(),
        )
        .await?;
        if before.observation.preview_claim_id != Some(claim_id)
            || before.observation.provider.enrollment_revision != provider_revision
        {
            return Err(ReadFailure::PermissionDenied);
        }
        let original_provider = before.observation.provider.clone();
        let command = before.admission.ok_or(ReadFailure::Unavailable)?;
        // Same actual bounded root gate. No special upper reserve for arbitrary
        // coverage; if the original bounded capacity is exhausted, no SDK I/O.
        let deadline = before.publication.continuation(clock.as_ref())?;
        let (id, response) = self
            .submit_root_control_with_id(
                TypedCommand::ArchiveControl(command),
                deadline,
                clock.clone(),
            )
            .await?;
        let state_sha = match response {
            TypedResponse::ArchiveControl {
                applied_revision,
                outcome: ArchiveControlOutcome::Updated { state_sha256 },
                ..
            } if applied_revision == id.index => state_sha256,
            _ => return Err(ReadFailure::Unavailable),
        };
        // The exact Updated is already durable. A failed verification cannot
        // prove that admission was rejected or authorize another extension.
        let after = read_after_known_coverage_admit(
            &self.raft,
            start.clone(),
            id,
            state_sha,
            claim_id,
            provider,
            original_peer,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await
        .map_err(|_| ReadFailure::Unavailable)?;
        if after.observation.provider != original_provider
            || after.selected.admitted != Some(id)
            || after.selected.admitted_preimage_sha256 != Some(start.progress)
        {
            return Err(ReadFailure::Unavailable);
        }
        Ok(CoverageExtensionAdmitted {
            publication: after.publication,
            admission: ExtensionAdmission {
                started: start.started,
                admitted: id,
                deadline: start.absolute_deadline,
                provider: original_provider,
                prior_progress_sha256: start.progress,
                claim: claim_id,
            },
            admitted_progress: after.selected.progress_sha256,
            expires_at: after.observation.expires_at,
            provider_logical_id: after.observation.provider_logical_id,
            provider_process_incarnation: after.observation.provider_process_incarnation,
        })
    }
}

pub use crate::replica::archive::coverage::CoverageWitnessClaim;
impl RunningGroup {
    pub async fn read_current_coverage_witness_preflight(
        &self,
        claim: CoverageWitnessClaim,
        provider: [u8; 32],
        original_peer: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::node::CapturedWitnessPreflight, ReadFailure> {
        crate::replica::archive::coverage::current_coverage_witness_preflight(
            &self.raft,
            claim,
            provider,
            original_peer,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_current_coverage_witness(
        &self,
        claim: CoverageWitnessClaim,
        source: Arc<dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
        provider: [u8; 32],
        original_peer: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::node::BackupAuthorityObservation, ReadFailure> {
        crate::replica::archive::coverage::current_coverage_witness(
            &self.raft,
            claim,
            source,
            provider,
            original_peer,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await
    }
}

pub use crate::replica::archive::coverage::CoverageMaintenanceWork;
impl RunningGroup {
    /// Use precisely the original floor owner planner for live anchor/ordinary
    /// role renewal, without starting a new floor attempt before coverage can
    /// complete. Never rotate an ordinary role underneath current progress.
    pub async fn refresh_coverage_maintenance_authority(
        &self,
        credential: [u8; 32],
        window: RecoveryMaintenanceWindow,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> io::Result<()> {
        use crate::replica::root::maintenance::{self, NextFloorMaintenance};
        use meta_protocol::snapshot::role::{AdminOutcome, RoleAction};
        loop {
            let command = match maintenance::next(
                &self.raft,
                credential,
                false,
                window,
                deadline,
                clock.clone(),
            )
            .await?
            {
                NextFloorMaintenance::Submit(TypedCommand::RootRecoveryAnchor(c)) => {
                    TypedCommand::RootRecoveryAnchor(c)
                }
                NextFloorMaintenance::Submit(TypedCommand::SnapshotArchiveAdminRole(c))
                    if c.details()
                        .map_err(|e| io::Error::other(e.to_string()))?
                        .0
                        .route
                        .scope_id
                        == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE
                        && matches!(
                            c.details()
                                .map_err(|e| io::Error::other(e.to_string()))?
                                .0
                                .action,
                            RoleAction::Issue { .. }
                        ) =>
                {
                    if self.log_read.coverage_progress_active().await? {
                        return Ok(());
                    }
                    TypedCommand::SnapshotArchiveAdminRole(c)
                }
                _ => return Ok(()),
            };
            let (id, response) = self
                .submit_root_control_with_id(command, deadline, clock.clone())
                .await
                .map_err(|e| {
                    io::Error::other(format!(
                        "original coverage authority renewal outcome unavailable: {e:?}"
                    ))
                })?;
            let applied = match response {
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
            if !applied {
                return Err(io::Error::other(
                    "original coverage authority renewal not newly committed",
                ));
            }
        }
    }
    pub async fn needs_coverage_intermediate_floor(&self) -> io::Result<bool> {
        self.log_read.coverage_intermediate_required().await
    }
    pub async fn coverage_maintenance_work(
        &self,
        credential: [u8; 32],
        provider: [u8; 32],
        window: RecoveryMaintenanceWindow,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Option<CoverageMaintenanceWork>, ReadFailure> {
        crate::replica::archive::coverage::read_coverage_maintenance_work(
            &self.raft,
            credential,
            provider,
            self.limits.snapshot,
            window,
            deadline,
            clock,
        )
        .await
    }
    pub async fn submit_coverage_maintenance(
        &self,
        work: &CoverageMaintenanceWork,
        action: meta_protocol::receipt::archive::control::ArchiveAction,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<PersistedLogId, ReadFailure> {
        let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
        deadline
            .check(now, None)
            .map_err(|_| ReadFailure::DeadlineExceeded)?;
        let command = work
            .command(action, now)
            .map_err(|_| ReadFailure::PermissionDenied)?;
        let (id, response) = self
            .submit_root_control_with_id(TypedCommand::ArchiveControl(command), deadline, clock)
            .await?;
        if matches!(response,TypedResponse::ArchiveControl{applied_revision,outcome:ArchiveControlOutcome::Updated{..},..} if applied_revision==id.index)
        {
            Ok(id)
        } else {
            Err(ReadFailure::Unavailable)
        }
    }
}
