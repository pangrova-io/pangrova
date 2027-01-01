//! Actual reverse provider read and exclusive one-use admission entry points.
//! Only this typed node wrapper can construct the durable root backup command.
use crate::node::RunningGroup;
pub use crate::replica::archive::provider::retirement::ReceiptRetirementWork;
use crate::replica::{
    read::deadline::ReadDeadline,
    root::backup::{
        read_current_backup_authority, BackupAuthorityClaim, BackupAuthorityObservation,
        BackupStartedClaim,
    },
    ReadFailure, TrustedReadClock,
};
use meta_protocol::{
    command::TypedCommand,
    receipt::archive::{control::ArchiveControlOutcome, transfer::ProviderAdmission},
};
use meta_protocol::{object::ImmutableObjectRef, receipt::archive::safety::FixedRetentionEvidence};
use std::sync::Arc;
#[derive(Clone, Debug)]
pub struct BackupPutAdmission {
    pub publication: crate::replica::ReadPublication,
    pub admission: ProviderAdmission,
    pub expires_at: meta_protocol::command::InstantValue,
    pub provider_logical_id: String,
    pub provider_process_incarnation: String,
}
impl RunningGroup {
    /// Select one authorized local terminal receipt step. No arbitrary object,
    /// user operation or Raft command can be supplied by the supervisor.
    pub async fn receipt_retirement_work(
        &self,
        credential: [u8; 32],
        provider: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Option<ReceiptRetirementWork>, ReadFailure> {
        crate::replica::archive::provider::retirement::select(
            &self.raft, credential, provider, deadline, clock,
        )
        .await
    }
    /// Bytes are released only on the first committed START for this step.
    pub async fn advance_receipt_retirement(
        &self,
        work: &mut ReceiptRetirementWork,
        confirmation: Option<FixedRetentionEvidence>,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Option<(BackupStartedClaim, Vec<u8>)>, ReadFailure> {
        let command = work.command(
            clock.now().map_err(|_| ReadFailure::Unavailable)?,
            confirmation,
        )?;
        let (id, result) = self
            .submit_root_control_with_id(
                TypedCommand::ArchiveControl(command),
                work.deadline(),
                clock,
            )
            .await?;
        match result {
            meta_protocol::command::TypedResponse::ArchiveControl {
                applied_revision,
                outcome: ArchiveControlOutcome::Retired { .. },
                ..
            } if applied_revision == id.index && work.retires() => Ok(None),
            meta_protocol::command::TypedResponse::ArchiveControl {
                applied_revision,
                outcome: ArchiveControlOutcome::Updated { .. },
                ..
            } if applied_revision == id.index && !work.retires() => Ok(work.started(id)),
            _ => Err(ReadFailure::Unavailable),
        }
    }
    /// A late original ACK has its own bounded persistence budget. Apply checks
    /// exact dispatch custody even if the current maintenance role has changed.
    pub async fn acknowledge_receipt_transfer(
        &self,
        work: &ReceiptRetirementWork,
        claim: ProviderAdmission,
        original: ImmutableObjectRef,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<(), ReadFailure> {
        let command = work.acknowledge(
            clock.now().map_err(|_| ReadFailure::Unavailable)?,
            claim,
            original,
        )?;
        let (id, result) = self
            .submit_root_control_with_id(TypedCommand::ArchiveControl(command), deadline, clock)
            .await?;
        match result {
            meta_protocol::command::TypedResponse::ArchiveControl {
                applied_revision,
                outcome: ArchiveControlOutcome::Updated { .. },
                ..
            } if applied_revision == id.index => Ok(()),
            _ => Err(ReadFailure::Unavailable),
        }
    }
    pub async fn read_receipt_index_witness_preflight(
        &self,
        claim: crate::node::ReceiptIndexPathClaim,
        provider: [u8; 32],
        caller: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::node::CapturedWitnessPreflight, ReadFailure> {
        crate::replica::archive::provider::receipt_index_witness_preflight(
            &self.raft,
            claim,
            provider,
            caller,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_receipt_index_witness(
        &self,
        claim: crate::node::ReceiptIndexPathClaim,
        proof: Arc<dyn meta_protocol::receipt::archive::index::WitnessProofSource>,
        provider: [u8; 32],
        caller: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<BackupAuthorityObservation, ReadFailure> {
        crate::replica::archive::provider::receipt_index_witness(
            &self.raft,
            claim,
            proof,
            provider,
            caller,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await
    }

    /// Header admission only, never a provider range authorization. The full
    /// sealed witness must later enter the original actual selected read.
    pub async fn read_captured_witness_preflight(
        &self,
        claim: crate::node::BackupRangeClaim,
        provider_certificate: [u8; 32],
        original_peer_certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::node::CapturedWitnessPreflight, ReadFailure> {
        crate::replica::root::backup::read_captured_witness_preflight(
            &self.raft,
            self.placement.clone(),
            claim,
            provider_certificate,
            original_peer_certificate,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_backup_authority(
        &self,
        claim: BackupAuthorityClaim,
        provider_certificate: [u8; 32],
        original_peer_certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<BackupAuthorityObservation, ReadFailure> {
        Ok(read_current_backup_authority(
            &self.raft,
            self.placement.clone(),
            claim,
            provider_certificate,
            original_peer_certificate,
            self.limits.snapshot,
            deadline,
            clock,
        )
        .await?
        .observation)
    }
    pub async fn admit_backup_put(
        &self,
        started: BackupStartedClaim,
        provider_certificate: [u8; 32],
        original_peer_certificate: [u8; 32],
        claim_id: [u8; 32],
        enrollment_revision: u64,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<BackupPutAdmission, ReadFailure> {
        let selected = read_current_backup_authority(
            &self.raft,
            self.placement.clone(),
            BackupAuthorityClaim::Preview(started.clone()),
            provider_certificate,
            original_peer_certificate,
            self.limits.snapshot,
            deadline,
            clock.clone(),
        )
        .await?;
        let preview = selected.observation;
        if preview.preview_claim_id != Some(claim_id)
            || preview.provider.enrollment_revision != enrollment_revision
            || claim_id == [0; 32]
        {
            return Err(ReadFailure::PermissionDenied);
        }
        let Some(command) = selected.admission else {
            return Err(ReadFailure::Unavailable);
        };
        // Retain the original monotonic cap; independently narrow the deadline to
        // the exact current original role/anchor/grants expiry before admission.
        let narrowed = preview.publication.continuation(clock.as_ref())?;
        let (id, response) = self
            .submit_root_control_with_id(
                TypedCommand::ArchiveControl(command),
                narrowed,
                clock.clone(),
            )
            .await?;
        require_put_admitted(response, id.index, started.slot.sequence)?;
        let completed = clock.now().map_err(|_| ReadFailure::Unavailable)?;
        completed
            .validate_micros()
            .map_err(|_| ReadFailure::Unavailable)?;
        narrowed
            .check(completed, None)
            .map_err(|_| ReadFailure::Unavailable)?;
        let publication =
            crate::replica::ReadPublication::new(narrowed, completed, preview.expires_at);
        Ok(BackupPutAdmission {
            publication,
            admission: ProviderAdmission {
                start_log: started.started_at,
                admitted_log: id,
                provider: preview.provider,
                claim_id,
            },
            expires_at: preview.expires_at,
            provider_logical_id: preview.provider_logical_id,
            provider_process_incarnation: preview.provider_process_incarnation,
        })
    }
}

fn require_put_admitted(
    response: meta_protocol::command::TypedResponse,
    index: u64,
    expected_sequence: u64,
) -> Result<(), ReadFailure> {
    use meta_protocol::command::TypedResponse;
    match response {
        TypedResponse::ArchiveControl {
            applied_revision,
            sequence,
            outcome,
        } if applied_revision == index && sequence == expected_sequence => match outcome {
            ArchiveControlOutcome::Updated { .. } => Ok(()),
            ArchiveControlOutcome::NotAdmitted(_) => Err(ReadFailure::PermissionDenied),
            _ => Err(ReadFailure::Unavailable),
        },
        // An inconsistent response cannot prove the original write was refused.
        _ => Err(ReadFailure::Unavailable),
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    #[test]
    fn backup_put_requires_an_exact_committed_update() {
        let check = |applied_revision, sequence| {
            require_put_admitted(
                meta_protocol::command::TypedResponse::ArchiveControl {
                    applied_revision,
                    sequence,
                    outcome: ArchiveControlOutcome::Updated {
                        state_sha256: [1; 32],
                    },
                },
                7,
                11,
            )
        };
        assert_eq!(check(7, 11), Ok(()));
        assert_eq!(check(6, 11), Err(ReadFailure::Unavailable));
        assert_eq!(check(7, 12), Err(ReadFailure::Unavailable));
    }
}
