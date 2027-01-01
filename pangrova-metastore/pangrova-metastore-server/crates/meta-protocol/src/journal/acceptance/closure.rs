//! A closed initial reservation retains the original transfer and the selected
//! successor lease. It never owns an accepted SQL event or a new object.
use super::*;
use crate::execution::owner::LeadershipTerm;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduledQualityClosure {
    pub operation_id: Vec<u8>,
    pub intent_sha256: Hash,
    pub original_epoch: i64,
    pub maintenance_revision: u64,
    pub maintenance: LeadershipTerm,
    pub anchor_expiry: InstantValue,
    pub observed_at: InstantValue,
    pub applied: PersistedLogId,
}

impl ScheduledQualityClosure {
    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        verified: PersistedLogId,
        revision: u64,
    ) -> Result<(), CodecError> {
        crate::command::opaque(&self.operation_id)?;
        nonzero(&self.intent_sha256)?;
        self.anchor_expiry.validate_micros()?;
        self.observed_at.validate_micros()?;
        if self.applied.index != revision
            || verified.index >= revision
            || !verified.at_or_before(self.applied)
            || self.maintenance_revision >= revision
            || self.original_epoch <= 0
            || self.original_epoch >= self.maintenance.epoch
            || self.observed_at < self.anchor_expiry
            || self.maintenance.purpose
                != crate::execution::owner::LeadershipPurpose::MaintenanceControl
            || self.maintenance.released
            || self.observed_at < self.maintenance.acquired_at
            || self.observed_at >= self.maintenance.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        p.extend(self.original_epoch.to_be_bytes());
        framed(p, &self.maintenance.encode(self.maintenance_revision)?)?;
        self.anchor_expiry.append(p);
        self.observed_at.append(p);
        self.applied.append_payload(p);
        Ok(())
    }

    pub(super) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let operation_id = read_frame(c, 128)?;
        let intent_sha256 = hash(c)?;
        let original_epoch = c.u64()? as i64;
        let (maintenance_revision, term) = LeadershipTerm::decode_slot(
            &read_frame(c, LeadershipTerm::maximum_bytes()?)?,
            crate::execution::owner::LeadershipPurpose::MaintenanceControl,
        )?;
        Ok(Self {
            operation_id,
            intent_sha256,
            original_epoch,
            maintenance_revision,
            maintenance: term.ok_or(CodecError::Inconsistent)?,
            anchor_expiry: InstantValue::read(c)?,
            observed_at: InstantValue::read(c)?,
            applied: PersistedLogId::read_payload(c)?,
        })
    }
}

impl QueryJournalRecord {
    /// Receipt identity for finalizing a previously committed CDC execution.
    /// No stored terminal bytes are re-encoded or replaced by recovery.
    pub fn verified_cdc_identity(
        &self,
        admission: &OriginalQueryAdmission,
        max: u64,
    ) -> Result<crate::execution::owner::ClosedScheduledQuality, CodecError> {
        self.require_original_admission(admission)?;
        let Self::Accepted {
            value,
            terminal_proof: Some(t),
            terminal_transfer: None,
            write_commit,
            custody,
            ..
        } = self
        else {
            return Err(CodecError::Inconsistent);
        };
        let draft = value.terminal_draft()?;
        // A committed pre-dispatch refusal cannot carry a write or a reserved
        // object. The execution owner additionally checks for any issued window.
        let eligible = match draft.state {
            TerminalQueryState::Finished => write_commit.is_some(),
            TerminalQueryState::Failed => write_commit.is_none() && custody.frames().is_empty(),
            TerminalQueryState::Cancelled => false,
        };
        if !matches!(admission.origin, QueryOrigin::ScheduledCdc(_))
            || draft.owner != value.original_owner
            || !eligible
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(crate::execution::owner::ClosedScheduledQuality {
            execution_id: draft.owner.execution_id.clone(),
            event_id: draft.event_id,
            draft_sha256: draft.commitment(max)?,
            verified_revision: t.cuts.verified_cut().ok_or(CodecError::Inconsistent)?.index,
        })
    }

    /// Complete only the terminal already verified by the original CDC publisher.
    /// The successor cannot change the event, admit work, or mint an object receipt.
    pub fn recover_verified_cdc(
        &self,
        policy: &QueryJournalProviderPolicy,
        admission: &OriginalQueryAdmission,
        receipt: &VerifiedWriteCommit,
        proof: &ScheduledQualityClosure,
    ) -> Result<Self, CodecError> {
        let Self::Accepted {
            value,
            write_commit: Some(link),
            terminal_transfer: Some(t),
            terminal_proof: None,
            ..
        } = self
        else {
            return Err(CodecError::Inconsistent);
        };
        let QueryOrigin::ScheduledCdc(run) = admission.origin else {
            return Err(CodecError::Kind);
        };
        self.require_original_admission(admission)?;
        let verified = t
            .transfer
            .cuts
            .verified_cut()
            .ok_or(CodecError::Inconsistent)?;
        proof.append(&mut Vec::new(), verified, proof.applied.index)?;
        if run.term != proof.original_epoch
            || value.terminal.is_some()
            || value.assignment_statement_sha256.is_some()
            || receipt.operation_id != link.operation()
            || receipt.intent_sha256 != link.digest()?
            || receipt.committed_at != link.committed_at
            || receipt.acceptance_sha256 != value.accepted.acceptance_sha256
            || link.committed_at.index >= t.transfer.reserved_at.index
            || !link.committed_at.at_or_before(t.transfer.reserved_at)
            || t.draft.owner != value.original_owner
            || t.draft.state != TerminalQueryState::Finished
            || t.draft.timestamp_ms < value.accepted.timestamp_ms
            || t.draft.timestamp_ms > event_millis(proof.anchor_expiry)?
            || t.draft.event_id == value.accepted.event_id
        {
            return Err(CodecError::Inconsistent);
        }
        self.publish_verified_terminal(policy, proof.applied)
    }
}
