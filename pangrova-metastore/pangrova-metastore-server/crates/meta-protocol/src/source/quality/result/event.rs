// SPDX-License-Identifier: Apache-2.0
//! A single hot event holds the protected original through every uncertain phase.
//! Retention cannot evict it merely because the owner or a transfer deadline expired.
use super::*;
use crate::{
    object::transfer::OriginalTransferCuts,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        input::FrameTransferPhase,
        publication::{SourceAuthorityCommand, SourceIntent},
        quality::QualityCell,
    },
    storage::PersistedLogId,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityEvent {
    pub event_sha256: Hash,
    pub request: QualityResultRequest,
    pub draft: QualityResultDraft,
    pub reserved_at: PersistedLogId,
    pub phase: FrameTransferPhase,
    pub cuts: OriginalTransferCuts,
    pub start_deadline: Option<InstantValue>,
    pub committed: Option<(PersistedLogId, InstantValue)>,
}

impl QualityEvent {
    pub fn reserve(
        intent: &QualityResultIntent,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if intent.action != QualityResultAction::Reserve {
            return Err(CodecError::Inconsistent);
        }
        let event = Self {
            event_sha256: intent.request.event_sha256()?,
            request: intent.request.clone(),
            draft: intent.draft.clone(),
            reserved_at: applied,
            phase: FrameTransferPhase::Reserved,
            cuts: OriginalTransferCuts::reserved(),
            start_deadline: None,
            committed: None,
        };
        let mut bytes = vec![0];
        event.append(&mut bytes, applied.index)?;
        // START hash/deadline, three transfer cuts, exact version, commit cut/time.
        let growth = 32
            + 12
            + 3 * 24
            + crate::object::native_object_ref_max_bytes(event.draft.target.object_key.len())?
            + 24
            + 12;
        if bytes.len() + growth > super::super::cell::MAX_CELL {
            return Err(CodecError::Bounds);
        }
        Ok(event)
    }
    pub fn index(&self) -> QualityCell {
        QualityCell::Execution {
            execution_id: self.request.owner.execution_id.clone(),
            event_sha256: self.event_sha256,
        }
    }
    pub fn intent(&self, action: QualityResultAction) -> QualityResultIntent {
        QualityResultIntent {
            request: self.request.clone(),
            draft: self.draft.clone(),
            action,
        }
    }
    pub fn matches(&self, intent: &QualityResultIntent) -> bool {
        self.request == intent.request && self.draft == intent.draft
    }
    fn start_sha256(&self, deadline: InstantValue) -> Result<Hash, CodecError> {
        let intent = self.intent(QualityResultAction::Start);
        SourceAuthorityCommand::intent_digest(
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            &intent.operation_id()?,
            deadline,
            &SourceIntent::QualityResult(Box::new(intent)),
        )
    }

    pub fn advance(
        &self,
        intent: &QualityResultIntent,
        operation_sha256: Hash,
        deadline: InstantValue,
        now: InstantValue,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        if !self.matches(intent)
            || self.committed.is_some()
            || self.current().index >= applied.index
            || !self.current().at_or_before(applied)
            || now >= deadline
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.clone();
        if let QualityResultAction::Commit(proof) = &intent.action {
            if !matches!(&self.phase,FrameTransferPhase::Verified{start_sha256,revision} if *start_sha256==proof.start_sha256 && revision==&proof.revision)
            {
                return Err(CodecError::Inconsistent);
            }
            next.committed = Some((applied, now));
        } else {
            (next.phase, next.cuts) = self.phase.advance_original(
                self.cuts,
                &intent.action,
                operation_sha256,
                applied,
                &self.draft.target,
                MAX_QUALITY_RESULT_BYTES,
            )?;
            if intent.action == QualityResultAction::Start {
                next.start_deadline = Some(deadline);
            }
        }
        next.append(&mut Vec::new(), applied.index)?;
        Ok(next)
    }

    /// Only the exact verified version retained by a committed event is readable.
    pub fn committed_reference(&self) -> Result<Vec<u8>, CodecError> {
        let (Some(_), FrameTransferPhase::Verified { revision, .. }) =
            (&self.committed, &self.phase)
        else {
            return Err(CodecError::Inconsistent);
        };
        let mut bytes = Vec::new();
        revision.append(&mut bytes, MAX_QUALITY_RESULT_BYTES)?;
        Ok(bytes)
    }
    pub fn current(&self) -> PersistedLogId {
        self.committed
            .map(|(cut, _)| cut)
            .or(self.cuts.verified_cut())
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved_at)
    }
    pub fn require_at(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        if !self.current().at_or_before(applied) {
            return Err(CodecError::Inconsistent);
        }
        self.cuts
            .require_reservation(self.reserved_at, self.current())
    }
    pub(in crate::source::quality) fn append(
        &self,
        p: &mut Vec<u8>,
        revision: u64,
    ) -> Result<(), CodecError> {
        let initial = self.reserved_at.index;
        if self.request.event_sha256()? != self.event_sha256
            || self.request.rule_revision >= initial
            || self
                .request
                .scheduled_issuer
                .is_some_and(|(_, r)| r >= initial)
            || self.draft.provider_enrollment_revision >= initial
            || self.request.owner.coordinator_enrollment_revision >= initial
            || self.current().index != revision
        {
            return Err(CodecError::Inconsistent);
        }
        self.require_at(self.current())?;
        p.extend(self.event_sha256);
        self.request.append(p)?;
        self.draft.append(p, &self.request)?;
        self.reserved_at.append_payload(p);
        self.phase
            .append(p, &self.draft.target, MAX_QUALITY_RESULT_BYTES)?;
        self.cuts.append(self.phase.chronology(), p)?;
        match (&self.phase, self.start_deadline) {
            (FrameTransferPhase::Reserved, None) => (),
            (
                FrameTransferPhase::Started { start_sha256 }
                | FrameTransferPhase::Acknowledged { start_sha256, .. }
                | FrameTransferPhase::Verified { start_sha256, .. },
                Some(deadline),
            ) if *start_sha256 == self.start_sha256(deadline)? => deadline.append(p),
            _ => return Err(CodecError::Inconsistent),
        }
        p.push(u8::from(self.committed.is_some()));
        if let Some((at, now)) = self.committed {
            if self
                .cuts
                .verified_cut()
                .is_none_or(|cut| cut.index >= at.index)
            {
                return Err(CodecError::Inconsistent);
            }
            now.validate_micros()?;
            at.append_payload(p);
            now.append(p);
        }
        Ok(())
    }
    pub(in crate::source::quality) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let event_sha256 = hash(r)?;
        let request = QualityResultRequest::read(r)?;
        let draft = QualityResultDraft::read(r)?;
        let reserved_at = PersistedLogId::read_payload(r)?;
        let phase = FrameTransferPhase::read(r, MAX_QUALITY_RESULT_BYTES)?;
        let cuts = OriginalTransferCuts::read(phase.chronology(), r)?;
        let start_deadline = cuts
            .start_cut()
            .map(|_| InstantValue::read(r))
            .transpose()?;
        let committed = match r.u8()? {
            0 => None,
            1 => Some((PersistedLogId::read_payload(r)?, InstantValue::read(r)?)),
            _ => return Err(CodecError::NonCanonical),
        };
        Ok(Self {
            event_sha256,
            request,
            draft,
            reserved_at,
            phase,
            cuts,
            start_deadline,
            committed,
        })
    }
}
