// SPDX-License-Identifier: Apache-2.0
//! One pending transfer holds the selected original, exact provider and actual committed
//! cuts. The commit consumes it in the same atomic batch as the immutable version/index.
use super::*;
use crate::source::input::FrameTransferPhase;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SemanticTransfer {
    pub request: SemanticRequest,
    pub draft: SemanticDraft,
    pub reserved_at: PersistedLogId,
    pub cuts: OriginalTransferCuts,
    pub phase: FrameTransferPhase,
}

fn chronology(phase: &FrameTransferPhase) -> OriginalTransferPhase {
    match phase {
        FrameTransferPhase::Reserved => OriginalTransferPhase::Reserved,
        FrameTransferPhase::Started { .. } => OriginalTransferPhase::Started,
        FrameTransferPhase::Acknowledged { .. } => OriginalTransferPhase::Acknowledged,
        FrameTransferPhase::Verified { .. } => OriginalTransferPhase::Verified,
    }
}

impl SemanticTransfer {
    pub fn reserve(
        request: &SemanticRequest,
        draft: &SemanticDraft,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let value = Self {
            request: request.clone(),
            draft: draft.clone(),
            reserved_at: applied,
            cuts: OriginalTransferCuts::reserved(),
            phase: FrameTransferPhase::Reserved,
        };
        let mut p = vec![TRANSFER];
        value.append(&mut p, applied.index)?;
        // Leave room for the real provider's longest allowed immutable version and
        // reference, plus the start digest and three actual committed log cuts.
        let growth = 32
            + 3 * 24
            + 1
            + 32
            + 2
            + draft.target.object_key.len()
            + 2
            + crate::object::MAX_OBJECT_TEXT_BYTES
            + 8
            + 32;
        if p.len() + growth > MAX_CELL {
            return Err(CodecError::Bounds);
        }
        Ok(value)
    }
    pub fn matches(&self, request: &SemanticRequest, draft: &SemanticDraft) -> bool {
        self.request == *request && self.draft == *draft
    }
    pub fn require_at(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        self.cuts.require_reservation(self.reserved_at, applied)
    }
    pub fn advance(
        &mut self,
        action: &SemanticAction,
        operation_sha256: Hash,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        let (phase, cuts) = match action {
            SemanticAction::Start => (
                self.phase.start(operation_sha256)?,
                self.cuts.started(applied)?,
            ),
            SemanticAction::Ack(proof) => {
                self.draft
                    .target
                    .require_matches(&proof.revision, MAX_DEFINITION_BYTES)?;
                (
                    self.phase.ack(proof.start_sha256, proof.revision.clone())?,
                    self.cuts.acknowledged(applied)?,
                )
            }
            SemanticAction::Verify(proof) => (
                self.phase.verify(proof.start_sha256, &proof.revision)?,
                self.cuts.verified(applied)?,
            ),
            _ => return Err(CodecError::Inconsistent),
        };
        cuts.require_reservation(self.reserved_at, applied)?;
        self.phase = phase;
        self.cuts = cuts;
        Ok(())
    }
    pub fn commit(
        self,
        proof: &SemanticProof,
        now: InstantValue,
        applied: PersistedLogId,
    ) -> Result<SemanticVersion, CodecError> {
        let FrameTransferPhase::Verified {
            start_sha256,
            revision,
        } = self.phase
        else {
            return Err(CodecError::Inconsistent);
        };
        if start_sha256 != proof.start_sha256 || revision != proof.revision {
            return Err(CodecError::Inconsistent);
        }
        self.draft
            .target
            .require_matches(&revision, MAX_DEFINITION_BYTES)?;
        let value = SemanticVersion {
            owner: self.request.subject(),
            id: self.request.id,
            version: self.request.version,
            definition: revision,
            created_at: now,
            definition_sha256: self.draft.target.content_sha256,
            sources: self.draft.sources,
            validation: SemanticValidation::Validated,
            reserved_at: self.reserved_at,
            transfer: self.cuts,
        };
        value.require_at(applied)?;
        Ok(value)
    }
    pub(super) fn append(&self, p: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        self.request.append(p)?;
        self.draft.append(p, &self.request)?;
        self.phase
            .append(p, &self.draft.target, MAX_DEFINITION_BYTES)?;
        self.reserved_at.append_payload(p);
        self.cuts.append(chronology(&self.phase), p)?;
        let current = self
            .cuts
            .verified_cut()
            .or(self.cuts.ack_cut())
            .or(self.cuts.start_cut())
            .unwrap_or(self.reserved_at);
        if current.index != revision {
            return Err(CodecError::Inconsistent);
        }
        self.require_at(current)
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let request = SemanticRequest::read(r)?;
        let draft = SemanticDraft::read(r)?;
        let phase = FrameTransferPhase::read(r, MAX_DEFINITION_BYTES)?;
        let reserved_at = PersistedLogId::read_payload(r)?;
        let cuts = OriginalTransferCuts::read(chronology(&phase), r)?;
        Ok(Self {
            request,
            draft,
            phase,
            reserved_at,
            cuts,
        })
    }
}
