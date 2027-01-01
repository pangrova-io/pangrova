// SPDX-License-Identifier: Apache-2.0
//! Ordered physical custody for one redo and one exact proposal. Both pass
//! through the existing single-use START, ACK and VERIFY state machine.
use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryWriteDraft {
    pub owner: DdlExecutionOwner,
    pub event_id: [u8; 16],
    pub acceptance_sha256: Hash,
    pub commit_fingerprint: Hash,
    pub source_intent_sha256: Option<Hash>,
    pub target: ImmutableObjectTarget,
}

impl QueryWriteDraft {
    pub(crate) fn append(&self, p: &mut Vec<u8>, max: u64) -> Result<(), CodecError> {
        self.owner.append(p)?;
        if self.event_id == [0; 16] {
            return Err(CodecError::Bounds);
        }
        p.extend(self.event_id);
        nonzero(&self.acceptance_sha256)?;
        nonzero(&self.commit_fingerprint)?;
        p.extend(self.acceptance_sha256);
        p.extend(self.commit_fingerprint);
        p.push(u8::from(self.source_intent_sha256.is_some()));
        if let Some(digest) = self.source_intent_sha256 {
            nonzero(&digest)?;
            p.extend(digest);
        }
        self.target.append(p, max)
    }

    pub(crate) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        let draft = Self {
            owner: DdlExecutionOwner::read(r)?,
            event_id: event_id(r)?,
            acceptance_sha256: hash(r)?,
            commit_fingerprint: hash(r)?,
            source_intent_sha256: if flag(r)? { Some(hash(r)?) } else { None },
            target: ImmutableObjectTarget::read(r, max)?,
        };
        draft.append(&mut Vec::new(), max)?;
        Ok(draft)
    }

    pub fn commitment(&self, max: u64) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-QUERY-JOURNAL-WRITE-DRAFT-V17\0".to_vec();
        self.append(&mut p, max)?;
        Ok(Sha256::digest(&p).into())
    }

    pub(super) fn require_current(
        &self,
        accepted: &QueryJournalAcceptance,
        policy: &QueryJournalProviderPolicy,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        self.require_parent(accepted)?;
        current.require(&self.owner, route, clock)?;
        policy.require_target(&self.owner.execution_id, self.event_id, &self.target)
    }

    fn require_parent(&self, accepted: &QueryJournalAcceptance) -> Result<(), CodecError> {
        if accepted.original_owner != self.owner
            || accepted.assignment_statement_sha256.is_some()
            || accepted.accepted.acceptance_sha256 != self.acceptance_sha256
            || accepted.accepted.event_id == self.event_id
            || accepted
                .terminal
                .as_ref()
                .is_some_and(|t| t.event_id == self.event_id)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteFrame {
    pub draft: QueryWriteDraft,
    pub transfer: JournalTransfer,
    pub committed_at: Option<PersistedLogId>,
}
impl WriteFrame {
    fn canonical_reference(&self, max: u64) -> Result<Vec<u8>, CodecError> {
        let (reference, _) = self.committed()?.ok_or(CodecError::Inconsistent)?;
        let mut bytes = Vec::new();
        reference.append(&mut bytes, max)?;
        Ok(bytes)
    }

    pub fn committed(
        &self,
    ) -> Result<Option<(ImmutableObjectRef, CommittedJournalTransfer)>, CodecError> {
        self.committed_at
            .map(|cut| Ok((self.transfer.verified()?, self.transfer.committed(cut)?)))
            .transpose()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WriteReferences {
    pub redo_event_id: [u8; 16],
    pub canonical_redo_ref: Vec<u8>,
    pub proposal_event_id: [u8; 16],
    pub canonical_proposal_ref: Vec<u8>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WriteCustody(Vec<WriteFrame>);

impl WriteCustody {
    pub fn frames(&self) -> &[WriteFrame] {
        &self.0
    }
    pub(super) fn current(&self) -> Option<&WriteFrame> {
        self.0.last().filter(|s| s.committed_at.is_none())
    }
    pub(super) fn require_at(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        for step in &self.0 {
            step.transfer
                .cuts
                .require_reservation(step.transfer.reserved_at, applied)?;
            if let Some((_, proof)) = step.committed()? {
                proof.require_at(applied)?;
            }
        }
        Ok(())
    }

    pub(super) fn append(
        &self,
        p: &mut Vec<u8>,
        max: u64,
        value: &QueryJournalAcceptance,
        mut prior: PersistedLogId,
        revision: u64,
        link: Option<&JournalWriteCommit>,
    ) -> Result<(), CodecError> {
        if self.0.is_empty() || self.0.len() > 2 {
            return Err(CodecError::Bounds);
        }
        p.push(self.0.len() as u8);
        let redo = &self.0[0].draft;
        for (ordinal, step) in self.0.iter().enumerate() {
            let draft = &step.draft;
            draft.require_parent(value)?;
            let start = step.transfer.reserved_at;
            if draft.source_intent_sha256.is_some() != (ordinal == 1)
                || draft.commit_fingerprint != redo.commit_fingerprint
                || (ordinal == 1 && draft.event_id == redo.event_id)
                || prior.index >= start.index
                || !prior.at_or_before(start)
            {
                return Err(CodecError::Inconsistent);
            }
            draft.append(p, max)?;
            step.transfer.append(p, &draft.target, max)?;
            p.push(u8::from(step.committed_at.is_some()));
            let end = match step.committed_at {
                Some(cut) => {
                    step.transfer.committed(cut)?;
                    cut.append_payload(p);
                    prior = cut;
                    step.transfer.latest_cut().index
                }
                None if ordinal + 1 == self.0.len() && link.is_none() => revision,
                None => return Err(CodecError::Inconsistent),
            };
            step.transfer.require_original(
                &draft.owner.execution_id,
                draft.event_id,
                draft.commitment(max)?,
                false,
                &draft.target,
                max,
                end,
            )?;
        }
        if prior.index > revision {
            return Err(CodecError::Inconsistent);
        }
        if let Some(link) = link {
            if self.0.len() != 2
                || prior.index >= link.committed_at.index
                || !prior.at_or_before(link.committed_at)
                || self.0[1].draft.source_intent_sha256 != Some(link.digest()?)
                || redo.commit_fingerprint != link.fingerprint()?
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>, max: u64) -> Result<Self, CodecError> {
        let count = r.u8()?;
        if !(1..=2).contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut steps = Vec::new();
        for _ in 0..count {
            let draft = QueryWriteDraft::read(r, max)?;
            let transfer = JournalTransfer::read(r, &draft.target, max)?;
            let committed_at = if flag(r)? {
                Some(PersistedLogId::read_payload(r)?)
            } else {
                None
            };
            steps.push(WriteFrame {
                draft,
                transfer,
                committed_at,
            });
        }
        Ok(Self(steps))
    }
}

impl QueryJournalRecord {
    pub(super) fn pending_write(&self) -> Option<&WriteFrame> {
        match self {
            Self::Accepted { custody, .. } => custody.current(),
            _ => None,
        }
    }

    /// Readable only after the publication and both transfers have committed.
    pub fn write_references(&self, max: u64) -> Result<Option<WriteReferences>, CodecError> {
        let Self::Accepted {
            write_commit: Some(_),
            custody,
            ..
        } = self
        else {
            return Ok(None);
        };
        let [redo, proposal] = custody.frames() else {
            return Err(CodecError::Inconsistent);
        };
        Ok(Some(WriteReferences {
            redo_event_id: redo.draft.event_id,
            canonical_redo_ref: redo.canonical_reference(max)?,
            proposal_event_id: proposal.draft.event_id,
            canonical_proposal_ref: proposal.canonical_reference(max)?,
        }))
    }

    pub fn reserve_write(
        &self,
        draft: QueryWriteDraft,
        policy: &QueryJournalProviderPolicy,
        current: &CurrentDdlOwner<'_>,
        route: &MetaScopeRoute,
        clock: InstantValue,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let mut next = self.clone();
        let Self::Accepted {
            value,
            write_commit: None,
            terminal_transfer: None,
            terminal_proof: None,
            custody,
            ..
        } = &mut next
        else {
            return Err(CodecError::Inconsistent);
        };
        draft.require_current(value, policy, current, route, clock)?;
        custody.0.push(WriteFrame {
            draft,
            transfer: JournalTransfer::reserved(applied),
            committed_at: None,
        });
        // Reserve the repeated target and version plus both actors, phase
        // cuts, digest and deadline before allowing any immutable upload.
        let reserved = next.encode(applied.index, policy.maximum_event_bytes)?;
        let phase_bound = 2 * crate::object::MAX_OBJECT_TEXT_BYTES + 512;
        if reserved.len() + phase_bound > MAX_ACCEPTANCE_RECORD_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(next)
    }

    pub(super) fn change_write(
        &self,
        change: impl FnOnce(&mut WriteFrame) -> Result<(), CodecError>,
    ) -> Result<Self, CodecError> {
        let mut next = self.clone();
        let Self::Accepted { custody, .. } = &mut next else {
            return Err(CodecError::Inconsistent);
        };
        let step = custody
            .0
            .last_mut()
            .filter(|s| s.committed_at.is_none())
            .ok_or(CodecError::Inconsistent)?;
        change(step)?;
        Ok(next)
    }
}
