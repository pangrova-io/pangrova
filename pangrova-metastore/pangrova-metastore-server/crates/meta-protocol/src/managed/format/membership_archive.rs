//! Custody of the private original PIM1 stream, not a table member and not a second pointer.
//! An unchanged original checkpoint remains the denominator for SDK data/metadata slots.
use super::*;
use crate::managed::slots::{
    NativeSlot, NativeSlotCheckpoint, NativeSlotId, NativeSlotKind, NativeSlotPlan,
};
use crate::object::ImmutableObjectTarget;
use crate::storage::PersistedLogId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IcebergMembershipArchive {
    pub write: ManagedFormatWrite,
    pub checkpoint: NativeSlotCheckpoint,
    pub slot: NativeSlot,
    pub proposal: Option<IcebergWriterVote>,
}

impl IcebergMembershipArchive {
    /// Called only with the original journal and the sequence freshly issued by its source domain.
    /// Never allocates a caller-selected slot or counts the private stream as an SDK member.
    pub fn reserve(
        journal: &ManagedFormatJournal,
        original_checkpoint_sha256: Hash,
        issued_sequence: u64,
        target: ImmutableObjectTarget,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let ManagedFormatJournalPhase::Staging {
            window, fold: None, ..
        } = &journal.phase
        else {
            return Err(CodecError::Inconsistent);
        };
        let checkpoint = &window.checkpoint;
        if checkpoint.commitment(&journal.write)? != original_checkpoint_sha256
            || !window.active.is_empty()
            || checkpoint.original_verified_count == 0
        {
            return Err(CodecError::Inconsistent);
        }
        let slot = NativeSlot::reserve(
            &journal.write,
            NativeSlotPlan {
                reservation: NativeSlotId::from_sequence(issued_sequence)?,
                ordinal: issued_sequence,
                write_sha256: journal.write.commitment()?,
                kind: NativeSlotKind::IcebergMembershipArchive,
                target,
            },
            at,
        )?;
        let state = Self {
            proposal: None,
            write: journal.write.clone(),
            checkpoint: checkpoint.clone(),
            slot,
        };
        state.require_journal(journal)?;
        Ok(state)
    }

    pub fn advance(
        &self,
        journal: &ManagedFormatJournal,
        slot: NativeSlot,
    ) -> Result<Self, CodecError> {
        self.require_journal(journal)?;
        self.slot.require_transition(&slot, &self.write)?;
        let next = Self {
            slot,
            ..self.clone()
        };
        next.require_journal(journal)?;
        Ok(next)
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>, revision: u64) -> Result<(), CodecError> {
        let sequence = self
            .slot
            .plan
            .reservation
            .sequence()?
            .ok_or(CodecError::Inconsistent)?;
        let sealed = self
            .checkpoint
            .completed_at
            .ok_or(CodecError::Inconsistent)?;
        if self.write.format != ManagedFormat::Iceberg
            || self.slot.plan.kind != NativeSlotKind::IcebergMembershipArchive
            || self.checkpoint.original_verified_count == 0
            || sequence <= self.checkpoint.issued_highwater
            || self.slot.plan.ordinal != sequence
            || !sealed.at_or_before(self.slot.reserved_at)
            || sealed.index >= self.slot.reserved_at.index
            || self.current_applied().index != revision
        {
            return Err(CodecError::Inconsistent);
        }
        self.write.append(out)?;
        self.checkpoint.append(out, &self.write)?;
        self.slot.append(out, &self.write)?;
        if let Some(v) = &self.proposal {
            v.append(out, self)?;
        }
        Ok(())
    }

    pub(crate) fn read(input: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let write = ManagedFormatWrite::read(input)?;
        let checkpoint = NativeSlotCheckpoint::read(input, &write)?;
        let slot = NativeSlot::read(input, &write)?;
        let proposal = if input.rest.is_empty() {
            None
        } else {
            Some(IcebergWriterVote::read(input)?)
        };
        let state = Self {
            proposal,
            write,
            checkpoint,
            slot,
        };
        state.append(&mut Vec::new(), state.current_applied().index)?;
        Ok(state)
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        crate::source::publication::iceberg_membership_archive_key(generation, &self.write)
    }

    /// Recovery checks the one original journal, not an execution inferred from a filename.
    pub fn require_journal(&self, journal: &ManagedFormatJournal) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), self.current_applied().index)?;
        if journal.write != self.write {
            return Err(CodecError::Inconsistent);
        }
        match &journal.phase {
            ManagedFormatJournalPhase::Staging {
                window,
                fold: None,
                changed_at,
            } if window.active.is_empty()
                && window.checkpoint == self.checkpoint
                && changed_at.at_or_before(self.slot.reserved_at) =>
            {
                Ok(())
            }
            ManagedFormatJournalPhase::Prepared(preparation)
            | ManagedFormatJournalPhase::Accepted { preparation, .. } => {
                self.require_preparation(preparation)
            }
            _ => Err(CodecError::Inconsistent),
        }
    }

    /// The digest alone is not proof that an archive was uploaded. Require the actual provider
    /// receipt and independent observation, before the SDK preparation's own applied index.
    pub fn require_preparation(
        &self,
        preparation: &NativeFormatPreparation,
    ) -> Result<(), CodecError> {
        let verified = self.slot.require_verified(&self.write)?;
        let NativePreparedCandidate::Iceberg { accepted, next, .. } = &preparation.candidate else {
            return Err(CodecError::Kind);
        };
        let vote = self.proposal.as_ref().ok_or(CodecError::Inconsistent)?;
        let original = vote.commitment(self)?;
        let mut observable = original.to_vec();
        verified.observer.append(&mut observable)?;
        vote.candidate.append(&mut observable)?;
        if vote.at.index >= preparation.prepared_at.index
            || !vote.at.at_or_before(preparation.prepared_at)
            || preparation.producer != verified.ack.admission.start.actor
            || preparation.observer != verified.observer
            || preparation.original_sdk_preparation_sha256 != original
            || preparation.independent_observation_sha256
                != digest(
                    b"PANGROVA-META-ICEBERG-ORIGINAL-SDK-OBSERVER-V17\0",
                    &observable,
                )
            || next.content_sha256 != vote.candidate.metadata
            || accepted.snapshot_id != vote.candidate.snapshot
            || accepted.sequence_number != vote.candidate.sequence
            || accepted.membership.root.member_count != vote.candidate.members
            || accepted.membership.root.semantic_root_sha256 != vote.candidate.membership
            || accepted.membership.original_sdk_closure_sha256 != vote.candidate.closure
        {
            return Err(CodecError::Inconsistent);
        }
        if preparation.verified_slots != self.checkpoint
            || preparation.original_write_sha256 != self.write.commitment()?
            || !verified.at.at_or_before(preparation.prepared_at)
            || verified.at.index >= preparation.prepared_at.index
            || verified.ack.original != accepted.membership.root.object
            || accepted.membership.proof_namespace != self.write.proof_namespace
            || accepted.membership.original_verified_slots_sha256
                != self.checkpoint.commitment(&self.write)?
            || accepted.membership.root.accepted_source_sha256 != self.write.fingerprint
        {
            return Err(CodecError::Inconsistent);
        }
        preparation.commitment(&self.write)?;
        Ok(())
    }

    /// Freeze enough authoritative budget BEFORE an actual non-idempotent PUT.
    pub fn remaining_bytes(&self) -> Result<u64, CodecError> {
        if matches!(
            self.slot.phase,
            crate::managed::slots::NativeSlotPhase::Verified(_)
        ) {
            return Ok(if self.proposal.is_none() {
                IcebergWriterVote::BYTES
            } else {
                0
            });
        }
        let mut b = Vec::new();
        self.slot.append(&mut b, &self.write)?;
        crate::managed::slots::NativeSlotWindow::slot_reserved_bytes(&self.slot.plan)?
            .checked_add(IcebergWriterVote::BYTES)
            .ok_or(CodecError::Bounds)?
            .checked_sub(b.len() as u64)
            .ok_or(CodecError::Bounds)
    }
    pub fn select_effect(
        &self,
        j: &ManagedFormatJournal,
        e: &crate::managed::slots::effects::NativeSlotEffectIntent,
        actor: &crate::managed::slots::NativeSlotActor,
        now: crate::command::InstantValue,
    ) -> Result<(), CodecError> {
        self.require_journal(j)?;
        e.require_selected_preimage(
            &j.write,
            j.commitment()?,
            &self.slot,
            &crate::managed::slots::effects::SelectedSlotCustody::IcebergMembershipArchive(
                self.checkpoint.commitment(&j.write)?,
            ),
            actor,
            now,
        )
    }
    pub fn apply_control(
        &self,
        j: &ManagedFormatJournal,
        c: &super::NativeSlotControl,
        now: crate::command::InstantValue,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        use crate::managed::slots::{effects::SelectedSlotCustody, NativeSlotPhase};
        self.require_journal(j)?;
        let (address, preimage) = match &c.step {
            super::NativeControlStep::Start {
                address,
                expected_slot,
                ..
            }
            | super::NativeControlStep::Verify {
                address,
                expected_slot,
                ..
            } => (address, expected_slot),
            _ => return Err(CodecError::Kind),
        };
        address.require_slot(
            &j.write,
            &self.slot,
            &SelectedSlotCustody::IcebergMembershipArchive(self.checkpoint.commitment(&j.write)?),
        )?;
        if self.slot.commitment(&j.write)? != *preimage {
            return Err(CodecError::Inconsistent);
        }
        let next = match &c.step {
            super::NativeControlStep::Start { deadline, .. } => {
                self.slot
                    .start(&j.write, c.actor.clone(), at, now, *deadline)?
            }
            super::NativeControlStep::Verify {
                original,
                read_sha256,
                ..
            } => {
                let NativeSlotPhase::Acknowledged(a) = &self.slot.phase else {
                    return Err(CodecError::Inconsistent);
                };
                self.slot
                    .verify(&j.write, a, original, c.actor.clone(), *read_sha256, at)?
            }
            _ => return Err(CodecError::Kind),
        };
        self.advance(j, next)
    }
    pub fn apply_effect(
        &self,
        j: &ManagedFormatJournal,
        e: &crate::managed::slots::effects::NativeSlotEffectIntent,
        actor: &crate::managed::slots::NativeSlotActor,
        now: crate::command::InstantValue,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.select_effect(j, e, actor, now)?;
        self.advance(
            j,
            e.plan_selected(
                &j.write,
                j.commitment()?,
                &self.slot,
                &crate::managed::slots::effects::SelectedSlotCustody::IcebergMembershipArchive(
                    self.checkpoint.commitment(&j.write)?,
                ),
                actor,
                now,
                at,
            )?,
        )
    }
    pub fn current_applied(&self) -> PersistedLogId {
        self.proposal
            .as_ref()
            .map_or_else(|| self.slot.current_applied(), |v| v.at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed::slots::{
        tests::{verified_checkpoint_fixture, write},
        NativeSlotWindow,
    };
    use crate::source::publication::SourceCell;

    #[test]
    fn exact_archive_has_separate_custody_and_keeps_the_original_checkpoint_count() {
        let mut write = write();
        write.format = ManagedFormat::Iceberg;
        let checkpoint = verified_checkpoint_fixture(&write);
        let sealed = checkpoint.completed_at.unwrap();
        let mut window = NativeSlotWindow::new(1, 4096).unwrap();
        window.checkpoint = checkpoint.clone();
        let journal = ManagedFormatJournal {
            window_witness: None,
            write: write.clone(),
            created: PersistedLogId {
                term: 1,
                index: 1,
                node_id: 1,
            },
            phase: ManagedFormatJournalPhase::Staging {
                window,
                fold: None,
                changed_at: sealed,
            },
        };
        let count = checkpoint.original_verified_count;
        let applied = PersistedLogId {
            index: sealed.index + 1,
            ..sealed
        };
        let sequence = checkpoint.issued_highwater + 1;
        let checkpoint_sha = checkpoint.commitment(&write).unwrap();
        let target = ImmutableObjectTarget {
            provider: ObjectProvider::S3,
            scope_sha256: write.proof_namespace.provider_scope_sha256,
            object_key: write
                .proof_namespace
                .membership_key(&write.identity, write.format, write.fingerprint)
                .unwrap(),
            size_bytes: 4,
            content_sha256: Sha256::digest(b"PIM1").into(),
        };
        assert!(IcebergMembershipArchive::reserve(
            &journal,
            [33; 32],
            sequence,
            target.clone(),
            applied
        )
        .is_err());
        assert!(IcebergMembershipArchive::reserve(
            &journal,
            checkpoint_sha,
            sequence - 1,
            target.clone(),
            applied
        )
        .is_err());
        let mut foreign = target.clone();
        foreign.object_key.push('x');
        assert!(IcebergMembershipArchive::reserve(
            &journal,
            checkpoint_sha,
            sequence,
            foreign,
            applied
        )
        .is_err());
        let state =
            IcebergMembershipArchive::reserve(&journal, checkpoint_sha, sequence, target, applied)
                .unwrap();
        assert_eq!(count, state.checkpoint.original_verified_count);
        assert_eq!(state.checkpoint, checkpoint);
        let cell = SourceCell::IcebergMembershipArchive(Box::new(state.clone()));
        let encoded = cell.encode(applied.index).unwrap();
        assert_eq!(SourceCell::decode(&encoded).unwrap().1, cell);
        assert!(state.slot.require_verified(&write).is_err());
        assert!(state.advance(&journal, state.slot.clone()).is_err());
        use crate::command::InstantValue;
        use crate::managed::slots::{
            effects::{NativeSlotAddress, NativeSlotEffectIntent, OriginalNativeSlotEffect},
            NativeSlotActor, NativeSlotPhase,
        };
        let writer = NativeSlotActor {
            certificate_sha256: write.owner.coordinator_certificate_sha256,
            enrollment_revision: write.owner.coordinator_enrollment_revision,
            permanent_process_sha256: [77; 32],
        };
        let reader = NativeSlotActor {
            certificate_sha256: [72; 32],
            enrollment_revision: 1,
            permanent_process_sha256: [73; 32],
        };
        let address = NativeSlotAddress::IcebergMembershipArchive {
            reservation: state.slot.plan.reservation,
            expected_checkpoint_sha256: checkpoint_sha,
        };
        let now = InstantValue {
            epoch_second: 5,
            nano: 0,
        };
        let end = InstantValue {
            epoch_second: 20,
            nano: 0,
        };
        let at = |n| PersistedLogId {
            index: applied.index + n,
            ..applied
        };
        let ctrl = |a: &NativeSlotActor, step| NativeSlotControl {
            expected_journal: journal.commitment().unwrap(),
            expected_custody: [7; 32],
            actor: a.clone(),
            step,
        };
        let start = ctrl(
            &writer,
            NativeControlStep::Start {
                address: address.clone(),
                expected_slot: state.slot.commitment(&write).unwrap(),
                deadline: end,
            },
        );
        let started = state.apply_control(&journal, &start, now, at(1)).unwrap();
        assert!(started.remaining_bytes().unwrap() < state.remaining_bytes().unwrap());
        let NativeSlotPhase::Started(cut) = &started.slot.phase else {
            panic!("no original PIM1 start")
        };
        let claim = cut.claim(&write, &started.slot.plan, &writer).unwrap();
        let fx = |s: &IcebergMembershipArchive, effect| NativeSlotEffectIntent {
            address: address.clone(),
            expected_slot_sha256: s.slot.commitment(&write).unwrap(),
            expected_journal_sha256: journal.commitment().unwrap(),
            effect,
        };
        let enter = fx(
            &started,
            OriginalNativeSlotEffect::ProviderAdmit {
                original_start: cut.at,
                provider: writer.clone(),
                claim_sha256: claim,
            },
        );
        assert!(started
            .apply_effect(&journal, &enter, &reader, now, at(2))
            .is_err());
        let admitted = started
            .apply_effect(&journal, &enter, &writer, now, at(2))
            .unwrap();
        assert!(admitted
            .apply_effect(&journal, &enter, &writer, now, at(3))
            .is_err());
        let t = &state.slot.plan.target;
        let original = ImmutableObjectRef {
            provider: t.provider,
            scope_sha256: t.scope_sha256,
            object_key: t.object_key.clone(),
            content_sha256: t.content_sha256,
            size_bytes: t.size_bytes,
            version_id: "v-test-original-members".into(),
        };
        let ack = fx(
            &admitted,
            OriginalNativeSlotEffect::Acknowledge {
                original_admitted: at(2),
                claim_sha256: claim,
                provider: writer.clone(),
                original: original.clone(),
            },
        );
        let acked = admitted
            .apply_effect(
                &journal,
                &ack,
                &writer,
                InstantValue {
                    epoch_second: 21,
                    nano: 0,
                },
                at(3),
            )
            .unwrap();
        let verify = NativeControlStep::Verify {
            address,
            expected_slot: acked.slot.commitment(&write).unwrap(),
            original: original.clone(),
            read_sha256: Sha256::digest(b"PIM1").into(),
        };
        assert!(acked
            .apply_control(&journal, &ctrl(&writer, verify.clone()), now, at(4))
            .is_err());
        let verified = acked
            .apply_control(&journal, &ctrl(&reader, verify), now, at(4))
            .unwrap();
        assert_eq!(
            verified.remaining_bytes().unwrap(),
            IcebergWriterVote::BYTES
        );
        verified.require_journal(&journal).unwrap();
        // This remains a verified archive; it did not publish or make the SQL journal Prepared.
        assert!(matches!(
            journal.phase,
            ManagedFormatJournalPhase::Staging { .. }
        ));
    }
}
