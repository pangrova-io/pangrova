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
            || self.slot.current_applied().index != revision
        {
            return Err(CodecError::Inconsistent);
        }
        self.write.append(out)?;
        self.checkpoint.append(out, &self.write)?;
        self.slot.append(out, &self.write)
    }

    pub(crate) fn read(input: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let write = ManagedFormatWrite::read(input)?;
        let checkpoint = NativeSlotCheckpoint::read(input, &write)?;
        let slot = NativeSlot::read(input, &write)?;
        let state = Self {
            write,
            checkpoint,
            slot,
        };
        state.append(&mut Vec::new(), state.slot.current_applied().index)?;
        Ok(state)
    }

    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        crate::source::publication::iceberg_membership_archive_key(generation, &self.write)
    }

    /// Recovery checks the one original journal, not an execution inferred from a filename.
    pub fn require_journal(&self, journal: &ManagedFormatJournal) -> Result<(), CodecError> {
        self.append(&mut Vec::new(), self.slot.current_applied().index)?;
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
        let NativePreparedCandidate::Iceberg { accepted, .. } = &preparation.candidate else {
            return Err(CodecError::Kind);
        };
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

    pub fn current_applied(&self) -> PersistedLogId {
        self.slot.current_applied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed::slots::{
        NativeSlotWindow,
        tests::{verified_checkpoint_fixture, write},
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
        let journal = ManagedFormatJournal {window_witness:None,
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
        assert!(
            IcebergMembershipArchive::reserve(
                &journal,
                [33; 32],
                sequence,
                target.clone(),
                applied
            )
            .is_err()
        );
        assert!(
            IcebergMembershipArchive::reserve(
                &journal,
                checkpoint_sha,
                sequence - 1,
                target.clone(),
                applied
            )
            .is_err()
        );
        let mut foreign = target.clone();
        foreign.object_key.push('x');
        assert!(
            IcebergMembershipArchive::reserve(&journal, checkpoint_sha, sequence, foreign, applied)
                .is_err()
        );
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
    }
}
