// SPDX-License-Identifier: Apache-2.0
//! The one allowed empty-to-positive transition, selected from the original
//! SDK journal. This pure CAS planner does not install the native namespace
//! or replace a missing journal, write grant, SQL redo, or SDK observation.
use super::{
    super::{IcebergSnapshot, ManagedIcebergTable},
    OrdinaryAppendSlot,
};
use crate::{
    index::Hash,
    managed::{
        format::{
            IcebergHead, ManagedFormat, ManagedFormatHead, ManagedFormatJournal,
            ManagedFormatJournalPhase, MAX_NATIVE_METADATA_BYTES,
        },
        names::{NativeNameCustody, NativeNameDomain},
        policy::SignedNativeProofPolicy,
    },
    source::{
        catalog::CatalogDescriptor,
        input::FrameTransferPhase,
        query::{OriginalQueryAdmission, QueryOrigin},
        subject::SourceSubjectAttestation,
    },
    storage::{CodecError, PersistedLogId},
};

/// The caller must obtain each input from the same authorized source cut
/// and apply both destination projections and original SQL acceptance together.
pub struct OrdinaryFirstCommit {
    pub table: ManagedIcebergTable,
    pub head: IcebergHead,
    pub journal: ManagedFormatJournal,
}

impl OrdinaryFirstCommit {
    #[allow(clippy::too_many_arguments)]
    pub fn from_prepared(
        table: &ManagedIcebergTable,
        catalog: &CatalogDescriptor,
        active_write_policy: Hash,
        native_policy: &SignedNativeProofPolicy,
        custody: &NativeNameCustody,
        query: &OriginalQueryAdmission,
        subject: &SourceSubjectAttestation,
        metadata_slot: &OrdinaryAppendSlot,
        journal: &ManagedFormatJournal,
        expected_next_uri: &str,
        operation: &[u8],
        intent: Hash,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        Self::from_parent(table,catalog,None,active_write_policy,native_policy,custody,query,subject,
                metadata_slot,journal,expected_next_uri,operation,intent,at)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_parent(
        table: &ManagedIcebergTable,
        catalog: &CatalogDescriptor,
        previous: Option<&IcebergHead>,
        active_write_policy: Hash,
        native_policy: &SignedNativeProofPolicy,
        custody: &NativeNameCustody,
        query: &OriginalQueryAdmission,
        subject: &SourceSubjectAttestation,
        metadata_slot: &OrdinaryAppendSlot,
        journal: &ManagedFormatJournal,
        expected_next_uri: &str,
        operation: &[u8],
        intent: Hash,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        let deny = CodecError::Inconsistent;
        let original = &metadata_slot.slot.owner;
        let w = &journal.write;
        let ManagedFormatJournalPhase::Prepared(p) = &journal.phase else {
            return Err(deny);
        };
        let FrameTransferPhase::Verified { revision: next, .. } = &metadata_slot.phase else {
            return Err(deny);
        };
        let (base, previous) = match previous {
            None => {
                let seed = table.ordinary.as_ref().ok_or(deny)?;
                let empty = IcebergSnapshot::ordinary_first_write(table, active_write_policy)?;
                if !original.matches(table, active_write_policy) || original.parent != empty.head_sha256 {
                    return Err(deny);
                }
                (IcebergHead { identity:w.identity.clone(), head_revision:1, metadata:seed.metadata.clone(),
                    previous_metadata:None, declaration_sha256:w.declaration_sha256, accepted:None }, None)
            }
            Some(prior) => {
                super::positive::require_owner(table, prior, original, active_write_policy)?;
                (prior.clone(), Some(prior.accepted.as_ref().ok_or(deny)?))
            }
        };
        // The first write belongs to the original statement and actual enrolled
        // parties. An unrelated reader, background publisher, or later head is not interchangeable.
        if w.format != ManagedFormat::Iceberg
            || w.identity.table != table.table_identity()
            || w.identity.table_uuid != table.table_uuid
            || w.identity.table_root != table.location
            || w.identity.storage_namespace_sha256 != base.metadata.scope_sha256
            || w.base_head_revision != base.head_revision
            || w.owner != original.write.owner
            || w.principal != original.write.scope.principal
            || w.fingerprint != original.write.commit_fingerprint
            || query.commitment()? != w.query_admission_sha256
            || !matches!(query.origin,QueryOrigin::Session{id,revision} if id==subject.session_id && revision==subject.session_revision)
            || query.owner.principal != subject.principal
            || query.owner.tenant != subject.tenant
            || query.query_operation_id != subject.query_operation_id
            || query.query_operation_id != w.owner.execution_id.as_bytes()
            || subject.original_query_admission_sha256 != w.query_admission_sha256
            || subject.commitment()? != w.subject_attestation_sha256
            || subject.principal != w.principal
            || subject.tenant != table.tenant
            || subject.statement_sha256 != original.write.statement_sha256()?
            || metadata_slot.slot.uri != expected_next_uri
            || metadata_slot.last().index >= p.prepared_at.index
            || !metadata_slot.last().at_or_before(p.prepared_at)
            || p.prepared_at.index >= at.index
            || !p.prepared_at.at_or_before(at)
            || !custody.changed_at.at_or_before(at)
            || custody.domain != NativeNameDomain::from_policy(&native_policy.body)?
            || w.proof_namespace
                != native_policy
                    .body
                    .namespace(native_policy.original.clone())?
            || p.producer != native_policy.body.writer
            || p.observer != native_policy.body.observer
        {
            return Err(deny);
        }
        w.identity
            .require_catalog_projection(ManagedFormat::Iceberg, catalog)?;
        if w.identity.deployment_revision != table.catalog_revision
            || w.identity.deployment_incarnation != table.catalog_incarnation
        {
            return Err(deny);
        }
        custody.commitment()?;
        journal.commitment()?;
        metadata_slot.append(&mut Vec::new(), metadata_slot.last().index)?;
        let next_revision = base.head_revision.checked_add(1).ok_or(deny)?;
        let next_sequence = previous.map_or(Ok(1), |a| a.sequence_number.checked_add(1).ok_or(deny))?;
        let previous_fingerprint = previous.map(|a| a.fingerprint);
        let base_metadata = base.metadata.clone();
        let base = ManagedFormatHead::Iceberg(base);
        let published = p.publish(w, &base, None)?;
        p.require_published_head(w, &published, None)?;
        let ManagedFormatHead::Iceberg(head) = published else {
            return Err(deny);
        };
        let accepted = head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
        if head.metadata != *next
            || head.previous_metadata.as_ref() != Some(&base_metadata)
            || accepted.sequence_number != next_sequence
            || accepted.snapshot_id == 0
            || accepted.parent_fingerprint != previous_fingerprint
            || head.identity.object_uri(next, MAX_NATIVE_METADATA_BYTES)? != expected_next_uri
            || head.head_revision != next_revision
        {
            return Err(deny);
        }
        let proof = IcebergSnapshot {
            head_revision: next_revision,
            snapshot_id: accepted.snapshot_id,
            head_sha256: head.commitment()?,
        };
        let destination = ManagedIcebergTable {
            ordinary: None,
            head_revision: next_revision,
            metadata_location: expected_next_uri.into(),
            previous_metadata_location: Some(table.metadata_location.clone()),
            ..table.clone()
        };
        proof.require_head(&destination, &head)?;
        let committed = ManagedFormatJournal {window_witness:None,
            write: w.clone(),
            created: journal.created,
            phase: ManagedFormatJournalPhase::Accepted {
                preparation: p.clone(),
                head_sha256: proof.head_sha256,
                published_reference: None,
                accepted_at: at,
                operation_id: operation.to_vec(),
                intent_sha256: intent,
            },
        };
        committed.commitment()?;
        Ok(Self {
            table: destination,
            head,
            journal: committed,
        })
    }
}

/// Immutable receipt for the real empty parent. Retaining names alone would
/// lose the original version and the absent-snapshot distinction on restart.
/// The accepted original journal is keyed by execution; this row is not a
/// second writable head and does not carry the SDK's manifest body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryFirstHistory {
    pub empty: ManagedIcebergTable,
    pub next_slot: super::OrdinaryAppendObject,
    pub accepted_head_sha256: Hash,
    pub accepted_at: PersistedLogId,
}
impl OrdinaryFirstHistory {
    pub(crate) fn append(&self, b: &mut Vec<u8>, rev: u64) -> Result<(), CodecError> {
        let s = &self.next_slot;
        if rev == 0
            || self.accepted_at.index != rev
            || self.accepted_head_sha256 == [0; 32]
            || !s.owner.matches(&self.empty, s.owner.policy)
        {
            return Err(CodecError::Inconsistent);
        }
        self.empty.append(b)?;
        s.append(b)?;
        b.extend(self.accepted_head_sha256);
        self.accepted_at.append_payload(b);
        Ok(())
    }
    pub(crate) fn read(c: &mut crate::storage::Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            empty: ManagedIcebergTable::read(c)?,
            next_slot: super::OrdinaryAppendObject::read(c)?,
            accepted_head_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            accepted_at: PersistedLogId::read_payload(c)?,
        };
        v.append(&mut Vec::new(), v.accepted_at.index)?;
        Ok(v)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.append(&mut Vec::new(), self.accepted_at.index)?;
        Self::table_key(g,&self.empty)
    }
    pub fn table_key(g:u64, table:&ManagedIcebergTable)->Result<Vec<u8>,CodecError>{
        let mut key=super::super::catalog::source_prefix(g,11)?;
        for name in [&table.tenant,&table.catalog,&table.catalog_incarnation] {
            crate::command::framed(&mut key,name.as_bytes())?;
        }
        key.extend(table.table_uuid);
        Ok(key)
    }
    pub fn require_accepted(
        &self,
        actual: &ManagedFormatJournal,
        slot: &OrdinaryAppendSlot,
    ) -> Result<(), CodecError> {
        self.project(actual, slot).map(|_| ())
    }

    /// Return the verified SDK head for this exact first publication, not today's rewritten table head.
    pub fn project(&self, actual: &ManagedFormatJournal, slot: &OrdinaryAppendSlot) -> Result<IcebergHead, CodecError> {
        let ManagedFormatJournalPhase::Accepted {
            preparation,
            head_sha256,
            accepted_at,
            published_reference: None,
            ..
        } = &actual.phase
        else {
            return Err(CodecError::Inconsistent);
        };
        let FrameTransferPhase::Verified {
            revision: object, ..
        } = &slot.phase
        else {
            return Err(CodecError::Inconsistent);
        };
        let crate::managed::format::NativePreparedCandidate::Iceberg {
            base,
            next,
            accepted,
        } = &preparation.candidate
        else {
            return Err(CodecError::Inconsistent);
        };
        let w = &actual.write;
        let o = &self.next_slot.owner;
        if slot.slot != self.next_slot
            || slot.last().index >= preparation.prepared_at.index
            || !slot.last().at_or_before(preparation.prepared_at)
            || preparation.prepared_at.index >= accepted_at.index
            || !preparation.prepared_at.at_or_before(*accepted_at)
            || *accepted_at != self.accepted_at
            || *head_sha256 != self.accepted_head_sha256
            || w.owner != o.write.owner
            || w.fingerprint != o.write.commit_fingerprint
            || w.format != ManagedFormat::Iceberg
            || w.identity.table != self.empty.table_identity()
            || w.identity.table_uuid != self.empty.table_uuid
            || w.identity.table_root != self.empty.location
            || w.identity.deployment_revision != self.empty.catalog_revision
            || w.identity.deployment_incarnation != self.empty.catalog_incarnation
            || w.principal != o.write.scope.principal
            || w.identity.storage_namespace_sha256 != o.base.scope_sha256
            || w.base_head_revision != 1
            || base != &o.base
            || next != object
            || accepted.sequence_number != 1
            || accepted.parent_fingerprint.is_some()
            || accepted.snapshot_id == 0
        {
            return Err(CodecError::Inconsistent);
        }
        self.append(&mut Vec::new(), self.accepted_at.index)?;
        actual.commitment()?;
        slot.append(&mut Vec::new(), slot.last().index)?;
        let h = ManagedFormatHead::Iceberg(IcebergHead {
            identity: w.identity.clone(),
            head_revision: 1,
            metadata: base.clone(),
            previous_metadata: None,
            declaration_sha256: w.declaration_sha256,
            accepted: None,
        });
        let projected = preparation.publish(w, &h, None)?;
        if projected.commitment()? != *head_sha256 {
            return Err(CodecError::Inconsistent);
        }
        preparation.require_published_head(w, &projected, None)?;
        match projected {
            ManagedFormatHead::Iceberg(head) => Ok(head),
            _ => Err(CodecError::Inconsistent),
        }
    }
}
