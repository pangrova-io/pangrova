// SPDX-License-Identifier: Apache-2.0
//! One immutable receipt per positive foreground APPEND. It cannot stand in for a current write grant.
use super::super::{IcebergSnapshot, ManagedIcebergTable};
use super::{OrdinaryAppendObject, OrdinaryAppendOwner, OrdinaryAppendSlot};
use crate::{
    index::Hash,
    managed::format::{
        IcebergHead, MAX_NATIVE_METADATA_BYTES, ManagedFormat, ManagedFormatHead,
        ManagedFormatJournal, ManagedFormatJournalPhase, NativePreparedCandidate,
    },
    source::input::FrameTransferPhase,
    storage::{CodecError, Cursor, PersistedLogId},
};

pub fn require_owner(
    t: &ManagedIcebergTable,
    h: &IcebergHead,
    o: &OrdinaryAppendOwner,
    policy: Hash,
) -> Result<(), CodecError> {
    let deny = CodecError::Inconsistent;
    let accepted = h.accepted.as_ref().ok_or(deny)?;
    let selected = IcebergSnapshot {
        head_revision: h.head_revision,
        snapshot_id: accepted.snapshot_id,
        head_sha256: h.commitment()?,
    };
    selected.require_head(t, h)?;
    o.validate()?;
    if h.head_revision < 2
        || t.ordinary.is_some()
        || t.generated.is_some()
        || t.format_version != 2
        || o.write.expected_head_revision != h.head_revision
        || o.write.scope.target.tenant != t.tenant
        || o.write.scope.target.catalog != t.catalog
        || o.write.scope.target.catalog_incarnation != t.catalog_incarnation
        || o.write.scope.catalog_revision != t.catalog_revision
        || o.write.scope.target.schema != t.namespace
        || o.write.scope.target.table != t.table
        || o.write.scope.target.table_uuid != t.table_uuid
        || o.table_root != t.location
        || o.base_uri != t.metadata_location
        || o.base != h.metadata
        || o.parent != selected.head_sha256
        || o.policy != policy
        || policy == [0; 32]
        || accepted.sequence_number.checked_add(1) != Some(h.head_revision)
    {
        return Err(deny);
    }
    Ok(())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrdinaryPositiveHistory {
    pub before: ManagedIcebergTable,
    pub native: IcebergHead,
    pub slot: OrdinaryAppendObject,
    pub accepted_head_sha256: Hash,
    pub accepted_at: PersistedLogId,
}
impl OrdinaryPositiveHistory {
    pub fn table_key(
        g: u64,
        t: &ManagedIcebergTable,
        new_revision: u64,
    ) -> Result<Vec<u8>, CodecError> {
        if new_revision < 3 || new_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        let mut k = super::super::catalog::source_prefix(g, 12)?;
        for n in [&t.tenant, &t.catalog, &t.catalog_incarnation] {
            crate::command::framed(&mut k, n.as_bytes())?;
        }
        k.extend(t.table_uuid);
        k.extend(new_revision.to_be_bytes());
        Ok(k)
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        Self::table_key(
            g,
            &self.before,
            self.before
                .head_revision
                .checked_add(1)
                .ok_or(CodecError::Bounds)?,
        )
    }
    pub(crate) fn append(&self, b: &mut Vec<u8>, r: u64) -> Result<(), CodecError> {
        require_owner(
            &self.before,
            &self.native,
            &self.slot.owner,
            self.slot.owner.policy,
        )?;
        if r == 0 || self.accepted_at.index != r || self.accepted_head_sha256 == [0; 32] {
            return Err(CodecError::Inconsistent);
        }
        self.before.append(b)?;
        self.native.append(b)?;
        self.slot.append(b)?;
        b.extend(self.accepted_head_sha256);
        self.accepted_at.append_payload(b);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            before: ManagedIcebergTable::read(c)?,
            native: IcebergHead::read(c)?,
            slot: OrdinaryAppendObject::read(c)?,
            accepted_head_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            accepted_at: PersistedLogId::read_payload(c)?,
        };
        v.append(&mut Vec::new(), v.accepted_at.index)?;
        Ok(v)
    }
    pub fn project(
        &self,
        j: &ManagedFormatJournal,
        s: &OrdinaryAppendSlot,
    ) -> Result<IcebergHead, CodecError> {
        let deny = CodecError::Inconsistent;
        self.append(&mut Vec::new(), self.accepted_at.index)?;
        let ManagedFormatJournalPhase::Accepted {
            preparation: p,
            head_sha256,
            accepted_at,
            published_reference: None,
            ..
        } = &j.phase
        else {
            return Err(deny);
        };
        let NativePreparedCandidate::Iceberg {
            base,
            next,
            accepted,
        } = &p.candidate
        else {
            return Err(deny);
        };
        let FrameTransferPhase::Verified { revision, .. } = &s.phase else {
            return Err(deny);
        };
        let w = &j.write;
        if s.slot != self.slot
            || s.last().index >= p.prepared_at.index
            || !s.last().at_or_before(p.prepared_at)
            || p.prepared_at.index >= accepted_at.index
            || !p.prepared_at.at_or_before(*accepted_at)
            || *accepted_at != self.accepted_at
            || head_sha256 != &self.accepted_head_sha256
            || w.format != ManagedFormat::Iceberg
            || w.identity != self.native.identity
            || w.base_head_revision != self.native.head_revision
            || w.owner != self.slot.owner.write.owner
            || w.fingerprint != self.slot.owner.write.commit_fingerprint
            || w.principal != self.slot.owner.write.scope.principal
            || self.native.metadata != *base
            || next != revision
            || w.identity.object_uri(next, MAX_NATIVE_METADATA_BYTES)? != self.slot.uri
            || accepted.parent_fingerprint != self.native.accepted.as_ref().map(|a| a.fingerprint)
        {
            return Err(deny);
        }
        j.commitment()?;
        s.append(&mut Vec::new(), s.last().index)?;
        let projection = p.publish(w, &ManagedFormatHead::Iceberg(self.native.clone()), None)?;
        if projection.commitment()? != *head_sha256 {
            return Err(deny);
        }
        p.require_published_head(w, &projection, None)?;
        match projection {
            ManagedFormatHead::Iceberg(h) => Ok(h),
            _ => Err(deny),
        }
    }
}
