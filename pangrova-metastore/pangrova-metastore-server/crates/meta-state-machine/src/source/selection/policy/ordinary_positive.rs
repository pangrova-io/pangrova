// SPDX-License-Identifier: Apache-2.0
//! A positive SDK head needs its own current SQL grant and the original journal,
//! versioned archive, complete native ancestry and immutable scope; the first-write grant is not reused.
use super::{OwnedAcl, Selected};
use crate::source::{err, iceberg};
use meta_protocol::{
    managed::{
        format::{IcebergHead, ManagedFormat, ManagedFormatJournalPhase, NativeNameIndex},
        iceberg::{
            IcebergInputProvenance, IcebergSnapshot, ManagedIcebergTable, OrdinaryFirstHistory,
            OrdinaryPositiveHistory,
        },
    },
    source::{
        acl::{AclCell, AclIdentity, IcebergReadPolicy, ReadColumn},
        publication::{self, SourceCell},
    },
};
use sha2::{Digest, Sha256};
use std::io;

pub(super) struct Publication {
    head: Box<IcebergHead>,
    snapshot: IcebergSnapshot,
    journal: [u8; 32],
}

fn positive_table(t: &ManagedIcebergTable) -> bool {
    t.head_revision >= 2
        && t.ordinary.is_none()
        && t.generated.is_none()
        && t.format_version == 2
        && !t.column_tags.requires_mask()
        && !crate::source::apply::refresh::reserved(&t.namespace, &t.table)
}

pub(in crate::source) struct PositiveWriteParent {
    pub head: Box<IcebergHead>,
    pub policy: IcebergReadPolicy,
    pub proof: [u8; 32],
    pub membership: [u8; 32],
    pub canonical: Vec<u8>,
}
impl PositiveWriteParent {
    pub fn provenance(&self) -> IcebergInputProvenance {
        let accepted = self.head.accepted.as_ref().expect("verified positive head");
        IcebergInputProvenance::OrdinaryPositiveWrite {
            policy: self.proof,
            membership: self.membership,
            fingerprint: accepted.fingerprint,
            sequence: accepted.sequence_number,
            canonical: self.canonical.clone(),
        }
    }
}
impl Selected<'_, '_> {
    pub(in crate::source) fn ordinary_positive_parent(
        &mut self,
        t: &ManagedIcebergTable,
        owned: &OwnedAcl,
        principal: &str,
        revision: u64,
    ) -> io::Result<Option<PositiveWriteParent>> {
        if !positive_table(t) {
            return Ok(None);
        }
        let refs = owned.refs();
        let Ok(rights) = owned.view(&refs).scope_privileges(principal, &t.tenant) else {
            return Ok(None);
        };
        if !["INSERT", "ALTER", "SELECT"]
            .iter()
            .all(|p| iceberg::covers_tables(&rights, &t.catalog, Some(&t.namespace), p))
        {
            return Ok(None);
        }
        let Some((policy, publication)) = self.table_policy_and_publication(t, owned, principal, revision)? else {
            return Ok(None);
        };
        if policy.row_filter.is_some()
            || !policy.members.is_empty()
            || policy.columns.is_empty()
            || policy
                .columns
                .iter()
                .any(|c| !c.readable || c.mask.is_some())
        {
            return Ok(None);
        }
        let publication = match publication {
            Some(value) => value,
            None => {
                let Some(value) = self.ordinary_publication(t, &policy.columns)? else {
                    return Ok(None);
                };
                value
            }
        };
        let Publication { head, snapshot, journal } = publication;
        if head.metadata != policy.metadata || policy.snapshot_id != snapshot.snapshot_id {
            return Ok(None);
        }
        let Some(a) = &head.accepted else { return Ok(None) };
        let membership = a
            .membership
            .commitment(&head.identity, ManagedFormat::Iceberg, a.fingerprint)
            .map_err(err)?;
        let canonical = a
            .membership
            .observation(&head.identity, ManagedFormat::Iceberg, a.fingerprint)
            .map_err(err)?;
        let mut hash = Sha256::new();
        hash.update(b"PANGROVA-ORDINARY-POSITIVE-APPEND-GRANT-V17\0");
        hash.update(
            AclCell::IcebergRead(Box::new(policy.clone()))
                .encode(1)
                .map_err(err)?,
        );
        hash.update(snapshot.head_sha256);
        hash.update(membership);
        hash.update(journal);
        Ok(Some(PositiveWriteParent {
            head,
            policy,
            proof: hash.finalize().into(),
            membership,
            canonical,
        }))
    }

    /// Resolve a separately signed, one-UUID native read declaration. The
    /// member proof is the accepted native archive, never a signed file list.
    pub(super) fn ordinary_read_projection(
        &mut self,
        t: &ManagedIcebergTable,
        owned: &OwnedAcl,
        principal: &str,
        revision: u64,
    ) -> io::Result<Option<(IcebergReadPolicy, Publication)>> {
        if !positive_table(t) {
            return Ok(None);
        }
        let Some(AclCell::OrdinaryRead(grant)) = self.acl(AclIdentity::OrdinaryRead(
            t.table_identity(), t.catalog_incarnation.clone(),
        ))? else {
            return Ok(None);
        };
        if grant.claimed != Some(t.table_uuid)
            || grant.principal != principal
            || grant.catalog_revision != t.catalog_revision
            || grant.authorization_revision != revision
            || grant.direct_roles != owned.direct_roles.roles
            || grant.table != t.table_identity()
            || grant.catalog_incarnation != t.catalog_incarnation
        {
            return Ok(None);
        }
        let Some(proof) = self.ordinary_publication(t, &grant.columns)? else {
            return Ok(None);
        };
        let policy = IcebergReadPolicy {
            table: grant.table,
            catalog_incarnation: grant.catalog_incarnation,
            table_uuid: t.table_uuid,
            principal: grant.principal,
            authorization_revision: revision,
            direct_roles: grant.direct_roles,
            head_revision: t.head_revision,
            metadata_location: t.metadata_location.clone(),
            snapshot_id: proof.snapshot.snapshot_id,
            metadata: proof.head.metadata.clone(),
            members: Vec::new(),
            row_filter: None,
            columns: grant.columns,
        };
        Ok(Some((policy, proof)))
    }

    fn ordinary_publication(
        &mut self,
        t: &ManagedIcebergTable,
        columns: &[ReadColumn],
    ) -> io::Result<Option<Publication>> {
        let Some(SourceCell::OrdinaryIcebergFirstHistory(first)) =
            self.source(OrdinaryFirstHistory::table_key(self.generation, t).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some(seed) = &first.empty.ordinary else {
            return Ok(None);
        };
        if first.empty.table_identity() != t.table_identity()
            || first.empty.table_uuid != t.table_uuid
            || first.empty.catalog_revision != t.catalog_revision
            || first.empty.location != t.location
            || first.empty.catalog_incarnation != t.catalog_incarnation
            || columns.len() != seed.fields.len()
            || columns
                .iter()
                .any(|c| seed.fields.get(&c.field_id) != Some(&c.name))
        {
            return Ok(None);
        }
        let Some(SourceCell::IcebergHead(head)) = self.source(
            publication::source_head_identity_key(
                self.generation,
                &t.table_identity(),
                &t.catalog_incarnation,
            )
            .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let Some(a) = &head.accepted else {
            return Ok(None);
        };
        let snapshot = IcebergSnapshot {
            head_sha256: head.commitment().map_err(err)?,
            head_revision: head.head_revision,
            snapshot_id: a.snapshot_id,
        };
        if snapshot.require_head(t, &head).is_err()
            || a.sequence_number.checked_add(1) != Some(t.head_revision)
        {
            return Ok(None);
        }
        let predecessor = if t.head_revision == 2 {
            None
        } else {
            let Some(SourceCell::OrdinaryIcebergPositiveHistory(h)) = self.source(
                OrdinaryPositiveHistory::table_key(self.generation, t, t.head_revision)
                    .map_err(err)?,
            )?
            else {
                return Ok(None);
            };
            Some(h)
        };
        let (slot, accepted_at) = match &predecessor {
            Some(h) => (&h.slot, h.accepted_at),
            None => (&first.next_slot, first.accepted_at),
        };
        let Some((sr, SourceCell::OrdinaryIcebergAppendSlot(sealed))) =
            self.table_cell::<SourceCell>(slot.key(self.generation).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some((jr, SourceCell::ManagedFormatJournal(j))) = self.table_cell::<SourceCell>(
            publication::original_journal_key(
                self.generation,
                &slot.owner.write.owner.execution_id,
            )
            .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        if sr != sealed.last().index
            || jr != accepted_at.index
            || !accepted_at.at_or_before(self.applied)
            || !matches!(&j.phase,ManagedFormatJournalPhase::Accepted{head_sha256,..} if head_sha256==&snapshot.head_sha256)
            || self.source(slot.claim_key(self.generation).map_err(err)?)?
                != Some(SourceCell::OrdinaryIcebergAppendClaim(Box::new(
                    slot.clone(),
                )))
            || match predecessor {
                Some(h) => h.project(&j, &sealed).as_ref() != Ok(head.as_ref()),
                None => first.project(&j, &sealed).as_ref() != Ok(head.as_ref()),
            }
        {
            return Ok(None);
        }
        let Some((ar, SourceCell::IcebergMembershipArchive(archive))) = self
            .table_cell::<SourceCell>(
                publication::iceberg_membership_archive_key(self.generation, &j.write)
                    .map_err(err)?,
            )?
        else {
            return Ok(None);
        };
        if ar != archive.current_applied().index
            || !archive.current_applied().at_or_before(accepted_at)
            || archive.require_journal(&j).is_err()
            || archive.slot.require_verified(&j.write).is_err()
        {
            return Ok(None);
        }
        for i in NativeNameIndex::for_head(&head.identity, ManagedFormat::Iceberg).map_err(err)? {
            if self.source(publication::native_name_index_key(self.generation, &i).map_err(err)?)?
                != Some(SourceCell::NativeNameIndex(i))
            {
                return Ok(None);
            }
        }
        if self.exhausted {
            return Ok(None);
        }
        Ok(Some(Publication {
            head,
            snapshot,
            journal: j.commitment().map_err(err)?,
        }))
    }
}
