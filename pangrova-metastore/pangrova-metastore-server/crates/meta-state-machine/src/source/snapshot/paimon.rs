// SPDX-License-Identifier: Apache-2.0
//! Initial SDK declaration, schema and reservations form one closed row.
//! No declaration can stand in for a qualified external snapshot.
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::{
    managed::format::{ManagedFormat, NativeNameIndex},
    source::{paimon::PaimonCell, publication::source_head_identity_key},
};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_evolution(
        &mut self,
        at: u64,
        next: &meta_protocol::source::paimon::Evolution,
    ) -> io::Result<()> {
        let key =
            meta_protocol::source::paimon::schema_key(self.generation, next.uuid).map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing Paimon predecessor"))?;
        if row.revision < at {
            if let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = row.value {
                if let PaimonCell::Schema(d, _, _) = *peer {
                    return next.require_parent(&d).map_err(err);
                }
            }
        }
        Err(err("Paimon predecessor type or revision mismatch"))
    }
    fn paimon_peer(&mut self, at: u64, key: Vec<u8>) -> io::Result<Box<PaimonCell>> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing Paimon declaration peer"))?;
        if row.revision == at {
            if let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = row.value {
                return Ok(peer);
            }
        }
        Err(err("inconsistent Paimon peer revision or type"))
    }
    pub(super) fn check_paimon(&mut self, at: u64, cell: &PaimonCell) -> io::Result<()> {
        match cell {
            PaimonCell::Declaration(d) => {
                let identity = d.identity();
                self.managed_identity(&identity, ManagedFormat::Paimon)?;
                let schema = self.paimon_peer(at, d.schema_key(self.generation).map_err(err)?)?;
                if !matches!(schema.as_ref(),PaimonCell::Schema(peer,_,_) if peer==d) {
                    return Err(err("Paimon schema differs from declaration"));
                }
                for i in NativeNameIndex::for_head(&identity, ManagedFormat::Paimon).map_err(err)? {
                    let want = PaimonCell::Reservation(i);
                    if *self.paimon_peer(at, want.key(self.generation).map_err(err)?)? != want {
                        return Err(err("Paimon reservation differs from declaration"));
                    }
                }
            }
            PaimonCell::Schema(d, _, _) => {
                if *self.paimon_peer(at, d.name_key(self.generation).map_err(err)?)?
                    != PaimonCell::Declaration(d.clone())
                {
                    return Err(err("Paimon schema has no matching declaration"));
                }
            }
            PaimonCell::Reservation(index) => {
                let i = &index.identity;
                let key =
                    source_head_identity_key(self.generation, &i.table, &i.deployment_incarnation)
                        .map_err(err)?;
                let peer = self.paimon_peer(at, key)?;
                if !matches!(peer.as_ref(),PaimonCell::Declaration(d) if &d.identity()==i) {
                    return Err(err("Paimon reservation has no matching declaration"));
                }
            }
        }
        Ok(())
    }
}

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_paimon_pointer(
        &mut self,
        at: u64,
        pointer: &meta_protocol::source::paimon::publication::Pointer,
    ) -> io::Result<()> {
        let key = pointer.version(self.generation).map_err(err)?;
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing Paimon accepted head"))?;
        let SourceRelativeValue::Source(head) = row.value else {
            return Err(err("invalid Paimon pointer target"));
        };
        if at != row.revision
            || &meta_protocol::source::paimon::publication::version(&head)
                .map_err(err)?
                .pointer
                != pointer
        {
            return Err(err("Paimon pointer or revision mismatch"));
        }
        Ok(())
    }

    pub(super) fn check_paimon_publication(
        &mut self,
        at: u64,
        cell: &meta_protocol::source::paimon::publication::Cell,
    ) -> io::Result<()> {
        use meta_protocol::source::paimon::{evolution_key, schema_key};
        let q = &cell.original.query;
        let t = &q.scope.target;
        let g = self.generation;
        let schema = self
            .optional_record(schema_key(g, t.table_uuid).map_err(err)?)?
            .ok_or_else(|| err("missing Paimon publication parent"))?;
        let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = schema.value else {
            return Err(err("Paimon publication parent type mismatch"));
        };
        let PaimonCell::Schema(d, _, reference) = *peer else {
            return Err(err("Paimon publication parent schema mismatch"));
        };
        if schema.revision >= at
            || d.uuid != t.table_uuid
            || d.table.tenant != t.tenant
            || d.table.catalog != t.catalog
            || d.table.schema != t.schema
            || d.table.table != t.table
            || d.incarnation != t.catalog_incarnation
            || d.catalog_revision != q.scope.catalog_revision
        {
            return Err(err("Paimon publication belongs to another table"));
        }
        let mut revision = schema.revision;
        if let Some(next) = self.optional_record(evolution_key(g, t.table_uuid).map_err(err)?)? {
            if next.revision < at {
                revision = next.revision;
            } else if cell
                .original
                .commit()
                .is_some_and(|v| v.membership.is_some())
            {
                return Err(err(
                    "Paimon publication acquired a newer unpublished schema",
                ));
            }
        }
        use meta_protocol::source::paimon::publication as model;
        let parent_reference = if cell.original.parent_snapshot == 0 {
            reference
        } else {
            let key =
                model::version_key(g, &t.table_uuid, cell.original.parent_snapshot).map_err(err)?;
            let previous = self
                .optional_record(key)?
                .ok_or_else(|| err("missing accepted Paimon parent"))?;
            let SourceRelativeValue::Source(version) = previous.value else {
                return Err(err("invalid Paimon parent"));
            };
            if previous.revision >= at || previous.revision <= revision {
                return Err(err("non-forward Paimon parent"));
            }
            revision = previous.revision;
            model::version(&version).map_err(err)?.pointer.reference
        };
        if cell.published.is_some() {
            let SourceCell::PaimonPointer(current) =
                self.source(model::head_key(g, &t.table_uuid).map_err(err)?)?
            else {
                return Err(err("missing Paimon current pointer"));
            };
            if current.snapshot <= cell.original.parent_snapshot {
                return Err(err("orphan accepted Paimon version"));
            }
        }
        if q.expected_head_revision != revision {
            return Err(err("Paimon publication schema revision mismatch"));
        }
        if let Some(s) = &cell.slot {
            let last = s
                .cuts
                .verified_cut()
                .or(s.cuts.ack_cut())
                .or(s.cuts.start_cut())
                .unwrap_or(s.reserved);
            if last.index != at || s.reserved.index <= revision {
                return Err(err("Paimon publication transfer chronology mismatch"));
            }
        }
        let identity = d.identity();
        if let Some(object) = cell.object() {
            crate::source::apply::paimon_publication::physical(&identity, object.scope_sha256)
                .ok_or_else(|| err("Paimon physical namespace mismatch"))?
                .require_original_object(object, i64::MAX as u64)
                .map_err(err)?;
        }
        if let Some(commit) = cell.original.commit() {
            use meta_protocol::journal::{
                acceptance::{query_acceptance_key, QueryJournalRecord},
                provider::MAX_JOURNAL_EVENT_BYTES,
            };
            let key = query_acceptance_key(g, &q.owner.execution_id).map_err(err)?;
            let (_, accepted) =
                QueryJournalRecord::decode(&self.raw(&key)?, MAX_JOURNAL_EVENT_BYTES)
                    .map_err(err)?;
            accepted.require_at(self.applied_log).map_err(err)?;
            let link = accepted
                .write_commit()
                .ok_or_else(|| err("missing Paimon write commit"))?;
            if link.committed_at.index != at || link.paimon_publication() != Some(&cell.original) {
                return Err(err("Paimon publication differs from the original commit"));
            }
            if commit.parent != parent_reference
                || !crate::source::apply::paimon_publication::closure(
                    g,
                    &identity,
                    &cell.original,
                    |key| {
                        let Some(row) = self.optional_record(key)? else {
                            return Ok(None);
                        };
                        Ok(match row.value {
                            SourceRelativeValue::Source(peer) if row.revision < at => Some(peer),
                            _ => None,
                        })
                    },
                )?
            {
                return Err(err("incomplete Paimon publication closure"));
            }
        }
        Ok(())
    }
}
