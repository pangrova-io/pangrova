// SPDX-License-Identifier: Apache-2.0
//! Initial SDK declaration, schema and reservations form one closed row.
//! No declaration can stand in for a qualified external snapshot.
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::{
    managed::format::{ManagedFormat, NativeNameIndex},
    source::{
        acl::TableIdentity,
        paimon::{self, retirement, PaimonCell, PaimonDeclaration},
    },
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
    /// A retained query pin can survive ACL revocation until task drain, never the retirement of its owner.
    pub(super) fn check_paimon_reader(&mut self, at: u64, cell: &meta_protocol::source::paimon::reader::Cell) -> io::Result<()> {
        use meta_protocol::{
            journal::{acceptance::{query_acceptance_key, QueryJournalRecord}, provider::MAX_JOURNAL_EVENT_BYTES},
            source::paimon::reader::Cell,
            state::{authoritative_anchor_key, AnchorState},
        };
        let (pin, peer) = match cell {
            Cell::Owner(pin) => (pin, Cell::Version(pin.clone())),
            Cell::Version(pin) => (pin, Cell::Owner(pin.clone())),
        };
        let g = self.generation;
        let reverse = SourceCell::PaimonReader(Box::new(peer));
        let linked = self.optional_record(reverse.key(g).map_err(err)?)?.ok_or_else(|| err("missing Paimon reader peer"))?;
        if linked.revision != at || !matches!(linked.value, SourceRelativeValue::Source(other) if other == reverse) {
            return Err(err("Paimon reader forward/reverse revision mismatch"));
        }
        self.check_paimon_pin_membership(at, pin)?;
        let i = &pin.intent;
        let owner = &i.owner;
        let (ar, live) = AnchorState::decode(&self.raw(&authoritative_anchor_key(g, &owner.execution_id).map_err(err)?)?).map_err(err)?;
        if ar > self.applied || live.retired || live.query_tenant.as_deref() != Some(i.actor.tenant.as_str())
            || live.anchor.execution_id != owner.execution_id || live.anchor.owner_id != owner.owner_id
            || live.anchor.owner_incarnation != owner.owner_incarnation || live.anchor.fencing_token != owner.fence {
            return Err(err("Paimon reader belongs to a replaced or retired execution"));
        }
        let (_, journal) = QueryJournalRecord::decode(&self.raw(&query_acceptance_key(g, &owner.execution_id).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
        journal.require_at(self.applied_log).map_err(err)?;
        let a = journal.accepted().ok_or_else(|| err("Paimon reader requires originally accepted SQL"))?;
        if a.original_owner != *owner || a.subject != i.actor || a.accepted.acceptance_sha256 != i.acceptance {
            return Err(err("Paimon reader belongs to another accepted statement"));
        }
        Ok(())
    }

    fn check_paimon_pin_membership(&mut self, at: u64, pin: &meta_protocol::source::paimon::reader::Pin) -> io::Result<()> {
        use meta_protocol::source::paimon::publication as native;
        let g = self.generation;
        let i = &pin.intent;
        let version = self.optional_record(native::version_key(g, &i.uuid, i.snapshot).map_err(err)?)?
            .ok_or_else(|| err("missing held Paimon version"))?;
        let SourceRelativeValue::Source(row) = version.value else { return Err(err("invalid held Paimon version")); };
        let v = native::version(&row).map_err(err)?;
        if at <= version.revision || version.revision != pin.head_revision || v.pointer.uuid != i.uuid
            || v.pointer.snapshot != i.snapshot || v.pointer.reference != pin.reference || v.commit.request_sha256 != pin.request_sha256
            || v.commit.membership != Some(pin.membership_sha256) { return Err(err("wrong held Paimon original")); }
        // Read the original UUID's immutable schema even after the name has been reused.
        // Only a pre-retirement pin can remain live against the archived incarnation.
        let schema = self.optional_record(paimon::schema_key(g, i.uuid).map_err(err)?)?
            .ok_or_else(|| err("missing Paimon reader schema"))?;
        let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = schema.value else {
            return Err(err("wrong Paimon reader schema"));
        };
        let PaimonCell::Schema(d, _, _) = *peer else { return Err(err("invalid Paimon reader declaration")); };
        if schema.revision >= version.revision || d.incarnation != i.incarnation
            || d.commitment().map_err(err)? != pin.declaration_sha256 || d.uuid != i.uuid
            || d.catalog_revision != i.catalog_revision {
            return Err(err("Paimon reader declaration changed identity"));
        }
        self.require_paimon_name(&d, schema.revision, &i.table, at)?;
        if let Some(marker) = self.optional_record(paimon::retirement::retired_key(g, i.uuid).map_err(err)?)? {
            if marker.revision <= at || !matches!(marker.value,
                SourceRelativeValue::Source(SourceCell::Paimon(retired))
                    if matches!(retired.as_ref(), PaimonCell::RetiredPublished(old, _, head)
                        if old == &d && head.snapshot >= i.snapshot && head.applied >= version.revision))
            {
                return Err(err("Paimon reader was not held before retirement"));
            }
        } else {
            self.check_active_paimon_name(&d, schema.revision)?;
        }
        if d.schema_sha256 != pin.schema_sha256 {
            let key = meta_protocol::source::paimon::evolution_key(g, i.uuid).map_err(err)?;
            let SourceCell::PaimonEvolution(e) = self.source(key)? else { return Err(err("missing held Paimon schema")); };
            e.require_parent(&d).map_err(err)?;
            if e.schema_sha256 != pin.schema_sha256 { return Err(err("wrong held Paimon schema")); }
        }
        Ok(())
    }

    pub(super) fn check_paimon_quality_reader(&mut self, at: u64, cell: &meta_protocol::source::paimon::quality_reader::Cell) -> io::Result<()> {
        use meta_protocol::{
            journal::{acceptance::{query_acceptance_key, QueryJournalRecord}, provider::MAX_JOURNAL_EVENT_BYTES},
            source::paimon::quality_reader::Cell,
            state::{authoritative_anchor_key, AnchorState},
        };
        let (pin, peer) = match cell {
            Cell::Owner(pin) => (pin, Cell::Version(pin.clone())),
            Cell::Version(pin) => (pin, Cell::Owner(pin.clone())),
        };
        if pin.intent.original != pin.source.intent { return Err(err("Paimon quality pin has another physical identity")); }
        let g = self.generation;
        let reverse = SourceCell::PaimonQualityReader(Box::new(peer));
        let linked = self.optional_record(reverse.key(g).map_err(err)?)?.ok_or_else(|| err("missing Paimon quality reverse hold"))?;
        if linked.revision != at || !matches!(linked.value, SourceRelativeValue::Source(other) if other == reverse) {
            return Err(err("Paimon quality owner/reverse mismatch"));
        }
        self.check_paimon_pin_membership(at, &pin.source)?;
        let i = &pin.intent.original;
        let owner = &i.owner;
        let (ar, live) = AnchorState::decode(&self.raw(&authoritative_anchor_key(g, &owner.execution_id).map_err(err)?)?).map_err(err)?;
        if ar > self.applied || live.retired || live.query_tenant.as_deref() != Some(i.actor.tenant.as_str())
            || live.anchor.execution_id != owner.execution_id || live.anchor.owner_id != owner.owner_id
            || live.anchor.owner_incarnation != owner.owner_incarnation || live.anchor.fencing_token != owner.fence {
            return Err(err("Paimon reader belongs to a replaced or retired execution"));
        }
        let (_, journal) = QueryJournalRecord::decode(&self.raw(&query_acceptance_key(g, &owner.execution_id).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
        journal.require_at(self.applied_log).map_err(err)?;
        let a = journal.accepted().ok_or_else(|| err("Paimon reader requires originally accepted SQL"))?;
        if a.original_owner != *owner || a.subject != i.actor || a.accepted.acceptance_sha256 != i.acceptance {
            return Err(err("Paimon reader belongs to another accepted statement"));
        }
        Ok(())
    }

    /// A retained reader or publication belongs to the original UUID. Reusing a
    /// spelling for another UUID neither creates nor invalidates its historical proof.
    fn require_paimon_name(
        &mut self, d: &PaimonDeclaration, created: u64, name: &TableIdentity, before: u64,
    ) -> io::Result<()> {
        if d.table.tenant != name.tenant || d.table.catalog != name.catalog || created >= before {
            return Err(err("Paimon name outside its original catalog or lifetime"));
        }
        if &d.table == name { return Ok(()); }
        let key = retirement::historical_name_key(self.generation, d.uuid, name).map_err(err)?;
        let row = self.optional_record(key)?.ok_or_else(|| err("missing Paimon name history"))?;
        if row.revision <= created || row.revision >= before || !matches!(row.value,
            SourceRelativeValue::Source(SourceCell::Paimon(peer))
                if matches!(peer.as_ref(), PaimonCell::HistoricalName(original, n)
                    if original.as_ref() == d && n == name))
        {
            return Err(err("Paimon name history differs from original operation"));
        }
        Ok(())
    }

    /// A read policy remains durable after a rename or retirement. Its claim
    /// must date from this name's first occupation, never a subsequent binding.
    pub(super) fn check_paimon_read_claim(
        &mut self, at: u64, name: &TableIdentity, incarnation: &str, uuid: [u8; 16], digest: [u8; 32],
    ) -> io::Result<()> {
        let g = self.generation;
        let schema = self.optional_record(paimon::schema_key(g, uuid).map_err(err)?)?
            .ok_or_else(|| err("missing original Paimon read claim"))?;
        let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = schema.value else {
            return Err(err("wrong Paimon read claim record"));
        };
        let PaimonCell::Schema(d, _, _) = *peer else {
            return Err(err("missing claimed Paimon declaration"));
        };
        if d.uuid != uuid || d.schema_sha256 != digest || d.incarnation != incarnation
            || d.table.tenant != name.tenant || d.table.catalog != name.catalog
        {
            return Err(err("Paimon read claim differs from the first occupant"));
        }
        if d.table == *name {
            if at != schema.revision { return Err(err("Paimon claim postdates original CREATE")); }
        } else {
            let key = retirement::historical_name_key(g, uuid, name).map_err(err)?;
            if at <= schema.revision || !matches!(self.paimon_peer(at, key)?.as_ref(),
                PaimonCell::HistoricalName(original, n) if original == &d && n == name)
            {
                return Err(err("Paimon claim differs from its first rename"));
            }
        }
        Ok(())
    }

    fn check_active_paimon_name(&mut self, d: &PaimonDeclaration, created: u64) -> io::Result<()> {
        let g = self.generation;
        let reverse = retirement::current_name_key(g, d.uuid).map_err(err)?;
        let Some(row) = self.optional_record(reverse)? else {
            let name = self.paimon_peer(created, d.name_key(g).map_err(err)?)?;
            if !matches!(name.as_ref(), PaimonCell::Declaration(original) if original.as_ref() == d) {
                return Err(err("Paimon schema lost its original name"));
            }
            return Ok(());
        };
        let SourceRelativeValue::Source(SourceCell::Paimon(peer)) = row.value else {
            return Err(err("wrong Paimon current name record"));
        };
        let PaimonCell::CurrentName(original, name) = *peer else {
            return Err(err("invalid Paimon reverse name"));
        };
        if original.as_ref() != d || row.revision <= created {
            return Err(err("Paimon reverse name differs from its immutable schema"));
        }
        let expected = PaimonCell::Binding(original, name);
        if *self.paimon_peer(row.revision, expected.key(g).map_err(err)?)? != expected {
            return Err(err("Paimon current name has no same-revision forward binding"));
        }
        Ok(())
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
                if self.optional_record(retirement::current_name_key(self.generation, d.uuid).map_err(err)?)?.is_some() {
                    return Err(err("Paimon original and renamed bindings coexist"));
                }
                let schema = self.paimon_peer(at, d.schema_key(self.generation).map_err(err)?)?;
                if !matches!(schema.as_ref(), PaimonCell::Schema(peer, _, _) if peer == d) {
                    return Err(err("Paimon schema differs from declaration"));
                }
            }
            PaimonCell::Binding(d, name) | PaimonCell::CurrentName(d, name)
            | PaimonCell::HistoricalName(d, name) => {
                let g = self.generation;
                let schema = self.optional_record(d.schema_key(g).map_err(err)?)?
                    .ok_or_else(|| err("missing Paimon name's original schema"))?;
                if schema.revision >= at || d.table.tenant != name.tenant || d.table.catalog != name.catalog
                    || !matches!(schema.value, SourceRelativeValue::Source(SourceCell::Paimon(peer))
                        if matches!(peer.as_ref(), PaimonCell::Schema(original, _, _) if original == d))
                {
                    return Err(err("Paimon name differs from its original scope or UUID"));
                }
                let marker = self.optional_record(retirement::retired_key(g, d.uuid).map_err(err)?)?;
                if matches!(cell, PaimonCell::HistoricalName(..)) {
                    if &d.table == name || marker.as_ref().is_some_and(|m| m.revision <= at) {
                        return Err(err("invalid historical Paimon name or retirement order"));
                    }
                    if marker.is_none() {
                        let current = self.optional_record(retirement::current_name_key(g, d.uuid).map_err(err)?)?
                            .ok_or_else(|| err("missing Paimon name after rename"))?;
                        if current.revision < at || !matches!(current.value,
                            SourceRelativeValue::Source(SourceCell::Paimon(peer))
                                if matches!(peer.as_ref(), PaimonCell::CurrentName(active, current_name)
                                    if active == d && (current.revision > at || current_name == name)))
                        {
                            return Err(err("Paimon history has no current binding"));
                        }
                    }
                } else {
                    if marker.is_some() { return Err(err("retired Paimon UUID still has a live binding")); }
                    let peer = if matches!(cell, PaimonCell::Binding(..)) {
                        PaimonCell::CurrentName(d.clone(), name.clone())
                    } else {
                        PaimonCell::Binding(d.clone(), name.clone())
                    };
                    if *self.paimon_peer(at, peer.key(g).map_err(err)?)? != peer {
                        return Err(err("Paimon forward and reverse names disagree"));
                    }
                    // A first rename writes its history and both bindings in the same batch.
                    self.require_paimon_name(d, schema.revision, name, at.checked_add(1)
                        .ok_or_else(|| err("Paimon name revision overflow"))?)?;
                }
            }
            PaimonCell::Schema(d, _, _) => {
                let identity = d.identity();
                self.managed_identity(&identity, ManagedFormat::Paimon)?;
                for i in NativeNameIndex::for_head(&identity, ManagedFormat::Paimon).map_err(err)? {
                    let want = PaimonCell::Reservation(i);
                    if *self.paimon_peer(at, want.key(self.generation).map_err(err)?)? != want {
                        return Err(err("Paimon reservation differs from declaration"));
                    }
                }
                let key = paimon::retirement::retired_key(self.generation, d.uuid).map_err(err)?;
                if let Some(row) = self.optional_record(key)? {
                    if row.revision <= at || !matches!(row.value,
                        SourceRelativeValue::Source(SourceCell::Paimon(peer))
                            if matches!(peer.as_ref(), PaimonCell::Retired(original, _)
                                | PaimonCell::RetiredPublished(original, _, _) if original == d))
                    {
                        return Err(err("Paimon schema differs from its retired declaration"));
                    }
                } else {
                    self.check_active_paimon_name(d, at)?;
                }
            }
            PaimonCell::Reservation(index) => {
                let key = paimon::schema_key(self.generation, index.identity.table_uuid).map_err(err)?;
                let peer = self.paimon_peer(at, key)?;
                if !matches!(peer.as_ref(), PaimonCell::Schema(d, _, _) if d.identity() == index.identity) {
                    return Err(err("Paimon reservation has no matching schema"));
                }
            }
            PaimonCell::Retired(d, schema_revision)
            | PaimonCell::RetiredPublished(d, schema_revision, _) => {
                let original = self.optional_record(d.schema_key(self.generation).map_err(err)?)?
                    .ok_or_else(|| err("retired Paimon declaration lost its schema"))?;
                if original.revision >= at || !matches!(original.value,
                    SourceRelativeValue::Source(SourceCell::Paimon(peer))
                        if matches!(peer.as_ref(), PaimonCell::Schema(bound, _, _) if bound == d))
                {
                    return Err(err("retired Paimon identity differs from its original schema"));
                }
                let evolution = self.optional_record(paimon::evolution_key(self.generation, d.uuid).map_err(err)?)?;
                if *schema_revision >= at
                    || evolution.map_or(original.revision, |row| row.revision) != *schema_revision
                {
                    return Err(err("retired Paimon schema was changed"));
                }
                let key = paimon::publication::head_key(self.generation, &d.uuid).map_err(err)?;
                match (cell, self.optional_record(key)?) {
                    (PaimonCell::Retired(..), None) => {}
                    (PaimonCell::RetiredPublished(_, _, head), Some(row)) => {
                        let SourceRelativeValue::Source(SourceCell::PaimonPointer(pointer)) = row.value else {
                            return Err(err("invalid retired Paimon head"));
                        };
                        if row.revision >= at || row.revision <= *schema_revision
                            || pointer.uuid != d.uuid || !head.matches(row.revision, &pointer)
                        {
                            return Err(err("retired Paimon head changed"));
                        }
                        self.check_paimon_pointer(row.revision, &pointer)?;
                    }
                    _ => return Err(err("retired Paimon publication evidence differs")),
                }
                if self.optional_record(retirement::current_name_key(self.generation, d.uuid).map_err(err)?)?.is_some() {
                    return Err(err("retired Paimon declaration still has a reverse binding"));
                }
                if let Some(name) = self.optional_record(d.name_key(self.generation).map_err(err)?)? {
                    // The old name can be reused after RENAME, before the original UUID's DROP.
                    if name.revision <= original.revision || !matches!(name.value,
                        SourceRelativeValue::Source(SourceCell::Paimon(peer))
                            if matches!(peer.as_ref(), PaimonCell::Declaration(next)
                                | PaimonCell::Binding(next, _) if next.uuid != d.uuid && next.root != d.root))
                    {
                        return Err(err("retired Paimon declaration is still bound"));
                    }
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
            || d.incarnation != t.catalog_incarnation
            || d.catalog_revision != q.scope.catalog_revision
        {
            return Err(err("Paimon publication belongs to another table"));
        }
        self.require_paimon_name(&d, schema.revision, &TableIdentity {
            tenant: t.tenant.clone(),
            catalog: t.catalog.clone(),
            schema: t.schema.clone(),
            table: t.table.clone(),
        }, cell.slot.as_ref().map_or(at, |slot| slot.reserved.index))?;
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
