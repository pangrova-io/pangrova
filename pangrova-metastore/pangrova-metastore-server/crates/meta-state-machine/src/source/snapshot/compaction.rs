// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::compaction::{Cell, Continuation};
use std::io;
impl SourceSnapshotContext<'_, '_> {
    fn compaction_record(&mut self, key: Vec<u8>) -> io::Result<(u64, Cell)> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("missing compaction peer"))?;
        if let SourceRelativeValue::Source(SourceCell::CompactionPage(peer)) = &row.value {
            return Ok((row.revision, (**peer).clone()));
        }
        Err(err("invalid compaction peer"))
    }
    fn compaction_predecessor(&mut self, next: &Continuation) -> io::Result<u64> {
        let mut id = next.id.clone();
        id.ordinal = next.previous;
        let (at, peer) = self.compaction_record(id.key(self.generation, None).map_err(err)?)?;
        if let Cell::Page { value, .. } = peer {
            if value.settled.is_some() && value.continuation().as_ref() == Some(next) {
                return Ok(at);
            }
        }
        Err(err("compaction predecessor mismatch"))
    }
    pub(super) fn check_compaction(&mut self, at: u64, cell: &Cell) -> io::Result<()> {
        match cell {
            Cell::Paimon(v) => self.check_paimon_compaction(at, v),
            Cell::Published(receipt) => {
                let id = &receipt.page;
                let (_, row) =
                    self.compaction_record(id.objects_key(self.generation, None).map_err(err)?)?;
                let Cell::Objects(parent, _) = row else {
                    return Err(err("missing publication ledger"));
                };
                let key = meta_protocol::source::maintenance::run_key(self.generation, &id.run)
                    .map_err(err)?;
                let record = self
                    .optional_record(key)?
                    .ok_or_else(|| err("missing published compaction"))?;
                let SourceRelativeValue::Source(SourceCell::TableMaintenance(original)) =
                    &record.value
                else {
                    return Err(err("invalid published run"));
                };
                let meta_protocol::source::maintenance::Cell::Run(run) = original.as_ref() else {
                    return Err(err("missing published run"));
                };
                let terminal = run
                    .terminal
                    .as_ref()
                    .ok_or_else(|| err("unfinished compaction publication"))?;
                let v = &receipt.projection;
                if record.revision != at
                    || terminal.state != 1
                    || run.table != id.table
                    || run.epoch != id.epoch
                    || parent.id != *id
                    || parent.input.tenant != v.table.tenant
                    || parent.input.catalog != v.table.catalog
                    || parent.input.catalog_incarnation != v.catalog_incarnation
                    || parent.input.principal != v.principal
                    || parent.input.authorization_revision != v.authorization_revision
                    || parent.iceberg().is_err()
                    || parent.input.head_revision + 1 != v.head_revision
                    || !parent.slots.iter().any(|s| {
                        s.uri == v.metadata_location
                            && s.state == 3
                            && s.version.as_ref() == Some(&v.metadata.version_id)
                            && s.digest == v.metadata.content_sha256
                    })
                    || terminal.details.get("iceberg_membership_sha256")
                        != Some(&meta_common::hex::encode_lower(&receipt.membership))
                    || terminal.details.get("iceberg_snapshot_id")
                        != Some(&v.snapshot_id.to_string())
                {
                    return Err(err("compaction publication differs from terminal receipt"));
                }
                Ok(())
            }
            Cell::Objects(row, admitted) => {
                let key = meta_protocol::source::maintenance::run_key(self.generation, &row.id.run)
                    .map_err(err)?;
                let entry = self
                    .optional_record(key)?
                    .ok_or_else(|| err("orphan object ledger"))?;
                let SourceRelativeValue::Source(SourceCell::TableMaintenance(original)) =
                    &entry.value
                else {
                    return Err(err("missing object ledger registration"));
                };
                let meta_protocol::source::maintenance::Cell::Run(run) = original.as_ref() else {
                    return Err(err("invalid object registration"));
                };
                if !run.worker
                    || run.run != row.id.run
                    || run.table != row.id.table
                    || run.epoch != row.id.epoch
                    || run.tenant != row.input.tenant
                    || run.actor != row.input.principal
                {
                    return Err(err("foreign compaction object ledger"));
                }
                if let Some(group) = &row.group {
                    let (_, first) = self.compaction_record(
                        row.admission()
                            .objects_key(self.generation, None)
                            .map_err(err)?,
                    )?;
                    let Cell::Objects(parent, time) = first else {
                        return Err(err("missing compaction admission"));
                    };
                    if !parent.same_parent(row) || time != *admitted {
                        return Err(err("changed Iceberg admission"));
                    }
                    let (_, page) =
                        self.compaction_record(row.id.key(self.generation, None).map_err(err)?)?;
                    let Cell::Page { value, .. } = page else {
                        return Err(err("missing output page"));
                    };
                    if value.attempts.get((group.number - row.id.ordinal) as usize)
                        != Some(&group.attempt)
                    {
                        return Err(err("changed output attempt"));
                    }
                }
                Ok(())
            }
            Cell::Expected(next) if self.compaction_predecessor(next)? == at => Ok(()),
            Cell::Inventory { page, digest } => {
                let (revision, peer) =
                    self.compaction_record(page.key(self.generation, None).map_err(err)?)?;
                if let Cell::Page { value, .. } = peer {
                    if value.inventories.contains(digest)
                        && ((value.settled.is_none() && revision == at)
                            || (value.settled.is_some() && revision > at))
                    {
                        return Ok(());
                    }
                }
                Err(err("orphan compaction inventory"))
            }
            Cell::Drains {
                page,
                chunk,
                digest,
            } => {
                let (rev, peer) =
                    self.compaction_record(page.key(self.generation, None).map_err(err)?)?;
                let Cell::Page { value, .. } = peer else {
                    return Err(err("orphan compaction drains"));
                };
                if (value.settled.is_some() && rev <= at) || (value.settled.is_none() && rev >= at)
                {
                    return Err(err("compaction drains out of order"));
                }
                let range = value
                    .drain_range(*chunk)
                    .ok_or_else(|| err("invalid compaction drain window"))?;
                let mut p = Vec::with_capacity(range.len() * 32);
                for i in range {
                    let key = page
                        .key(self.generation, Some(page.ordinal + i as u64))
                        .map_err(err)?;
                    let (rev, entry) = self.compaction_record(key)?;
                    let Cell::Stage(stage) = entry else {
                        return Err(err("missing drained stage"));
                    };
                    if rev >= at || !stage.matches(&value) {
                        return Err(err("unconfirmed stage"));
                    }
                    p.extend(stage.original.content_sha256)
                }
                if meta_common::digest::sha256(&p) != *digest {
                    return Err(err("compaction drains changed"));
                }
                Ok(())
            }
            Cell::Stage(stage) => {
                let (rev, page) =
                    self.compaction_record(stage.id.key(self.generation, None).map_err(err)?)?;
                if let Cell::Page { value, .. } = page {
                    if stage.matches(&value)
                        && ((value.settled.is_some() && rev > at)
                            || (value.settled.is_none() && rev < at))
                    {
                        return Ok(());
                    }
                }
                Err(err("orphan compaction stage"))
            }
            Cell::Page {
                value,
                previous,
                owner,
            } => {
                let key =
                    meta_protocol::source::maintenance::run_key(self.generation, &value.id.run)
                        .map_err(err)?;
                let run_row = self
                    .optional_record(key)?
                    .ok_or_else(|| err("orphan compaction page"))?;
                let SourceRelativeValue::Source(SourceCell::TableMaintenance(original)) =
                    &run_row.value
                else {
                    return Err(err("missing compaction registration"));
                };
                let meta_protocol::source::maintenance::Cell::Run(run) = original.as_ref() else {
                    return Err(err("invalid compaction registration"));
                };
                if !run.worker
                    || run.run != value.id.run
                    || run.table != value.id.table
                    || run.epoch != value.id.epoch
                    || run.fence() != owner.fence
                    || run.detail("compaction_owner_id") != owner.owner_id
                    || run.detail("compaction_owner_incarnation") != owner.owner_incarnation
                {
                    return Err(err("compaction page differs from registered run"));
                }
                for digest in &value.inventories {
                    let index = Cell::Inventory {
                        page: value.id.clone(),
                        digest: *digest,
                    };
                    let (_, actual) =
                        self.compaction_record(index.key(self.generation).map_err(err)?)?;
                    if actual != index {
                        return Err(err("compaction inventory reused across pages"));
                    }
                }
                if let Some(n) = previous {
                    let next = Continuation {
                        id: value.id.clone(),
                        plan: value.plan,
                        cursor: value.cursor,
                        previous: *n,
                    };
                    if self.compaction_predecessor(&next)? >= at {
                        return Err(err("invalid compaction order"));
                    }
                }
                if let Some(digest) = value.settled {
                    for chunk in 0..value.drain_chunks() {
                        let key = value.id.drain_key(self.generation, chunk).map_err(err)?;
                        let (rev, row) = self.compaction_record(key)?;
                        if rev >= at || !matches!(row, Cell::Drains { .. }) {
                            return Err(err("missing compaction drain window"));
                        }
                    }
                    let mut p = value.original.content_sha256.to_vec();
                    for i in 0..value.attempts.len() as u64 {
                        let key = value
                            .id
                            .key(self.generation, Some(value.id.ordinal + i))
                            .map_err(err)?;
                        let (rev, peer) = self.compaction_record(key)?;
                        let Cell::Stage(stage) = peer else {
                            return Err(err("compaction stage missing"));
                        };
                        if rev >= at || !stage.matches(value) {
                            return Err(err("compaction attempt mismatch"));
                        }
                        p.extend(stage.original.content_sha256)
                    }
                    if meta_common::digest::sha256(&p) != digest {
                        return Err(err("compaction settlement mismatch"));
                    }
                    if let Some(next) = value.continuation() {
                        let (rev, peer) = self
                            .compaction_record(next.id.key(self.generation, None).map_err(err)?)?;
                        match peer {
                            Cell::Expected(c) if c == next && rev == at => (),
                            Cell::Page {
                                value: v,
                                owner: o,
                                previous: n,
                            } if rev > at
                                && o == *owner
                                && n == Some(value.id.ordinal)
                                && next.matches(&v) =>
                            {
                                ()
                            }
                            _ => return Err(err("compaction cursor mismatch")),
                        }
                    }
                }
                Ok(())
            }
            _ => Err(err("invalid compaction reservation")),
        }
    }
}

impl SourceSnapshotContext<'_, '_> {
    fn check_paimon_compaction(
        &mut self,
        at: u64,
        value: &meta_protocol::source::compaction::paimon::Record,
    ) -> io::Result<()> {
        use meta_protocol::source::{
            compaction::{
                objects::Phase,
                paimon::{part_key, Evidence},
                uuid,
            },
            maintenance,
            paimon::{publication as model, schema_key, PaimonCell},
        };
        let g = self.generation;
        let id = &value.id;
        let (bound, Cell::Objects(parent, _)) =
            self.compaction_record(id.objects_key(g, None).map_err(err)?)?
        else {
            return Err(err("Paimon compaction missing its original ledger"));
        };
        if parent.id != *id
            || parent.group.is_some()
            || parent.fingerprint != value.fingerprint
            || parent.input.snapshot_id != value.parent_snapshot
            || !matches!(parent.phase, Phase::Writing | Phase::Sealed(_))
        {
            return Err(err("Paimon source or original admission changed"));
        }
        if matches!(value.value, Evidence::Chunk(..)) {
            return Ok(());
        }
        let (sealed, Cell::Paimon(candidate)) =
            self.compaction_record(part_key(g, id, 0).map_err(err)?)?
        else {
            return Err(err("Paimon compaction without a sealed original"));
        };
        let Evidence::Seal(commit) = &candidate.value else {
            return Err(err("invalid Paimon seal"));
        };
        if sealed != bound
            || candidate.id != *id
            || candidate.parent_snapshot != value.parent_snapshot
            || parent.phase != Phase::Sealed(candidate.digest().map_err(err)?)
            || candidate.fingerprint != value.fingerprint
        {
            return Err(err("Paimon compaction preparation changed"));
        }
        match &value.value {
            Evidence::Object(object)
                if at == sealed
                    && commit
                        .slots
                        .contains(&model::slot_id(object.scope_sha256, &object.object_key)) =>
            {
                Ok(())
            }
            Evidence::Seal(_) if at == sealed => {
                let SourceCell::Paimon(schema) =
                    self.source(schema_key(g, id.table).map_err(err)?)?
                else {
                    return Err(err("missing Paimon compaction schema"));
                };
                let PaimonCell::Schema(d, ..) = *schema else {
                    return Err(err("invalid Paimon compaction schema"));
                };
                let records = crate::source::apply::compaction::paimon::closure(
                    g,
                    &d.identity(),
                    &parent,
                    value,
                    |key| {
                        let Some(row) = self.optional_record(key)? else {
                            return Ok(None);
                        };
                        if row.revision >= sealed {
                            return Ok(None);
                        }
                        match row.value {
                            SourceRelativeValue::Source(v) => Ok(Some(v)),
                            _ => Ok(None),
                        }
                    },
                )?
                .ok_or_else(|| err("Paimon sealed inventory mismatch"))?;
                for object in records {
                    let (n, Cell::Paimon(proof)) =
                        self.compaction_record(object.key(g).map_err(err)?)?
                    else {
                        return Err(err("missing Paimon compaction output"));
                    };
                    if n != sealed || *proof != object {
                        return Err(err("Paimon compaction output mismatch"));
                    }
                }
                Ok(())
            }
            Evidence::Accepted(published, reference) if sealed < at && published == commit => {
                let key = maintenance::run_key(g, &id.run).map_err(err)?;
                let row = self
                    .optional_record(key)?
                    .ok_or_else(|| err("missing terminal Paimon run"))?;
                let SourceRelativeValue::Source(SourceCell::TableMaintenance(run)) = row.value
                else {
                    return Err(err("invalid Paimon run"));
                };
                let maintenance::Cell::Run(run) = *run else {
                    return Err(err("invalid Paimon terminal"));
                };
                let terminal = run
                    .terminal
                    .ok_or_else(|| err("unfinished Paimon maintenance"))?;
                let hex = meta_common::hex::encode_lower;
                let expected = format!(
                    "paimon-publication-v1:{}:{}:{}:{}:{}",
                    uuid(&reference.0),
                    hex(&value.fingerprint),
                    hex(&commit.request_sha256),
                    hex(&commit
                        .membership
                        .ok_or_else(|| err("absent Paimon membership"))?),
                    commit.slots.len()
                );
                let SourceCell::PaimonPointer(pointer) =
                    self.source(model::head_key(g, &id.table).map_err(err)?)?
                else {
                    return Err(err("missing current Paimon version"));
                };
                if pointer.snapshot <= value.parent_snapshot
                    || row.revision != at
                    || terminal.state != 1
                    || terminal.after != expected
                    || terminal.details.get("paimon_compaction_fingerprint")
                        != Some(&hex(&value.fingerprint))
                    || terminal.details.get("paimon_reference") != Some(&uuid(&reference.0))
                {
                    return Err(err("Paimon maintenance terminal mismatch"));
                }
                Ok(())
            }
            _ => Err(err("invalid Paimon maintenance evidence")),
        }
    }
}
