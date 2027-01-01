// SPDX-License-Identifier: Apache-2.0
//! Rebuild DATA from accepted input versions, exact settled stages and the
//! observer bitmap. A current head alone cannot vouch for retired generations.
use super::*;
use crate::source::apply::compaction::lance::{intent, membership};
use meta_common::hex::encode_lower;
use meta_protocol::{
    object::ImmutableObjectRef,
    source::{
        compaction::{
            PageId,
            lance::{self, Published, Record, Value},
            objects::Phase,
            uuid,
        },
        maintenance, ordinary,
    },
};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn check_lance_exit(
        &mut self,
        revision: u64,
        run: &maintenance::Run,
        root: &meta_protocol::source::compaction::objects::Ledger,
    ) -> io::Result<()> {
        let id = &root.id;
        let g = self.generation;
        let success = run.terminal.as_ref().is_some_and(|t| t.state == 1);
        for role in [1u8, 2] {
            let raw =
                self.optional_record(lance::part_key(g, id, u32::from(role)).map_err(err)?)?;
            let issue = if let Some(original) = raw {
                if original.revision >= revision {
                    return Err(err("late Lance finalization"));
                }
                let SourceRelativeValue::Source(SourceCell::CompactionPage(cell)) = original.value
                else {
                    return Err(err("invalid Lance role"));
                };
                let Cell::Lance(part) = *cell else {
                    return Err(err("invalid Lance assignment"));
                };
                match (role, part.value) {
                    (1, Value::Producer(v)) | (2, Value::Observer(v)) => Some(v),
                    _ => return Err(err("foreign Lance assignment")),
                }
            } else {
                None
            };
            if !crate::source::apply::compaction::lance::custody::safe_to_finish(
                (g, revision),
                run,
                root,
                role,
                issue.as_deref(),
                success,
                |k| self.optional_raw(&k),
            )? {
                return Err(err(
                    "Lance maintenance terminated before the original Worker exited",
                ));
            }
        }
        Ok(())
    }

    fn lance_part(&mut self, id: &PageId, role: u32) -> io::Result<(u64, Value)> {
        let (at, Cell::Lance(part)) =
            self.compaction_record(lance::part_key(self.generation, id, role).map_err(err)?)?
        else {
            return Err(err("missing Lance assignment"));
        };
        if part.id != *id || u32::from(part.part()) != role {
            return Err(err("foreign Lance assignment"));
        }
        Ok((at, part.value))
    }

    pub(super) fn check_lance_part(&mut self, at: u64, row: &Record) -> io::Result<()> {
        let id = &row.id;
        let g = self.generation;
        let (stamp, Cell::Objects(root, started)) =
            self.compaction_record(id.objects_key(g, None).map_err(err)?)?
        else {
            return Err(err("missing original Lance compaction"));
        };
        let (reserved, Value::Reserve(reserve)) = self.lance_part(id, 0)? else {
            return Err(err("missing Lance reserve"));
        };
        if !root.phase.lance()
            || root.id != *id
            || root.group.is_some()
            || reserve.admission != root.fingerprint
            || started != reserve.started
            || at < reserved
        {
            return Err(err("changed Lance reservation"));
        }
        match &row.value {
            Value::Reserve(_) => {
                let (page_at, Cell::Page { value, .. }) =
                    self.compaction_record(id.key(g, None).map_err(err)?)?
                else {
                    return Err(err("missing Lance page"));
                };
                if value.plan != root.fingerprint || value.settled.is_none() || page_at >= reserved
                {
                    return Err(err("unsettled Lance reservation"));
                }
            }
            Value::Producer(p) | Value::Observer(p) => {
                if at <= reserved || (p.joined.is_some() && root.slots.len() != 2) {
                    return Err(err("misordered Lance assignment"));
                }
                if row.part() == 2 {
                    let (issued, Value::Producer(producer)) = self.lance_part(id, 1)? else {
                        return Err(err("missing Lance producer"));
                    };
                    if issued >= at
                        || producer.joined.is_none()
                        || producer.pair != p.pair
                        || producer.invocation == p.invocation
                    {
                        return Err(err("Lance observer lacks original producer"));
                    }
                }
            }
            Value::Adopt(v) => {
                let (seen, Value::Observer(observer)) = self.lance_part(id, 2)? else {
                    return Err(err("missing Lance observer"));
                };
                let joined = observer
                    .joined
                    .as_ref()
                    .ok_or_else(|| err("unjoined Lance observer"))?;
                let (written, Cell::LancePublished(last)) = self.compaction_record(
                    lance::published_key(g, id.table, &uuid(&id.run)).map_err(err)?,
                )?
                else {
                    return Err(err("missing Lance publication"));
                };
                if seen >= at
                    || stamp != at
                    || at != written
                    || last.id != *id
                    || !matches!(root.phase, Phase::LanceSealed(_))
                    || v.observed != joined.digest
                    || joined.closure.as_ref() != Some(&v.closure)
                    || v.intent != reserve.intent
                    || last.retained != v.closure.retained
                    || last.membership != v.closure.membership
                {
                    return Err(err("changed Lance observer closure"));
                }
            }
        }
        Ok(())
    }

    pub(super) fn check_lance_members(&mut self, at: u64, p: &Published) -> io::Result<()> {
        let id = &p.id;
        let g = self.generation;
        let table = id.table;
        let execution = uuid(&id.run);
        let (idx, h) = self.native_projection(table, &execution, at)?;
        let reverse = self
            .optional_record(idx.key(g).map_err(err)?)?
            .ok_or_else(|| err("missing compacted version"))?;
        if reverse.revision != at
            || !matches!(reverse.value,SourceRelativeValue::Source(SourceCell::LanceVersion(v)) if v==idx)
            || h != p.head
            || self
                .optional_record(ordinary::publication_key(g, &execution).map_err(err)?)?
                .is_some()
            || self
                .optional_record(
                    meta_protocol::source::lance::official_btree::claim::Ledger::lookup_key(
                        g, table, &execution,
                    )
                    .map_err(err)?,
                )?
                .is_some()
        {
            return Err(err("Lance run no longer uniquely owns its version"));
        }
        let registration = self
            .optional_record(maintenance::run_key(g, &id.run).map_err(err)?)?
            .ok_or_else(|| err("missing Lance registration"))?;
        let SourceRelativeValue::Source(SourceCell::TableMaintenance(cell)) = registration.value
        else {
            return Err(err("foreign Lance registration"));
        };
        let maintenance::Cell::Run(run) = *cell else {
            return Err(err("invalid Lance maintenance record"));
        };
        let finished = run
            .terminal
            .as_ref()
            .ok_or_else(|| err("unfinished Lance publication"))?;
        let (closed, Value::Adopt(v)) = self.lance_part(id, 3)? else {
            return Err(err("missing Lance adoption"));
        };
        let (stamp, Cell::Objects(root, _)) =
            self.compaction_record(id.objects_key(g, None).map_err(err)?)?
        else {
            return Err(err("missing Lance final pair"));
        };
        let (_, Value::Reserve(reserve)) = self.lance_part(id, 0)? else {
            return Err(err("missing Lance original"));
        };
        let [tx, manifest] = root.slots.as_slice() else {
            return Err(err("incomplete Lance metadata"));
        };
        let receipt = h
            .ordinary
            .as_ref()
            .ok_or_else(|| err("missing Lance metadata"))?;
        if stamp != at
            || closed != at
            || registration.revision != at
            || finished.state != 1
            || finished.after != v.after
            || finished.details.get("lance_compaction_membership") != Some(&encode_lower(&v.intent))
            || receipt.fingerprint != v.intent
            || receipt.payload_sha256 != v.payload
            || h.rows != v.rows
            || receipt.transaction != membership::object(&h.source, tx)?
            || receipt.manifest != membership::object(&h.source, manifest)?
            || root.input.head_sha256 != p.parent
            || root.input.head_revision.checked_add(1) != Some(h.head_revision)
            || root.input.snapshot_id.checked_add(1) != Some(h.version)
            || root.root != h.source.dataset_uri
            || root.scope != h.source.exact_storage_scope_sha256
        {
            return Err(err("changed Lance publication metadata"));
        }
        let mut files = Vec::new();
        let mut prior = None;
        for version in 1..h.version {
            let SourceCell::LanceVersion(index) =
                self.source(ordinary::version_key(g, table, version).map_err(err)?)?
            else {
                return Err(err("missing Lance parent version"));
            };
            let key = ordinary::publication_key(g, &index.execution).map_err(err)?;
            if let Some(row) = self.optional_record(key)? {
                let SourceRelativeValue::Source(SourceCell::LancePublication(append)) = row.value
                else {
                    return Err(err("foreign Lance append"));
                };
                if append.source != h.source
                    || ordinary::Version::accepted(&append).map_err(err)? != index
                    || row.revision >= at
                {
                    return Err(err("changed Lance parent append"));
                }
                let proof = append.root().map_err(err)?;
                let mut old = h.clone();
                old.version = version;
                old.head_revision = version + 1;
                old.rows = append.original.rows;
                old.ordinary = Some(Box::new(proof));
                prior = Some(old);
                for winner in &append.original.winners {
                    let SourceCell::LanceOrdinarySlot(tx) =
                        self.source(ordinary::key(g, &winner.seal, 0).map_err(err)?)?
                    else {
                        return Err(err("missing Lance transaction"));
                    };
                    if tx.issue.empty {
                        continue;
                    }
                    let mut index = 1;
                    let mut tail = 1;
                    while index <= tail {
                        let SourceCell::LanceOrdinarySlot(slot) =
                            self.source(ordinary::key(g, &winner.seal, index).map_err(err)?)?
                        else {
                            return Err(err("missing Lance DATA"));
                        };
                        if index == 1 {
                            tail = slot.tail;
                        }
                        let ordinary::Phase::Verified(file) = &slot.phase else {
                            return Err(err("unverified Lance DATA"));
                        };
                        if !tx.owns(&slot)
                            || files.len() >= 256
                            || slot.issue.index != index
                            || tail == 0
                            || tail > tx.issue.allocation.files
                        {
                            return Err(err("wrong Lance DATA owner or coverage"));
                        }
                        files.push(file.clone());
                        index += 1;
                    }
                }
            } else {
                let (rev, Cell::LancePublished(earlier)) = self.compaction_record(
                    lance::published_key(g, table, &index.execution).map_err(err)?,
                )?
                else {
                    return Err(err("unknown prior Lance generation"));
                };
                if rev >= at || earlier.head.source != h.source || earlier.head.version != version {
                    return Err(err("changed prior Lance generation"));
                }
                files = self.lance_data(&earlier, &files)?.0;
                prior = Some(earlier.head);
            }
        }
        let parent = prior.ok_or_else(|| err("missing parent generation"))?;
        let (next, added) = self.lance_data(p, &files)?;
        if parent.rows != h.rows
            || parent
                .ordinary
                .as_ref()
                .is_none_or(|original| original.fingerprint != p.parent)
            || intent(&parent, &root, &reserve)? != v.intent
            || added != v.outputs
            || files.len() as u64 + added - next.len() as u64 != v.inputs
        {
            return Err(err("changed Lance parent, intent or file counts"));
        }
        Ok(())
    }

    fn lance_data(
        &mut self,
        p: &Published,
        before: &[ImmutableObjectRef],
    ) -> io::Result<(Vec<ImmutableObjectRef>, u64)> {
        let g = self.generation;
        let (_, Cell::Objects(root, _)) =
            self.compaction_record(p.id.objects_key(g, None).map_err(err)?)?
        else {
            return Err(err("missing Lance settled roster"));
        };
        let (groups, outputs) = membership::outputs(g, &root, &p.head.source, |k| {
            self.compaction_record(k).map(|(_, cell)| Some(cell))
        })?
        .ok_or_else(|| err("incomplete Lance settled roster"))?;
        let added = outputs.len() as u64;
        let files = membership::combine(before, &p.retained, outputs)
            .ok_or_else(|| err("invalid Lance retained bitmap"))?;
        if groups != p.groups
            || files.len() as u64 != p.members
            || membership::digest(&p.head.source, &files)? != p.membership
        {
            return Err(err("changed Lance DATA membership"));
        }
        Ok((files, added))
    }
}
