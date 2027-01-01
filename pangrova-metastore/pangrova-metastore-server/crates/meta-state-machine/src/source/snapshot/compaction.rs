// SPDX-License-Identifier: Apache-2.0
use super::{err, SourceCell, SourceRelativeValue, SourceSnapshotContext};
use meta_protocol::source::compaction::{Cell, Continuation};
use std::io;
mod lance;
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
            Cell::Lance(row) => self.check_lance_part(at,row),
            Cell::LancePublished(row) => self.check_lance_members(at,row),
            Cell::Counts(m)=>{
                let (same,Cell::Stage(stage))=self.compaction_record(m.id.key(self.generation,Some(m.group)).map_err(err)?)?
                    else{return Err(err("missing measured Paimon worker stage"));};
                let (_,Cell::Page{value,..})=self.compaction_record(m.id.key(self.generation,None).map_err(err)?)?
                    else{return Err(err("missing measured Paimon original page"));};
                if at!=same || !m.binds(&stage) || m.group<m.id.ordinal || value.inventories.get((m.group-m.id.ordinal)as usize)!=Some(&m.inventory){
                    return Err(err("Paimon measured report differs from original task"));
                }
                Ok(())
            }
            Cell::Prepared(page) => {
                use meta_protocol::source::compaction::preparation;
                let (pr,status)=self.compaction_record(preparation::key(self.generation,&page.id,true).map_err(err)?)?;
                let Cell::Prefix(prefix)=status else{return Err(err("missing original prepared prefix"));};
                if pr<at || prefix.plan!=page.plan || self.optional_record(page.id.key(self.generation,None).map_err(err)?)?
                        .is_some_and(|r| !matches!(&r.value, SourceRelativeValue::Source(SourceCell::CompactionPage(c)) if matches!(c.as_ref(),Cell::Expected(_)))) {
                    return Err(err("invalid unissued original prepared page"));
                }
                if let Some(cursor)=page.next {
                    let mut id=page.id.clone();id.ordinal+=page.inventories.len() as u64;
                    if prefix.next_ordinal!=id.ordinal || prefix.next!=Some(cursor) {
                        let (_,after)=self.compaction_record(preparation::key(self.generation,&id,false).map_err(err)?)?;
                        if !matches!(after,Cell::Prepared(next) if next.id==id && next.cursor==cursor && next.plan==page.plan)
                            {return Err(err("missing next original prepared page"));}
                    }
                } else if prefix.next.is_some() || prefix.next_ordinal != page.id.ordinal + page.inventories.len() as u64 {
                    return Err(err("prepared terminal differs from sealed prefix"));
                }
                Ok(())
            }
            Cell::Prefix(prefix) => {
                use meta_protocol::source::compaction::{preparation,objects::Phase};
                let (admitted,row)=self.compaction_record(prefix.first.objects_key(self.generation,None).map_err(err)?)?;
                if admitted>at && prefix.next.is_some() || !matches!(row, Cell::Objects(ledger,_) if ledger.id==prefix.first && ledger.group.is_none() && ledger.phase!=Phase::Iceberg && !ledger.phase.lance())
                        {return Err(err("no original Paimon plan enrollment"));}
                let key=if prefix.issued>0 {prefix.first.key(self.generation,None)} else {preparation::key(self.generation,&prefix.first,false)}.map_err(err)?;
                let (_,first)=self.compaction_record(key)?;
                if match first {Cell::Page{value,..} => value.plan!=prefix.plan || prefix.issued==0,
                    Cell::Prepared(value)=>value.plan!=prefix.plan || prefix.issued!=0,_=>true} {
                    return Err(err("prepared first page differs from prefix"));
                }
                let mut last=prefix.first.clone();last.ordinal=prefix.last_ordinal;
                let key=if prefix.pages==prefix.issued {last.key(self.generation,None)} else {preparation::key(self.generation,&last,false)}.map_err(err)?;
                let (_,tail)=self.compaction_record(key)?;
                let (ordinal,plan,next,count)=match tail {
                    Cell::Page{value,..} if prefix.pages==prefix.issued => (value.id.ordinal,value.plan,value.next,value.attempts.len()),
                    Cell::Prepared(value) if prefix.pages!=prefix.issued => (value.id.ordinal,value.plan,value.next,value.inventories.len()),
                    _=>return Err(err("missing original prepared tail"))
                };
                if prefix.last_ordinal!=ordinal || prefix.plan!=plan || prefix.next!=next || ordinal.checked_add(count as u64)!=Some(prefix.next_ordinal) {
                    return Err(err("original prepared tail differs from prefix"));
                }
                Ok(())
            }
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
                if row.group.is_none() && row.phase.lance() && run.terminal.is_some() {
                    self.check_lance_exit(entry.revision, run, row)?;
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
        if let Evidence::Retired(fence,claim)=value.value {
            let SourceCell::TableMaintenance(index)=self.source(maintenance::Cell::Worker(id.run,None).key(g).map_err(err)?)?
                else{return Err(err("absent original Paimon retirement index"));};
            let SourceCell::TableMaintenance(history)=self.source(maintenance::run_key(g,&id.run).map_err(err)?)?
                else{return Err(err("absent original Paimon retirement history"));};
            let maintenance::Cell::Run(run)=*history else{return Err(err("invalid Paimon maintenance history"));};
            let (_,Cell::Prefix(prefix))=self.compaction_record(meta_protocol::source::compaction::preparation::key(g,id,true).map_err(err)?)?
                else{return Err(err("retired Paimon prefix missing"));};
            let mut tail=id.clone();tail.ordinal=prefix.last_ordinal;
            let (_,Cell::Page{value:last,..})=self.compaction_record(tail.key(g,None).map_err(err)?)?
                else{return Err(err("retired Paimon original stages missing"));};
            let mut attempt=b"PANGROVA-ICEBERG-RECOVERY-V1\0".to_vec();attempt.extend(id.run);attempt.extend(fence.to_be_bytes());
            if bound>=at || !matches!(parent.phase,Phase::Writing) || !parent.slots.is_empty() || fence<=run.fence()
                || claim.epoch<=run.epoch || claim.attempt!=meta_common::digest::sha256(&attempt)[..16]
                || !matches!(*index,maintenance::Cell::Worker(id2,Some(f)) if id2==id.run && fence==f)
                || !run.terminal.as_ref().is_some_and(crate::source::maintenance::paimon_abandoned)
                || prefix.first!=*id || prefix.next.is_some() || prefix.pages!=prefix.issued
                || last.id!=tail || last.plan!=prefix.plan || last.next.is_some() || last.settled.is_none() || last.attempts.is_empty(){
                return Err(err("inconsistent retired Paimon source or successor"));
            }
            // A snapshotted partial metadata proposal cannot coexist with retirement.
            for n in 0..=86 {if self.optional_raw(&part_key(g,id,n).map_err(err)?)?.is_some(){return Err(err("retired Paimon metadata contains a proposal"));}}
            return Ok(());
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
                // Pre-prefix snapshots never asserted publication counters. Never invent counts for historical data.
                if self.optional_raw(&meta_protocol::source::compaction::preparation::key(g,id,true).map_err(err)?)?.is_some()
                    || terminal.details.contains_key("compaction_publication_metrics_version"){
                    let measured=crate::source::apply::compaction::paimon::stage_totals(g,id,|key|{
                        let (_,c)=self.compaction_record(key)?; Ok(Some(c))
                    })?.ok_or_else(||err("Paimon terminal has no exact stage metrics"))?;
                    if terminal.details.get("compaction_publication_metrics_version").map(String::as_str)!=Some("1")
                            || terminal.details.get("compaction_publication_input_files")!=Some(&measured.0.to_string())
                            || terminal.details.get("compaction_publication_output_files")!=Some(&measured.1.to_string()){
                        return Err(err("Paimon terminal changed its original Worker counts"));
                    }
                }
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
