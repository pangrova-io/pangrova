// SPDX-License-Identifier: Apache-2.0
//! Reject missing, renamed, reused or torn generation links before activating a snapshot.
use super::{SourceRelativeValue, SourceSnapshotContext, err};
use meta_protocol::source::materialization::{
    Attempt, Declaration, Deferral, MaterializationCell as Cell, SeedSlot, capture_key, clock_key,
    refresh_key, seed_key, retained_source_prefix, RetainedRole, RetainedSourceUse, Refresh,
};
use std::io;

impl SourceSnapshotContext<'_, '_> {
    fn publication_row(&mut self, key: Vec<u8>) -> io::Result<(u64, Cell)> {
        let row = self
            .optional_record(key)?
            .ok_or_else(|| err("orphaned materialization"))?;
        let SourceRelativeValue::Materialization(value) = row.value else {
            return Err(err("materialization relation changed kind"));
        };
        Ok((row.revision, value))
    }

    fn check_attempt(&mut self, revision: u64, expected: Attempt) -> io::Result<()> {
        let key = expected.key(self.generation).map_err(err)?;
        if self.publication_row(key)? != (revision, Cell::Attempt(Box::new(expected))) {
            return Err(err("missing or changed refresh history"));
        }
        Ok(())
    }

    fn check_deferral(
        &mut self,
        row: &Declaration,
        successor: Option<[u8; 16]>,
        at: meta_protocol::command::InstantValue,
        revision: u64,
    ) -> io::Result<()> {
        if let Some(expected) = Deferral::retiring(row, successor, at) {
            let key = expected.key(self.generation).map_err(err)?;
            if self.publication_row(key)? != (revision, Cell::Deferral(Box::new(expected))) {
                return Err(err("missing or changed generation deferral"));
            }
        }
        Ok(())
    }

    fn check_active(&mut self, row: &Declaration, revision: u64) -> io::Result<()> {
        if let Some(active) = &row.active {
            let key = capture_key(self.generation, &active.id).map_err(err)?;
            let (at, Cell::Capture(capture)) = self.publication_row(key)? else {
                return Err(err("missing generation capture"));
            };
            if at > revision || !capture.matches(row, at) {
                return Err(err("torn materialization capture"));
            }
        }
        Ok(())
    }

    /// An unconsumed upload has exactly two private claims and no visible native
    /// rows. This remains true even if the query expires or its owner is revoked.
    fn check_seed(&mut self, revision: u64, slot: &SeedSlot) -> io::Result<()> {
        use meta_protocol::managed::iceberg::{table_root_key, table_uuid_key};
        let g = self.generation;
        let seed = &slot.seed;
        let row = &seed.prepared;
        let last = slot
            .cuts
            .verified_cut()
            .or(slot.cuts.ack_cut())
            .or(slot.cuts.start_cut())
            .unwrap_or(slot.reserved);
        if last.index != revision {
            return Err(err("materialization seed cut changed"));
        }
        for claim in seed.claims() {
            let key = claim.key(g).map_err(err)?;
            if self.publication_row(key)? != (slot.reserved.index, Cell::SeedClaim(claim)) {
                return Err(err("materialization seed claim mismatch"));
            }
        }
        for key in [
            seed.prepared_key(g),
            table_uuid_key(g, row.table_uuid),
            table_root_key(g, &row.location),
            refresh_key(g, &seed.request.owner.execution_id),
            capture_key(g, &seed.generation()),
            seed.publication().generation_key(g),
        ] {
            if self.optional_record(key.map_err(err)?)?.is_some() {
                return Err(err(
                    "unconsumed materialization seed has a published identity",
                ));
            }
        }
        Ok(())
    }

    fn check_retained_target(&mut self,refresh:&Refresh,seal:Option<[u8;32]>,published:bool,revision:u64)->io::Result<()> {
        let Some(seal)=seal else{return Ok(())};
        let mut key=retained_source_prefix(self.generation,&refresh.request.owner.execution_id).map_err(err)?;
        key.push(RetainedRole::Target as u8);
        let (at,Cell::RetainedSource(row))=self.publication_row(key)? else{return Err(err("refresh lost original retained source"))};
        if row.original_digest().map_err(err)?!=seal || row.owner!=refresh.request.owner || row.acceptance!=refresh.request.acceptance
            || row.subject!=refresh.request.identity.subject||row.incarnation!=refresh.request.identity.incarnation
            || refresh.request.identity.sources.as_slice()!=[row.source.clone().into()]||refresh.source_heads.as_slice()!=[row.head_revision]
            || (if published{row.held_at.index>=revision}else{row.held_at.index!=revision})
            || (row.released.is_none()&&at!=row.held_at.index) {
            return Err(err("refresh changed original retained source"));
        }
        Ok(())
    }

    fn check_retained_source(&mut self,revision:u64,row:&RetainedSourceUse)->io::Result<()> {
        let g=self.generation;
        // No historical role or source vector is invented until the actual
        // incremental planner persists its own original before/base evidence.
        if row.role!=RetainedRole::Target{return Err(err("unsupported retained source role"))}
        let hold=row.hold().map_err(err)?;
        let hold_key=hold.key(g).map_err(err)?;
        if row.released.is_some(){
            if self.optional_record(hold_key)?.is_some(){return Err(err("released retained source has reverse hold"));}
        } else if self.publication_row(hold_key)?!=(revision,Cell::RetainedHold(Box::new(hold))){return Err(err("retained source lacks its original reverse hold"));}
        let key=refresh_key(g,&row.owner.execution_id).map_err(err)?;
        let (at,refresh,seal,origin,published)=if self.optional_record(key.clone())?.is_some(){
            let (at,Cell::Refresh{original,retained_target_sha256,history_origin,..})=self.publication_row(key)? else{return Err(err("retained source original freeze changed"))};
            (at,*original,retained_target_sha256,history_origin,false)
        }else{
            let (at,Cell::Capture(capture))=self.publication_row(capture_key(g,&row.attempt()).map_err(err)?)? else{return Err(err("retained source original capture missing"))};
            (at,capture.refresh,capture.retained_target_sha256,capture.history_origin,true)
        };
        let Some(origin)=origin else{return Err(err("retained source original definition cut missing"))};
        if origin.definition_revision!=row.definition_revision || seal!=Some(row.original_digest().map_err(err)?) {
            return Err(err("retained source primary original commitment changed"));
        }
        self.check_retained_target(&refresh,seal,published,at)
    }

    pub(super) fn check_materialization(&mut self, revision: u64, cell: &Cell) -> io::Result<()> {
        match cell {
            Cell::Dependency(link)=>{
                use meta_protocol::source::materialization::head_key;
                let g=self.generation;let downstream=&link.fact.downstream;let upstream=&link.fact.upstream;
                if self.publication_row(link.counterpart().key(g).map_err(err)?)?!=(revision,Cell::Dependency(Box::new(link.counterpart()))) {
                    return Err(err("torn logical dependency index"));
                }
                let (_,Cell::Declared(downstream_row))=self.publication_row(head_key(g,&downstream.catalog_incarnation,&downstream.name).map_err(err)?)? else{return Err(err("dependency downstream missing"))};
                let (_,Cell::Declared(upstream_row))=self.publication_row(head_key(g,&upstream.catalog_incarnation,&upstream.name).map_err(err)?)? else{return Err(err("dependency upstream missing"))};
                if downstream_row.identity.incarnation!=downstream.incarnation||upstream_row.identity.incarnation!=upstream.incarnation
                    ||!downstream_row.identity.sources.iter().filter_map(|v|v.logical()).any(|v|v.original()==*upstream){return Err(err("dependency incarnation changed"));}
                let (_,Cell::Schedule(downstream_schedule))=self.publication_row(meta_protocol::source::materialization::schedule_key(g,&downstream.name.tenant,&downstream.incarnation).map_err(err)?)? else{return Err(err("dependency downstream schedule missing"))};
                let (_,Cell::Schedule(upstream_schedule))=self.publication_row(meta_protocol::source::materialization::schedule_key(g,&upstream.name.tenant,&upstream.incarnation).map_err(err)?)? else{return Err(err("dependency upstream schedule missing"))};
                if downstream_schedule.definition_revision!=revision||upstream_schedule.definition_revision!=link.upstream_definition_revision{return Err(err("changed original dependency definition cut"));}
            }
            Cell::RetainedSource(row)=>self.check_retained_source(revision,row)?,
            Cell::RetainedHold(hold)=>{
                let mut key=retained_source_prefix(self.generation,&hold.execution).map_err(err)?;key.push(hold.role as u8);
                let (at,Cell::RetainedSource(row))=self.publication_row(key)? else{return Err(err("orphaned retained source hold"))};
                if at!=revision||row.released.is_some()||row.hold().map_err(err)?!=**hold{return Err(err("retained source reverse identity changed"))}
            }
            Cell::Reader(row) => {
                if row.intent.publication_revision >= revision {
                    return Err(err(
                        "materialization reader precedes its original publication cut",
                    ));
                }
                if let Some(hold) = row.hold(revision).map_err(err)? {
                    if self.publication_row(hold.key(self.generation).map_err(err)?)?
                        != (revision, Cell::ReaderHold(Box::new(hold.clone())))
                    {
                        return Err(err("materialization reader lacks the generation hold"));
                    }
                    let key = capture_key(self.generation, &hold.generation).map_err(err)?;
                    let (at, Cell::Capture(capture)) = self.publication_row(key)? else {
                        return Err(err("materialization reader lacks its original capture"));
                    };
                    let meta_protocol::source::materialization::ReaderSelection::Pinned(expected) =
                        &row.selection
                    else {
                        return Err(err("materialization reader hold has no generation"));
                    };
                    let super::SourceCell::ManagedIcebergTable(table) =
                        self.source(capture.table_key(self.generation).map_err(err)?)?
                    else {
                        return Err(err("materialization reader physical table missing"));
                    };
                    let key = meta_protocol::source::publication::source_head_identity_key(
                        self.generation,
                        &table.table_identity(),
                        &table.catalog_incarnation,
                    )
                    .map_err(err)?;
                    let super::SourceCell::IcebergHead(native) = self.source(key)? else {
                        return Err(err("materialization reader native head missing"));
                    };
                    let exact = meta_protocol::source::materialization::ReaderGeneration::select(
                        &capture, &table, &native,
                    )
                    .map_err(err)?;
                    if at != expected.generation_revision
                        || capture.refresh.request.revision != row.intent.authorization_revision
                        || capture.declaration.identity.name != row.intent.logical
                        || capture.declaration.identity.subject != row.intent.subject
                        || &exact != expected.as_ref()
                    {
                        return Err(err(
                            "materialization reader differs from its immutable capture",
                        ));
                    }
                }
            }
            Cell::Bootstrap(claim) => {
                let key = claim.original_create.identity.key(self.generation).map_err(err)?;
                let (at, Cell::Declared(row)) = self.publication_row(key)? else {
                    return Err(err("original CREATE declaration missing"));
                };
                if at != revision || at != claim.definition_revision
                    || row.epoch != 0 || row.suspended || row.active.is_some()
                    || row.identity != claim.original_create.identity
                    || row.original.content_sha256 != claim.definition_sha256
                {
                    return Err(err("original CREATE bootstrap claim differs from declaration"));
                }
            }
            Cell::Schedule(record) => {
                use meta_protocol::source::materialization::{SchedulePhase, head_key};
                let key = if record.phase == SchedulePhase::Retired {
                    meta_protocol::source::materialization::retired_key(
                        self.generation,
                        &record.incarnation,
                    )
                    .map_err(err)?
                } else {
                    head_key(self.generation, &record.catalog_incarnation, &record.name)
                        .map_err(err)?
                };
                let (at, declaration) = self.publication_row(key)?;
                let row = match declaration {
                    Cell::Retired(row) if record.phase == SchedulePhase::Retired => row,
                    Cell::Declared(row) if record.phase != SchedulePhase::Retired => row,
                    _ => return Err(err("materialization schedule declaration missing")),
                };
                if record.definition_revision > at
                    || record.name != row.identity.name
                    || record.catalog_incarnation != row.identity.catalog_incarnation
                    || record.incarnation != row.identity.incarnation
                    || record.object_epoch != row.epoch
                    || record.generation != row.active.as_ref().map(|v| v.id)
                    || record.last_success != row.active.as_ref().map(|v| v.published_at)
                    || row
                        .target_lag_override_ms
                        .is_some_and(|lag| record.target_lag_ms != Some(lag))
                    || record.phase != SchedulePhase::Retired
                        && (record.phase == SchedulePhase::Suspended) != row.suspended
                {
                    return Err(err("materialization schedule differs from its declaration"));
                }
                if let Some(lease) = &record.lease {
                    if lease.occurrence > self.clock {
                        return Err(err(
                            "materialization scheduled occurrence ahead of snapshot",
                        ));
                    }
                }
            }
            Cell::ReaderHold(hold) => {
                let key = hold.intent.key(self.generation).map_err(err)?;
                let (at, Cell::Reader(row)) = self.publication_row(key)? else {
                    return Err(err("orphan materialization generation hold"));
                };
                if at != revision || row.hold(at).map_err(err)?.as_ref() != Some(hold.as_ref()) {
                    return Err(err(
                        "materialization generation hold changed original owner",
                    ));
                }
            }
            Cell::Clock(tenant) => {
                self.acl(super::AclIdentity::Tenant(tenant.clone()))?;
            }
            Cell::Seed(slot) => self.check_seed(revision, slot)?,
            Cell::SeedClaim(claim) => {
                let key = seed_key(self.generation, claim.execution_id()).map_err(err)?;
                let (_, Cell::Seed(slot)) = self.publication_row(key)? else {
                    return Err(err("orphaned materialization seed claim"));
                };
                if revision != slot.reserved.index || !slot.seed.claims().contains(claim) {
                    return Err(err("materialization seed owner changed"));
                }
            }
            Cell::Deferral(entry) => {
                let g = self.generation;
                let previous = capture_key(g, &entry.fact.generation_id).map_err(err)?;
                let (at, Cell::Capture(previous)) = self.publication_row(previous)? else {
                    return Err(err("orphaned generation deferral"));
                };
                let expected = if let Some(id) = entry.successor {
                    let key = capture_key(g, &id).map_err(err)?;
                    let (cut, Cell::Capture(next)) = self.publication_row(key)? else {
                        return Err(err("missing generation successor"));
                    };
                    if cut != revision || !previous.matches(&next.declaration, at) {
                        return Err(err("different superseded generation"));
                    }
                    Deferral::retiring(&next.declaration, Some(id), next.published_at)
                } else {
                    let key = previous.declaration.retired_key(g).map_err(err)?;
                    let (cut, Cell::Retired(row)) = self.publication_row(key)? else {
                        return Err(err("missing retired generation archive"));
                    };
                    if cut != revision || !previous.matches(&row, at) {
                        return Err(err("different dropped generation"));
                    }
                    Deferral::retiring(&row, None, row.updated)
                };
                if at >= revision || expected.as_ref() != Some(entry.as_ref()) {
                    return Err(err("generation deferral evidence mismatch"));
                }
            }
            Cell::Attempt(row) => {
                use meta_protocol::source::materialization::history::AttemptState;
                let g = self.generation;
                let key = match row.fact.state {
                    AttemptState::Building => refresh_key(g, &row.execution),
                    AttemptState::Published => capture_key(g, &row.fact.attempt_id),
                    _ => return Err(err("unknown refresh evidence")),
                }
                .map_err(err)?;
                let (at, primary) = self.publication_row(key)?;
                let expected = match primary {
                    Cell::Refresh {
                        original,
                        accepted_at,
                        history_origin,
                        ..
                    } => Attempt::selected_origin(&original,accepted_at,None,history_origin),
                    Cell::Capture(c) => {
                        Attempt::selected_origin(&c.refresh,c.accepted_at,Some(c.published_at),c.history_origin)
                    }
                    _ => return Err(err("refresh evidence changed type")),
                };
                let clock = clock_key(g, &row.fact.object.name.tenant).map_err(err)?;
                let (cut, Cell::Clock(_)) = self.publication_row(clock)? else {
                    return Err(err("missing history clock"));
                };
                if at != revision || cut < at || &expected != row.as_ref() {
                    return Err(err("refresh evidence mismatch"));
                }
            }
            Cell::Refresh {
                original:refresh,
                accepted_at,
                history_origin,
                retained_target_sha256,
            } => {
                self.check_retained_target(refresh,*retained_target_sha256,false,revision)?;
                self.check_attempt(revision,Attempt::selected_origin(refresh,*accepted_at,None,*history_origin))?;
                let target = refresh.prepared_key(self.generation).map_err(err)?;
                if !matches!(self.source(target)?,super::SourceCell::ManagedIcebergTable(row) if row==refresh.prepared)
                {
                    return Err(err("unconfirmed native metadata changed"));
                }
                let key = capture_key(self.generation, &refresh.generation()).map_err(err)?;
                if self.optional_record(key)?.is_some() {
                    return Err(err("published refresh still pending"));
                }
            }
            Cell::Capture(capture) => {
                self.check_retained_target(&capture.refresh,capture.retained_target_sha256,true,revision)?;
                self.check_attempt(
                    revision,
                    Attempt::selected_origin(
                        &capture.refresh,
                        capture.accepted_at,
                        Some(capture.published_at),
                        capture.history_origin,
                    ),
                )?;
                let key = refresh_key(self.generation, &capture.refresh.request.owner.execution_id)
                    .map_err(err)?;
                if capture.applied.index != revision
                    || capture.published_at > self.clock
                    || self.optional_record(key)?.is_some()
                {
                    return Err(err("invalid generation cut"));
                }
                let physical = capture.table_key(self.generation).map_err(err)?;
                if !matches!(self.source(physical)?,super::SourceCell::ManagedIcebergTable(row) if capture.matches_table(&row))
                {
                    return Err(err("materialization has no committed native target"));
                }
                self.check_active(&capture.declaration, revision)?;
                self.check_deferral(
                    &capture.declaration,
                    Some(capture.refresh.generation()),
                    capture.published_at,
                    revision,
                )?;
                let archived = capture
                    .declaration
                    .retired_key(self.generation)
                    .map_err(err)?;
                let key = if self.optional_record(archived.clone())?.is_some() {
                    archived
                } else {
                    capture
                        .declaration
                        .identity
                        .key(self.generation)
                        .map_err(err)?
                };
                let (at, Cell::Declared(current) | Cell::Retired(current)) =
                    self.publication_row(key)?
                else {
                    return Err(err("orphan generation capture"));
                };
                if at < revision
                    || current.identity != capture.declaration.identity
                    || current.original != capture.declaration.original
                    || current
                        .active
                        .as_ref()
                        .is_none_or(|active| active.revision < revision)
                    || current.epoch < capture.refresh.request.epoch
                {
                    return Err(err("materialization generation lost its declaration"));
                }
            }
            Cell::Pending(pending) => {
                if pending.reserved.index > revision
                    || pending
                        .cuts
                        .verified_cut()
                        .is_some_and(|cut| cut.index > revision)
                {
                    return Err(err("invalid declaration transfer cut"));
                }
            }
            Cell::Retired(row) | Cell::Declared(row) => {
                if matches!(cell,Cell::Declared(_)) {
                    for upstream in row.identity.sources.iter().filter_map(|v|v.logical()) {
                        use meta_protocol::source::materialization::DependencyLink;
                        let mut key=DependencyLink::prefix(self.generation,&row.identity.name.tenant,row.identity.incarnation,false).map_err(err)?;key.extend(upstream.incarnation);
                        let (_,Cell::Dependency(link))=self.publication_row(key)? else{return Err(err("logical declaration lacks original dependency edge"))};
                        if link.reverse||link.fact.upstream!=upstream.original()||link.fact.downstream.incarnation!=row.identity.incarnation{return Err(err("logical declaration changed dependency edge"));}
                    }
                }
                self.check_active(row, revision)?;
                let id = &row.identity;
                let (at, clock) = self
                    .publication_row(clock_key(self.generation, &id.name.tenant).map_err(err)?)?;
                if at < revision
                    || !matches!(clock, Cell::Clock(_))
                    || row.updated > self.clock
                    || row
                        .cuts
                        .verified_cut()
                        .is_none_or(|cut| cut.index >= revision)
                {
                    return Err(err("invalid declaration revision or custody cut"));
                }
                if matches!(cell, Cell::Retired(_)) {
                    self.check_deferral(row, None, row.updated, revision)?;
                }
                if matches!(cell, Cell::Declared(_)) {
                    self.require_free_name(&id.name, &id.catalog_incarnation)?;
                    if self
                        .optional_record(row.retired_key(self.generation).map_err(err)?)?
                        .is_some()
                    {
                        return Err(err("active declaration also retired"));
                    }
                }
            }
            Cell::Head(head) => {
                let (at, clock) = self.publication_row(
                    clock_key(self.generation, &head.id.name.tenant).map_err(err)?,
                )?;
                if at < revision
                    || !matches!(clock, Cell::Clock(_))
                    || head.published_at > self.clock
                {
                    return Err(err("materialization ahead of directory or snapshot"));
                }
                self.require_free_name(&head.id.name, &head.id.catalog_incarnation)?;
                let index =
                    self.publication_row(head.id.generation_key(self.generation).map_err(err)?)?;
                if index != (revision, Cell::Generation(head.id.clone())) {
                    return Err(err("materialization index differs from head"));
                }
            }
            Cell::Generation(id) => {
                let (at, head) =
                    self.publication_row(id.head_key(self.generation).map_err(err)?)?;
                if at != revision || !matches!(head, Cell::Head(h) if &h.id == id) {
                    return Err(err("materialization index lacks matching head"));
                }
            }
        }
        Ok(())
    }

    fn require_free_name(
        &mut self,
        name: &meta_protocol::source::acl::TableIdentity,
        incarnation: &str,
    ) -> io::Result<()> {
        let namespace = meta_protocol::managed::iceberg::namespace_key(
            self.generation,
            &name.tenant,
            &name.catalog,
            incarnation,
            &name.schema,
        )
        .map_err(err)?;
        if !matches!(
            self.source(namespace)?,
            super::SourceCell::ManagedIcebergNamespace(_)
        ) {
            return Err(err("materialization lacks its original namespace"));
        }
        let table = meta_protocol::managed::iceberg::table_key(
            self.generation,
            &name.tenant,
            &name.catalog,
            incarnation,
            &name.schema,
            &name.table,
        )
        .map_err(err)?;
        if self.optional_record(table)?.is_some() {
            return Err(err("physical table shadows materialization"));
        }

        Ok(())
    }
}
