// SPDX-License-Identifier: Apache-2.0
//! Exact original Lance quality child, independent of foreground or protected
//! read selection. One selected cut binds the admitted parent, rule and native head.
use super::*;
use meta_protocol::{command::InstantValue, source::{lance::{self, quality_read::{self, Cell, Intent, Pin, Original}, Slot}, transport::SourceTransportActor}, task::window::QualityReadStage};

/// Both families retain one owner/version pair. Only SQL-elected LIVE roots can
/// issue a Blob scalar read; an arbitrary accepted object is never an ordinary root.
fn quality_head(selected:&mut Selected<'_, '_>,current:&published::SourceHead,declaration:&lance::Declaration,
    version:u64,now:InstantValue)->io::Result<Option<(published::SourceHead,Option<lance::PositiveBlobHead>)>>{
    if current.accepted.is_none(){
        return Ok(super::lance_declaration::scalar_read::committed(selected,current,declaration,version)?
            .map(|head|(head,None)));
    }
    if current.ordinary.is_some() || !(1..=64).contains(&version)
        || current.source!=declaration.source || current.schema_sha256!=declaration.schema_sha256
        || !current.source.dataset_uri.starts_with("s3://"){return Ok(None);}
    let Some(h)=super::lance_blob_reader::accepted(selected,current,version)? else{return Ok(None)};
    let Some(root)=h.accepted.as_ref() else{return Ok(None)};
    if h.source!=current.source || h.version!=version || h.head_revision!=version+1 || h.schema_sha256!=declaration.schema_sha256
        || root.manifest.size_bytes>8*1024*1024 || h.rows==0{return Ok(None);}
    let Some(origin)=super::lance_declaration::positive_blob::select(selected,&h,now)? else{return Ok(None)};
    Ok(Some((h,Some(origin))))
}

fn observe(selected:&mut Selected<'_, '_>, i:&Intent, now:InstantValue)->io::Result<Option<Pin>>{
    let src=&i.source;let t=&src.table;let g=selected.generation;
    let Some(CatalogCell::Current(c))=selected.catalog(catalog::catalog_current_key(g,&t.catalog).map_err(err)?)? else{return Ok(None)};
    if c.require_lance_source(t,&src.deployment_incarnation,src.deployment_revision,&src.dataset_uri).is_err()
        || !super::lance_declaration::scalar_read::full_select(selected,&i.actor.principal,i.authorization_revision,src)?{
        return Ok(None);
    }
    let Some(SourceCell::Head(current))=selected.source(published::source_head_key(g,src).map_err(err)?)? else{return Ok(None)};
    if current.source!=*src{return Ok(None);}
    let id=src.table_uuid().map_err(err)?;
    let Some(SourceCell::LanceDeclaration(row))=selected.source(lance::declaration_key(g,id).map_err(err)?)? else{return Ok(None)};
    let Slot::Document(decl)=*row else{return Err(err("invalid original Lance quality declaration"));};
    let claim=Slot::Physical(src.clone());
    if decl.source!=*src || decl.schema_sha256!=current.schema_sha256
        || selected.source(claim.key(g).map_err(err)?)?!=Some(SourceCell::LanceDeclaration(Box::new(claim))){
        return Ok(None);
    }
    let Some((head,_))=quality_head(selected,&current,&decl,i.version,now)? else{return Ok(None)};
    let root=src.table_root_sha256().map_err(err)?;
    let target=meta_protocol::source::quality::QualityTarget{
        tenant:t.tenant.clone(),catalog:t.catalog.clone(),catalog_incarnation:src.deployment_incarnation.clone(),
        schema:t.schema.clone(),table:t.table.clone(),table_uuid:id,
    };
    if !crate::source::quality::matches_original_rule(selected,&target,&i.actor.principal,src.deployment_revision,
        i.rule_id,i.rule_revision,root,None,Some(src),now)? {return Ok(None);}
    let Some(rule)=selected.quality_rule(i.rule_id)? else{return Ok(None)};
    if meta_common::digest::sha256(rule.definition.expression.as_bytes())!=i.expression_sha256 || selected.exhausted{return Ok(None);}
    Ok(Some(Pin{intent:i.clone(),original:Original::selected(i,&decl,&head).map_err(err)?}))
}

fn source_cell(value: Cell) -> SourceCell {
    SourceCell::LanceQualityReader(Box::new(value))
}

fn both(selected: &mut Selected<'_, '_>, key: Vec<u8>) -> io::Result<Option<(u64, Pin)>> {
    let Some((at, SourceCell::LanceQualityReader(raw))) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let Cell::Owner(pin) = *raw else { return Err(err("Lance quality owner key changed kind")); };
    let reverse = source_cell(Cell::Version(pin.clone()));
    if selected.table_cell::<SourceCell>(reverse.key(selected.generation).map_err(err)?)? != Some((at, reverse))
        || selected.exhausted { return Ok(None); }
    Ok(Some((at, pin)))
}

fn exact_sample(selected: &mut Selected<'_, '_>, pin: &Pin) -> io::Result<bool> {
    if pin.intent.stage == QualityReadStage::Counts { return Ok(true); }
    let mut counted = pin.intent.clone();
    counted.stage = QualityReadStage::Counts;
    // The owner key binds the original rule and stage, not the child attempt.
    let Some((_, prior)) = both(selected, counted.owner_key(selected.generation).map_err(err)?)? else {
        return Ok(false);
    };
    Ok(prior.intent.stage == QualityReadStage::Counts
        && prior.intent.parent == pin.intent.parent
        && prior.intent.acceptance == pin.intent.acceptance
        && prior.intent.actor == pin.intent.actor
        && prior.intent.authorization_revision == pin.intent.authorization_revision
        && prior.intent.source == pin.intent.source && prior.intent.version == pin.intent.version
        && prior.intent.rule_id == pin.intent.rule_id && prior.intent.rule_revision == pin.intent.rule_revision
        && prior.intent.expression_sha256 == pin.intent.expression_sha256
        && prior.intent.write_commit_fingerprint == pin.intent.write_commit_fingerprint
        && prior.intent.child_execution != pin.intent.child_execution
        && prior.original == pin.original)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>, i: &Intent, route: &MetaScopeRoute, transport: &SourceTransportActor,
    now: InstantValue, provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(pin) = observe(selected, i, now)? else { return Ok(None) };
    if !exact_sample(selected, &pin)? { return Ok(None); }
    let t = &i.source.table;
    let write = write_cut(i, &pin)?;
    let context = crate::source::read::IcebergInputContext { source_route: route, transport, now, provider };
    let cut = journal::OriginalQualityChild {
        parent: &i.parent, child_execution_id: &i.child_execution, child_token: i.child_token,
        acceptance: i.acceptance, tenant: &t.tenant, principal: &i.actor.principal,
        rule_id: i.rule_id, rule_revision: i.rule_revision,
        authorization_revision: i.authorization_revision, write,
    };
    Ok(journal::original_child_expiry(selected, &context, &cut)?
        .map(|expires_at| SourceAuthorization { expires_at: Some(expires_at) }))
}

fn write_cut(i:&Intent,pin:&Pin)->io::Result<Option<journal::WriteSourceQualityCut>>{
    let t = &i.source.table;
    let uuid=i.source.table_uuid().map_err(err)?;
    Ok(i.write_commit_fingerprint.map(|fingerprint| journal::WriteSourceQualityCut {
        target: meta_protocol::source::quality::QualityTarget {
            tenant: t.tenant.clone(), catalog: t.catalog.clone(), catalog_incarnation: i.source.deployment_incarnation.clone(),
            schema: t.schema.clone(), table: t.table.clone(), table_uuid: uuid,
        },
        parent: i.parent.clone(), acceptance: i.acceptance, fingerprint,
        authorization_revision: i.authorization_revision, catalog_revision: i.source.deployment_revision,
        head_revision: pin.original.head_revision, rule_id: i.rule_id, rule_revision: i.rule_revision,
        rule_principal: i.actor.principal.clone(),
    }))
}

pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>, i: &Intent, route: &MetaScopeRoute, transport: &SourceTransportActor,
    now: InstantValue, provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(u64, Pin)>> {
    if authorize(selected, i, route, transport, now, provider)?.is_none() { return Ok(None); }
    let Some((revision, pin)) = both(selected, i.owner_key(selected.generation).map_err(err)?)? else { return Ok(None) };
    if &pin.intent != i || observe(selected, i, now)?.as_ref() != Some(&pin) || selected.exhausted {
        return Ok(None);
    }
    Ok(Some((revision, pin)))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::source) fn read(
    selected:&mut Selected<'_, '_>, q:&lance::Query, selection:&quality_read::Selection, route:&MetaScopeRoute,
    transport:&SourceTransportActor, valid_through:InstantValue, now:InstantValue, provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<lance::Observation>>{
    let quality_read::Selection::Pinned{intent:i,revision,digest}=selection else{
        let quality_read::Selection::Preflight(seed)=selection else{return Ok(None)};
        return preflight(selected,q,seed,route,transport,valid_through,now,provider);
    };
    let src=&i.source;
    if q.table!=src.table || q.catalog_incarnation!=src.deployment_incarnation || q.catalog_revision!=src.deployment_revision
        || q.principal!=i.actor.principal || q.authorization_revision!=i.authorization_revision
        || q.coordinator!=i.parent.owner_id || q.incarnation!=i.parent.owner_incarnation
        || q.by_name() || q.physical_id!=src.table_id || q.dataset_uri!=src.dataset_uri || q.table_uuid!=src.table_uuid().map_err(err)?{
        return Ok(None);
    }
    let Some(auth)=authorize(selected,i,route,transport,now,provider)? else{return Ok(None)};
    let Some((at,pin))=both(selected,i.owner_key(selected.generation).map_err(err)?)? else{return Ok(None)};
    if at!=*revision || pin.digest().map_err(err)?!=*digest || pin.intent!=*i || !exact_sample(selected,&pin)?{
        return Ok(None);
    }
    let g=selected.generation;
    let Some(SourceCell::Head(current))=selected.source(published::source_head_key(g,src).map_err(err)?)? else{return Ok(None)};
    let Some(SourceCell::LanceDeclaration(row))=selected.source(lance::declaration_key(g,q.table_uuid).map_err(err)?)? else{return Ok(None)};
    let Slot::Document(d)=*row else{return Ok(None)};
    let Some((head,positive_blob))=quality_head(selected,&current,&d,i.version,now)? else{return Ok(None)};
    if Original::selected(i,&d,&head).map_err(err)?!=pin.original || selected.exhausted{return Ok(None);}
    let Some(until)=auth.expires_at else{return Ok(None)};
    Ok(Some(lance::Observation{quality:Some(*digest),scalar:None,blob_audit:None,custody_counts:None,name_revision: None, sql_release:None,
        protected_policy:None,positive_blob,data:Vec::new(),valid_through:valid_through.min(until),declaration:d,head}))
}

#[allow(clippy::too_many_arguments)]
fn preflight(selected:&mut Selected<'_, '_>,q:&lance::Query,seed:&quality_read::Seed,route:&MetaScopeRoute,
    transport:&SourceTransportActor,valid_through:InstantValue,now:InstantValue,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<lance::Observation>>{
    if !q.by_name() || q.table!=seed.table || q.catalog_incarnation!=seed.incarnation || q.catalog_revision!=seed.catalog_revision
        || q.principal!=seed.actor.principal || q.authorization_revision!=seed.authorization_revision
        || q.coordinator!=seed.parent.owner_id || q.incarnation!=seed.parent.owner_incarnation{
        return Ok(None);
    }
    let g=selected.generation;
    let Some(SourceCell::Head(current))=selected.source(published::source_head_identity_key(g,&seed.table,&seed.incarnation).map_err(err)?)? else{return Ok(None)};
    let version=if seed.stage==QualityReadStage::Counts{current.version}else{
        let mut key=quality_read::owner_prefix(g,&seed.parent.execution_id).map_err(err)?;
        key.extend(seed.rule_id.to_be_bytes());key.push(1);
        let Some((_,prior))=both(selected,key)? else{return Ok(None)};
        prior.intent.version
    };
    if version==0 || current.source.table_uuid().map_err(err)?!=seed.uuid{return Ok(None);}
    let i=seed.bind(current.source.clone(),version).map_err(err)?;
    let Some(auth)=authorize(selected,&i,route,transport,now,provider)? else{return Ok(None)};
    let Some(SourceCell::LanceDeclaration(row))=selected.source(lance::declaration_key(g,seed.uuid).map_err(err)?)? else{return Ok(None)};
    let Slot::Document(d)=*row else{return Ok(None)};
    let Some((head,positive_blob))=quality_head(selected,&current,&d,version,now)? else{return Ok(None)};
    let Some(until)=auth.expires_at else{return Ok(None)};
    if selected.exhausted{return Ok(None);}
    Ok(Some(lance::Observation{quality:None,scalar:None,blob_audit:None,custody_counts:None,name_revision: None, sql_release:None,
        protected_policy:None,positive_blob,data:Vec::new(),valid_through:valid_through.min(until),declaration:d,head}))
}

/// Called only after the worker task has independently authenticated the borrowed
/// original parent, child fencing, exact signed body, and mandatory task window.
pub(in crate::source) fn worker(selected:&mut Selected<'_, '_>,task:&quality_read::Task,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)->io::Result<Option<Vec<u8>>>{
    let i=&task.intent;
    let Some((at,pin))=both(selected,i.owner_key(selected.generation).map_err(err)?)? else{return Ok(None)};
    if at!=task.pin_revision || pin.digest().map_err(err)?!=task.pin || pin.intent!=*i
        || observe(selected,i,now)?.as_ref()!=Some(&pin) || !exact_sample(selected,&pin)?{return Ok(None);}
    if let Some(write)=write_cut(i,&pin)?{
        if journal::write_source_expiry(selected,route,now,provider,&write)?.is_none_or(|until|until<=now){return Ok(None);}
    }
    let g=selected.generation;let src=&i.source;
    let Some(SourceCell::Head(current))=selected.source(published::source_head_key(g,src).map_err(err)?)? else{return Ok(None)};
    let Some(SourceCell::LanceDeclaration(row))=selected.source(lance::declaration_key(g,src.table_uuid().map_err(err)?).map_err(err)?)? else{return Ok(None)};
    let Slot::Document(d)=*row else{return Ok(None)};
    let Some((h,blob))=quality_head(selected,&current,&d,i.version,now)? else{return Ok(None)};
    if blob.is_some() {
        if Original::selected(i,&d,&h).map_err(err)?!=pin.original{return Ok(None);}
        let Some(history)=super::protected_lance_task::blob_frames(selected,&h,now)? else{return Ok(None)};
        return Ok(task.blob_worker(&h,&history).ok().filter(|_|!selected.exhausted));
    }
    let Some(files)=super::lance_declaration::scalar_read::quality_members(selected,&pin,&d,&h)? else{return Ok(None)};
    if selected.exhausted{return Ok(None);}
    Ok(task.worker(&h,&files).ok())
}

impl Transition<'_> {
    pub(super) fn lance_quality_reader(&mut self, selected: &mut Selected<'_, '_>, i: &Intent) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        if authorize(selected, i, &cmd.route, &cmd.transport_actor, cmd.observed_at, self.provider)?.is_none() {
            return Err(PlanError::Denied);
        }
        let g = selected.generation;
        let owner = i.owner_key(g).map_err(err)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            let Some((_, existing)) = both(selected, owner)? else { return Err(PlanError::Denied) };
            if &existing.intent != i || observe(selected, i, cmd.observed_at)?.as_ref() != Some(&existing) { return Err(PlanError::Denied); }
            return Ok(replay);
        }
        let mut count = 0usize;
        let prefix = quality_read::owner_prefix(g, &i.parent.execution_id).map_err(err)?;
        let complete = selected.table_range::<SourceCell>(&prefix, quality_read::MAX_PER_PARENT, |_, batch| {
            count += batch.rows.len(); Ok(())
        })?;
        if !complete || selected.exhausted || count >= quality_read::MAX_PER_PARENT {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let pin = observe(selected, i, cmd.observed_at)?.ok_or(PlanError::Denied)?;
        let hash = pin.digest().map_err(err)?;
        let revision = self.applied.index;
        let mut changes = Vec::with_capacity(2);
        for entry in [source_cell(Cell::Owner(pin.clone())), source_cell(Cell::Version(pin))] {
            let key = entry.key(g).map_err(err)?;
            if selected.source(key.clone())?.is_some() { return Err(super::refresh::conflict()); }
            changes.push(Change::Put(key, entry.encode(revision).map_err(err)?));
        }
        if selected.exhausted { return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity)); }
        Ok(Mutation { changes, entered_now: false, receipt: SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(), intent_sha256: cmd.intent_sha256,
            applied_revision: revision, absolute_deadline: cmd.absolute_deadline,
            outcome: SourceOutcome::LanceQualityReader((i.digest().map_err(err)?, hash)),
        }})
    }
}

/// Only the original parent terminal retirement owns the two preimages. Merely
/// observing an expired borrowed task does not release the counted snapshot.
pub(super) fn retire(
    view: &ReadView<'_>, generation: u64, applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
) -> io::Result<(Vec<(Vec<u8>, Vec<u8>)>, Vec<Intent>)> {
    use meta_storage::{ScanStart, StateFamily};
    let prefix = quality_read::owner_prefix(generation, &original.execution_id).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view.state_cursor(StateFamily::State, ScanStart::Inclusive(&prefix), Some(&end)).map_err(err)?;
    let mut rows = Vec::new();
    let mut intents = Vec::new();
    loop {
        let page = cursor.next_page(super::super::SOURCE_PAGE_RECORDS, super::super::SOURCE_PAGE_BYTES).map_err(err)?;
        if page.records.is_empty() && page.has_more { return Err(err("Lance quality retirement stalled")); }
        for record in page.records {
            let (at, SourceCell::LanceQualityReader(v)) = SourceCell::decode(&record.value).map_err(err)? else {
                return Err(err("Lance quality owner key changed kind"));
            };
            let Cell::Owner(pin) = *v else { return Err(err("unexpected reverse Lance quality index")); };
            let owner = &pin.intent.parent;
            if at > applied.index || pin.intent.owner_key(generation).map_err(err)? != record.key
                || owner.execution_id != original.execution_id || owner.owner_id != original.owner_id
                || owner.owner_incarnation != original.owner_incarnation || owner.fence != original.fencing_token {
                return Err(err("Lance quality retirement is not the original parent"));
            }
            let intent = pin.intent.clone();
            let reverse = source_cell(Cell::Version(pin));
            let key = reverse.key(generation).map_err(err)?;
            let bytes = view.read(Family::State, &key).map_err(err)?.ok_or_else(|| err("Lance quality lost reverse hold"))?;
            if SourceCell::decode(&bytes).map_err(err)? != (at, reverse) { return Err(err("Lance quality original hold changed")); }
            rows.push((record.key, record.value));
            rows.push((key, bytes));
            intents.push(intent);
            if intents.len() > quality_read::MAX_PER_PARENT { return Err(err("Lance quality hold capacity exceeded")); }
        }
        if !page.has_more { break; }
    }
    Ok((rows, intents))
}

/// Result publication rechecks the exact count cut of every original rule. A
/// changed table or another parent's hold is not a quality measurement.
pub(in crate::source) fn result_holds(
    selected: &mut Selected<'_, '_>, request: &meta_protocol::source::quality::QualityResultRequest,
    now: InstantValue,
) -> io::Result<bool> {
    let target=&request.target;
    let write=request.write_gate.as_ref().map(|g|g.selection(request));
    let mut common=None;
    for (ordinal, rule_id) in request.rule_ids.iter().copied().enumerate() {
        let Some(rule)=selected.quality_rule(rule_id)? else{return Ok(false)};
        let mut key=quality_read::owner_prefix(selected.generation,&request.owner.execution_id).map_err(err)?;
        key.extend(rule_id.to_be_bytes());key.push(1);
        let Some((_, counts))=both(selected,key)? else{return Ok(false)};
        let i=&counts.intent;
        let original=i;
        if i.rule_id!=rule_id || i.rule_revision!=request.rule_revision || i.stage!=QualityReadStage::Counts
            || original.parent!=request.owner || original.acceptance!=request.acceptance_sha256
            || original.actor.principal!=rule.principal || original.actor.tenant!=target.tenant
            || original.authorization_revision!=request.authorization_revision
            || original.source.table.tenant!=target.tenant || original.source.table.catalog!=target.catalog
            || original.source.table.schema!=target.schema || original.source.table.table!=target.table
            || original.source.deployment_incarnation!=target.catalog_incarnation || original.source.table_uuid().map_err(err)?!=target.table_uuid
            || i.write_commit_fingerprint!=write.as_ref().map(|q|q.commit_fingerprint)
            || write.as_ref().is_some_and(|q|q.expected_head_revision!=counts.original.head_revision)
            || observe(selected,i,now)?.as_ref()!=Some(&counts) {
            return Ok(false);
        }
        let version=(original.version,counts.original.head_revision,counts.original.fingerprint);
        if common.is_some_and(|before|before!=version) {return Ok(false);}
        common=Some(version);
        let mut sample=i.clone();sample.stage=QualityReadStage::Samples;
        let sample_key=sample.owner_key(selected.generation).map_err(err)?;
        if let Some((_,actual))=both(selected,sample_key)? {
            if observe(selected,&actual.intent,now)?.as_ref()!=Some(&actual) || !exact_sample(selected,&actual)? {
                return Ok(false);
            }
        } else if request.write_gate.as_ref().is_some_and(|gate|
            gate.measurements.get(ordinal).is_none_or(|m|m.failed_rows>0)) {
            return Ok(false);
        }
    }
    Ok(common.is_some() && !selected.exhausted)
}
