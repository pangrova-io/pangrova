// SPDX-License-Identifier: Apache-2.0
//! Native quality reads bind the original rule owner, parent statement, borrowed
//! child, immutable Paimon snapshot and both retention indexes in one selected cut.
use super::*;
use meta_protocol::{command::InstantValue, managed::{format::ManagedFormat, iceberg::PaimonSchemaPurpose},
    source::{paimon::{quality_reader::{self, Cell, Intent, Pin}, reader}, transport::SourceTransportActor},
    task::window::QualityReadStage};

fn observe(selected: &mut Selected<'_, '_>, i: &Intent, now: InstantValue) -> io::Result<Option<Pin>> {
    let t = &i.original.table;
    let Some(row) = crate::source::table::declaration::current_parent(selected, &t.tenant,
        &i.original.actor.principal, &t.catalog, &i.original.incarnation,
        i.original.catalog_revision, &t.schema, &t.table, PaimonSchemaPurpose::Dataset(i.original.snapshot))?
    else { return Ok(None) };
    let Some(head) = row.publication else { return Ok(None) };
    if !row.raw_read || row.declaration.uuid != i.original.uuid
        || head.snapshot != i.original.snapshot || row.authorization_revision != i.original.authorization_revision
        || selected.exhausted { return Ok(None); }
    let identity = row.declaration.identity();
    let root = identity.stable_identity(ManagedFormat::Paimon).map_err(err)?;
    let target = meta_protocol::source::quality::QualityTarget {
        tenant: t.tenant.clone(), catalog: t.catalog.clone(), catalog_incarnation: i.original.incarnation.clone(),
        schema: t.schema.clone(), table: t.table.clone(), table_uuid: i.original.uuid,
    };
    if !crate::source::quality::matches_original_rule(selected, &target, &i.original.actor.principal,
        i.original.catalog_revision, i.rule_id, i.rule_revision, root, Some(&identity), None,
        now)? { return Ok(None); }
    let Some(rule) = selected.quality_rule(i.rule_id)? else { return Ok(None) };
    if meta_common::digest::sha256(rule.definition.expression.as_bytes()) != i.expression_sha256 { return Ok(None); }
    Ok(Some(Pin { intent: i.clone(), source: reader::Pin {
        intent: i.original.clone(), head_revision: head.applied, reference: head.reference,
        request_sha256: head.request_sha256, membership_sha256: head.membership,
        declaration_sha256: row.declaration_sha256, schema_sha256: row.schema_sha256,
    }}))
}

fn source_cell(value: Cell) -> SourceCell {
    SourceCell::PaimonQualityReader(Box::new(value))
}

fn both(selected: &mut Selected<'_, '_>, key: Vec<u8>) -> io::Result<Option<(u64, Pin)>> {
    let Some((at, SourceCell::PaimonQualityReader(raw))) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let Cell::Owner(pin) = *raw else { return Err(err("Paimon quality owner key changed kind")); };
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
        && prior.intent.original == pin.intent.original
        && prior.intent.rule_id == pin.intent.rule_id && prior.intent.rule_revision == pin.intent.rule_revision
        && prior.intent.expression_sha256 == pin.intent.expression_sha256
        && prior.intent.write_commit_fingerprint == pin.intent.write_commit_fingerprint
        && prior.intent.child_execution != pin.intent.child_execution
        && prior.source == pin.source)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>, i: &Intent, route: &MetaScopeRoute, transport: &SourceTransportActor,
    now: InstantValue, provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let Some(pin) = observe(selected, i, now)? else { return Ok(None) };
    if !exact_sample(selected, &pin)? { return Ok(None); }
    let t = &i.original.table;
    let write = write_cut(i, &pin);
    let context = crate::source::read::IcebergInputContext { source_route: route, transport, now, provider };
    let cut = journal::OriginalQualityChild {
        parent: &i.original.owner, child_execution_id: &i.child_execution, child_token: i.child_token,
        acceptance: i.original.acceptance, tenant: &t.tenant, principal: &i.original.actor.principal,
        rule_id: i.rule_id, rule_revision: i.rule_revision,
        authorization_revision: i.original.authorization_revision, write,
    };
    Ok(journal::original_child_expiry(selected, &context, &cut)?
        .map(|expires_at| SourceAuthorization { expires_at: Some(expires_at) }))
}

fn write_cut(i:&Intent,pin:&Pin)->Option<journal::WriteSourceQualityCut>{
    let t = &i.original.table;
    i.write_commit_fingerprint.map(|fingerprint| journal::WriteSourceQualityCut {
        target: meta_protocol::source::quality::QualityTarget {
            tenant: t.tenant.clone(), catalog: t.catalog.clone(), catalog_incarnation: i.original.incarnation.clone(),
            schema: t.schema.clone(), table: t.table.clone(), table_uuid: i.original.uuid,
        },
        parent: i.original.owner.clone(), acceptance: i.original.acceptance, fingerprint,
        authorization_revision: i.original.authorization_revision, catalog_revision: i.original.catalog_revision,
        head_revision: pin.source.head_revision, rule_id: i.rule_id, rule_revision: i.rule_revision,
        rule_principal: i.original.actor.principal.clone(),
    })
}

/// Worker authorization already verified its actual transport and the signed
/// original borrowed parent. Recheck the same durable pin and current source.
pub(in crate::source) fn current_for_worker(
    selected: &mut Selected<'_, '_>, task: &quality_reader::Task, route: &MetaScopeRoute,
    now: InstantValue, provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Pin>> {
    let i=&task.intent;
    let Some((revision,pin))=both(selected,i.owner_key(selected.generation).map_err(err)?)? else{return Ok(None)};
    if revision!=task.pin_revision || pin.digest().map_err(err)?!=task.pin_sha256
        || &pin.intent!=i || observe(selected,i,now)?.as_ref()!=Some(&pin) || !exact_sample(selected,&pin)? {
        return Ok(None);
    }
    if let Some(write)=write_cut(i,&pin) {
        if journal::write_source_expiry(selected,route,now,provider,&write)?.is_none_or(|until|until<=now) {
            return Ok(None);
        }
    }
    Ok((!selected.exhausted).then_some(pin))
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

impl Transition<'_> {
    pub(super) fn paimon_quality_reader(&mut self, selected: &mut Selected<'_, '_>, i: &Intent) -> Result<Mutation, PlanError> {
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
        let prefix = quality_reader::owner_prefix(g, &i.original.owner.execution_id).map_err(err)?;
        let complete = selected.table_range::<SourceCell>(&prefix, quality_reader::MAX_PER_PARENT, |_, batch| {
            count += batch.rows.len(); Ok(())
        })?;
        if !complete || selected.exhausted || count >= quality_reader::MAX_PER_PARENT {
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
            outcome: SourceOutcome::PaimonQualityReader((i.digest().map_err(err)?, hash)),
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
    let prefix = quality_reader::owner_prefix(generation, &original.execution_id).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view.state_cursor(StateFamily::State, ScanStart::Inclusive(&prefix), Some(&end)).map_err(err)?;
    let mut rows = Vec::new();
    let mut intents = Vec::new();
    loop {
        let page = cursor.next_page(super::super::SOURCE_PAGE_RECORDS, super::super::SOURCE_PAGE_BYTES).map_err(err)?;
        if page.records.is_empty() && page.has_more { return Err(err("Paimon quality retirement stalled")); }
        for record in page.records {
            let (at, SourceCell::PaimonQualityReader(v)) = SourceCell::decode(&record.value).map_err(err)? else {
                return Err(err("Paimon quality owner key changed kind"));
            };
            let Cell::Owner(pin) = *v else { return Err(err("unexpected reverse Paimon quality index")); };
            let owner = &pin.intent.original.owner;
            if at > applied.index || pin.intent.owner_key(generation).map_err(err)? != record.key
                || owner.execution_id != original.execution_id || owner.owner_id != original.owner_id
                || owner.owner_incarnation != original.owner_incarnation || owner.fence != original.fencing_token {
                return Err(err("Paimon quality retirement is not the original parent"));
            }
            let intent = pin.intent.clone();
            let reverse = source_cell(Cell::Version(pin));
            let key = reverse.key(generation).map_err(err)?;
            let bytes = view.read(Family::State, &key).map_err(err)?.ok_or_else(|| err("Paimon quality lost reverse hold"))?;
            if SourceCell::decode(&bytes).map_err(err)? != (at, reverse) { return Err(err("Paimon quality original hold changed")); }
            rows.push((record.key, record.value));
            rows.push((key, bytes));
            intents.push(intent);
            if intents.len() > quality_reader::MAX_PER_PARENT { return Err(err("Paimon quality hold capacity exceeded")); }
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
        let mut key=quality_reader::owner_prefix(selected.generation,&request.owner.execution_id).map_err(err)?;
        key.extend(rule_id.to_be_bytes());key.push(1);
        let Some((_, counts))=both(selected,key)? else{return Ok(false)};
        let i=&counts.intent;
        let original=&i.original;
        if i.rule_id!=rule_id || i.rule_revision!=request.rule_revision || i.stage!=QualityReadStage::Counts
            || original.owner!=request.owner || original.acceptance!=request.acceptance_sha256
            || original.actor.principal!=rule.principal || original.actor.tenant!=target.tenant
            || original.authorization_revision!=request.authorization_revision
            || original.table.tenant!=target.tenant || original.table.catalog!=target.catalog
            || original.table.schema!=target.schema || original.table.table!=target.table
            || original.incarnation!=target.catalog_incarnation || original.uuid!=target.table_uuid
            || i.write_commit_fingerprint!=write.as_ref().map(|q|q.commit_fingerprint)
            || write.as_ref().is_some_and(|q|q.expected_head_revision!=counts.source.head_revision)
            || observe(selected,i,now)?.as_ref()!=Some(&counts) {
            return Ok(false);
        }
        let version=(original.snapshot,counts.source.head_revision,counts.source.request_sha256);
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
