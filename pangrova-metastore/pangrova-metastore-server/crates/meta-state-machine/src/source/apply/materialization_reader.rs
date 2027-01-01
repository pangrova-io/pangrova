// SPDX-License-Identifier: Apache-2.0
//! Reserve the exact native generation for the original admitted query.
//! Directory and generation capture are selected in the same Raft Apply.
pub(in crate::source) mod native;
mod dependency;
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::format::{ManagedFormat, NativeNameIndex},
    source::materialization::{
        capture_key, clock_key, head_key, reader_prefix, Capture, MaterializationCell as Cell,
        ReaderGeneration, ReaderIntent, ReaderRow, ReaderSelection, MAX_READER_ROWS,
    },
};

/// The publication revision is obtained from the original acquisition authority
/// by the shared execution layer; it must never be taken from an unproved request.
pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    original_publication_revision: Option<u64>,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    if original_publication_revision != Some(intent.publication_revision) {
        return Ok(None);
    }
    if intent.dependency.is_some(){return dependency::authorize(selected,intent,route,now,provider);}
    let Some(owner) = selected.ddl_owner(&intent.owner, route, now)? else {
        return Ok(None);
    };
    // A foreground SELECT has no dedicated coordinator write reservation or
    // attested source mutation. A private reader must not borrow either.
    if owner.anchor.query_tenant.as_deref() != Some(&intent.subject.tenant)
        || owner.anchor.coordinator_work.is_some()
        || selected
            .subject(intent.owner.execution_id.as_bytes())?
            .is_some()
    {
        return Ok(None);
    }
    let Some(admission) = selected.admission(intent.owner.execution_id.as_bytes())? else {
        return Ok(None);
    };
    if admission.owner != intent.subject
        || admission.expires_at <= now
        || !journal::permits_ddl_statement(
            selected,
            &intent.owner,
            intent.acceptance,
            &admission,
            now,
            provider,
        )?
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(
                intent.authorization_revision,
            ))
        || selected.exhausted
    {
        return Ok(None);
    }
    let expiry = owner
        .member_expires_at
        .min(owner.anchor.anchor.expires_at)
        .min(admission.expires_at);
    Ok((expiry > now).then_some(SourceAuthorization {
        expires_at: Some(expiry),
    }))
}

/// Select the original Native commit, not the candidate's name or a fresh SDK lookup.
pub(in crate::source) fn native_capture(
    selected: &mut Selected<'_, '_>,
    capture: &Capture,
) -> io::Result<Option<ReaderGeneration>> {
    let g = selected.generation;
    // A fresh reader or dependent interval can never reacquire a generation
    // after the first private metadata deletion was authorized.
    if super::materialization_gc::record(selected, capture.refresh.generation(), 1)?.is_some() {
        return Ok(None);
    }
    let Some(SourceCell::ManagedIcebergTable(table)) =
        selected.source(capture.table_key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    let native_key =
        published::source_head_identity_key(g, &table.table_identity(), &table.catalog_incarnation)
            .map_err(err)?;
    let Some(SourceCell::IcebergHead(head)) = selected.source(native_key)? else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if !iceberg::serving(&catalog, &table.tenant)
        || head
            .identity
            .require_catalog_projection(ManagedFormat::Iceberg, &catalog)
            .is_err()
    {
        return Ok(None);
    }
    for index in NativeNameIndex::for_head(&head.identity, ManagedFormat::Iceberg).map_err(err)? {
        let key = published::native_name_index_key(g, &index).map_err(err)?;
        if selected.source(key)? != Some(SourceCell::NativeNameIndex(index)) {
            return Ok(None);
        }
    }
    ReaderGeneration::select(capture, &table, &head)
        .map(Some)
        .map_err(err)
}

/// The original projection was checked at publication, but source column tags
/// can change without the tenant ACL revision. Until a durable projection
/// roster is available, only current wholly unmasked source grants qualify.
fn source_policies_safe(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    capture: &Capture,
) -> io::Result<bool> {
    source_policies_path(selected,intent,capture,&mut Vec::new())
}

fn source_policies_path(selected:&mut Selected<'_, '_>,intent:&ReaderIntent,capture:&Capture,path:&mut Vec<[u8;16]>)->io::Result<bool>{
    let identity=&capture.declaration.identity;
    if path.len()>=64||path.contains(&identity.incarnation)||capture.refresh.request.revision!=intent.authorization_revision
        ||identity.subject!=intent.subject{return Ok(false)}
    path.push(identity.incarnation);
    let valid=source_policies_node(selected,intent,capture,path)?;path.pop();Ok(valid)
}
fn source_policies_node(selected:&mut Selected<'_, '_>,intent:&ReaderIntent,capture:&Capture,path:&mut Vec<[u8;16]>)->io::Result<bool>{
    let Some(owned) = load_acl(selected, &intent.subject.tenant, &intent.subject.principal)? else {
        return Ok(false);
    };
    for source in &capture.declaration.identity.sources {
        if let Some(logical)=source.logical(){
            let identity=&capture.declaration.identity;
            if super::dependency::direct(selected,identity,logical)?.is_none(){return Ok(false)}
            let Some((at,Cell::Declared(row)))=selected.table_cell::<Cell>(logical.key(selected.generation).map_err(err)?)? else{return Ok(false)};
            if row.identity.incarnation!=logical.incarnation||row.identity.name!=logical.name||row.identity.catalog_incarnation!=logical.catalog_incarnation{return Ok(false)}
            let Some(active)=&row.active else{return Ok(false)};
            let Some((cut,Cell::Capture(upstream)))=selected.table_cell::<Cell>(capture_key(selected.generation,&active.id).map_err(err)?)? else{return Ok(false)};
            if cut>at||!upstream.matches(&row,cut)||!source_policies_path(selected,intent,&upstream,path)?{return Ok(false)}
            continue;
        }
        let Some(source)=source.ordinary() else{return Ok(false)};
        let Some(CatalogCell::Current(catalog)) = selected.catalog(
            catalog::catalog_current_key(selected.generation, &source.catalog).map_err(err)?,
        )?
        else {
            return Ok(false);
        };
        if catalog.incarnation != source.catalog_incarnation
            || !iceberg::serving(&catalog, &source.tenant)
        {
            return Ok(false);
        }
        let Some(table) = iceberg::identity::resolve(
            selected,
            &source.tenant,
            &source.catalog,
            &source.catalog_incarnation,
            catalog.revision,
            &source.schema,
            &source.table,
            Some(source.table_uuid),
        )?
        else {
            return Ok(false);
        };
        if table.column_tags.requires_mask() {
            return Ok(false);
        }
        let Some(policy) = selected.table_read_policy(
            &table,
            &owned,
            &intent.subject.principal,
            intent.authorization_revision,
        )?
        else {
            return Ok(false);
        };
        if policy.row_filter.is_some()
            || policy.columns.is_empty()
            || policy
                .columns
                .iter()
                .any(|column| !column.readable || column.mask.is_some())
        {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}

fn select_generation(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
) -> io::Result<Option<ReaderSelection>> {
    let g = selected.generation;
    let revision =
        match selected.table_cell::<Cell>(clock_key(g, &intent.subject.tenant).map_err(err)?)? {
            None => 0,
            Some((at, Cell::Clock(tenant))) if tenant == intent.subject.tenant => at,
            Some(_) => return Err(err("materialization clock changed identity")),
        };
    if selected.exhausted || revision != intent.publication_revision {
        return Ok(None);
    }
    let Some(permissions) = load_acl(selected, &intent.subject.tenant, &intent.subject.principal)?
    else {
        return Ok(None);
    };
    let refs = permissions.refs();
    let Ok(acl) = permissions
        .view(&refs)
        .scope_privileges(&intent.subject.principal, &intent.subject.tenant)
    else {
        return Ok(None);
    };
    let name = &intent.logical;
    if acl
        .require(
            &name.catalog,
            Some(&name.schema),
            Some(&name.table),
            "SELECT",
        )
        .is_err()
    {
        return Ok(None);
    }
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &name.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let key = head_key(g, &catalog.incarnation, name).map_err(err)?;
    let (at, declaration) = match selected.table_cell::<Cell>(key)? {
        // A permission-filtered or incomplete directory is never proof of ordinary-table absence.
        None if !selected.exhausted => return Ok(Some(ReaderSelection::Ordinary)),
        Some((at, Cell::Declared(row))) => (at, row),
        _ => return Ok(None),
    };
    if at > revision
        || declaration.identity.subject != intent.subject
        || declaration.identity.name != *name
        || !super::materialization::visible(selected, &declaration.identity, &acl, "SELECT")?
    {
        return Ok(None);
    }
    let Some(active) = &declaration.active else {
        return Ok(Some(ReaderSelection::Pending));
    };
    let Some((published, Cell::Capture(capture))) =
        selected.table_cell::<Cell>(capture_key(g, &active.id).map_err(err)?)?
    else {
        return Ok(None);
    };
    // This release cohort has no durable projection roster for re-authorizing
    // a historical result under a changed column/mask policy. A new cut must
    // not inherit the original refresh's read grant.
    if published > at
        || !capture.matches(&declaration, published)
        || capture.refresh.request.revision != intent.authorization_revision
        || !source_policies_safe(selected, intent, &capture)?
    {
        return Ok(None);
    }
    let Some(generation) = native_capture(selected, &capture)? else {
        return Ok(None);
    };
    Ok((!selected.exhausted).then_some(ReaderSelection::Pinned(Box::new(generation))))
}

/// Reuse requires the same exact original receipt and an extant reverse generation hold.
/// A changed public head does not give this query a different physical generation.
pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>,
    intent: &ReaderIntent,
    now: InstantValue,
) -> io::Result<Option<(u64, ReaderRow)>> {
    let g = selected.generation;
    let Some((revision, Cell::Reader(row))) =
        selected.table_cell::<Cell>(intent.key(g).map_err(err)?)?
    else {
        return Ok(None);
    };
    if row.intent != *intent || row.valid_through <= now {
        return Ok(None);
    }
    if let ReaderSelection::Pinned(generation) = &row.selection {
        let hold = row
            .hold(revision)
            .map_err(err)?
            .ok_or_else(|| err("missing reader hold"))?;
        if selected.table_cell::<Cell>(hold.key(g).map_err(err)?)?
            != Some((revision, Cell::ReaderHold(Box::new(hold))))
        {
            return Ok(None);
        }
        let Some((at, Cell::Capture(capture))) =
            selected.table_cell::<Cell>(capture_key(g, &generation.generation).map_err(err)?)?
        else {
            return Ok(None);
        };
        if at != generation.generation_revision
            || capture.refresh.request.revision != intent.authorization_revision
            || capture.declaration.identity.name != intent.logical
            || capture.declaration.identity.subject != intent.subject
            || !source_policies_safe(selected, intent, &capture)?
            || native_capture(selected, &capture)?.as_ref() != Some(generation.as_ref())
        {
            return Ok(None);
        }
    }
    Ok((!selected.exhausted).then_some((revision, *row)))
}

impl Transition<'_> {
    pub(super) fn materialization_reader(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &ReaderIntent,
        original_publication_revision: Option<u64>,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some(auth) = authorize(
            selected,
            intent,
            original_publication_revision,
            &cmd.route,
            cmd.observed_at,
            self.provider,
        )?
        else {
            return Err(PlanError::Denied);
        };
        let g = selected.generation;
        let revision = self.applied.index;
        if let Some(replay) = self.admit_ddl(selected)? {
            if current(selected, intent, cmd.observed_at)?.is_none() {
                return Err(PlanError::Denied);
            }
            return Ok(replay);
        }
        let key = intent.key(g).map_err(err)?;
        if selected.table_cell::<Cell>(key)?.is_some() {
            return Err(super::refresh::conflict());
        }
        let mut count = 0;
        let prefix = reader_prefix(g, &intent.owner.execution_id).map_err(err)?;
        let complete = selected.table_range::<Cell>(&prefix, MAX_READER_ROWS, |_, page| {
            count += page.rows.len();
            Ok(())
        })?;
        if !complete || selected.exhausted || count >= MAX_READER_ROWS {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        let Some(selection) = select_generation(selected, intent)? else {
            return Err(PlanError::Denied);
        };
        if intent.dependency.is_some()&&!matches!(&selection,ReaderSelection::Pinned(_)){return Err(PlanError::Denied)}
        let through = auth.expires_at.ok_or(PlanError::Denied)?;
        let row = ReaderRow {
            intent: intent.clone(),
            selection,
            admitted_at: cmd.observed_at,
            valid_through: through,
        };
        let mut changes = Vec::new();
        if let Some(hold) = row.hold(revision).map_err(err)? {
            if selected
                .table_cell::<Cell>(hold.key(g).map_err(err)?)?
                .is_some()
            {
                return Err(super::refresh::conflict());
            }
            changes.push(super::refresh::put(
                Cell::ReaderHold(Box::new(hold)),
                g,
                revision,
            )?);
        }
        let outcome=if matches!(&row.selection,ReaderSelection::Pinned(_)){
            SourceOutcome::MaterializationReaderSelected(meta_protocol::source::materialization::ReaderAcquisition::from_row(&row).map_err(err)?)
        }else{SourceOutcome::MaterializationReader(row.intent.digest().map_err(err)?)};

        changes.push(super::refresh::put(
            Cell::Reader(Box::new(row)),
            g,
            revision,
        )?);
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome,
            },
        })
    }
}

/// A deletion plan selected from the original owner's drained execution. The
/// caller stages it only after all receipt and capacity checks have succeeded.
pub(crate) struct ReaderRetirement {
    rows: Vec<(Vec<u8>, Vec<u8>)>,
    terminal_preimage: Option<(Vec<u8>, Vec<u8>)>,
}

impl ReaderRetirement {
    pub(crate) fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        if let Some((key, raw)) = self.terminal_preimage {
            batch
                .compare(Family::State, &key, Some(&raw))
                .map_err(err)?;
        }
        for (key, raw) in self.rows {
            batch
                .compare(Family::State, &key, Some(&raw))
                .map_err(err)?;
            batch.delete(Family::State, &key).map_err(err)?;
        }
        Ok(())
    }
}

/// Called only after terminal task/reader drain is verified by execution
/// retirement. Unlike expiry, a positively accepted terminal journal plus
/// that drain can retire all holds, including an unacknowledged acquisition.
pub(crate) fn plan_reader_retirement(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
    max_event_bytes: u64,
    compare_terminal: bool,
) -> io::Result<ReaderRetirement> {
    select_readers(view, generation, applied, original, Some((max_event_bytes, compare_terminal)))?
        .ok_or_else(|| err("missing execution retirement decision"))
}

/// Reader ownership is immutable. A live pin cannot move to the new owner,
/// and a nonterminal admission cannot release it. Use the retirement roster
/// itself so adding a reader type cannot accidentally enable handoff.
pub(crate) fn shuffle_readers_clear(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
) -> io::Result<bool> {
    if !super::lance_read_control::original_read_control_drained(
        view, generation, applied.index, &original.execution_id,
    )? || !super::retained::active_holds(view, generation, applied, original)?.is_empty() {
        return Ok(false);
    }
    Ok(select_readers(view, generation, applied, original, None)?.is_some())
}

fn select_readers(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    original: &meta_protocol::command::AnchorReceipt,
    retirement: Option<(u64, bool)>,
) -> io::Result<Option<ReaderRetirement>> {
    use meta_storage::{ScanStart, StateFamily};
    let prefix = reader_prefix(generation, &original.execution_id).map_err(err)?;
    let end = meta_protocol::state::prefix_upper_bound(&prefix).map_err(err)?;
    let mut cursor = view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?;
    let mut rows = Vec::new();
    let mut intents = Vec::new();
    loop {
        let page = cursor
            .next_page(
                super::super::SOURCE_PAGE_RECORDS,
                super::super::SOURCE_PAGE_BYTES,
            )
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("materialization retirement made no progress"));
        }
        for record in page.records {
            let (revision, Cell::Reader(row)) = Cell::decode(&record.value).map_err(err)? else {
                return Err(err("materialization reader retirement changed row kind"));
            };
            let owner = &row.intent.owner;
            if revision > applied.index
                || row.key(generation).map_err(err)? != record.key
                || owner.execution_id != original.execution_id
                || owner.owner_id != original.owner_id
                || owner.owner_incarnation != original.owner_incarnation
                || owner.fence != original.fencing_token
            {
                return Err(err(
                    "materialization reader retirement changed original owner",
                ));
            }
            if let Some(hold) = row.hold(revision).map_err(err)? {
                let key = hold.key(generation).map_err(err)?;
                let raw = view
                    .read(Family::State, &key)
                    .map_err(err)?
                    .ok_or_else(|| {
                        err("materialization reader retirement lacks generation hold")
                    })?;
                if Cell::decode(&raw).map_err(err)? != (revision, Cell::ReaderHold(Box::new(hold)))
                {
                    return Err(err(
                        "materialization reader retirement changed generation hold",
                    ));
                }
                rows.push((key, raw));
            }
            intents.push(row.intent);
            rows.push((record.key, record.value));
            if intents.len() > MAX_READER_ROWS {
                return Err(err(
                    "materialization reader retirement exceeded original bounded roster",
                ));
            }
        }
        if !page.has_more {
            break;
        }
    }
    let stage_pin = super::stage_import::retained::retire(
        view, generation, applied.index, original, &mut rows,
    )?;
    let (blob_rows,blob_intents)=super::lance_blob_reader::retire(view,generation,applied,original)?;
    rows.extend(blob_rows);
    let controls=super::lance_read_control::retire(view,generation,applied.index,original)?;
    let had_controls=!controls.is_empty();rows.extend(controls);
    let (paimon_rows, paimon_intents) = super::paimon_reader::retire(view, generation, applied, original)?;
    rows.extend(paimon_rows);
    let (paimon_quality_rows, paimon_quality_intents) = super::paimon_quality_reader::retire(view, generation, applied, original)?;
    rows.extend(paimon_quality_rows);
    let (lance_quality_rows, lance_quality_intents) = super::lance_quality_reader::retire(view,generation,applied,original)?;
    rows.extend(lance_quality_rows);
    let (generated_rows, generated_intents) = super::generation::reader::retire(view, generation, applied, original)?;
    rows.extend(generated_rows);
    let (index_rows,index_intents)=super::generation::native_reader::retire(view,generation,applied,original)?;
    rows.extend(index_rows);
    let Some((max_event_bytes, compare_terminal)) = retirement else {
        return Ok(rows.is_empty().then_some(ReaderRetirement { rows, terminal_preimage: None }));
    };
    let terminal_preimage = if stage_pin.is_none() && !had_controls && intents.is_empty() && blob_intents.is_empty() && paimon_intents.is_empty() && paimon_quality_intents.is_empty() && lance_quality_intents.is_empty() && generated_intents.is_empty() && index_intents.is_empty() {
        None
    } else {
        let Some((_, journal)) = journal::execution_journal(
            view,
            generation,
            applied,
            &original.execution_id,
            max_event_bytes,
            None,
        )?
        else {
            return Err(err("materialization readers lack their original journal"));
        };
        let Some(accepted) = journal.accepted() else {
            return Err(err("materialization reader journal is not accepted"));
        };
        if accepted.terminal.is_none()
            || stage_pin.is_some_and(|pin| pin.selection.owner != accepted.original_owner
                || pin.selection.source.table.tenant != accepted.subject.tenant
                || pin.acceptance != accepted.accepted.acceptance_sha256)
            || index_intents.iter().any(|r| r.owner!=accepted.original_owner || r.subject!=accepted.subject
                || r.acceptance!=accepted.accepted.acceptance_sha256)
            || generated_intents.iter().any(|r| r.owner != accepted.original_owner
                || r.subject != accepted.subject || r.acceptance != accepted.accepted.acceptance_sha256)
            || blob_intents.iter().any(|i| i.owner!=accepted.original_owner || i.actor!=accepted.subject || i.acceptance!=accepted.accepted.acceptance_sha256)
            || paimon_intents.iter().any(|intent| intent.owner != accepted.original_owner
                || intent.actor != accepted.subject || intent.acceptance != accepted.accepted.acceptance_sha256)
            || paimon_quality_intents.iter().any(|intent| intent.original.owner != accepted.original_owner
                || intent.original.actor.tenant != accepted.subject.tenant
                || intent.original.acceptance != accepted.accepted.acceptance_sha256
                || intent.write_commit_fingerprint.is_none() && intent.original.actor.principal != accepted.subject.principal)
            || lance_quality_intents.iter().any(|i| i.parent != accepted.original_owner
                || i.actor.tenant != accepted.subject.tenant || i.acceptance != accepted.accepted.acceptance_sha256
                || i.write_commit_fingerprint.is_none() && i.actor.principal != accepted.subject.principal)
            || intents.iter().any(|intent| {
                intent.owner != accepted.original_owner
                    || intent.subject != accepted.subject
                    || intent.acceptance != accepted.accepted.acceptance_sha256
            })
        {
            return Err(err(
                "materialization readers have no confirmed original terminal journal",
            ));
        }
        if compare_terminal {
            let key = meta_protocol::journal::acceptance::query_acceptance_key(
                generation,
                &original.execution_id,
            )
            .map_err(err)?;
            let raw = view
                .read(Family::State, &key)
                .map_err(err)?
                .ok_or_else(|| err("materialization reader terminal journal disappeared"))?;
            Some((key, raw))
        } else {
            // Direct execution retirement already compared the terminal journal
            // in its execution eligibility check on this same pinned view.
            None
        }
    };
    Ok(Some(ReaderRetirement { rows, terminal_preimage }))
}

/// A retention decision must check this reverse index before collecting a
/// generation. An expired pin still holds until verified execution retirement.
pub(in crate::source) fn generation_has_readers(
    selected: &mut Selected<'_, '_>,
    generation: [u8; 16],
) -> io::Result<bool> {
    let prefix =
        meta_protocol::source::materialization::reader_hold_prefix(selected.generation, generation)
            .map_err(err)?;
    let mut found = false;
    let complete = selected.table_range::<Cell>(&prefix, 1, |selected, page| {
        for (revision, cell) in page.rows {
            let Cell::ReaderHold(hold) = cell else {
                return Err(err("unexpected materialization hold index"));
            };
            if hold.generation != generation || hold.pin_revision != revision {
                return Err(err("materialization hold index changed generation"));
            }
            let Some((at, Cell::Reader(row))) =
                selected.table_cell::<Cell>(hold.intent.key(selected.generation).map_err(err)?)?
            else {
                return Err(err("materialization hold has no reader"));
            };
            if at != revision || row.hold(at).map_err(err)?.as_ref() != Some(hold.as_ref()) {
                return Err(err("materialization hold changed reader"));
            }
            found = true;
        }
        Ok(())
    })?;
    Ok(found || !complete || selected.exhausted)
}
