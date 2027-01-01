// SPDX-License-Identifier: Apache-2.0
//! A foreground refresh freezes the original SQL admission and source heads.
//! Only the native commit transaction can turn the reservation into a generation.
pub(in crate::source) mod native;
mod dependency_terminal;
mod first_snapshot;
pub(in crate::source) mod native_admit;
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{
        IcebergWritePermit, ManagedIcebergCatalogIntent, ManagedIcebergCatalogOutcome, table_key,
    },
    object::ImmutableObjectRef,
    source::materialization::{
        ActiveGeneration, Attempt, CANDIDATE_PREFIX, CANDIDATE_SCHEMA, Capture, Declaration,
        MaterializationCell as Cell, Refresh, Seed, capture_key, clock_key, refresh_key,
    },
    storage::PersistedLogId,
};
use sha2::{Digest, Sha256};

pub(super) fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
pub(super) fn put(cell: Cell, g: u64, revision: u64) -> Result<Change, PlanError> {
    Ok(Change::Put(
        cell.key(g).map_err(err)?,
        cell.encode(revision)
            .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?,
    ))
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    authorize_seed(selected, &refresh.seed(), route, now, provider)
}

pub(super) fn authorize_seed(
    selected: &mut Selected<'_, '_>,
    refresh: &Seed,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SourceAuthorization>> {
    let r = &refresh.request;
    let actor = &r.identity.subject;
    let query = &r.owner.execution_id;
    let Some(subject) = selected.subject(query.as_bytes())? else {
        return Ok(None);
    };
    if subject.principal != actor.principal
        || subject.tenant != actor.tenant
        || subject.query_operation_id != query.as_bytes()
        || subject.statement_sha256 != refresh.subject_statement_sha256().map_err(err)?
    {
        return Ok(None);
    }
    if refresh.bootstrap_create_sha256.is_some() {
        let Some((at, Cell::Declared(row))) =
            selected.table_cell(r.identity.key(selected.generation).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some(claim) = super::materialization::bootstrap(selected, &row)? else {
            return Ok(None);
        };
        if at != claim.definition_revision || !claim.matches(refresh, &row) {
            return Ok(None);
        }
    }
    if refresh.mode_change.is_some()&&super::mode_change::selected(selected,refresh,now)?.is_none(){return Ok(None)}
    let Some(mut auth) =
        statement::authorize_refresh(selected, refresh, subject, route, now, provider)?
    else {
        return Ok(None);
    };
    if let Some(first) = &refresh.first_snapshot {
        let Some(through) = auth.expires_at else { return Ok(None) };
        if !first_snapshot::current(selected, refresh, first, route, now, through, provider)? {
            return Ok(None);
        }
    }
    if refresh.interval.is_some()&&!super::interval_preparation::seed_authorized(refresh,selected,route,now,provider)?{
        return Ok(None)
    }
    if refresh.dependency.is_some(){
        let Some(until)=super::dependency_seed::authorize(selected,refresh,route,now,provider)? else{return Ok(None)};
        auth.expires_at=auth.expires_at.map(|v|v.min(until));
    }
    let Some(owned) = load_acl(selected, &actor.tenant, &actor.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    let Ok(acl) = owned
        .view(&refs)
        .scope_privileges(&actor.principal, &actor.tenant)
    else {
        return Ok(None);
    };
    if !iceberg::covers_tables(
        &acl,
        &r.identity.name.catalog,
        Some(&r.identity.name.schema),
        "CREATE_TABLE",
    ) || !super::materialization::visible(
        selected,
        &r.identity,
        &acl,
        if refresh.bootstrap_create_sha256.is_some() {
            "CREATE_TABLE"
        } else {
            "ALTER"
        },
    )? {
        return Ok(None);
    }
    Ok(Some(auth))
}

pub(super) fn active(
    selected: &mut Selected<'_, '_>,
    refresh: &Seed,
    now: InstantValue,
) -> Result<Box<Declaration>, PlanError> {
    let g = selected.generation;
    let id = &refresh.request.identity;
    let Some((at, Cell::Declared(row))) = selected.table_cell(id.key(g).map_err(err)?)? else {
        return Err(conflict());
    };
    if !refresh.current(&row) || row.updated > now
        ||refresh.mode_change.is_some()&&super::mode_change::selected(selected,refresh,now)?.is_none() {
        return Err(conflict());
    }
    if let Some(schedule) = super::materialization::schedule(selected, &row)? {
        if schedule.lease.as_ref().is_some_and(|lease| {
            lease.execution_id != refresh.request.owner.execution_id || lease.revoked
        }) {
            return Err(conflict());
        }
    }
    let Some((clock, Cell::Clock(tenant))) =
        selected.table_cell(clock_key(g, &id.name.tenant).map_err(err)?)?
    else {
        return Err(conflict());
    };
    if clock < at || tenant != id.name.tenant {
        return Err(conflict());
    }
    for (source, expected) in id.sources.iter().zip(&refresh.source_heads) {
        if source.logical().is_some(){
            let Some((_,_,generation))=super::dependency_seed::selected(selected,refresh,now)? else{return Err(conflict())};
            if generation.generation_revision!=*expected{return Err(conflict())}
            continue;
        }
        let Some(source)=source.ordinary() else{return Err(conflict());};
        let key = table_key(
            g,
            &source.tenant,
            &source.catalog,
            &source.catalog_incarnation,
            &source.schema,
            &source.table,
        )
        .map_err(err)?;
        let Some(SourceCell::ManagedIcebergTable(table)) = selected.source(key)? else {
            return Err(conflict());
        };
        if table.table_uuid != source.table_uuid || table.head_revision != *expected {
            return Err(conflict());
        }
    }
    if let Some(active) = &row.active {
        let key = capture_key(g, &active.id).map_err(err)?;
        let Some((cut, Cell::Capture(capture))) = selected.table_cell(key)? else {
            return Err(conflict());
        };
        if cut > at || !capture.matches(&row, cut) {
            return Err(conflict());
        }
    }
    let published = refresh.publication();
    for key in [
        published.generation_key(g),
        capture_key(g, &published.generation_id),
    ] {
        if selected.table_cell::<Cell>(key.map_err(err)?)?.is_some() {
            return Err(conflict());
        }
    }
    Ok(row)
}

/// A private refresh already has its sole immutable attestation. No second subject
/// may replace it. A write still needs the current table ACL and a complete empty
/// quality roster. The native CAS binds the eventual fingerprint to both originals.
pub(in crate::source) fn writer_deadline(
    selected: &mut Selected<'_, '_>,
    query: &meta_protocol::source::quality::WriteQualityQuery,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    let key = refresh_key(selected.generation, &query.owner.execution_id).map_err(err)?;
    let Some((
        revision,
        Cell::Refresh {
            original: refresh, ..
        },
    )) = selected.table_cell(key)?
    else {
        return Ok(None);
    };
    if !refresh.owns_write_target(query) {
        return Ok(None);
    }
    current_seed(selected, &refresh, revision, route, now, provider)
}

fn current_seed(
    selected: &mut Selected<'_, '_>,
    refresh: &Refresh,
    revision: u64,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    let Some(auth) = authorize(selected, refresh, route, now, provider)? else {
        return Ok(None);
    };
    let Some(expires) = auth.expires_at else {
        return Ok(None);
    };
    match active(selected, &refresh.seed(), now) {
        Ok(_) => {}
        Err(PlanError::Storage(error)) => return Err(error),
        Err(_) => return Ok(None),
    }
    if !super::retained::target_held(selected,refresh,revision,now,expires,route,provider)?{return Ok(None);}
    let key = refresh.prepared_key(selected.generation).map_err(err)?;
    if !matches!(selected.table_cell::<SourceCell>(key)?,Some((at,SourceCell::ManagedIcebergTable(row)))
            if at==revision && row==refresh.prepared)
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(expires))
}

/// Recheck the physical output and the single admitted source in the same applied view
/// as the Worker lease and accepted execution. This never grants an ordinary table read.
pub(in crate::source) fn task_authority(
    selected: &mut Selected<'_, '_>,
    owner: &meta_protocol::source::publication::DdlExecutionOwner,
    acceptance: [u8; 32],
    selection: &meta_protocol::source::materialization::TaskSelection,
    input: &meta_protocol::managed::iceberg::IcebergTaskSelection,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(InstantValue, Box<crate::source::worker::IcebergWriteHead>)>> {
    let key = refresh_key(selected.generation, &owner.execution_id).map_err(err)?;
    let Some((
        revision,
        Cell::Refresh {
            original: refresh, ..
        },
    )) = selected.table_cell(key)?
    else {
        return Ok(None);
    };
    let req = &refresh.request;
    let [source] = req.identity.sources.as_slice() else {
        return Ok(None);
    };
    let Some(source)=source.ordinary() else{return Ok(None)};
    if selection.dependency.is_some() || selection.interval.is_some() || refresh.interval.is_some() || req.owner != *owner
        || req.acceptance != acceptance
        || req.revision != input.authorization_revision
        || refresh.operation_id().map_err(err)? != selection.reservation
        || refresh.prepared.table_uuid != selection.table_uuid
        || source.table_uuid != input.table_uuid
        || source.catalog != input.catalog
        || source.catalog_incarnation != input.catalog_incarnation
        || source.schema != input.schema
        || source.table != input.table
        || refresh.source_heads.as_slice() != [input.snapshot.head_revision]
    {
        return Ok(None);
    }
    let Some(expires) = current_seed(selected, &refresh, revision, route, now, provider)? else {
        return Ok(None);
    };
    let head = crate::source::worker::IcebergWriteHead {
        canonical_metadata_ref: refresh.metadata_reference().map_err(err)?,
        table_location: refresh.prepared.location.clone(),
        metadata_location: refresh.prepared.metadata_location.clone(),
        format_version: refresh.prepared.format_version,
    };
    Ok(Some((expires, Box::new(head))))
}

/// The original dependency writer can read only the exact live generation it
/// pinned and the same reserved private output. The returned MDI1 envelope
/// is selected from that original row; Worker independently verifies the full
/// SDK metadata/file roster before issuing any native task.
pub(in crate::source) fn dependency_task_authority(selected:&mut Selected<'_, '_>,owner:&meta_protocol::source::publication::DdlExecutionOwner,
    acceptance:[u8;32],selection:&meta_protocol::source::materialization::TaskSelection,input:&meta_protocol::managed::iceberg::IcebergTaskSelection,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)
    ->io::Result<Option<(InstantValue,Box<crate::source::worker::IcebergWriteHead>,Vec<u8>)>>{
    use meta_protocol::{managed::iceberg::IcebergInputProvenance,source::materialization::{capture_key,dependency_native_evidence}};
    let Some(signed)=&selection.dependency else{return Ok(None)};
    let key=refresh_key(selected.generation,&owner.execution_id).map_err(err)?;
    let Some((revision,Cell::Refresh{original:refresh,..}))=selected.table_cell::<Cell>(key)? else{return Ok(None)};
    let req=&refresh.request;
    if selection.interval.is_some()||refresh.interval.is_some()||refresh.dependency.is_none()||req.owner!=*owner||req.acceptance!=acceptance||req.revision!=input.authorization_revision
        ||refresh.operation_id().map_err(err)?!=selection.reservation||refresh.prepared.table_uuid!=selection.table_uuid{return Ok(None)}
    let Some(until)=current_seed(selected,&refresh,revision,route,now,provider)? else{return Ok(None)};
    let Some((pin,row,generation))=super::dependency_seed::selected(selected,&refresh.seed(),now)? else{return Ok(None)};
    if input.snapshot.snapshot_id==0 || signed.empty!=(input.data_sha256==meta_protocol::source::materialization::empty_dependency_roster())
        ||pin!=signed.pin_revision||row.intent.publication_revision!=signed.publication_revision||row.intent.digest().map_err(err)?!=signed.reader_intent_sha256
        ||input.catalog!=row.intent.logical.catalog||input.catalog_incarnation!=generation.catalog_incarnation||input.catalog_revision!=generation.catalog_revision
        ||input.schema!=CANDIDATE_SCHEMA||input.table!=generation.physical||input.table_uuid!=generation.table_uuid
        ||input.snapshot.head_revision!=generation.native_head_revision||input.snapshot.snapshot_id!=generation.native_snapshot||input.snapshot.head_sha256!=generation.native_head_sha256{return Ok(None)}
    let Some((_,Cell::Capture(capture)))=selected.table_cell::<Cell>(capture_key(selected.generation,&generation.generation).map_err(err)?)? else{return Ok(None)};
    let Some(SourceCell::ManagedIcebergTable(source))=selected.source(capture.table_key(selected.generation).map_err(err)?)? else{return Ok(None)};
    let key=published::source_head_identity_key(selected.generation,&source.table_identity(),&source.catalog_incarnation).map_err(err)?;
    let Some(SourceCell::IcebergHead(head))=selected.source(key)? else{return Ok(None)};
    // A retained pin names a particular capture, metadata object and accepted
    // snapshot. The selected physical root must still belong to that same cut.
    if meta_protocol::source::materialization::ReaderGeneration::select(&capture,&source,&head)
        .ok().as_ref()!=Some(&generation) {return Ok(None)}
    let IcebergInputProvenance::NativeMembershipEvidence{digest,canonical,namespace}=IcebergInputProvenance::selected_native(&head,true).map_err(err)? else{return Ok(None)};
    let Some(policy)=super::native_origin::current_for_identity(selected,route,now,provider,&head.identity)? else{return Ok(None)};
    if digest!=input.roster_sha256||!crate::source::apply::native_origin::historical::matches(selected, &policy, &namespace)?||selected.exhausted{return Ok(None)}
    let evidence=dependency_native_evidence(&row,signed,&canonical,digest,&source.location).map_err(err)?;
    let output=Box::new(crate::source::worker::IcebergWriteHead{canonical_metadata_ref:refresh.metadata_reference().map_err(err)?,
        table_location:refresh.prepared.location.clone(),metadata_location:refresh.prepared.metadata_location.clone(),format_version:refresh.prepared.format_version});
    Ok(Some((until.min(row.valid_through),output,evidence)))
}

/// Original two-role interval must have consumed its one pre-freeze preparation.
pub(in crate::source) fn interval_task_authority(selected:&mut Selected<'_, '_>,owner:&meta_protocol::source::publication::DdlExecutionOwner,
    acceptance:[u8;32],selection:&meta_protocol::source::materialization::TaskSelection,input:&meta_protocol::managed::iceberg::IcebergTaskSelection,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider)
    ->io::Result<Option<(InstantValue,Box<crate::source::worker::IcebergWriteHead>,Vec<u8>)>>{
    use meta_protocol::source::materialization::interval_native_evidence;
    let Some(signed)=&selection.interval else{return Ok(None)};
    let Some((revision,Cell::Refresh{original:refresh,retained_interval_sha256,..}))=selected.table_cell::<Cell>(
        refresh_key(selected.generation,&owner.execution_id).map_err(err)?)? else{return Ok(None)};
    let req=&refresh.request;
    let Some(interval)=&refresh.interval else{return Ok(None)};
    if selection.dependency.is_some()||refresh.dependency.is_some()||req.owner!=*owner||req.acceptance!=acceptance
        ||req.revision!=signed.authorization_revision||interval.preparation_sha256!=signed.preparation
        ||interval.exact_sdk_interval_sha256!=signed.interval_sha256||interval.kind!=signed.kind
        ||interval.grouped!=signed.grouped
        ||retained_interval_sha256!=Some(signed.retained_roster_sha256)
        ||refresh.operation_id().map_err(err)?!=selection.reservation||refresh.prepared.table_uuid!=selection.table_uuid
        ||input.table_uuid!=signed.target.uuid||input.snapshot.snapshot_id!=signed.target.snapshot||input.roster_sha256!=signed.target.membership_sha256{return Ok(None)}
    let Some(until)=current_seed(selected,&refresh,revision,route,now,provider)? else{return Ok(None)};
    let Some((preparation,target,before,base))=super::interval_preparation::current(&refresh.seed(),selected,route,now,provider,true)? else{return Ok(None)};
    if preparation.consumed_at.map(|p|p.index)!=Some(revision)||!signed.matches(&preparation,&base,&target)
        ||selected.exhausted{return Ok(None)}
    let evidence=match interval_native_evidence(&preparation,signed,&target,&before,&base){Ok(value)=>value,Err(_)=>return Ok(None)};
    let output=Box::new(crate::source::worker::IcebergWriteHead{canonical_metadata_ref:refresh.metadata_reference().map_err(err)?,
        table_location:refresh.prepared.location.clone(),metadata_location:refresh.prepared.metadata_location.clone(),format_version:refresh.prepared.format_version});
    Ok(Some((until,output,evidence)))
}

/// A no-input private task still needs the actual original ordinary empty
/// declaration, exact immutable schema and the same confirmed output reservation.
pub(in crate::source) fn empty_task_authority(
    selected:&mut Selected<'_, '_>,owner:&meta_protocol::source::publication::DdlExecutionOwner,
    tenant:&str,principal:&str,acceptance:[u8;32],empty:&meta_protocol::source::materialization::EmptyTaskSelection,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<(InstantValue,Box<crate::source::worker::IcebergWriteHead>,Vec<u8>)>>{
    let key=refresh_key(selected.generation,&owner.execution_id).map_err(err)?;
    let Some((revision,Cell::Refresh{original:refresh,..}))=selected.table_cell(key)? else {return Ok(None);};
    let req=&refresh.request;
    let [source]=req.identity.sources.as_slice() else {return Ok(None);};
    let Some(source)=source.ordinary() else{return Ok(None)};
    if empty.output.dependency.is_some() || empty.output.interval.is_some() || refresh.interval.is_some() || req.owner!=*owner || req.acceptance!=acceptance || req.revision!=empty.authorization_revision
        || req.identity.catalog_revision!=empty.catalog_revision || refresh.operation_id().map_err(err)?!=empty.output.reservation
        || refresh.prepared.table_uuid!=empty.output.table_uuid || source.table_uuid!=empty.source_uuid
        || source.catalog!=empty.catalog || source.catalog_incarnation!=empty.catalog_incarnation
        || source.schema!=empty.schema || source.table!=empty.table || refresh.source_heads.as_slice()!=[1] {
        return Ok(None);
    }
    let Some(until)=current_seed(selected,&refresh,revision,route,now,provider)? else {return Ok(None);};
    let request=empty.request(tenant,principal,owner.clone(),acceptance).map_err(err)?;
    let Some(actual)=crate::source::read::select_empty_for_frozen_refresh(selected,&request,now,until)? else{return Ok(None);};
    if !empty.admits(&actual) || selected.exhausted {return Ok(None);}
    let evidence=empty.canonical_evidence(&actual).map_err(err)?;
    let head=Box::new(crate::source::worker::IcebergWriteHead{
        canonical_metadata_ref:refresh.metadata_reference().map_err(err)?,table_location:refresh.prepared.location.clone(),
        metadata_location:refresh.prepared.metadata_location.clone(),format_version:refresh.prepared.format_version,
    });
    Ok(Some((actual.valid_through.min(until),head,evidence)))
}

/// Stage the SDK's first metadata version, never an ordinary DDL target. The enclosing
/// transition owns the SQL admission, name, physical UUID, storage root and original receipt.
pub(super) fn prepare(
    selected: &mut Selected<'_, '_>,
    row: &meta_protocol::managed::iceberg::ManagedIcebergTable,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    use meta_protocol::managed::iceberg::{ManagedIcebergNamespace, namespace_key};
    let ns = ManagedIcebergNamespace {
        tenant: row.tenant.clone(),
        catalog: row.catalog.clone(),
        catalog_revision: row.catalog_revision,
        catalog_incarnation: row.catalog_incarnation.clone(),
        namespace: row.namespace.clone(),
        properties: vec![],
        revision: 1,
    };
    let key = namespace_key(
        selected.generation,
        &row.tenant,
        &row.catalog,
        &row.catalog_incarnation,
        &row.namespace,
    )
    .map_err(err)?;
    let mut changes = match selected.source(key)? {
        Some(SourceCell::ManagedIcebergNamespace(prior))
            if prior.revision == 1
                && prior.properties.is_empty()
                && prior.catalog_revision <= ns.catalog_revision =>
        {
            vec![]
        }
        None => selected
            .plan_row(None, Some(&ns), revision)?
            .ok_or_else(conflict)?,
        _ => return Err(conflict()),
    };
    if !selected.publication_name_available(
        &row.catalog_incarnation,
        &meta_protocol::source::acl::TableIdentity {
            tenant: row.tenant.clone(),
            catalog: row.catalog.clone(),
            schema: row.namespace.clone(),
            table: row.table.clone(),
        },
    )? {
        return Err(conflict());
    }
    changes.extend(
        selected
            .plan_row(None, Some(row), revision)?
            .ok_or_else(conflict)?,
    );
    Ok(changes)
}

impl Transition<'_> {
    pub(super) fn freeze_refresh(
        &mut self,
        selected: &mut Selected<'_, '_>,
        refresh: &Refresh,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some(auth)=authorize(selected,refresh,&cmd.route,cmd.observed_at,self.provider)? else{return Err(PlanError::Denied)};
        let Some(through)=auth.expires_at else{return Err(PlanError::Denied)};
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let declaration=active(selected, &refresh.seed(), cmd.observed_at)?;
        let Some(schedule)=super::materialization::schedule(selected,&declaration)? else {return Err(conflict());};
        let Some(admission)=selected.admission(refresh.request.owner.execution_id.as_bytes())? else{return Err(PlanError::Denied);};
        use meta_protocol::source::materialization::history::{AttemptOrigin,Trigger};
        let trigger=if refresh.bootstrap_create_sha256.is_some() {
            Trigger::Creation
        } else if matches!(admission.origin,meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(_)) {
            Trigger::Scheduled
        } else {
            Trigger::Manual
        };
        let definition_revision=if refresh.mode_change.is_some(){
            super::mode_change::selected(selected,&refresh.seed(),cmd.observed_at)?.and_then(|row|row.committed)
                .ok_or(PlanError::Denied)?.index
        }else{schedule.definition_revision};
        let history_origin=Some(AttemptOrigin{definition_revision,trigger});
        let g = selected.generation;
        let history=Attempt::selected_origin(refresh,cmd.observed_at,None,history_origin);
        if selected
            .table_cell::<Cell>(history.key(g).map_err(err)?)?
            .is_some()
        {
            return Err(conflict());
        }
        let (target,mut retention)=super::retained::freeze_target(selected,refresh,definition_revision,self.applied,cmd.observed_at,through,&cmd.route,self.provider)?;
        let retained_target_sha256=target.original_digest().map_err(err)?;
        let (retained_interval_sha256,interval_retention)=super::retained::freeze_interval(selected,refresh,&declaration,&target,self.applied,&cmd.route,cmd.observed_at,self.provider)?;
        retention.extend(interval_retention);
        let entry = Cell::Refresh {
            original: Box::new(refresh.clone()),
            accepted_at: cmd.observed_at,
            history_origin,
            retained_target_sha256:Some(retained_target_sha256),retained_interval_sha256,
        };
        if selected
            .table_cell::<Cell>(entry.key(g).map_err(err)?)?
            .is_some()
        {
            return Err(conflict());
        }
        let applied_revision = self.applied.index;
        Ok(Mutation {
            changes: {
                let mut changes = retention;
                changes.extend(super::seed::consume(selected, refresh)?);
                changes.extend(prepare(selected, &refresh.prepared, applied_revision)?);
                changes.push(put(entry, g, applied_revision)?);
                changes.push(put(Cell::Attempt(Box::new(history)), g, applied_revision)?);
                changes.push(put(
                    Cell::Clock(refresh.request.identity.name.tenant.clone()),
                    g,
                    applied_revision,
                )?);
                changes
            },
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::MaterializationRefresh(
                    cmd.operation_id
                        .as_slice()
                        .try_into()
                        .map_err(|_| err("invalid refresh commitment"))?,
                ),
            },
        })
    }
}

pub(in crate::source) fn reserved(namespace: &str, table: &str) -> bool {
    namespace.eq_ignore_ascii_case(CANDIDATE_SCHEMA)
        || table.to_ascii_lowercase().starts_with(CANDIDATE_PREFIX)
        || table.to_ascii_lowercase().starts_with("__pg_dt_")
}

// The public catalog must not mutate a native generation. A guarded first commit
// still has to match the durable reservation in publish() below.
pub(super) fn public_mutation(
    action: &meta_protocol::managed::iceberg::ManagedIcebergCatalogAction,
) -> bool {
    use meta_protocol::managed::iceberg::ManagedIcebergCatalogAction::*;
    match action {
        CreateNamespace { namespace, .. }
        | AlterNamespace { namespace, .. }
        | DropNamespace { namespace, .. } => !reserved(namespace, ""),
        RenameTable {
            namespace,
            table,
            new_namespace,
            new_table,
            ..
        } => !reserved(namespace, table) && !reserved(new_namespace, new_table),
        CommitTable {
            permit: Some(_), ..
        } => true,
        CreateTable {
            namespace, table, ..
        }
        | DropTable {
            namespace, table, ..
        }
        | CommitTable {
            namespace, table, ..
        }
        | IndexReference {namespace,table,..}
        | ColumnTag {
            namespace, table, ..
        } => !reserved(namespace, table),
    }
}

struct Commit<'a> {
    intent: &'a ManagedIcebergCatalogIntent,
    permit: &'a IcebergWritePermit,
    output: &'a ManagedIcebergCatalogOutcome,
}
impl Commit<'_> {
    fn matches(&self, refresh: &Refresh) -> bool {
        let id = &refresh.request.identity;
        let permit = self.permit;
        permit.stream.is_none()
            && permit.generated.is_none()
            && permit.proof.is_none()
            && permit.owner == refresh.request.owner
            && permit.acceptance_sha256 == refresh.request.acceptance
            && permit.authorization_revision == refresh.request.revision
            && self.intent.principal == id.subject.principal
            && self.intent.tenant == id.subject.tenant
            && self.intent.catalog == id.name.catalog
            && self.intent.catalog_revision == id.catalog_revision
            && self.intent.catalog_incarnation == id.catalog_incarnation
            && self.output.namespace == CANDIDATE_SCHEMA
            && self.output.table == refresh.candidate()
            && self.output.table_uuid == refresh.prepared.table_uuid
            && refresh.owns_metadata(&self.output.metadata_location)
            && matches!(
                &self.intent.action,
                meta_protocol::managed::iceberg::ManagedIcebergCatalogAction::CommitTable {
                    expected_head_revision: 1, expected_metadata_location,format_version,..
                } if expected_metadata_location == &refresh.prepared.metadata_location
                    && *format_version == refresh.prepared.format_version
            )
            && self.output.head_revision == 2
    }
}

pub(super) fn publish(
    selected: &mut Selected<'_, '_>,
    cmd: &SourceAuthorityCommand,
    permit: &IcebergWritePermit,
    receipt: &SourceAuthorityReceipt,
    plan: &journal::write::WriteCommitPlan,
    applied: PersistedLogId,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<Vec<Change>, PlanError> {
    let SourceIntent::ManagedIcebergCatalog(intent) = &cmd.intent else {
        return Err(PlanError::Denied);
    };
    let SourceOutcome::ManagedIcebergCatalog(output) = &receipt.outcome else {
        return Err(PlanError::Denied);
    };
    let g = selected.generation;
    let key = refresh_key(g, &permit.owner.execution_id).map_err(err)?;
    let Some((
        frozen,
        Cell::Refresh {
            original: refresh,
            accepted_at,
            history_origin,
            retained_target_sha256,retained_interval_sha256,
        },
    )) = selected.table_cell::<Cell>(key.clone())?
    else {
        return if reserved(&output.namespace, &output.table) {
            Err(PlanError::Denied)
        } else {
            Ok(Vec::new())
        };
    };
    let original = Commit {
        intent,
        permit,
        output,
    };
    // All four private output purposes use this one original publication CAS.
    // The native plan below requires their typed original admission, exact
    // retained source roles, actual sole terminal/election and verified SDK
    // preparation. No interval or dependency may use a plain pointer commit.
    if !original.matches(&refresh)
        || current_seed(selected,&refresh,frozen,&cmd.route,cmd.observed_at,provider)?.is_none()
    {
        return Err(PlanError::Denied);
    }
    let declaration = active(selected, &refresh.seed(), cmd.observed_at)?;
    let schedule = super::materialization::schedule(selected, &declaration)?;
    let mode=if refresh.mode_change.is_some(){
        Some(super::mode_change::selected(selected,&refresh.seed(),cmd.observed_at)?.ok_or(PlanError::Denied)?)
    }else{None};
    let native_changes =
        native::plan_publication(selected, &refresh, permit, cmd, output, applied, provider)?;
    let references = plan.references()?;
    let original = |raw: &[u8]| ImmutableObjectRef::decode(raw, 1024 * 1024).map_err(err);
    let mut captured_declaration=declaration.clone();
    if let Some(mode)=&mode{
        captured_declaration.original=mode.original().ok_or(PlanError::Denied)?.clone();
        captured_declaration.reserved=mode.pending.reserved;
        captured_declaration.cuts=mode.pending.cuts;
        // The capture's declaration is the verified new definition. It has
        // no previous generation under that definition before this exact CAS.
        captured_declaration.active=None;
    }
    let mut next = captured_declaration.clone();
    next.epoch = refresh.request.epoch;
    next.updated = cmd.observed_at;
    next.active = Some(ActiveGeneration {
        id: refresh.generation(),
        revision: applied.index,
        published_at: cmd.observed_at,
    });
    let before = Attempt::selected_origin(&refresh, accepted_at, None,history_origin);
    let expected = before.key(g).map_err(err)?;
    if !matches!(selected.table_cell::<Cell>(expected)?,Some((at, Cell::Attempt(previous))) if at==frozen && *previous==before)
    {
        return Err(conflict());
    }
    let completed = Attempt::selected_origin(&refresh, accepted_at, Some(cmd.observed_at),history_origin);
    let capture = Capture {
        refresh: *refresh,
        declaration: *captured_declaration,
        table_uuid: output.table_uuid,
        head_revision: output.head_revision,
        metadata_location_sha256: Sha256::digest(output.metadata_location.as_bytes()).into(),
        commit_fingerprint: permit.commit_fingerprint,
        applied,
        accepted_at,
        history_origin,
        retained_target_sha256,retained_interval_sha256,
        redo: original(&references.canonical_redo_ref)?,
        published_at: cmd.observed_at,
        proposal: original(&references.canonical_proposal_ref)?,
    };
    let revision = applied.index;
    let mut changes = native_changes;
    super::materialization::revoke_bootstrap(selected, &declaration, &mut changes)?;
    if let Some(schedule) = schedule {
        let request = &capture.refresh.request;
        let Some(admission) = selected.admission(request.owner.execution_id.as_bytes())? else {
            return Err(PlanError::Denied);
        };
        let lease =
            if let meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(run) =
                admission.origin
            {
                let Some(exact) = schedule.lease.as_ref() else {
                    return Err(conflict());
                };
                if !crate::source::read::materialization_schedule::lease_matches(exact, run)
                    || exact.execution_id != request.owner.execution_id
                {
                    return Err(PlanError::Denied);
                }
                Some(exact)
            } else {
                None
            };
        let mut next_schedule = schedule
            .publication(
                capture.declaration.epoch,
                capture.refresh.generation(),
                cmd.observed_at,
                lease,
            )
            .map_err(|_| conflict())?;
        if let Some(mode)=&mode{
            next_schedule.definition_revision=mode.committed.ok_or(PlanError::Denied)?.index;
        }
        if next_schedule.object_epoch != next.epoch {
            return Err(conflict());
        }
        changes.push(put(Cell::Schedule(Box::new(next_schedule)), g, revision)?);
    }
    super::materialization::defer_generation(
        selected,
        &declaration,
        Some(capture.refresh.generation()),
        cmd.observed_at,
        revision,
        &mut changes,
    )?;
    changes.extend([
        put(Cell::Clock(next.identity.name.tenant.clone()), g, revision)?,
        put(Cell::Capture(Box::new(capture)), g, revision)?,
        put(Cell::Attempt(Box::new(completed)), g, revision)?,
        put(Cell::Declared(next), g, revision)?,
        Change::Delete(key),
    ]);
    Ok(changes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::managed::iceberg::ManagedIcebergCatalogAction::*;
    #[test]
    fn native_generation_cannot_be_replaced_through_ordinary_ddl() {
        let rename = |schema: &str, name: &str, new_schema: &str, new_table: &str| RenameTable {
            permit: None,
            namespace: schema.into(),
            table: name.into(),
            new_namespace: new_schema.into(),
            new_table: new_table.into(),
            table_uuid: [1; 16],
            expected_head_revision: 1,
            expected_metadata_location: "s3://obj/original".into(),
        };
        assert!(public_mutation(&rename("sales", "x", "sales", "y")));
        for (ns, name) in [
            (CANDIDATE_SCHEMA, "x"),
            ("sales", "__pangrova_mat_f"),
            ("sales", "__PG_DT_F"),
        ] {
            assert!(!public_mutation(&rename(ns, name, "sales", "y")));
            assert!(!public_mutation(&rename("sales", "x", ns, name)));
            assert!(!public_mutation(&CommitTable {
                namespace: ns.into(),
                table: name.into(),
                table_uuid: [1; 16],
                expected_head_revision: 1,
                expected_metadata_location: "s3://obj/original".into(),
                format_version: 2,
                next_metadata_location: "s3://obj/next".into(),
                permit: None
            }));
        }
    }
    #[test]
    fn prepared_generation_has_one_physical_identity_and_one_root() {
        use crate::source::tests::source_test_db;
        use meta_protocol::{
            managed::iceberg::ManagedIcebergTable,
            storage::{PersistedMembership, PersistedStoredMembership},
        };
        use meta_storage::{AtomicBatch, CommitOutcome, Family};
        let (root, db, bounds) = source_test_db("materialization-candidate");
        let table = |name: &str, uuid: u8, location: &str| ManagedIcebergTable {
            ordinary: None,
            generated: None,
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "lake-1".into(),
            catalog_revision: 2,
            namespace: CANDIDATE_SCHEMA.into(),
            table: format!("__pangrova_mat_{name}"),
            table_uuid: [uuid; 16],
            location: location.into(),
            metadata_location: format!("{location}/metadata/v1.json"),
            previous_metadata_location: None,
            format_version: 2,
            head_revision: 1,
            column_tags: Default::default(),
        };
        let plan = |row: &ManagedIcebergTable, revision| {
            let view = db.read_view().unwrap();
            let mut selected = Selected::at_prior(
                &view,
                2,
                PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: revision - 1,
                },
                PersistedStoredMembership {
                    log_id: None,
                    membership: PersistedMembership {
                        configs: vec![vec![1]],
                        nodes: vec![(1, "node:1".into())],
                    },
                },
                crate::ApplyLimits {
                    max_anchors: 10,
                    max_receipt_bytes: 32768,
                    scan_records: 128,
                    scan_bytes: 1048576,
                },
            );
            prepare(&mut selected, row, revision)
        };
        let row = table("a", 1, "s3://bucket/root/one");
        let Ok(changes) = plan(&row, 5) else {
            panic!("valid native generation rejected")
        };
        // Namespace, physical name, stable UUID and root are in the same prepared batch.
        assert_eq!(changes.len(), 4);
        let mut batch = AtomicBatch::new(bounds);
        for change in changes {
            let Change::Put(key, value) = change else {
                panic!("unexpected delete")
            };
            batch.put(Family::State, &key, &value).unwrap();
        }
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        for retry in [
            row.clone(),
            table("b", 1, "s3://bucket/root/two"),
            table("b", 2, "s3://bucket/root/one"),
        ] {
            assert!(matches!(
                plan(&retry, 6),
                Err(PlanError::Rejected(SourceAuthorityRejection::Conflict))
            ));
        }
        assert!(
            matches!(plan(&table("b",2,"s3://bucket/root/two"),6),Ok(changes) if changes.len()==3)
        );
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}
