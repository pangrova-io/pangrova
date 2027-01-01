// SPDX-License-Identifier: Apache-2.0
//! One table, one immutable metadata object and one complete ACL policy in one pinned view.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::{
        format::{ManagedFormat, NativeNameIndex},
        iceberg::{
            IcebergIdentity, IcebergInput, IcebergInputProvenance, IcebergInputRequest,
            IcebergReadPurpose, IcebergSnapshot, ManagedIcebergTable,
        },
    },
    source::{
        acl::IcebergReadPolicy, catalog::CatalogDescriptor, quality::QualityTarget,
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub struct IcebergInputContext<'a> {
    pub source_route: &'a MetaScopeRoute,
    pub transport: &'a SourceTransportActor,
    pub now: InstantValue,
    pub provider: &'a rustls::crypto::CryptoProvider,
}

/// This is input discovery only. Missing authority, metadata, policy or evidence
/// is never a positive observation, including for an apparently empty table.
pub fn read_iceberg_input(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    context: &IcebergInputContext<'_>,
    request: &IcebergInputRequest,
) -> io::Result<Option<IcebergInput>> {
    if context.now.validate_micros().is_err() || request.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(mut through) = selected_reader_deadline(
        &mut selected,
        context.source_route,
        context.transport,
        context.now,
    )?
    else {
        return Ok(None);
    };
    if let IcebergReadPurpose::DatasetSnapshot(r)=&request.purpose {
        let result=crate::source::apply::training::ordinary_iceberg::dataset_input(&mut selected,r,request,context,through)?;
        return retained_native_route(&mut selected, context, result);
    }
    if let IcebergReadPurpose::MaterializationReader { intent, pin_revision, columns } = &request.purpose {
        if intent.owner.coordinator_certificate_sha256 != context.transport.certificate_sha256
            || intent.owner.coordinator_enrollment_revision != context.transport.enrollment_revision
        {
            return Ok(None);
        }
        let result=crate::source::apply::materialization_reader::native::select_native(
            &mut selected, intent, *pin_revision, request, columns, context.source_route,
            context.now, through, context.provider,
        )?;
        return retained_native_route(&mut selected,context,result);
    }
    if let IcebergReadPurpose::EmptyDeclaration { owner, acceptance_sha256 } = &request.purpose {
        if owner.coordinator_certificate_sha256 != context.transport.certificate_sha256
            || owner.coordinator_enrollment_revision != context.transport.enrollment_revision {
            return Ok(None);
        }
        let Some(held)=selected.ddl_owner(owner,context.source_route,context.now)? else {return Ok(None)};
        let Some((_,admission,receipt))=super::live_freeze(
            &mut selected,context.source_route,owner.execution_id.as_bytes(),context.now)? else {return Ok(None)};
        if admission.owner.tenant != request.tenant
            || admission.owner.principal != request.principal
            || held.anchor.query_tenant.as_deref() != Some(request.tenant.as_str())
            || crate::source::publication::require_freeze_outcome(&admission, &receipt).is_err()
        {
            return Ok(None);
        }
        let mut horizon = through
            .min(held.member_expires_at)
            .min(held.anchor.anchor.expires_at)
            .min(admission.expires_at);
        // A scheduled occurrence is never an ordinary DDL grant. It can observe only the
        // single physical source of its own declaration while its original lease is active.
        let expected = if let meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(run) =
            admission.origin
        {
            let Some(selection) = selected.scheduled_materialization(
                run, &admission.owner, Some(owner), context.now,
            )? else {
                return Ok(None);
            };
            let [declared] = selection.declaration.identity.sources.as_slice() else {
                return Ok(None);
            };
            let Some(source) = declared.ordinary() else {
                return Ok(None);
            };
            if selection.schedule.lease.is_none()
                || run.authorization_revision != request.authorization_revision
                || source.tenant != request.tenant
                || source.catalog != request.catalog
                || source.catalog_incarnation != request.catalog_incarnation
                || source.schema != request.schema
                || source.table != request.table
                || request.table_uuid.is_some_and(|id| id != source.table_uuid)
                || !journal::permits_active_statement(
                    &mut selected, owner, *acceptance_sha256, &admission, context.now, context.provider,
                )?
            {
                return Ok(None);
            }
            horizon = horizon.min(selection.until);
            Some(source.table_uuid)
        } else {
            if !journal::permits_ddl_statement(
                &mut selected, owner, *acceptance_sha256, &admission, context.now, context.provider,
            )? {
                return Ok(None);
            }
            None
        };
        if horizon <= context.now || selected.exhausted {
            return Ok(None);
        }
        return Ok(select_impl(&mut selected, request, context.now, horizon, false, true)?
            .filter(|input| expected.is_none_or(|uuid| input.table.table_uuid == uuid)));
    }
    if matches!(request.purpose, IcebergReadPurpose::Quality { .. }) {
        let Some(expiry) = journal::quality_expiry(&mut selected, context, request)? else {
            return Ok(None);
        };
        through = through.min(expiry);
    }
    if through <= context.now || selected.exhausted {
        return Ok(None);
    }
    let result=select(
        &mut selected,request,context.now,through,request.purpose == IcebergReadPurpose::Write,
    )?;
    retained_native_route(&mut selected,context,result)
}

fn retained_native_route(s:&mut Selected<'_,'_>, ctx:&IcebergInputContext<'_>,result:Option<IcebergInput>)
    ->io::Result<Option<IcebergInput>>{
    if let Some(IcebergInput{provenance:IcebergInputProvenance::OrdinaryFirstWrite(_)|IcebergInputProvenance::OrdinaryPositiveWrite{..},table,..})=&result {
        // Fail before issuing the first Worker task or creating orphan objects when the native producer is unqualified.
        let Some(policy)=crate::source::apply::native_origin::current_for_append(s,ctx.source_route,ctx.now,ctx.provider,table)? else{return Ok(None);};
        if s.exhausted || policy.body.writer.certificate_sha256!=ctx.transport.certificate_sha256
                || policy.body.writer.enrollment_revision!=ctx.transport.enrollment_revision {return Ok(None);}
    }
    if let Some(IcebergInput{provenance:IcebergInputProvenance::NativeMembershipEvidence{namespace,..},table,..})=&result {
        let Some(current)=crate::source::apply::native_origin::current_for_table(s,ctx.source_route,ctx.now,ctx.provider,table)? else{return Ok(None)};
        // This new private physical route never substitutes a latest proof or ignores a
        // rotated/different allocation. Digest-only public/signed reads remain unchanged.
        if !crate::source::apply::native_origin::historical::matches(s, &current, namespace)? || s.exhausted {return Ok(None)}
    }
    Ok(result)
}

pub(in crate::source) fn select(
    selected: &mut Selected<'_, '_>,
    request: &IcebergInputRequest,
    now: InstantValue,
    valid_through: InstantValue,
    insert: bool,
) -> io::Result<Option<IcebergInput>> {
    select_impl(selected,request,now,valid_through,insert,false)
}

/// The frozen private writer has already verified original subject, owner and
/// selected epoch before invoking this scope. Not a generic scan selection.
pub(in crate::source) fn select_empty_for_frozen_refresh(
    selected:&mut Selected<'_, '_>, request:&IcebergInputRequest, now:InstantValue, through:InstantValue,
)->io::Result<Option<IcebergInput>>{
    select_impl(selected,request,now,through,false,true)
}

fn select_impl(
    selected:&mut Selected<'_, '_>, request:&IcebergInputRequest, now:InstantValue,
    valid_through:InstantValue, insert:bool, empty_owner:bool,
) -> io::Result<Option<IcebergInput>> {
    if matches!(request.purpose, IcebergReadPurpose::MaterializationReader { .. })
        || empty_owner != matches!(request.purpose,IcebergReadPurpose::EmptyDeclaration { .. }) {
        // A private reader can only enter the dedicated owner/pin proof path.
        return Ok(None);
    }
    let g = selected.generation;
    let Some(owned) = load_acl(selected, &request.tenant, &request.principal)? else {
        return Ok(None);
    };
    if insert != (request.purpose == IcebergReadPurpose::Write) {
        return Ok(None);
    }
    if insert {
        let refs = owned.refs();
        let Ok(acl) = owned
            .view(&refs)
            .scope_privileges(&request.principal, &request.tenant)
        else {
            return Ok(None);
        };
        // Name-only grants cannot follow a table recreated under the same name.
        if !["INSERT", "ALTER", "SELECT"].iter().all(|privilege| {
            iceberg::covers_tables(&acl, &request.catalog, Some(&request.schema), privilege)
        }) {
            return Ok(None);
        }
    }
    let key = catalog::catalog_current_key(g, &request.catalog).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
        return Ok(None);
    };
    if catalog.incarnation != request.catalog_incarnation
        || catalog.revision != request.catalog_revision
        || !iceberg::serving(&catalog, &request.tenant)
    {
        return Ok(None);
    }
    let Some(table) = iceberg::identity::resolve(
        selected,
        &request.tenant,
        &request.catalog,
        &request.catalog_incarnation,
        request.catalog_revision,
        &request.schema,
        &request.table,
        None,
    )?
    else {
        return Ok(None);
    };
    if table.catalog_revision != request.catalog_revision
        || request.table_uuid.is_some_and(|id| id != table.table_uuid)
        || !rule_matches(selected, request, &table, now)?
    {
        return Ok(None);
    }
    if empty_owner {
        let Some((policy,proof))=selected.ordinary_empty_read(&table,&owned,&request.principal,
            request.authorization_revision)? else {return Ok(None);};
        let snapshot=IcebergSnapshot::empty_declaration(&table,proof).map_err(err)?;
        if selected.exhausted || request.snapshot.as_ref().is_some_and(|wanted|wanted!=&snapshot) {
            return Ok(None);
        }
        return Ok(Some(IcebergInput {table,snapshot,provenance:IcebergInputProvenance::EmptyDeclaration(proof),
            policy,valid_through}));
    }
    if insert && table.ordinary.is_some() {
        let Some((policy,proof))=selected.ordinary_first_write(&table,&owned,&request.principal,request.authorization_revision)? else{return Ok(None);};
        let snapshot=IcebergSnapshot::ordinary_first_write(&table,proof).map_err(err)?;
        if selected.exhausted || request.snapshot.as_ref().is_some_and(|wanted|wanted!=&snapshot){return Ok(None);}
        return Ok(Some(IcebergInput{table,snapshot,provenance:IcebergInputProvenance::OrdinaryFirstWrite(proof),policy,valid_through}));
    }
    if insert && table.generated.is_some() {
        let Some((policy, proof)) = selected.generated_write_policy(
            &table,
            &owned,
            &request.principal,
            request.authorization_revision,
        )?
        else {
            return Ok(None);
        };
        let snapshot = IcebergSnapshot::generated_write(&table, proof).map_err(err)?;
        if selected.exhausted
            || request
                .snapshot
                .as_ref()
                .is_some_and(|wanted| wanted != &snapshot)
        {
            return Ok(None);
        }
        return Ok(Some(IcebergInput {
            table,
            snapshot,
            provenance: IcebergInputProvenance::GeneratedWrite(proof),
            policy,
            valid_through,
        }));
    }
    if insert && table.head_revision>=2 && table.generated.is_none()
        && selected.source(meta_protocol::managed::iceberg::OrdinaryFirstHistory::table_key(selected.generation,&table).map_err(err)?)?.is_some() {
        let Some(p)=selected.ordinary_positive_parent(&table,&owned,&request.principal,request.authorization_revision)? else {return Ok(None)};
        if p.head.identity.require_catalog_projection(ManagedFormat::Iceberg,&catalog).is_err(){return Ok(None);}
        let snapshot=IcebergSnapshot{head_revision:p.head.head_revision,snapshot_id:p.policy.snapshot_id,head_sha256:p.head.commitment().map_err(err)?};
        if request.snapshot.as_ref().is_some_and(|wanted|wanted!=&snapshot){return Ok(None);}
        let provenance=p.provenance();
        return Ok(Some(IcebergInput{table,snapshot,provenance,policy:p.policy,valid_through}));
    }
    let Some(policy) = selected.table_read_policy(
        &table,
        &owned,
        &request.principal,
        request.authorization_revision,
    )?
    else {
        return Ok(None);
    };
    if selected.exhausted
        || policy.columns.is_empty()
        || matches!(request.purpose, IcebergReadPurpose::Quality { .. })
            && (table.column_tags.requires_mask()
                || policy.row_filter.is_some()
                || policy
                    .columns
                    .iter()
                    .any(|c| !c.readable || c.mask.is_some()))
    {
        return Ok(None);
    }
    // Only a positive SELECT resolves the same baseline data snapshot after a proven official SDK reference-only pointer CAS.
    // Mutation purposes always see the true current physical catalog pointer.
    let (table,policy) = if matches!(request.purpose,IcebergReadPurpose::Select) {
        crate::source::iceberg::index_reference::data_source(selected,&table,&policy)?.unwrap_or((table,policy))
    } else {(table,policy)};
    // An exact fully readable table is narrower than a metadata-only lookup,
    // a policy-filtered/masked request, a parent write, or a quality child.
    let private_exact = matches!(request.purpose,IcebergReadPurpose::Select)
        && request.table_uuid==Some(table.table_uuid)
        && request.snapshot.as_ref().is_some_and(|s|s.snapshot_id>0)
        && policy.row_filter.is_none() && !table.column_tags.requires_mask()
        && policy.columns.iter().all(|c|c.readable && c.mask.is_none());
    let Some((snapshot, provenance)) = resolve_snapshot(selected, &table, &policy, &catalog,private_exact)?
    else {
        return Ok(None);
    };
    if selected.exhausted
        || request
            .snapshot
            .as_ref()
            .is_some_and(|expected| expected != &snapshot)
    {
        return Ok(None);
    }
    Ok(Some(IcebergInput {
        table,
        snapshot,
        provenance,
        policy,
        valid_through,
    }))
}

fn resolve_snapshot(
    selected: &mut Selected<'_, '_>,
    table: &ManagedIcebergTable,
    policy: &IcebergReadPolicy,
    catalog: &CatalogDescriptor,
    private_exact:bool,
) -> io::Result<Option<(IcebergSnapshot, IcebergInputProvenance)>> {
    let key = published::source_head_identity_key(
        selected.generation,
        &table.table_identity(),
        &table.catalog_incarnation,
    )
    .map_err(err)?;
    // Only the physical absence of a native authority permits signed metadata.
    // An unaccepted, stale or unrelated native head must not silently downgrade.
    let head = match selected.source(key)? {
        None if !selected.exhausted => {
            let snapshot = IcebergSnapshot::signed_metadata(table, policy).map_err(err)?;
            return Ok(Some((snapshot, IcebergInputProvenance::SignedMetadata)));
        }
        Some(SourceCell::IcebergHead(head)) => head,
        _ => return Ok(None),
    };
    // Signed SDK entries cannot substitute for or attach to a native proof.
    if !policy.members.is_empty() {
        return Ok(None);
    }
    let Some(accepted) = &head.accepted else {
        return Ok(None);
    };
    let snapshot = IcebergSnapshot {
        head_revision: head.head_revision,
        snapshot_id: accepted.snapshot_id,
        head_sha256: head.commitment().map_err(err)?,
    };
    let format = ManagedFormat::Iceberg;
    if head.metadata != policy.metadata
        || accepted.snapshot_id != policy.snapshot_id
        || snapshot.require_head(table, &head).is_err()
        || head
            .identity
            .require_catalog_projection(format, catalog)
            .is_err()
    {
        return Ok(None);
    }
    for index in NativeNameIndex::for_head(&head.identity, format).map_err(err)? {
        let key = published::native_name_index_key(selected.generation, &index).map_err(err)?;
        if selected.source(key)? != Some(SourceCell::NativeNameIndex(index)) {
            return Ok(None);
        }
    }
    Ok(Some((snapshot,IcebergInputProvenance::selected_native(&head,private_exact).map_err(err)?)))
}

fn rule_matches(
    selected: &mut Selected<'_, '_>,
    request: &IcebergInputRequest,
    table: &ManagedIcebergTable,
    now: InstantValue,
) -> io::Result<bool> {
    let IcebergReadPurpose::Quality {
        rule_id,
        rule_revision,
        ..
    } = &request.purpose
    else {
        return Ok(true);
    };
    let target = QualityTarget {
        tenant: table.tenant.clone(),
        catalog: table.catalog.clone(),
        catalog_incarnation: table.catalog_incarnation.clone(),
        schema: table.namespace.clone(),
        table: table.table.clone(),
        table_uuid: table.table_uuid,
    };
    if selected.quality_revision(&target)? != *rule_revision {
        return Ok(false);
    }
    let Some(rule) = selected.quality_rule(*rule_id)? else {
        return Ok(false);
    };
    let IcebergIdentity::Retained { root_sha256, .. } = table.retained().map_err(err)? else {
        return Err(err("quality table missing retained root"));
    };
    Ok(rule.owner.matches(&target)
        && rule.principal == request.principal
        && rule.created_at <= now
        && rule.owner.root_sha256 == root_sha256
        && rule.owner.catalog_revision <= request.catalog_revision)
}
