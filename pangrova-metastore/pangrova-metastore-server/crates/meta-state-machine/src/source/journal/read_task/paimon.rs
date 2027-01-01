// SPDX-License-Identifier: Apache-2.0
//! Reopen only the exact selected snapshot or unpublished declaration under its original authorization revision,
//! in the same view as the accepted SQL, Worker, participant and external-write window.
use super::*;
use crate::source::table::declaration;
use meta_protocol::source::paimon::PaimonAppendTarget;

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    target: &PaimonAppendTarget,
    owner: &published::DdlExecutionOwner,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<bool> {
    if target.output_sha256 == [0; 32] || target.authorization_sha256 == [0; 32] {
        return Ok(false);
    }
    use declaration::private_writer;
    let Some(row) = private_writer::parent(
        selected,
        &approval.tenant,
        &approval.principal,
        &target.catalog,
        &target.incarnation,
        target.catalog_revision,
        &target.schema,
        &target.table, &owner.execution_id, private_writer::Issuer::Accepted(owner, approval.acceptance_sha256), route, now,
    )?
    else {
        return Ok(false);
    };
    Ok(!selected.exhausted
        && target.authorization_revision == row.authorization_revision
        && target.uuid == row.declaration.uuid
        && target.declaration_sha256 == row.declaration_sha256
        && target.reference_revision == row.current_reference()
        && target.parent_snapshot == row.parent_snapshot()
        && target.schema_id == row.schema_id
        && target.schema_sha256 == row.schema_sha256)
}

/// No implicit INSERT and no private issuer. The original live foreground reader and original
/// current table must agree in the same read cut as this actor's actual SELECT/ALTER/DELETE rights.
pub(super) fn matched_delete(
    selected:&mut Selected<'_,'_>,approval:&ReadTaskApproval,target:&PaimonAppendTarget,
    owner:&published::DdlExecutionOwner,task:&WorkerExecutionProofIntent,route:&MetaScopeRoute,
    now:InstantValue,provider:&rustls::crypto::CryptoProvider
)->io::Result<bool>{
    let Some(input)=target.mutation_read.as_deref() else {return Ok(false);};
    if target.cohort.is_some() || target.parent_snapshot==0 || target.output_sha256==[0;32] || target.authorization_sha256==[0;32]
        || input.logical_groups.is_none() || input.quality.is_some() || input.snapshot!=target.parent_snapshot
        || input.catalog!=target.catalog || input.incarnation!=target.incarnation || input.catalog_revision!=target.catalog_revision
        || input.schema!=target.schema || input.table!=target.table || input.uuid!=target.uuid
        || input.authorization_revision!=target.authorization_revision {return Ok(false);}
    let Some(acl)=crate::source::load_acl(selected,&approval.tenant,&approval.principal)? else {return Ok(false);};
    let refs=acl.refs();
    let Ok(privileges)=acl.view(&refs).scope_privileges(&approval.principal,&approval.tenant) else {return Ok(false);};
    if meta_protocol::source::paimon::mutation::required_privileges(target.merge_actions).any(|p|privileges.require(&target.catalog,Some(&target.schema),None,p).is_err()) {return Ok(false);}
    let Some(row)=declaration::current_parent(selected,&approval.tenant,&approval.principal,&target.catalog,
        &target.incarnation,target.catalog_revision,&target.schema,&target.table,
        meta_protocol::managed::iceberg::PaimonSchemaPurpose::Describe)? else {return Ok(false);};
    if target.authorization_revision!=row.authorization_revision || target.uuid!=row.declaration.uuid
        || target.declaration_sha256!=row.declaration_sha256 || target.reference_revision!=row.current_reference()
        || target.parent_snapshot!=row.parent_snapshot() || target.schema_id!=row.schema_id || target.schema_sha256!=row.schema_sha256
        || !row.publication.as_ref().is_some_and(|h|h.applied==input.head_revision && h.request_sha256==input.request_sha256) {return Ok(false);}
    read_allowed(selected,approval,input,owner,task,route,now,provider)
}

/// Reconstruct the exact physical member selected by the Worker. A newer
/// publication, changed policy, or foreign slot invalidates this approval.
pub(super) fn read_allowed(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    target: &meta_protocol::source::paimon::PaimonReadTarget,
    owner: &meta_protocol::source::publication::DdlExecutionOwner,
    task: &WorkerExecutionProofIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    use meta_protocol::{
        managed::iceberg::PaimonSchemaPurpose,
        source::{paimon::publication as model, publication::SourceCell},
    };
    // The source task envelope already signs the exact ordinal, snapshot and member. Its original
    // accepted execution must also own this exact claimed version, not merely the table's current head.
    use meta_protocol::source::{acl::TableIdentity, paimon::reader};
    let table = TableIdentity { tenant: approval.tenant.clone(), catalog: target.catalog.clone(),
        schema: target.schema.clone(), table: target.table.clone() };
    let pin = if let Some(quality)=&target.quality {
        let i=&quality.intent;
        if i.original.owner!=*owner || i.original.acceptance!=approval.acceptance_sha256
            || i.child_execution!=task.execution || i.child_token!=task.fencing_token {
            return Ok(false);
        }
        let Some(pin)=crate::source::apply::paimon_quality_reader::current_for_worker(selected,quality,route,now,provider)? else {
            return Ok(false);
        };
        pin.source
    } else {
        let key = reader::owner_key(selected.generation, &owner.execution_id, &table, target.snapshot).map_err(err)?;
        let Some(SourceCell::PaimonReader(raw)) = selected.source(key)? else { return Ok(false); };
        let reader::Cell::Owner(pin) = *raw else { return Err(err("wrong Paimon reader primary kind")); };
        if crate::source::apply::paimon_reader::current(selected, &pin.intent)?.is_none() {return Ok(false);}
        pin
    };
    if pin.intent.owner != *owner || pin.intent.acceptance != approval.acceptance_sha256
        || pin.intent.actor.principal != approval.principal || pin.intent.actor.tenant != approval.tenant
        || pin.intent.table != table || pin.intent.uuid != target.uuid || pin.intent.incarnation != target.incarnation
        || pin.intent.authorization_revision != target.authorization_revision || pin.intent.catalog_revision != target.catalog_revision
        || pin.intent.snapshot != target.snapshot || pin.head_revision != target.head_revision || pin.request_sha256 != target.request_sha256 {
        return Ok(false);
    }
    let Some(row) = declaration::current_parent(
        selected,
        &approval.tenant,
        &approval.principal,
        &target.catalog,
        &target.incarnation,
        target.catalog_revision,
        &target.schema,
        &target.table,
        PaimonSchemaPurpose::Dataset(target.snapshot),
    )? else {
        return Ok(false);
    };
    let Some(head) = row.publication else {
        return Ok(false);
    };
    if !row.raw_read
        || target.uuid != row.declaration.uuid
        || target.authorization_revision != row.authorization_revision
        || target.snapshot != head.snapshot
        || target.head_revision != head.applied
        || target.request_sha256 != head.request_sha256
        || target.members.is_empty() || target.members.len() > 16
        || target.members.iter().any(|(ordinal,_)| *ordinal >= head.member_count)
    {
        return Ok(false);
    }
    let g = selected.generation;
    let key = model::version_key(g, &target.uuid, target.snapshot).map_err(err)?;
    let Some((applied, cell)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(false);
    };
    let version = model::version(&cell).map_err(err)?;
    if applied != head.applied || version.pointer.reference != head.reference {
        return Ok(false);
    }
    let mut seen = std::collections::BTreeSet::new();
    for (ordinal, original) in &target.members {
        if !seen.insert(*ordinal) { return Ok(false); }
        let Some(id) = version.commit.slots.get(*ordinal as usize) else {
            return Ok(false);
        };
        let key = model::slot_key(g, id).map_err(err)?;
        let Some((at, member)) = selected.table_cell::<SourceCell>(key)? else {
            return Ok(false);
        };
        let Some(object) = model::object(&member, &target.uuid) else {
            return Ok(false);
        };
        if let Some(writer)=approval.paimon.as_ref().filter(|w|w.mutation_read.is_some()) {
            let provider=if writer.mutation_oss{meta_protocol::object::ObjectProvider::Oss}else{meta_protocol::object::ObjectProvider::S3};
            if object.provider!=provider{return Ok(false);}
        }
        let mut bytes = Vec::from(object.scope_sha256);
        for text in [&object.object_key, &object.version_id] {
            bytes.extend((text.len() as u32).to_be_bytes());
            bytes.extend(text.as_bytes());
        }
        bytes.extend(object.size_bytes.to_be_bytes());
        if at >= applied || meta_common::digest::sha256(&bytes) != *original { return Ok(false); }
    }
    Ok(!selected.exhausted)
}
