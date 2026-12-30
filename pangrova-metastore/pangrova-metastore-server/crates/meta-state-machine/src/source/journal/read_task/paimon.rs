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
) -> io::Result<bool> {
    if target.output_sha256 == [0; 32] || target.authorization_sha256 == [0; 32] {
        return Ok(false);
    }
    let Some(row) = declaration::append_parent(
        selected,
        &approval.tenant,
        &approval.principal,
        &target.catalog,
        &target.incarnation,
        target.catalog_revision,
        &target.schema,
        &target.table,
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

/// Reconstruct the exact physical member selected by the Worker. A newer
/// publication, changed policy, or foreign slot invalidates this approval.
pub(super) fn read_allowed(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    target: &meta_protocol::source::paimon::PaimonReadTarget,
) -> io::Result<bool> {
    use meta_protocol::{
        managed::iceberg::PaimonSchemaPurpose,
        source::{paimon::publication as model, publication::SourceCell},
    };
    let Some(row) = declaration::current_parent(
        selected,
        &approval.tenant,
        &approval.principal,
        &target.catalog,
        &target.incarnation,
        target.catalog_revision,
        &target.schema,
        &target.table,
        PaimonSchemaPurpose::Read,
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
        || target.ordinal >= head.member_count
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
    let Some(id) = version.commit.slots.get(target.ordinal as usize) else {
        return Ok(false);
    };
    let key = model::slot_key(g, id).map_err(err)?;
    let Some((at, member)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(false);
    };
    let Some(object) = model::object(&member, &target.uuid) else {
        return Ok(false);
    };
    let mut bytes = Vec::from(object.scope_sha256);
    for text in [&object.object_key, &object.version_id] {
        bytes.extend((text.len() as u32).to_be_bytes());
        bytes.extend(text.as_bytes());
    }
    bytes.extend(object.size_bytes.to_be_bytes());
    Ok(!selected.exhausted
        && at < applied
        && meta_common::digest::sha256(&bytes) == target.member_sha256)
}
