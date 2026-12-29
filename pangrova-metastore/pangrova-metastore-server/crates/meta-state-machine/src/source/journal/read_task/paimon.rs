// SPDX-License-Identifier: Apache-2.0
//! Reopen only the exact unpublished target under its original authorization revision,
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
        && target.reference_revision == row.reference_revision
        && target.schema_id == row.schema_id
        && target.schema_sha256 == row.schema_sha256)
}
