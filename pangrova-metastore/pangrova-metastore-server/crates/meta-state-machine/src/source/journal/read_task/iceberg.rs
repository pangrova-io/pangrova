// SPDX-License-Identifier: Apache-2.0
//! Read the signed roster and ACL at the same apply cut as the journal,
//! execution owner, Worker, window and participant. No cached authority.
use super::*;
use meta_protocol::managed::iceberg::IcebergTaskSelection;

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    input: &IcebergTaskSelection,
    parent: &published::DdlExecutionOwner,
    task_anchor: &AnchorState,
    now: InstantValue,
    expires_at: InstantValue,
) -> io::Result<bool> {
    let Some(mut request) = input.request(&approval.tenant, &approval.principal) else {
        return Ok(false);
    };
    if let Some(q) = &approval.quality {
        use meta_protocol::managed::iceberg::IcebergReadPurpose;
        use sha2::{Digest, Sha256};
        request.purpose = IcebergReadPurpose::Quality {
            parent: parent.clone(),
            acceptance_sha256: approval.acceptance_sha256,
            child_execution_id: task_anchor.anchor.execution_id.clone(),
            child_token: task_anchor.anchor.fencing_token,
            rule_id: q.rule_id,
            rule_revision: q.rule_revision,
        };
        if request.validate().is_err() {
            return Ok(false);
        }
        let Some(rule) = selected.quality_rule(q.rule_id)? else {
            return Ok(false);
        };
        if <[u8; 32]>::from(Sha256::digest(rule.definition.expression.as_bytes()))
            != q.expression_sha256
        {
            return Ok(false);
        }
    }
    let actual = crate::source::read::select_iceberg_input(selected, &request, now, expires_at)?;
    Ok(!selected.exhausted && actual.as_ref().is_some_and(|v| input.admits(v)))
}
