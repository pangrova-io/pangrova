// SPDX-License-Identifier: Apache-2.0
//! Read the signed roster and ACL at the same apply cut as the journal,
//! execution owner, Worker, window and participant. No cached authority.
use super::*;
use meta_protocol::managed::iceberg::IcebergTaskSelection;

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    approval: &ReadTaskApproval,
    input: &IcebergTaskSelection,
    now: InstantValue,
    expires_at: InstantValue,
) -> io::Result<bool> {
    let Some(request) = input.request(&approval.tenant, &approval.principal) else {
        return Ok(false);
    };
    let actual = crate::source::read::select_iceberg_input(selected, &request, now, expires_at)?;
    Ok(!selected.exhausted && actual.as_ref().is_some_and(|v| input.admits(v)))
}
