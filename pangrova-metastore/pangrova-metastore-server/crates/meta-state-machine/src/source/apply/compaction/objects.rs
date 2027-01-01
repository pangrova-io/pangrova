// SPDX-License-Identifier: Apache-2.0
//! Slot transition, exact input, authorization and lease are one decision.
use super::*;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::IcebergInputProvenance,
    source::compaction::objects::{Ledger, Phase},
};
pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    row: &Ledger,
    now: InstantValue,
    expires: InstantValue,
) -> Result<meta_protocol::managed::iceberg::IcebergInput, PlanError> {
    let run = selected
        .open_compaction(&row.id)?
        .ok_or(PlanError::Denied)?;
    let q = &row.iceberg().map_err(|_| PlanError::Denied)?;
    if run.tenant != q.tenant || run.actor != q.principal {
        return Err(PlanError::Denied);
    }
    let input = crate::source::read::select_iceberg_input(selected, q, now, expires, false)?
        .ok_or(PlanError::Denied)?;
    if input.table.column_tags.requires_mask()
        || input.table.location != row.root
        || input.policy.metadata.scope_sha256 != row.scope
        || input.provenance != IcebergInputProvenance::SignedMetadata
        || input.policy.row_filter.is_some()
        || input
            .policy
            .columns
            .iter()
            .any(|c| !c.readable || c.mask.is_some())
    {
        return Err(PlanError::Denied);
    }
    let acl = load_acl(selected, &q.tenant, &q.principal)?.ok_or(PlanError::Denied)?;
    let refs = acl.refs();
    let view = acl.view(&refs);
    let privileges = view
        .scope_privileges(&q.principal, &q.tenant)
        .map_err(|_| PlanError::Denied)?;
    if !crate::source::iceberg::covers_tables(&privileges, &q.catalog, Some(&q.schema), "ALTER") {
        return Err(PlanError::Denied);
    }
    if row.group.is_none()
        && !row.slots.is_empty()
        && !super::super::maintenance::terminal_allowed(selected, &run, false, true)?
    {
        return Err(conflict());
    }
    Ok(input)
}
pub(super) fn advance(
    selected: &mut Selected<'_, '_>,
    owner: &DdlExecutionOwner,
    row: &Ledger,
    check: bool,
    page: Option<Cell>,
    revision: u64,
    clock: (InstantValue, InstantValue),
) -> Result<Option<(Change,bool)>, PlanError> {
    let (now, expires) = clock;
    // The run-level seal requires independent verification of the proposal and
    // all dispatches. It must never be reachable as a generic slot update.
    if !check && row.group.is_none() && matches!(row.phase, Phase::Sealed(_)|Phase::LanceSealed(_)) {
        return Err(conflict());
    }
    if row.phase == Phase::Iceberg {
        authorize(selected, row, now, expires)?;
    } else if row.phase.lance(){
        if check {lance::authorize(selected,row,now)?;} else {lance::authorize_output(owner,selected,row,now)?;}
    } else {
        authorize_paimon(selected, row)?;
    }
    let g = selected.generation;
    let mut admitted = now;
    if let Some(group) = &row.group {
        let Some(Cell::Page {
            value,
            owner: issuer,
            ..
        }) = page
        else {
            return Err(conflict());
        };
        let sealed=check && matches!(row.phase,Phase::LanceSealed(_));
        if issuer != *owner
            || value.settled.is_some() && !sealed
            || row.phase.lance() && value.plan!=row.fingerprint
            || value.attempts.get((group.number - row.id.ordinal) as usize) != Some(&group.attempt)
        {
            return Err(conflict());
        }
        if !sealed || value.settled.is_some() {window(
            selected,
            owner,
            &row.id,
            group.number,
            &group.attempt,
            Some(&group.request),
            sealed,
        )?;}
        let key = row.admission().objects_key(g, None).map_err(err)?;
        let Some(Cell::Objects(parent, time)) = selected.compaction_cell(key)? else {
            return Err(conflict());
        };
        if !parent.same_parent(row)
            || !sealed && !parent.slots.is_empty()
            || !sealed && !matches!(parent.phase, Phase::Iceberg | Phase::Admitted | Phase::LanceAdmitted)
        {
            return Err(conflict());
        }
        admitted = time;
    }
    let current = selected.compaction_cell(row.key(g).map_err(err)?)?;
    let previous = match &current {
        Some(Cell::Objects(old, time)) => {
            admitted = *time;
            Some(old.as_ref())
        }
        None => None,
        _ => return Err(conflict()),
    };
    if check {
        // The SDK must inspect the parent before admit or beginStage.
        // Only this side-effect-free check may observe an absent ledger.
        if matches!(row.phase, Phase::Admitted | Phase::LanceAdmitted) && previous.is_none() {
            return Ok(None);
        }
        if previous != Some(row) {
            return Err(conflict());
        }
        return Ok(None);
    }
    if !row.advances(previous) {
        return Err(conflict());
    }
    let entered = previous.is_some_and(|old| row.starts_lance_output(old));
    Ok(Some((put(
        g,
        revision,
        Cell::Objects(Box::new(row.clone()), admitted),
    )?, entered)))
}

/// Both the SDK and the stage owner use the exact original, immutable snapshot.
/// No pin or provider request can grant a table term or substitute for this cut.
pub(super) fn authorize_paimon(
    selected: &mut Selected<'_, '_>,
    row: &Ledger,
) -> Result<meta_protocol::managed::iceberg::ManagedPaimonSchemaRead, PlanError> {
    let run=selected.open_compaction(&row.id)?.ok_or(PlanError::Denied)?;
    authorize_original_paimon(selected,row,&run)
}

pub(super) fn authorize_original_paimon(selected:&mut Selected<'_,'_>,row:&Ledger,run:&meta_protocol::source::maintenance::Run)
    ->Result<meta_protocol::managed::iceberg::ManagedPaimonSchemaRead,PlanError>{
    use meta_protocol::{
        managed::iceberg::PaimonSchemaPurpose,
        source::catalog::{catalog_current_key, CatalogCell},
    };
    let q = &row.input;
    if row.phase == Phase::Iceberg || row.phase.lance() || q.tenant != run.tenant || q.principal != run.actor {
        return Err(PlanError::Denied);
    }
    let key = catalog_current_key(selected.generation, &q.catalog).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {
        return Err(PlanError::Denied);
    };
    if catalog.name != q.catalog
        || catalog.incarnation != q.catalog_incarnation
        || catalog.revision != q.catalog_revision
    {
        return Err(PlanError::Denied);
    }
    let owned = load_acl(selected, &q.tenant, &q.principal)?.ok_or(PlanError::Denied)?;
    let refs = owned.refs();
    let view = owned.view(&refs);
    let privileges = view
        .scope_privileges(&q.principal, &q.tenant)
        .map_err(|_| PlanError::Denied)?;
    privileges
        .require(&q.catalog, Some(&q.schema), None, "ALTER")
        .map_err(|_| PlanError::Denied)?;
    let current = crate::source::table::declaration::authorized(
        selected,
        &catalog,
        &q.tenant,
        &privileges,
        &q.schema,
        &q.table,
        &owned.direct_roles,
        PaimonSchemaPurpose::Describe,
    )?
    .ok_or(PlanError::Denied)?;
    let head = current.publication.as_ref().ok_or_else(conflict)?;
    let hex = meta_common::hex::encode_lower;
    let version = format!(
        "paimon-publication-v1:{}:{}:{}:{}:{}",
        uuid(&head.reference.0),
        hex(&head.fingerprint),
        hex(&head.request_sha256),
        hex(&head.membership),
        head.member_count
    );
    if current.authorization_revision != q.authorization_revision
        || current.declaration.uuid != row.id.table
        || current.declaration.root != row.root
        || current.head_revision() != q.head_revision
        || head.snapshot != q.snapshot_id
        || head.request_sha256 != q.head_sha256
        || version != run.before
        || super::super::paimon_publication::physical(&current.declaration.identity(), row.scope)
            .is_none()
        || row.group.is_none()
            && row.phase != Phase::Admitted
            && !super::super::maintenance::terminal_allowed(selected, &run, false, true)?
    {
        return Err(conflict());
    }
    Ok(current)
}
