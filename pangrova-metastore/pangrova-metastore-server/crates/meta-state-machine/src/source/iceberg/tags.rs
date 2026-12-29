//! A tag is a property of the current UUID/field, independent of the external metadata head.
use super::*;
use meta_protocol::managed::iceberg::ColumnTagChange;

pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &ManagedIcebergCatalogIntent,
    revision: u64,
    change: &ColumnTagChange,
) -> io::Result<PlanDecision> {
    let ManagedIcebergCatalogAction::ColumnTag {
        namespace,
        table,
        table_uuid,
        expected_head_revision,
        expected_metadata_location,
        ..
    } = &intent.action
    else {
        return Err(err("missing column tag action"));
    };
    let g = selected.generation;
    let ns = namespace_key(
        g,
        &intent.tenant,
        &intent.catalog,
        &intent.catalog_incarnation,
        namespace,
    )
    .map_err(err)?;
    let Some(parent) = decode_namespace(selected, ns, intent.catalog_revision)? else {
        return Ok(PlanDecision::Conflict);
    };
    let key = table_key(
        g,
        &intent.tenant,
        &intent.catalog,
        &intent.catalog_incarnation,
        namespace,
        table,
    )
    .map_err(err)?;
    let Some((_, current)) = decode_table(selected, key, intent.catalog_revision)? else {
        return Ok(PlanDecision::Conflict);
    };
    if current.table_uuid != *table_uuid
        || current.head_revision != *expected_head_revision
        || current.metadata_location != *expected_metadata_location
    {
        return Ok(PlanDecision::Conflict);
    }
    let Some(owned) = load_acl(selected, &intent.tenant, &intent.principal)? else {
        return Ok(PlanDecision::Conflict);
    };
    let Some(policy) = selected.table_read_policy(
        &current,
        &owned,
        &intent.principal,
        change.authorization_revision,
    )?
    else {
        return Ok(PlanDecision::Conflict);
    };
    if !policy.columns.iter().any(|field| {
        field.readable && field.field_id == change.field_id && field.name == change.column
    }) {
        return Ok(PlanDecision::Conflict);
    }
    let Some(column_tags) = current.column_tags.changed(change) else {
        return Ok(PlanDecision::Conflict);
    };
    let next = ManagedIcebergTable {
        column_tags,
        ..current.clone()
    };
    let Some(changes) = selected.plan_row(Some(&current), Some(&next), revision)? else {
        return Ok(PlanDecision::Conflict);
    };
    Ok(PlanDecision::Applied {
        changes,
        outcome: ManagedIcebergCatalogOutcome {
            action: intent.action.tag(),
            catalog: intent.catalog.clone(),
            namespace: namespace.clone(),
            table: table.clone(),
            table_uuid: *table_uuid,
            namespace_revision: parent.revision,
            head_revision: current.head_revision,
            metadata_location: current.metadata_location,
        },
    })
}
