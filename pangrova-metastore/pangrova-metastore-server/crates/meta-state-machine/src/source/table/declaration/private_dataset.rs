// SPDX-License-Identifier: Apache-2.0
//! V231 private singleton Dataset access. A current name, actor-supplied owner string, or public
//! SELECT alone is never sufficient. No table handle or raw Worker read may use this cut.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        catalog::{catalog_revision_key, DeploymentUse},
        training::{Cell, Selection},
    },
};

pub(in crate::source) fn authorized(
    selected: &mut Selected<'_, '_>,
    catalog: &CatalogDescriptor,
    tenant: &str,
    privileges: &ScopePrivileges<'_>,
    namespace: &str,
    table: &str,
    subject: &meta_protocol::source::acl::DirectRoleAssignments,
    purpose: PaimonSchemaPurpose,
    owner: &str,
    now: InstantValue,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    if catalog.deployment_use != DeploymentUse::PrivateRetainedMetadata
        || catalog.provider != "paimon" || !dataset_owner(owner)
    { return Ok(None); }
    let (snapshot, page) = match purpose {
        PaimonSchemaPurpose::Dataset(snapshot) if snapshot > 0 => (snapshot, false),
        PaimonSchemaPurpose::Publication { retained: Some(snapshot), .. } if snapshot > 0 => (snapshot, true),
        _ => return Ok(None),
    };
    let generation = selected.generation;
    let reverse = Selection::PaimonOwner(owner.to_owned()).key(generation).map_err(err)?;
    let Some((at, SourceCell::TrainingDataset(reverse))) = selected.table_cell::<SourceCell>(reverse)? else {
        return Ok(None);
    };
    let Cell::PaimonOwner(key, original_owner) = reverse.as_ref() else { return Err(err("invalid private Dataset owner")); };
    if key.tenant != tenant || original_owner != owner { return Ok(None); }
    let Some((version, SourceCell::TrainingDataset(row))) = selected.table_cell::<SourceCell>(key.key(generation).map_err(err)?)? else {
        return Ok(None);
    };
    let Cell::Version(row) = *row else { return Err(err("invalid private Dataset primary")); };
    if at != version || &row.id != key || !row.revision_indexes().contains(&reverse)
        || row.principal != subject.principal || row.expires <= now || row.control.stage > 1
        || privileges.require(&key.catalog, Some(&key.schema), Some(&key.dataset), "ALTER").is_err()
        || privileges.require(&catalog.name, Some(namespace), Some(table), "SELECT").is_err()
    { return Ok(None); }
    // Explicit singleton V231 only. A mixed private vector requires its own whole-vector proof.
    let [member] = row.holds.as_slice() else { return Ok(None); };
    let Some(original) = &member.paimon else { return Ok(None); };
    if original.owner != owner || original.snapshot != snapshot
        || member.source != format!("{}.{}.{}", catalog.name, namespace, table)
        || (member.phase != 3 && (member.phase > 2 || page || row.control.stage != 0))
    { return Ok(None); }
    let hist = catalog_revision_key(generation, &catalog.name, &catalog.incarnation, catalog.revision).map_err(err)?;
    let Some(CatalogCell::Revision(historical)) = selected.catalog(hist)? else { return Ok(None); };
    if historical != *catalog || selected.exhausted { return Ok(None); }
    let held = PrivateCut { historical, uuid: original.table };
    let Some(schema) = super::authorized_at(selected, catalog, tenant, privileges, namespace, table,
            subject, purpose, Some(&held))? else { return Ok(None); };
    let enrollment = AclIdentity::PrivatePaimon(schema.declaration.table.clone(), catalog.incarnation.clone());
    let Some(AclCell::PrivatePaimon(slot)) = selected.acl(enrollment)? else { return Ok(None); };
    if !slot.datasets.iter().any(|grant|grant.key==*key && grant.owner==owner && grant.snapshot==snapshot)
        || slot.catalog_revision != catalog.revision || slot.incarnation != catalog.incarnation
        || slot.principal != schema.declaration.owner || slot.schema_fingerprint != schema.declaration.fingerprint
        || !slot.claimed.is_some_and(|(id, seed, _)| id == schema.declaration.uuid && seed == schema.declaration.schema_sha256)
    { return Ok(None); }
    if !schema.raw_read || selected.exhausted || !schema.publication.as_ref().is_some_and(|p| {
        p.snapshot == original.snapshot && p.reference.0 == original.reference && p.fingerprint == original.fingerprint
    }) { return Ok(None); }
    Ok(Some(schema))
}

pub(in crate::source) fn dataset_owner(value: &str) -> bool {
    value.strip_prefix("training-dataset:").and_then(|s| s.strip_suffix(":generation:0:attempt:dataset-v1"))
        .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
}
