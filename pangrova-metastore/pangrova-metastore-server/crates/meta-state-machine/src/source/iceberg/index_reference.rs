// SPDX-License-Identifier: Apache-2.0
//! An official SDK tag changes the native metadata file, never the SQL rows, ACL or the table's identity.
use super::*;
use meta_protocol::{
    managed::iceberg::{IcebergSnapshot, ManagedTableTarget},
    source::{
        acl::IcebergReadPolicy,
        indexing::{
            build::{Action, Intent},
            pin,
            reference::{
                self, Transfer,
                pointer::{Anchor, Commit},
            },
        },
    },
};
type SelectedAnchor = Option<(Box<Anchor>, Box<Transfer>)>;

fn row_at(s: &mut Selected<'_, '_>, table: &ManagedIcebergTable) -> io::Result<SelectedAnchor> {
    if table.head_revision < 2 {
        return Ok(None);
    }
    let g = s.generation;
    let k = reference::pointer::key(g, &table.tenant, &table.table_uuid, table.head_revision)
        .map_err(err)?;
    let Some((cut, c)) = s.table_cell::<SourceCell>(k)? else {
        return Ok(None);
    };
    let SourceCell::IndexReferenceAnchor(a) = c else {
        return Err(err("wrong index metadata reference locator"));
    };
    if a.committed_at != cut || a.physical() != *table {
        return Err(err(
            "locator does not match the current native catalog pointer",
        ));
    }
    let k = reference::key(g, &a.commit.id, &a.commit.owner, a.commit.attach).map_err(err)?;
    let Some((published, SourceCell::IndexReference(v))) = s.table_cell::<SourceCell>(k)? else {
        return Err(err("missing original index reference transfer"));
    };
    if published != cut
        || v.published != Some(table.head_revision)
        || !a.commit.matches(&v).map_err(err)?
    {
        return Err(err("changed SDK index reference publication"));
    }
    Ok(Some((a, v)))
}

/// Some(None) deliberately prevents falling back to an unrelated projection for a known reference head.
pub(in crate::source) fn projection(
    s: &mut Selected<'_, '_>,
    table: &ManagedIcebergTable,
    grant: &IcebergReadPolicy,
) -> io::Result<Option<Option<Box<IcebergReadPolicy>>>> {
    let Some((a, v)) = row_at(s, table)? else {
        return Ok(None);
    };
    Ok(Some(
        a.project(table, grant, &v).map_err(err)?.map(Box::new),
    ))
}

/// Reconfirm current ACL and exact projected table first. A selected read uses the retained original data
/// bytes: unlike the mutable SDK catalog pointer, that snapshot's member hashes and ACTIVE index epoch do not change.
pub(in crate::source) fn data_source(
    s: &mut Selected<'_, '_>,
    table: &ManagedIcebergTable,
    policy: &IcebergReadPolicy,
) -> io::Result<Option<(ManagedIcebergTable, IcebergReadPolicy)>> {
    let Some((a, v)) = row_at(s, table)? else {
        return Ok(None);
    };
    let Some(AclCell::IcebergRead(raw)) = s.acl(AclIdentity::IcebergRead(
        table.tenant.clone(),
        table.table_uuid,
        policy.principal.clone(),
    ))?
    else {
        return Err(err("original Iceberg read policy disappeared"));
    };
    if a.project(table, &raw, &v).map_err(err)?.as_ref() != Some(policy) {
        return Err(err("changed physical Iceberg reference projection"));
    }
    Ok(Some((*a.baseline, *raw)))
}

pub(super) fn plan(
    s: &mut Selected<'_, '_>,
    ctx: &first::Context<'_>,
    i: &ManagedIcebergCatalogIntent,
    namespace: &str,
    table: &str,
    c: &Commit,
) -> io::Result<PlanDecision> {
    let g = s.generation;
    let applied = ctx.applied.index;
    let now = ctx.command.observed_at;
    let conflict = || Ok(PlanDecision::Conflict);
    if i.coordinator_certificate_sha256 != c.owner.certificate || !c.attach {
        return conflict();
    }
    let key = reference::key(g, &c.id, &c.owner, c.attach).map_err(err)?;
    let Some((verified, SourceCell::IndexReference(mut transfer))) =
        s.table_cell::<SourceCell>(key.clone())?
    else {
        return conflict();
    };
    let Some((build_cut, SourceCell::IndexBuild(build))) =
        s.table_cell::<SourceCell>(c.id.key(g).map_err(err)?)?
    else {
        return conflict();
    };
    let Some(installed)=crate::source::apply::native_origin::current_for_reference(s,&ctx.command.route,now,ctx.crypto,
        &build.target,&build.principal,transfer.draft.authorization_revision,transfer.draft.catalog_revision)? else{return conflict();};
    if verified != c.verified
        || !c.matches(&transfer).map_err(err)?
        || transfer.published.is_some()
        || transfer
            .verification
            .as_ref()
            .is_none_or(|(cut, w)| *cut != verified || !w.selected(&installed))
    {
        return conflict();
    }
    let owner = &c.owner;
    let d = &transfer.draft;
    let target = ManagedTableTarget {
        tenant: i.tenant.clone(),
        catalog: i.catalog.clone(),
        catalog_incarnation: i.catalog_incarnation.clone(),
        schema: namespace.into(),
        table: table.into(),
        table_uuid: c.table,
    };
    if build_cut != d.claim_revision
        || build.id != c.id
        || build.target != target
        || build.principal != i.principal
        || d.catalog_revision != i.catalog_revision
        || build
            .claim
            .as_ref()
            .is_none_or(|claim| claim.owner != *owner)
    {
        return conflict();
    }
    let p = Intent {
        id: c.id.clone(),
        owner: owner.clone(),
        action: Action::Heartbeat,
        nonce: d.operation,
    };
    if crate::source::apply::index_build::authorize(s, &p, &ctx.command.route, now)?.is_none() {
        return conflict();
    }
    let Some((pin_cut, SourceCell::IndexPin(hold))) =
        s.table_cell::<SourceCell>(pin::key(g, &c.id, owner).map_err(err)?)?
    else {
        return conflict();
    };
    if pin_cut != d.pin_revision
        || hold.id != c.id
        || hold.owner != *owner
        || hold.phase != pin::Phase::Held
        || hold.coverage.as_ref().is_none_or(|p| p.through <= now)
    {
        return conflict();
    }
    let Some(existing) = identity::resolve(
        s,
        &i.tenant,
        &i.catalog,
        &i.catalog_incarnation,
        i.catalog_revision,
        namespace,
        table,
        Some(c.table),
    )?
    else {
        return conflict();
    };
    if existing.catalog_revision != i.catalog_revision
        || existing.location != d.root
        || existing.head_revision != c.before
        || existing.metadata_location != c.previous_uri
        || existing.generated.is_some()
        || existing.ordinary.is_some()
        || existing.column_tags.requires_mask()
    {
        return conflict();
    }
    let Some(ns) = decode_namespace(
        s,
        namespace_key(g, &i.tenant, &i.catalog, &i.catalog_incarnation, namespace).map_err(err)?,
        i.catalog_revision,
    )?
    else {
        return conflict();
    };
    let Some(acl) = load_acl(s, &i.tenant, &i.principal)? else {
        return conflict();
    };
    let Some(prior) =
        s.table_read_policy(&existing, &acl, &i.principal, d.authorization_revision)?
    else {
        return conflict();
    };
    if prior.metadata != d.previous
        || prior.metadata_location != d.previous_uri
        || prior.members.is_empty()
        || prior.snapshot_id != d.snapshot
        || prior.row_filter.is_some()
        || prior
            .columns
            .iter()
            .any(|v| !v.readable || v.mask.is_some())
    {
        return conflict();
    }
    let (baseline, policy) =
        data_source(s, &existing, &prior)?.unwrap_or_else(|| (existing.clone(), prior.clone()));
    let original = IcebergSnapshot::signed_metadata(&baseline, &policy).map_err(err)?;
    if original != build.definition.snapshot
        || hold.coverage.as_ref().map(|v| v.roster) != Some(policy.roster_sha256().map_err(err)?)
        || hold.source.authorization_revision != d.authorization_revision
        || hold.source.catalog_revision != d.catalog_revision
    {
        return conflict();
    }
    let a = Anchor {
        commit: c.clone(),
        committed_at: applied,
        baseline: Box::new(baseline),
        snapshot: original.snapshot_id,
        data_head: original.head_sha256,
        metadata: policy.metadata.clone(),
        signed_roster: policy.roster_sha256().map_err(err)?,
    };
    a.validate().map_err(err)?;
    let fresh = a.physical();
    let before_next = table_key(
        g,
        &i.tenant,
        &i.catalog,
        &i.catalog_incarnation,
        namespace,
        table,
    )
    .map_err(err)?;
    if s.source(before_next)? != Some(SourceCell::ManagedIcebergTable(Box::new(existing.clone())))
        || s.get(a.key(g).map_err(err)?)?.is_some()
    {
        return conflict();
    }
    let Some(mut changes) = s.plan_row(Some(&existing), Some(&fresh), applied)? else {
        return conflict();
    };
    transfer.published = Some(fresh.head_revision);
    if a.project(&fresh, &policy, &transfer)
        .map_err(err)?
        .is_none()
        || s.exhausted
    {
        return conflict();
    }
    changes.push(Change::Put(
        key,
        SourceCell::IndexReference(transfer)
            .encode(applied)
            .map_err(err)?,
    ));
    changes.push(Change::Put(
        a.key(g).map_err(err)?,
        SourceCell::IndexReferenceAnchor(Box::new(a))
            .encode(applied)
            .map_err(err)?,
    ));
    Ok(PlanDecision::Applied {
        changes,
        outcome: ManagedIcebergCatalogOutcome {
            action: 5,
            catalog: i.catalog.clone(),
            namespace: namespace.into(),
            table: table.into(),
            table_uuid: c.table,
            namespace_revision: ns.revision,
            head_revision: fresh.head_revision,
            metadata_location: fresh.metadata_location,
        },
    })
}

/// Read the actual SDK catalog predecessor (including older official tag updates) without consulting storage LIST/HEAD.
pub(in crate::source) fn physical_base(
    s: &mut Selected<'_, '_>,
    target: &ManagedTableTarget,
    principal: &str,
    acl: u64,
    catalog: u64,
) -> io::Result<Option<(ManagedIcebergTable, IcebergReadPolicy)>> {
    let Some(t) = identity::resolve(
        s,
        &target.tenant,
        &target.catalog,
        &target.catalog_incarnation,
        catalog,
        &target.schema,
        &target.table,
        Some(target.table_uuid),
    )?
    else {
        return Ok(None);
    };
    if t.catalog_revision != catalog
        || t.format_version != 2
        || t.ordinary.is_some()
        || t.generated.is_some()
        || t.column_tags.requires_mask()
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(s, &target.tenant, principal)? else {
        return Ok(None);
    };
    let Some(p) = s.table_read_policy(&t, &owned, principal, acl)? else {
        return Ok(None);
    };
    if p.authorization_revision != acl
        || p.members.is_empty()
        || p.row_filter.is_some()
        || p.columns.is_empty()
        || p.columns.iter().any(|c| !c.readable || c.mask.is_some())
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some((t, p)))
}
