// SPDX-License-Identifier: Apache-2.0
//! A no-work receipt is an exact decision, not a fallback when history, a reader or a pin is unknown.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        acl::TableIdentity,
        lance::retention::{Coverage, Origin, Window},
    },
};

#[allow(clippy::too_many_arguments)]
pub(super) fn require_all_protected(
    selected: &mut Selected<'_, '_>,
    coordinator: &str,
    id: &[u8; 16],
    table: &TableIdentity,
    incarnation: &str,
    catalog_revision: u64,
    authorization_revision: u64,
    now: InstantValue,
) -> Result<(), PlanError> {
    let g = selected.generation;
    let Some(Cell::Run(run)) = selected.maintenance_cell(model::run_key(g, id).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    let window = Window::for_run(&run, coordinator).map_err(err)?;
    if run.tenant != table.tenant
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(authorization_revision))
        || !read::semantic::visible_catalog(selected, &table.tenant, &table.catalog)?
    {
        return Err(PlanError::Denied);
    }
    let a = load_acl(selected, &table.tenant, &run.actor)?.ok_or(PlanError::Denied)?;
    let refs = a.refs();
    let acl = a.view(&refs);
    if acl.require_active(&run.actor, &table.tenant).is_err()
        || ["SELECT", "ALTER"].iter().any(|p| {
            acl.require_scope_privilege(
                &run.actor,
                &table.tenant,
                &table.catalog,
                Some(&table.schema),
                Some(&table.table),
                p,
            )
            .is_err()
        })
    {
        return Err(PlanError::Denied);
    }
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &table.catalog).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    let Some(SourceCell::Head(head)) = selected
        .source(published::source_head_identity_key(g, table, incarnation).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    let source = &head.source;
    let table_id = source.table_uuid().map_err(err)?;
    if source.table != *table
        || source.deployment_incarnation != incarnation
        || source.deployment_revision != catalog_revision
        || catalog
            .require_lance_source(table, incarnation, catalog_revision, &source.dataset_uri)
            .is_err()
        || run.detail("retention_catalog") != table.catalog
        || run.detail("retention_catalog_incarnation") != incarnation
        || run.detail("retention_catalog_revision") != catalog_revision.to_string()
        || run.detail("retention_physical") != source.table_id
        || run.detail("retention_location") != source.dataset_uri
        || head.ordinary.is_some()
        || !selected.lance_rules_absent(source)?
        || run.before
            != format!(
                "{}:{}:{}",
                source.table_id, head.version, head.head_revision
            )
    {
        return Err(PlanError::Denied);
    }
    let Some(SourceCell::BlobRetentionCoverage(coverage)) =
        selected.source(Coverage::key_for(g, table_id).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    // Unresolved and aborted candidates must not disappear from this decision. Their own
    // terminal/age/custody protocol is separate, and is never inferred from an accepted head.
    if coverage.table != table_id
        || coverage.allocated != coverage.accepted
        || coverage.accepted != head.version
        || head.version == 0
        || head.accepted.is_none()
    {
        return Err(PlanError::Denied);
    }
    let policy = match selected.maintenance_cell(model::policy_key(g, &run.table).map_err(err)?)? {
        None => None,
        Some(Cell::Policy(p)) => Some(p),
        _ => return Err(PlanError::Denied),
    };
    // One generation; no unbounded Raft scan or false success for a partial range.
    if head.version > 64 {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let mut prior = None;
    for v in 1..=head.version {
        let Some((revision, SourceCell::BlobRetentionOrigin(origin))) =
            selected.table_cell::<SourceCell>(Origin::key_for(g, table_id, v).map_err(err)?)?
        else {
            return Err(PlanError::Denied);
        };
        let Some((live_at,SourceCell::BlobRetentionLive(live)))=selected.table_cell::<SourceCell>(
            meta_protocol::source::lance::retention::Live::key_for(g,table_id,v).map_err(err)?)?
            else{return Err(PlanError::Denied);};
        let Some(SourceCell::Reservation(reservation))=selected.source(
            published::original_reservation_key(g,&origin.fingerprint).map_err(err)?)? else{return Err(PlanError::Denied);};
        if live_at!=revision || !live.matches(&origin,&reservation).map_err(err)? {return Err(PlanError::Denied);}
        if revision != origin.accepted_revision
            || origin.version != v
            || origin.parent_fingerprint != prior
            || !window
                .protects(&run, &head, &origin, policy.as_ref(), now)
                .map_err(err)?
        {
            return Err(PlanError::Denied);
        }
        prior = Some(origin.fingerprint);
    }
    if selected.exhausted || head.accepted.as_ref().map(|r| r.membership_id) != prior {
        return Err(PlanError::Denied);
    }
    Ok(())
}
