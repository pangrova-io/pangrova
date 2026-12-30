// SPDX-License-Identifier: Apache-2.0
//! Co-located stable logical edges. There is exactly one original declaration,
//! and an original direct/adjacent index is never a second business authority.
use super::*;
use meta_protocol::source::materialization::{
    DependencyLink, Identity, LogicalDependency, MaterializationCell as Cell,
};

fn key(
    g: u64,
    tenant: &str,
    first: [u8; 16],
    second: [u8; 16],
    reverse: bool,
) -> io::Result<Vec<u8>> {
    let mut key = DependencyLink::prefix(g, tenant, first, reverse).map_err(err)?;
    key.extend(second);
    Ok(key)
}

pub(super) fn define(
    selected: &mut Selected<'_, '_>,
    identity: &Identity,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let g = selected.generation;
    let mut changes = Vec::new();
    // visible_path has already checked current SELECT and the bounded DAG under
    // the actual accepted statement. Recheck concrete original upstream rows.
    for target in identity
        .sources
        .iter()
        .filter_map(|source| source.logical())
    {
        let Some((at, Cell::Declared(upstream))) =
            selected.table_cell::<Cell>(target.key(g).map_err(err)?)?
        else {
            return Err(super::refresh::conflict());
        };
        if upstream.identity.name != target.name
            || upstream.identity.incarnation != target.incarnation
            || upstream.identity.catalog_incarnation != target.catalog_incarnation
            || upstream.active.is_none()
            || at >= revision
        {
            return Err(super::refresh::conflict());
        }
        let Some(schedule) = super::materialization::schedule(selected, &upstream)? else {
            return Err(PlanError::Denied);
        };
        let link =
            DependencyLink::selected(identity, revision, target, schedule.definition_revision);
        for exact in [link.clone(), link.counterpart()] {
            if selected
                .table_cell::<Cell>(exact.key(g).map_err(err)?)?
                .is_some()
            {
                return Err(super::refresh::conflict());
            }
            changes.push(super::refresh::put(
                Cell::Dependency(Box::new(exact)),
                g,
                revision,
            )?);
        }
    }
    if selected.exhausted {
        return Err(PlanError::Denied);
    }
    Ok(changes)
}

/// One original direct edge and its exact reverse index. The downstream may
/// only disappear by the original authorized lifecycle retirement.
pub(in crate::source) fn direct(
    selected: &mut Selected<'_, '_>,
    identity: &Identity,
    target: &LogicalDependency,
) -> io::Result<Option<(u64, Box<DependencyLink>)>> {
    let g = selected.generation;
    let Some((revision, Cell::Dependency(link))) = selected.table_cell::<Cell>(key(
        g,
        &identity.name.tenant,
        identity.incarnation,
        target.incarnation,
        false,
    )?)?
    else {
        return Ok(None);
    };
    let fact = &link.fact;
    if link.reverse
        || fact.downstream_definition_revision != revision
        || fact.downstream.name != identity.name
        || fact.downstream.catalog_incarnation != identity.catalog_incarnation
        || fact.downstream.incarnation != identity.incarnation
        || fact.upstream != target.original()
        || selected.table_cell::<Cell>(link.counterpart().key(g).map_err(err)?)?
            != Some((revision, Cell::Dependency(Box::new(link.counterpart()))))
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some((revision, link)))
}

pub(super) fn drop_links(
    selected: &mut Selected<'_, '_>,
    identity: &Identity,
) -> Result<Vec<Change>, PlanError> {
    let g = selected.generation;
    let incoming = DependencyLink::prefix(g, &identity.name.tenant, identity.incarnation, true)
        .map_err(err)?;
    let mut blocked = false;
    let complete = selected.table_range::<Cell>(&incoming, 1, |_, page| {
        for (_, row) in page.rows {
            let Cell::Dependency(link) = row else {
                return Err(err("logical dependency reverse kind changed"));
            };
            if !link.reverse
                || link.fact.upstream.incarnation != identity.incarnation
                || link.fact.upstream.name != identity.name
            {
                return Err(err("logical dependency reverse identity changed"));
            }
            blocked = true;
        }
        Ok(())
    })?;
    // Do not implicitly cascade by deleting a different original declaration.
    if blocked || !complete || selected.exhausted {
        return Err(super::refresh::conflict());
    }
    let mut changes = Vec::new();
    for source in identity
        .sources
        .iter()
        .filter_map(|source| source.logical())
    {
        let Some((_, link)) = direct(selected, identity, source)? else {
            return Err(super::refresh::conflict());
        };
        changes.push(Change::Delete(link.key(g).map_err(err)?));
        changes.push(Change::Delete(link.counterpart().key(g).map_err(err)?));
    }
    Ok(changes)
}
