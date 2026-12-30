// SPDX-License-Identifier: Apache-2.0
//! Co-located stable logical edges. There is exactly one original declaration,
//! and an original direct/adjacent index is never a second business authority.
use super::*;
use meta_protocol::source::materialization::{
    Declaration, DependencyLink, Identity, LogicalDependency, MAX_HEADS, MaterializationCell as Cell,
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
    drop_outgoing(selected,identity)
}

pub(super) fn drop_outgoing(
    selected:&mut Selected<'_, '_>,identity:&Identity,
)->Result<Vec<Change>,PlanError>{
    let g=selected.generation;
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


/// Enumerate the complete, bidirectional live dependency closure from the same
/// selected Raft view. No input SQL/caller list can forge a dependent or omit
/// one. The old contract requires dependents first and original per-target
/// authorization before retiring any name.
pub(super) fn cascade_order(
    selected:&mut Selected<'_, '_>,root:Box<Declaration>,
)->Result<Vec<Box<Declaration>>,PlanError>{
    use std::collections::BTreeSet;
    fn visit(selected:&mut Selected<'_, '_>,row:Box<Declaration>,path:&mut BTreeSet<[u8;16]>,
        seen:&mut BTreeSet<[u8;16]>,order:&mut Vec<Box<Declaration>>)->Result<(),PlanError>{
        let identity=&row.identity;
        if path.contains(&identity.incarnation){return Err(super::refresh::conflict())}
        if seen.contains(&identity.incarnation){return Ok(())}
        if path.len()>=64 || order.len()+path.len()>=MAX_HEADS{return Err(PlanError::Denied)}
        path.insert(identity.incarnation);
        let g=selected.generation;
        let Some(schedule)=super::materialization::schedule(selected,&row)? else{return Err(PlanError::Denied)};
        let incoming=DependencyLink::prefix(g,&identity.name.tenant,identity.incarnation,true).map_err(err)?;
        let mut links=Vec::new();
        let complete=selected.table_range::<Cell>(&incoming,MAX_HEADS,|_,page|{
            for (revision,cell) in page.rows{
                let Cell::Dependency(link)=cell else{return Err(err("logical dependency reverse kind changed"))};
                if !link.reverse || link.fact.upstream.name!=identity.name
                    || link.fact.upstream.catalog_incarnation!=identity.catalog_incarnation
                    || link.fact.upstream.incarnation!=identity.incarnation
                    || link.fact.downstream_definition_revision!=revision
                    || link.upstream_definition_revision!=schedule.definition_revision {
                    return Err(err("logical dependency reverse identity changed"))
                }
                links.push((revision,link));
            }
            Ok(())
        })?;
        if !complete||selected.exhausted{return Err(PlanError::Denied)}
        for (revision,reverse) in links{
            let downstream=&reverse.fact.downstream;
            let logical=LogicalDependency{name:downstream.name.clone(),catalog_incarnation:downstream.catalog_incarnation.clone(),
                incarnation:downstream.incarnation};
            let Some((_,Cell::Declared(dependent)))=selected.table_cell::<Cell>(logical.key(g).map_err(err)?)?
                else{return Err(super::refresh::conflict())};
            if dependent.identity.name!=downstream.name||dependent.identity.catalog_incarnation!=downstream.catalog_incarnation
                ||dependent.identity.incarnation!=downstream.incarnation{return Err(super::refresh::conflict())}
            let Some(dependent_schedule)=super::materialization::schedule(selected,&dependent)? else{return Err(PlanError::Denied)};
            let upstream=LogicalDependency{name:identity.name.clone(),catalog_incarnation:identity.catalog_incarnation.clone(),
                incarnation:identity.incarnation};
            if dependent_schedule.definition_revision!=revision
                || !dependent.identity.sources.iter().any(|source|source.logical()==Some(&upstream))
                || !matches!(direct(selected,&dependent.identity,&upstream)?,Some((at,link))
                    if at==revision && link.counterpart()==*reverse){
                return Err(super::refresh::conflict())
            }
            visit(selected,dependent,path,seen,order)?;
        }
        path.remove(&identity.incarnation);
        if !seen.insert(identity.incarnation){return Err(super::refresh::conflict())}
        order.push(row);
        Ok(())
    }
    let mut order=Vec::new();
    visit(selected,root,&mut BTreeSet::new(),&mut BTreeSet::new(),&mut order)?;
    if selected.exhausted{return Err(PlanError::Denied)}
    Ok(order)
}
