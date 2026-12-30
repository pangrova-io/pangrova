// SPDX-License-Identifier: Apache-2.0
//! All physical Native work is subordinate to the same current table and original Index DDL.
use super::*;
use meta_protocol::{
    managed::iceberg::IcebergSnapshot,
    source::{
        generation::Submission,
        indexing::native::{self, Binding},
    },
};

pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>,
    s: &Submission,
    until: Option<InstantValue>,
) -> io::Result<bool> {
    if !native::is_index(s) {
        return Ok(true);
    }
    let Some((issued, SourceCell::IndexNativeBinding(b))) = selected.table_cell::<SourceCell>(
        Binding::key_for(selected.generation, &s.tenant, &s.artifact, &s.generation)
            .map_err(err)?,
    )?
    else {
        return Ok(false);
    };
    let i = &b.declaration;
    let Some(def) = b.definition() else {
        return Ok(false);
    };
    if !b.matches(s).map_err(err)? || until.is_some_and(|end| end > b.protected_until) {
        return Ok(false);
    }
    let Some(SourceCell::Index(d)) =
        selected.source(indexing::key(selected.generation, &i.target).map_err(err)?)?
    else {
        return Ok(false);
    };
    if d.root_sha256 != b.root
        || d.target != i.target
        || d.revision < issued
        || !d.rows.iter().any(|r| {
            !r.identity.dropped
                && r.identity.index_id == i.index_id
                && r.identity.generation == b.generation()
                && r.definition == def
                && r.principal == s.principal
        })
    {
        return Ok(false);
    }
    let Some(c) = crate::source::table::identity::binding(selected, &i.target, &s.principal, true)?
    else {
        return Ok(false);
    };
    if c.root_sha256 != b.root || c.catalog_revision != i.catalog_revision {
        return Ok(false);
    }
    let Some(table) = crate::source::iceberg::identity::resolve(
        selected,
        &s.tenant,
        &i.target.catalog,
        &i.target.catalog_incarnation,
        i.catalog_revision,
        &i.target.schema,
        &i.target.table,
        Some(i.target.table_uuid),
    )?
    else {
        return Ok(false);
    };
    let Some(AclCell::AuthorizationRevision(acl)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(false);
    };
    let Some(owned) = load_acl(selected, &s.tenant, &s.principal)? else {
        return Ok(false);
    };
    let Some(policy) = selected.table_read_policy(&table, &owned, &s.principal, acl)? else {
        return Ok(false);
    };
    Ok(!selected.exhausted
        && !table.column_tags.requires_mask()
        && policy.row_filter.is_none()
        && !policy.members.is_empty()
        && !policy.columns.is_empty()
        && policy
            .columns
            .iter()
            .all(|c| c.readable && c.mask.is_none())
        && policy.roster_sha256().map_err(err)? == b.roster
        && IcebergSnapshot::signed_metadata(&table, &policy).map_err(err)? == def.snapshot)
}

pub(super) fn create(
    selected: &mut Selected<'_, '_>,
    i: &Intent,
    root: [u8; 32],
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let l = i.native.as_ref().ok_or(PlanError::Denied)?;
    let binding = Binding::issued(i, root).map_err(|_| PlanError::Denied)?;
    let key = binding.key(selected.generation).map_err(err)?;
    if selected.source(key.clone())?.is_some() {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
    }
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let b = SourceCell::IndexNativeBinding(Box::new(binding))
        .encode(revision)
        .map_err(err)?;
    let mut changes = super::super::generation::create_index(selected, &l.submission, revision)?;
    if changes.is_empty() {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
    }
    changes.push(Change::Put(key, b));
    Ok(changes)
}

/// A successful DROP can retire an old declaration even when no Native job was
/// ever issued. Do not invent a cleanup owner for that case.
pub(super) fn drop_work(selected: &mut Selected<'_, '_>, i: &Intent, directory: &Directory,
    revision: u64, at: InstantValue) -> Result<Vec<Change>, PlanError> {
    let g=selected.generation;
    let key=indexing::drop_work::DropWork::binding_key(g,i).map_err(err)?;
    let binding=selected.table_cell::<SourceCell>(key)?;
    if selected.exhausted{return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));}
    let Some((issued, source))=binding else{return Ok(Vec::new());};
    let SourceCell::IndexNativeBinding(b)=source else{return Err(PlanError::Denied);};
    let mut work=indexing::drop_work::DropWork::from_drop(i,issued,&b,directory,revision,at)
        .map_err(|_|PlanError::Denied)?;
    let k=work.key(g).map_err(err)?;
    if selected.source(k.clone())?.is_some(){return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));}
    if selected.exhausted{return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));}
    let mut out=vec![];
    if b.declaration.definition.as_ref().is_some_and(|d|d.kind==2) {
        let data=crate::source::generation::original(selected,&i.target.tenant,&work.job)?
            .ok_or(PlanError::Denied)?;
        let sub=meta_protocol::source::generation::Submission::decode(&data).map_err(err)?;
        if !b.matches(&sub).map_err(err)?{return Err(PlanError::Denied);}
        let loc=indexing::retire::discovery::Locator::original(&work,&sub).ok_or(PlanError::Denied)?;
        work.discovery_scope=Some(loc.root);
        let k=loc.key(g).map_err(err)?;if selected.source(k.clone())?.is_some()||selected.exhausted{return Err(PlanError::Denied);}
        out.push(Change::Put(k,SourceCell::IndexNativeDropLocator(Box::new(loc)).encode(revision).map_err(err)?));
    }
    out.push(Change::Put(k,SourceCell::IndexNativeDrop(Box::new(work)).encode(revision).map_err(err)?));Ok(out)
}
