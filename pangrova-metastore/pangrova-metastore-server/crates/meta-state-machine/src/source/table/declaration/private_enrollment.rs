// SPDX-License-Identifier: Apache-2.0
//! The previously enrolled CREATE DATASET may attach one real original publication. Never
//! return native request pages or file membership on this initial observation.
use super::*;
use meta_protocol::{command::{InstantValue,MetaScopeRoute}, source::{acl::PrivatePaimonDatasetGrant,
    catalog::{catalog_revision_key,DeploymentUse}, paimon::publication as model, query::QueryOrigin, training::{Cell,Row,Selection}}};

pub(in crate::source) struct Cut {pub grant:PrivatePaimonDatasetGrant,pub schema:ManagedPaimonSchemaRead}

pub(in crate::source) fn original(selected:&mut Selected<'_,'_>,catalog:&CatalogDescriptor,tenant:&str,
        grants:&ScopePrivileges<'_>,namespace:&str,table:&str,actor:&meta_protocol::source::acl::DirectRoleAssignments,
        snapshot:u64,owner:&str) -> io::Result<Option<Cut>> {
    if catalog.deployment_use!=DeploymentUse::PrivateRetainedMetadata || catalog.provider!="paimon" || snapshot!=1 {return Ok(None)}
    let id=TableIdentity{tenant:tenant.into(),catalog:catalog.name.clone(),schema:namespace.into(),table:table.into()};
    let Some(AclCell::PrivatePaimon(slot))=selected.acl(AclIdentity::PrivatePaimon(id.clone(),catalog.incarnation.clone()))? else{return Ok(None)};
    let (Some(grant),Some((uuid,initial_schema,_)))=(slot.datasets.into_iter().find(|grant|grant.owner==owner),slot.claimed) else{return Ok(None)};
    if slot.table!=id || slot.catalog_revision!=catalog.revision || slot.incarnation!=catalog.incarnation || slot.roles!=actor.roles
        || slot.principal!=actor.principal || grant.key.tenant!=tenant || grant.snapshot!=snapshot
        || grants.require(&grant.key.catalog,Some(&grant.key.schema),Some(&grant.key.dataset),"ALTER").is_err()
        || grants.require(&catalog.name,Some(namespace),Some(table),"SELECT").is_err() {return Ok(None)}
    let g=selected.generation;
    let Some(CatalogCell::Revision(historical))=selected.catalog(catalog_revision_key(g,&catalog.name,&catalog.incarnation,catalog.revision).map_err(err)?)? else{return Ok(None)};
    if historical!=*catalog {return Ok(None)}
    let Some((applied,SourceCell::PaimonPublication(published)))=selected.table_cell::<SourceCell>(model::version_key(g,&uuid,snapshot).map_err(err)?)? else{return Ok(None)};
    let q=&published.original.query;
    let Some(reference)=published.published else{return Ok(None)};
    if q.owner.execution_id!=slot.writer_id || q.scope.principal!=actor.principal || q.scope.target.tenant!=id.tenant || q.scope.target.catalog!=id.catalog
        || q.scope.target.schema!=id.schema || q.scope.target.table!=id.table || q.scope.target.table_uuid!=uuid
        || q.scope.target.catalog_incarnation!=catalog.incarnation || q.scope.catalog_revision!=catalog.revision {return Ok(None)}
    let Some(mut schema)=super::authorized_at(selected,catalog,tenant,grants,namespace,table,actor,
        PaimonSchemaPurpose::Dataset(snapshot),Some(&PrivateCut{uuid,historical}))? else{return Ok(None)};
    let Some(head)=schema.publication.as_mut() else{return Ok(None)};
    if selected.exhausted || !schema.raw_read || schema.declaration.uuid!=uuid || schema.declaration.owner!=actor.principal
        || schema.declaration.schema_sha256!=initial_schema || schema.declaration.fingerprint!=slot.schema_fingerprint
        || head.snapshot!=snapshot || head.reference!=reference || head.fingerprint!=q.commit_fingerprint
        || head.applied!=applied || !head.chunk.is_empty() || !head.members.is_empty() {return Ok(None)}
    Ok(Some(Cut{grant,schema}))
}

pub(in crate::source) fn active(selected:&mut Selected<'_,'_>,cut:&Cut,actor:&str,query:&str,owner:&str,
        certificate:[u8;32],enrollment:u64,target:&MetaScopeRoute,now:InstantValue)->io::Result<bool>{
    let grant=&cut.grant;
    if grant.query!=query || grant.owner!=owner {return Ok(false)}
    let Some(admission)=selected.admission(query.as_bytes())? else{return Ok(false)};
    if !matches!(admission.origin,QueryOrigin::Session{..}) || admission.query_operation_id!=query.as_bytes() || admission.owner.principal!=actor
        || admission.owner.tenant!=grant.key.tenant || admission.expires_at<=now || admission.raw_request_fingerprint!=grant.raw {return Ok(false)}
    let Some((parent,_))=crate::source::journal::accepted_foreground_original(selected,query,&admission)? else{return Ok(false)};
    Ok(parent.coordinator_certificate_sha256==certificate && parent.coordinator_enrollment_revision==enrollment
        && selected.ddl_owner(&parent,target,now)?.is_some() && !selected.exhausted)
}

pub(in crate::source) fn attested_row(selected:&mut Selected<'_,'_>,cut:&Cut,row:&Row,
        intent:&meta_protocol::source::training::Command,route:&MetaScopeRoute,now:InstantValue,
        provider:&rustls::crypto::CryptoProvider)->io::Result<bool>{
    use sha2::{Digest,Sha256};
    let query=&cut.grant.query;
    if !active(selected,cut,&row.principal,query,&cut.grant.owner,intent.certificate,intent.enrollment,route,now)? {return Ok(false)}
    let Some(admission)=selected.admission(query.as_bytes())? else{return Ok(false)};
    let Some((owner,acceptance))=crate::source::journal::accepted_foreground_original(selected,query,&admission)? else{return Ok(false)};
    let Some(subject)=selected.subject(query.as_bytes())? else{return Ok(false)};
    let statement:[u8;32]=Sha256::new().chain_update(b"PANGROVA-PRIVATE-DATASET-CREATE-V17\0")
        .chain_update(row.canonical().map_err(err)?).finalize().into();
    if subject.statement_sha256!=statement || subject.tenant!=row.id.tenant || subject.principal!=row.principal{return Ok(false)}
    Ok(crate::source::statement::authorize(selected,&owner,acceptance,subject,cut.schema.authorization_revision,route,now,provider)?
            .and_then(|a|a.expires_at).is_some_and(|end|end>now) && !selected.exhausted)
}

pub(in crate::source) fn attached(selected:&mut Selected<'_,'_>,cut:&Cut,row:&Row)->io::Result<bool>{
    if row.holds.len()!=1 || row.id!=cut.grant.key {return Ok(false)}
    let g=selected.generation;
    let Some((r,SourceCell::TrainingDataset(reverse)))=selected.table_cell::<SourceCell>(Selection::PaimonOwner(cut.grant.owner.clone()).key(g).map_err(err)?)? else{return Ok(false)};
    let Cell::PaimonOwner(key,owner)=*reverse else{return Ok(false)};
    if owner!=cut.grant.owner || key!=row.id{return Ok(false)}
    let Some((v,SourceCell::TrainingDataset(value)))=selected.table_cell::<SourceCell>(key.key(g).map_err(err)?)? else{return Ok(false)};
    let Cell::Version(prior)=*value else{return Ok(false)};
    Ok(r==v && prior.id==row.id && prior.principal==row.principal && prior.holds.len()==1
        && prior.holds[0].source==row.holds[0].source && prior.holds[0].paimon==row.holds[0].paimon && !selected.exhausted)
}
