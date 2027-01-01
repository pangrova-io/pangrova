// SPDX-License-Identifier: Apache-2.0
//! Same-cut predicate for the *original dispatched* retained Dataset Flight read. It grants no control call.
use super::*;
use meta_protocol::{command::InstantValue,source::{lance::{self,dataset_flight::Selection,Slot},query::OriginalQueryAdmission}};
use sha2::{Digest,Sha256};

pub(in crate::source) fn select(s:&mut Selected<'_, '_>, t:&Selection,owner:&published::DdlExecutionOwner,
    admitted:&OriginalQueryAdmission, principal:&str, acceptance:[u8;32], inventory:&[u8],now:InstantValue,
    crypto:&rustls::crypto::CryptoProvider)->io::Result<Option<InstantValue>> {
    if t.canonical().is_err() || t.request_fingerprint().ok()!=Some(admitted.raw_request_fingerprint) || t.dataset.tenant!=admitted.owner.tenant || principal!=admitted.owner.principal
        || !matches!(admitted.origin,meta_protocol::source::query::QueryOrigin::Ordinary)
        || admitted.expires_at<=now || Sha256::digest(inventory)[..]!=t.inventory
        || !journal::permits_ddl_statement(s,owner,acceptance,admitted,now,crypto)? {return Ok(None);}
    let g=s.generation;
    let Some(SourceCell::LanceDeclaration(doc))=s.source(lance::declaration_key(g,t.table).map_err(err)?)? else{return Ok(None);};
    let Slot::Document(doc)=*doc else{return Ok(None);};let src=&doc.source;let table=&src.table;
    let fqn=format!("{}.{}.{}",table.catalog,table.schema,table.table);
    if src.table_uuid().map_err(err)?!=t.table || table.tenant!=t.dataset.tenant || src.deployment_revision!=t.catalog_revision
        || src.exact_storage_scope_sha256!=t.scope || !read::semantic::visible_catalog(s,&table.tenant,&table.catalog)?{return Ok(None);}
    let Some(CatalogCell::Current(cat))=s.catalog(catalog::catalog_current_key(g,&table.catalog).map_err(err)?)? else{return Ok(None);};
    if cat.require_lance_source(table,&src.deployment_incarnation,src.deployment_revision,&src.dataset_uri).is_err(){return Ok(None);}
    let Some(SourceCell::Head(current))=s.source(published::source_head_identity_key(g,table,&src.deployment_incarnation).map_err(err)?)? else{return Ok(None);};
    if current.source!=*src || current.version<t.version || current.accepted.is_none() || current.ordinary.is_some(){return Ok(None);}
    let Some((_,row))=super::training::lookup(s,&t.dataset)? else{return Ok(None);};
    let Some(lease)=row.control.reads.iter().find(|v|v.id==owner.execution_id && v.identity==t.lease) else{return Ok(None);};
    if !matches!(lease.status,0|1) || lease.principal!=principal || lease.owner!=owner.owner_id || lease.incarnation!=owner.owner_incarnation
        || i64::try_from(lease.fence).ok()!=Some(owner.fence) {return Ok(None);}
    let matching:Vec<_>=row.holds.iter().filter(|h|h.phase==3&&h.source==fqn&&h.identity==t.hold).collect();
    let [hold]=matching.as_slice() else{return Ok(None);};let Some(original)=hold.lance.as_ref() else{return Ok(None);};
    if original.snapshot!=t.version || original.membership!=t.membership || original.manifest!=t.manifest
        || original.schema!=doc.schema_sha256 || original.physical_id!=src.table_id{return Ok(None);}
    let Some(AclCell::AuthorizationRevision(revision))=s.acl(AclIdentity::AuthorizationRevision)? else{return Ok(None);};
    let held=lance::DatasetOriginal{key:t.dataset.clone(),owner:original.owner.clone(),hold:t.hold,version:t.version,
        membership:t.membership,manifest:t.manifest,include_members:false,blob_read:None};
    let req=lance::dataset_blob::Read{lease:lease.id.clone(),identity:t.lease,preparing_plan:lease.status==0,name:t.name.clone(),field:Some(t.field),exact:None};
    // Reuse the original Dataset admission decoder: the Dataset manifest, not only the source manifest,
    // must match the manifest signed in the actual Worker task.
    if !lance::dataset_blob::original_manifest(&row,lease,&req).is_some_and(|digest|digest==t.dataset_manifest){return Ok(None);}
    let q=lance::Query{compaction_candidate:false,official_btree:None,coordinator:owner.owner_id.clone(),incarnation:owner.owner_incarnation.clone(),table:table.clone(),
        table_uuid:t.table,catalog_incarnation:src.deployment_incarnation.clone(),catalog_revision:src.deployment_revision,
        physical_id:src.table_id.clone(),dataset_uri:src.dataset_uri.clone(),principal:principal.to_owned(),authorization_revision:revision,
        original:None,dataset:None,protected:None,scalar:None,quality:None,append:None,reader:None,blob_audit:None,custody_counts:false,maintenance:None};
    let selected=super::lance_declaration::dataset_blob::read(s,&q,&held,&req,current,doc,admitted.expires_at,now)?;
    Ok(selected.filter(|v|v.positive_blob.is_some() && !s.exhausted).map(|v|v.valid_through))
}

/// The Dataset lease cannot retire while its original physical Flight dispatch retains a credit.
/// Unknown, diverged, reserved or in-flight attempts remain held. Other Dataset read types have
/// no Flight window; their original source-control and anchor/Worker drain checks still apply.
pub(in crate::source) fn original_drained(s:&mut Selected<'_, '_>, lease:&meta_protocol::source::training::Lease)->io::Result<bool>{
    use meta_protocol::task::window::{TaskWindowAttemptState as A,TaskWindowDrainState,TaskWindowIdentity,TaskWindowSinkContract,TaskWindowState as W};
    let id=TaskWindowIdentity{execution_id:lease.id.clone(),window_id:meta_protocol::source::lance::dataset_flight::WINDOW.to_vec(),attempt_number:1};
    let Some(snapshot)=crate::task::window::read_window(s.view,s.generation,&id,s.previous,4,64*1024)? else{return Ok(true);};
    let root=&snapshot.root;let fence=&root.owner_fence;
    if fence.execution_id!=lease.id || fence.owner_id!=lease.owner || fence.owner_incarnation!=lease.incarnation
        || i64::try_from(lease.fence).ok()!=Some(fence.fencing_token)
        || !root.released || root.credits_used!=0 || root.roster.expected_slots!=1 {return Ok(false);}
    if snapshot.slots.is_empty(){return Ok(root.slots_reserved==0 && root.state==W::Cancelled);}
    let [slot]=snapshot.slots.as_slice() else{return Ok(false);};
    let [a]=slot.attempts.as_slice() else{return Ok(false);};
    if slot.slot_index!=0 || slot.sink!=TaskWindowSinkContract::PureIdempotent || a.attempt_number!=1 || !a.credit_released
        || root.slots_reserved!=1 || !matches!((root.state,a.state),(W::Complete,A::Completed)|(W::Cancelled,A::Cancelled)){return Ok(false);}
    // A definitively withdrawn reservation that never dispatched is legal. It must not be
    // represented as proof of an entered Worker GET; that requires a positive dispatch as well.
    Ok(a.terminal.as_ref().is_some_and(|v|v.drain_state==TaskWindowDrainState::Drained))
}
