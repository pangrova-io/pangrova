// SPDX-License-Identifier: Apache-2.0
//! This entry is private to the active Worker execution proof selector. It is
//! never a coordinator/raw/member read. Physical relations are reselected at
//! the dispatch's Raft cut, including the assertion behind an older snapshot.
use super::*;
use meta_protocol::{command::InstantValue,source::{lance::{self, protected_task,Slot},query::OriginalQueryAdmission}};
pub(in crate::source) fn select(s:&mut Selected<'_, '_>,t:&protected_task::Selection,
    owner:&published::DdlExecutionOwner,admitted:&OriginalQueryAdmission,principal:&str,acceptance:[u8;32],route:&MetaScopeRoute,now:InstantValue,
    crypto:&rustls::crypto::CryptoProvider)->io::Result<Option<Vec<u8>>>{
    let src=&t.source;let table=&src.table;let g=s.generation;
    if admitted.owner.principal!=principal || admitted.owner.tenant!=table.tenant || admitted.expires_at<=now
        || !matches!(&admitted.origin,meta_protocol::source::query::QueryOrigin::Ordinary|meta_protocol::source::query::QueryOrigin::Session{..})
        || s.subject(owner.execution_id.as_bytes())?.is_some()
        || !journal::permits_ddl_statement(s,owner,acceptance,admitted,now,crypto)?
        || s.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(t.revision))
    {return Ok(None);}
    let Some(AclCell::LanceProtectedRead(p))=s.acl(AclIdentity::LanceProtectedRead(table.clone(),src.deployment_incarnation.clone()))? else{return Ok(None);};
    if p.digest().map_err(err)?!=t.policy || p.route!=*route || p.source!=*src || p.expected_authorization_revision>=t.revision
        || p.original_is_blob!=(t.mode==2){return Ok(None);}
    let Some(a)=load_acl(s,&table.tenant,principal)? else{return Ok(None);};
    let refs=a.refs();let acl=a.view(&refs);let id=src.table_uuid().map_err(err)?;
    if !s.lance_scope(&acl, table,principal,&["SELECT"])? || acl.require_active(principal,&table.tenant).is_err()
        || !read::semantic::visible_catalog(s,&table.tenant,&table.catalog)?
        || acl.require_scope_privilege(principal,&table.tenant,&table.catalog,Some(&table.schema),Some(&table.table),"SELECT").is_err()
        || a.grants.iter().flat_map(|r|&r.grants).any(|g| g.column.as_deref().is_some_and(|c|c!="*")
            && [&g.catalog,&g.schema,&g.table].into_iter().zip([&table.catalog,&table.schema,&table.table])
              .all(|(scope,name)|scope.as_ref().is_none_or(|v|v=="*" || v==name)))
        || s.acl(AclIdentity::PaimonRead(table.clone(),principal.to_owned()))?.is_some()
        || s.acl(AclIdentity::GeneratedWrite(table.clone(),principal.to_owned()))?.is_some()
        || s.acl(AclIdentity::IcebergRead(table.tenant.clone(),id,principal.to_owned()))?.is_some()
    {return Ok(None);}
    let Some(CatalogCell::Current(cat))=s.catalog(catalog::catalog_current_key(g,&table.catalog).map_err(err)?)? else{return Ok(None);};
    let Some(SourceCell::Head(head))=s.source(published::source_head_identity_key(g,table,&src.deployment_incarnation).map_err(err)?)? else{return Ok(None);};
    let Some(SourceCell::LanceDeclaration(d))=s.source(lance::declaration_key(g,id).map_err(err)?)? else{return Ok(None);};
    let Slot::Document(d)=*d else{return Ok(None);};let physical=Slot::Physical(src.clone());
    if head.source!=*src || d.source!=*src || t.version>head.version || t.head_revision>head.head_revision
        || p.schema_sha256!=head.schema_sha256 || p.schema_sha256!=d.schema_sha256 || p.declaration_sha256!=d.declaration_sha256
        || cat.require_lance_source(table,&src.deployment_incarnation,src.deployment_revision,&src.dataset_uri).is_err()
        || s.source(physical.key(g).map_err(err)?)?!=Some(SourceCell::LanceDeclaration(Box::new(physical)))
    {return Ok(None);}
    let result=if t.mode==1 && head.ordinary.is_some() && head.accepted.is_none(){
        let Some(hist)=super::lance_declaration::version::committed_data(s,&head,t.version)? else{return Ok(None);};
        let Some(root)=hist.ordinary.as_ref() else{return Ok(None);};
        if hist.source!=*src || hist.schema_sha256!=d.schema_sha256 || hist.head_revision!=t.head_revision
            || root.fingerprint!=t.fingerprint || root.manifest.content_sha256!=t.manifest {return Ok(None);}
        let Some(files)=super::lance_ordinary_slot::accepted_members(s,&hist,None)? else{return Ok(None);};
        t.worker_input(&p,&root.manifest,&files)
    } else if t.mode==2 && head.version==t.version && head.head_revision==t.head_revision && head.ordinary.is_none() {
        let Some(root)=&head.accepted else{return Ok(None);};
        if !(1..=64).contains(&t.version) || root.membership_id!=t.fingerprint || root.manifest.content_sha256!=t.manifest {return Ok(None);}
        let Some(chain)=blob_frames(s,&head,now)? else{return Ok(None);};
        t.blob_input(&p,&root.manifest,&chain)
    }else{return Ok(None);};
    Ok(result.ok().filter(|_|!s.exhausted))
}

/// Only for an already authorized scalar projection. Reopen the LIVE selected root and
/// verify the exact never-replaced selection frames for every inherited physical member.
pub(super) fn blob_frames(s:&mut Selected<'_, '_>,head:&published::SourceHead,now:InstantValue)
    ->io::Result<Option<Vec<([u8;32],[u8;32],meta_protocol::object::ImmutableObjectRef)>>>{
        if !(1..=64).contains(&head.version) || head.accepted.is_none() || head.ordinary.is_some(){return Ok(None);}
        let src=&head.source;
        let g=s.generation;
        let Some(policy)=s.source_policy()? else{return Ok(None);};
        let mut chain=Vec::new();let mut prior=None;let mut pack=None;
        for version in 1..=head.version {
            let Some(h)=super::lance_blob_reader::accepted(s,head,version)? else{return Ok(None);};
            let origin=if version==head.version{super::lance_declaration::positive_blob::select(s,&h,now)?}
                else{super::lance_declaration::positive_blob::original_membership(s,&h,now)?};
            let Some(origin)=origin else{return Ok(None);};
            let Some(original)=h.accepted.as_ref() else{return Ok(None);};
            let fp=original.membership_id;
            if h.source!=*src || original.version!=version || original.parent_pack_sha256!=pack
                || origin.origin.parent_fingerprint!=prior {return Ok(None);}
            let Some(SourceCell::Stage(st))=s.source(published::original_stage_key(g,&fp).map_err(err)?)? else{return Ok(None);};
            let Some(SourceCell::ObservedStage(seal))=s.source(published::original_stage_seal_key(g,&fp).map_err(err)?)? else{return Ok(None);};
            let Some(obs)=st.observer.as_ref() else{return Ok(None);};
            let Some(frame)=obs.selection_frame.as_deref() else{return Ok(None);};
            let target=meta_protocol::object::ImmutableObjectTarget{provider:frame.provider,scope_sha256:frame.scope_sha256,
                object_key:frame.object_key.clone(),size_bytes:frame.size_bytes,content_sha256:frame.content_sha256};
            if st.phase()!=6 || st.fingerprint!=fp || seal.candidate!=*original || seal.source!=*src
                || seal.execution_id!=origin.execution || st.observed_seal_sha256!=Some(seal.commitment().map_err(err)?)
                || frame.content_sha256!=obs.selection_sha256 || frame.validate(400*1024).is_err()
                || policy.frame_provider.require_target(&fp,&target).is_err() || s.exhausted {return Ok(None);}
            prior=Some(fp);pack=Some(original.extent_pack.content_sha256);
            chain.push((fp,original.manifest.content_sha256,frame.clone()));
        }
        Ok(Some(chain))
}
