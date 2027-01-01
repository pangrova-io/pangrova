// SPDX-License-Identifier: Apache-2.0
//! Install a signed, table-wide restriction on the exact managed declaration.
//! The ACL revision and the restriction become visible in a single Raft apply.
use super::*;
use meta_protocol::{
    command::InstantValue,
    root::genesis::{RootGenesisCommitment,ROOT_GENESIS_KEY},
    source::{acl::LanceProtectedPolicy,lance::{self,Slot},transport::SourceTransportActor},
};

pub(in crate::source) fn authorize(s:&mut Selected<'_, '_>, p:&LanceProtectedPolicy,target:&MetaScopeRoute,
    now:InstantValue,crypto:&rustls::crypto::CryptoProvider)->io::Result<Option<SourceAuthorization>> {
    if &p.route!=target || crate::source::selected_source_policy(s,target,now,crypto)?.is_none(){return Ok(None);}
    let Some((root,_))=s.active_route(ROOT_DIRECTORY_SCOPE)? else{return Ok(None);};
    let Some((source_route,_))=s.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else{return Ok(None);};
    if source_route!=p.route || root.cluster_incarnation!=source_route.cluster_incarnation {return Ok(None);}
    let Some(raw)=s.get_family(Family::HardState,ROOT_GENESIS_KEY.to_vec())? else{return Ok(None);};
    let marker=RootGenesisCommitment::decode(&raw).map_err(err)?;
    if marker.retention_released.as_ref().is_none_or(|v| !v.released_at.at_or_before(s.applied))
        || p.verify(crypto,marker.operator_signer_sha256).is_err() {return Ok(None);}
    let cert=p.administrator_certificate_sha256;
    let Some(raw)=s.get(directory::actor_enrollment_key(s.generation,cert).map_err(err)?)? else{return Ok(None);};
    let (ar,a)=RootActorEnrollment::decode(&raw).map_err(err)?;prior(ar,s.previous)?;
    if ar!=p.administrator_enrollment_revision || !a.active || a.role!=RootActorRole::Administrator
        || a.certificate_sha256!=cert || a.cluster_incarnation!=root.cluster_incarnation
        || a.allowed_scopes.as_slice()!=[ROOT_DIRECTORY_SCOPE.to_vec()] {return Ok(None);}
    let proc=RootActorProcess::for_actor(&a).map_err(err)?;
    let Some(other)=s.get(proc.key(s.generation).map_err(err)?)? else{return Ok(None);};
    if RootActorProcess::decode(&other).map_err(err)? !=(ar,proc)
        || SourceTransportActor::from_selected(&RootActorRole::Administrator,root.clone(),root,target,cert,
            &raw,&other,s.applied).is_err() {return Ok(None);}
    let source=&p.source;
    let Some(CatalogCell::Current(c))=s.catalog(catalog::catalog_current_key(s.generation,&source.table.catalog).map_err(err)?)? else{return Ok(None);};
    if c.require_lance_source(&source.table,&source.deployment_incarnation,source.deployment_revision,&source.dataset_uri).is_err(){return Ok(None);}
    let Some(SourceCell::Head(h))=s.source(published::source_head_identity_key(s.generation,&source.table,&source.deployment_incarnation).map_err(err)?)? else{return Ok(None);};
    let Some(SourceCell::LanceDeclaration(row))=s.source(lance::declaration_key(s.generation,source.table_uuid().map_err(err)?).map_err(err)?)? else{return Ok(None);};
    let Slot::Document(d)=*row else{return Ok(None);};
    let phys=Slot::Physical(source.clone());
    if h.version==0 || h.source!=*source || h.schema_sha256!=p.schema_sha256 || d.source!=*source
        || d.schema_sha256!=p.schema_sha256 || d.declaration_sha256!=p.declaration_sha256
        || s.source(phys.key(s.generation).map_err(err)?)?!=Some(SourceCell::LanceDeclaration(Box::new(phys))) {return Ok(None);}
    let current=s.acl(AclIdentity::AuthorizationRevision)?;
    let previous=s.acl(p.identity())?;
    let expected=p.expected_authorization_revision;
    let accepted=match (current,previous) {
        (Some(AclCell::AuthorizationRevision(rev)),None)=>{
            let original=match (&h.ordinary,&h.accepted){
                (Some(o),None) if !p.original_is_blob => o.fingerprint==p.original_fingerprint && o.manifest.content_sha256==p.original_manifest
                    && super::lance_ordinary_slot::accepted_head(s,&h)?,
                (None,Some(o)) if p.original_is_blob => o.membership_id==p.original_fingerprint && o.manifest.content_sha256==p.original_manifest
                    && super::lance_declaration::positive_blob::select(s,&h,now)?.is_some(),_=>false,
            };
            rev==expected && h.version==p.original_version && original
        },
        (Some(AclCell::AuthorizationRevision(rev)),Some(AclCell::LanceProtectedRead(v)))=>rev>=expected+1 && v.as_ref()==p,
        _=>false,
    };
    Ok((accepted && !s.exhausted).then_some(SourceAuthorization{expires_at:None}))
}
impl Transition<'_>{
    pub(super) fn lance_protected(&mut self,s:&mut Selected<'_, '_>,p:&LanceProtectedPolicy)->Result<Mutation,PlanError>{
        let cmd=self.cmd;
        authorize(s,p,&cmd.route,cmd.observed_at,self.provider)?.ok_or(PlanError::Denied)?;
        if let Some(replay)=self.admit_ddl(s)?{
            if s.acl(p.identity())? !=Some(AclCell::LanceProtectedRead(Box::new(p.clone()))) {return Err(PlanError::Denied);}
            return Ok(replay);
        }
        if s.acl(p.identity())?.is_some() || s.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(p.expected_authorization_revision))
            || s.exhausted {return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));}
        let revision=self.applied.index;
        let cells=[AclCell::LanceProtectedRead(Box::new(p.clone())),AclCell::AuthorizationRevision(p.expected_authorization_revision+1)];
        let mut changes=Vec::with_capacity(2);
        for cell in cells {changes.push(Change::Put(cell.identity().key(s.generation).map_err(err)?,cell.encode(revision).map_err(err)?));}
        Ok(Mutation{changes,entered_now:false,receipt:SourceAuthorityReceipt{operation_id:cmd.operation_id.clone(),
            intent_sha256:cmd.intent_sha256, applied_revision:revision, absolute_deadline:cmd.absolute_deadline,
            outcome:SourceOutcome::LanceProtectedRead(p.digest().map_err(err)?)}})
    }
}
