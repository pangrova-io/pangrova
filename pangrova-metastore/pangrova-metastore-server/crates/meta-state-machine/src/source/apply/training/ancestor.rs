// SPDX-License-Identifier: Apache-2.0
//! One authenticated DSR1 target and one distinct, genuinely retained recipe ancestor. No Native membership is returned.
use super::*;
use meta_protocol::source::training::ordinary::{self,Ancestor};
use meta_protocol::source::transport::SourceTransportActor;
use meta_protocol::command::MetaScopeRoute;
pub fn read_original_dataset_ancestor(view:&ReadView<'_>,g:u64,applied:PersistedLogId,membership:PersistedStoredMembership,
    limits:crate::ApplyLimits,scope:&Ancestor,route:&MetaScopeRoute,actor:&SourceTransportActor,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<Option<(u64,InstantValue)>>>{
    if scope.validate().is_err(){return Ok(None)}
    let mut s=Selected::at_prior(view,g,applied,membership,limits);
    let proof=qualify(&mut s,scope,route,actor,now,provider)?;
    Ok((!s.exhausted).then_some(proof))
}

fn qualify(s:&mut Selected<'_, '_>,scope:&Ancestor,route:&MetaScopeRoute,actor:&SourceTransportActor,now:InstantValue,
    provider:&rustls::crypto::CryptoProvider)->io::Result<Option<(u64,InstantValue)>>{
    let Some((_,row))=lookup(s,&scope.target)? else{return Ok(None)};
    let [target_hold]=row.holds.as_slice() else{return Ok(None)};
    let Some((o,a))=crate::source::journal::original_dataset_acceptance(s,&scope.execution)? else{return Ok(None)};
    let Some((_,admission,frozen))=crate::source::read::live_freeze(s,route,scope.execution.as_bytes(),now)? else{return Ok(None)};
    let Some(lease)=row.control.reads.iter().find(|l|l.id==scope.execution && l.identity==scope.lease) else{return Ok(None)};
    let r=ordinary::Read{dataset:scope.target.clone(),hold:target_hold.identity,lease:scope.lease,manifest:scope.target_manifest,
        execution:scope.execution.clone(),acceptance:a};
    let Some(AclCell::AuthorizationRevision(revision))=s.acl(AclIdentity::AuthorizationRevision)? else{return Ok(None)};
    if o.coordinator_certificate_sha256!=actor.certificate_sha256 || o.coordinator_enrollment_revision!=actor.enrollment_revision
       || o.owner_id!=lease.owner||o.owner_incarnation!=lease.incarnation||i64::try_from(lease.fence).ok()!=Some(o.fence)
       || s.ddl_owner(&o,route,now)?.is_none()||admission.raw_request_fingerprint!=r.request().map_err(err)?
       || row.principal!=lease.principal||admission.owner.principal!=row.principal||admission.owner.tenant!=row.id.tenant
       || !matches!(admission.origin,meta_protocol::source::query::QueryOrigin::Ordinary)
       || crate::source::publication::require_freeze_outcome(&admission,&frozen).is_err()
       || !crate::source::journal::permits_ddl_statement(s,&o,a,&admission,now,provider)?
       || !read_authorized(s,&row,lease,now)?{return Ok(None)}
    let Some(projection)=ordinary::admission::exact_columns(&row,lease,&r,revision) else{return Ok(None)};
    if projection.verify_inline_edges {
        let Some(release)=row.control.publication.as_ref() else{return Ok(None)};
        if !(1..=2).contains(&release.inputs.len()){ return Ok(None) }
        for edge in &release.inputs {
            let Some((_,original))=lookup(s,&edge.key)? else{return Ok(None)};
            let Some(source)=original.control.publication.as_ref() else{return Ok(None)};
            if original.id==row.id||original.id.tenant!=row.id.tenant||original.expires<=now||
                source.release!=edge.release||!ordinary::admission::inline_original(&original){return Ok(None)}
        }
    }
    let Some(t)=ordinary_iceberg::selected(s,&row,target_hold,&row.principal)? else{return Ok(None)};
    if !ordinary_iceberg::held(s,&t.receipt)?{return Ok(None)}
    let mut current=row.clone();let mut seen=vec![row.id.clone()];let mut until=lease.expires.min(row.expires).min(admission.expires_at);
    for _ in 0..16 {
        let Some(media)=current.control.publication.as_ref() else{return Ok(None)};
        if !(1..=2).contains(&media.inputs.len()){return Ok(None)}
        let audit=media.inputs.get(1).is_some_and(|e|e.key==scope.ancestor);
        let edge=if audit{&media.inputs[1]}else{&media.inputs[0]};
        if edge.key.tenant!=row.id.tenant||seen.contains(&edge.key){return Ok(None)}
        if audit && (edge.key.catalog!=current.id.catalog||edge.key.schema!=current.id.schema||
                edge.key.dataset!=current.id.dataset||edge.key.version>=current.id.version){return Ok(None)}
        let Some((_,parent))=lookup(s,&edge.key)? else{return Ok(None)};
        let Some(release)=parent.control.publication.as_ref() else{return Ok(None)};
        if parent.control.stage!=1||parent.principal!=row.principal||parent.expires<=now||!release.authorizes(edge)
                ||(!audit&&parent.expires<current.expires){return Ok(None)}
        let Some(owned)=load_acl(s,&row.id.tenant,&row.principal)? else{return Ok(None)};
        let refs=owned.refs();let acl=owned.view(&refs);
        let Ok(grants)=acl.scope_privileges(&row.principal,&row.id.tenant) else{return Ok(None)};
        if !allowed(&parent,&grants)||!lineage::sources(s,&parent,&acl,&grants)?
                ||!stages_authorized(s,&parent,&acl,&row.principal)?
                ||grants.require(&parent.id.catalog,Some(&parent.id.schema),Some(&parent.id.dataset),"ALTER").is_err(){return Ok(None)}
        until=until.min(parent.expires);
        if parent.id==scope.ancestor{
            let [h]=parent.holds.as_slice() else{return Ok(None)};
            if h.phase!=3||h.identity!=scope.hold||h.ordinary.is_none()||!ordinary::admission::ancestor_manifest(&parent,scope.manifest){return Ok(None)}
            let Some(checked)=ordinary_iceberg::selected(s,&parent,h,&row.principal)? else{return Ok(None)};
            if !ordinary_iceberg::held(s,&checked.receipt)? || checked.policy.authorization_revision!=revision||
                (!audit&&!lineage::authorized(s,&parent,&acl,now,false)?) || s.exhausted{return Ok(None)}
            return Ok(Some((revision,until)));
        }
        seen.push(parent.id.clone());current=parent;
    }
    Ok(None)
}
