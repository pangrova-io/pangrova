// SPDX-License-Identifier: Apache-2.0
//! One authorized root-scoped locator per ReadIndex; no provider access and no physical locations are returned.
use super::*;
use meta_protocol::{root::genesis::{RootGenesisCommitment,ROOT_GENESIS_KEY},source::{
    generation::{self as gen,Record},indexing::{self,drop_work::DropWork,retire::{discovery::{Locator,Search},Cell,Coordinates}}}};
use sha2::{Digest,Sha256};
pub(super) fn page(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,cert:[u8;32],q:&Search,now:InstantValue,
    crypto:&rustls::crypto::CryptoProvider)->io::Result<Option<Vec<u8>>>{
    let a=&q.actor;
    if a.certificate!=cert||s.coordinator_owner_purpose(cert,a.enrollment,&a.coordinator,&a.incarnation,route,now,CoordinatorPurpose::NewQuery)?.is_none(){return Ok(None);}
    let Some((policy,_))=crate::source::selected_source_policy(s,route,now,crypto)? else{return Ok(None);};
    let Some(raw)=s.get_family(Family::HardState,ROOT_GENESIS_KEY.to_vec())? else{return Ok(None);};
    let root=RootGenesisCommitment::decode(&raw).map_err(err)?;
    if root.retention_released.as_ref().is_none_or(|x|!x.released_at.at_or_before(s.applied))
        ||a.verify_current(route,cert,now,&policy,root.operator_signer_sha256,crypto).is_err(){return Ok(None);}
    let g=s.generation;let scope:[u8;32]=Sha256::digest(a.root.as_bytes()).into();
    let prefix=Locator::prefix(g,&a.tenant,&scope).map_err(err)?;
    let after=q.after.as_ref().map(|id|Locator::point(g,&a.tenant,&scope,id)).transpose().map_err(err)?;
    let mut last=None;let mut result=Vec::new();
    let complete=s.table_range_after::<SourceCell>(&prefix,after.as_deref(),1,|s,page|{
        for (cut,source) in page.rows {
            let SourceCell::IndexNativeDropLocator(loc)=source else{return Err(err("foreign drop discovery locator"));};
            if loc.root!=scope||loc.tenant!=a.tenant||loc.dropped!=cut{return Err(err("drop escaped signed output root"));}
            last=Some(loc.id.clone());
            let Some((dropped,SourceCell::IndexNativeDrop(work)))=s.table_cell::<SourceCell>(
                DropWork::key_for(g,&a.tenant,&loc.id).map_err(err)?)? else{return Err(err("missing original DROP"));};
            if dropped!=cut||work.discovery_scope!=Some(scope)||work.original!=loc.original{return Err(err("changed original DROP"));}
            let d=&work.drop;
            let Some((issued,SourceCell::IndexNativeBinding(b)))=s.table_cell::<SourceCell>(DropWork::binding_key(g,d).map_err(err)?)? else{return Err(err("missing native issuance"));};
            let Some(SourceCell::Index(dir))=s.source(indexing::key(g,&d.target).map_err(err)?)? else{return Err(err("missing native directory"));};
            if issued!=work.issued||!work.matches(&b,&dir)||d.target.tenant!=a.tenant{return Err(err("unmatched original DROP"));}
            let Some(table)=crate::source::table::identity::binding(s,&d.target,&d.principal,true)? else{continue;};
            if table.root_sha256!=b.root||table.catalog_revision!=d.catalog_revision{continue;}
            let Some(AclCell::AuthorizationRevision(acl))=s.acl(AclIdentity::AuthorizationRevision)? else{continue;};
            let Some(data)=crate::source::generation::original(s,&a.tenant,&work.job)? else{continue;};
            let sub=gen::Submission::decode(&data).map_err(err)?;
            if Locator::original(&work,&sub).as_ref()!=Some(loc.as_ref())||!b.matches(&sub).map_err(err)?||!a.contains(&sub)
                ||!crate::source::apply::generation::permits(s,&sub)?{continue;}
            let Some((published,SourceCell::Generation(p)))=s.table_cell::<SourceCell>(gen::evidence::publication_key(g,&a.tenant,&work.job).map_err(err)?)? else{continue;};
            let Record::Published(v)=p.record else{continue;};
            if !(issued<published&&published<cut)||p.binding.digest!=work.original||p.binding.tenant!=a.tenant||p.binding.job!=work.job||v.at>work.at{continue;}
            let c=Coordinates{tenant:a.tenant.clone(),id:loc.id.clone(),drop:cut,issued,published,original:b.digest,manifest:v.manifest,transcript:v.reports};
            if let Some(cached)=s.source(Cell::slot_key(g,&c,None).map_err(err)?)? {
                match cached {SourceCell::IndexNativeRetirement(r)=>match r.row {Cell::Progress(progress) if progress.coordinates==c=>{
                    if progress.seal.is_some(){continue;}},_=>return Err(err("invalid retirement cursor"))},_=>return Err(err("wrong retirement progress"))}
            }
            result.extend(d.target.table_uuid);result.extend(loc.id.index);result.extend(loc.id.generation.to_be_bytes());
            result.extend(cut.to_be_bytes());result.extend(work.original);result.extend(v.manifest);result.extend(acl.to_be_bytes());
            let principal=d.principal.as_bytes();result.extend(u16::try_from(principal.len()).map_err(err)?.to_be_bytes());result.extend(principal);
        }Ok(())
    })?;
    if s.exhausted{return Ok(None);}
    let mut out=vec![3,u8::from(!complete)];if !complete{let last=last.ok_or_else(||err("incomplete retirement discovery"))?;out.extend(last.index);out.extend(last.generation.to_be_bytes());}
    out.push(u8::from(!result.is_empty()));out.extend(result);Ok(Some(out))
}
