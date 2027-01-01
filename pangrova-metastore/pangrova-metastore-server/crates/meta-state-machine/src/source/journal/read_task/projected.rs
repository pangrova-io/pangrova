// SPDX-License-Identifier: Apache-2.0
//! Projected SQL is bound to the complete independently selected SDK roster, never split zero.
use super::*;
use meta_protocol::{managed::iceberg::{IcebergInput,IcebergTaskSelection,ManagedTableTarget},
    source::{acl::IcebergReadRole,indexing::{self,build::Id,publication::Mapping},publication::SourceCell}};
use std::collections::BTreeMap;

#[derive(Clone,Debug)]
pub struct Projected {
    pub spatial:bool, pub value:i64, pub sql:String, pub index:Option<(Id,u64,[u8;32])>,
}
impl Projected {
    pub fn valid(&self,r:&IcebergTaskSelection)->bool {
        if self.sql.is_empty()||self.sql.len()>1024||!self.sql.is_ascii()||self.sql.as_bytes().contains(&0)
            ||self.index.as_ref().is_some_and(|(id,epoch,h)|id.index==[0;16]||id.generation>i32::MAX as u32||*epoch==0||*h==[0;32]){return false}
        let fqn=format!("{}.{}.{}",r.catalog,r.schema,r.table);
        let canonical=self.sql.trim().strip_suffix(';').unwrap_or(self.sql.trim()).replace('='," = ");
        let parts:Vec<_>=canonical.split_ascii_whitespace().collect();
        let eq=|s:&[&str]|parts.len()==s.len()&&parts.iter().zip(s).all(|(x,y)|x.eq_ignore_ascii_case(y));
        if self.spatial {
            self.value==0&&eq(&["select","id","from",&fqn,"where","x","between","-0.5","and","0.0","and","y","between","0.0","and","0.5"])
        } else {
            eq(&["select","*","from",&fqn,"where","user_id","=",&self.value.to_string()])
        }
    }
    pub fn fingerprint(&self)->[u8;32]{
        let mut h=Sha256::new();h.update((self.sql.len() as u32).to_be_bytes());h.update(self.sql.as_bytes());h.finalize().into()
    }
}
fn frame(h:&mut Sha256,s:&str)->Option<()>{h.update(u16::try_from(s.len()).ok()?.to_be_bytes());h.update(s.as_bytes());Some(())}
fn ack(m:&Mapping,kind:u8)->Option<[u8;32]>{
    let a=m.original.as_ref()?;
    indexing::remote::requires_original(&m.artifact,a,m.size,&m.checksum).ok()?;
    let mut h=Sha256::new();h.update(b"PANGROVA-PROJECTED-INDEX-ACK-V1\0");h.update([kind]);
    frame(&mut h,&m.artifact)?;h.update([a.provider as u8]);h.update(a.scope_sha256);
    frame(&mut h,&a.object_key)?;frame(&mut h,&a.version_id)?;h.update(a.size_bytes.to_be_bytes());h.update(a.content_sha256);Some(h.finalize().into())
}

pub(super) fn authorized(cut:&mut Selected<'_,'_>, principal:&str,s:&Projected,r:&IcebergTaskSelection,
        actual:&IcebergInput,now:InstantValue,expires:InstantValue)->io::Result<Option<InstantValue>>{
    if !s.valid(r)||!r.matches_unfiltered_target(actual){return Ok(None)}
    let t=&actual.table;let root=ManagedTableTarget{tenant:t.tenant.clone(),catalog:t.catalog.clone(),
        catalog_incarnation:t.catalog_incarnation.clone(),schema:t.namespace.clone(),table:t.table.clone(),table_uuid:t.table_uuid};
    let scheme=match actual.policy.metadata.provider {meta_protocol::object::ObjectProvider::S3=>"s3",meta_protocol::object::ObjectProvider::Oss=>"oss"};
    let Some(bucket)=t.location.strip_prefix(&format!("{scheme}://")).and_then(|v|v.split_once('/')).map(|(b,_)|b) else{return Ok(None)};
    let mut members=BTreeMap::<[u8;32],String>::new();
    for m in &actual.policy.members {
        if m.role==IcebergReadRole::Delete{return Ok(None)}
        if m.role!=IcebergReadRole::Data{continue}
        if m.revision.provider!=actual.policy.metadata.provider{return Ok(None)}
        let canonical=m.canonical_reference().map_err(err)?;
        let Some(rev)=canonical.strip_suffix(&m.revision.content_sha256)else{return Ok(None)};
        let mut h=Sha256::new();h.update(b"PANGROVA-ICEBERG-SPLIT-V1\0");if frame(&mut h,&t.location).is_none(){return Ok(None)}h.update(rev);
        if members.insert(h.finalize().into(),format!("{scheme}://{bucket}/{}",m.revision.object_key)).is_some(){return Ok(None)}
    }
    if members.is_empty()||members.len()>256{return Ok(None)}
    let len=(members.len() as u16).to_be_bytes();
    let mut h=Sha256::new();h.update(b"PANGROVA-PROJECTED-DATA-V1\0");h.update(len);for hash in members.keys(){h.update(hash)}
    if <[u8;32]>::from(h.finalize())!=r.data_sha256{return Ok(None)}
    let g=cut.generation;
    let Some(binding)=crate::source::table::identity::binding(cut,&root,principal,false)? else{return Ok(None)};
    if binding.catalog_revision!=r.catalog_revision{return Ok(None)}
    let stored=cut.source(indexing::key(g,&root).map_err(err)?)?;
    let directory=match stored {None if s.index.is_none()&&!cut.exhausted=>return Ok(Some(expires)),
        Some(SourceCell::Index(d)) if d.target==root&&d.root_sha256==binding.root_sha256=>d,_=>return Ok(None)};
    let kind=if s.spatial{9}else{3};let cols:&[&str]=if s.spatial{&["x","y"]}else{&["user_id"]};
    for row in &directory.rows {
        if row.identity.dropped||row.definition.kind!=kind||row.definition.columns.as_slice()!=cols||row.definition.snapshot!=actual.snapshot {continue}
        let head=cut.source(indexing::publication::head_key(g,&row.identity.index_id).map_err(err)?)?;
        let Some(SourceCell::IndexHead(head))=head else{continue};
        if head.id.generation!=row.identity.generation{continue}
        let Some((id,epoch,expected))=&s.index else{return Ok(None)};
        if head.id!=*id{continue}
        if head.revision!=*epoch{return Ok(None)}
        let Some(SourceCell::IndexHistory(history))=cut.source(indexing::publication::history_key(g,id).map_err(err)?)? else{return Ok(None)};
        if history.head().map_err(err)?!=head||!history.intent.matches_table(t)||history.intent.snapshot!=actual.snapshot
                ||history.intent.kind!=kind||history.intent.catalog_revision!=r.catalog_revision||history.intent.files.len()!=members.len(){return Ok(None)}
        let owner=&history.intent.owner;
        let Some(SourceCell::IndexPin(pin))=cut.source(indexing::pin::key(g,id,owner).map_err(err)?)? else{return Ok(None)};
        let Some(coverage)=pin.coverage else{return Ok(None)};
        if pin.id!=*id||pin.owner!=*owner||pin.phase==indexing::pin::Phase::Reserved||coverage.roster!=r.roster_sha256||coverage.through<=now{return Ok(None)}
        let mappings:BTreeMap<_,_>=history.intent.files.iter().map(|m|(m.data.as_str(),m)).collect();
        if mappings.len()!=members.len(){return Ok(None)}
        let mut out=Sha256::new();out.update(b"PANGROVA-PROJECTED-ARTIFACTS-V1\0");out.update(len);
        for (digest,uri) in &members{
            let Some(m)=mappings.get(uri.as_str()) else{return Ok(None)};let Some(proof)=ack(m,kind) else{return Ok(None)};
            if !matches!(cut.source(indexing::custody::key(g,id,owner,m.sequence).map_err(err)?)?,Some(SourceCell::IndexArtifact(cell))
                    if cell.id==*id&&cell.owner==*owner&&cell.sealed.as_ref()==Some(m)&&cell.started.as_ref().and_then(|started|started.original.as_ref())==m.original.as_ref()){return Ok(None)}
            out.update(digest);out.update(proof);
        }
        if <[u8;32]>::from(out.finalize())!=*expected{return Ok(None)}
        return Ok((!cut.exhausted).then_some(expires.min(coverage.through)));
    }
    Ok((s.index.is_none()&&!cut.exhausted).then_some(expires))
}
