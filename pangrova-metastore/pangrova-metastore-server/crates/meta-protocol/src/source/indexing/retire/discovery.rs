// SPDX-License-Identifier: Apache-2.0
//! Rebuildable locator of an original dropped BM25 job, scoped to its exact frozen output root.
//! Neither the locator nor its cursor is a publication, permission or provider operation.
use super::*;
use super::super::drop_work::DropWork;
use crate::source::generation::Submission;
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Locator{pub tenant:String,pub root:Hash,pub id:build::Id,pub dropped:u64,pub original:Hash}
pub fn root_owned(s:&Submission)->Option<String>{
    if super::super::native::bm25::Graph::parse(s).is_none(){return None;}
    let j=serde_json::from_slice::<serde_json::Value>(&s.document).ok()?;
    let tenant=publication::hex(&Sha256::digest(s.tenant.as_bytes()));
    let head=format!("index-build:tenant-{}:{}:generation:{}:attempt:",&tenant[..32],s.artifact,s.generation);
    let attempt=s.job.strip_prefix(&head)?;
    if attempt.len()!=64||!attempt.bytes().all(|x|x.is_ascii_digit()||(b'a'..=b'f').contains(&x)){return None;}
    let suffix=format!("/v2/tenants/{}/artifacts/{}/attempt-{}/generation-{}",&tenant[..32],s.artifact,attempt,s.generation);
    let root=j.get("stagingUri")?.as_str()?.strip_suffix(&suffix)?;
    if !(root.starts_with("s3://")||root.starts_with("oss://")) || crate::managed::format::canonical_root(root).is_err(){return None;}
    Some(root.to_owned())
}
impl Locator{
    pub fn original(work:&DropWork,s:&Submission)->Option<Self>{
        let i=&work.drop;
        if s.tenant!=i.target.tenant||s.artifact!=publication::uuid(&i.index_id)||s.generation!=i.generation.to_string()
            ||s.job!=work.job||<[u8;32]>::from(Sha256::digest(s.canonical().ok()?))!=work.original{return None;}
        Some(Self{tenant:s.tenant.clone(),id:build::Id{index:i.index_id,generation:i.generation},dropped:work.dropped,original:work.original,
            root:Sha256::digest(root_owned(s)?.as_bytes()).into()})
    }
    pub fn prefix(g:u64,tenant:&str,root:&Hash)->Result<Vec<u8>,CodecError>{
        require_hash(root)?;let mut p=generation_prefix(g)?;p.extend([build::TAG,15]);
        framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;field(&mut p,tenant,256)?;p.extend(root);Ok(p)
    }
    pub fn point(g:u64,tenant:&str,root:&Hash,id:&build::Id)->Result<Vec<u8>,CodecError>{
        let mut p=Self::prefix(g,tenant,root)?;id.append(&mut p)?;Ok(p)
    }
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{Self::point(g,&self.tenant,&self.root,&self.id)}
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        field(p,&self.tenant,256)?;for h in [&self.root,&self.original]{require_hash(h)?;p.extend(h);}
        self.id.append(p)?;if self.dropped==0{return Err(CodecError::Bounds);}p.extend(self.dropped.to_be_bytes());Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{tenant:text(r,256)?,root:hash(r)?,original:hash(r)?,
        id:build::Id::read(r)?,dropped:r.u64()?};v.append(&mut Vec::new())?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Search{pub actor:Box<authority::Delegate>,pub after:Option<build::Id>}
impl Search{
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>8192{return Err(CodecError::Bounds);}
        let mut r=Cursor::new(raw);if r.u8()?!=2{return Err(CodecError::Kind);}
        let s=Self{actor:Box::new(authority::Delegate::read(&mut r)?),after:match r.u8()?{0=>None,1=>Some(build::Id::read(&mut r)?),_=>return Err(CodecError::Kind)}};
        let mut p=vec![2];s.actor.append(&mut p)?;p.push(u8::from(s.after.is_some()));if let Some(id)=&s.after{id.append(&mut p)?;}
        if p!=raw{return Err(CodecError::Inconsistent);}Ok(s)
    }
}

/// Read-only, post-seal audit. There is no lease-shaped field and no way to choose a URI,
/// mutate a reservation or enumerate a generation. The exact original subject must still have both grants.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Audit {pub tenant:String,pub principal:String,pub acl:u64,pub id:build::Id,pub table:[u8;16],pub original:Hash,pub manifest:Hash,
    pub rank:u16,pub coordinator:String,pub incarnation:String,pub cert:Hash,pub enrollment:u64}
impl Audit{
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        let mut r=Cursor::new(raw);if r.u8()?!=3{return Err(CodecError::Kind);}
        let v=Self{tenant:text(&mut r,256)?,principal:text(&mut r,1024)?,acl:r.u64()?,id:build::Id::read(&mut r)?,table:bytes(&mut r)?,
            original:hash(&mut r)?,manifest:hash(&mut r)?,rank:r.u16()?,coordinator:text(&mut r,512)?,incarnation:text(&mut r,256)?,cert:hash(&mut r)?,enrollment:r.u64()?};
        r.finish()?;if v.acl==0||v.enrollment==0||v.table==[0;16]||v.rank>=4096||v.principal=="*"||v.tenant=="*"{return Err(CodecError::Bounds);}
        v.id.append(&mut Vec::new())?;for h in [&v.original,&v.manifest,&v.cert]{require_hash(h)?;}Ok(v)
    }
}
