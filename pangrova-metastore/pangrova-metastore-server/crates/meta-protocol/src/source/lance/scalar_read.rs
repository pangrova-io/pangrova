// SPDX-License-Identifier: Apache-2.0
//! An original foreground SQL's scalar metadata decision. Contains no DATA member or read grant.
use super::*;


#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Owner { pub query:String, pub accepted:Hash, pub version:u64 }
impl Owner {
    pub fn valid(&self)->bool {
        crate::state::execution_owner_scope(&self.query).is_ok() && self.accepted!=[0;32]
            && self.version<=i64::MAX as u64
    }
}
pub enum Decision { Ordinary(Vec<u8>), Protected(Hash) }
/// Binds the direct read and Worker recheck to the same committed original, independently of a write-time quality rule.
pub fn pin(q:&Owner, principal:&str, revision:u64, decl:&Declaration, h:&SourceHead)->Result<Vec<u8>,CodecError> {
    let root=h.ordinary.as_ref().ok_or(CodecError::Inconsistent)?;
    if !q.valid() || principal.is_empty() || revision==0 || revision>i64::MAX as u64
        || (q.version!=0 && q.version!=h.version) || h.version==0 || h.version.checked_add(1)!=Some(h.head_revision)
        || h.accepted.is_some() || decl.source!=h.source || decl.schema_sha256!=h.schema_sha256
        || !h.source.dataset_uri.starts_with("s3://") || h.source.provider()!=root.manifest.provider
        || root.manifest.scope_sha256!=h.source.exact_storage_scope_sha256
        || root.manifest.object_key!=h.source.source_object_key(&format!("_pangrova/prepared/{}.manifest",crate::source::publication::hex(&root.fingerprint)))? {
        return Err(CodecError::Inconsistent);
    }
    let mut p=b"LSP1".to_vec();h.source.append(&mut p)?;framed(&mut p,q.query.as_bytes())?;framed(&mut p,principal.as_bytes())?;
    for n in [revision,h.version,h.head_revision,h.rows]{p.extend(n.to_be_bytes())}
    for hash in [q.accepted,decl.declaration_sha256,decl.schema_sha256,root.fingerprint,root.payload_sha256] {
        require_hash(&hash)?;p.extend(hash);
    }
    root.manifest.append(&mut p,8*1024*1024)?;
    if p.len()>8192{return Err(CodecError::Bounds);}Ok(p)
}

/// Independently-signed stage of the original unrestricted SQL; never a policy token, write, maintenance or external dataset.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Task {
    pub source:SourceIdentity,pub revision:u64,pub version:u64,pub head_revision:u64,
    pub pin:Hash,pub fingerprint:Hash,pub manifest:Hash,pub plan:Hash,pub roster:Hash,
}
impl Task {
    pub fn canonical(&self)->Result<Vec<u8>,CodecError>{
        if self.revision==0 || self.revision>i64::MAX as u64 || !(1..=256).contains(&self.version)
            || self.version+1!=self.head_revision || !self.source.dataset_uri.starts_with("s3://"){return Err(CodecError::Inconsistent);}
        let mut p=b"LST1".to_vec();self.source.append(&mut p)?;
        for n in [self.revision,self.version,self.head_revision]{p.extend(n.to_be_bytes());}
        for h in [self.pin,self.fingerprint,self.manifest,self.plan,self.roster]{require_hash(&h)?;p.extend(h);}
        if p.len()>1800{return Err(CodecError::Bounds);}Ok(p)
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>1800{return Err(CodecError::Bounds);}let mut r=Cursor::new(raw);
        if r.take(4)?!=b"LST1"{return Err(CodecError::Inconsistent);}
        let v=Self{source:SourceIdentity::read(&mut r)?,revision:r.u64()?,version:r.u64()?,head_revision:r.u64()?,
            pin:hash(&mut r)?,fingerprint:hash(&mut r)?,manifest:hash(&mut r)?,plan:hash(&mut r)?,roster:hash(&mut r)?};
        r.finish()?;if v.canonical()?!=raw{return Err(CodecError::Inconsistent);}Ok(v)
    }
    pub fn worker(&self,head:&SourceHead,files:&[crate::object::ImmutableObjectRef])->Result<Vec<u8>,CodecError>{
        let original=head.ordinary.as_ref().ok_or(CodecError::Inconsistent)?;
        if self.source!=head.source || self.version!=head.version || self.head_revision!=head.head_revision
            || self.fingerprint!=original.fingerprint || self.manifest!=original.manifest.content_sha256 || head.accepted.is_some()
            || (files.is_empty() && head.rows!=0) || files.len()>256 {return Err(CodecError::Inconsistent);}
        let mut out=b"LSW1".to_vec();framed(&mut out,&self.canonical()?)?;out.extend(head.rows.to_be_bytes());
        original.manifest.append(&mut out,8*1024*1024)?;out.extend((files.len() as u16).to_be_bytes());
        let prefix=self.source.source_object_key("data")?+"/";let mut seen=std::collections::BTreeSet::new();
        for file in files {
            let tail=file.object_key.strip_prefix(&prefix).ok_or(CodecError::Inconsistent)?;
            if !tail.ends_with(".lance") || self.source.source_object_key(&format!("data/{tail}"))?!=file.object_key
                || file.scope_sha256!=self.source.exact_storage_scope_sha256 || file.provider!=self.source.provider()
                || !seen.insert(&file.object_key){return Err(CodecError::Inconsistent);}
            file.append(&mut out,64*1024*1024)?;if out.len()>96*1024{return Err(CodecError::Bounds);}
        }
        Ok(out)
    }
}
