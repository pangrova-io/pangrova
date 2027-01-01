// SPDX-License-Identifier: Apache-2.0
//! Original signed physical selection for a restricted SQL task. The permission
//! to perform physical IO exists only after a Worker verifies the admitted
//! plan, the live dispatch and the same positive protected source selection.
use super::*;
use crate::object::ImmutableObjectRef;
use crate::source::acl::LanceProtectedPolicy;
pub const MAX_EVIDENCE: usize=96*1024;
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Selection {
    pub source:SourceIdentity,
    pub revision:u64, pub version:u64, pub head_revision:u64,
    pub policy:Hash, pub fingerprint:Hash, pub manifest:Hash,
    pub plan:Hash, pub split:Hash,
    /// 1: stable ordinary SQL rows, 2: protected scalar-only projection of an accepted Blob table.
    pub mode:u8,
}
impl Selection{
    pub fn canonical(&self)->Result<Vec<u8>,CodecError>{
        if !matches!(self.mode,1|2) || ![self.revision,self.version,self.head_revision].iter().all(|n|(1..=i64::MAX as u64).contains(n))
            || self.version>=self.head_revision || self.mode==1 && !self.source.dataset_uri.starts_with("s3://")
        {return Err(CodecError::Inconsistent);}
        let mut p=b"PLT1".to_vec();p.push(self.mode);self.source.append(&mut p)?;
        for n in [self.revision,self.version,self.head_revision]{p.extend(n.to_be_bytes());}
        for h in [self.policy,self.fingerprint,self.manifest,self.plan,self.split]{require_hash(&h)?;p.extend(h);}
        if p.len()>1800 {return Err(CodecError::Bounds);}Ok(p)
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>1800{return Err(CodecError::Bounds);}
        let mut r=Cursor::new(raw);
        if r.take(4)?!=b"PLT1"{return Err(CodecError::Inconsistent);}
        let v=Self{mode:r.u8()?,source:SourceIdentity::read(&mut r)?,revision:r.u64()?,version:r.u64()?,head_revision:r.u64()?,
            policy:hash(&mut r)?,fingerprint:hash(&mut r)?,manifest:hash(&mut r)?,plan:hash(&mut r)?,split:hash(&mut r)?};
        r.finish()?;if v.canonical()?!=raw{return Err(CodecError::Inconsistent);}Ok(v)
    }
    /// Ordinary readers get only the original elected exact DATA for this
    /// version. A Blob projection gets no raw extent pack or media receipts.
    pub fn worker_input(&self,policy:&LanceProtectedPolicy, manifest:&ImmutableObjectRef, files:&[ImmutableObjectRef])->Result<Vec<u8>,CodecError>{
        if policy.digest()?!=self.policy || policy.source!=self.source || policy.original_is_blob!=(self.mode==2)
            || self.revision<=policy.expected_authorization_revision || manifest.content_sha256!=self.manifest
            || self.mode!=1 || files.is_empty() || files.len()>256 {return Err(CodecError::Inconsistent);}
        let mut p=b"PLW1".to_vec();framed(&mut p,&self.canonical()?)?;framed(&mut p,&policy.canonical()?)?;
        let data=self.source.source_object_key("data")?;
        let prefix=data.strip_suffix("data").ok_or(CodecError::Inconsistent)?;
        let mut keys=std::collections::BTreeSet::new();
        let mut put=|p:&mut Vec<u8>,v:&ImmutableObjectRef,is_data:bool|->Result<(),CodecError>{
            let rest=v.object_key.strip_prefix(prefix).ok_or(CodecError::Inconsistent)?;
            if v.provider!=self.source.provider() || v.scope_sha256!=self.source.exact_storage_scope_sha256 || v.content_sha256==[0;32]
                || !keys.insert(v.object_key.clone()) || self.source.source_object_key(rest)?!=v.object_key
                || is_data && (!rest.starts_with("data/") || !rest.ends_with(".lance"))
                || !is_data && !rest.ends_with(".manifest") {return Err(CodecError::Inconsistent);}
            v.append(p,64*1024*1024)?;
            if p.len()>MAX_EVIDENCE{return Err(CodecError::Bounds);}Ok(())
        };
        put(&mut p,manifest,false)?;p.extend((files.len() as u16).to_be_bytes());
        for f in files{put(&mut p,f,true)?;}Ok(p)
    }
    /// For scalar projection of a protected Blob, only the original observer
    /// response may identify the ordinary Lance DATA. The extent pack is not
    /// an input of this permission. A Worker may not turn it into a range read.
    pub fn blob_input(&self,p:&LanceProtectedPolicy,m:&ImmutableObjectRef,history:&[(Hash,Hash,ImmutableObjectRef)])->Result<Vec<u8>,CodecError>{
        if self.mode!=2 || !p.original_is_blob || p.source!=self.source || p.digest()?!=self.policy
            || self.revision<=p.expected_authorization_revision || m.provider!=self.source.provider()
            || m.scope_sha256!=self.source.exact_storage_scope_sha256 || m.content_sha256!=self.manifest
            || m.object_key!=self.source.source_object_key(&format!("_pangrova/prepared/{}.manifest",crate::source::publication::hex(&self.fingerprint)))?
            || history.is_empty() || history.len()>64 || history.len() as u64!=self.version
            || !history.last().is_some_and(|(fp,sha,_)| *fp==self.fingerprint && *sha==self.manifest)
        {return Err(CodecError::Inconsistent);}
        let mut out=b"PLW2".to_vec();framed(&mut out,&self.canonical()?)?;framed(&mut out,&p.canonical()?)?;
        append_history(&mut out,m,history)?;
        Ok(out)
    }
}

/// The issuer has already checked the task purpose and the original sealed source chain.
pub(super) fn append_history(out:&mut Vec<u8>,m:&ImmutableObjectRef,history:&[(Hash,Hash,ImmutableObjectRef)])->Result<(),CodecError>{
        m.append(out,8*1024*1024)?;out.extend((history.len() as u16).to_be_bytes());
        let mut keys=std::collections::BTreeSet::new();let mut bytes=0u64;
        for (fp,sha,frame) in history {
            require_hash(fp)?;require_hash(sha)?;
            if frame==m || !keys.insert(*fp) {return Err(CodecError::Inconsistent);}
            out.extend(fp);out.extend(sha);frame.append(out,400*1024)?;
            bytes=bytes.checked_add(frame.size_bytes as u64).ok_or(CodecError::Bounds)?;
            if out.len()>MAX_EVIDENCE || bytes>8*1024*1024 {return Err(CodecError::Bounds);}
        }
        Ok(())
}
