// SPDX-License-Identifier: Apache-2.0
//! Foreground SQL planning evidence. Only a separately approved task may open DATA.
use super::*;

#[cfg(test)]
mod tests;


#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Owner {
    pub query: String,
    pub accepted: Hash,
    pub version: u64,
    /// Exact S3 manifest discovery only. This does not authorize a Worker task.
    pub partition_closure: bool,
}
impl Owner {
    pub fn valid(&self)->bool {
        crate::state::execution_owner_scope(&self.query).is_ok() && self.accepted!=[0;32]
            && self.version<=i64::MAX as u64
            && (!self.partition_closure || (1..=256).contains(&self.version))
    }
}
pub enum Decision {
    Ordinary(Vec<u8>),
    Protected(Hash),
    Indexed(Vec<u8>),
    PartitionClosure { pin: Vec<u8>, members: u64, digest: Hash },
}

/// The observer's one published B-tree segment and its complete native membership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    field: u32,
    data: u32,
    indexes: u32,
    membership: Hash,
}

impl Index {
    pub fn new(source: &SourceIdentity, files: &[crate::object::ImmutableObjectRef],
               field: u32, data: usize) -> Option<Self> {
        let indexes = files.len().checked_sub(data)?;
        if !source.dataset_uri.starts_with("oss://") || field > i32::MAX as u32
            || !(1..=256).contains(&data) || !(1..=8).contains(&indexes) {
            return None;
        }
        let marker = source.source_object_key("data").ok()?;
        let prefix = marker.strip_suffix("data")?;
        let mut objects = std::collections::BTreeMap::new();
        let mut directory = None;
        for (ordinal, file) in files.iter().enumerate() {
            let path = file.object_key.strip_prefix(prefix)?;
            if ordinal < data {
                if !path.starts_with("data/") || !path.ends_with(".lance") { return None; }
            } else {
                let (segment, name) = path.strip_prefix("_indices/")?.split_once('/')?;
                if segment.is_empty() || name.is_empty() || name.contains('/')
                    || directory.replace(segment).is_some_and(|d| d != segment) { return None; }
            }
            file.validate(8 * 1024 * 1024).ok()?;
            if objects.insert(path.to_owned(), file.clone()).is_some() { return None; }
        }
        Some(Self { field, data: data as u32, indexes: indexes as u32,
            membership: super::official_btree::membership(source, &objects)? })
    }

    fn append(&self, bytes: &mut Vec<u8>) {
        for n in [self.field, self.data, self.indexes] { bytes.extend(n.to_be_bytes()); }
    }
}

/// Binds the direct read and Worker recheck to the same committed original, independently of a write-time quality rule.
pub fn pin(q:&Owner, principal:&str, revision:u64, decl:&Declaration, h:&SourceHead)->Result<Vec<u8>,CodecError> {
    selection(q, principal, revision, decl, h, None)
}

pub fn selection(q:&Owner, principal:&str, revision:u64, decl:&Declaration, h:&SourceHead,
        index: Option<&Index>)->Result<Vec<u8>,CodecError> {
    let root=h.ordinary.as_ref().ok_or(CodecError::Inconsistent)?;
    if !q.valid() || q.partition_closure && index.is_some() || principal.is_empty() || revision==0 || revision>i64::MAX as u64
        || (q.version!=0 && q.version!=h.version) || h.version==0 || h.version.checked_add(1)!=Some(h.head_revision)
        || h.accepted.is_some() || decl.source!=h.source || decl.schema_sha256!=h.schema_sha256
        || !h.source.dataset_uri.starts_with(if index.is_some() { "oss://" } else { "s3://" })
        || index.is_some() && (!(2..=256).contains(&h.version) || h.rows == 0)
        || h.source.provider()!=root.manifest.provider
        || root.manifest.scope_sha256!=h.source.exact_storage_scope_sha256
        || root.manifest.object_key!=h.source.source_object_key(&format!("_pangrova/prepared/{}.manifest",crate::source::publication::hex(&root.fingerprint)))? {
        return Err(CodecError::Inconsistent);
    }
    let mut p=(if index.is_some() { b"LBP1" } else { b"LSP1" }).to_vec();
    h.source.append(&mut p)?;framed(&mut p,q.query.as_bytes())?;framed(&mut p,principal.as_bytes())?;
    for n in [revision,h.version,h.head_revision,h.rows]{p.extend(n.to_be_bytes())}
    for hash in [q.accepted,decl.declaration_sha256,decl.schema_sha256,root.fingerprint,root.payload_sha256] {
        require_hash(&hash)?;p.extend(hash);
    }
    root.manifest.append(&mut p,8*1024*1024)?;
    if let Some(index) = index { index.append(&mut p); p.extend(index.membership); }
    if p.len()>8192{return Err(CodecError::Bounds);}Ok(p)
}

/// Independently-signed stage of the original unrestricted SQL; never a policy token, write, maintenance or external dataset.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Task {
    pub source:SourceIdentity,pub revision:u64,pub version:u64,pub head_revision:u64,
    pub pin:Hash,pub fingerprint:Hash,pub manifest:Hash,pub plan:Hash,pub roster:Hash,
}
impl Task {
    pub fn indexed(&self) -> bool { self.source.dataset_uri.starts_with("oss://") }
    pub fn canonical(&self)->Result<Vec<u8>,CodecError>{
        if self.revision==0 || self.revision>i64::MAX as u64 || !(1..=256).contains(&self.version)
            || self.version+1!=self.head_revision || !(self.source.dataset_uri.starts_with("s3://")
                || self.indexed() && self.version >= 2){return Err(CodecError::Inconsistent);}
        let mut p=(if self.indexed() { b"LBT1" } else { b"LST1" }).to_vec();
        self.source.append(&mut p)?;
        for n in [self.revision,self.version,self.head_revision]{p.extend(n.to_be_bytes());}
        for h in [self.pin,self.fingerprint,self.manifest,self.plan,self.roster]{require_hash(&h)?;p.extend(h);}
        if p.len()>1800{return Err(CodecError::Bounds);}Ok(p)
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>1800{return Err(CodecError::Bounds);}let mut r=Cursor::new(raw);
        let tag = r.take(4)?;
        if tag != b"LST1" && tag != b"LBT1" {return Err(CodecError::Inconsistent);}
        let v=Self{source:SourceIdentity::read(&mut r)?,revision:r.u64()?,version:r.u64()?,head_revision:r.u64()?,
            pin:hash(&mut r)?,fingerprint:hash(&mut r)?,manifest:hash(&mut r)?,plan:hash(&mut r)?,roster:hash(&mut r)?};
        r.finish()?;if v.canonical()?!=raw{return Err(CodecError::Inconsistent);}Ok(v)
    }
    pub fn worker(&self,head:&SourceHead,files:&[crate::object::ImmutableObjectRef])->Result<Vec<u8>,CodecError>{
        self.worker_selection(head, files, None)
    }
    pub fn worker_selection(&self,head:&SourceHead,files:&[crate::object::ImmutableObjectRef],
            index:Option<&Index>)->Result<Vec<u8>,CodecError>{
        let original=head.ordinary.as_ref().ok_or(CodecError::Inconsistent)?;
        if self.source!=head.source || self.version!=head.version || self.head_revision!=head.head_revision
            || self.fingerprint!=original.fingerprint || self.manifest!=original.manifest.content_sha256 || head.accepted.is_some()
            || self.indexed()!=index.is_some() || (files.is_empty() && head.rows!=0)
            || files.len()>(if self.indexed(){264}else{256}) {return Err(CodecError::Inconsistent);}
        let mut out=(if self.indexed(){b"LBW1"}else{b"LSW1"}).to_vec();
        framed(&mut out,&self.canonical()?)?;out.extend(head.rows.to_be_bytes());
        original.manifest.append(&mut out,8*1024*1024)?;out.extend((files.len() as u16).to_be_bytes());
        if let Some(index) = index {
            if head.rows == 0 || Index::new(&self.source, files, index.field, index.data as usize).as_ref() != Some(index) {
                return Err(CodecError::Inconsistent);
            }
            for file in files {
                file.append(&mut out,8*1024*1024)?;
                if out.len()>96*1024-12 {return Err(CodecError::Bounds);}
            }
            index.append(&mut out);
            return Ok(out);
        }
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
