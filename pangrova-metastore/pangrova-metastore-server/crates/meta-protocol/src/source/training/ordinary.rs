// SPDX-License-Identifier: Apache-2.0
//! Original ordinary Iceberg source held by a Dataset version, not a generated reader or a write admission.
pub mod admission;
use super::{hash, prefix, require_hash, string, text, CodecError, Cursor, Hash, Key};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalRequest {
    pub owner: String,
    pub table: [u8; 16],
    pub snapshot: u64,
    pub incarnation: String,
    pub catalog_revision: u64,
    pub head_revision: u64,
    pub head: Hash,
    pub metadata: Hash,
    pub catalog: Hash,
    pub read: Hash,
}
impl OriginalRequest {
    pub(super) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.table == [0;16] || self.head_revision < 2
            || [self.snapshot, self.catalog_revision, self.head_revision].iter().any(|v| *v == 0 || *v > i64::MAX as u64) {
            return Err(CodecError::Inconsistent);
        }
        text(out, &self.owner)?;
        out.extend(self.table); out.extend(self.snapshot.to_be_bytes()); text(out, &self.incarnation)?;
        out.extend(self.catalog_revision.to_be_bytes());out.extend(self.head_revision.to_be_bytes());
        for id in [&self.head,&self.metadata,&self.catalog,&self.read] {require_hash(id)?;out.extend(id);}
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v=Self { owner:string(r)?,table:r.take(16)?.try_into().map_err(|_|CodecError::Truncated)?,
            snapshot:r.u64()?,incarnation:string(r)?,catalog_revision:r.u64()?,head_revision:r.u64()?,
            head:hash(r)?,metadata:hash(r)?,catalog:hash(r)?,read:hash(r)? };
        v.append(&mut Vec::new())?; Ok(v)
    }
}

/// The small receipts identify the exact original acceptance, not an object inventory in Raft.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub dataset: Key, pub source: String, pub original: OriginalRequest, pub identity: Hash,
    pub accepted_revision: u64, pub execution: String, pub commit: Hash, pub membership: Hash, pub journal: Hash,
}
impl Receipt {
    pub fn forward(g:u64, dataset:&Key, source:&str)->Result<Vec<u8>,CodecError> {
        let mut k=prefix(g,8)?;dataset.append(&mut k)?;text(&mut k,source)?;Ok(k)
    }
    pub fn holders(g:u64, tenant:&str, table:[u8;16], snapshot:u64)->Result<Vec<u8>,CodecError>{
        if table==[0;16] || snapshot==0 || snapshot>i64::MAX as u64 {return Err(CodecError::Bounds)}
        let mut k=prefix(g,9)?;text(&mut k,tenant)?;k.extend(table);k.extend(snapshot.to_be_bytes());Ok(k)
    }
    pub fn key(&self, g:u64, reverse:bool)->Result<Vec<u8>,CodecError>{
        if !reverse {return Self::forward(g,&self.dataset,&self.source)}
        let mut k=Self::holders(g,&self.dataset.tenant,self.original.table,self.original.snapshot)?;
        self.dataset.append(&mut k)?;text(&mut k,&self.source)?;Ok(k)
    }
    pub(super) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        let parts:Vec<_>=self.source.split('.').collect();
        if parts.len()!=3 || parts.iter().any(|n| n.trim().is_empty()||*n=="*") || self.accepted_revision==0
            || self.accepted_revision>i64::MAX as u64 {return Err(CodecError::Inconsistent)}
        self.dataset.append(p)?;text(p,&self.source)?;self.original.append(p)?;p.extend(self.accepted_revision.to_be_bytes());text(p,&self.execution)?;
        for id in [&self.identity,&self.commit,&self.membership,&self.journal]{require_hash(id)?;p.extend(id);}
        Ok(())
    }
    pub(super) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{dataset:Key::read(r)?,source:string(r)?,original:OriginalRequest::read(r)?,
            accepted_revision:r.u64()?,execution:string(r)?,identity:hash(r)?,commit:hash(r)?,membership:hash(r)?,journal:hash(r)?};
        v.append(&mut Vec::new())?;Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_positive_receipt_is_exact_and_not_generated_or_another_hold() {
        let r=OriginalRequest{owner:"dataset-source-owner".into(),table:[3;16],snapshot:902,incarnation:"catalog-instance".into(),
            catalog_revision:7,head_revision:2,head:[5;32],metadata:[6;32],catalog:[7;32],read:[8;32]};
        let mut raw=Vec::new();r.append(&mut raw).unwrap();
        assert_eq!(meta_common::digest::sha256(&raw),[223,101,183,104,191,59,145,212,137,192,229,191,241,254,223,27,110,84,226,195,200,91,93,173,14,95,22,12,232,50,37,106]);
        let mut cursor=Cursor::new(&raw);assert_eq!(OriginalRequest::read(&mut cursor).unwrap(),r);cursor.finish().unwrap();
        let mut wrong=r.clone();wrong.head_revision=1;assert!(wrong.append(&mut Vec::new()).is_err());
        let id=Key{tenant:"t".into(),catalog:"c".into(),schema:"s".into(),dataset:"d".into(),version:1};
        let mut receipt=Receipt{dataset:id,source:"raw.lab.files".into(),original:r,identity:[2;32],accepted_revision:73,
            execution:"query-id".into(),commit:[1;32],membership:[4;32],journal:[7;32]};
        let primary=receipt.key(1,false).unwrap();let held=receipt.key(1,true).unwrap();assert_ne!(primary,held);
        receipt.dataset.version=2;assert_ne!(receipt.key(1,false).unwrap(),primary);assert_ne!(receipt.key(1,true).unwrap(),held);
        receipt.original.snapshot=0;assert!(receipt.append(&mut Vec::new()).is_err());
    }
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Read {
    pub dataset:Key, pub hold:Hash, pub lease:Hash, pub manifest:Hash, pub execution:String, pub acceptance:Hash,
}
impl Read {
    pub fn validate(&self)->Result<(),CodecError>{
        self.dataset.key(1)?;
        if [&self.dataset.tenant,&self.dataset.catalog,&self.dataset.schema,&self.dataset.dataset]
            .iter().any(|s|s.trim()!=s.as_str()){return Err(CodecError::Inconsistent)}
        if crate::state::execution_owner_scope(&self.execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE{
            return Err(CodecError::Inconsistent)
        }
        for v in [&self.hold,&self.lease,&self.manifest,&self.acceptance]{require_hash(v)?;}
        Ok(())
    }
    pub fn request(&self)->Result<Hash,CodecError>{
        self.validate()?;
        let mut wire=b"DSR1".to_vec();
        self.dataset.append(&mut wire)?;wire.extend(self.manifest);
        Ok(meta_common::digest::sha256(&wire))
    }
}
