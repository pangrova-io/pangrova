// SPDX-License-Identifier: Apache-2.0
//! Signed prepared Dataset Flight input. This is a DAG task, not a REST control ticket.
use super::*;
use crate::source::training::Key;
pub const MARKER: &[u8] = b"\xffDBF";
pub const WINDOW: &[u8] = b"dataset-blob-flight/v1";
pub const MAX_BYTES: usize = 1536;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Selection {
    pub dataset: Key, pub hold: Hash, pub lease: Hash, pub catalog_revision: u64,
    pub table: [u8;16], pub version: u64, pub field: u32, pub name: String,
    pub dataset_manifest: Hash, pub membership: Hash, pub manifest: Hash,
    pub scope: Hash, pub detail: Hash, pub release: Hash, pub inventory: Hash,
    pub row:u64, pub offset:u64, pub length:u32,
}
impl Selection {
    pub fn canonical(&self)->Result<Vec<u8>, CodecError>{
        if [&self.dataset.tenant,&self.dataset.catalog,&self.dataset.schema,&self.dataset.dataset].iter().any(|id|id.trim()!=id.as_str())
            || self.row>i64::MAX as u64 || self.length>i32::MAX as u32 || self.offset>i64::MAX as u64-u64::from(self.length)
            || !(1..=i64::MAX as u64).contains(&self.version) || !(1..=i64::MAX as u64).contains(&self.catalog_revision)
            || self.table==[0;16] || !(1..=i32::MAX as u32).contains(&self.field) || self.name.is_empty() || self.name.len()>256
            || self.name=="*" || self.name.trim()!=self.name || self.name.chars().any(char::is_control){return Err(CodecError::Bounds);}
        let mut p=b"DBF1".to_vec();self.dataset.append(&mut p)?;
        for h in [&self.hold,&self.lease]{require_hash(h)?;p.extend(h);}
        p.extend(self.catalog_revision.to_be_bytes());p.extend(self.table);p.extend(self.version.to_be_bytes());
        p.extend(self.field.to_be_bytes());framed(&mut p,self.name.as_bytes())?;
        for h in [&self.dataset_manifest,&self.membership,&self.manifest,&self.scope,&self.detail,&self.release,&self.inventory]{
            require_hash(h)?;p.extend(h);
        }
        p.extend(self.row.to_be_bytes());p.extend(self.offset.to_be_bytes());p.extend(self.length.to_be_bytes());
        if p.len()>MAX_BYTES{return Err(CodecError::Bounds);}Ok(p)
    }
    pub fn request_fingerprint(&self)->Result<Hash,CodecError>{
        let mut p=b"DFR1".to_vec();self.dataset.append(&mut p)?;p.extend(self.dataset_manifest);framed(&mut p,self.name.as_bytes())?;
        p.extend(self.row.to_be_bytes());p.extend(self.offset.to_be_bytes());p.extend(self.length.to_be_bytes());Ok(meta_common::digest::sha256(&p))
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>MAX_BYTES{return Err(CodecError::Bounds);}
        let mut r=Cursor::new(raw);if r.take(4)?!=b"DBF1"{return Err(CodecError::Kind);}
        let v=Self{dataset:Key::read(&mut r)?,hold:hash(&mut r)?,lease:hash(&mut r)?,catalog_revision:r.u64()?,
            table:r.take(16)?.try_into().map_err(|_|CodecError::Bounds)?,version:r.u64()?,field:r.u32()?,
            name:String::from_utf8(read_frame(&mut r,256)?).map_err(|_|CodecError::Utf8)?,
            dataset_manifest:hash(&mut r)?,membership:hash(&mut r)?,manifest:hash(&mut r)?,scope:hash(&mut r)?,
            detail:hash(&mut r)?,release:hash(&mut r)?,inventory:hash(&mut r)?,row:r.u64()?,offset:r.u64()?,length:r.u32()?};
        r.finish()?;if v.canonical()?!=raw{return Err(CodecError::NonCanonical);}Ok(v)
    }
}

#[cfg(test)]
mod tests{
 use super::*;
 #[test] fn only_one_complete_original_dag_selection(){
    let v=Selection{dataset:Key{tenant:"tenant".into(),catalog:"training".into(),schema:"public".into(),dataset:"frames".into(),version:3},
        hold:[1;32],lease:[2;32],catalog_revision:4,table:[5;16],version:6,field:1,name:"payload".into(),dataset_manifest:[6;32],
        membership:[7;32],manifest:[8;32],scope:[9;32],detail:[10;32],release:[11;32],inventory:[12;32],row:7,offset:13,length:32};
    let hex=v.request_fingerprint().unwrap().iter().map(|b| format!("{b:02x}")).collect::<String>();
    assert_eq!(hex,"49c2313d57b83556a185ef256c88549194a40626bc3425ada913bf39ddca4b33");
    let mut changed=v.clone();changed.offset+=1;assert_ne!(changed.request_fingerprint().unwrap(),v.request_fingerprint().unwrap());
    let raw=v.canonical().unwrap();assert_eq!(Selection::decode(&raw).unwrap(),v);
    for n in [0,4,raw.len()-1]{assert!(Selection::decode(&raw[..n]).is_err());}
    let mut extra=raw.clone();extra.push(0);assert!(Selection::decode(&extra).is_err());
    for n in 0..6{let mut wrong=v.clone();match n{0=>wrong.hold=[0;32],1=>wrong.lease=[0;32],2=>wrong.field=0,
      3=>wrong.manifest=[0;32],4=>wrong.detail=[0;32],_=>wrong.inventory=[0;32]};assert!(wrong.canonical().is_err());}
 }
}
