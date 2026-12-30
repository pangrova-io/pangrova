// SPDX-License-Identifier: Apache-2.0
//! Original ordinary Dataset SDK scan. A sealed split is not a grant for any other SQL or Scan.
use super::*;
pub const MARKER:&[u8]=b"\xffDSS";
pub const WINDOW:&[u8]=b"dataset-ordinary-snapshot/v1";
pub const MAX:usize=1536;

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Task {
    pub dataset:Key, pub hold:Hash, pub lease:Hash, pub manifest:Hash, pub table:[u8;16],
    pub version:u64, pub head_revision:u64, pub head:Hash, pub membership:Hash,
    pub metadata:Hash, pub original_plan:Hash, pub physical_plan:Hash, pub split:Hash, pub inventory:Hash
}
impl Task{
    pub fn canonical(&self)->Result<Vec<u8>,CodecError>{
        if self.table==[0;16] || self.version==0 || self.version>i64::MAX as u64 || self.head_revision<2
            || self.head_revision>i64::MAX as u64{return Err(CodecError::Bounds)}
        let mut p=b"DSS1".to_vec(); self.dataset.append(&mut p)?;
        for id in [&self.hold,&self.lease,&self.manifest]{require_hash(id)?;p.extend(id)}
        p.extend(self.table);p.extend(self.version.to_be_bytes());p.extend(self.head_revision.to_be_bytes());
        for id in [&self.head,&self.membership,&self.metadata,&self.original_plan,&self.physical_plan,&self.split,&self.inventory]{require_hash(id)?;p.extend(id)}
        if p.len()>MAX{return Err(CodecError::Bounds)} Ok(p)
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>MAX || raw.get(..4)!=Some(b"DSS1"){return Err(CodecError::Bounds)}
        let mut r=Cursor::new(&raw[4..]);let x=Self{dataset:Key::read(&mut r)?,hold:hash(&mut r)?,lease:hash(&mut r)?,manifest:hash(&mut r)?,
            table:r.take(16)?.try_into().map_err(|_|CodecError::Truncated)?,version:r.u64()?,head_revision:r.u64()?,head:hash(&mut r)?,
            membership:hash(&mut r)?,metadata:hash(&mut r)?,original_plan:hash(&mut r)?,physical_plan:hash(&mut r)?,split:hash(&mut r)?,inventory:hash(&mut r)?};
        r.finish()?;if x.canonical()?!=raw{return Err(CodecError::NonCanonical)} Ok(x)
    }
    pub fn scope(&self,execution:&str,acceptance:Hash)->Read {
        Read { dataset:self.dataset.clone(),hold:self.hold,lease:self.lease,manifest:self.manifest,execution:execution.to_owned(),acceptance }
    }
}

#[cfg(test)]
mod tests{
 use super::*;
 #[test] fn ordinary_scan_signed_source_matches_java_and_rejects_substituted_or_trailing_frames(){
    let t=Task{dataset:Key{tenant:"tenant".into(),catalog:"training".into(),schema:"public".into(),dataset:"labels".into(),version:3},
        hold:[1;32],lease:[2;32],manifest:[3;32],table:[4;16],version:47,head_revision:2,head:[5;32],
        membership:[6;32],metadata:[7;32],original_plan:[8;32],physical_plan:[9;32],split:[10;32],inventory:[11;32]};
    let raw=t.canonical().unwrap();
    assert_eq!(meta_common::digest::sha256(&raw).iter().map(|b|format!("{b:02x}")).collect::<String>(),"8d447f24e983c4288369d368cee33974a1ae892bd814af07ca688308c3494366");
    assert_eq!(Task::decode(&raw).unwrap(),t);let mut bad=raw.clone();bad.push(0);assert!(Task::decode(&bad).is_err());
    assert!(Task::decode(&raw[..raw.len()-1]).is_err());let mut other=t.clone();other.head_revision=1;assert!(other.canonical().is_err());
    other=t.clone();other.lease=[0;32];assert!(other.canonical().is_err());other=t.clone();other.physical_plan=[0;32];assert!(other.canonical().is_err());
 }
}
