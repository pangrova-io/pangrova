// SPDX-License-Identifier: Apache-2.0
//! Original FULL output window binds the signed actual source and exact
//! elected writer. Empty SDK declarations have a distinct purpose and proof.
use super::*;
use crate::index::Hash;
use sha2::{Digest,Sha256};

pub const NATIVE_FULL_WINDOW_PREFIX:&[u8]=b"materialization-native-full/v1/";
pub const EMPTY_FULL_WINDOW_PREFIX:&[u8]=b"materialization-empty-full/v1/";

#[derive(Clone,Debug)]
pub struct FullTaskWindowSelection{
    pub empty:bool,
    pub source_sha256:Hash,
    pub writer_binding_sha256:Hash,
    pub signed_approval_sha256:Hash,
    pub signed_roster_sha256:Hash,
}
impl FullTaskWindowSelection{
    pub fn valid(&self)->bool{
        [self.source_sha256,self.writer_binding_sha256,self.signed_approval_sha256,self.signed_roster_sha256]
            .iter().all(|h|require_hash(h).is_ok())
    }
}

pub fn full_source_sha256(empty:bool,uuid:[u8;16],head_revision:u64,snapshot:u64,head:Hash,proof:Hash)->Result<Hash,CodecError>{
    if uuid==[0;16]||head_revision==0||empty!=(snapshot==0)||empty&&head_revision!=1{return Err(CodecError::Inconsistent)}
    require_hash(&head)?;require_hash(&proof)?;
    let mut sha=Sha256::new();sha.update(b"PANGROVA-META-MATERIALIZATION-FULL-SOURCE-WINDOW-V17\0");
    sha.update([if empty{2}else{1}]);sha.update(uuid);sha.update(head_revision.to_be_bytes());sha.update(snapshot.to_be_bytes());
    sha.update(head);sha.update(proof);Ok(sha.finalize().into())
}

pub fn full_writer_binding(empty:bool,reservation:Hash,output:Hash,authorization:Hash,source:Hash)->Result<Hash,CodecError>{
    let mut sha=Sha256::new();sha.update(b"PANGROVA-META-MATERIALIZATION-FULL-WRITER-BINDING-V17\0");sha.update([if empty{2}else{1}]);
    for digest in [reservation,output,authorization,source]{require_hash(&digest)?;sha.update(digest);}
    Ok(sha.finalize().into())
}

pub fn full_window_id(empty:bool,source:Hash,binding:Hash,approval:Hash)->Result<Vec<u8>,CodecError>{
    let mut id=if empty{EMPTY_FULL_WINDOW_PREFIX}else{NATIVE_FULL_WINDOW_PREFIX}.to_vec();
    for d in [source,binding,approval]{require_hash(&d)?;id.extend(d)}
    Ok(id)
}

pub fn full_window_digests(id:&[u8])->Result<Option<(bool,Hash,Hash,Hash)>,CodecError>{
    let (empty,tail)=if let Some(s)=id.strip_prefix(NATIVE_FULL_WINDOW_PREFIX){(false,s)}
        else if let Some(s)=id.strip_prefix(EMPTY_FULL_WINDOW_PREFIX){(true,s)}else{return Ok(None)};
    if tail.len()!=96{return Err(CodecError::Bounds)}
    let a=tail[..32].try_into().map_err(|_|CodecError::Bounds)?;
    let b=tail[32..64].try_into().map_err(|_|CodecError::Bounds)?;
    let c=tail[64..].try_into().map_err(|_|CodecError::Bounds)?;
    for d in [a,b,c]{require_hash(&d)?}Ok(Some((empty,a,b,c)))
}

pub fn full_task_roster(empty:bool,seal:Hash,raw:&[u8])->Result<Vec<u8>,CodecError>{
    require_hash(&seal)?;
    let marker=if empty{b"\xffMAE"}else{b"\xffMNF"};
    if !raw.starts_with(marker)||raw.len()>3072{return Err(CodecError::Bounds)}
    let mut body=if empty{b"MAE1"}else{b"MNF1"}.to_vec();body.extend(seal);framed(&mut body,raw)?;Ok(body)
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn full_positive_and_empty_are_disjoint_actual_sources(){
        let p=full_source_sha256(false,[1;16],2,7,[2;32],[3;32]).unwrap();
        let e=full_source_sha256(true,[1;16],1,0,[2;32],[3;32]).unwrap();
        assert_ne!(p,e);
        assert!(full_source_sha256(true,[1;16],2,7,[2;32],[3;32]).is_err());
        assert!(full_source_sha256(false,[1;16],1,0,[2;32],[3;32]).is_err());
        let b=full_writer_binding(false,[4;32],[5;32],[6;32],p).unwrap();
        let id=full_window_id(false,p,b,[7;32]).unwrap();
        assert_eq!(full_window_digests(&id).unwrap(),Some((false,p,b,[7;32])));
        assert_eq!(original_materialization_window(&id).unwrap(),Some(1));
        let empty=full_window_id(true,e,full_writer_binding(true,[4;32],[5;32],[6;32],e).unwrap(),[8;32]).unwrap();
        assert_eq!(original_materialization_window(&empty).unwrap(),Some(0));
        assert!(full_window_digests(&id[..id.len()-1]).is_err());
        assert!(full_task_roster(false,[7;32],b"\xffMAEwrong").is_err());
    }
}
