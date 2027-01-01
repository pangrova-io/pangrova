// SPDX-License-Identifier: Apache-2.0
//! Format-owned counters captured from the elected canonical task and its verified original Worker report.
use super::*;
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Counts{pub id:PageId,pub group:u64,pub attempt:Id,pub inventory:Hash,pub report:Hash,pub input:u32,pub output:u32}
impl Counts{
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{key(g,&self.id,self.group)}
    pub fn binds(&self,stage:&Stage)->bool{self.id==stage.id && self.group==stage.group && self.attempt==stage.attempt && self.report==stage.original.content_sha256}
    pub(super) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.id.require_group(self.group)?;
        if self.attempt==[0;16] || self.input==0 || self.input>i32::MAX as u32 || self.output>i32::MAX as u32{return Err(CodecError::Bounds);}
        require_hash(&self.inventory)?;require_hash(&self.report)?;
        self.id.append(p)?;p.extend(self.group.to_be_bytes());p.extend(self.attempt);p.extend(self.inventory);p.extend(self.report);
        p.extend(self.input.to_be_bytes());p.extend(self.output.to_be_bytes());Ok(())
    }
    pub(super) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let row=Self{id:PageId::read(r)?,group:r.u64()?,attempt:id(r)?,inventory:hash(r)?,report:hash(r)?,input:r.u32()?,output:r.u32()?};
        row.append(&mut Vec::new())?;Ok(row)
    }
}
pub fn key(g:u64,id:&PageId,group:u64)->Result<Vec<u8>,CodecError>{
    id.require_group(group)?;let mut p=generation_prefix(g)?;
    p.extend([TAG,1]);framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;p.push(13);id.append(&mut p)?;p.extend(group.to_be_bytes());Ok(p)
}
