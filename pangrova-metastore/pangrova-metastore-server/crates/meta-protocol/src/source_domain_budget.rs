//! Bounded authoritative M-domain occupancy. Native/object payloads remain
//! outside Meta. Every source-domain primary mutation reserves its exact
//! canonical key+value byte delta in the same sole apply batch.
use crate::{storage_model::{self,CodecError,Kind,Cursor},command_model::framed,source_acl_model::FEATURE_SOURCE_PUBLICATION,root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE};
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub struct SourceDomainBudget{
 pub max_records:u64,pub max_bytes:u64,pub used_records:u64,pub used_bytes:u64,
 pub max_catalog_records:u64,pub max_catalog_bytes:u64,pub used_catalog_records:u64,pub used_catalog_bytes:u64,
}
impl SourceDomainBudget{
 pub fn validate(self)->Result<(),CodecError>{
  if self.max_records==0||self.max_bytes==0||self.used_records>self.max_records||self.used_bytes>self.max_bytes
   ||(self.used_records==0)!=(self.used_bytes==0)
   ||self.max_catalog_records==0||self.max_catalog_bytes==0||self.max_catalog_records>self.max_records||self.max_catalog_bytes>self.max_bytes
   ||self.used_catalog_records>self.max_catalog_records||self.used_catalog_bytes>self.max_catalog_bytes
   ||self.used_catalog_records>self.used_records||self.used_catalog_bytes>self.used_bytes
   ||(self.used_catalog_records==0)!=(self.used_catalog_bytes==0){return Err(CodecError::Bounds)}Ok(())
 }
 pub fn encode(self,revision:u64)->Result<Vec<u8>,CodecError>{
  self.validate()?;if revision==0&&(self.used_records!=0||self.used_bytes!=0){return Err(CodecError::Inconsistent)}
  let mut p=Vec::new();for value in [self.max_records,self.max_bytes,self.used_records,self.used_bytes,self.max_catalog_records,self.max_catalog_bytes,self.used_catalog_records,self.used_catalog_bytes]{p.extend(value.to_be_bytes());}
  storage_model::encode(Kind::SourceDomainBudget,revision,FEATURE_SOURCE_PUBLICATION,&p,64)
 }
 pub fn decode(bytes:&[u8])->Result<(u64,Self),CodecError>{
  let(revision,feature,p)=storage_model::decode(Kind::SourceDomainBudget,bytes,FEATURE_SOURCE_PUBLICATION,64)?;
  if feature!=FEATURE_SOURCE_PUBLICATION{return Err(CodecError::Feature)}
  let mut r=Cursor::new(p);let v=Self{max_records:r.u64()?,max_bytes:r.u64()?,used_records:r.u64()?,used_bytes:r.u64()?,max_catalog_records:r.u64()?,max_catalog_bytes:r.u64()?,used_catalog_records:r.u64()?,used_catalog_bytes:r.u64()?};r.finish()?;
  if v.encode(revision)?!=bytes{return Err(CodecError::NonCanonical)}Ok((revision,v))
 }
 pub fn apply(self,changes:&[(Option<u64>,Option<u64>,bool)])->Result<Option<Self>,CodecError>{
  self.validate()?;
  let(mut removed_count,mut added_count,mut removed_bytes,mut added_bytes)=(0u64,0u64,0u64,0u64);
  let(mut removed_catalog_count,mut added_catalog_count,mut removed_catalog_bytes,mut added_catalog_bytes)=(0u64,0u64,0u64,0u64);
  for &(before,after,catalog) in changes{
   if before==Some(0)||after==Some(0)||before.is_none()&&after.is_none(){return Err(CodecError::Inconsistent)}
   if let Some(bytes)=before{removed_count=removed_count.checked_add(1).ok_or(CodecError::Bounds)?;removed_bytes=removed_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;if catalog{removed_catalog_count=removed_catalog_count.checked_add(1).ok_or(CodecError::Bounds)?;removed_catalog_bytes=removed_catalog_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;}}
   if let Some(bytes)=after{added_count=added_count.checked_add(1).ok_or(CodecError::Bounds)?;added_bytes=added_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;if catalog{added_catalog_count=added_catalog_count.checked_add(1).ok_or(CodecError::Bounds)?;added_catalog_bytes=added_catalog_bytes.checked_add(bytes).ok_or(CodecError::Bounds)?;}}
  }
  let next=Self{used_records:self.used_records.checked_sub(removed_count).ok_or(CodecError::Inconsistent)?.checked_add(added_count).ok_or(CodecError::Bounds)?,
   used_bytes:self.used_bytes.checked_sub(removed_bytes).ok_or(CodecError::Inconsistent)?.checked_add(added_bytes).ok_or(CodecError::Bounds)?,
   used_catalog_records:self.used_catalog_records.checked_sub(removed_catalog_count).ok_or(CodecError::Inconsistent)?.checked_add(added_catalog_count).ok_or(CodecError::Bounds)?,
   used_catalog_bytes:self.used_catalog_bytes.checked_sub(removed_catalog_bytes).ok_or(CodecError::Inconsistent)?.checked_add(added_catalog_bytes).ok_or(CodecError::Bounds)?,..self};
  if next.used_records>next.max_records||next.used_bytes>next.max_bytes||next.used_catalog_records>next.max_catalog_records||next.used_catalog_bytes>next.max_catalog_bytes{return Ok(None)}
  next.validate()?;Ok(Some(next))
 }
}
pub fn source_domain_budget_key(generation:u64)->Result<Vec<u8>,CodecError>{
 let mut p=crate::state_model::generation_prefix(generation)?;p.extend([41,1]);framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;Ok(p)
}
#[cfg(test)]
mod tests{
 use super::*;
 #[test]fn canonical_full_key_value_net_delta_no_transient_overcount(){
  let b=SourceDomainBudget{max_records:2,max_bytes:100,used_records:1,used_bytes:60,max_catalog_records:1,max_catalog_bytes:75,used_catalog_records:1,used_catalog_bytes:60};
  let next=b.apply(&[(Some(60),Some(70),true),(None,Some(30),false)]).unwrap().unwrap();
  assert_eq!(next,SourceDomainBudget{used_records:2,used_bytes:100,used_catalog_bytes:70,..b});
  assert_eq!(next.apply(&[(None,Some(1),false)]).unwrap(),None);
  assert_eq!(next.apply(&[(Some(30),None,false),(Some(70),Some(75),true)]).unwrap().unwrap().used_bytes,75);
  assert_eq!(next.apply(&[(Some(70),Some(76),true),(Some(30),None,false)]).unwrap(),None);
  assert_eq!(SourceDomainBudget::decode(&b.encode(2).unwrap()).unwrap(),(2,b));
  assert!(b.encode(0).is_err());assert!(b.apply(&[(Some(61),None,true)]).is_err());assert!(b.apply(&[(None,None,false)]).is_err());
 }
}
