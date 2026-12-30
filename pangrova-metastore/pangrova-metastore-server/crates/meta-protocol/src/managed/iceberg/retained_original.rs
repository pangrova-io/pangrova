// SPDX-License-Identifier: Apache-2.0
//! A keyed, read-only proof, never an alternate publisher or a native data grant.
use super::{catalog::{require_name,revision},table::uuid_bytes,ManagedIcebergTable};
use crate::{managed::format::{canonical_root,MAX_NATIVE_METADATA_BYTES},object::ImmutableObjectRef,storage::CodecError};
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RetainedOriginalQuery {
    pub namespace:String,pub table:String,pub table_uuid:[u8;16],pub catalog_incarnation:String,
    pub catalog_revision:u64,pub head_revision:u64,pub snapshot:i64,pub authorization_revision:u64,
}
impl RetainedOriginalQuery {
    pub fn validate(&self)->Result<(),CodecError>{
        for v in [&self.namespace,&self.table,&self.catalog_incarnation]{require_name(v)?;}
        for v in [self.catalog_revision,self.head_revision,self.authorization_revision]{revision(v)?;}
        uuid_bytes(self.table_uuid)?;
        if self.namespace==super::VisibleNames::RESERVED || super::VisibleNames::reserved_table(&self.table)
            || !(self.head_revision==1 && self.snapshot== -1 || self.head_revision>=2 && self.snapshot>0)
            {return Err(CodecError::Inconsistent);}
        Ok(())
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RetainedNativeOriginal{
    pub membership:[u8;32],pub stable:[u8;32],pub fingerprint:[u8;32],pub sequence:u64,pub evidence:Vec<u8>,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RetainedOriginal{
    pub query:RetainedOriginalQuery,pub table:ManagedIcebergTable,pub metadata:ImmutableObjectRef,
    pub policy:[u8;32],pub native:Option<RetainedNativeOriginal>,
}
impl RetainedOriginal{
    pub fn metadata_wire(&self)->Result<Vec<u8>,CodecError>{
        let mut bytes=Vec::new();self.metadata.append(&mut bytes,MAX_NATIVE_METADATA_BYTES)?;Ok(bytes)
    }
    pub fn validate(&self)->Result<(),CodecError>{
        let q=&self.query;let t=&self.table;
        q.validate()?;t.validate()?;self.metadata.validate(MAX_NATIVE_METADATA_BYTES)?;
        let (provider,bucket,root)=canonical_root(&t.location)?;
        let (p,b,key)=canonical_root(&t.metadata_location)?;
        if t.namespace!=q.namespace || t.table!=q.table || t.table_uuid!=q.table_uuid
            || t.catalog_incarnation!=q.catalog_incarnation || t.catalog_revision!=q.catalog_revision
            || t.head_revision!=q.head_revision || t.generated.is_some() || t.format_version!=2 || self.policy==[0;32]
            || provider!=p || bucket!=b || p!=self.metadata.provider || key!=self.metadata.object_key
            || !key.strip_prefix(root).is_some_and(|v|v.starts_with("/metadata/")) {return Err(CodecError::Inconsistent);}
        match &self.native{
            None if q.snapshot== -1 && t.ordinary.as_ref().is_some_and(|s|s.metadata==self.metadata)=>Ok(()),
            Some(n) if q.snapshot>0 && t.ordinary.is_none() && n.sequence>0 && n.sequence<=i64::MAX as u64
                && n.membership!=[0;32] && n.stable!=[0;32] && n.fingerprint!=[0;32] && !n.evidence.is_empty() && n.evidence.len()<=32768=>Ok(()),
            _=>Err(CodecError::Inconsistent),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn retained_selector_rejects_latest_and_empty_snapshot_aliases(){
        let mut q=RetainedOriginalQuery{namespace:"db".into(),table:"docs".into(),table_uuid:[1;16],
            catalog_incarnation:"install1".into(),catalog_revision:6,head_revision:1,snapshot:-1,authorization_revision:77};
        assert!(q.validate().is_ok());for wrong in [0,1,90]{q.snapshot=wrong;assert!(q.validate().is_err());}
        q.head_revision=2;q.snapshot=90;assert!(q.validate().is_ok());q.snapshot= -1;assert!(q.validate().is_err());
        q.snapshot=90;q.authorization_revision=0;assert!(q.validate().is_err());
    }
}
