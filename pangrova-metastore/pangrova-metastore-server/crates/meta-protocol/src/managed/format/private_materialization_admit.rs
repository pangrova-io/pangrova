// SPDX-License-Identifier: Apache-2.0
//! Original private refresh's sole pending native output REDO; this is not a
//! provider slot capability and never shares ordinary table mutation rights.
use super::*;
use crate::{
    source::{materialization::{Refresh,CANDIDATE_PREFIX,CANDIDATE_SCHEMA},quality::{QualityScope,QualityTarget,WriteQualityQuery}},
    storage::PersistedLogId,
};

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeQuery{
    pub owner:DdlExecutionOwner,
    pub acceptance:Hash,
    pub reservation:Hash,
    pub fingerprint:Hash,
    pub authorization_revision:u64,
    pub authorization_receipt_sha256:Hash,
    pub elected_fragments_sha256:Hash,
    pub output_binding_sha256:Hash,
}
impl PrivateNativeQuery{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.owner.require_query(self.owner.execution_id.as_bytes())?;self.owner.append(p)?;
        for h in [self.acceptance,self.reservation,self.fingerprint,self.authorization_receipt_sha256,
            self.elected_fragments_sha256,self.output_binding_sha256]{nonzero(&h)?;p.extend(h);}
        if self.authorization_revision==0||self.authorization_revision>i64::MAX as u64{return Err(CodecError::Bounds)}
        p.extend(self.authorization_revision.to_be_bytes());Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{owner:DdlExecutionOwner::read(r)?,acceptance:hash(r)?,reservation:hash(r)?,fingerprint:hash(r)?,
            authorization_receipt_sha256:hash(r)?,elected_fragments_sha256:hash(r)?,output_binding_sha256:hash(r)?,
            authorization_revision:r.u64()?};
        v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn encode(&self)->Result<Vec<u8>,CodecError>{let mut p=vec![1];self.append(&mut p)?;Ok(p)}
    pub fn decode(bytes:&[u8])->Result<Self,CodecError>{
        if bytes.len()>32*1024{return Err(CodecError::Bounds)}
        let mut r=Cursor::new(bytes);if r.u8()?!=1{return Err(CodecError::Kind)}
        let q=Self::read(&mut r)?;if q.encode()?!=bytes{return Err(CodecError::NonCanonical)}Ok(q)
    }
    pub fn matches_refresh(&self,r:&Refresh)->Result<bool,CodecError>{
        self.append(&mut Vec::new())?;
        Ok(self.owner==r.request.owner&&self.acceptance==r.request.acceptance
            &&self.authorization_revision==r.request.revision
            &&self.reservation.as_slice()==r.operation_id()?.as_slice()
            &&r.prepared.head_revision==1&&r.prepared.namespace==CANDIDATE_SCHEMA
            &&r.prepared.table==r.candidate())
    }
    pub fn quality_query(&self,r:&Refresh)->Result<WriteQualityQuery,CodecError>{
        if !self.matches_refresh(r)?{return Err(CodecError::Inconsistent)}
        let t=&r.prepared;
        let q=WriteQualityQuery{scope:QualityScope{target:QualityTarget{
            tenant:t.tenant.clone(),catalog:t.catalog.clone(),catalog_incarnation:t.catalog_incarnation.clone(),
            schema:t.namespace.clone(),table:t.table.clone(),table_uuid:t.table_uuid},principal:r.request.identity.subject.principal.clone(),
            authorization_revision:self.authorization_revision,catalog_revision:t.catalog_revision},
            owner:self.owner.clone(),acceptance_sha256:self.acceptance,commit_fingerprint:self.fingerprint,expected_head_revision:1};
        q.statement_sha256()?;Ok(q)
    }
    pub fn matches_write(&self,w:&ManagedFormatWrite)->Result<bool,CodecError>{
        self.append(&mut Vec::new())?;w.commitment()?;
        let mut candidate=CANDIDATE_PREFIX.to_owned();
        for b in &Sha256::digest(self.owner.execution_id.as_bytes())[..16]{candidate.push_str(&format!("{b:02x}"));}
        Ok(w.format==ManagedFormat::Iceberg&&w.owner==self.owner&&w.fingerprint==self.fingerprint
            &&w.base_head_revision==1&&w.identity.table.schema==CANDIDATE_SCHEMA&&w.identity.table.table==candidate
            &&w.authorization_receipt_sha256==self.authorization_receipt_sha256
            &&w.elected_fragments_sha256==self.elected_fragments_sha256
            &&w.write_output_binding_sha256==self.output_binding_sha256)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn observation(&self,r:&Refresh,head:&IcebergHead,ns:&NativeProofNamespace,subject:Hash,admission:Hash,
        redo:&ImmutableObjectRef,freeze:u64,recorded:u64,event:[u8;16])->Result<Vec<u8>,CodecError>{
        if !self.matches_refresh(r)?||event==[0;16]||freeze==0||recorded<=freeze||recorded>i64::MAX as u64
            ||head.metadata!=r.metadata||head.head_revision!=1{return Err(CodecError::Inconsistent)}
        let mut b=vec![1];b.extend(Sha256::digest(self.encode()?));
        framed(&mut b,&head.identity.native_catalog_namespace_id)?;ns.require_disjoint(&head.identity)?;ns.append(&mut b)?;
        for h in [subject,admission,head.declaration_sha256,head.commitment()?]{nonzero(&h)?;b.extend(h);}
        redo.append(&mut b,crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
        b.extend(freeze.to_be_bytes());b.extend(recorded.to_be_bytes());b.extend(event);Ok(b)
    }
}

/// Derive the native empty-base declaration from the actual frozen refresh
/// and its exact transferred immutable SDK metadata, never a caller label.
pub fn private_native_declaration(refresh:&Refresh)->Result<Hash,CodecError>{
    let mut bytes=refresh.operation_id()?;
    framed(&mut bytes,&refresh.metadata_reference()?)?;
    bytes.extend(refresh.prepared.table_uuid);
    Ok(digest(b"PANGROVA-META-PRIVATE-MATERIALIZATION-NATIVE-DECLARATION-V17\0",&bytes))
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeObservation{
    pub exact:Vec<u8>,
    pub valid_through:crate::command::InstantValue,
    pub catalog_incarnation:String,
    pub catalog_revision:u64,
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeRequest{
    pub original:PrivateNativeQuery,
    pub original_redo:ImmutableObjectRef,
    pub freeze_revision:u64,
    pub redo_committed_at:u64,
}
impl PrivateNativeRequest{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.original.append(p)?;
        self.original_redo.append(p,crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
        if self.freeze_revision==0||self.redo_committed_at<=self.freeze_revision||self.redo_committed_at>i64::MAX as u64{
            return Err(CodecError::Inconsistent)
        }
        p.extend(self.freeze_revision.to_be_bytes());p.extend(self.redo_committed_at.to_be_bytes());Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{original:PrivateNativeQuery::read(r)?,original_redo:ImmutableObjectRef::read(r,crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?,
            freeze_revision:r.u64()?,redo_committed_at:r.u64()?};v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn matches(&self,w:&ManagedFormatWrite)->Result<bool,CodecError>{self.append(&mut Vec::new())?;self.original.matches_write(w)}
    pub fn operation(&self,w:&ManagedFormatWrite)->Result<Hash,CodecError>{
        if !self.matches(w)?{return Err(CodecError::Inconsistent)}
        let mut b=w.commitment()?.to_vec();self.append(&mut b)?;
        Ok(digest(b"PANGROVA-META-PRIVATE-MATERIALIZATION-NATIVE-PENDING-REDO-V17\0",&b))
    }
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeAdmission{
    pub request:PrivateNativeRequest,
    pub original_write:Hash,
    pub created:PersistedLogId,
}
impl PrivateNativeAdmission{
    pub(crate) fn append(&self,p:&mut Vec<u8>,revision:u64)->Result<(),CodecError>{
        if self.created.index!=revision||revision<=self.request.redo_committed_at{return Err(CodecError::Inconsistent)}
        self.request.append(p)?;nonzero(&self.original_write)?;p.extend(self.original_write);self.created.append_payload(p);Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{request:PrivateNativeRequest::read(r)?,original_write:hash(r)?,created:PersistedLogId::read_payload(r)?};
        v.append(&mut Vec::new(),v.created.index)?;Ok(v)
    }
    pub fn require_journal(&self,j:&ManagedFormatJournal)->Result<(),CodecError>{
        if self.created!=j.created||self.original_write!=j.write.commitment()?||!self.request.matches(&j.write)?{
            return Err(CodecError::Inconsistent)
        }Ok(())
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn exact_private_capture_query_changes_on_every_original_fence(){
        let q=PrivateNativeQuery{
            owner:DdlExecutionOwner{execution_id:"20260426_000001_00001_abcde".into(),
                owner_id:"coordinator".into(),owner_incarnation:"original".into(),fence:1,
                coordinator_certificate_sha256:[9;32],coordinator_enrollment_revision:2},
            acceptance:[1;32],reservation:[2;32],fingerprint:[3;32],authorization_revision:3,
            authorization_receipt_sha256:[4;32],elected_fragments_sha256:[5;32],output_binding_sha256:[6;32],
        };
        let bytes=q.encode().unwrap();
        assert_eq!(PrivateNativeQuery::decode(&bytes).unwrap(),q);
        let mut trailing=bytes.clone();trailing.push(0);
        assert!(PrivateNativeQuery::decode(&trailing).is_err());
        for mutate in [0,1,2,3,4,5,6]{
            let mut changed=q.clone();
            match mutate{
                0=>changed.owner.fence+=1,1=>changed.acceptance[0]+=1,2=>changed.reservation[0]+=1,
                3=>changed.fingerprint[0]+=1,4=>changed.authorization_receipt_sha256[0]+=1,
                5=>changed.elected_fragments_sha256[0]+=1,_=>changed.output_binding_sha256[0]+=1,
            }
            assert_ne!(Sha256::digest(changed.encode().unwrap()),Sha256::digest(&bytes));
        }
        let mut empty=q.clone();empty.elected_fragments_sha256=[0;32];
        assert!(empty.encode().is_err());
        empty=q;empty.authorization_revision=0;assert!(empty.encode().is_err());
    }
}
