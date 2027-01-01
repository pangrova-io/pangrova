// SPDX-License-Identifier: Apache-2.0
//! Original pre-freeze interval reads. Historical proof observations are not
//! grants; the new accepted statement must retain every actual endpoint before
//! any SDK historic read. A single prepared cut is permitted per execution.
use super::*;
use crate::{
    index::Hash,
    source::{definition::{Decode,Parameters},session::hash},
    storage::PersistedLogId,
};
use sha2::{Digest,Sha256};
pub(super) const INTERVAL_PREPARATION:u8=29;

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct IntervalPreparationIntent{
    pub request:Request,
    pub publication_revision:u64,
    pub definition_revision:u64,
    pub definition_sha256:Hash,
    pub kind:IntervalKind,
    pub base_generation:[u8;16],
    pub before_retained_use_sha256:Hash,
    pub before_snapshot:u64,
    pub target_snapshot:u64,
    pub target_head_revision:u64,
    pub target_head_sha256:Hash,
    /// Exact grouped membership committed before any SDK interval exists.
    /// Required for keyed/CDC and absent for append/partition replacement.
    pub grouped:Option<GroupedMembership>,
}
impl IntervalPreparationIntent{
    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.request.epoch<2||self.request.initial_lag_ms.is_some()
            || self.request.identity.sources.len()!=1||self.request.identity.sources[0].ordinary().is_none()
            || self.publication_revision==0||self.definition_revision==0||self.definition_revision>self.publication_revision
            || self.base_generation==[0;16]||self.base_generation==refresh::execution_generation(&self.request.owner.execution_id)
            || self.before_snapshot==0||self.target_snapshot==0||self.before_snapshot==self.target_snapshot
            || self.target_head_revision<2||self.target_head_revision>i64::MAX as u64
            || self.before_snapshot>i64::MAX as u64||self.target_snapshot>i64::MAX as u64{
            return Err(CodecError::Inconsistent)
        }
        let Some(source)=self.request.identity.sources.first().and_then(|v|v.ordinary()) else{return Err(CodecError::Inconsistent)};
        if self.grouped.is_some()!=self.kind.grouped(){return Err(CodecError::Inconsistent)}
        if let Some(grouped)=&self.grouped{
            grouped.require_digest(self.kind,self.base_generation,self.before_snapshot,self.target_snapshot,source)?;
        }
        self.request.append(p)?;
        p.extend(self.publication_revision.to_be_bytes());p.extend(self.definition_revision.to_be_bytes());
        require_hash(&self.definition_sha256)?;p.extend(self.definition_sha256);
        p.push(self.kind as u8);p.extend(self.base_generation);
        require_hash(&self.before_retained_use_sha256)?;p.extend(self.before_retained_use_sha256);
        p.extend(self.before_snapshot.to_be_bytes());p.extend(self.target_snapshot.to_be_bytes());p.extend(self.target_head_revision.to_be_bytes());
        require_hash(&self.target_head_sha256)?;p.extend(self.target_head_sha256);
        if let Some(grouped)=&self.grouped{
            grouped.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let request=Request::read(r)?;
        let publication_revision=r.u64()?;let definition_revision=r.u64()?;let definition_sha256=hash(r)?;
        let kind=IntervalKind::read(r)?;let base_generation=id(r)?;let before_retained_use_sha256=hash(r)?;
        let before_snapshot=r.u64()?;let target_snapshot=r.u64()?;let target_head_revision=r.u64()?;let target_head_sha256=hash(r)?;
        let grouped=if kind.grouped(){Some(GroupedMembership::read(r)?)}else{None};
        let value=Self{
            request,publication_revision,definition_revision,definition_sha256,kind,base_generation,
            before_retained_use_sha256,before_snapshot,target_snapshot,target_head_revision,target_head_sha256,grouped,
        };
        value.append(&mut Vec::new())?;Ok(value)
    }
    pub fn decode(body:&[u8])->Result<Self,CodecError>{
        let mut r=Cursor::new(body);let value=Self::read(&mut r)?;r.finish()?;
        if value.body()?!=body{return Err(CodecError::NonCanonical)}Ok(value)
    }
    pub fn body(&self)->Result<Vec<u8>,CodecError>{let mut p=Vec::new();self.append(&mut p)?;Ok(p)}
    pub fn digest(&self)->Result<Hash,CodecError>{
        let mut p=b"PANGROVA-META-MATERIALIZATION-INTERVAL-PREPARATION-V17\0".to_vec();
        self.append(&mut p)?;Ok(Sha256::digest(p).into())
    }
    pub fn operation_id(&self)->Result<Vec<u8>,CodecError>{
        self.body()?;
        let mut p=b"PANGROVA-META-MATERIALIZATION-INTERVAL-PREPARATION-OP-V17\0".to_vec();
        framed(&mut p,self.request.owner.execution_id.as_bytes())?;
        Ok(Sha256::digest(p).to_vec())
    }
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{interval_preparation_key(g,&self.request.owner.execution_id)}
    pub fn transport_subject(&self)->(crate::root::directory::RootActorRole,Hash,Option<u64>){
        let owner=&self.request.owner;
        (crate::root::directory::RootActorRole::Coordinator,owner.coordinator_certificate_sha256,Some(owner.coordinator_enrollment_revision))
    }
    pub fn matches_seed(&self,seed:&Seed)->bool{
        let Some(interval)=seed.interval.as_ref() else{return false};
        self.request==seed.request&&self.definition_sha256==seed.definition_sha256
            && seed.source_heads.as_slice()==[self.target_head_revision]
            && self.kind==interval.kind&&self.base_generation==interval.base_generation
            && self.before_retained_use_sha256==interval.before_retained_use_sha256
            && self.before_snapshot==interval.before_snapshot&&self.target_snapshot==interval.target_snapshot
            && self.grouped==interval.grouped
            && interval.preparation_sha256==self.digest().unwrap_or([0;32])
    }
}
pub fn interval_preparation_key(g:u64,execution:&str)->Result<Vec<u8>,CodecError>{
    if crate::state::execution_owner_scope(execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE{return Err(CodecError::Inconsistent)}
    let mut key=prefix(g,INTERVAL_PREPARATION)?;framed(&mut key,execution.as_bytes())?;Ok(key)
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct IntervalPreparation{
    pub original:IntervalPreparationIntent,
    pub held_at:PersistedLogId,
    pub roster_sha256:Hash,
    pub consumed_at:Option<PersistedLogId>,
}
impl IntervalPreparation{
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{self.original.key(g)}
    pub(super) fn append(&self,p:&mut Vec<u8>,revision:u64)->Result<(),CodecError>{
        self.original.append(p)?;
        if self.held_at.index<=self.original.publication_revision
            ||self.consumed_at.map_or(self.held_at.index!=revision,|at|at.index!=revision||at.index<=self.held_at.index||!self.held_at.at_or_before(at)){
            return Err(CodecError::Inconsistent)
        }
        self.held_at.append_payload(p);require_hash(&self.roster_sha256)?;p.extend(self.roster_sha256);
        if let Some(at)=self.consumed_at{p.push(1);at.append_payload(p)}else{p.push(0)}
        Ok(())
    }
    pub(super) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let original=IntervalPreparationIntent::read(r)?;
        let held_at=PersistedLogId::read_payload(r)?;
        let roster_sha256=hash(r)?;
        let consumed_at=match r.u8()?{0=>None,1=>Some(PersistedLogId::read_payload(r)?),_=>return Err(CodecError::NonCanonical)};
        Ok(Self{original,held_at,roster_sha256,consumed_at})
    }
    /// An old retained archive is not an authorization if the original
    /// exclusive proof namespace or installed policy has changed.
    pub fn require_namespace(&self,rows:[&RetainedSourceUse;3],expected:&crate::managed::format::NativeProofNamespace)->Result<(),CodecError>{
        for row in rows{Self::require_role_namespace(row,expected)?;}
        Ok(())
    }
    pub fn require_role_namespace(row:&RetainedSourceUse,expected:&crate::managed::format::NativeProofNamespace)->Result<(),CodecError>{
        if Self::role_namespace(row)? != *expected {return Err(CodecError::Inconsistent)}
        Ok(())
    }
    /// Read the policy reference of this exact retained membership, never today's writer.
    pub fn role_namespace(row:&RetainedSourceUse)->Result<crate::managed::format::NativeProofNamespace,CodecError>{
        let OriginalSourceProof::Native{canonical,..}=&row.proof else{return Err(CodecError::Inconsistent)};
        crate::managed::format::NativeProofNamespace::read(&mut Cursor::new(canonical))
    }
    pub fn require_roles(&self,target:&RetainedSourceUse,before:&RetainedSourceUse,base:&RetainedSourceUse)->Result<(),CodecError>{
        let r=&self.original.request;
        if target.owner!=r.owner||target.acceptance!=r.acceptance||target.subject!=r.identity.subject
            ||target.incarnation!=r.identity.incarnation||target.definition_revision!=self.original.definition_revision
            ||target.held_at!=self.held_at||target.head_revision!=self.original.target_head_revision
            ||target.snapshot!=Some(self.original.target_snapshot)||target.head_sha256!=self.original.target_head_sha256
            ||before.snapshot!=Some(self.original.before_snapshot)
            ||r.identity.sources[0].ordinary()!=Some(&target.source)
            ||target.released!=before.released||target.released!=base.released
            ||![target,before,base].iter().all(|row|matches!(&row.proof,OriginalSourceProof::Native{..}))
            ||self.roster_sha256!=retained_interval_roster(target,before,base)?{
            return Err(CodecError::Inconsistent)
        }
        Ok(())
    }
}
