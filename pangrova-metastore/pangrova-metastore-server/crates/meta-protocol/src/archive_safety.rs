//! Exact original archive fixed-retention evidence and authoritative safety
//! barrier. These values are not caller privilege or inferred elapsed time.
//! Only the original authenticated retention/backup/hold owner can establish
//! a verified barrier after proving the current authoritative source facts.
use super::*;
use super::{retention::ArchiveRetentionPolicy,transfer::ArchiveAuthority};
use crate::storage_model::PersistedLogId;
const OBJECT_RETENTION_DOMAIN:&[u8]=b"PANGROVA-META-ARCHIVE-FIXED-RETENTION-V1\0";
const MAX_BARRIER_BYTES:usize=32*1024;

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct FixedRetentionEvidence{
 pub object_sha256:Hash,pub observed_at:InstantValue,pub required_through:InstantValue,pub retained_through:InstantValue,
}
impl FixedRetentionEvidence{
 pub fn object_digest(original:&ImmutableObjectRef,max:u64)->Result<Hash,CodecError>{let mut p=Vec::new();original.append(&mut p,max)?;let mut h=Sha256::new();h.update(OBJECT_RETENTION_DOMAIN);h.update(p);Ok(h.finalize().into())}
 /// The original provider actor constructs this only after actual exact
 /// version fixed COMPLIANCE API success, independently of content readback.
 pub fn from_provider_observation(original:&ImmutableObjectRef,observed_at:InstantValue,required_through:InstantValue,retained_through:InstantValue,max:u64)->Result<Self,CodecError>{
  let v=Self{object_sha256:Self::object_digest(original,max)?,observed_at,required_through,retained_through};v.require(original,required_through,observed_at,max)?;Ok(v)
 }
 pub fn require(&self,original:&ImmutableObjectRef,required:InstantValue,committed_clock:InstantValue,max:u64)->Result<(),CodecError>{
  self.observed_at.validate()?;self.required_through.validate()?;self.retained_through.validate()?;required.validate()?;committed_clock.validate()?;
  if self.observed_at.nano%1000!=0||self.required_through<=self.observed_at||self.retained_through<self.required_through
    ||self.required_through<required||self.observed_at>committed_clock||self.object_sha256!=Self::object_digest(original,max)?{return Err(CodecError::Inconsistent)}Ok(())
 }
 pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.observed_at.validate()?;self.required_through.validate()?;self.retained_through.validate()?;if self.observed_at.nano%1000!=0||self.required_through<=self.observed_at||self.retained_through<self.required_through{return Err(CodecError::Inconsistent)}p.extend(self.object_sha256);self.observed_at.append(p);self.required_through.append(p);self.retained_through.append(p);Ok(())}
 pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{object_sha256:hash(r)?,observed_at:InstantValue::read(r)?,required_through:InstantValue::read(r)?,retained_through:InstantValue::read(r)?};let mut check=Vec::new();v.append(&mut check)?;Ok(v)}
}

/// Actual original safety evidence, not a generic caller-supplied certificate.
/// The retention owner must independently read/verify the exact committed
/// backup, hold, drain and UNKNOWN frontier roots. In current candidate no
/// public API may install `Verified` from arbitrary digests; the original
/// authoritative producer is a required activation gate.
/// Exact previous claimed transfer and previous safety lineage, captured in
/// the same atomic recovery-barrier transition. No inferred outcome.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchiveRecoveryBarrierIdentity{pub sequence:u64,pub prior_actor:ArchiveAuthority,pub prior_barrier_sha256:Hash,pub prior_transfer_revision:u64,pub prior_transfer_sha256:Hash,pub rebound_transfer_sha256:Hash}
impl ArchiveRecoveryBarrierIdentity{
 fn append(&self,p:&mut Vec<u8>,actor:&ArchiveAuthority,issued:PersistedLogId)->Result<(),CodecError>{if self.sequence==0||self.prior_transfer_revision==0||self.prior_transfer_revision>=issued.index||self.prior_actor.actor.execution_id!=actor.actor.execution_id||self.prior_actor.actor.fencing_token>=actor.actor.fencing_token||[self.prior_barrier_sha256,self.prior_transfer_sha256,self.rebound_transfer_sha256].contains(&[0;32]){return Err(CodecError::Inconsistent)}
 p.extend(self.sequence.to_be_bytes());self.prior_actor.append(p)?;p.extend(self.prior_barrier_sha256);p.extend(self.prior_transfer_revision.to_be_bytes());p.extend(self.prior_transfer_sha256);p.extend(self.rebound_transfer_sha256);Ok(())}
 fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{Ok(Self{sequence:r.u64()?,prior_actor:ArchiveAuthority::read(r)?,prior_barrier_sha256:hash(r)?,prior_transfer_revision:r.u64()?,prior_transfer_sha256:hash(r)?,rebound_transfer_sha256:hash(r)?})}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct VerifiedRetentionBarrier{
 pub actor:ArchiveAuthority,pub issued_at:PersistedLogId,pub route_sha256:Hash,pub hot_roster_count:u64,pub hot_roster_bytes:u64,pub original_verified_root:Hash,pub current_covered_root:Hash,
 pub safe_through_revision:u64,pub safe_before:InstantValue,pub required_archive_through:InstantValue,
 pub backup:super::backup_proof::VerifiedBackupCoverage,
 pub hold_epoch:u64,pub hold_root_sha256:Hash,pub drain_frontier_sha256:Hash,pub unknown_frontier_sha256:Hash,pub recovery:Option<ArchiveRecoveryBarrierIdentity>,
}
impl VerifiedRetentionBarrier{
 fn append(&self,p:&mut Vec<u8>,_max:u64)->Result<(),CodecError>{
  self.actor.append(p)?;self.safe_before.validate()?;self.required_archive_through.validate()?;
  if self.safe_through_revision==0||!self.backup.applied().at_or_before(self.issued_at)||self.backup.applied().index<self.safe_through_revision||(self.hot_roster_count==0)!=(self.hot_roster_bytes==0)||self.hold_epoch==0||self.required_archive_through<=self.safe_before{return Err(CodecError::Inconsistent)}
  self.issued_at.append_payload(p);p.extend(self.route_sha256);p.extend(self.hot_roster_count.to_be_bytes());p.extend(self.hot_roster_bytes.to_be_bytes());p.extend(self.original_verified_root);p.extend(self.current_covered_root);p.extend(self.safe_through_revision.to_be_bytes());self.safe_before.append(p);self.required_archive_through.append(p);self.backup.append(p)?;p.extend(self.hold_epoch.to_be_bytes());p.extend(self.hold_root_sha256);p.extend(self.drain_frontier_sha256);p.extend(self.unknown_frontier_sha256);match &self.recovery{None=>p.push(0),Some(v)=>{p.push(1);v.append(p,&self.actor,self.issued_at)?}}Ok(())
 }
 fn read(r:&mut Cursor<'_>,max:u64)->Result<Self,CodecError>{let v=Self{actor:ArchiveAuthority::read(r)?,issued_at:PersistedLogId::read_payload(r)?,route_sha256:hash(r)?,hot_roster_count:r.u64()?,hot_roster_bytes:r.u64()?,original_verified_root:hash(r)?,current_covered_root:hash(r)?,safe_through_revision:r.u64()?,safe_before:InstantValue::read(r)?,required_archive_through:InstantValue::read(r)?,backup:super::backup_proof::VerifiedBackupCoverage::read(r)?,hold_epoch:r.u64()?,hold_root_sha256:hash(r)?,drain_frontier_sha256:hash(r)?,unknown_frontier_sha256:hash(r)?,recovery:match r.u8()?{0=>None,1=>Some(ArchiveRecoveryBarrierIdentity::read(r)?),_=>return Err(CodecError::Kind)}};let mut p=Vec::new();v.append(&mut p,max)?;Ok(v)}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchiveSafetyBarrier{pub scope_id:Vec<u8>,pub epoch:u64,pub verified:Option<VerifiedRetentionBarrier>}
impl ArchiveSafetyBarrier{
 fn payload(&self,max:u64)->Result<Vec<u8>,CodecError>{opaque(&self.scope_id)?;let mut p=Vec::new();framed(&mut p,&self.scope_id)?;p.extend(self.epoch.to_be_bytes());match &self.verified{None=>p.push(0),Some(v)=>{if self.epoch==0||self.epoch!=v.hold_epoch{return Err(CodecError::Inconsistent)}p.push(1);v.append(&mut p,max)?;}}if p.len()>MAX_BARRIER_BYTES{return Err(CodecError::Bounds)}Ok(p)}
 pub fn encode(&self,revision:u64,max:u64)->Result<Vec<u8>,CodecError>{storage_model::encode(Kind::ArchiveSafetyBarrier,revision,super::retention::FEATURE_ARCHIVE,&self.payload(max)?,MAX_BARRIER_BYTES)}
 pub fn decode(bytes:&[u8],max:u64)->Result<(u64,Self),CodecError>{let(revision,features,p)=storage_model::decode(Kind::ArchiveSafetyBarrier,bytes,super::retention::FEATURE_ARCHIVE,MAX_BARRIER_BYTES)?;if features!=super::retention::FEATURE_ARCHIVE{return Err(CodecError::Feature)}let mut r=Cursor::new(p);let value=Self{scope_id:read_frame(&mut r,MAX_OP_ID)?,epoch:r.u64()?,verified:match r.u8()?{0=>None,1=>Some(VerifiedRetentionBarrier::read(&mut r,max)?),_=>return Err(CodecError::Kind)}};r.finish()?;if value.payload(max)?!=p{return Err(CodecError::NonCanonical)}Ok((revision,value))}
 /// Actual selected barrier remains mandatory even for terminal Raft-only
 /// receipt retirement. It is not reconstructed from a clock or live anchor.
 pub fn require_current(&self,actor:&ArchiveAuthority,root:&ArchiveRoot,policy:&ArchiveRetentionPolicy,route_sha256:Hash,cluster:&[u8],group:&[u8],applied:PersistedLogId,clock:InstantValue,limits:ArchiveLimits)->Result<&VerifiedRetentionBarrier,CodecError>{
  self.payload(limits.max_object_bytes)?;let v=self.verified.as_ref().ok_or(CodecError::Inconsistent)?;
  if self.scope_id!=root.scope_id||policy.scope_id!=self.scope_id||&v.actor!=actor||v.route_sha256!=route_sha256||!v.issued_at.at_or_before(applied)||v.current_covered_root!=root.commitment(limits)?||v.safe_through_revision>applied.index||!v.backup.applied().at_or_before(applied)||v.safe_before>clock||v.required_archive_through<policy.required_archive_horizon(clock)?{return Err(CodecError::Inconsistent)}
  let maximum=super::retention::advance_terminal_watermark(policy,applied.index,clock)?;
  if v.safe_through_revision>maximum.safe_through_revision||v.safe_before>maximum.safe_before||v.safe_through_revision<policy.safe_through_revision||v.safe_before<policy.safe_before{return Err(CodecError::Inconsistent)}

  v.backup.require(cluster,group,v.safe_through_revision,v.required_archive_through,clock)?;
  if root.min_retained_through.is_some_and(|minimum|minimum<v.required_archive_through){return Err(CodecError::Inconsistent)}Ok(v)
 }
 /// Exact same original proof lineage carried only by the atomic monotonic
 /// archive root insertion, after new/old reachable provider retention parity.
 /// Never advances safe frontier or changes original hold/backup facts.
 pub fn carry_after_verified_insert(&self,old:&ArchiveRoot,new:&ArchiveRoot,limits:ArchiveLimits)->Result<Self,CodecError>{
  let mut next=self.clone();let v=next.verified.as_mut().ok_or(CodecError::Inconsistent)?;
  if v.current_covered_root!=old.commitment(limits)?||old.scope_id!=new.scope_id||old.count.checked_add(1)!=Some(new.count)||new.min_retained_through.is_none_or(|m|m<v.required_archive_through){return Err(CodecError::Inconsistent)}
  v.current_covered_root=new.commitment(limits)?;next.payload(limits.max_object_bytes)?;Ok(next)
 }
}

#[cfg(test)]
mod tests{
 use super::*;
 #[test]
 fn exact_full_backup_and_issuer_log_identity_and_current_route_required(){
  let clock=InstantValue{epoch_second:100,nano:0};
  let horizon=InstantValue{epoch_second:200,nano:0};
  let scope=b"scope".to_vec();
  let root=ArchiveRoot::empty(scope.clone()).unwrap();
  let policy=ArchiveRetentionPolicy{scope_id:scope.clone(),safe_through_revision:0,safe_before:InstantValue{epoch_second:90,nano:0},max_object_bytes:1024*1024,max_leaf_bytes:8192,min_hot_replay_millis:1000,min_archive_protection_millis:60000};
  let limits=ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:8,max_leaf_bytes:8192};
  let budget=crate::state_model::ReceiptBudget{max_roster_anchors:8,max_receipt_payload:32768,max_count:4096,max_bytes:64*1024*1024,used_count:0,used_bytes:0};
  assert!(policy.limits(&budget).is_ok());
  assert!(policy.limits(&crate::state_model::ReceiptBudget{max_count:4097,..budget.clone()}).is_err());
  assert!(policy.limits(&crate::state_model::ReceiptBudget{max_bytes:64*1024*1024+1,..budget}).is_err());
  let actor=ArchiveAuthority{actor:super::super::transfer::ArchiveActor{execution_id:"execution".into(),owner_id:"owner".into(),owner_incarnation:"incarnation".into(),fencing_token:1},credential_sha256:[7;32],scoped_role_sha256:[8;32]};
  let backup=super::super::backup_proof::fixture_backup(b"cluster",b"group",7,clock,horizon);
  let issued_at=PersistedLogId{term:1,node_id:1,index:8};
  let commitment=root.commitment(limits).unwrap();
  let barrier=ArchiveSafetyBarrier{scope_id:scope,epoch:1,verified:Some(VerifiedRetentionBarrier{actor:actor.clone(),issued_at,route_sha256:[6;32],hot_roster_count:0,hot_roster_bytes:0,original_verified_root:commitment,current_covered_root:commitment,safe_through_revision:7,safe_before:InstantValue{epoch_second:99,nano:0},required_archive_through:horizon,backup,hold_epoch:1,hold_root_sha256:[1;32],drain_frontier_sha256:[2;32],unknown_frontier_sha256:[3;32],recovery:None})};
  let require=|id,route|barrier.require_current(&actor,&root,&policy,route,b"cluster",b"group",id,clock,limits);
  assert!(require(issued_at,[6;32]).is_ok());
  assert!(require(PersistedLogId{term:1,node_id:2,index:8},[6;32]).is_err());
  assert!(require(PersistedLogId{term:2,node_id:1,index:7},[6;32]).is_err());
  assert!(require(PersistedLogId{term:0,node_id:1,index:9},[6;32]).is_err());
  assert!(require(issued_at,[5;32]).is_err());
  assert!(require(PersistedLogId{term:2,node_id:1,index:9},[6;32]).is_ok());
 }
}
