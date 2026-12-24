//! Isolated exact original RenewOwned command candidate. No apply/authority.
//! Durable intent encoding is explicit and domain separated, never protobuf serialization.
use crate::storage_model::{CodecError, Cursor};
use sha2::{Digest,Sha256};
use serde::{Serialize,Deserialize};
use std::fmt;

pub const FEATURE_RENEW_OWNED:u64=1; // Candidate feature identifier; actual activation gate not installed.
const INTENT_DOMAIN:&[u8]=b"PANGROVA-META-INTENT-V1\0RENEW_OWNED\0";
const MAX_ID_BYTES:usize=128;
const MAX_TEXT_BYTES:usize=4096;

#[derive(Clone,Copy,Debug,Eq,Ord,PartialEq,PartialOrd,Serialize,Deserialize)]
pub struct InstantValue { pub epoch_second:i64, pub nano:u32 }
impl InstantValue {
    pub fn validate(self)->Result<(),CodecError>{if !(-31557014167219200..=31556889864403199).contains(&self.epoch_second)||self.nano>=1_000_000_000{return Err(CodecError::Bounds)}Ok(())}
    pub(crate) fn append(self,p:&mut Vec<u8>){p.extend(self.epoch_second.to_be_bytes());p.extend(self.nano.to_be_bytes());}
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let t=Self{epoch_second:r.u64()? as i64,nano:r.u32()?};t.validate()?;Ok(t)}
}
fn java_blank(c:char)->bool {matches!(c,'\u{0009}'..='\u{000d}'|'\u{001c}'..='\u{001f}'|'\u{0020}'|'\u{1680}'|'\u{2000}'..='\u{2006}'|'\u{2008}'..='\u{200a}'|'\u{2028}'..='\u{2029}'|'\u{205f}'|'\u{3000}')}
pub(crate) fn text(s:&str)->Result<(),CodecError>{if s.len()>MAX_TEXT_BYTES||s.chars().all(java_blank){Err(CodecError::Bounds)}else{Ok(())}}
pub(crate) fn opaque(b:&[u8])->Result<(),CodecError>{if b.is_empty()||b.len()>MAX_ID_BYTES{Err(CodecError::Bounds)}else{Ok(())}}
pub(crate) fn framed(p:&mut Vec<u8>,b:&[u8]) -> Result<(),CodecError>{p.extend(u16::try_from(b.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(b);Ok(())}
pub(crate) fn read_frame(r:&mut Cursor<'_>,max:usize)->Result<Vec<u8>,CodecError>{let len=usize::from(r.u16()?);if len>max{return Err(CodecError::Bounds)}Ok(r.take(len)?.to_vec())}
pub(crate) fn read_text(r:&mut Cursor<'_>)->Result<String,CodecError>{let s=String::from_utf8(read_frame(r,MAX_TEXT_BYTES)?).map_err(|_|CodecError::Utf8)?;text(&s)?;Ok(s)}

/// Same route fields as the isolated typed read contract. This persisted model
/// is not an independent product protobuf; it is the candidate internal state
/// value that a future authenticated protocol adapter constructs.
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct MetaScopeRoute {
    pub cluster_incarnation:Vec<u8>, pub group_id:Vec<u8>, pub scope_id:Vec<u8>,
    pub owner_epoch:u64, pub directory_revision:u64, pub authority_epoch:u64,
}
impl MetaScopeRoute {
    pub fn validate(&self)->Result<(),CodecError>{opaque(&self.cluster_incarnation)?;opaque(&self.group_id)?;opaque(&self.scope_id)?;if self.owner_epoch==0||self.directory_revision==0||self.authority_epoch==0{return Err(CodecError::Bounds)}Ok(())}
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.validate()?;framed(p,&self.cluster_incarnation)?;framed(p,&self.group_id)?;framed(p,&self.scope_id)?;p.extend(self.owner_epoch.to_be_bytes());p.extend(self.directory_revision.to_be_bytes());p.extend(self.authority_epoch.to_be_bytes());Ok(())}
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{cluster_incarnation:read_frame(r,MAX_ID_BYTES)?,group_id:read_frame(r,MAX_ID_BYTES)?,scope_id:read_frame(r,MAX_ID_BYTES)?,owner_epoch:r.u64()?,directory_revision:r.u64()?,authority_epoch:r.u64()?};v.validate()?;Ok(v)}
}

/// Original `ExecutionAnchorStore.renewOwned(ownerId,ownerIncarnation,Duration)`
/// uses a backend-normalized positive whole-millisecond duration. Exact current
/// owner IDs are untrimmed nonblank strings. The original adapter must convert
/// Duration.toMillis() with its existing overflow/minimum behavior.
/// Stable operation identity and immutable intent survive a verified route
/// move; no re-routing, term change or new accepted time changes this digest.
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct RenewOwnedIntent {
    pub scope_id:Vec<u8>, pub operation_id:Vec<u8>, pub owner_id:String, pub owner_incarnation:String,
    pub lease_millis:i64, pub absolute_deadline:InstantValue,
}
impl RenewOwnedIntent {
    pub(crate) fn validate(&self)->Result<(),CodecError>{opaque(&self.scope_id)?;opaque(&self.operation_id)?;text(&self.owner_id)?;text(&self.owner_incarnation)?;self.absolute_deadline.validate()?;if self.lease_millis<=0{return Err(CodecError::Bounds)}Ok(())}
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.validate()?;framed(p,&self.scope_id)?;framed(p,&self.operation_id)?;framed(p,self.owner_id.as_bytes())?;framed(p,self.owner_incarnation.as_bytes())?;p.extend(self.lease_millis.to_be_bytes());self.absolute_deadline.append(p);Ok(())}
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let v=Self{scope_id:read_frame(r,MAX_ID_BYTES)?,operation_id:read_frame(r,MAX_ID_BYTES)?,owner_id:read_text(r)?,owner_incarnation:read_text(r)?,lease_millis:r.u64()? as i64,absolute_deadline:InstantValue::read(r)?};v.validate()?;Ok(v)}
    pub fn canonical_bytes(&self)->Result<Vec<u8>,CodecError>{let mut p=Vec::new();p.extend(INTENT_DOMAIN);self.append(&mut p)?;Ok(p)}
    pub fn digest(&self)->Result<[u8;32],CodecError>{Ok(Sha256::digest(self.canonical_bytes()?).into())}
}

/// Accepted proposal binds actual route and explicit effective leader/backend
/// time, separately from stable intent digest. Future authenticated service
/// verifies that the owner is the actual current Coordinator process and that
/// this scope contains the entire original atomic renewal domain. Apply must
/// recheck exact committed ownership and expiry; codec validity grants nothing.
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct RenewOwnedCommand {
    pub archive_evidence:Option<crate::receipt_archive_model::retention::ArchiveAdmissionEvidence>,
    pub route:MetaScopeRoute, pub intent:RenewOwnedIntent, pub intent_sha256:[u8;32],
    pub observed_at:InstantValue, pub activation_version:u64,
}
impl RenewOwnedCommand {
    pub fn validate(&self)->Result<(),CodecError>{self.route.validate()?;self.intent.validate()?;self.observed_at.validate()?;if self.route.scope_id!=self.intent.scope_id||self.intent.digest()?!=self.intent_sha256||self.activation_version==0||self.observed_at>=self.intent.absolute_deadline{return Err(CodecError::Inconsistent)}Ok(())}
    pub(crate) fn append(&self,p:&mut Vec<u8>,max:usize)->Result<(),CodecError>{self.validate()?;self.route.append(p)?;self.intent.append(p)?;p.extend(self.intent_sha256);self.observed_at.append(p);crate::receipt_archive_model::retention::ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(),p,max)}
    pub(crate) fn read(r:&mut Cursor<'_>,activation_version:u64,max:usize)->Result<Self,CodecError>{let command=Self{route:MetaScopeRoute::read(r)?,intent:RenewOwnedIntent::read(r)?,intent_sha256:r.take(32)?.try_into().map_err(|_|CodecError::Truncated)?,observed_at:InstantValue::read(r)?,archive_evidence:crate::receipt_archive_model::retention::ArchiveAdmissionEvidence::read_optional(r,max)?,activation_version};command.validate()?;Ok(command)}
}

#[derive(Clone,Eq,PartialEq,Serialize,Deserialize)]
pub enum TypedCommand { RenewOwned(RenewOwnedCommand), Worker(crate::worker_model::WorkerCommand), ArchiveControl(crate::receipt_archive_model::control::ArchiveControlCommand), RootActor(crate::root_actor_command::RootActorCommand), RootGenesis(crate::root_genesis::RootGenesisCommand), RootGenesisReady(crate::root_genesis::RootGenesisReadyCommand),RootGenesisRetention(crate::root_genesis::RootGenesisRetentionCommand), SnapshotInstallGrant(crate::snapshot_admin_role::GrantSnapshotInstallCommand), SnapshotArchiveAdminRole(crate::snapshot_admin_role::ScopedAdminRoleCommand),RootScope(crate::root_scope_model::RootScopeCommand),CoordinatorMembership(crate::coordinator_model::CoordinatorMembershipCommand),RootRecoveryAnchor(crate::root_recovery_anchor::RootRecoveryAnchorCommand) }
impl fmt::Debug for TypedCommand { fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result { f.write_str(match self{Self::RenewOwned(_)=>"TypedCommand::RenewOwned",Self::Worker(_)=>"TypedCommand::Worker",Self::ArchiveControl(_)=>"TypedCommand::ArchiveControl",Self::RootActor(_)=>"TypedCommand::RootActor",Self::RootGenesis(_)=>"TypedCommand::RootGenesis",Self::RootGenesisReady(_)=>"TypedCommand::RootGenesisReady",Self::RootGenesisRetention(_)=>"TypedCommand::RootGenesisRetention",Self::RootScope(_)=>"TypedCommand::RootScope",Self::CoordinatorMembership(_)=>"TypedCommand::CoordinatorMembership",Self::RootRecoveryAnchor(_)=>"TypedCommand::RootRecoveryAnchor",Self::SnapshotInstallGrant(_)=>"TypedCommand::SnapshotInstallGrant",Self::SnapshotArchiveAdminRole(_)=>"TypedCommand::SnapshotArchiveAdminRole"}) } }
impl fmt::Display for TypedCommand { fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result { f.write_str(match self{Self::RenewOwned(_)=>"RenewOwned",Self::Worker(_)=>"Worker",Self::ArchiveControl(_)=>"ArchiveControl",Self::RootActor(_)=>"RootActor",Self::RootGenesis(_)=>"RootGenesis",Self::RootGenesisReady(_)=>"RootGenesisReady",Self::RootGenesisRetention(_)=>"RootGenesisRetention",Self::RootScope(_)=>"RootScope",Self::CoordinatorMembership(_)=>"CoordinatorMembership",Self::RootRecoveryAnchor(_)=>"RootRecoveryAnchor",Self::SnapshotInstallGrant(_)=>"SnapshotInstallGrant",Self::SnapshotArchiveAdminRole(_)=>"SnapshotArchiveAdminRole"}) } }
impl TypedCommand {
    pub fn required_features(&self)->u64{match self{Self::RenewOwned(_)=>FEATURE_RENEW_OWNED|crate::receipt_archive_model::retention::FEATURE_ARCHIVE,Self::Worker(_)=>crate::worker_model::FEATURE_WORKER_REGISTRY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::watch_model::FEATURE_WATCH_JOURNAL,Self::ArchiveControl(_)=>crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|crate::root_directory_model::FEATURE_ROOT_DIRECTORY,Self::SnapshotInstallGrant(_)|Self::SnapshotArchiveAdminRole(_)=>crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|crate::root_directory_model::FEATURE_ROOT_DIRECTORY,Self::RootGenesisRetention(_)=>crate::root_directory_model::FEATURE_ROOT_DIRECTORY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|FEATURE_RENEW_OWNED,Self::RootActor(_)|Self::RootGenesis(_)|Self::RootGenesisReady(_)=>crate::root_directory_model::FEATURE_ROOT_DIRECTORY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE,Self::RootScope(v)=>v.required_features(),Self::CoordinatorMembership(_)=>crate::coordinator_model::CoordinatorMembershipCommand::REQUIRED_FEATURES,Self::RootRecoveryAnchor(_)=>crate::root_recovery_anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES}}
    pub fn activation_version(&self)->u64{match self{Self::RenewOwned(v)=>v.activation_version,Self::Worker(v)=>v.activation_version,Self::ArchiveControl(v)=>v.activation_version,Self::RootActor(v)=>v.activation_version,Self::RootGenesis(_)|Self::RootGenesisReady(_)|Self::RootGenesisRetention(_)=>crate::root_genesis::RootGenesisCommand::ACTIVATION_VERSION,Self::RootScope(v)=>v.activation_version,Self::CoordinatorMembership(v)=>v.activation_version,Self::RootRecoveryAnchor(v)=>v.activation_version,Self::SnapshotInstallGrant(v)=>v.activation_version,Self::SnapshotArchiveAdminRole(v)=>v.activation_version}}
    pub fn encode_payload(&self,max:usize)->Result<Vec<u8>,CodecError>{let mut p=Vec::new();match self{Self::RenewOwned(v)=>{p.extend(1u16.to_be_bytes());v.append(&mut p,max)?;},Self::Worker(v)=>{p.extend(2u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::ArchiveControl(v)=>{p.extend(3u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::RootActor(v)=>{p.extend(10u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::RootGenesis(v)=>{p.extend(11u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::RootGenesisRetention(v)=>{p.extend(14u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::RootGenesisReady(v)=>{p.extend(13u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::RootRecoveryAnchor(v)=>{p.extend(17u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::CoordinatorMembership(v)=>{p.extend(15u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::RootScope(v)=>{p.extend(12u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::SnapshotInstallGrant(v)=>{p.extend(20u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);},Self::SnapshotArchiveAdminRole(v)=>{p.extend(21u16.to_be_bytes());p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);}}if p.len()>max{return Err(CodecError::Bounds)}Ok(p)}
    pub fn decode_payload(p:&[u8],features:u64,activation_version:u64,max:usize)->Result<Self,CodecError>{if p.len()>max{return Err(CodecError::Bounds)}let mut r=Cursor::new(p);let v=match r.u16()?{1=>{if features!=(FEATURE_RENEW_OWNED|crate::receipt_archive_model::retention::FEATURE_ARCHIVE){return Err(CodecError::Feature)}Self::RenewOwned(RenewOwnedCommand::read(&mut r,activation_version,max)?)},2=>{if features!=(crate::worker_model::FEATURE_WORKER_REGISTRY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::watch_model::FEATURE_WATCH_JOURNAL){return Err(CodecError::Feature)}let len=r.rest.len();Self::Worker(crate::worker_model::WorkerCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},3=>{if features!=(crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|crate::root_directory_model::FEATURE_ROOT_DIRECTORY){return Err(CodecError::Feature)}let len=r.rest.len();Self::ArchiveControl(crate::receipt_archive_model::control::ArchiveControlCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},10=>{if features!=(crate::root_directory_model::FEATURE_ROOT_DIRECTORY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE){return Err(CodecError::Feature)}let len=r.rest.len();Self::RootActor(crate::root_actor_command::RootActorCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},11=>{if features!=(crate::root_directory_model::FEATURE_ROOT_DIRECTORY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE){return Err(CodecError::Feature)}let len=r.rest.len();Self::RootGenesis(crate::root_genesis::RootGenesisCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},14=>{if features!=(crate::root_directory_model::FEATURE_ROOT_DIRECTORY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|FEATURE_RENEW_OWNED){return Err(CodecError::Feature)}let len=r.rest.len();Self::RootGenesisRetention(crate::root_genesis::RootGenesisRetentionCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},13=>{if features!=(crate::root_directory_model::FEATURE_ROOT_DIRECTORY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE){return Err(CodecError::Feature)}let len=r.rest.len();Self::RootGenesisReady(crate::root_genesis::RootGenesisReadyCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},20=>{if features!=(crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|crate::root_directory_model::FEATURE_ROOT_DIRECTORY){return Err(CodecError::Feature)}let len=r.rest.len();Self::SnapshotInstallGrant(crate::snapshot_admin_role::GrantSnapshotInstallCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},21=>{if features!=(crate::snapshot_install_grant::FEATURE_SNAPSHOT_INSTALL_GRANT|crate::root_directory_model::FEATURE_ROOT_DIRECTORY){return Err(CodecError::Feature)}let len=r.rest.len();Self::SnapshotArchiveAdminRole(crate::snapshot_admin_role::ScopedAdminRoleCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},17=>{if features!=crate::root_recovery_anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES{return Err(CodecError::Feature)}let len=r.rest.len();Self::RootRecoveryAnchor(crate::root_recovery_anchor::RootRecoveryAnchorCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},15=>{if features!=crate::coordinator_model::CoordinatorMembershipCommand::REQUIRED_FEATURES{return Err(CodecError::Feature)}let len=r.rest.len();Self::CoordinatorMembership(crate::coordinator_model::CoordinatorMembershipCommand::decode_payload(r.take(len)?,activation_version,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},12=>{let len=r.rest.len();Self::RootScope(crate::root_scope_model::RootScopeCommand::decode_payload(r.take(len)?,activation_version,features,max.checked_sub(2).ok_or(CodecError::Bounds)?)?)},_=>return Err(CodecError::Kind)};r.finish()?;Ok(v)}
}

/// Original immutable receipt facts, not a new lease. The eventual state
/// machine persists the exact response with the command's original operation
/// identity and digest; replay must never extend a lease again. Current use
/// requires the original fence/liveness recheck. No state machine here.
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct AnchorReceipt { pub execution_id:String,pub owner_id:String,pub owner_incarnation:String,pub fencing_token:i64,pub acquired_at:InstantValue,pub expires_at:InstantValue }
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum RenewalRejection { StaleRoute, WrongOwner, ExpiredIntent, Capacity, Conflict }
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum TypedResponse { RootRetentionRejected{applied_revision:u64,reason:crate::root_genesis::RootRetentionRejection}, RootRecoveryAnchor(crate::root_recovery_anchor::RootRecoveryAnchorReceipt), CoordinatorMembership(crate::coordinator_model::CoordinatorMembershipReceipt), CoordinatorMembershipRejected{operation_id:Vec<u8>,intent_sha256:[u8;32],applied_revision:u64,reason:crate::coordinator_model::CoordinatorMembershipRejection}, RootScope(crate::root_scope_model::RootScopeReceipt), SnapshotAdmin{applied_revision:u64,outcome:crate::snapshot_admin_role::AdminOutcome}, RootActor(crate::root_actor_command::RootActorReceipt), RootActorRejected{operation_id:Vec<u8>,intent_sha256:[u8;32],applied_revision:u64,reason:crate::root_actor_command::RootActorRejection}, ArchiveUnavailable{operation_id:Vec<u8>,intent_sha256:[u8;32],applied_revision:u64}, ArchiveControl{applied_revision:u64,sequence:u64,outcome:crate::receipt_archive_model::control::ArchiveControlOutcome}, Worker(crate::worker_model::WorkerReceipt), ControlApplied { applied_revision:u64 }, NotAdmitted { operation_id:Vec<u8>, intent_sha256:[u8;32], applied_revision:u64 }, RenewOwned { operation_id:Vec<u8>, intent_sha256:[u8;32], applied_revision:u64, anchors:Vec<AnchorReceipt> }, Rejected { operation_id:Vec<u8>, intent_sha256:[u8;32], applied_revision:u64, reason:RenewalRejection } }

#[cfg(test)]
pub(crate) fn fixture()->RenewOwnedCommand{
    let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group-A".to_vec(),scope_id:b"original-atomic-owner-scope".to_vec(),owner_epoch:(1u64<<63)+1,directory_revision:3,authority_epoch:4};
    let intent=RenewOwnedIntent{scope_id:route.scope_id.clone(),operation_id:b"op-a".to_vec(),owner_id:" coordinator-执行 ".into(),owner_incarnation:"inc-ß".into(),lease_millis:30_000,absolute_deadline:InstantValue{epoch_second:1798000000,nano:500}};
    RenewOwnedCommand{archive_evidence:None,intent_sha256:intent.digest().unwrap(),route,intent,observed_at:InstantValue{epoch_second:1798000000,nano:499},activation_version:1}
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn exact_stable_intent_and_route_rebind() {
        let v=fixture();let digest=v.intent_sha256;let mut reroute=v.clone();reroute.route.group_id=b"group-B".to_vec();reroute.route.owner_epoch+=1;reroute.route.directory_revision+=1;assert_eq!(reroute.intent.digest().unwrap(),digest);assert!(reroute.validate().is_ok());
        let a=TypedCommand::RenewOwned(v.clone());let b=TypedCommand::RenewOwned(reroute);assert_ne!(a.encode_payload(32768).unwrap(),b.encode_payload(32768).unwrap());
        for change in 0..6 {let mut i=v.intent.clone();match change{0=>i.scope_id.push(1),1=>i.operation_id.push(1),2=>i.owner_id.push('x'),3=>i.owner_incarnation.push('x'),4=>i.lease_millis+=1,_=>i.absolute_deadline.nano+=1};assert_ne!(i.digest().unwrap(),digest);}
        let bytes=a.encode_payload(32768).unwrap();assert_eq!(TypedCommand::decode_payload(&bytes,FEATURE_RENEW_OWNED|crate::receipt_archive_model::retention::FEATURE_ARCHIVE,1,32768).unwrap(),a);
        assert_eq!(TypedCommand::decode_payload(&bytes,0,1,32768),Err(CodecError::Feature));assert_eq!(TypedCommand::decode_payload(&bytes,FEATURE_RENEW_OWNED|crate::receipt_archive_model::retention::FEATURE_ARCHIVE,0,32768),Err(CodecError::Inconsistent));
    }
    #[test] fn reject_bad_digest_scope_expiry_input_and_bounds(){let good=fixture();for change in 0..7{let mut x=good.clone();match change{0=>x.intent_sha256[0]^=1,1=>x.route.scope_id.push(1),2=>x.observed_at=x.intent.absolute_deadline,3=>x.intent.lease_millis=0,4=>x.intent.owner_id="\u{2003}".into(),5=>x.intent.absolute_deadline.nano=1_000_000_000,_=>x.route.owner_epoch=0};assert!(x.validate().is_err(),"change {change}");}let bytes=TypedCommand::RenewOwned(good).encode_payload(32768).unwrap();assert_eq!(TypedCommand::decode_payload(&bytes,FEATURE_RENEW_OWNED|crate::receipt_archive_model::retention::FEATURE_ARCHIVE,1,1),Err(CodecError::Bounds));}
}
#[cfg(test)]
mod common_worker_entry_test{
 use super::*;
 use crate::worker_model::{WorkerIdentity,WorkerFence,WorkerAction,WorkerIntent,WorkerCommand,FEATURE_WORKER_REGISTRY};
 use crate::entry_model::{EntryBody,EntryLimits,PersistedEntry};use crate::storage_model::{MembershipLimits,PersistedLogId};
 #[test]fn worker_command_same_typed_entry_and_strict_activation(){
   let mut route=fixture().route;route.scope_id=crate::worker_model::WORKER_REGISTRY_SCOPE.to_vec();
   let identity=WorkerIdentity{worker_id:"worker-执行".into(),admission_domain_id:"00000000-0000-0000-0000-000000000001".into(),incarnation_id:"00000000-0000-0000-0000-000000000002".into()};
   let intent=WorkerIntent{scope_id:route.scope_id.clone(),operation_id:b"worker-op".to_vec(),identity:identity.clone(),action:WorkerAction::Renew{expected:WorkerFence{identity,generation:4,token:5},lease_millis:30000},absolute_deadline:InstantValue{epoch_second:120,nano:123_456}};
   let c=TypedCommand::Worker(WorkerCommand{archive_evidence:None,route,intent_sha256:intent.digest().unwrap(),intent,observed_at:InstantValue{epoch_second:100,nano:123_000},activation_version:1});
   let limits=EntryLimits{max_entry_payload_bytes:65536,max_command_bytes:32768,membership:MembershipLimits{max_configs:2,max_voters_per_config:4,max_nodes:4,max_endpoint_bytes:128,max_payload_bytes:4096},supported_features:FEATURE_RENEW_OWNED|FEATURE_WORKER_REGISTRY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::watch_model::FEATURE_WATCH_JOURNAL};
   let entry=PersistedEntry{log_id:PersistedLogId{term:1,node_id:2,index:3},body:EntryBody::Normal(c.clone())};let bytes=entry.encode(limits).unwrap();assert_eq!(PersistedEntry::decode(3,&bytes,limits).unwrap(),entry);
   assert_eq!(PersistedEntry::decode(3,&bytes,EntryLimits{supported_features:FEATURE_RENEW_OWNED,..limits}),Err(CodecError::Feature));
   let p=c.encode_payload(32768).unwrap();assert_eq!(TypedCommand::decode_payload(&p,FEATURE_RENEW_OWNED,1,32768),Err(CodecError::Feature));assert_eq!(TypedCommand::decode_payload(&p,FEATURE_WORKER_REGISTRY|crate::receipt_archive_model::retention::FEATURE_ARCHIVE|crate::watch_model::FEATURE_WATCH_JOURNAL,1,32768).unwrap(),c);
 }
}
