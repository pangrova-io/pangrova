//! V17 S26 exact Coordinator membership semantics. A coordinator registry
//! lease is neither the singleton control lease nor an ExecutionAnchor fence.
//! Pure transitions consume trusted current samples and exact actor/owner
//! evidence from the eventual single system group, not a database fallback.
use crate::command_model::{InstantValue,MetaScopeRoute,text,framed};
use crate::storage_model::CodecError;
use sha2::{Digest,Sha256};
use serde::{Serialize,Deserialize};

pub const COORDINATOR_REGISTRY_SCOPE:&[u8]=b"system/coordinator-registry/v1";
const STATIC_DOMAIN:&[u8]=b"PANGROVA-META-COORDINATOR-REGISTRATION-V1\0";
fn valid_text(value:&str,max_chars:usize)->Result<(),CodecError>{text(value)?;if value.chars().count()>max_chars||value.contains('\0'){return Err(CodecError::Bounds)}Ok(())}
fn micros(t:InstantValue)->Result<(),CodecError>{t.validate()?;if t.nano%1000!=0{return Err(CodecError::NonCanonical)}Ok(())}
fn millis(t:InstantValue)->Result<i64,CodecError>{micros(t)?;t.epoch_second.checked_mul(1000).and_then(|v|v.checked_add(i64::from(t.nano/1_000_000))).ok_or(CodecError::Bounds)}
fn extend(now:InstantValue,ttl:i64,max:i64)->Result<InstantValue,CodecError>{
    micros(now)?;if ttl<=0||max<=0||ttl>max{return Err(CodecError::Bounds)}
    let nanos=u64::from(now.nano)+(ttl%1000) as u64*1_000_000;
    let t=InstantValue{epoch_second:now.epoch_second.checked_add(ttl/1000).and_then(|x|x.checked_add((nanos/1_000_000_000) as i64)).ok_or(CodecError::Bounds)?,nano:(nanos%1_000_000_000) as u32};micros(t)?;Ok(t)
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct CoordinatorIdentity{pub coordinator_id:String,pub incarnation:String}
impl CoordinatorIdentity{fn validate(&self)->Result<(),CodecError>{valid_text(&self.coordinator_id,128)?;valid_text(&self.incarnation,64)}}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct CoordinatorRegistration{
 pub identity:CoordinatorIdentity,pub host:String,pub http_port:u16,
 /// Actual original V3 optional capability description; descriptive only,
 /// never a proof of service-role authorization or native capability.
 pub capabilities:Option<String>,
}
impl CoordinatorRegistration{
 pub fn digest(&self)->Result<[u8;32],CodecError>{
  self.identity.validate()?;valid_text(&self.host,256)?;if self.http_port==0{return Err(CodecError::Bounds)}
  let mut p=STATIC_DOMAIN.to_vec();for s in [&self.identity.coordinator_id,&self.identity.incarnation,&self.host]{framed(&mut p,s.as_bytes())?;}p.extend(self.http_port.to_be_bytes());
  if let Some(c)=&self.capabilities{valid_text(c,4096)?;p.push(1);framed(&mut p,c.as_bytes())?;}else{p.push(0);}
  Ok(Sha256::digest(p).into())
 }
}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct CoordinatorFence{pub identity:CoordinatorIdentity,pub generation:u64,pub token:i64}
impl CoordinatorFence{fn validate(&self)->Result<(),CodecError>{self.identity.validate()?;if self.generation==0||self.token<=0{return Err(CodecError::Bounds)}Ok(())}}
#[derive(Clone,Copy,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum CoordinatorLifecycle{Registered,Ready,Draining,Retired}
#[derive(Clone,Copy,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum ControlRole{Leader,Standby,Stopped}
#[derive(Clone,Copy,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub enum OperationalStatus{Online,Draining,Offline}
#[derive(Clone,Debug,Eq,PartialEq,Serialize,Deserialize)]
pub struct CoordinatorMember{
 pub registration:CoordinatorRegistration,pub fence:CoordinatorFence,pub lifecycle:CoordinatorLifecycle,
 pub registered_at_ms:i64,pub last_heartbeat_ms:i64,pub expires_at:InstantValue,pub version:i64,pub registration_revision:u64,
 /// V3 stored original poller watermark. Re-registration preserves it.
 /// New incarnation must prove a current cache baseline before using it.
 pub invalidation_watermark:Option<i64>,pub invalidation_qualified:bool,
}
impl CoordinatorMember{
 pub fn validate(&self)->Result<(),CodecError>{
  self.registration.digest()?;self.fence.validate()?;micros(self.expires_at)?;
  if self.fence.identity!=self.registration.identity||self.version<=0||self.registration_revision==0||
     self.last_heartbeat_ms<self.registered_at_ms||self.invalidation_watermark.is_some_and(|v|v<0)||
     (self.invalidation_qualified&&self.invalidation_watermark.is_none())||
     (self.lifecycle==CoordinatorLifecycle::Ready&&!self.invalidation_qualified)
  {return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn operational_status(&self)->OperationalStatus{match self.lifecycle{CoordinatorLifecycle::Draining=>OperationalStatus::Draining,CoordinatorLifecycle::Retired=>OperationalStatus::Offline,_=>OperationalStatus::Online}}
 fn bump(&mut self)->Result<(),CodecError>{self.version=self.version.checked_add(1).ok_or(CodecError::Bounds)?;Ok(())}
 fn exact_live(&self,expected:&CoordinatorFence,now:InstantValue)->Result<(),CodecError>{
   self.validate()?;expected.validate()?;micros(now)?;
   if self.fence!=*expected||self.lifecycle==CoordinatorLifecycle::Retired||self.expires_at<=now||millis(now)?<self.last_heartbeat_ms{return Err(CodecError::Inconsistent)}Ok(())
 }
}
/// Actual current original singleton lease observation. This type alone
/// grants nothing; it must originate from the same pinned authorized state.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ControlLoopObservation{pub holder:CoordinatorIdentity,pub epoch:i64,pub expires_at:InstantValue}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct CoordinatorSnapshot{
 pub coordinator_id:String,pub host:String,pub http_port:u16,pub role:ControlRole,pub epoch:i64,
 pub last_heartbeat_ms:i64,pub registered_at_ms:i64,pub last_processed_invalidation_id:i64,pub incarnation:String,
 pub status:OperationalStatus,pub capabilities:Option<String>,pub version:i64,
}
pub fn project_snapshot(member:&CoordinatorMember,control:Option<&ControlLoopObservation>,now:InstantValue)->Result<CoordinatorSnapshot,CodecError>{
 member.validate()?;micros(now)?;
 let (role,epoch)=if member.lifecycle==CoordinatorLifecycle::Retired{(ControlRole::Stopped,0)}else{
   match control{Some(c)=>{c.holder.validate()?;micros(c.expires_at)?;if c.epoch<=0{return Err(CodecError::Inconsistent)}
   (if c.holder==member.fence.identity&&c.expires_at>now&&member.expires_at>now{ControlRole::Leader}else{ControlRole::Standby},c.epoch)},None=>(ControlRole::Standby,0)}
 };
 Ok(CoordinatorSnapshot{coordinator_id:member.registration.identity.coordinator_id.clone(),host:member.registration.host.clone(),http_port:member.registration.http_port,role,epoch,
 last_heartbeat_ms:member.last_heartbeat_ms,registered_at_ms:member.registered_at_ms,last_processed_invalidation_id:member.invalidation_watermark.unwrap_or(-1),incarnation:member.registration.identity.incarnation.clone(),status:member.operational_status(),capabilities:member.registration.capabilities.clone(),version:member.version})
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub struct CoordinatorPolicy{pub max_lease_ms:i64}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct RegistrationPlan{pub member:CoordinatorMember,pub displaced:Option<CoordinatorFence>}
/// One globally unique coordinator_id in the canonical system registry scope.
/// The caller must prove complete exact current/retired identity roster and
/// authenticated admission; prior_identity_seen cannot be a cache.
pub fn register(route:&MetaScopeRoute,current:Option<&CoordinatorMember>,expected:Option<&CoordinatorFence>,
 registration:CoordinatorRegistration,prior_identity_seen:bool,now:InstantValue,ttl:i64,policy:CoordinatorPolicy,applied_revision:u64)->Result<RegistrationPlan,CodecError>{
 route.validate()?;if route.scope_id!=COORDINATOR_REGISTRY_SCOPE||applied_revision==0{return Err(CodecError::Inconsistent)}
 registration.digest()?;let expiry=extend(now,ttl,policy.max_lease_ms)?;let ms=millis(now)?;
 let plan=match current{
  None=>{if expected.is_some()||prior_identity_seen{return Err(CodecError::Inconsistent)}
    let fence=CoordinatorFence{identity:registration.identity.clone(),generation:1,token:1};
    RegistrationPlan{member:CoordinatorMember{registration,fence,lifecycle:CoordinatorLifecycle::Registered,registered_at_ms:ms,last_heartbeat_ms:ms,expires_at:expiry,version:1,registration_revision:applied_revision,invalidation_watermark:None,invalidation_qualified:false},displaced:None}}
  Some(old)=>{
    old.validate()?;if expected!=Some(&old.fence)||old.fence.identity.coordinator_id!=registration.identity.coordinator_id||ms<old.last_heartbeat_ms||applied_revision<=old.registration_revision{return Err(CodecError::Inconsistent)}
    if old.fence.identity==registration.identity{
      old.exact_live(&old.fence,now)?;let mut member=old.clone();
      if member.registration!=registration{
        if member.lifecycle==CoordinatorLifecycle::Draining{return Err(CodecError::Inconsistent)}
        if member.lifecycle==CoordinatorLifecycle::Ready{member.lifecycle=CoordinatorLifecycle::Registered;}
        member.invalidation_qualified=false;member.registration_revision=applied_revision;
      }
      member.registration=registration;member.last_heartbeat_ms=ms;member.expires_at=expiry;member.bump()?;
      RegistrationPlan{member,displaced:None}
    }else{
      if prior_identity_seen{return Err(CodecError::Inconsistent)}
      let fence=CoordinatorFence{identity:registration.identity.clone(),generation:old.fence.generation.checked_add(1).ok_or(CodecError::Bounds)?,token:old.fence.token.checked_add(1).ok_or(CodecError::Bounds)?};
      RegistrationPlan{member:CoordinatorMember{registration,fence,lifecycle:CoordinatorLifecycle::Registered,registered_at_ms:ms,last_heartbeat_ms:ms,expires_at:expiry,version:old.version.checked_add(1).ok_or(CodecError::Bounds)?,registration_revision:applied_revision,invalidation_watermark:old.invalidation_watermark,invalidation_qualified:false},displaced:Some(old.fence.clone())}
    }
  }
 };plan.member.validate()?;Ok(plan)
}
pub fn renew(current:&CoordinatorMember,expected:&CoordinatorFence,now:InstantValue,ttl:i64,policy:CoordinatorPolicy)->Result<CoordinatorMember,CodecError>{
 current.exact_live(expected,now)?;let mut next=current.clone();next.last_heartbeat_ms=millis(now)?;next.expires_at=extend(now,ttl,policy.max_lease_ms)?;next.bump()?;next.validate()?;Ok(next)
}
/// Proof supplied only by actual verified cache/readiness owner. A newly
/// registered incarnation needs a current exact baseline, not a stale
/// watermark from its replaced process.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct VerifiedInvalidationBaseline{pub fence:CoordinatorFence,pub registration_sha256:[u8;32],pub registration_revision:u64,pub processed_revision:i64,pub baseline_applied_revision:u64}
pub fn mark_ready(current:&CoordinatorMember,expected:&CoordinatorFence,now:InstantValue,baseline:&VerifiedInvalidationBaseline)->Result<CoordinatorMember,CodecError>{
 current.exact_live(expected,now)?;
 if current.lifecycle!=CoordinatorLifecycle::Registered||baseline.fence!=*expected||baseline.registration_sha256!=current.registration.digest()?||baseline.registration_revision!=current.registration_revision||baseline.processed_revision<0||
  baseline.baseline_applied_revision<current.registration_revision||current.invalidation_watermark.is_some_and(|w|baseline.processed_revision<w){return Err(CodecError::Inconsistent)}
 let mut next=current.clone();next.lifecycle=CoordinatorLifecycle::Ready;next.invalidation_watermark=Some(baseline.processed_revision);next.invalidation_qualified=true;next.bump()?;next.validate()?;Ok(next)
}
pub fn update_invalidation(current:&CoordinatorMember,expected:&CoordinatorFence,now:InstantValue,processed:i64)->Result<CoordinatorMember,CodecError>{
 current.exact_live(expected,now)?;if !current.invalidation_qualified||processed<0||current.invalidation_watermark.is_some_and(|w|processed<w){return Err(CodecError::Inconsistent)}
 let mut next=current.clone();next.invalidation_watermark=Some(processed);next.bump()?;Ok(next)
}
pub fn begin_drain(current:&CoordinatorMember,expected:&CoordinatorFence,now:InstantValue)->Result<CoordinatorMember,CodecError>{
 current.exact_live(expected,now)?;if !matches!(current.lifecycle,CoordinatorLifecycle::Registered|CoordinatorLifecycle::Ready){return Err(CodecError::Inconsistent)}
 let mut next=current.clone();next.lifecycle=CoordinatorLifecycle::Draining;next.bump()?;Ok(next)
}
/// Terminal membership only, never evidence that query/task/provider work
/// physically exited. Original drain evidence remains independently required.
pub fn unregister(current:&CoordinatorMember,expected:&CoordinatorFence,now:InstantValue)->Result<CoordinatorMember,CodecError>{
 current.exact_live(expected,now)?;if current.lifecycle!=CoordinatorLifecycle::Draining{return Err(CodecError::Inconsistent)}
 let mut next=current.clone();next.lifecycle=CoordinatorLifecycle::Retired;next.invalidation_qualified=false;next.bump()?;Ok(next)
}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum CoordinatorPurpose{NewQuery,ExistingExecutionRead,SingletonControl}
/// Exact actor evidence derived from authenticated service role and current
/// membership by the future actual admission owner. It is not a bearer grant.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct VerifiedCoordinatorActor{pub fence:CoordinatorFence,pub membership_route:MetaScopeRoute,pub authorized_route:MetaScopeRoute}
pub fn check_actor(current:&CoordinatorMember,actor:&VerifiedCoordinatorActor,membership_route:&MetaScopeRoute,route:&MetaScopeRoute,now:InstantValue,purpose:CoordinatorPurpose,control:Option<&ControlLoopObservation>)->Result<(),CodecError>{
 route.validate()?;membership_route.validate()?;current.exact_live(&actor.fence,now)?;
 if membership_route.scope_id!=COORDINATOR_REGISTRY_SCOPE||membership_route.cluster_incarnation!=route.cluster_incarnation||&actor.membership_route!=membership_route||&actor.authorized_route!=route{return Err(CodecError::Inconsistent)}
 let allowed=match purpose{
  CoordinatorPurpose::NewQuery=>current.lifecycle==CoordinatorLifecycle::Ready&&current.invalidation_qualified,
  CoordinatorPurpose::ExistingExecutionRead=>matches!(current.lifecycle,CoordinatorLifecycle::Ready|CoordinatorLifecycle::Draining)&&current.invalidation_qualified,
  CoordinatorPurpose::SingletonControl=>current.lifecycle==CoordinatorLifecycle::Ready&&current.invalidation_qualified&&project_snapshot(current,control,now)?.role==ControlRole::Leader,
 };if !allowed{return Err(CodecError::Inconsistent)}Ok(())
}
#[cfg(test)]
mod tests{
 use super::*;
 fn t(s:i64)->InstantValue{InstantValue{epoch_second:s,nano:0}}
 fn route(scope:&[u8])->MetaScopeRoute{MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"system-group".to_vec(),scope_id:scope.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:9}}
 fn reg(id:&str,inc:&str)->CoordinatorRegistration{CoordinatorRegistration{identity:CoordinatorIdentity{coordinator_id:id.into(),incarnation:inc.into()},host:"host".into(),http_port:8080,capabilities:None}}
 fn policy()->CoordinatorPolicy{CoordinatorPolicy{max_lease_ms:60_000}}
 fn ready(id:&str,inc:&str)->CoordinatorMember{
  let r=register(&route(COORDINATOR_REGISTRY_SCOPE),None,None,reg(id,inc),false,t(1),30_000,policy(),1).unwrap().member;
  let b=VerifiedInvalidationBaseline{fence:r.fence.clone(),registration_sha256:r.registration.digest().unwrap(),registration_revision:r.registration_revision,processed_revision:5,baseline_applied_revision:6};mark_ready(&r,&r.fence,t(2),&b).unwrap()
 }
 #[test]fn two_active_queries_singleton_role_separate(){
   let a=ready("a","i1");let b=ready("b","i2");
   let control=ControlLoopObservation{holder:a.fence.identity.clone(),epoch:7,expires_at:t(20)};
   let r=route(b"original-owner-scope");
   for m in [&a,&b]{let actor=VerifiedCoordinatorActor{fence:m.fence.clone(),membership_route:route(COORDINATOR_REGISTRY_SCOPE),authorized_route:r.clone()};assert!(check_actor(m,&actor,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(3),CoordinatorPurpose::NewQuery,Some(&control)).is_ok());assert!(check_actor(m,&actor,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(3),CoordinatorPurpose::ExistingExecutionRead,Some(&control)).is_ok());assert_eq!(check_actor(m,&actor,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(3),CoordinatorPurpose::SingletonControl,Some(&control)).is_ok(),m==&a);}
   assert_eq!(project_snapshot(&a,Some(&control),t(3)).unwrap().role,ControlRole::Leader);assert_eq!(project_snapshot(&b,Some(&control),t(3)).unwrap().role,ControlRole::Standby);
 }
 #[test]fn replacement_preserves_watermark_not_readiness(){
   let old=ready("a","i1");let old=update_invalidation(&old,&old.fence,t(3),12).unwrap();
   let p=register(&route(COORDINATOR_REGISTRY_SCOPE),Some(&old),Some(&old.fence),reg("a","i2"),false,t(4),30_000,policy(),4).unwrap();
   assert_eq!(p.displaced,Some(old.fence.clone()));assert_eq!(p.member.invalidation_watermark,Some(12));assert!(!p.member.invalidation_qualified);
   let r=route(b"query-scope");let stale=VerifiedCoordinatorActor{fence:old.fence.clone(),membership_route:route(COORDINATOR_REGISTRY_SCOPE),authorized_route:r.clone()};assert!(check_actor(&p.member,&stale,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(5),CoordinatorPurpose::NewQuery,None).is_err());
   let wrong=VerifiedInvalidationBaseline{fence:p.member.fence.clone(),registration_sha256:p.member.registration.digest().unwrap(),registration_revision:p.member.registration_revision,processed_revision:11,baseline_applied_revision:20};assert!(mark_ready(&p.member,&p.member.fence,t(5),&wrong).is_err());
   assert!(register(&route(COORDINATOR_REGISTRY_SCOPE),Some(&p.member),Some(&p.member.fence),reg("a","i1"),true,t(5),30_000,policy(),5).is_err());
 }
 #[test]fn drain_retire_and_expiry_not_physical_exit(){
   let m=ready("a","i1");let drain=begin_drain(&m,&m.fence,t(3)).unwrap();let r=route(b"query-scope");let actor=VerifiedCoordinatorActor{fence:drain.fence.clone(),membership_route:route(COORDINATOR_REGISTRY_SCOPE),authorized_route:r.clone()};
   assert!(check_actor(&drain,&actor,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(4),CoordinatorPurpose::NewQuery,None).is_err());assert!(check_actor(&drain,&actor,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(4),CoordinatorPurpose::ExistingExecutionRead,None).is_ok());
   let retired=unregister(&drain,&drain.fence,t(4)).unwrap();assert_eq!(retired.operational_status(),OperationalStatus::Offline);assert_eq!(project_snapshot(&retired,None,t(5)).unwrap().role,ControlRole::Stopped);
   assert!(renew(&retired,&retired.fence,t(5),30_000,policy()).is_err());assert!(renew(&m,&m.fence,t(31),30_000,policy()).is_err());assert!(check_actor(&retired,&actor,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(5),CoordinatorPurpose::ExistingExecutionRead,None).is_err());
 }
 #[test]fn no_other_registry_scope_or_wrong_epoch_or_watermark_regression(){
   assert!(register(&route(b"wrong"),None,None,reg("a","i1"),false,t(1),30_000,policy(),1).is_err());
   let m=ready("a","i1");let r=route(b"scope");let mut a=VerifiedCoordinatorActor{fence:m.fence.clone(),membership_route:route(COORDINATOR_REGISTRY_SCOPE),authorized_route:r.clone()};
   a.authorized_route.authority_epoch=8;
   assert!(check_actor(&m,&a,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(3),CoordinatorPurpose::NewQuery,None).is_err());
   a.authorized_route=r.clone();a.authorized_route.scope_id=b"other".to_vec();
   assert!(check_actor(&m,&a,&route(COORDINATOR_REGISTRY_SCOPE),&r,t(3),CoordinatorPurpose::ExistingExecutionRead,None).is_err());
   let member_route=route(COORDINATOR_REGISTRY_SCOPE);
   for wrong in [
     MetaScopeRoute{cluster_incarnation:b"foreign".to_vec(),..r.clone()},
     MetaScopeRoute{group_id:b"wrong-group".to_vec(),..r.clone()},
     MetaScopeRoute{owner_epoch:r.owner_epoch+1,..r.clone()},
     MetaScopeRoute{directory_revision:r.directory_revision+1,..r.clone()}] {
       a.authorized_route=wrong;
       assert!(check_actor(&m,&a,&member_route,&r,t(3),CoordinatorPurpose::NewQuery,None).is_err());
   }
   a.authorized_route=r.clone();
   for wrong in [
     MetaScopeRoute{cluster_incarnation:b"foreign".to_vec(),..member_route.clone()},
     MetaScopeRoute{group_id:b"wrong-group".to_vec(),..member_route.clone()},
     MetaScopeRoute{owner_epoch:member_route.owner_epoch+1,..member_route.clone()},
     MetaScopeRoute{directory_revision:member_route.directory_revision+1,..member_route.clone()},
     MetaScopeRoute{authority_epoch:member_route.authority_epoch+1,..member_route.clone()}] {
       a.membership_route=wrong;
       assert!(check_actor(&m,&a,&member_route,&r,t(3),CoordinatorPurpose::NewQuery,None).is_err());
   }
   a.membership_route=member_route.clone();
   let foreign=MetaScopeRoute{cluster_incarnation:b"foreign".to_vec(),..r.clone()};
   a.authorized_route=foreign.clone();
   assert!(check_actor(&m,&a,&member_route,&foreign,t(3),CoordinatorPurpose::NewQuery,None).is_err());
   assert!(update_invalidation(&m,&m.fence,t(3),4).is_err());assert!(renew(&m,&m.fence,t(0),30_000,policy()).is_err());
 }
 #[test]fn same_process_static_aba_cannot_reuse_old_readiness_proof(){
  let a=ready("a","i1");let old=VerifiedInvalidationBaseline{fence:a.fence.clone(),registration_sha256:a.registration.digest().unwrap(),registration_revision:a.registration_revision,processed_revision:5,baseline_applied_revision:6};
  let r=route(COORDINATOR_REGISTRY_SCOPE);let mut changed=a.registration.clone();changed.host="other-host".into();
  let b=register(&r,Some(&a),Some(&a.fence),changed,false,t(3),30_000,policy(),7).unwrap().member;
  let restored=register(&r,Some(&b),Some(&b.fence),a.registration.clone(),false,t(4),30_000,policy(),8).unwrap().member;
  assert_eq!(restored.fence,a.fence);assert_eq!(restored.registration.digest().unwrap(),old.registration_sha256);
  assert_eq!(restored.registration_revision,8);assert!(!restored.invalidation_qualified);
  assert!(mark_ready(&restored,&restored.fence,t(5),&old).is_err());
  let stale=VerifiedInvalidationBaseline{registration_revision:8,..old.clone()};
  assert!(mark_ready(&restored,&restored.fence,t(5),&stale).is_err());
  let fresh=VerifiedInvalidationBaseline{registration_revision:8,baseline_applied_revision:8,..old};
  let current=mark_ready(&restored,&restored.fence,t(5),&fresh).unwrap();
  assert!(current.invalidation_qualified);assert_eq!(renew(&current,&current.fence,t(6),30_000,policy()).unwrap().registration_revision,8);
 }

}
