//! Concrete current committed root authority for the same host's consensus
//! transport and trusted local placement startup. There is no configuration
//! roster or cached route fallback. Root election uses local committed state;
//! nonroot placement always obtains a fresh root quorum ReadIndex.
use crate::runtime::{HostAuthority,LocalPlacementGrant};
use meta_protocol::{command_model::InstantValue,root_directory_model::{GroupDescriptor,ReplicaNode},state_model::GroupPlacementIdentity,storage_model::PersistedStoredMembership};
use meta_raft::{node::RunningGroup,peer::{VerifiedPeer,PeerRole},state_machine::{TrustedReadClock,read_deadline::ReadDeadline}};
use meta_service::{peer_network::{PeerEndpoint,PeerEndpointResolver,descriptor_endpoint},peer_service::{CommittedPeerResolver,PeerAssignment},bootstrap_peer::CommittedRootPeerResolver};
use std::{future::Future,io,sync::{Arc,OnceLock,Weak}};
fn denied()->io::Error{io::Error::new(io::ErrorKind::PermissionDenied,"exact current root directory authority denied")}
fn unavailable()->io::Error{io::Error::other("current root directory authority unavailable")}
pub struct CurrentRootAuthority{root:OnceLock<Weak<RunningGroup>>,clock:Arc<dyn TrustedReadClock>}
impl CurrentRootAuthority{
 pub fn new(clock:Arc<dyn TrustedReadClock>)->Self{Self{root:OnceLock::new(),clock}}
 // Once-bound nonowning backreference: RunningHost owns the actual group.
 fn root(&self)->io::Result<Arc<RunningGroup>>{self.root.get().and_then(Weak::upgrade).ok_or_else(unavailable)}
 fn deadline(&self)->io::Result<ReadDeadline>{
  let now=self.clock.now()?;let end=InstantValue{epoch_second:now.epoch_second.checked_add(5).ok_or_else(unavailable)?,nano:now.nano};
  ReadDeadline::start(now,end).map_err(|_|unavailable())
 }
 async fn descriptor(&self,group:&[u8],cluster:&[u8])->io::Result<GroupDescriptor>{
  let root=self.root()?;if root.placement().cluster_incarnation!=cluster{return Err(denied())}
  let descriptor=if root.placement().group_id==group{root.local_root_peer_descriptor().await?}else{root.read_directory_group(group.to_vec(),self.deadline()?,self.clock.clone()).await.map_err(|_|unavailable())?};
  descriptor.validate().map_err(|_|denied())?;
  if descriptor.cluster_incarnation!=cluster||descriptor.group_id!=group{return Err(denied())}Ok(descriptor)
 }
 fn exact_node<'a>(d:&'a GroupDescriptor,p:&GroupPlacementIdentity)->io::Result<&'a ReplicaNode>{
  d.replica_nodes.iter().find(|n|n.placement==*p).ok_or_else(denied)
 }
}
impl CommittedRootPeerResolver for CurrentRootAuthority{
 fn bind_local_root(&self,group:Arc<RunningGroup>)->io::Result<()>{self.root.set(Arc::downgrade(&group)).map_err(|_|denied())}
}
impl CommittedPeerResolver for CurrentRootAuthority{
 fn resolve<'a>(&'a self,leaf:[u8;32],target:&'a GroupPlacementIdentity)->impl Future<Output=io::Result<PeerAssignment>>+Send+'a{
  async move{
   let d=self.descriptor(&target.group_id,&target.cluster_incarnation).await?;Self::exact_node(&d,target)?;
   let peer=d.replica_nodes.iter().find(|n|n.peer_certificate_sha256==leaf&&n.placement.node_id!=target.node_id).ok_or_else(denied)?;
   Ok(PeerAssignment{target:target.clone(),peer:VerifiedPeer{placement:peer.placement.clone(),process_incarnation:peer.process_incarnation.clone(),role:if peer.voter{PeerRole::Voter}else{PeerRole::Learner},membership_log_id:d.membership_log_id}})
  }
 }
}
impl PeerEndpointResolver for CurrentRootAuthority{
 fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a{
  async move{let d=self.descriptor(&local.group_id,&local.cluster_incarnation).await?;Self::exact_node(&d,local)?;descriptor_endpoint(&d,local,target)}
 }
}
impl HostAuthority for CurrentRootAuthority{
 fn authorize_local<'a>(&'a self,placement:&'a GroupPlacementIdentity,actual_peer_leaf_sha256:[u8;32])->impl Future<Output=io::Result<LocalPlacementGrant>>+Send+'a{
  async move{
   let root=self.root()?;
   let local=root.local_root_peer_descriptor().await?;
   let own=Self::exact_node(&local,root.placement())?;
   if own.peer_certificate_sha256!=actual_peer_leaf_sha256{return Err(denied())}
   let cut=root.current_colocated_placement(placement.clone(),own.process_incarnation.clone(),actual_peer_leaf_sha256,self.deadline()?,self.clock.clone()).await.map_err(|_|unavailable())?;
   let (_,d)=GroupDescriptor::decode(&cut.group_descriptor).map_err(|_|denied())?;
   let meta_protocol::group_provision_model::GroupProvisionWitness::Qualified(qualified)=meta_protocol::group_provision_model::GroupProvisionWitness::decode(cut.qualified_witness.as_deref().ok_or_else(denied)?).map_err(|_|denied())? else{return Err(denied())};
   qualified.require_descriptor(&d,cut.applied).map_err(|_|denied())?;
   let n=Self::exact_node(&d,placement)?;if n.peer_certificate_sha256!=actual_peer_leaf_sha256||n.process_incarnation!=own.process_incarnation{return Err(denied())}
   let membership=PersistedStoredMembership{log_id:Some(d.membership_log_id),membership:meta_protocol::storage_model::PersistedMembership{configs:d.voter_configs.clone(),nodes:d.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}};
   Ok(LocalPlacementGrant{placement:placement.clone(),process_incarnation:n.process_incarnation.clone(),membership,peer_leaf_sha256:actual_peer_leaf_sha256,descriptor:d,qualified,root_applied:cut.applied})
  }
 }
}
