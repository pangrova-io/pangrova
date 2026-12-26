//! Exact remote-only root placement authority. Every real use obtains one
//! current root quorum observation over the authenticated peer role; no
//! cached directory or locally minted membership/placement grant.
use std::{collections::BTreeMap,future::Future,io,sync::Arc};
use meta_protocol::{state_model::GroupPlacementIdentity,root_directory_model::{GroupDescriptor,ReplicaNode},storage_model::{PersistedMembership,PersistedStoredMembership}};
use meta_raft::peer::{VerifiedPeer,PeerRole};
use meta_service::{remote_directory_client::RemoteDirectoryClient,peer_network::{PeerEndpointResolver,PeerEndpoint,descriptor_endpoint},
 peer_service::{CommittedPeerResolver,PeerAssignment}};
use super::runtime::{HostAuthority,LocalPlacementGrant};
fn denied()->io::Error{io::Error::new(io::ErrorKind::PermissionDenied,"exact current original remote placement denied")}
pub struct RemoteRootAuthority{client:Arc<RemoteDirectoryClient>,local:Vec<GroupPlacementIdentity>}
impl RemoteRootAuthority{
 pub fn new(client:Arc<RemoteDirectoryClient>,local:Vec<GroupPlacementIdentity>,maximum:usize)->io::Result<Self>{
  if local.is_empty()||local.len()>maximum{return Err(denied())}
  for(i,p)in local.iter().enumerate(){p.encode().map_err(|_|denied())?;if local[..i].iter().any(|x|x.group_id==p.group_id){return Err(denied())}}
  Ok(Self{client,local})
 }
 pub async fn current_qualified(&self,local:&GroupPlacementIdentity)->io::Result<meta_service::remote_directory_client::VerifiedActivePlacement>{
  self.current_qualified_until(local,self.client.deadline()?).await
 }
 pub(crate) async fn current_qualified_until(&self,local:&GroupPlacementIdentity,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->io::Result<meta_service::remote_directory_client::VerifiedActivePlacement>{
  if !self.local.contains(local){return Err(denied())}
  self.client.current(local,deadline).await
 }
 async fn descriptor(&self,local:&GroupPlacementIdentity)->io::Result<GroupDescriptor>{
  if !self.local.contains(local){return Err(denied())}Ok(self.client.current(local,self.client.deadline()?).await?.descriptor)
 }
 fn self_node<'a>(&self,d:&'a GroupDescriptor,local:&GroupPlacementIdentity)->io::Result<&'a ReplicaNode>{
  d.replica_nodes.iter().find(|n|n.placement==*local&&n.peer_certificate_sha256==self.client.certificate()&&n.process_incarnation==self.client.process()).ok_or_else(denied)
 }
}
impl PeerEndpointResolver for RemoteRootAuthority{
 fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a{
  async move{let d=self.descriptor(local).await?;self.self_node(&d,local)?;descriptor_endpoint(&d,local,target)}
 }
}
impl CommittedPeerResolver for RemoteRootAuthority{
 fn resolve<'a>(&'a self,leaf:[u8;32],target:&'a GroupPlacementIdentity)->impl Future<Output=io::Result<PeerAssignment>>+Send+'a{
  async move{let d=self.descriptor(target).await?;self.self_node(&d,target)?;
   let peer=d.replica_nodes.iter().find(|n|n.peer_certificate_sha256==leaf&&n.placement.node_id!=target.node_id).ok_or_else(denied)?;
   Ok(PeerAssignment{target:target.clone(),peer:VerifiedPeer{placement:peer.placement.clone(),process_incarnation:peer.process_incarnation.clone(),
    membership_log_id:d.membership_log_id,role:if peer.voter{PeerRole::Voter}else{PeerRole::Learner}}})
  }
 }
}
impl HostAuthority for RemoteRootAuthority{
 fn authorize_local<'a>(&'a self,placement:&'a GroupPlacementIdentity,actual_peer_leaf_sha256:[u8;32])->impl Future<Output=io::Result<LocalPlacementGrant>>+Send+'a{
  async move{
   if actual_peer_leaf_sha256!=self.client.certificate(){return Err(denied())}
   let current=self.current_qualified(placement).await?;let d=current.descriptor;let n=self.self_node(&d,placement)?;
   let membership=PersistedStoredMembership{log_id:Some(d.membership_log_id),membership:PersistedMembership{configs:d.voter_configs.clone(),
    nodes:d.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}};
   Ok(LocalPlacementGrant{placement:placement.clone(),process_incarnation:n.process_incarnation.clone(),membership,peer_leaf_sha256:n.peer_certificate_sha256,descriptor:d,qualified:current.qualified,root_applied:current.root_applied})
  }
 }
}

/// Explicit pending target transport owner. The same RemoteDirectoryClient
/// performs fresh original root quorum lookup and independent signed witness
/// verification. This role cannot obtain active placement on denial and
/// cannot authorize ordinary source/target scope traffic or log purge.
pub struct RemotePendingRootAuthority{
 client:Arc<RemoteDirectoryClient>,local:GroupPlacementIdentity,operator_pin:[u8;32],
 membership_limits:meta_protocol::storage_model::MembershipLimits,
 root_created:meta_protocol::storage_model::PersistedLogId,manifest_sha256:[u8;32],
}
impl RemotePendingRootAuthority{
 pub fn new(client:Arc<RemoteDirectoryClient>,local:GroupPlacementIdentity,operator_pin:[u8;32],
     membership_limits:meta_protocol::storage_model::MembershipLimits,root_created:meta_protocol::storage_model::PersistedLogId,
     manifest_sha256:[u8;32])->io::Result<Self>{
  local.encode().map_err(|_|denied())?;if operator_pin==[0;32]||manifest_sha256==[0;32]||root_created.index==0{return Err(denied())}
  Ok(Self{client,local,operator_pin,membership_limits,root_created,manifest_sha256})
 }
 pub fn placement(&self)->&GroupPlacementIdentity{&self.local}
 pub async fn current_pending(&self,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)
     ->io::Result<meta_service::remote_directory_client::VerifiedPendingPlacement>{
  self.client.pending(&self.local,self.root_created,self.manifest_sha256,self.operator_pin,self.membership_limits,deadline).await
 }
 async fn descriptor(&self,placement:&GroupPlacementIdentity)->io::Result<GroupDescriptor>{
  if placement!=&self.local{return Err(denied())}
  Ok(self.current_pending(self.client.deadline()?).await?.verified.pending().original.manifest.descriptor.clone())
 }
}
impl PeerEndpointResolver for RemotePendingRootAuthority{
 fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a{
  async move{let d=self.descriptor(local).await?;descriptor_endpoint(&d,local,target)}
 }
}
impl CommittedPeerResolver for RemotePendingRootAuthority{
 fn resolve<'a>(&'a self,leaf:[u8;32],target:&'a GroupPlacementIdentity)->impl Future<Output=io::Result<PeerAssignment>>+Send+'a{
  async move{let d=self.descriptor(target).await?;
   let peer=d.replica_nodes.iter().find(|n|n.voter&&n.peer_certificate_sha256==leaf&&n.placement.node_id!=target.node_id).ok_or_else(denied)?;
   Ok(PeerAssignment{target:target.clone(),peer:VerifiedPeer{placement:peer.placement.clone(),process_incarnation:peer.process_incarnation.clone(),membership_log_id:d.membership_log_id,role:PeerRole::Voter}})
  }
 }
}
impl meta_service::peer_service::PendingGroupBootstrapAuthority for RemotePendingRootAuthority{
 fn authorize<'a>(&'a self,claim:&'a meta_service::peer_service::GroupBootstrapCollectorClaim,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)
   ->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::group_provision_model::VerifiedPendingGroupBootstrap>>+Send+'a>>{
  Box::pin(async move{
   if claim.target!=self.local||claim.root_created!=self.root_created||claim.manifest_sha256!=self.manifest_sha256{return Err(denied())}
   let current=self.current_pending(deadline).await?;
   if current.verified.pending().authorization_sha256().map_err(|_|denied())?!=claim.authorization_sha256||
       current.current_root.membership_log_id!=claim.root_membership||current.current_root.cluster_incarnation!=claim.root.cluster_incarnation||current.current_root.group_id!=claim.root.group_id||
       !current.current_root.replica_nodes.iter().any(|n|n.voter&&n.placement==claim.root&&n.process_incarnation==claim.root_process&&n.peer_certificate_sha256==claim.root_certificate){return Err(denied())}
   Ok(current.verified)
  })
 }
}


/// Production remote-only host resolver: active placements are resolved from
/// current qualified root cuts; explicitly pending placements resolve through
/// the same current pending root witness until the root directory atomically
/// replaces it with a Qualified descriptor. No static roster or fallback.
pub struct RemoteHostAuthority{
 active:Arc<RemoteRootAuthority>,
 pending:BTreeMap<Vec<u8>,Arc<RemotePendingRootAuthority>>,
}
impl RemoteHostAuthority{
 pub fn new(active:Arc<RemoteRootAuthority>,pending:Vec<Arc<RemotePendingRootAuthority>>)->io::Result<Self>{
  let mut map=BTreeMap::new();
  for authority in pending{
   let group=authority.placement().group_id.clone();
   if map.insert(group,authority).is_some(){return Err(denied())}
  }
  Ok(Self{active,pending:map})
 }
 fn pending_for(&self,placement:&GroupPlacementIdentity)->Option<&Arc<RemotePendingRootAuthority>>{
  self.pending.get(&placement.group_id).filter(|v|v.placement()==placement)
 }
}
impl PeerEndpointResolver for RemoteHostAuthority{
 fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a{
  async move{
   match self.pending_for(local){
    None=>PeerEndpointResolver::resolve(self.active.as_ref(),local,target).await,
    Some(pending)=>{
     match PeerEndpointResolver::resolve(self.active.as_ref(),local,target).await{
      Ok(endpoint)=>Ok(endpoint),
      Err(error) if error.kind()==io::ErrorKind::PermissionDenied=>PeerEndpointResolver::resolve(pending.as_ref(),local,target).await,
      Err(error)=>Err(error),
     }
    }
   }
  }
 }
}
impl CommittedPeerResolver for RemoteHostAuthority{
 fn resolve<'a>(&'a self,leaf:[u8;32],target:&'a GroupPlacementIdentity)->impl Future<Output=io::Result<PeerAssignment>>+Send+'a{
  async move{
   match self.pending_for(target){
    None=>CommittedPeerResolver::resolve(self.active.as_ref(),leaf,target).await,
    Some(pending)=>{
     match CommittedPeerResolver::resolve(self.active.as_ref(),leaf,target).await{
      Ok(assignment)=>Ok(assignment),
      Err(error) if error.kind()==io::ErrorKind::PermissionDenied=>CommittedPeerResolver::resolve(pending.as_ref(),leaf,target).await,
      Err(error)=>Err(error),
     }
    }
   }
  }
 }
}
impl HostAuthority for RemoteHostAuthority{
 fn authorize_local<'a>(&'a self,placement:&'a GroupPlacementIdentity,actual_peer_leaf_sha256:[u8;32])->impl Future<Output=io::Result<LocalPlacementGrant>>+Send+'a{
  self.active.authorize_local(placement,actual_peer_leaf_sha256)
 }
}
impl meta_service::peer_service::PendingGroupBootstrapAuthority for RemoteHostAuthority{
 fn authorize<'a>(&'a self,claim:&'a meta_service::peer_service::GroupBootstrapCollectorClaim,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)
  ->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::group_provision_model::VerifiedPendingGroupBootstrap>>+Send+'a>>{
  let pending=self.pending_for(&claim.target).cloned();
  Box::pin(async move{
   let pending=pending.ok_or_else(denied)?;
   meta_service::peer_service::PendingGroupBootstrapAuthority::authorize(pending.as_ref(),claim,deadline).await
  })
 }
}
