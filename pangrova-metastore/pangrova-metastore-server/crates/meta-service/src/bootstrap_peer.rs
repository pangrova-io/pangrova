//! One-way initial signed root peer authorization to the actual local
//! committed directory. No fresh root quorum is required for its own election.
//! No fallback to the initial signature after the exact durable marker consumes.
use crate::{peer_network::{PeerEndpoint,PeerEndpointResolver,descriptor_endpoint},peer_service::{CommittedPeerResolver,PeerAssignment}};
use meta_protocol::{bootstrap_model::VerifiedRootBootstrap,state_model::GroupPlacementIdentity};
use meta_raft::{node::{RootBootstrapStatus,RunningGroup},peer::{PeerRole,VerifiedPeer},state_machine::TrustedReadClock};
use std::{future::Future,io,sync::{Arc,OnceLock,Weak}};
fn denied()->io::Error{io::Error::new(io::ErrorKind::PermissionDenied,"exact current root peer authority denied")}

/// Starts with an exact signed enrollment and binds the sole actual root
/// group owner exactly once. Current is the existing local committed
/// directory resolver, never a static fallback.
pub trait CommittedRootPeerResolver:CommittedPeerResolver+PeerEndpointResolver{
    fn bind_local_root(&self,group:Arc<RunningGroup>)->io::Result<()>;
}
pub struct RootPeerTransition<R>{
    verified:Arc<VerifiedRootBootstrap>,local:GroupPlacementIdentity,local_leaf:[u8;32],
    current:Arc<R>,clock:Arc<dyn TrustedReadClock>,group:OnceLock<Weak<RunningGroup>>,
}
impl<R:CommittedRootPeerResolver> RootPeerTransition<R>{
    pub fn new(verified:Arc<VerifiedRootBootstrap>,local:GroupPlacementIdentity,local_leaf:[u8;32],
        actual_process_incarnation:&[u8],current:Arc<R>,clock:Arc<dyn TrustedReadClock>)->io::Result<Self>{
        verified.require_current(clock.now()?).map_err(|_|denied())?;
        verified.require_process(&local,local_leaf,actual_process_incarnation).map_err(|_|denied())?;
        Ok(Self{verified,local,local_leaf,current,clock,group:OnceLock::new()})
    }
    pub async fn bind(&self,group:Arc<RunningGroup>)->io::Result<()>{
        if group.placement()!=&self.local{return Err(denied())}
        // Both actual physical pending/consumed states can be recognized,
        // but never a different marker or a different group owner.
        group.bootstrap_marker_status(&self.verified).await?;
        self.current.bind_local_root(group.clone())?;
        // The Raft network factory retains this resolver; it must not own
        // the RunningGroup which owns that Raft and physical state.
        self.group.set(Arc::downgrade(&group)).map_err(|_|denied())
    }
    async fn pending(&self)->io::Result<bool>{
        let group=self.group.get().and_then(Weak::upgrade).ok_or_else(denied)?;
        match group.bootstrap_marker_status(&self.verified).await?{
            RootBootstrapStatus::Committed(_)=>Ok(false),
            RootBootstrapStatus::Pending=>{
                self.verified.require_current(self.clock.now()?).map_err(|_|denied())?;
                self.verified.require_local(&self.local,self.local_leaf).map_err(|_|denied())?;
                Ok(true)
            }
        }
    }
}
impl<R:CommittedRootPeerResolver> CommittedPeerResolver for RootPeerTransition<R>{
    fn resolve<'a>(&'a self,verified_leaf_sha256:[u8;32],target:&'a GroupPlacementIdentity)
        ->impl Future<Output=io::Result<PeerAssignment>>+Send+'a{
        async move{
            if target!=&self.local{return Err(denied())}
            if !self.pending().await?{
                return CommittedPeerResolver::resolve(self.current.as_ref(),verified_leaf_sha256,target).await
            }
            let descriptor=&self.verified.manifest().descriptor;
            let peer=descriptor.replica_nodes.iter().find(|n|n.peer_certificate_sha256==verified_leaf_sha256)
                .filter(|n|n.voter&&n.placement.node_id!=target.node_id).ok_or_else(denied)?;
            let result=PeerAssignment{peer:VerifiedPeer{placement:peer.placement.clone(),process_incarnation:peer.process_incarnation.clone(),
                role:PeerRole::Voter,membership_log_id:descriptor.membership_log_id},target:target.clone()};
            // If genesis committed while reading the signed roster, discard
            // the old answer and resolve only actual current directory.
            if !self.pending().await?{return CommittedPeerResolver::resolve(self.current.as_ref(),verified_leaf_sha256,target).await}
            Ok(result)
        }
    }
}
impl<R:CommittedRootPeerResolver> PeerEndpointResolver for RootPeerTransition<R>{
    fn resolve<'a>(&'a self,local:&'a GroupPlacementIdentity,target:u64)->impl Future<Output=io::Result<PeerEndpoint>>+Send+'a{
        async move{
            if local!=&self.local||target==local.node_id{return Err(denied())}
            if !self.pending().await?{return PeerEndpointResolver::resolve(self.current.as_ref(),local,target).await}
            let descriptor=&self.verified.manifest().descriptor;
            let result=descriptor_endpoint(descriptor,local,target)?;
            if result.remote_role!=PeerRole::Voter{return Err(denied())}
            if !self.pending().await?{return PeerEndpointResolver::resolve(self.current.as_ref(),local,target).await}
            Ok(result)
        }
    }
}
