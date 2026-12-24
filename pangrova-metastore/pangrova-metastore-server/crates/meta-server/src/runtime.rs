//! Actual existing local-group host supervisor. Missing groups are never
//! created on ordinary serve/reopen; explicit signed bootstrap is a separate
//! command owned by the same original committed directory authorization.
use crate::config::{PeerTlsMaterial,ValidatedHost};
use meta_protocol::{state_model::GroupPlacementIdentity,storage_model::PersistedStoredMembership};
use meta_raft::node::{PreparedGroup,RunningGroup};
use meta_service::{peer_network::{PeerEndpointResolver,PeerNetworkFactory},peer_service::{CommittedPeerResolver,PeerService}};
use rustls::{RootCertStore,crypto::CryptoProvider,pki_types::{CertificateDer,pem::PemObject}};
use sha2::{Digest,Sha256};
use std::{collections::BTreeMap,future::Future,io,sync::Arc,time::Duration};
use tokio::{net::TcpListener,sync::{Semaphore,oneshot},task::JoinHandle,time::{Instant,timeout_at}};
use tonic::transport::{Certificate,Identity};

fn fail(message:&'static str)->io::Error{io::Error::other(message)}
fn remaining(end:Instant)->io::Result<Duration>{
    end.checked_duration_since(Instant::now()).filter(|v|!v.is_zero()).ok_or_else(||fail("absolute host startup/shutdown deadline expired"))
}
fn end_after(duration:Duration)->io::Result<Instant>{
    Instant::now().checked_add(duration).filter(|v|*v>Instant::now()).ok_or_else(||fail("invalid configured host deadline"))
}
/// Internal verified result only from the actual trusted startup authority.
/// A local JSON config cannot mint this grant or bypass current assignment.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct LocalPlacementGrant{
    pub placement:GroupPlacementIdentity,pub process_incarnation:Vec<u8>,
    pub membership:PersistedStoredMembership,pub peer_leaf_sha256:[u8;32],
}
pub trait HostAuthority:CommittedPeerResolver+PeerEndpointResolver{
    fn authorize_local<'a>(&'a self,placement:&'a GroupPlacementIdentity,actual_peer_leaf_sha256:[u8;32])
        ->impl Future<Output=io::Result<LocalPlacementGrant>>+Send+'a;
}
struct Tls{
    roots:Arc<RootCertStore>,ca:Certificate,identity:Identity,leaf:[u8;32],
}
fn parse_certs(bytes:&[u8])->io::Result<Vec<CertificateDer<'static>>>{
    let certs=CertificateDer::pem_slice_iter(bytes).collect::<Result<Vec<_>,_>>().map_err(|_|fail("invalid PEM certificate chain"))?;
    if certs.is_empty()||certs.len()>8||certs.iter().any(|c|c.is_empty()||c.len()>65536){
        return Err(fail("certificate chain outside exact configured host bounds"))
    }
    Ok(certs)
}
fn trust(material:PeerTlsMaterial)->io::Result<Tls>{
    let roots=parse_certs(&material.ca)?;
    let mut store=RootCertStore::empty();
    for cert in roots{store.add(cert).map_err(|_|fail("invalid trusted peer CA certificate"))?;}
    let chain=parse_certs(&material.certificate)?;
    let leaf=Sha256::digest(chain[0].as_ref()).into();
    let identity=Identity::from_pem(material.certificate,material.key);
    Ok(Tls{roots:Arc::new(store),ca:Certificate::from_pem(material.ca),identity,leaf})
}

/// Shares the same exact actual group objects with user/admin listeners.
/// Lookup alone is not user authorization; those listeners must resolve and
/// verify original committed route/actor and actual leader ReadIndex.
pub struct RunningHost{
    groups:BTreeMap<Vec<u8>,Arc<RunningGroup>>,
    peer_stop:Option<oneshot::Sender<()>>,peer_task:Option<JoinHandle<io::Result<()>>>,
    shutdown:Duration,
}
impl RunningHost{
    pub fn group(&self,group_id:&[u8])->Option<Arc<RunningGroup>>{self.groups.get(group_id).cloned()}
    pub fn group_count(&self)->usize{self.groups.len()}
    /// Actual peer listener liveness; not a fabricated quorum/readiness flag.
    pub fn peer_running(&self)->bool{self.peer_task.as_ref().is_some_and(|task|!task.is_finished())}

    /// No new writes/requests after user/admin listener owners stop admitting;
    /// actual Raft owners shut down, then private peer listener is drained.
    /// An uncertain timeout is an error, not a clean-shutdown claim.
    pub async fn shutdown(mut self)->io::Result<()>{
        let end=end_after(self.shutdown)?;
        let mut problem=None;
        let mut tasks=tokio::task::JoinSet::new();
        for group in self.groups.values().cloned(){tasks.spawn(async move{group.shutdown().await});}
        while !tasks.is_empty(){
            match timeout_at(end,tasks.join_next()).await{
                Ok(Some(Ok(Ok(()))))=>{},
                Ok(Some(_))=>{problem=Some(fail("actual Raft group shutdown not confirmed"));},
                Ok(None)=>break,
                Err(_)=>{tasks.abort_all();problem=Some(fail("actual Raft group shutdown deadline expired"));break;}
            }
        }
        if let Some(stop)=self.peer_stop.take(){let _=stop.send(());}
        if let Some(mut task)=self.peer_task.take(){
            match timeout_at(end,&mut task).await{
                Ok(Ok(Ok(())))=>{},
                _=>{task.abort();problem=Some(fail("actual peer listener shutdown not confirmed"));}
            }
        }
        problem.map_or(Ok(()),Err)
    }
}

/// Real recovery/open only. This function does not invent a bootstrap
/// roster or initialize an empty group on a failed durable reopen.
pub async fn start_existing<A:HostAuthority>(validated:ValidatedHost,authority:Arc<A>,provider:Arc<CryptoProvider>)->io::Result<RunningHost>{
    let end=end_after(validated.startup)?;
    let tls=trust(validated.tls)?;
    let permits=Arc::new(Semaphore::new(validated.blocking_workers));
    // Validate all exact local enrolled assignments before opening any group.
    let mut grants=Vec::with_capacity(validated.groups.len());let mut processes=BTreeMap::new();
    for spec in &validated.groups{
        let grant=timeout_at(end,authority.authorize_local(&spec.placement,tls.leaf)).await
            .map_err(|_|fail("local placement authorization deadline"))??;
        if grant.placement!=spec.placement||grant.peer_leaf_sha256!=tls.leaf||
            grant.process_incarnation.is_empty()||grant.process_incarnation.len()>128{
            return Err(fail("current local placement/certificate enrollment denied"))
        }
        let membership_id=grant.membership.log_id.ok_or_else(||fail("existing group lacks authorized committed membership"))?;
        spec.storage.horizon.check(membership_id.index,membership_id.term)?;
        processes.insert(spec.placement.group_id.clone(),grant.process_incarnation.clone());grants.push(grant);
    }
    let listener=timeout_at(end,TcpListener::bind(validated.peer_bind)).await.map_err(|_|fail("peer listener bind deadline"))??;
    let mut prepared=Vec::with_capacity(validated.groups.len());
    for (spec,grant) in validated.groups.into_iter().zip(grants){
        let local=spec.placement.clone();let resolver=authority.clone();let roots=tls.roots.clone();
        let crypto=provider.clone();let identity=tls.identity.clone();let io_permits=permits.clone();
        let connect=validated.connect;
        let node=timeout_at(end,PreparedGroup::open_existing(&spec.directory,&spec.placement,spec.storage,spec.raft,
            move|guard,limits|PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits),permits.clone()))
            .await.map_err(|_|fail("local durable group recovery deadline"))??;
        node.require_membership(&grant.membership)?;
        // Original current authority must still be exact after local open.
        let current=timeout_at(end,authority.authorize_local(&spec.placement,tls.leaf)).await
            .map_err(|_|fail("local placement revalidation deadline"))??;
        if current!=grant{return Err(fail("local group enrollment changed during durable open"))}
        prepared.push(node);
    }
    // Start only the complete validated roster. All peer communication
    // reaches one actual listener and the same physical local group owner.
    let groups:Vec<_>=prepared.into_iter().map(PreparedGroup::run).collect();
    let map=groups.iter().map(|g|(g.placement().group_id.clone(),g.clone())).collect::<BTreeMap<_,_>>();
    let mut running=RunningHost{groups:map,peer_stop:None,peer_task:None,shutdown:validated.shutdown};
    let service=match PeerService::new(groups,authority.clone(),validated.max_groups,validated.peer_rpc,
        Arc::new(Semaphore::new(validated.peer_requests)),validated.max_per_connection){
        Ok(service)=>service,
        Err(error)=>{let _=running.shutdown().await;return Err(error);}
    };
    let (stop_tx,stop_rx)=oneshot::channel();running.peer_stop=Some(stop_tx);
    let (ready_tx,ready_rx)=oneshot::channel();
    let peer_leaf=tls.leaf;
    let mut peer_task=tokio::spawn(service.serve(listener,tls.identity,tls.ca,ready_tx,async move{let _=stop_rx.await;}));
    let recovered=async{
        ready_rx.await.map_err(|_|fail("actual peer TLS listener configuration not confirmed"))?;
        for group in running.groups.values(){
            group.wait_for_recovery(remaining(end)?).await?;
            let grant=authority.authorize_local(group.placement(),peer_leaf).await?;
            if grant.placement!=*group.placement()||grant.peer_leaf_sha256!=peer_leaf||
                processes.get(&grant.placement.group_id)!=Some(&grant.process_incarnation){
                return Err(fail("local exact process enrollment changed during group recovery"))
            }
            group.require_current_membership(&grant.membership).await?;
        }
        Ok::<_,io::Error>(())
    };
    let mut peer_exited=false;
    let result=tokio::select!{
        result=timeout_at(end,recovered)=>result.map_err(|_|fail("actual local Raft recovery did not complete before host deadline")).and_then(|v|v),
        _=&mut peer_task=>{peer_exited=true;Err(fail("actual peer TLS listener exited before host recovery"))}
    };
    if !peer_exited{running.peer_task=Some(peer_task);}
    if let Err(error)=result{let _=running.shutdown().await;return Err(error)}
    if !running.peer_running(){let _=running.shutdown().await;return Err(fail("actual peer listener unavailable after recovery"))}
    // ReadIndex/current role checks remain per request; recovery alone is not
    // a claim every group is leader or has a current reachable quorum.
    Ok(running)
}
