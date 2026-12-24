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
pub async fn start_existing<A:HostAuthority>(validated:ValidatedHost,authority:Arc<A>,actual_process_incarnation:&[u8],provider:Arc<CryptoProvider>,archive_authority:Arc<dyn meta_raft::state_machine::SnapshotArchiveAuthority>)->io::Result<RunningHost>{
    let end=end_after(validated.startup)?;
    let tls=trust(validated.tls)?;
    let permits=Arc::new(Semaphore::new(validated.blocking_workers));
    // Validate all exact local enrolled assignments before opening any group.
    let mut grants=Vec::with_capacity(validated.groups.len());let mut processes=BTreeMap::new();
    for spec in &validated.groups{
        let grant=timeout_at(end,authority.authorize_local(&spec.placement,tls.leaf)).await
            .map_err(|_|fail("local placement authorization deadline"))??;
        if grant.placement!=spec.placement||grant.peer_leaf_sha256!=tls.leaf||
            grant.process_incarnation.is_empty()||grant.process_incarnation.len()>128||grant.process_incarnation!=actual_process_incarnation{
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

        // Original current authority must still be exact after local open.
        let current=timeout_at(end,authority.authorize_local(&spec.placement,tls.leaf)).await
            .map_err(|_|fail("local placement revalidation deadline"))??;
        if current!=grant{return Err(fail("local group enrollment changed during durable open"))}
        prepared.push(node.authorize_existing(&grant.membership)?);
    }
    // Start only the complete validated roster. All peer communication
    // reaches one actual listener and the same physical local group owner.
    let groups:Vec<_>=prepared.into_iter().map(meta_raft::node::AuthorizedExistingGroup::run).collect();
    let map=groups.iter().map(|g|(g.placement().group_id.clone(),g.clone())).collect::<BTreeMap<_,_>>();
    let mut running=RunningHost{groups:map,peer_stop:None,peer_task:None,shutdown:validated.shutdown};
    let service=match PeerService::new(groups,authority.clone(),archive_authority,validated.max_groups,validated.peer_rpc,
        Arc::new(Semaphore::new(validated.peer_requests)),validated.max_per_connection){
        Ok((service,_registration))=>service,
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

/// Explicit operator-selected creation or recovery of the exact signed pending
/// root. Neither mode is entered as a failure fallback from ordinary serve.
#[derive(Clone,Copy)]
pub enum RootStart{Fresh,ResumePending}

/// The root-only peer host is not exposed to client/admin listeners while the
/// original signed genesis commitment remains Pending.
pub struct BootstrappingHost<R:meta_service::bootstrap_peer::CommittedRootPeerResolver>{
    running:RunningHost,root:Arc<RunningGroup>,
    verified:Arc<meta_protocol::bootstrap_model::VerifiedRootBootstrap>,
    proposer:Option<meta_raft::node::RootGenesisProposer>,
    ready:Option<meta_raft::node::RootReadyProposer>,
    genesis_command:meta_protocol::root_genesis::RootGenesisCommand,
    collector:PeerNetworkFactory<Arc<meta_service::bootstrap_peer::RootPeerTransition<R>>>,
    operation_timeout:Duration,
    clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,
}
impl<R:meta_service::bootstrap_peer::CommittedRootPeerResolver> BootstrappingHost<R>{
    /// Actual membership and exact committed genesis marker remain queryable
    /// even when a prior write reply was unknown; the consumed handle is
    /// never implicitly replaced or replayed.
    pub async fn status(&self)->io::Result<meta_raft::node::RootBootstrapStatus>{
        self.root.bootstrap_marker_status(&self.verified).await
    }
    pub async fn is_ready(&self)->io::Result<bool>{
        if !self.running.peer_running(){return Err(fail("actual root peer listener inactive"))}
        self.root.root_genesis_ready(&self.verified).await
    }
    /// Bounded explicit bootstrap supervisor. It retries only peer witness
    /// reads while the original write handle remains unused. A submitted
    /// Genesis/Ready handle is one-use; any unknown is resolved solely by
    /// polling actual durable markers, never by blind duplicate proposal.
    pub async fn await_initial_ready(&mut self,timeout:Duration)->io::Result<()>{
        use meta_raft::node::RootBootstrapStatus;
        let end=end_after(timeout)?;
        let mut last_error:Option<String>=None;
        loop{
            if timeout_at(end,self.is_ready()).await.map_err(|_|fail("initial Ready deadline"))??{return Ok(())}
            if timeout_at(end,self.root.is_local_leader()).await.map_err(|_|fail("initial leadership observation deadline"))?{
                match timeout_at(end,self.status()).await.map_err(|_|fail("initial root durable marker deadline"))??{
                    RootBootstrapStatus::Pending if self.proposer.is_some()=>{
                        // The one-use handle remains available only before
                        // actual proposal submission. Unknown is not retried.
                        if let Ok(Err(error))=timeout_at(end,self.propose_genesis()).await{last_error=Some(error.to_string())}
                    },
                    RootBootstrapStatus::Committed(_) if self.ready.is_some()=>{
                        // Missing voter ACK is read-only. It may become
                        // available; the actual Ready proposal consumes the
                        // handle only after a complete verified roster.
                        if let Ok(Err(error))=timeout_at(end,self.collect_and_declare_ready()).await{last_error=Some(error.to_string())}
                    },
                    _=>{},
                }
            }
            let delay=remaining(end).map_err(|_|io::Error::other(last_error.clone().unwrap_or_else(||"initial Ready deadline expired while observing durable state".into())))?.min(Duration::from_millis(50));
            tokio::time::sleep(delay).await;
        }
    }
    pub async fn propose_genesis(&mut self)
        ->io::Result<meta_protocol::command_model::TypedResponse>{
        if !self.running.peer_running()||!self.root.is_local_leader().await{return Err(fail("root peer listener inactive or not current local leader"))}
        let now=self.clock.now()?;
        let end=end_after(self.operation_timeout)?;
        let proposer=self.proposer.take().ok_or_else(||fail("original genesis proposal already consumed; inspect durable marker"))?;
        timeout_at(end,proposer.commit(self.genesis_command.clone(),now)).await.map_err(|_|fail("root genesis proposal outcome unknown at deadline"))?
    }
    /// Observe each exact original initial voter over the same pinned mTLS
    /// transport. Missing, stale, changed or unknown voter cannot establish Ready.
    /// Retention release is the separate exact recovery-qualified command.
    /// Reads may safely repeat before any release proposal; the actual write
    /// handle is one-use and an uncertain outcome is resolved via marker.
    pub async fn collect_and_declare_ready(&mut self)->io::Result<meta_protocol::command_model::TypedResponse>{
        use meta_raft::node::RootBootstrapStatus;
        if !self.running.peer_running()||!self.root.is_local_leader().await{return Err(fail("root peer listener inactive or not current local leader"))}
        let RootBootstrapStatus::Committed(genesis_id)=self.status().await? else{return Err(fail("root genesis not yet committed"))};
        if self.root.root_genesis_ready(&self.verified).await?{return Err(fail("root readiness already committed; inspect actual marker"))}
        let end=end_after(self.operation_timeout)?;
        let descriptor=&self.verified.manifest().descriptor;
        let signed=self.verified.body_sha256();let genesis=self.verified.manifest().root_genesis_sha256;
        // The marker exposes actual membership SHA only through the actual
        // selected local root acknowledgment, not a caller-provided digest.
        let membership=self.root.root_genesis_initial_membership_hash(&self.verified).await?;
        let mut acks=Vec::with_capacity(descriptor.replica_nodes.len());
        for peer in &descriptor.replica_nodes{
            if peer.placement==*self.root.placement(){continue}
            acks.push(self.collector.collect_root_genesis_applied(peer,descriptor.membership_log_id,signed,genesis,membership,genesis_id,end).await?);
        }
        let local=timeout_at(end,self.root.root_genesis_local_ack(signed,genesis,membership,genesis_id)).await.map_err(|_|fail("actual local applied ack deadline"))??;
        acks.push(local);acks.sort_by_key(|a|a.node_id);
        let proof=meta_protocol::root_genesis::RootGenesisReadyProof{acks};
        proof.canonical_bytes().map_err(|e|io::Error::other(e.to_string()))?;
        let _=remaining(end)?;
        let owner=self.ready.take().ok_or_else(||fail("original Ready proposal already consumed; inspect durable marker"))?;
        timeout_at(end,owner.declare_ready(proof)).await.map_err(|_|fail("root Ready proposal outcome unknown at deadline"))?
    }
    /// Consumed commitment is necessary but not alone sufficient for client
    /// readiness. Verify the actual local committed directory descriptor and
    /// apply-time membership before exposing the same host to service assembly.
    pub async fn into_committed(self)->io::Result<RunningHost>{
        let result=async{
            use meta_raft::node::RootBootstrapStatus;
            if !self.running.peer_running()||!matches!(self.status().await?,RootBootstrapStatus::Committed(_))||!self.root.root_genesis_ready(&self.verified).await?{
                return Err(fail("actual signed root genesis/all-voter Ready not committed"))
            }
            let descriptor=self.root.local_root_peer_descriptor().await?;
            if descriptor!=self.verified.manifest().descriptor{return Err(fail("actual root descriptor differs from signed genesis"))}
            Ok::<_,io::Error>(())
        }.await;
        if let Err(error)=result{let _=self.running.shutdown().await;return Err(error)}
        Ok(self.running)
    }
    pub async fn shutdown(self)->io::Result<()>{self.running.shutdown().await}
}

/// Starts the same actual Raft/physical owner and the same original bounded
/// peer listener. Only an independently verified signed enrollment and
/// exact launcher process identity may enter this explicit root path.
pub async fn start_root<R:meta_service::bootstrap_peer::CommittedRootPeerResolver>(
    validated:ValidatedHost,mode:RootStart,
    verified:Arc<meta_protocol::bootstrap_model::VerifiedRootBootstrap>,genesis_command:meta_protocol::root_genesis::RootGenesisCommand,actual_process_incarnation:&[u8],
    current:Arc<R>,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    provider:Arc<CryptoProvider>,archive_authority:Arc<dyn meta_raft::state_machine::SnapshotArchiveAuthority>
)->io::Result<BootstrappingHost<R>>{
    use meta_service::bootstrap_peer::RootPeerTransition;
    use meta_raft::node::{PreparedRootBootstrap,RunningRootBootstrap};
    let end=end_after(validated.startup)?;
    if validated.groups.len()!=1{return Err(fail("explicit initial root host requires exactly one local group"))}
    let spec=validated.groups.into_iter().next().ok_or_else(||fail("missing local root"))?;
    let tls=trust(validated.tls)?;
    let now=clock.now()?;
    if genesis_command.digest().map_err(|e|io::Error::other(e.to_string()))?!=verified.manifest().root_genesis_sha256||
        {let body=genesis_command.body().map_err(|e|io::Error::other(e.to_string()))?;body.group!=verified.manifest().descriptor||body.unreleased_max_log_entries!=verified.manifest().unreleased_max_log_entries||body.unreleased_max_log_bytes!=verified.manifest().unreleased_max_log_bytes}{return Err(fail("exact original signed root genesis body required"))}
    verified.require_current(now).map_err(|e|io::Error::other(e.to_string()))?;
    verified.require_process(&spec.placement,tls.leaf,actual_process_incarnation).map_err(|e|io::Error::other(e.to_string()))?;
    let resolver=Arc::new(RootPeerTransition::new(verified.clone(),spec.placement.clone(),tls.leaf,actual_process_incarnation,current,clock.clone())?);
    let permits=Arc::new(Semaphore::new(validated.blocking_workers));
    let listener=timeout_at(end,TcpListener::bind(validated.peer_bind)).await.map_err(|_|fail("root peer listener bind deadline"))??;
    let collector=Arc::new(std::sync::OnceLock::new());
    let network={
        let capture=collector.clone();
        let local=spec.placement.clone();let resolver=resolver.clone();let roots=tls.roots.clone();
        let crypto=provider;let identity=tls.identity.clone();let io_permits=permits.clone();let connect=validated.connect;
        move|guard,limits|{
            let factory=PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits)?;
            capture.set(factory.clone()).map_err(|_|fail("actual root peer factory already constructed"))?;Ok(factory)
        }
    };
    let prepared:PreparedRootBootstrap=timeout_at(end,async{
        match mode{
            RootStart::Fresh=>PreparedGroup::prepare_new_root(&spec.directory,&spec.placement,spec.storage,spec.raft,network,permits,verified.clone(),&genesis_command,tls.leaf,actual_process_incarnation,now).await,
            RootStart::ResumePending=>PreparedGroup::resume_pending_root(&spec.directory,&spec.placement,spec.storage,spec.raft,network,permits,verified.clone(),&genesis_command,tls.leaf,actual_process_incarnation,now).await,
        }
    }).await.map_err(|_|fail("actual signed root preparation deadline"))??;
    let collector=collector.get().ok_or_else(||fail("actual root peer factory absent"))?.clone();
    let RunningRootBootstrap{group,initializer,genesis,ready}=prepared.run();
    let map=BTreeMap::from([(group.placement().group_id.clone(),group.clone())]);
    let mut running=RunningHost{groups:map,peer_stop:None,peer_task:None,shutdown:validated.shutdown};
    let startup=async{
        resolver.bind(group.clone()).await?;
        let (service,_registration)=PeerService::new(vec![group.clone()],resolver,archive_authority,validated.max_groups,validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),validated.max_per_connection)?;
        let (stop_tx,stop_rx)=oneshot::channel();running.peer_stop=Some(stop_tx);
        let (ready_tx,ready_rx)=oneshot::channel();
        running.peer_task=Some(tokio::spawn(service.serve(listener,tls.identity,tls.ca,ready_tx,async move{let _=stop_rx.await;})));
        ready_rx.await.map_err(|_|fail("actual root peer TLS listener not confirmed"))?;
        if let Some(initializer)=initializer{
            // Exactly one actual invocation. Timeout/unknown remains unknown:
            // explicit recovery checks durable local state, never blindly retries.
            initializer.initialize(clock.now()?).await?;
        }
        loop{
            if !running.peer_running(){return Err(fail("root peer listener exited before initialization"))}
            if group.initial_membership_applied().await?{break}
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_,io::Error>(())
    };
    let result=timeout_at(end,startup).await.map_err(|_|fail("actual signed root initialization deadline")).and_then(|v|v);
    if let Err(error)=result{let _=running.shutdown().await;return Err(error)}
    let status=match timeout_at(end,group.bootstrap_marker_status(&verified)).await{
        Ok(Ok(status))=>status,
        Ok(Err(error))=>{let _=running.shutdown().await;return Err(error)},
        Err(_)=>{let _=running.shutdown().await;return Err(fail("actual root marker read deadline"))}
    };
    let proposer=if status==meta_raft::node::RootBootstrapStatus::Pending{Some(genesis)}else{None};
    Ok(BootstrappingHost{running,root:group,verified,proposer,ready:Some(ready),genesis_command,collector,operation_timeout:validated.peer_rpc,clock})
}

/// Explicit ordinary restart of an already released root on its current
/// durable enrolled process. A root cannot need its own quorum before its
/// authenticated Raft peer listener starts. This is not an unsigned
/// bootstrap, not a stale static roster, and never a fallback from failure.
pub async fn start_existing_root<R:HostAuthority+meta_service::bootstrap_peer::CommittedRootPeerResolver>(
    mut validated:ValidatedHost,root_group_id:&[u8],actual_process_incarnation:&[u8],current:Arc<R>,provider:Arc<CryptoProvider>,
    archive_authority:Arc<dyn meta_raft::state_machine::SnapshotArchiveAuthority>
)->io::Result<RunningHost>{
    let end=end_after(validated.startup)?;
    let root_index=validated.groups.iter().position(|v|v.placement.group_id==root_group_id).ok_or_else(||fail("explicit current local root placement absent"))?;
    let spec=validated.groups.remove(root_index);
    let tls=trust(validated.tls)?;
    let permits=Arc::new(Semaphore::new(validated.blocking_workers));
    let listener=timeout_at(end,TcpListener::bind(validated.peer_bind)).await.map_err(|_|fail("root peer listener bind deadline"))??;
    let network={
        let local=spec.placement.clone();let resolver=current.clone();let roots=tls.roots.clone();
        let crypto=provider.clone();let identity=tls.identity.clone();let io_permits=permits.clone();let connect=validated.connect;
        move|guard,limits|PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits)
    };
    let prepared=timeout_at(end,PreparedGroup::open_existing(&spec.directory,&spec.placement,spec.storage,spec.raft,network,permits.clone()))
        .await.map_err(|_|fail("actual existing root recovery deadline"))??;
    let authorized=timeout_at(end,prepared.authorize_existing_root(tls.leaf,actual_process_incarnation))
        .await.map_err(|_|fail("actual local root enrolled process authorization deadline"))??;
    let group=authorized.run();
    let mut running=RunningHost{groups:BTreeMap::from([(group.placement().group_id.clone(),group.clone())]),peer_stop:None,peer_task:None,shutdown:validated.shutdown};
    let startup=async{
        current.bind_local_root(group.clone())?;
        let (service,registration)=PeerService::new(vec![group.clone()],current.clone(),archive_authority,validated.max_groups,validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),validated.max_per_connection)?;
        let (stop_tx,stop_rx)=oneshot::channel();running.peer_stop=Some(stop_tx);
        let (ready_tx,ready_rx)=oneshot::channel();
        running.peer_task=Some(tokio::spawn(service.serve(listener,tls.identity.clone(),tls.ca,ready_tx,async move{let _=stop_rx.await;})));
        ready_rx.await.map_err(|_|fail("actual existing root peer TLS listener not confirmed"))?;
        group.wait_for_recovery(remaining(end)?).await?;
        let descriptor=group.local_root_peer_descriptor().await?;
        let own=descriptor.require_peer(group.placement().node_id,group.placement().storage_generation,tls.leaf).map_err(|e|io::Error::other(e.to_string()))?;
        if &own.placement!=group.placement()||own.process_incarnation!=actual_process_incarnation{
            return Err(fail("current committed root local enrollment changed during restart"))
        }
        // Only after the actual root peer listener is live can current
        // root quorum authorize other colocated placements. Same global
        // host permit/liveness and listener registration, no second server.
        for spec in validated.groups{
            let grant=current.authorize_local(&spec.placement,tls.leaf).await?;
            if grant.placement!=spec.placement||grant.peer_leaf_sha256!=tls.leaf||grant.process_incarnation!=actual_process_incarnation{
                return Err(fail("current colocated group placement/process denied"))
            }
            let local=spec.placement.clone();let resolver=current.clone();let roots=tls.roots.clone();
            let crypto=provider.clone();let identity=tls.identity.clone();let io_permits=permits.clone();let connect=validated.connect;
            let prepared=PreparedGroup::open_existing(&spec.directory,&spec.placement,spec.storage,spec.raft,
                move|guard,limits|PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits),permits.clone()).await?;
            if current.authorize_local(&spec.placement,tls.leaf).await?!=grant{return Err(fail("colocated group enrollment changed during durable open"))}
            let node=prepared.authorize_existing(&grant.membership)?.run();
            // Put the running owner under host shutdown custody *before*
            // registering it, so registration/recovery error never leaks it.
            running.groups.insert(node.placement().group_id.clone(),node.clone());
            registration.register(node.clone())?;
            node.wait_for_recovery(remaining(end)?).await?;
            let now=current.authorize_local(node.placement(),tls.leaf).await?;
            if now.placement!=*node.placement()||now.peer_leaf_sha256!=tls.leaf||now.process_incarnation!=actual_process_incarnation{
                return Err(fail("colocated group enrollment changed during recovery"))
            }
            node.require_current_membership(&now.membership).await?;
        }
        if !running.peer_running(){return Err(fail("actual existing root peer listener exited"))}
        Ok::<_,io::Error>(())
    };
    let result=timeout_at(end,startup).await.map_err(|_|fail("actual existing root listener/recovery deadline")).and_then(|v|v);
    if let Err(error)=result{let _=running.shutdown().await;return Err(error)}
    Ok(running)
}
