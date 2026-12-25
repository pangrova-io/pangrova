//! Actual existing local-group host supervisor. Missing groups are never
//! created on ordinary serve/reopen; explicit signed bootstrap is a separate
//! command owned by the same original committed directory authorization.
use crate::bootstrap_input::PendingTargetBootstrapInput;
use crate::config::{PeerTlsMaterial,ValidatedGroup,ValidatedHost};
use crate::remote_root_authority::{RemoteHostAuthority,RemotePendingRootAuthority,RemoteRootAuthority};
use meta_protocol::{command_model::{InstantValue,TypedResponse},group_provision_model::{GroupActivationProof,RootGroupAction,RootGroupIntent,RootGroupOutcome},root_directory_model::GroupDescriptor,state_model::GroupPlacementIdentity,storage_model::{PersistedLogId,PersistedMembership,PersistedStoredMembership}};
use meta_raft::node::{GroupRecoveryRuntime,PreparedGroup,RunningGroup};
use meta_raft::state_machine::{LocalRootRecoveryIdentity,read_deadline::ReadDeadline};
use meta_service::{peer_network::{GroupBootstrapClient,PeerEndpointResolver,PeerNetworkFactory},peer_service::{CommittedPeerResolver,PeerService},remote_directory_client::RemoteDirectoryClient};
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
    pub descriptor:meta_protocol::root_directory_model::GroupDescriptor,
    pub qualified:meta_protocol::group_provision_model::QualifiedGroupProvision,
    pub root_applied:meta_protocol::storage_model::PersistedLogId,
}
impl LocalPlacementGrant{
    fn same_enrollment(&self,newer:&Self)->bool{self.placement==newer.placement&&self.process_incarnation==newer.process_incarnation&&self.membership==newer.membership&&self.peer_leaf_sha256==newer.peer_leaf_sha256&&self.descriptor==newer.descriptor&&self.qualified==newer.qualified&&self.root_applied.at_or_before(newer.root_applied)}
}
pub trait HostAuthority:CommittedPeerResolver+PeerEndpointResolver{
    fn authorize_local<'a>(&'a self,placement:&'a GroupPlacementIdentity,actual_peer_leaf_sha256:[u8;32])
        ->impl Future<Output=io::Result<LocalPlacementGrant>>+Send+'a;
}
pub(crate) struct Tls{
    pub(crate) roots:Arc<RootCertStore>,pub(crate) ca:Certificate,pub(crate) identity:Identity,pub(crate) leaf:[u8;32],
}
fn parse_certs(bytes:&[u8])->io::Result<Vec<CertificateDer<'static>>>{
    let certs=CertificateDer::pem_slice_iter(bytes).collect::<Result<Vec<_>,_>>().map_err(|_|fail("invalid PEM certificate chain"))?;
    if certs.is_empty()||certs.len()>8||certs.iter().any(|c|c.is_empty()||c.len()>65536){
        return Err(fail("certificate chain outside exact configured host bounds"))
    }
    Ok(certs)
}
pub(crate) fn trust(material:PeerTlsMaterial)->io::Result<Tls>{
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
    recovery:Option<(Arc<meta_service::root_backup_supervisor::RootBackupSupervisor<meta_service::backup_provider_client::RootProviderResolver>>,[u8;32])>,
    witness_spool:Option<Arc<meta_service::witness_spool::WitnessSpoolPool>>,recovery_operation:Duration,
    activation_config:Option<GroupActivationConfig>,
    activation_task:Option<(oneshot::Sender<()>,JoinHandle<()>)>,
}
impl RunningHost{
    pub fn group(&self,group_id:&[u8])->Option<Arc<RunningGroup>>{self.groups.get(group_id).cloned()}
    pub fn group_count(&self)->usize{self.groups.len()}
    pub async fn run_root_recovery(&self,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->io::Result<meta_service::root_backup_supervisor::RootBackupRunResult>{
        let(supervisor,credential)=self.recovery.as_ref().ok_or_else(||fail("actual root recovery owner not bound"))?;
        supervisor.run(*credential,deadline).await
    }
    /// Actual peer listener liveness; not a fabricated quorum/readiness flag.
    pub fn peer_running(&self)->bool{self.peer_task.as_ref().is_some_and(|task|!task.is_finished())}

    /// No new writes/requests after user/admin listener owners stop admitting;
    /// actual Raft owners shut down, then private peer listener is drained.
    /// An uncertain timeout is an error, not a clean-shutdown claim.
    pub async fn shutdown(self)->io::Result<()>{
        let end=end_after(self.shutdown)?;self.shutdown_at(end).await
    }
    async fn shutdown_at(mut self,end:Instant)->io::Result<()>{
        let mut problem=None;
        if let Some((stop,mut task))=self.activation_task.take(){
            let _=stop.send(());
            if !matches!(timeout_at(end,&mut task).await,Ok(Ok(()))){task.abort();problem=Some(fail("pending group activation task shutdown not confirmed"));}
        }
        self.activation_config=None;
        let tracked:Vec<std::sync::Weak<RunningGroup>>=self.groups.values().map(Arc::downgrade).collect();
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
        // Release host-owned references and confirm detached HTTP/2 stream tasks
        // finish dropping RunningGroup (and RocksDB LOCK) within the same deadline.
        self.recovery.take();
        self.witness_spool.take();
        self.groups.clear();
        while tracked.iter().any(|owner|owner.strong_count()>0){
            let Ok(delay)=remaining(end) else{
                problem=Some(fail("actual physical group owner still retained at shutdown deadline"));
                break;
            };
            tokio::time::sleep(delay.min(Duration::from_millis(5))).await;
        }
        problem.map_or(Ok(()),Err)
    }
}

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
    #[cfg(test)]
    pub(crate) fn weak_owner_for_test(&self)->std::sync::Weak<RunningGroup>{Arc::downgrade(&self.root)}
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
    pub async fn into_committed(mut self)->io::Result<RunningHost>{
        let result=async{
            use meta_raft::node::RootBootstrapStatus;
            if !self.running.peer_running()||!matches!(self.status().await?,RootBootstrapStatus::Committed(_))||!self.root.root_genesis_ready(&self.verified).await?{
                return Err(fail("actual signed root genesis/all-voter Ready not committed"))
            }
            let descriptor=self.root.local_root_peer_descriptor().await?;
            if descriptor!=self.verified.manifest().descriptor{return Err(fail("actual root descriptor differs from signed genesis"))}
            Ok::<_,io::Error>(())
        }.await;
        if let Err(error)=result{
            let Self{running,root,verified,proposer,ready,genesis_command,collector,clock,..}=self;
            drop((root,verified,proposer,ready,genesis_command,collector,clock));
            let _=running.shutdown().await;
            return Err(error)
        }
        if let Err(error)=self.running.start_group_activation(){let _=self.running.shutdown().await;return Err(error)}
        Ok(self.running)
    }
    pub async fn shutdown(self)->io::Result<()>{
        let Self{running,root,verified,proposer,ready,genesis_command,collector,clock,..}=self;
        drop((root,verified,proposer,ready,genesis_command,collector,clock));
        running.shutdown().await
    }
}

/// Starts the same actual Raft/physical owner and the same original bounded
/// peer listener. Only an independently verified signed enrollment and
/// exact launcher process identity may enter this explicit root path.
pub async fn start_root<R:meta_service::bootstrap_peer::CommittedRootPeerResolver>(
    mut validated:ValidatedHost,mode:RootStart,
    verified:Arc<meta_protocol::bootstrap_model::VerifiedRootBootstrap>,genesis_command:meta_protocol::root_genesis::RootGenesisCommand,actual_process_incarnation:&[u8],
    current:Arc<R>,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    provider:Arc<CryptoProvider>
)->io::Result<BootstrappingHost<R>>{
    use meta_service::bootstrap_peer::RootPeerTransition;
    use meta_raft::node::{PreparedRootBootstrap,RunningRootBootstrap};
    let end=end_after(validated.startup)?;
    if validated.groups.len()!=1{return Err(fail("explicit initial root host requires exactly one local group"))}
    let backup_provider=validated.take_root_provider()?;
    let spec=validated.groups.into_iter().next().ok_or_else(||fail("missing local root"))?;
    let tls=trust(validated.tls)?;
    let assembly=crate::root_provider_assembly::RootProviderAssembly::new(backup_provider,&tls,actual_process_incarnation,spec.storage.snapshot,
        clock.clone(),provider.clone(),validated.connect,validated.recovery_operation,validated.ack_persistence,validated.provider_io_workers)?;
    let recovery=assembly.context(spec.placement.clone());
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
        let crypto=provider.clone();let identity=tls.identity.clone();let io_permits=permits.clone();let connect=validated.connect;
        move|guard,limits|{
            let factory=PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits)?;
            capture.set(factory.clone()).map_err(|_|fail("actual root peer factory already constructed"))?;Ok(factory)
        }
    };
    let prepared:PreparedRootBootstrap=timeout_at(end,async{
        match mode{
            RootStart::Fresh=>PreparedGroup::prepare_new_root(&spec.directory,&spec.placement,spec.storage,spec.raft,network,permits,verified.clone(),&genesis_command,tls.leaf,actual_process_incarnation,now,recovery).await,
            RootStart::ResumePending=>PreparedGroup::resume_pending_root(&spec.directory,&spec.placement,spec.storage,spec.raft,network,permits,verified.clone(),&genesis_command,tls.leaf,actual_process_incarnation,now,recovery).await,
        }
    }).await.map_err(|_|fail("actual signed root preparation deadline"))??;
    let collector=collector.get().ok_or_else(||fail("actual root peer factory absent"))?.clone();
    let RunningRootBootstrap{group,initializer,genesis,ready}=prepared.run();
    let map=BTreeMap::from([(group.placement().group_id.clone(),group.clone())]);
    let activation_config=GroupActivationConfig{
        root_group_id:group.placement().group_id.clone(),identity:tls.identity.clone(),roots:tls.roots.clone(),crypto:provider.clone(),clock:clock.clone(),
        connect:validated.connect,operation:validated.peer_rpc,leaf:tls.leaf,process:actual_process_incarnation.to_vec(),
    };
    let mut running=RunningHost{groups:map,peer_stop:None,peer_task:None,shutdown:validated.shutdown,recovery:None,witness_spool:Some(assembly.witness_spool()),recovery_operation:validated.recovery_operation,activation_config:Some(activation_config),activation_task:None};
    let startup=async{
        resolver.bind(group.clone()).await?;
        running.recovery=Some((Arc::new(assembly.bind(group.clone(),Arc::new(collector.clone()))?),assembly.admin_certificate()));
        let (service,_registration)=PeerService::new(vec![group.clone()],resolver,assembly.authority(),validated.max_groups,validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),validated.max_per_connection,assembly.local(),clock.clone(),validated.recovery_operation,
            Arc::new(Semaphore::new(validated.peer_recovery_requests)),Arc::new(Semaphore::new(validated.peer_role_requests)),Arc::new(Semaphore::new(validated.root_directory_requests)),None)?;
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

/// Explicit ordinary restart of an Ready committed root on its current
/// durable enrolled process. A root cannot need its own quorum before its
/// authenticated Raft peer listener starts. This is not an unsigned
/// bootstrap, not a stale static roster, and never a fallback from failure.
pub async fn start_existing_root<R:HostAuthority+meta_service::bootstrap_peer::CommittedRootPeerResolver>(
    mut validated:ValidatedHost,root_group_id:&[u8],actual_process_incarnation:&[u8],current:Arc<R>,provider:Arc<CryptoProvider>,
    clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>
)->io::Result<RunningHost>{
    let end=end_after(validated.startup)?;
    let root_index=validated.groups.iter().position(|v|v.placement.group_id==root_group_id).ok_or_else(||fail("explicit current local root placement absent"))?;
    let backup_provider=validated.take_root_provider()?;
    let spec=validated.groups.remove(root_index);
    let tls=trust(validated.tls)?;
    let assembly=crate::root_provider_assembly::RootProviderAssembly::new(backup_provider,&tls,actual_process_incarnation,spec.storage.snapshot,
        clock.clone(),provider.clone(),validated.connect,validated.recovery_operation,validated.ack_persistence,validated.provider_io_workers)?;
    let recovery=assembly.context(spec.placement.clone());
    let permits=Arc::new(Semaphore::new(validated.blocking_workers));
    let listener=timeout_at(end,TcpListener::bind(validated.peer_bind)).await.map_err(|_|fail("root peer listener bind deadline"))??;
    let collector=Arc::new(std::sync::OnceLock::new());
    let network={
        let capture=collector.clone();
        let local=spec.placement.clone();let resolver=current.clone();let roots=tls.roots.clone();
        let crypto=provider.clone();let identity=tls.identity.clone();let io_permits=permits.clone();let connect=validated.connect;
        move|guard,limits|{
            let factory=PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits)?;
            capture.set(factory.clone()).map_err(|_|fail("actual root peer factory already constructed"))?;Ok(factory)
        }
    };
    let prepared=timeout_at(end,PreparedGroup::open_existing(&spec.directory,&spec.placement,spec.storage,spec.raft,network,permits.clone(),recovery))
        .await.map_err(|_|fail("actual existing root recovery deadline"))??;
    let authorized=timeout_at(end,prepared.authorize_existing_root(tls.leaf,actual_process_incarnation))
        .await.map_err(|_|fail("actual local root enrolled process authorization deadline"))??;
    let group=authorized.run();
    let activation_config=GroupActivationConfig{
        root_group_id:group.placement().group_id.clone(),identity:tls.identity.clone(),roots:tls.roots.clone(),crypto:provider.clone(),clock:clock.clone(),
        connect:validated.connect,operation:validated.peer_rpc,leaf:tls.leaf,process:actual_process_incarnation.to_vec(),
    };
    let mut running=RunningHost{groups:BTreeMap::from([(group.placement().group_id.clone(),group.clone())]),peer_stop:None,peer_task:None,shutdown:validated.shutdown,recovery:None,witness_spool:Some(assembly.witness_spool()),recovery_operation:validated.recovery_operation,activation_config:Some(activation_config),activation_task:None};
    let startup=async{
        current.bind_local_root(group.clone())?;
        let factory=collector.get().ok_or_else(||fail("actual root peer factory absent"))?.clone();
        running.recovery=Some((Arc::new(assembly.bind(group.clone(),Arc::new(factory))?),assembly.admin_certificate()));
        let (service,registration)=PeerService::new(vec![group.clone()],current.clone(),assembly.authority(),validated.max_groups,validated.peer_rpc,
            Arc::new(Semaphore::new(validated.peer_requests)),validated.max_per_connection,assembly.local(),clock.clone(),validated.recovery_operation,
            Arc::new(Semaphore::new(validated.peer_recovery_requests)),Arc::new(Semaphore::new(validated.peer_role_requests)),Arc::new(Semaphore::new(validated.root_directory_requests)),None)?;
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
                move|guard,limits|PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect,io_permits),permits.clone(),assembly.context(spec.placement.clone())).await?;
            let fresh=current.authorize_local(&spec.placement,tls.leaf).await?;
            if !grant.same_enrollment(&fresh){return Err(fail("colocated group enrollment changed during durable open"))}
            let node=prepared.authorize_existing_target(&fresh.descriptor,&fresh.qualified,fresh.root_applied,tls.leaf,actual_process_incarnation)?.run();
            // Put the running owner under host shutdown custody *before*
            // registering it, so registration/recovery error never leaks it.
            running.groups.insert(node.placement().group_id.clone(),node.clone());
            registration.register(node.clone())?;
            node.wait_for_recovery(remaining(end)?).await?;
            let now=current.authorize_local(node.placement(),tls.leaf).await?;
            if !fresh.same_enrollment(&now)||now.placement!=*node.placement()||now.peer_leaf_sha256!=tls.leaf||now.process_incarnation!=actual_process_incarnation{
                return Err(fail("colocated group enrollment changed during recovery"))
            }
            node.require_current_membership(&now.membership).await?;
        }
        if !running.peer_running(){return Err(fail("actual existing root peer listener exited"))}
        Ok::<_,io::Error>(())
    };
    let result=timeout_at(end,startup).await.map_err(|_|fail("actual existing root listener/recovery deadline")).and_then(|v|v);
    if let Err(error)=result{let _=running.shutdown().await;return Err(error)}
    if let Err(error)=running.start_group_activation(){let _=running.shutdown().await;return Err(error)}
    Ok(running)
}

pub struct RunningUserHost{
    host:RunningHost,
    stop:Option<oneshot::Sender<()>>,
    task:JoinHandle<io::Result<()>>,
    maintenance:Option<(oneshot::Sender<()>,JoinHandle<()>)>,
}
impl RunningUserHost{
    pub async fn run_root_recovery(&self,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)->io::Result<meta_service::root_backup_supervisor::RootBackupRunResult>{
        self.host.run_root_recovery(deadline).await
    }

    /// Run one bounded maintenance loop on the existing owner. A stop
    /// request prevents new ticks; in-flight original provider/ACK work
    /// drains before the user reverse authority or actual Raft is stopped.
    pub fn start_floor_maintenance(&mut self)->io::Result<()>{
        if self.maintenance.is_some(){return Err(fail("invalid duplicate root maintenance task"))}
        let(supervisor,credential)=self.host.recovery.as_ref().ok_or_else(||fail("actual root recovery owner not bound"))?;
        let supervisor=supervisor.clone();let credential=*credential;
        let(stop,mut stopped)=oneshot::channel();
        let task=tokio::spawn(async move{
            let mut previous=None;
            loop{
                tokio::select!{biased;_= &mut stopped=>break,_=tokio::time::sleep(Duration::from_millis(meta_raft::state_machine::read_deadline::RECOVERY_MAINTENANCE_POLL_MILLIS))=>{}}
                let result=supervisor.maintenance_tick(credential).await;
                match result{
                    Ok(())=>{previous=None;}
                    Err(e)=>{let msg=e.to_string();if previous.as_ref()!=Some(&msg){eprintln!("root maintenance held: {msg}");previous=Some(msg);}}
                }
            }
        });
        self.maintenance=Some((stop,task));Ok(())
    }

    pub fn user_running(&self)->bool{!self.task.is_finished()&&self.host.peer_running()}
    pub async fn shutdown(self)->io::Result<()>{
        let end=end_after(self.host.shutdown)?;self.shutdown_at(end).await
    }
    pub async fn shutdown_at(mut self,end:Instant)->io::Result<()>{
        let mut failed=false;
        if let Some((stop,mut task))=self.maintenance.take(){
            let _=stop.send(());
            if !matches!(timeout_at(end,&mut task).await,Ok(Ok(()))){task.abort();failed=true;}
        }
        if let Some(stop)=self.stop.take(){let _=stop.send(());}
        // Stop new user calls before shutting down any Raft owner. The same
        // deadline governs both stages, no second time window on cancellation.
        match timeout_at(end,&mut self.task).await{
            Ok(Ok(Ok(())))=>{},
            _=>{self.task.abort();failed=true;}
        }
        let result=self.host.shutdown_at(end).await;
        if failed||Instant::now()>=end{return Err(fail("actual user/peer/Raft host shutdown not confirmed"))}
        result
    }
}
pub struct UserListenerConfig{
    pub(crate) bind:std::net::SocketAddr,
    pub(crate) tls:PeerTlsMaterial,
    pub(crate) max_groups:usize,
    pub(crate) requests:usize,
    pub(crate) admin_requests:usize,pub(crate) provider_control_requests:usize,
    pub(crate) per_connection:usize,
    pub(crate) max_message_bytes_total:usize,
    pub(crate) startup:Duration,
    pub(crate) admission:crate::user_admission::UserAdmissionLimits,
}
impl RunningHost{
    pub async fn start_user_listener(self,root_group_id:&[u8],cfg:UserListenerConfig,
        clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,crypto:Arc<CryptoProvider>)->io::Result<RunningUserHost>{
        // Only the host's exact Arc roster, not a second independently
        // configured group map. Caller route still checked by each service.
        let run=async{
            if cfg.bind.port()==0||cfg.max_groups==0||self.groups.len()>cfg.max_groups||
                cfg.requests==0||cfg.requests>Semaphore::MAX_PERMITS||cfg.admin_requests==0||cfg.provider_control_requests==0||cfg.per_connection==0||
                cfg.per_connection>cfg.requests||cfg.admission.charged_bytes(cfg.requests,cfg.admin_requests,cfg.provider_control_requests,cfg.per_connection)?!=cfg.max_message_bytes_total{
                return Err(fail("invalid finite user listener admission"));
            }
            let root=self.group(root_group_id).ok_or_else(||fail("exact local root owner missing"))?;
            let tls=trust(cfg.tls)?;
            let end=end_after(cfg.startup)?;
            let ordinary=Arc::new(Semaphore::new(cfg.requests));
            let seal=Arc::new(meta_service::read_cursor_seal::ReadCursorSeal::new(crypto)?);
            let service=meta_service::anchor_service::ExecutionOwnerService::new(root.clone(),self.groups.values().cloned().collect(),
                cfg.max_groups,clock.clone(),ordinary.clone())?;
            let directory=meta_service::directory_route_service::RootDirectoryReadService::new(root.clone(),clock.clone(),ordinary.clone());
            let workers=meta_service::worker_registry_service::WorkerRegistryService::new(root.clone(),self.groups.values().cloned().collect(),
                cfg.max_groups,clock.clone(),ordinary.clone(),cfg.admission.worker_list_sessions,cfg.admission.worker_scan_bytes,seal.clone())?;
            let coordinators=meta_service::coordinator_membership_service::CoordinatorMembershipService::new(root.clone(),clock.clone(),ordinary,seal.clone(),
                cfg.admission.catalog_sessions,cfg.admission.catalog_capture_records,cfg.admission.catalog_capture_bytes,cfg.admission.catalog_total_bytes,
                cfg.admission.catalog_workflow_millis)?;
            let journal=meta_service::query_journal_service::QueryJournalService::new(root.clone(),clock.clone(),seal,
                Arc::new(Semaphore::new(cfg.admission.query_journal_requests)));
            let task_windows=meta_service::task_window_service::TaskWindowService::new(root.clone(),self.groups.values().cloned().collect(),
                cfg.max_groups,clock.clone(),cfg.admission.task_window_requests)?;
            let admin=meta_service::root_recovery_service::RootRecoveryService::new(root.clone(),clock.clone(),Arc::new(Semaphore::new(cfg.admin_requests)));
            let provider=meta_service::backup_authority_service::BackupAuthorityService::new(root.clone(),clock.clone(),Arc::new(Semaphore::new(cfg.provider_control_requests)),self.witness_spool.as_ref().ok_or_else(||fail("actual captured witness spool absent"))?.clone(),self.recovery_operation)?;
            let source=meta_service::source_authority_service::SourceAuthorityService::new(root.clone(),clock.clone(),cfg.admission.source_requests)?;
            let bootstrap=meta_service::source_bootstrap_service::SourceBootstrapService::new(root.clone(),clock.clone(),cfg.admission.source_bootstrap_requests)?;
            let groups=meta_service::root_group_service::RootGroupProvisionService::new(root,clock,cfg.admission.group_provision_requests)?;
            let listener=timeout_at(end,TcpListener::bind(cfg.bind)).await.map_err(|_|fail("user listener bind deadline"))??;
            let (stop,recv)=oneshot::channel();let (ready,started)=oneshot::channel();
            let mut task=tokio::spawn(async move{
                use tonic::transport::{Server,ServerTlsConfig};
                let tls=ServerTlsConfig::new().identity(tls.identity).client_ca_root(tls.ca).client_auth_optional(false);
                use crate::user_admission::{ORDINARY_WIRE_BYTES,LARGE_WIRE_BYTES};
                use meta_service::bounded_transport::bounded_incoming;
                use meta_protocol::rpc::coordinator_membership_service_server::CoordinatorMembershipServiceServer;
                let incoming=bounded_incoming(listener,cfg.admission.max_connections)?;
                let router=Server::builder().concurrency_limit_per_connection(cfg.per_connection).max_concurrent_streams(Some(cfg.per_connection as u32))
                    .tls_config(tls).map_err(|_|fail("user TLS config rejected"))?
                    .add_service(service.into_server()).add_service(meta_protocol::rpc::root_directory_read_service_server::RootDirectoryReadServiceServer::new(directory).max_decoding_message_size(ORDINARY_WIRE_BYTES).max_encoding_message_size(ORDINARY_WIRE_BYTES)).add_service(admin.into_server()).add_service(provider.into_server())
                    .add_service(meta_service::worker_registry_transport::WorkerRegistryTransport::new(workers))
                    .add_service(CoordinatorMembershipServiceServer::new(coordinators).max_decoding_message_size(ORDINARY_WIRE_BYTES).max_encoding_message_size(LARGE_WIRE_BYTES))
                    .add_service(journal.into_server())
                    .add_service(task_windows.into_server())
                    .add_service(source.into_server()).add_service(bootstrap.into_server()).add_service(groups.into_server());
                ready.send(()).map_err(|_|fail("user startup no longer waiting"))?;
                router.serve_with_incoming_shutdown(incoming,async move{let _=recv.await;}).await
                    .map_err(|_|fail("actual user/admin/provider TLS listener stopped"))
            });
            if !matches!(timeout_at(end,started).await,Ok(Ok(())))||task.is_finished(){
                let _=stop.send(());
                if timeout_at(end,&mut task).await.is_err(){task.abort();}
                return Err(fail("actual user listener startup not confirmed"));
            }
            Ok((stop,task))
        }.await;
        match run{
            Ok((stop,task))=>Ok(RunningUserHost{host:self,stop:Some(stop),task,maintenance:None}),
            Err(e)=>{let _=self.shutdown().await;Err(e)}
        }
    }
}

#[derive(Clone)]
struct GroupActivationConfig{
    root_group_id:Vec<u8>,identity:Identity,roots:Arc<RootCertStore>,crypto:Arc<CryptoProvider>,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    connect:Duration,operation:Duration,leaf:[u8;32],process:Vec<u8>,
}
fn absolute_after(now:InstantValue,cap:Duration)->io::Result<InstantValue>{
    let n=u64::from(now.nano)+u64::from(cap.subsec_nanos());
    let seconds=cap.as_secs().checked_add(n/1_000_000_000).and_then(|v|i64::try_from(v).ok()).ok_or_else(||fail("absolute deadline overflow"))?;
    Ok(InstantValue{epoch_second:now.epoch_second.checked_add(seconds).ok_or_else(||fail("absolute deadline overflow"))?,nano:(n%1_000_000_000) as u32})
}
fn read_failure(error:meta_raft::state_machine::ReadFailure)->io::Error{io::Error::other(format!("root group authority unavailable: {error:?}"))}
impl RunningHost{
    fn start_group_activation(&mut self)->io::Result<()>{
        if self.activation_task.is_some(){return Err(fail("pending group activation task already started"))}
        let Some(config)=self.activation_config.clone() else{return Ok(())};
        let root=self.groups.get(&config.root_group_id).cloned().ok_or_else(||fail("actual root activation owner absent"))?;
        let bootstrap=GroupBootstrapClient::new(config.identity.clone(),config.roots.clone(),config.crypto.clone(),config.connect,config.clock.clone())?;
        let(stop,mut stopped)=oneshot::channel();
        let task=tokio::spawn(async move{
            let mut previous=None;
            loop{
                tokio::select!{biased;_=&mut stopped=>break,_=tokio::time::sleep(Duration::from_millis(500))=>{}}
                match collect_pending_group_activations(&root,&bootstrap,&config).await{
                    Ok(())=>{previous=None;}
                    Err(error)=>{let message=error.to_string();if previous.as_ref()!=Some(&message){eprintln!("pending group activation held: {message}");previous=Some(message);}}
                }
            }
        });
        self.activation_task=Some((stop,task));Ok(())
    }
}
async fn collect_pending_group_activations(root:&Arc<RunningGroup>,bootstrap:&GroupBootstrapClient,config:&GroupActivationConfig)->io::Result<()>{
    if !root.is_local_leader().await{return Ok(())}
    let now=config.clock.now()?;let cap=config.operation;let absolute=absolute_after(now,cap)?;
    let deadline=ReadDeadline::start_recovery(now,absolute,cap).map_err(|_|fail("pending group activation read deadline"))?;
    let pending=root.pending_group_activations(deadline,config.clock.clone()).await.map_err(read_failure)?;
    for candidate in pending{
        let root_node=candidate.root_descriptor.replica_nodes.iter().find(|node|node.placement==*root.placement())
            .ok_or_else(||fail("current root descriptor omits activation collector"))?;
        if !root_node.voter||root_node.peer_certificate_sha256!=config.leaf||root_node.process_incarnation!=config.process{
            return Err(fail("current root activation collector enrollment differs"))
        }
        let descriptor=&candidate.pending.original.manifest.descriptor;
        if descriptor.cluster_incarnation!=root.placement().cluster_incarnation||descriptor.group_id==root.placement().group_id{
            return Err(fail("pending target descriptor differs from current root"))
        }
        let authorization_sha256=candidate.pending.authorization_sha256().map_err(|_|fail("pending target authorization digest invalid"))?;
        let manifest_sha256=candidate.pending.original.manifest.digest().map_err(|_|fail("pending target manifest digest invalid"))?;
        let mut acks=Vec::with_capacity(descriptor.replica_nodes.len());
        for node in &descriptor.replica_nodes{
            if !node.voter{return Err(fail("pending target descriptor contains non-voter"))}
            let now=config.clock.now()?;
            let expires=candidate.pending.expires_at();
            if now>=expires{return Err(fail("pending target authorization expired"))}
            let absolute=absolute_after(now,cap)?.min(expires);
            let target_deadline=ReadDeadline::start_recovery(now,absolute,cap).map_err(|_|fail("pending target witness deadline"))?;
            acks.push(bootstrap.collect(root.placement(),&config.process,candidate.root_membership,&candidate.pending,node,target_deadline).await?);
        }
        acks.sort_by_key(|ack|ack.placement.node_id);
        let committed_at=acks.first().ok_or_else(||fail("pending target returned no voter acks"))?.committed_at;
        if acks.iter().any(|ack|ack.committed_at!=committed_at){return Err(fail("pending target voter bootstrap witnesses differ"))}
        let proof=GroupActivationProof{root_created:candidate.pending.created,authorization_sha256,committed_at,acks};
        let proof_digest=proof.digest().map_err(|_|fail("pending target activation proof invalid"))?;
        proof.canonical_bytes().map_err(|_|fail("pending target activation proof noncanonical"))?;
        let mut operation_id=b"PANGROVA-GROUP-ACTIVATE-V1\0".to_vec();operation_id.extend(manifest_sha256);
        let now=config.clock.now()?;let absolute=absolute_after(now,cap)?;
        let intent=RootGroupIntent{operation_id,administrator_certificate:candidate.administrator_certificate,administrator_revision:candidate.administrator_revision,
            absolute_deadline:absolute,action:RootGroupAction::Activate{group_id:descriptor.group_id.clone(),proof}};
        intent.digest().map_err(|_|fail("pending target activation intent invalid"))?;
        let deadline=ReadDeadline::start_recovery(now,absolute,cap).map_err(|_|fail("pending target activation deadline"))?;
        match root.submit_original_root_group(candidate.route.clone(),intent,candidate.administrator_certificate,deadline,config.clock.clone()).await{
            Ok(TypedResponse::RootGroup(receipt)) if receipt.outcome==RootGroupOutcome::Activated&&receipt.group_id==descriptor.group_id&&
                receipt.created==candidate.pending.created&&receipt.commitment_sha256==proof_digest=>{},
            Ok(_)=>return Err(fail("pending target activation returned unexpected response")),
            Err(error)=>return Err(io::Error::other(format!("pending target activation denied: {error:?}"))),
        }
    }
    Ok(())
}

struct RemoteNoArchiveAuthority{permits:Arc<Semaphore>}
fn remote_no_archive()->io::Error{fail("remote-only host has no configured original snapshot archive authority")}
impl meta_raft::state_machine::SnapshotArchiveAuthority for RemoteNoArchiveAuthority{
    fn provider_io_permits(&self)->Arc<Semaphore>{self.permits.clone()}
    fn open_receipt_admission(&self,_: &GroupPlacementIdentity,_: meta_raft::state_machine::ReceiptAdmissionSelection,_: ReadDeadline,_: Arc<meta_raft::state_machine::ReceiptAdmissionObservationClock>)
        ->io::Result<Box<dyn meta_protocol::receipt_archive_model::index_pages::WitnessedArchiveReader+Send>>{Err(remote_no_archive())}
    fn open(&self,_: &GroupPlacementIdentity,_: &meta_raft::peer::VerifiedPeer,_: &meta_protocol::snapshot_model::SnapshotManifest,_: ReadDeadline)
        ->io::Result<Box<dyn meta_raft::state_machine::SnapshotArchiveSession>>{Err(remote_no_archive())}
    fn open_root_recovery(&self,_: &GroupPlacementIdentity,_: &meta_raft::peer::VerifiedPeer,_: &meta_protocol::snapshot_model::SnapshotManifest,_: ReadDeadline)
        ->io::Result<Box<dyn meta_raft::state_machine::RootRecoveryArchiveSession>>{Err(remote_no_archive())}
    fn open_floor_recovery(&self,_: &GroupPlacementIdentity,_: &meta_raft::state_machine::LocalRootRecoveryIdentity,_: &meta_protocol::group_recovery_floor::GroupRecoveryFloor,_: ReadDeadline)
        ->io::Result<Box<dyn meta_raft::state_machine::RootRecoveryArchiveSession>>{Err(remote_no_archive())}
}
fn remote_directory_client(remote:&crate::config::ValidatedRemoteAuthority,tls:&Tls,process:&[u8],clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    crypto:Arc<CryptoProvider>,connect:Duration,seed_timeout:Duration,requests:usize)->io::Result<Arc<RemoteDirectoryClient>>{
    let admission=Arc::new(Semaphore::new(requests));
    Ok(Arc::new(RemoteDirectoryClient::new(remote.seeds.clone(),tls.identity.clone(),tls.leaf,process.to_vec(),tls.roots.clone(),
        crypto,clock,connect,seed_timeout,admission)?))
}
fn remote_recovery(placement:&GroupPlacementIdentity,process:&[u8],leaf:[u8;32],clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,
    crypto:Arc<CryptoProvider>,authority:Arc<dyn meta_raft::state_machine::SnapshotArchiveAuthority>,timeout:Duration)->GroupRecoveryRuntime{
    GroupRecoveryRuntime{placement:placement.clone(),clock,crypto,authority,local:LocalRootRecoveryIdentity{process_incarnation:process.to_vec(),certificate_sha256:leaf},recovery_timeout:timeout}
}
fn remote_membership(descriptor:&GroupDescriptor)->PersistedStoredMembership{
    PersistedStoredMembership{log_id:Some(descriptor.membership_log_id),membership:PersistedMembership{
        configs:descriptor.voter_configs.clone(),nodes:descriptor.replica_nodes.iter().map(|n|(n.placement.node_id,n.peer_endpoint.clone())).collect()}}
}

pub struct RemoteRunningHost{host:RunningHost}
impl RemoteRunningHost{
    pub fn group(&self,group_id:&[u8])->Option<Arc<RunningGroup>>{self.host.group(group_id)}
    pub fn group_count(&self)->usize{self.host.group_count()}
    pub fn peer_running(&self)->bool{self.host.peer_running()}
    pub async fn shutdown(self)->io::Result<()>{self.host.shutdown().await}
}
/// Actual remote-only nonroot placement host on an already active qualified
/// directory cut. Missing or denied placements fail; no local fallback creates
/// a group or decodes a static roster.
pub async fn start_remote_host(mut validated:ValidatedHost,actual_process_incarnation:&[u8],
    clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,provider:Arc<CryptoProvider>)->io::Result<RemoteRunningHost>{
    let end=end_after(validated.startup)?;
    let remote=validated.take_remote_authority()?;
    let shutdown=validated.shutdown;let connect=validated.connect;let peer_rpc=validated.peer_rpc;
    let recovery_operation=validated.recovery_operation;let blocking_workers=validated.blocking_workers;
    let max_groups=validated.max_groups;let peer_requests=validated.peer_requests;let max_per_connection=validated.max_per_connection;
    let peer_recovery_requests=validated.peer_recovery_requests;let peer_role_requests=validated.peer_role_requests;
    let root_directory_requests=validated.root_directory_requests;let provider_io_workers=validated.provider_io_workers;
    let peer_bind=validated.peer_bind;
    let groups=std::mem::take(&mut validated.groups);
    let tls=trust(validated.tls)?;
    let client=remote_directory_client(&remote,&tls,actual_process_incarnation,clock.clone(),provider.clone(),connect,peer_rpc,root_directory_requests)?;
    let placements=groups.iter().map(|spec|spec.placement.clone()).collect();
    let active=Arc::new(RemoteRootAuthority::new(client,placements,max_groups)?);
    let authority=Arc::new(RemoteHostAuthority::new(active.clone(),Vec::new())?);
    let permits=Arc::new(Semaphore::new(blocking_workers));
    let archive:Arc<dyn meta_raft::state_machine::SnapshotArchiveAuthority>=Arc::new(RemoteNoArchiveAuthority{permits:Arc::new(Semaphore::new(provider_io_workers))});
    let mut running_groups=Vec::with_capacity(groups.len());
    for spec in groups{
        let ValidatedGroup{placement,directory,storage,raft}=spec;
        let grant=timeout_at(end,active.authorize_local(&placement,tls.leaf)).await.map_err(|_|fail("remote placement authorization deadline"))??;
        if grant.placement!=placement||grant.peer_leaf_sha256!=tls.leaf||grant.process_incarnation!=actual_process_incarnation{
            return Err(fail("current remote placement enrollment differs"))
        }
        let local=placement.clone();let resolver=authority.clone();let roots=tls.roots.clone();let crypto=provider.clone();let identity=tls.identity.clone();
        let connect_timeout=connect;let io_permits=permits.clone();
        let network=move|guard,limits|PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect_timeout,io_permits);
        let recovery=remote_recovery(&placement,actual_process_incarnation,tls.leaf,clock.clone(),provider.clone(),archive.clone(),recovery_operation);
        let prepared=timeout_at(end,PreparedGroup::open_existing(&directory,&placement,storage,raft,network,permits.clone(),recovery))
            .await.map_err(|_|fail("remote existing group recovery deadline"))??;
        let fresh=timeout_at(end,active.authorize_local(&placement,tls.leaf)).await.map_err(|_|fail("remote placement reauthorization deadline"))??;
        if !grant.same_enrollment(&fresh)||fresh.placement!=placement||fresh.peer_leaf_sha256!=tls.leaf||fresh.process_incarnation!=actual_process_incarnation{
            return Err(fail("remote group enrollment changed during durable open"))
        }
        let node=prepared.authorize_existing_target(&fresh.descriptor,&fresh.qualified,fresh.root_applied,tls.leaf,actual_process_incarnation)?.run();
        running_groups.push(node);
    }
    let local_recovery=LocalRootRecoveryIdentity{process_incarnation:actual_process_incarnation.to_vec(),certificate_sha256:tls.leaf};
    let listener=timeout_at(end,TcpListener::bind(peer_bind)).await.map_err(|_|fail("remote peer listener bind deadline"))??;
    let (service,_registration)=PeerService::new(running_groups.clone(),authority.clone(),archive.clone(),max_groups,peer_rpc,
        Arc::new(Semaphore::new(peer_requests)),max_per_connection,local_recovery,clock.clone(),recovery_operation,
        Arc::new(Semaphore::new(peer_recovery_requests)),Arc::new(Semaphore::new(peer_role_requests)),Arc::new(Semaphore::new(root_directory_requests)),None)?;
    let map=running_groups.iter().map(|group|(group.placement().group_id.clone(),group.clone())).collect();
    let mut running=RunningHost{groups:map,peer_stop:None,peer_task:None,shutdown,recovery:None,witness_spool:None,recovery_operation,activation_config:None,activation_task:None};
    let startup_result=async{
        let(stop_tx,stop_rx)=oneshot::channel();running.peer_stop=Some(stop_tx);
        let(ready_tx,ready_rx)=oneshot::channel();
        running.peer_task=Some(tokio::spawn(service.serve(listener,tls.identity.clone(),tls.ca.clone(),ready_tx,async move{let _=stop_rx.await;})));
        ready_rx.await.map_err(|_|fail("actual remote peer TLS listener not confirmed"))?;
        for node in running_groups{
            node.wait_for_recovery(remaining(end)?).await?;
            let now=active.authorize_local(node.placement(),tls.leaf).await?;
            if now.placement!=*node.placement()||now.peer_leaf_sha256!=tls.leaf||now.process_incarnation!=actual_process_incarnation{
                return Err(fail("remote group enrollment changed during recovery"))
            }
            node.require_current_membership(&now.membership).await?;
            node.require_qualified_target(&now.qualified).await?;
        }
        if !running.peer_running(){return Err(fail("actual remote peer listener exited"))}
        Ok::<_,io::Error>(())
    };
    let result=timeout_at(end,startup_result).await.map_err(|_|fail("actual remote host startup deadline")).and_then(|value|value);
    if let Err(error)=result{let _=running.shutdown().await;return Err(error)}
    Ok(RemoteRunningHost{host:running})
}

#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum TargetStart{Fresh,ResumePending}
pub struct PendingTargetHost{
    running:RunningHost,active:Arc<RemoteRootAuthority>,placement:GroupPlacementIdentity,leaf:[u8;32],process:Vec<u8>,
    shutdown:Duration,
}
impl PendingTargetHost{
    pub fn group(&self)->Option<Arc<RunningGroup>>{self.running.group(&self.placement.group_id)}
    pub fn peer_running(&self)->bool{self.running.peer_running()}
    #[cfg(test)] pub(crate) fn weak_owner_for_test(&self)->Option<std::sync::Weak<RunningGroup>>{self.group().map(|group|Arc::downgrade(&group))}
    /// Wait for the actual root directory to atomically replace the pending
    /// witness with a qualified descriptor, then verify the local committed
    /// membership and immutable target bootstrap marker match that cut.
    pub async fn await_activated(&self,timeout:Duration)->io::Result<meta_service::remote_directory_client::VerifiedActivePlacement>{
        let end=end_after(timeout)?;
        loop{
            if !self.running.peer_running(){return Err(fail("actual pending target peer listener exited before activation"))}
            let error=match self.active.current_qualified(&self.placement).await{
                Ok(placement)=>{
                    if placement.descriptor.cluster_incarnation!=self.placement.cluster_incarnation||placement.descriptor.group_id!=self.placement.group_id{
                        return Err(fail("qualified target descriptor differs from local placement"))
                    }
                    placement.qualified.require_descriptor(&placement.descriptor,placement.root_applied).map_err(|_|fail("qualified target descriptor witness differs"))?;
                    let own=placement.descriptor.require_peer(self.placement.node_id,self.placement.storage_generation,self.leaf).map_err(|_|fail("qualified target local certificate differs"))?;
                    if own.placement!=self.placement||own.process_incarnation!=self.process{return Err(fail("qualified target local process differs"))}
                    let group=self.group().ok_or_else(||fail("exact local target owner absent"))?;
                    group.require_current_membership(&remote_membership(&placement.descriptor)).await?;
                    group.require_qualified_target(&placement.qualified).await?;
                    return Ok(placement)
                },
                Err(error)=>error,
            };
            if Instant::now()>=end{
                return Err(io::Error::other(format!("pending target activation deadline: {error}")))
            }
            let delay=remaining(end)?.min(Duration::from_millis(50));tokio::time::sleep(delay).await;
        }
    }
    pub async fn shutdown(self)->io::Result<()>{
        let end=end_after(self.shutdown)?;
        self.running.shutdown_at(end).await
    }
}
/// Explicit signed fresh/resume bootstrap of one nonroot target group. The
/// target owns a real Raft/physical group and peer listener, commits only its
/// original signed TargetBootstrap command, then remains serving while the
/// root host's authenticated collector verifies all voter markers.
#[allow(clippy::too_many_arguments)]
pub async fn start_pending_target(mut validated:ValidatedHost,group_id:&[u8],actual_process_incarnation:&[u8],manifest_path:&std::path::Path,
    root_created:PersistedLogId,mode:TargetStart,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,provider:Arc<CryptoProvider>)->io::Result<PendingTargetHost>{
    let end=end_after(validated.startup)?;
    let remote=validated.take_remote_authority()?;
    let shutdown=validated.shutdown;let connect=validated.connect;let peer_rpc=validated.peer_rpc;let recovery_operation=validated.recovery_operation;
    let blocking_workers=validated.blocking_workers;let max_groups=validated.max_groups;let peer_requests=validated.peer_requests;
    let max_per_connection=validated.max_per_connection;let peer_recovery_requests=validated.peer_recovery_requests;
    let peer_role_requests=validated.peer_role_requests;let root_directory_requests=validated.root_directory_requests;
    let provider_io_workers=validated.provider_io_workers;let peer_bind=validated.peer_bind;
    let mut groups=std::mem::take(&mut validated.groups);
    if groups.len()!=1{return Err(fail("explicit pending target host requires exactly one local group"))}
    let spec=groups.pop().ok_or_else(||fail("missing local target group"))?;
    if spec.placement.group_id!=group_id{return Err(io::Error::new(io::ErrorKind::InvalidInput,"payload group differs from configured target group"))}
    let tls=trust(validated.tls)?;
    let input=PendingTargetBootstrapInput::load(manifest_path,group_id,remote.operator_signer_sha256,root_created,provider.as_ref())?;
    if input.signed.manifest.descriptor.cluster_incarnation!=spec.placement.cluster_incarnation||
        input.signed.manifest.descriptor.group_id!=spec.placement.group_id{return Err(fail("signed target manifest differs from configured placement"))}
    let client=remote_directory_client(&remote,&tls,actual_process_incarnation,clock.clone(),provider.clone(),connect,peer_rpc,root_directory_requests)?;
    let active=Arc::new(RemoteRootAuthority::new(client.clone(),vec![spec.placement.clone()],max_groups)?);
    let pending=Arc::new(RemotePendingRootAuthority::new(client.clone(),spec.placement.clone(),remote.operator_signer_sha256,
        spec.storage.entry.membership,root_created,input.manifest_sha256)?);
    let authority=Arc::new(RemoteHostAuthority::new(active.clone(),vec![pending.clone()])?);
    let initial=pending.current_pending(client.deadline()?).await?;
    let verified=Arc::new(initial.verified);
    let permits=Arc::new(Semaphore::new(blocking_workers));
    let archive:Arc<dyn meta_raft::state_machine::SnapshotArchiveAuthority>=Arc::new(RemoteNoArchiveAuthority{permits:Arc::new(Semaphore::new(provider_io_workers))});
    let recovery=remote_recovery(&spec.placement,actual_process_incarnation,tls.leaf,clock.clone(),provider.clone(),archive.clone(),recovery_operation);
    let listener=timeout_at(end,TcpListener::bind(peer_bind)).await.map_err(|_|fail("target peer listener bind deadline"))??;
    let ValidatedGroup{placement,directory,storage,raft}=spec;
    let local=placement.clone();let resolver=authority.clone();let roots=tls.roots.clone();let crypto=provider.clone();let identity=tls.identity.clone();
    let connect_timeout=connect;let io_permits=permits.clone();
    let network=move|guard,limits|PeerNetworkFactory::new(local,resolver,roots,crypto,identity,guard,limits,connect_timeout,io_permits);
    let now=clock.now()?;
    let prepared=timeout_at(end,async{
        match mode{
            TargetStart::Fresh=>PreparedGroup::prepare_new_target(&directory,&placement,storage,raft,network,permits.clone(),verified.clone(),tls.leaf,actual_process_incarnation,now,recovery).await,
            TargetStart::ResumePending=>PreparedGroup::resume_pending_target(&directory,&placement,storage,raft,network,permits.clone(),verified.clone(),tls.leaf,actual_process_incarnation,now,recovery).await,
        }
    }).await.map_err(|_|fail("actual signed target preparation deadline"))??;
    let meta_raft::node::RunningTargetBootstrap{group,initializer,bootstrap}=prepared.run(&verified,clock.now()?)?;
    let local_recovery=LocalRootRecoveryIdentity{process_incarnation:actual_process_incarnation.to_vec(),certificate_sha256:tls.leaf};
    let bootstrap_authority:Option<Arc<dyn meta_service::peer_service::PendingGroupBootstrapAuthority>>=Some(authority.clone());
    let(service,_registration)=PeerService::new(vec![group.clone()],authority.clone(),archive.clone(),max_groups,peer_rpc,
        Arc::new(Semaphore::new(peer_requests)),max_per_connection,local_recovery,clock.clone(),recovery_operation,
        Arc::new(Semaphore::new(peer_recovery_requests)),Arc::new(Semaphore::new(peer_role_requests)),Arc::new(Semaphore::new(root_directory_requests)),bootstrap_authority)?;
    let map=BTreeMap::from([(group.placement().group_id.clone(),group.clone())]);
    let mut running=RunningHost{groups:map,peer_stop:None,peer_task:None,shutdown,recovery:None,witness_spool:None,recovery_operation,activation_config:None,activation_task:None};
    let mut bootstrap=Some(bootstrap);
    let startup=async{
        let(stop_tx,stop_rx)=oneshot::channel();running.peer_stop=Some(stop_tx);
        let(ready_tx,ready_rx)=oneshot::channel();
        running.peer_task=Some(tokio::spawn(service.serve(listener,tls.identity.clone(),tls.ca.clone(),ready_tx,async move{let _=stop_rx.await;})));
        ready_rx.await.map_err(|_|fail("actual target peer TLS listener not confirmed"))?;
        if let Some(initializer)=initializer{
            timeout_at(end,initializer.initialize(&verified,clock.now()?)).await.map_err(|_|fail("target initializer deadline"))??;
        }
        loop{
            if !running.peer_running(){return Err(fail("target peer listener exited before initial membership"))}
            if group.initial_target_membership_applied().await?{break}
            let delay=remaining(end)?.min(Duration::from_millis(10));tokio::time::sleep(delay).await;
        }
        loop{
            let current=clock.now()?;
            let status=group.target_bootstrap_status(&verified,tls.leaf,actual_process_incarnation,current).await?;
            if status.is_some(){break}
            if group.is_local_leader().await{
                let proposer=bootstrap.take().ok_or_else(||fail("target bootstrap proposal already consumed without durable marker"))?;
                let now=clock.now()?;let absolute=absolute_after(now,peer_rpc)?.min(verified.pending().expires_at());
                if absolute<=now{return Err(fail("target bootstrap authorization expired before proposal"))}
                let deadline=ReadDeadline::start_recovery(now,absolute,peer_rpc).map_err(|_|fail("target bootstrap proposal deadline"))?;
                match proposer.commit(&verified,now,deadline,clock.clone()).await{
                    Ok(TypedResponse::ControlApplied{..})=>{},
                    Ok(_)=>return Err(fail("target bootstrap proposal returned unexpected response")),
                    Err(error)=>{
                        let after=clock.now()?;
                        if group.target_bootstrap_status(&verified,tls.leaf,actual_process_incarnation,after).await?.is_none(){
                            return Err(io::Error::other(format!("original target bootstrap proposal failed: {error}")))
                        }
                    }
                }
            }
            if !running.peer_running(){return Err(fail("target peer listener exited before bootstrap commit"))}
            let delay=remaining(end)?.min(Duration::from_millis(20));tokio::time::sleep(delay).await;
        }
        if !running.peer_running(){return Err(fail("target peer listener exited after bootstrap commit"))}
        Ok::<_,io::Error>(())
    };
    let result=timeout_at(end,startup).await.map_err(|_|fail("actual signed target bootstrap deadline")).and_then(|value|value);
    if let Err(error)=result{let _=running.shutdown().await;return Err(error)}
    Ok(PendingTargetHost{running,active,placement,leaf:tls.leaf,process:actual_process_incarnation.to_vec(),shutdown})
}
