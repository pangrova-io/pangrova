//! Actual private Tonic/mTLS peer listener over the one canonical meta/v1 IDL.
//! No caller-provided actor, plaintext fallback, generic KV or JSON encoding.
use meta_protocol::{rpc as wire,state_model::GroupPlacementIdentity};
use meta_raft::{codec::{MetaConfig,decode_entry,decode_stored_membership},
    node::{PeerIngress,PeerTransportLimits,RunningGroup},state_machine::SnapshotArchiveAuthority,peer::{PeerAuthorizer,VerifiedPeer}};
use openraft::{LogId,impls::{Vote,leader_id_adv::LeaderId},
    raft::{AppendEntriesRequest,AppendError,AppendResult,VoteRequest,VoteResponse,SnapshotResponse},
    type_config::alias::{LogIdOf,VoteOf,SnapshotMetaOf}};
use crate::{codec::{invalid, required}, peer_tls::certificate};
use std::{collections::BTreeMap,future::Future,io,time::Duration,sync::{Arc,RwLock}};
use tonic::{Request,Response,Status,Streaming,transport::{Certificate,Identity,Server,ServerTlsConfig}};
use tokio::{net::TcpListener,sync::{Semaphore,OwnedSemaphorePermit}};
use crate::bounded_transport::{bounded_incoming,payload_charge,ListenerMetrics};

fn denied()->io::Error{io::Error::new(io::ErrorKind::PermissionDenied,"current exact peer authority denied")}
fn peer_error(e:io::Error)->Status{
    match e.kind(){io::ErrorKind::PermissionDenied=>Status::permission_denied("peer authority denied"),
        io::ErrorKind::InvalidData=>Status::invalid_argument("invalid peer frame"),
        _=>Status::unavailable("peer operation unavailable")}
}
fn snapshot_peer_error(e:io::Error)->Status{
    if e.kind()==io::ErrorKind::TimedOut{Status::deadline_exceeded("snapshot ingress deadline")}else{peer_error(e)}
}
/// The actual committed directory resolver is supplied at trusted server
/// composition. This port is intentionally not implemented with a static
/// config roster, cached caller claims, SQL identity or default grant.
pub struct PeerAssignment {
    pub peer:VerifiedPeer,
    pub target:GroupPlacementIdentity,
}
pub trait CommittedPeerResolver:Send+Sync+'static{
    fn resolve<'a>(&'a self,verified_leaf_sha256:[u8;32],target:&'a GroupPlacementIdentity)
        ->impl Future<Output=io::Result<PeerAssignment>>+Send+'a;
}
/// Explicit root-to-pending-target witness authority. The actual host
/// implementation re-reads the same original root quorum before each call.
pub struct GroupBootstrapCollectorClaim{
    pub root:GroupPlacementIdentity,pub root_process:Vec<u8>,pub root_certificate:[u8;32],
    pub root_membership:meta_protocol::storage_model::PersistedLogId,
    pub target:GroupPlacementIdentity,pub root_created:meta_protocol::storage_model::PersistedLogId,
    pub manifest_sha256:[u8;32],pub authorization_sha256:[u8;32],
}
pub trait PendingGroupBootstrapAuthority:Send+Sync{
    fn authorize<'a>(&'a self,claim:&'a GroupBootstrapCollectorClaim,deadline:meta_raft::state_machine::read_deadline::ReadDeadline)
        ->std::pin::Pin<Box<dyn Future<Output=io::Result<meta_protocol::group_provision_model::VerifiedPendingGroupBootstrap>>+Send+'a>>;
}
#[derive(Clone)]
struct ClaimedRoute {
    sender:GroupPlacementIdentity,target:GroupPlacementIdentity,membership_revision:u64,
}
impl ClaimedRoute{
    fn decode(route:wire::PeerRoute)->Result<Self,Status>{
        let sender=GroupPlacementIdentity{cluster_incarnation:route.cluster_incarnation.clone(),group_id:route.group_id.clone(),
            node_id:required(route.sender_node_id,"sender_node_id presence")?,
            storage_generation:required(route.sender_storage_generation,"sender storage generation presence")?};
        let target=GroupPlacementIdentity{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
            node_id:required(route.target_node_id,"target_node_id presence")?,
            storage_generation:required(route.target_storage_generation,"target storage generation presence")?};
        sender.encode().map_err(|_|invalid("invalid sender placement"))?;
        target.encode().map_err(|_|invalid("invalid target placement"))?;
        if sender.node_id==target.node_id{return Err(invalid("peer sender equals target"))}
        Ok(Self{sender,target,membership_revision:required(route.membership_revision,"membership revision presence")?})
    }
}
/// A TLS-only context. The certificate identity is derived from the actual
/// Tonic TLS transport extension, not metadata or the request payload.
pub struct TlsPeerContext{leaf:[u8;32],claim:ClaimedRoute}
pub struct TlsPeerAuthority<R>{resolver:Arc<R>}
impl<R:CommittedPeerResolver> PeerAuthorizer for TlsPeerAuthority<R>{
    type Context=TlsPeerContext;
    fn authorize<'a>(&'a self,context:&'a TlsPeerContext,target:&'a GroupPlacementIdentity)
        ->impl Future<Output=io::Result<VerifiedPeer>>+Send+'a{
        async move{
            if &context.claim.target!=target{return Err(denied())}
            let assignment=self.resolver.resolve(context.leaf,target).await?;
            if assignment.target!=*target||assignment.peer.placement!=context.claim.sender||
                assignment.peer.membership_log_id.index!=context.claim.membership_revision{return Err(denied())}
            Ok(assignment.peer)
        }
    }
}
pub(crate) fn id(w:wire::RaftLogId)->Result<LogIdOf<MetaConfig>,Status>{
    Ok(LogId::new(LeaderId{term:required(w.term,"log term presence")?,node_id:required(w.node_id,"log node presence")?},required(w.index,"log index presence")?))
}
pub(crate) fn optional_id(w:Option<wire::RaftLogId>)->Result<Option<LogIdOf<MetaConfig>>,Status>{w.map(id).transpose()}
pub(crate) fn encode_id(v:LogIdOf<MetaConfig>)->wire::RaftLogId{
    wire::RaftLogId{term:Some(v.leader_id.term),node_id:Some(v.leader_id.node_id),index:Some(v.index)}
}
pub(crate) fn vote(w:wire::RaftVote)->Result<VoteOf<MetaConfig>,Status>{
    let term=required(w.term,"vote term presence")?;
    let node=required(w.node_id,"vote node presence")?;
    Ok(if required(w.committed,"vote committed presence")?{Vote::new_committed(term,node)}else{Vote::new(term,node)})
}
pub(crate) fn encode_vote(v:VoteOf<MetaConfig>)->wire::RaftVote{wire::RaftVote{term:Some(v.leader_id.term),node_id:Some(v.leader_id.node_id),committed:Some(v.committed)}}
fn encode_vote_response(v:VoteResponse<MetaConfig>)->wire::PeerVoteResponse{
    wire::PeerVoteResponse{vote:Some(encode_vote(v.vote)),vote_granted:Some(v.vote_granted),last_log_id:v.last_log_id.map(encode_id)}
}
fn encode_append_response(v:AppendResult<MetaConfig>)->wire::PeerAppendResponse{
    use wire::peer_append_response::Result as ResultWire;
    let result=match v{
        Ok(id)=>ResultWire::Accepted(wire::PeerAppendAccepted{last_accepted:id.map(encode_id)}),
        Err(AppendError::HigherVote(vote))=>ResultWire::HigherVote(encode_vote(vote)),
        Err(AppendError::Conflict{log_id,hint})=>ResultWire::Conflict(wire::PeerAppendConflict{
            log_id:Some(encode_id(log_id)),hint:hint.map(|h|wire::PeerConflictHint{log_ids:h.log_ids.into_iter().map(encode_id).collect()})}),
    };wire::PeerAppendResponse{result:Some(result)}
}
// gRPC timeout is an untrusted upper bound, never authority. Canonical
// sender sets it once from its actual hard RPC budget; absence is rejected.
fn stream_ttl<T>(request:&Request<T>)->Result<Duration,Status>{
 let raw=request.metadata().get("grpc-timeout").ok_or_else(||invalid("snapshot sender timeout required"))?.to_str().map_err(|_|invalid("snapshot sender timeout"))?;
 let (digits,unit)=raw.split_at(raw.len().checked_sub(1).ok_or_else(||invalid("snapshot sender timeout"))?);
 if digits.is_empty()||digits.len()>8||!digits.bytes().all(|b|b.is_ascii_digit()){return Err(invalid("snapshot sender timeout"))}
 let n:u64=digits.parse().map_err(|_|invalid("snapshot sender timeout"))?;
 let nanos=match unit{"H"=>n.checked_mul(3_600_000_000_000),"M"=>n.checked_mul(60_000_000_000),"S"=>n.checked_mul(1_000_000_000),
 "m"=>n.checked_mul(1_000_000),"u"=>n.checked_mul(1_000),"n"=>Some(n),_=>None}.ok_or_else(||invalid("snapshot sender timeout"))?;
 if nanos==0{return Err(Status::deadline_exceeded("snapshot sender timeout"))}Ok(Duration::from_nanos(nanos))
}
fn wall_upper(start:meta_protocol::command_model::InstantValue,cap:Duration)->Result<meta_protocol::command_model::InstantValue,Status>{
 let nano=u64::from(start.nano)+u64::from(cap.subsec_nanos());let seconds=cap.as_secs().checked_add(nano/1_000_000_000).and_then(|v|i64::try_from(v).ok()).ok_or_else(||invalid("snapshot deadline overflow"))?;
 Ok(meta_protocol::command_model::InstantValue{epoch_second:start.epoch_second.checked_add(seconds).ok_or_else(||invalid("snapshot deadline overflow"))?,nano:(nano%1_000_000_000) as u32})
}
mod target_readiness;
struct GroupPeer<R>{placement:GroupPlacementIdentity,ingress:PeerIngress<TlsPeerAuthority<R>>,limits:PeerTransportLimits}
/// A single dedicated listener hosts the exact one/many local Raft owners.
/// The route is selected only from pre-enrolled actual local placement; every
/// RPC still resolves authenticated current committed peer authority.
pub struct PeerService<R>{readiness:Option<target_readiness::LocalReadiness>,bootstrap_authority:Option<Arc<dyn PendingGroupBootstrapAuthority>>,local_recovery:meta_raft::state_machine::LocalRootRecoveryIdentity,clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,groups:Arc<RwLock<BTreeMap<Vec<u8>,Arc<GroupPeer<R>>>>>,wire_max:usize,timeout:Duration,recovery_timeout:Duration,admission:Arc<Semaphore>,recovery_admission:Arc<Semaphore>,role_admission:Arc<Semaphore>,directory_admission:Arc<Semaphore>,max_per_connection:usize,max_connections:usize}
/// Bounded process-local routing index only. Registration does NOT grant
/// peer authority: every method still checks the independently committed
/// resolver and the actual group-owned limits. Same actual Arc is retained.
pub struct PeerGroupRegistration<R>{
    groups:Arc<RwLock<BTreeMap<Vec<u8>,Arc<GroupPeer<R>>>>>,cluster:Vec<u8>,resolver:Arc<R>,
    archive_authority:Arc<dyn SnapshotArchiveAuthority>,max_groups:usize,
}
impl<R:CommittedPeerResolver> PeerGroupRegistration<R>{
    pub fn register(&self,group:Arc<RunningGroup>)->io::Result<()>{
        let placement=group.placement().clone();
        placement.encode().map_err(|e|io::Error::other(e.to_string()))?;
        if placement.cluster_incarnation!=self.cluster{return Err(io::Error::other("peer listener cannot mix cluster incarnations"))}
        let ingress=group.bind_peer_authority(TlsPeerAuthority{resolver:self.resolver.clone()},self.archive_authority.clone());
        let limits=ingress.transport_limits()?;
        if limits.grpc_message_bytes>wire::canonical_codec::MAX_WIRE_BYTES{return Err(io::Error::other("peer configured message bound exceeds canonical wire hard cap"))}
        let mut map=self.groups.write().map_err(|_|io::Error::other("peer routing index poisoned"))?;
        if map.len()>=self.max_groups||map.contains_key(&placement.group_id){return Err(io::Error::other("duplicate actual local group or host group capacity"))}
        map.insert(placement.group_id.clone(),Arc::new(GroupPeer{placement,ingress,limits}));Ok(())
    }
}
impl<R:CommittedPeerResolver> PeerService<R>{
    pub fn new(groups:Vec<Arc<RunningGroup>>,resolver:Arc<R>,archive_authority:Arc<dyn SnapshotArchiveAuthority>,max_groups:usize,timeout:Duration,
        admission:Arc<Semaphore>,max_per_connection:usize,local_recovery:meta_raft::state_machine::LocalRootRecoveryIdentity,
        clock:Arc<dyn meta_raft::state_machine::TrustedReadClock>,recovery_timeout:Duration,recovery_admission:Arc<Semaphore>,role_admission:Arc<Semaphore>,directory_admission:Arc<Semaphore>,bootstrap_authority:Option<Arc<dyn PendingGroupBootstrapAuthority>>)->io::Result<(Self,PeerGroupRegistration<R>)>{
        if groups.is_empty()||groups.len()>max_groups||timeout.is_zero()||recovery_timeout.is_zero()||max_per_connection==0||admission.is_closed()||recovery_admission.is_closed()||role_admission.is_closed()||directory_admission.is_closed()||
            [&admission,&recovery_admission,&role_admission].into_iter().any(|p|Arc::ptr_eq(p,&directory_admission))||
            Arc::ptr_eq(&admission,&recovery_admission)||Arc::ptr_eq(&admission,&role_admission)||Arc::ptr_eq(&recovery_admission,&role_admission)||
            local_recovery.process_incarnation.is_empty()||local_recovery.process_incarnation.len()>128||local_recovery.certificate_sha256==[0;32]{
            return Err(io::Error::other("positive bounded peer host/group admission required"))
        }
        let max_connections=[&admission,&recovery_admission,&role_admission,&directory_admission].into_iter().try_fold(0usize,|n,p|n.checked_add(p.available_permits()).ok_or_else(||io::Error::other("peer admission count overflow")))?;
        payload_charge(max_connections,max_per_connection,wire::canonical_codec::MAX_WIRE_BYTES)?;
        let cluster=groups[0].placement().cluster_incarnation.clone();
        let index=Arc::new(RwLock::new(BTreeMap::new()));
        let registration=PeerGroupRegistration{groups:index.clone(),cluster,resolver,archive_authority,max_groups};
        for group in groups{registration.register(group)?}
        // Fixed canonical cap is already included in actual host-wide
        // reservation. Every group-specific smaller limit is still checked.
        Ok((Self{readiness:None,bootstrap_authority,local_recovery,clock,groups:index,wire_max:wire::canonical_codec::MAX_WIRE_BYTES,timeout,recovery_timeout,admission,recovery_admission,role_admission,directory_admission,max_per_connection,max_connections},registration))
    }
    fn group(&self,claim:&ClaimedRoute)->Result<Arc<GroupPeer<R>>,Status>{
        let map=self.groups.read().map_err(|_|Status::unavailable("peer routing index unavailable"))?;
        let Some(slot)=map.get(&claim.target.group_id) else{return Err(Status::permission_denied("peer authority denied"))};
        if slot.placement!=claim.target{return Err(Status::permission_denied("peer authority denied"))}
        Ok(slot.clone())
    }
    fn acquire(&self)->Result<OwnedSemaphorePermit,Status>{
        self.admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("peer admission capacity"))
    }
    async fn vote_request(&self,request:Request<wire::PeerVoteRequest>,pre:bool)->Result<wire::PeerVoteResponse,Status>{
        let leaf=certificate(&request)?;let req=request.into_inner();
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(required(req.route,"peer route presence")?)?};
        let request=VoteRequest{vote:vote(required(req.vote,"vote presence")?)?,last_log_id:optional_id(req.last_log_id)?,
            leadership_transfer_from:req.leadership_transfer_from.map(vote).transpose()?};
        let slot=self.group(&context.claim)?;
        let response=if pre{slot.ingress.pre_vote(&context,request).await}else{slot.ingress.vote(&context,request).await}.map_err(peer_error)?;
        Ok(encode_vote_response(response))
    }
    async fn append_request(&self,request:Request<wire::PeerAppendRequest>)->Result<wire::PeerAppendResponse,Status>{
        let leaf=certificate(&request)?;let req=request.into_inner();
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(required(req.route,"peer route presence")?)?};
        let slot=self.group(&context.claim)?;let limit=slot.limits;
        if req.entries.len()>limit.max_append_entries{return Err(invalid("peer append count"))}
        let max_entry=limit.entry.max_encoded_entry_bytes().map_err(|_|Status::internal("invalid canonical entry budget"))?;
        let mut bytes=0usize;let mut entries=Vec::with_capacity(req.entries.len());
        for entry in req.entries{
            if entry.canonical_entry.is_empty()||entry.canonical_entry.len()>max_entry{return Err(invalid("peer append entry bound"))}
            bytes=bytes.checked_add(entry.canonical_entry.len()).and_then(|v|v.checked_add(8)).ok_or_else(||invalid("peer append overflow"))?;
            if bytes>limit.max_append_bytes{return Err(invalid("peer append byte bound"))}
            entries.push(decode_entry(required(entry.index,"entry expected index presence")?,&entry.canonical_entry,limit.entry)
                .map_err(|_|invalid("invalid exact canonical entry"))?);
        }
        let request=AppendEntriesRequest{vote:vote(required(req.vote,"vote presence")?)?,
            prev_log_id:optional_id(req.previous_log_id)?,entries,leader_commit:optional_id(req.leader_commit)?};
        Ok(encode_append_response(slot.ingress.append(&context,request).await.map_err(peer_error)?))
    }
    async fn genesis_applied_request(&self,request:Request<wire::PeerRootGenesisAppliedRequest>)->Result<wire::PeerRootGenesisAppliedAck,Status>{
        let leaf=certificate(&request)?;let req=request.into_inner();
        let route=required(req.route,"peer root route presence")?;
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(route.clone())?};
        let hash=|v:Vec<u8>|->Result<[u8;32],Status>{v.try_into().map_err(|_|invalid("root genesis exact SHA-256 length"))};
        let signed=hash(req.signed_manifest_sha256)?;let genesis=hash(req.root_genesis_sha256)?;let membership=hash(req.initial_membership_sha256)?;
        let genesis_id=meta_raft::codec::log_from_library(&id(required(req.genesis_committed_at,"root committed genesis presence")?)?);
        let slot=self.group(&context.claim)?;
        let (ack,initial)=slot.ingress.root_genesis_applied(&context,signed,genesis,membership,genesis_id).await.map_err(peer_error)?;
        if ack.node_id!=context.claim.target.node_id||ack.storage_generation!=context.claim.target.storage_generation{return Err(Status::permission_denied("root responder placement differs"))}
        Ok(wire::PeerRootGenesisAppliedAck{
            reversed_route:Some(wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
                sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,
                target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision}),
            process_incarnation:ack.process_incarnation,peer_certificate_sha256:ack.peer_certificate_sha256.to_vec(),
            initial_membership_log_id:Some(encode_id(meta_raft::codec::log_to_library(initial))),
            genesis_committed_at:Some(encode_id(meta_raft::codec::log_to_library(ack.genesis_applied))),
            applied:Some(encode_id(meta_raft::codec::log_to_library(ack.local_applied))),
            signed_manifest_sha256:ack.signed_manifest_sha256.to_vec(),root_genesis_sha256:ack.root_genesis_sha256.to_vec(),
            initial_membership_sha256:ack.initial_membership_sha256.to_vec(),
        })
    }
    async fn root_recovery_request(&self,request:Request<wire::PeerRootRecoveryRequest>)->Result<wire::PeerRootRecoveryAck,Status>{
        let leaf=certificate(&request)?;let req=request.into_inner();let route=required(req.route,"peer root recovery route")?;
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(route.clone())?};
        let slot=self.group(&context.claim)?;
        if req.canonical_snapshot_manifest.is_empty()||req.canonical_snapshot_manifest.len()>slot.limits.snapshot.max_manifest_bytes{return Err(invalid("root recovery manifest exceeds actual group bound"))}
        let commitment:[u8;32]=req.backup_proof_sha256.try_into().map_err(|_|invalid("exact backup proof SHA-256"))?;
        if commitment==[0;32]{return Err(invalid("zero root backup proof"))}
        let completion=meta_raft::codec::log_from_library(&id(required(req.completed_at,"original completed full LogId")?)?);
        let absolute=super::codec::time(required(req.absolute_deadline,"root recovery absolute deadline")?)?;
        let deadline=meta_raft::state_machine::read_deadline::ReadDeadline::start_recovery(self.clock.now().map_err(peer_error)?,absolute,self.recovery_timeout)
            .map_err(|_|Status::deadline_exceeded("root recovery deadline"))?;
        let ack=slot.ingress.root_recovery_ack(&context,self.local_recovery.clone(),completion,commitment,req.canonical_snapshot_manifest,self.clock.clone(),deadline).await.map_err(peer_error)?;
        if ack.node_id!=context.claim.target.node_id||ack.storage_generation!=context.claim.target.storage_generation||ack.peer_certificate_sha256!=self.local_recovery.certificate_sha256||
            ack.process_incarnation!=self.local_recovery.process_incarnation||ack.immutable_archive_proof_sha256!=commitment{return Err(Status::permission_denied("root recovery local responder identity differs"))}
        let log=|v|Some(encode_id(meta_raft::codec::log_to_library(v)));
        Ok(wire::PeerRootRecoveryAck{
            reversed_route:Some(wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
                sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,
                target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision}),
            process_incarnation:ack.process_incarnation,peer_certificate_sha256:ack.peer_certificate_sha256.to_vec(),
            ready_at:log(ack.ready_at),local_applied:log(ack.local_applied),grant_issued_at:log(ack.grant_issued_at),
            grant_sha256:ack.grant_sha256.to_vec(),role_sha256:ack.role_sha256.to_vec(),
            recoverable_snapshot_applied:log(ack.recoverable_snapshot_applied),snapshot_manifest_sha256:ack.snapshot_manifest_sha256.to_vec(),
            immutable_archive_proof_sha256:ack.immutable_archive_proof_sha256.to_vec(),retained_through:Some(super::codec::wire_time(ack.retained_through)),
        })
    }
    async fn scope_recovery_request(&self,request:Request<wire::PeerRootRecoveryRequest>)->Result<wire::PeerScopeRecoveryAck,Status>{
        let leaf=certificate(&request)?;let req=request.into_inner();let route=required(req.route,"peer scope recovery route")?;
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(route.clone())?};let slot=self.group(&context.claim)?;
        if req.canonical_snapshot_manifest.is_empty()||req.canonical_snapshot_manifest.len()>slot.limits.snapshot.max_manifest_bytes{return Err(invalid("scope recovery manifest exceeds actual group bound"))}
        let commitment:[u8;32]=req.backup_proof_sha256.try_into().map_err(|_|invalid("exact backup proof SHA-256"))?;
        if commitment==[0;32]{return Err(invalid("zero scope backup proof"))}
        let completion=meta_raft::codec::log_from_library(&id(required(req.completed_at,"original completed full LogId")?)?);
        let absolute=super::codec::time(required(req.absolute_deadline,"scope recovery absolute deadline")?)?;
        let deadline=meta_raft::state_machine::read_deadline::ReadDeadline::start_recovery(self.clock.now().map_err(peer_error)?,absolute,self.recovery_timeout).map_err(|_|Status::deadline_exceeded("scope recovery deadline"))?;
        let ack=slot.ingress.scope_recovery_ack(&context,self.local_recovery.clone(),completion,commitment,req.canonical_snapshot_manifest,self.clock.clone(),deadline).await.map_err(peer_error)?;
        if ack.node_id!=context.claim.target.node_id||ack.storage_generation!=context.claim.target.storage_generation||ack.peer_certificate_sha256!=self.local_recovery.certificate_sha256||ack.process_incarnation!=self.local_recovery.process_incarnation||ack.immutable_backup_sha256!=commitment{return Err(Status::permission_denied("scope recovery responder identity differs"))}
        Ok(wire::PeerScopeRecoveryAck{reversed_route:Some(wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision}),process_incarnation:ack.process_incarnation,peer_certificate_sha256:ack.peer_certificate_sha256.to_vec(),local_applied:Some(encode_id(meta_raft::codec::log_to_library(ack.local_applied))),complete_grant_roster_sha256:ack.complete_grant_roster_sha256.to_vec(),complete_grant_roster_count:Some(u32::from(ack.complete_grant_roster_count)),immutable_backup_sha256:ack.immutable_backup_sha256.to_vec(),retained_through:Some(super::codec::wire_time(ack.retained_through))})
    }
    async fn backup_provider_role_request(&self,request:Request<wire::PeerBackupProviderRoleRequest>)->Result<wire::PeerBackupProviderRoleResponse,Status>{
        let leaf=certificate(&request)?;let req=request.into_inner();let route=required(req.route,"backup provider root peer route")?;
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(route.clone())?};let slot=self.group(&context.claim)?;
        let cert:[u8;32]=req.provider_certificate_sha256.try_into().map_err(|_|invalid("exact provider SHA"))?;
        if cert==[0;32]{return Err(invalid("zero provider certificate"))}
        let absolute=super::codec::time(required(req.absolute_deadline,"backup provider role absolute deadline")?)?;
        let deadline=meta_raft::state_machine::read_deadline::ReadDeadline::start(self.clock.now().map_err(peer_error)?,absolute)
            .map_err(|_|Status::deadline_exceeded("provider role deadline"))?;
        let(applied,p)=slot.ingress.backup_provider_role(&context,cert,deadline,self.clock.clone()).await.map_err(peer_error)?;
        if p.certificate_sha256!=cert{return Err(Status::permission_denied("current provider identity differs"))}
        Ok(wire::PeerBackupProviderRoleResponse{reversed_route:Some(wire::PeerRoute{cluster_incarnation:route.cluster_incarnation,group_id:route.group_id,
            sender_node_id:route.target_node_id,target_node_id:route.sender_node_id,sender_storage_generation:route.target_storage_generation,
            target_storage_generation:route.sender_storage_generation,membership_revision:route.membership_revision}),
            process_incarnation:self.local_recovery.process_incarnation.clone(),peer_certificate_sha256:self.local_recovery.certificate_sha256.to_vec(),
            applied:Some(encode_id(meta_raft::codec::log_to_library(applied))),provider_certificate_sha256:p.certificate_sha256.to_vec(),
            provider_enrollment_revision:Some(p.enrollment_revision),provider_enrollment_sha256:p.enrollment_sha256.to_vec(),permanent_process_sha256:p.process_sha256.to_vec()})
    }
    /// Remote-only nonroot placement authority. Unlike same-group
    /// consensus RPCs, actual root strong-consistency verifies this
    /// requester is currently enrolled in its own requested group.
    async fn directory_placement_observation(&self,raw:&wire::PeerDirectoryPlacementRequest,leaf:[u8;32],
        pending:Option<(meta_protocol::storage_model::PersistedLogId,[u8;32])>)->Result<meta_raft::state_machine::DirectoryPlacementObservation,Status>{
        let root=GroupPlacementIdentity{cluster_incarnation:raw.cluster_incarnation.clone(),group_id:raw.root_group_id.clone(),
            node_id:required(raw.root_node_id,"root node presence")?,storage_generation:required(raw.root_storage_generation,"root storage generation")?};
        let requester=GroupPlacementIdentity{cluster_incarnation:raw.cluster_incarnation.clone(),group_id:raw.requester_group_id.clone(),
            node_id:required(raw.requester_node_id,"nonroot requester node presence")?,storage_generation:required(raw.requester_storage_generation,"nonroot storage generation")?};
        root.encode().map_err(|_|invalid("root placement identity"))?;requester.encode().map_err(|_|invalid("requester placement identity"))?;
        if requester.group_id==root.group_id||raw.requester_process_incarnation.is_empty()||raw.requester_process_incarnation.len()>128{return Err(Status::permission_denied("exact nonroot requester role required"))}
        let slot={let map=self.groups.read().map_err(|_|Status::unavailable("root directory listener unavailable"))?;
            map.get(&root.group_id).filter(|g|g.placement==root).cloned().ok_or_else(||Status::permission_denied("exact root responder placement required"))?};
        let absolute=super::codec::time(required(raw.absolute_deadline.clone(),"root directory deadline")?)?;
        let deadline=meta_raft::state_machine::read_deadline::ReadDeadline::start(self.clock.now().map_err(peer_error)?,absolute)
            .map_err(|_|Status::deadline_exceeded("root directory deadline"))?;
        let result=match pending{
            None=>slot.ingress.directory_placement(requester,raw.requester_process_incarnation.clone(),leaf,self.local_recovery.clone(),deadline,self.clock.clone()).await,
            Some((created,digest))=>slot.ingress.pending_directory_placement(requester,raw.requester_process_incarnation.clone(),leaf,self.local_recovery.clone(),created,digest,deadline,self.clock.clone()).await,
        }.map_err(|e|match e{
            meta_raft::state_machine::ReadFailure::PermissionDenied=>Status::permission_denied("current exact nonroot enrollment denied"),
            meta_raft::state_machine::ReadFailure::DeadlineExceeded=>Status::deadline_exceeded("root placement deadline"),
            _=>Status::unavailable("fresh current root placement unavailable"),
        })?;
        let root_bound=meta_protocol::root_directory_model::max_group_encoded_bytes().map_err(|_|Status::internal("root directory bound"))?;
        let group_bound=if pending.is_some(){meta_protocol::group_provision_model::GroupProvisionWitness::max_encoded_bytes().map_err(|_|Status::internal("pending group witness bound"))?}else{root_bound};
        if result.root_descriptor.len()>root_bound||result.group_descriptor.len()>group_bound||result.qualified_witness.as_ref().is_some_and(|v|v.len()>meta_protocol::group_provision_model::GroupProvisionWitness::max_encoded_bytes().unwrap_or(0)){return Err(Status::internal("actual root directory descriptor bound exceeded"))}
        Ok(result)
    }
    async fn directory_placement_request(&self,request:Request<wire::PeerDirectoryPlacementRequest>)->Result<wire::PeerDirectoryPlacementResponse,Status>{
        let leaf=certificate(&request)?;let raw=request.into_inner();
        let result=self.directory_placement_observation(&raw,leaf,None).await?;
        Ok(wire::PeerDirectoryPlacementResponse{original:Some(raw),canonical_root_descriptor:result.root_descriptor,canonical_requester_group_descriptor:result.group_descriptor,canonical_qualified_group_witness:result.qualified_witness.ok_or_else(||Status::internal("exact current qualified witness missing"))?,
            root_applied:Some(encode_id(meta_raft::codec::log_to_library(result.applied))),
            responder_process_incarnation:self.local_recovery.process_incarnation.clone(),responder_certificate_sha256:self.local_recovery.certificate_sha256.to_vec()})
    }
    async fn group_bootstrap_applied_request(&self,request:Request<wire::PeerGroupBootstrapAppliedRequest>)->Result<wire::PeerGroupBootstrapAppliedResponse,Status>{
        let root_certificate=certificate(&request)?;let raw=request.into_inner();
        let group=|group_id:Vec<u8>,node:Option<u64>,generation:Option<u64>|->Result<GroupPlacementIdentity,Status>{
            let value=GroupPlacementIdentity{cluster_incarnation:raw.cluster_incarnation.clone(),group_id,node_id:required(node,"bootstrap peer node")?,storage_generation:required(generation,"bootstrap peer storage generation")?};
            value.encode().map_err(|_|invalid("exact bootstrap peer placement"))?;Ok(value)
        };
        let root=group(raw.root_group_id.clone(),raw.root_node_id,raw.root_storage_generation)?;
        let target=group(raw.target_group_id.clone(),raw.target_node_id,raw.target_storage_generation)?;
        if root.group_id==target.group_id||raw.root_process_incarnation.is_empty()||raw.root_process_incarnation.len()>128{return Err(invalid("exact distinct root collector role"))}
        let log=|v:Option<wire::RaftLogId>|->Result<meta_protocol::storage_model::PersistedLogId,Status>{Ok(meta_raft::codec::log_from_library(&id(required(v,"exact bootstrap full LogId")?)?))};
        let hash=|v:&[u8]|->Result<[u8;32],Status>{let h:[u8;32]=v.try_into().map_err(|_|invalid("exact bootstrap digest"))?;if h==[0;32]{return Err(invalid("zero bootstrap digest"))}Ok(h)};
        let claim=GroupBootstrapCollectorClaim{root,root_process:raw.root_process_incarnation.clone(),root_certificate,root_membership:log(raw.root_membership.clone())?,
            target:target.clone(),root_created:log(raw.root_created.clone())?,manifest_sha256:hash(&raw.original_manifest_sha256)?,authorization_sha256:hash(&raw.authorization_sha256)?};
        let body=hash(&raw.bootstrap_body_sha256)?;let initial=hash(&raw.initial_membership_sha256)?;
        let absolute=super::codec::time(required(raw.absolute_deadline.clone(),"bootstrap witness absolute deadline")?)?;
        let deadline=meta_raft::state_machine::read_deadline::ReadDeadline::start(self.clock.now().map_err(peer_error)?,absolute).map_err(|_|Status::deadline_exceeded("bootstrap witness deadline"))?;
        let authority=self.bootstrap_authority.as_ref().ok_or_else(||Status::permission_denied("listener has no explicit pending target bootstrap role"))?;
        let slot={let map=self.groups.read().map_err(|_|Status::unavailable("target group routing unavailable"))?;
            map.get(&target.group_id).filter(|v|v.placement==target).cloned().ok_or_else(||Status::permission_denied("actual pending target group absent"))?};
        let verified=authority.authorize(&claim,deadline).await.map_err(peer_error)?;
        if verified.marker().body_sha256!=body||verified.marker().initial_membership_sha256!=initial{return Err(Status::permission_denied("exact original bootstrap digests differ"))}
        let ack=slot.ingress.group_bootstrap_applied(verified,self.local_recovery.clone()).await.map_err(peer_error)?;
        // Fresh same-root current pending selection after actual disk witness.
        let rechecked=authority.authorize(&claim,deadline).await.map_err(peer_error)?;
        if ack.root_created!=claim.root_created||ack.manifest_sha256!=claim.manifest_sha256||ack.body_sha256!=body||ack.initial_membership_sha256!=initial||
           ack.authorization_sha256!=claim.authorization_sha256||rechecked.pending().authorization_sha256().map_err(|_|invalid("current pending authorization digest"))?!=ack.authorization_sha256||
           ack.placement!=target||ack.process_incarnation!=self.local_recovery.process_incarnation||ack.certificate_sha256!=self.local_recovery.certificate_sha256{
           return Err(Status::permission_denied("current bootstrap applied witness differs"))}
        let witness_now=self.clock.now().map_err(peer_error)?;
        if witness_now>=rechecked.pending().expires_at(){return Err(Status::deadline_exceeded("bootstrap witness authority expired"))}
        deadline.check(witness_now,None).map_err(|_|Status::deadline_exceeded("bootstrap witness authority expired"))?;
        let lid=|v|Some(encode_id(meta_raft::codec::log_to_library(v)));
        Ok(wire::PeerGroupBootstrapAppliedResponse{original:Some(raw),responder_process_incarnation:ack.process_incarnation,
            responder_certificate_sha256:ack.certificate_sha256.to_vec(),initial_membership:lid(ack.initial_membership),bootstrap_committed:lid(ack.committed_at),
            local_applied:lid(ack.applied),authorization_sha256:ack.authorization_sha256.to_vec()})
    }
    async fn pending_placement_request(&self,request:Request<wire::PeerPendingGroupPlacementRequest>)->Result<wire::PeerPendingGroupPlacementResponse,Status>{
        let leaf=certificate(&request)?;let raw=request.into_inner();
        let placement=raw.placement.as_ref().ok_or_else(||invalid("exact pending requester placement"))?;
        let created=meta_raft::codec::log_from_library(&id(required(raw.root_created.clone(),"exact pending root creation LogId")?)?);
        let digest:[u8;32]=raw.original_manifest_sha256.as_slice().try_into().map_err(|_|invalid("exact original signed group manifest SHA"))?;
        if digest==[0;32]||created.index==0{return Err(invalid("invalid pending root identity"))}
        let result=self.directory_placement_observation(placement,leaf,Some((created,digest))).await?;
        Ok(wire::PeerPendingGroupPlacementResponse{original:Some(raw),canonical_root_descriptor:result.root_descriptor,canonical_pending_group_witness:result.group_descriptor,
            canonical_root_scope:result.root_scope,root_applied:Some(encode_id(meta_raft::codec::log_to_library(result.applied))),
            responder_process_incarnation:self.local_recovery.process_incarnation.clone(),responder_certificate_sha256:self.local_recovery.certificate_sha256.to_vec()})
    }
    async fn snapshot_request(&self,request:Request<Streaming<wire::PeerSnapshotFrame>>)->Result<wire::PeerSnapshotResponse,Status>{
        let leaf=certificate(&request)?;let started=tokio::time::Instant::now();let sender=stream_ttl(&request)?;let mut stream=request.into_inner();
        use wire::peer_snapshot_frame::Value;
        let first=stream.message().await?.ok_or_else(||invalid("peer snapshot header required"))?;
        let Some(Value::Header(header))=first.value else{return Err(invalid("first peer snapshot frame must be header"))};
        let left=sender.checked_sub(started.elapsed()).filter(|v|!v.is_zero()).ok_or_else(||Status::deadline_exceeded("snapshot sender timeout"))?.min(self.recovery_timeout);
        let now=self.clock.now().map_err(peer_error)?;let deadline=meta_raft::state_machine::read_deadline::ReadDeadline::start_recovery(now,wall_upper(now,left)?,left).map_err(|_|Status::deadline_exceeded("snapshot ingress deadline"))?;
        let context=TlsPeerContext{leaf,claim:ClaimedRoute::decode(required(header.route,"peer route presence")?)?};
        let slot=self.group(&context.claim)?;let limits=slot.limits.snapshot;
        let manifest_bytes=meta_protocol::storage_model::max_encoded_envelope_bytes(limits.max_manifest_bytes).map_err(|_|Status::internal("manifest bound overflow"))?;
        let member_bytes=meta_protocol::storage_model::max_encoded_envelope_bytes(limits.membership.max_payload_bytes).map_err(|_|Status::internal("stored membership bound overflow"))?;
        if header.canonical_snapshot_manifest.len()>manifest_bytes||
            header.canonical_stored_membership.len()>member_bytes{
            return Err(invalid("peer snapshot header byte bound"))
        }
        let membership=decode_stored_membership(&header.canonical_stored_membership,limits.membership)
            .map_err(|_|invalid("invalid canonical stored membership"))?;
        let meta=SnapshotMetaOf::<MetaConfig>{last_log_id:optional_id(header.last_log_id)?,last_membership:membership};
        let sha:[u8;32]=header.artifact_sha256.try_into().map_err(|_|invalid("raw artifact SHA-256 length"))?;
        let mut receive=slot.ingress.begin_snapshot(&context,vote(required(header.vote,"vote presence")?)?,meta,
            header.canonical_snapshot_manifest,required(header.artifact_bytes,"artifact byte count presence")?,sha,deadline,self.clock.clone()).await.map_err(snapshot_peer_error)?;
        while let Some(frame)=tokio::time::timeout_at(deadline.monotonic_end(),stream.message()).await.map_err(|_|Status::deadline_exceeded("snapshot ingress deadline"))??{
            let Some(Value::Chunk(chunk))=frame.value else{return Err(invalid("unexpected second peer snapshot header or absent chunk"))};
            if chunk.data.is_empty()||chunk.data.len()>slot.limits.max_chunk_bytes{return Err(invalid("peer snapshot chunk size"))}
            receive=receive.write_chunk(required(chunk.offset,"snapshot chunk offset presence")?,chunk.data).await.map_err(snapshot_peer_error)?;
        }
        let SnapshotResponse{vote}=slot.ingress.finish_snapshot(&context,receive).await.map_err(snapshot_peer_error)?;
        Ok(wire::PeerSnapshotResponse{vote:Some(encode_vote(vote))})
    }
    /// Dedicated private peer-only listener, actual TLS with required client
    /// certificate. No client/admin service or insecure option on this port.
    pub async fn serve(self,listener:TcpListener,identity:Identity,trusted_clients:Certificate,
        ready:tokio::sync::oneshot::Sender<()>,metrics:Arc<ListenerMetrics>,on_failure:impl FnOnce()+Send+'static,shutdown:impl Future<Output=()>+Send+'static)->io::Result<()>{
        let max=self.wire_max;
        let incoming=bounded_incoming(listener,self.max_connections,metrics,on_failure)?;
        let tls=ServerTlsConfig::new().identity(identity).client_ca_root(trusted_clients).client_auth_optional(false);
        let router=Server::builder().concurrency_limit_per_connection(self.max_per_connection).max_concurrent_streams(Some(self.max_per_connection as u32)).tls_config(tls).map_err(|_|io::Error::other("peer TLS configuration rejected"))?
            .add_service(wire::meta_peer_service_server::MetaPeerServiceServer::new(self)
                .max_decoding_message_size(max).max_encoding_message_size(max));
        ready.send(()).map_err(|_|io::Error::other("peer host startup no longer awaiting listener"))?;
        router.serve_with_incoming_shutdown(incoming,shutdown).await
            .map_err(|_|io::Error::other("actual peer TLS listener stopped"))
    }
}
#[tonic::async_trait]
impl<R:CommittedPeerResolver> wire::meta_peer_service_server::MetaPeerService for PeerService<R>{
    async fn vote(&self,req:Request<wire::PeerVoteRequest>)->Result<Response<wire::PeerVoteResponse>,Status>{
        let _permit=self.acquire()?;
        tokio::time::timeout(self.timeout,self.vote_request(req,false)).await.map_err(|_|Status::deadline_exceeded("peer deadline"))?.map(Response::new)
    }
    async fn pre_vote(&self,req:Request<wire::PeerVoteRequest>)->Result<Response<wire::PeerVoteResponse>,Status>{
        let _permit=self.acquire()?;
        tokio::time::timeout(self.timeout,self.vote_request(req,true)).await.map_err(|_|Status::deadline_exceeded("peer deadline"))?.map(Response::new)
    }
    async fn append_entries(&self,req:Request<wire::PeerAppendRequest>)->Result<Response<wire::PeerAppendResponse>,Status>{
        let _permit=self.acquire()?;
        tokio::time::timeout(self.timeout,self.append_request(req)).await.map_err(|_|Status::deadline_exceeded("peer deadline"))?.map(Response::new)
    }
    async fn read_root_genesis_applied(&self,req:Request<wire::PeerRootGenesisAppliedRequest>)->Result<Response<wire::PeerRootGenesisAppliedAck>,Status>{
        let _permit=self.acquire()?;
        tokio::time::timeout(self.timeout,self.genesis_applied_request(req)).await.map_err(|_|Status::deadline_exceeded("peer root genesis deadline"))?.map(Response::new)
    }
    async fn read_root_recovery(&self,req:Request<wire::PeerRootRecoveryRequest>)->Result<Response<wire::PeerRootRecoveryAck>,Status>{
        let _permit=self.recovery_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded recovery admission"))?;
        tokio::time::timeout(self.recovery_timeout,self.root_recovery_request(req)).await.map_err(|_|Status::deadline_exceeded("peer root recovery deadline"))?.map(Response::new)
    }
    async fn read_scope_recovery(&self,req:Request<wire::PeerRootRecoveryRequest>)->Result<Response<wire::PeerScopeRecoveryAck>,Status>{
        let _permit=self.recovery_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded recovery admission"))?;
        tokio::time::timeout(self.recovery_timeout,self.scope_recovery_request(req)).await.map_err(|_|Status::deadline_exceeded("peer scope recovery deadline"))?.map(Response::new)
    }
    async fn read_backup_provider_role(&self,req:Request<wire::PeerBackupProviderRoleRequest>)->Result<Response<wire::PeerBackupProviderRoleResponse>,Status>{
        let _permit=self.role_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded provider role admission"))?;
        tokio::time::timeout(self.timeout,self.backup_provider_role_request(req)).await.map_err(|_|Status::deadline_exceeded("provider role deadline"))?.map(Response::new)
    }
    async fn read_directory_placement(&self,req:Request<wire::PeerDirectoryPlacementRequest>)->Result<Response<wire::PeerDirectoryPlacementResponse>,Status>{
        let _permit=self.directory_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded remote directory admission"))?;
        tokio::time::timeout(self.timeout,self.directory_placement_request(req)).await.map_err(|_|Status::deadline_exceeded("root directory placement deadline"))?.map(Response::new)
    }
    async fn read_pending_group_placement(&self,req:Request<wire::PeerPendingGroupPlacementRequest>)->Result<Response<wire::PeerPendingGroupPlacementResponse>,Status>{
        let _permit=self.directory_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded pending directory admission"))?;
        tokio::time::timeout(self.timeout,self.pending_placement_request(req)).await.map_err(|_|Status::deadline_exceeded("pending root directory deadline"))?.map(Response::new)
    }
    async fn read_group_bootstrap_applied(&self,req:Request<wire::PeerGroupBootstrapAppliedRequest>)->Result<Response<wire::PeerGroupBootstrapAppliedResponse>,Status>{
        let _permit=self.directory_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded bootstrap witness admission"))?;
        tokio::time::timeout(self.timeout,self.group_bootstrap_applied_request(req)).await.map_err(|_|Status::deadline_exceeded("target bootstrap witness deadline"))?.map(Response::new)
    }
    async fn read_local_group_readiness(&self, req: Request<wire::PeerLocalGroupReadinessRequest>)
        -> Result<Response<wire::PeerLocalGroupReadinessResponse>, Status>
    {
        let _permit = self.directory_admission.clone().try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("bounded target readiness admission"))?;
        tokio::time::timeout(self.timeout, self.local_readiness_request(req)).await
            .map_err(|_| Status::deadline_exceeded("local target readiness deadline"))?
            .map(Response::new)
    }
    async fn install_snapshot(&self,req:Request<Streaming<wire::PeerSnapshotFrame>>)->Result<Response<wire::PeerSnapshotResponse>,Status>{
        let _permit=self.recovery_admission.clone().try_acquire_owned().map_err(|_|Status::resource_exhausted("bounded recovery admission"))?;
        tokio::time::timeout(self.recovery_timeout,self.snapshot_request(req)).await.map_err(|_|Status::deadline_exceeded("peer deadline"))?.map(Response::new)
    }
}
