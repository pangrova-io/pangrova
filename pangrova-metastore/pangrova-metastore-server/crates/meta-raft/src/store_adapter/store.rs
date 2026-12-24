use super::{bounds::interval,order::follows};
use futures_util::{stream, Stream};
use meta_storage::{AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, ScanStart, ReadView};
use openraft::{
    entry::RaftEntry, errors::LeaderChanged,
    storage::{IOFlushed, LeaderBoundedStreamError, LeaderBoundedStreamResult, LogState, RaftLogStorage},
    type_config::alias::{LeaderIdOf, LogIdOf, VoteOf},
    vote::RaftVote, OptionalSend, RaftLogReader, RaftTypeConfig,
};
use std::{collections::VecDeque, fmt::Debug, io, marker::PhantomData, ops::RangeBounds, sync::{atomic::{AtomicU64,Ordering},Arc,Mutex,OnceLock}, time::{Duration,Instant}};
use tokio::sync::Semaphore;

#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum Marker { Vote, Committed, Purged, First, Last }
/// Canonical codecs are supplied by the single typed Meta model. No alternate encoding here.
pub trait LogCodec<C: RaftTypeConfig>: Send + Sync + 'static {
    fn marker_key(&self, marker: Marker) -> &[u8];
    fn id_term(&self,id:&LogIdOf<C>)->u64;
    fn vote_term(&self,vote:&VoteOf<C>)->u64;
    fn log_key(&self, index: u64) -> [u8;8];
    fn log_end(&self) -> Vec<u8>;
    fn max_encoded_entry_bytes(&self) -> io::Result<usize>;
    fn max_encoded_id_bytes(&self) -> io::Result<usize>;
    fn max_encoded_vote_bytes(&self) -> io::Result<usize>;
    fn encode_vote(&self, vote: &VoteOf<C>) -> io::Result<Vec<u8>>;
    fn decode_vote(&self, bytes: &[u8]) -> io::Result<VoteOf<C>>;
    fn encode_id(&self, id: &LogIdOf<C>) -> io::Result<Vec<u8>>;
    fn decode_id(&self, bytes: &[u8]) -> io::Result<LogIdOf<C>>;
    fn encode_entry(&self, entry: &C::Entry) -> io::Result<Vec<u8>>;
    fn decode_entry(&self, expected_index: u64, bytes: &[u8]) -> io::Result<C::Entry>;
}

#[derive(Clone,Copy)]
pub struct StoreLimits {
    pub batch: BatchLimits,
    pub max_entries: usize,
    pub max_bytes: usize,
    pub page_entries: usize,
    pub page_bytes: usize,
    pub recovery_timeout: Duration,
}
struct Inner<C: RaftTypeConfig, K> {
    db: GroupDb, codec: K, limits: StoreLimits, permits: Arc<Semaphore>,
    // One ordered local storage submission gate. The sequence invalidates buffered
    // replication pages after destructive changes; it is not a persisted Raft epoch.
    live:OnceLock<crate::live_horizon::LiveHorizon>, gate: Mutex<u64>, delivery_epoch: AtomicU64, retained_root_bytes:AtomicU64, writer: Arc<tokio::sync::Mutex<()>>, _type: PhantomData<C>,
}
pub struct StoreAdapter<C: RaftTypeConfig,K>(Arc<Inner<C,K>>);
/// Reader handles have no mutation trait or public access to the write owner.
pub struct StoreReader<C: RaftTypeConfig,K>(StoreAdapter<C,K>);
impl<C:RaftTypeConfig,K> Clone for StoreReader<C,K> {
    fn clone(&self)->Self { Self(StoreAdapter(self.0.0.clone())) }
}
fn err(message: &str)->io::Error { io::Error::other(message.to_owned()) }
fn ioerr(e: impl std::fmt::Display)->io::Error { io::Error::other(e.to_string()) }
struct Meta<C: RaftTypeConfig> {
    first: Option<LogIdOf<C>>, last: Option<LogIdOf<C>>, purged: Option<LogIdOf<C>>,
}
impl<C:RaftTypeConfig,K:LogCodec<C>> Inner<C,K> {
    fn live_id(&self,id:&LogIdOf<C>)->io::Result<()>{
        if let Some(horizon)=self.live.get(){horizon.check(id.index(),self.codec.id_term(id))?;}Ok(())
    }
    fn live_vote(&self,vote:&VoteOf<C>)->io::Result<()>{
        if let Some(horizon)=self.live.get(){horizon.check(0,self.codec.vote_term(vote))?;}Ok(())
    }
    fn key(&self,i:u64)->[u8;8] { self.codec.log_key(i) }
    fn end_key(&self,i:u64)->Vec<u8> { i.checked_add(1).map(|n|self.key(n).to_vec()).unwrap_or_else(||self.codec.log_end()) }
    fn corrupt<T>(&self, detail:&str)->io::Result<T> { self.db.quarantine(); Err(err(detail)) }
    fn read_id(&self, v:&ReadView<'_>, m:Marker)->io::Result<Option<LogIdOf<C>>> {
        let raw=v.read(Family::HardState,self.codec.marker_key(m)).map_err(ioerr)?;
        raw.map(|b|self.codec.decode_id(&b).or_else(|_|self.corrupt("invalid durable log-id marker"))).transpose()
    }
    fn decode_entry(&self,b:&[u8],i:u64)->io::Result<C::Entry> {
        let e=self.codec.decode_entry(i,b).or_else(|_|self.corrupt("invalid durable log entry"))?;
        if e.log_id_parts().1 != i { return self.corrupt("log entry index differs from key"); }
        Ok(e)
    }
    fn read_entry(&self,v:&ReadView<'_>,i:u64)->io::Result<C::Entry> {
        let Some(b)=v.read(Family::RaftLog,&self.key(i)).map_err(ioerr)? else { return self.corrupt("missing anchored log entry"); };
        self.decode_entry(&b,i)
    }
    fn meta(&self,v:&ReadView<'_>)->io::Result<Meta<C>> {
        let m=Meta { first:self.read_id(v,Marker::First)?,last:self.read_id(v,Marker::Last)?,purged:self.read_id(v,Marker::Purged)? };
        match (&m.first,&m.last) {
            (None,None) => {
                let mut c=v.log_cursor(ScanStart::Beginning,None).map_err(ioerr)?;
                if !c.next_page(1,self.limits.max_bytes).map_err(ioerr)?.records.is_empty() { return self.corrupt("unanchored durable log"); }
            }
            (Some(f),Some(l)) if f.index()<=l.index() && f<=l => {
                if let Some(p)=&m.purged { if !follows(p,f) { return self.corrupt("purged boundary is not contiguous in advanced LogId order"); } }
                if self.read_entry(v,f.index())?.log_id()!=*f || self.read_entry(v,l.index())?.log_id()!=*l { return self.corrupt("log anchor does not identify exact entry"); }
                let mut c=v.log_cursor(ScanStart::Beginning,Some(&self.key(f.index()))).map_err(ioerr)?;
                if !c.next_page(1,self.limits.max_bytes).map_err(ioerr)?.records.is_empty() { return self.corrupt("unanchored log prefix"); }
                let mut c=v.log_cursor(ScanStart::Exclusive(&self.key(l.index())),None).map_err(ioerr)?;
                if !c.next_page(1,self.limits.max_bytes).map_err(ioerr)?.records.is_empty() { return self.corrupt("unanchored log suffix"); }
            }
            _=>return self.corrupt("invalid durable first/last anchors"),
        }
        Ok(m)
    }
    fn unreleased_root(&self,v:&ReadView<'_>)->io::Result<Option<meta_protocol::root_genesis::RootGenesisCommitment>>{
        let Some(raw)=v.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?else{return Ok(None)};
        let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw)
            .map_err(|_|{self.db.quarantine();err("invalid durable root retention commitment")})?;
        Ok(marker.retention_released.is_none().then_some(marker))
    }
    fn root_count(&self,m:&Meta<C>)->io::Result<u64>{
        if m.purged.is_some()||m.first.as_ref().is_some_and(|f|f.index()!=0){
            return self.corrupt("unreleased root lost original log prefix")
        }
        m.last.as_ref().map_or(Ok(0),|l|l.index().checked_add(1).ok_or_else(||err("root retained count overflow")))
    }
    fn root_capacity(&self,marker:&meta_protocol::root_genesis::RootGenesisCommitment,count:u64,bytes:u64)->io::Result<()>{
        super::retention::require_hard(count,bytes,marker.unreleased_max_log_entries,marker.unreleased_max_log_bytes)
    }
    fn retained_range_bytes(&self,v:&ReadView<'_>,start:u64,tail:u64)->io::Result<u64>{
        let started=Instant::now();let end=self.end_key(tail);let key=self.key(start);
        let mut cursor=v.log_cursor(ScanStart::Inclusive(&key),Some(&end)).map_err(ioerr)?;
        let mut next=Some(start);let mut bytes=0u64;
        loop{
            if started.elapsed()>=self.limits.recovery_timeout{return Err(err("root truncate exact byte scan deadline"))}
            let page=cursor.next_page(self.limits.page_entries,self.limits.page_bytes).map_err(ioerr)?;
            for row in page.records{
                let Some(index)=next else{return self.corrupt("root truncate range overflow")};
                if index>tail||row.key!=self.key(index){return self.corrupt("root truncate range missing or malformed")}
                self.decode_entry(&row.value,index)?;
                let charge=u64::try_from(row.key.len().checked_add(row.value.len()).ok_or_else(||err("root retained row byte overflow"))?).map_err(ioerr)?;
                bytes=bytes.checked_add(charge).ok_or_else(||err("root retained byte overflow"))?;
                next=index.checked_add(1);
            }
            if !page.has_more{
                if next!=tail.checked_add(1){return self.corrupt("root truncate range incomplete")}
                return Ok(bytes)
            }
        }
    }
    fn verify_recovery(&self)->io::Result<()> {
        let started=Instant::now();
        let v=self.db.read_view().map_err(ioerr)?;
        let m=self.meta(&v)?;
        let root=self.unreleased_root(&v)?;let mut root_bytes=0u64;
        if let (Some(f),Some(l))=(&m.first,&m.last) {
            let mut next=Some(f.index());
            let mut previous=m.purged.clone();
            let mut c=v.log_cursor(ScanStart::Beginning,None).map_err(ioerr)?;
            loop {
                if started.elapsed()>=self.limits.recovery_timeout {return self.corrupt("durable log recovery scan timed out");}
                let page=c.next_page(self.limits.page_entries,self.limits.page_bytes).map_err(ioerr)?;
                for row in page.records {
                    let Some(i)=next else {return self.corrupt("extra durable entry beyond maximum index");};
                    if i>l.index() || row.key!=self.key(i) {return self.corrupt("hole or malformed key during recovery");}
                    if root.is_some(){
                        let charge=u64::try_from(row.key.len().checked_add(row.value.len()).ok_or_else(||err("root retained row byte overflow"))?).map_err(ioerr)?;
                        root_bytes=root_bytes.checked_add(charge).ok_or_else(||err("root retained byte overflow"))?;
                    }
                    let id=self.decode_entry(&row.value,i)?.log_id();
                    if previous.as_ref().is_some_and(|old|!follows(old,&id)){return self.corrupt("descending advanced LogId during recovery");}
                    previous=Some(id);
                    next=i.checked_add(1);
                }
                if !page.has_more {
                    if next!=l.index().checked_add(1) {return self.corrupt("durable log recovery missing range");}
                    break;
                }
            }
        }
        if let Some(committed)=self.read_id(&v,Marker::Committed)? {
            if m.purged.as_ref().is_some_and(|p|p.index()==committed.index() && *p!=committed) {
                return self.corrupt("committed marker disagrees with exact purged LogId");
            }
            if let (Some(f),Some(l))=(&m.first,&m.last) {
                if committed.index()>=f.index() && committed.index()<=l.index()
                    && self.read_entry(&v,committed.index())?.log_id()!=committed {
                    return self.corrupt("committed marker disagrees with exact retained LogId");
                }
            }
            // A snapshot may legitimately put committed outside the retained
            // interval. Cross-check against the actual state-machine checkpoint
            // and wait_for_recovery in the lifecycle owner, not this log adapter.
        }
        if let Some(marker)=root{
            self.root_capacity(&marker,self.root_count(&m)?,root_bytes)?;
            self.retained_root_bytes.store(root_bytes,Ordering::Release);
        }
        self.vote()?;
        if started.elapsed()>=self.limits.recovery_timeout {return self.corrupt("durable log recovery scan timed out");}
        Ok(())
    }
    fn set_id(&self,b:&mut AtomicBatch,m:Marker,id:Option<&LogIdOf<C>>)->io::Result<()> {
        let k=self.codec.marker_key(m);
        match id {
            Some(x)=>{let bytes=self.codec.encode_id(x)?;
                if bytes.len()>self.codec.max_encoded_id_bytes()? {return Err(err("canonical LogId exceeded declared bound"));}
                b.put(Family::HardState,k,&bytes)},
            None=>b.delete(Family::HardState,k)
        }.map_err(ioerr)
    }
    fn commit(&self,b:AtomicBatch)->io::Result<()> {
        match self.db.commit(b).map_err(ioerr)? { CommitOutcome::Applied=>Ok(()),CommitOutcome::CompareFailed=>self.corrupt("unexpected concurrent durable control update") }
    }
    fn batch(&self)->AtomicBatch { AtomicBatch::new(self.limits.batch) }
    fn fencing_commit(&self,epoch:&mut u64,b:AtomicBatch)->io::Result<()> {
        let busy=epoch.checked_add(1).ok_or_else(||err("stream generation exhausted"))?;
        let next=busy.checked_add(1).ok_or_else(||err("stream generation exhausted"))?;
        self.delivery_epoch.store(busy,Ordering::Release);
        let result=self.commit(b);
        *epoch=next;
        self.delivery_epoch.store(next,Ordering::Release);
        result
    }
    fn vote(&self)->io::Result<Option<VoteOf<C>>> {
        self.db.read(Family::HardState,self.codec.marker_key(Marker::Vote)).map_err(ioerr)?
            .map(|b|self.codec.decode_vote(&b).or_else(|_|self.corrupt("invalid durable vote"))).transpose()
    }
    fn page(&self,requested:(u64,u64),limited:bool)->io::Result<Vec<C::Entry>> {
        let v=self.db.read_view().map_err(ioerr)?;
        let m=self.meta(&v)?;
        let (Some(f),Some(l))=(m.first,m.last) else { return Ok(vec![]); };
        let start=requested.0.max(f.index());
        let end=requested.1.min(l.index());
        if start>end { return Ok(vec![]); }
        let stop=self.end_key(end);
        let mut c=v.log_cursor(ScanStart::Inclusive(&self.key(start)),Some(&stop)).map_err(ioerr)?;
        let mut out:Vec<C::Entry>=Vec::new(); let mut used=0usize; let mut next=Some(start);
        loop {
            let p=c.next_page(self.limits.page_entries,self.limits.page_bytes).map_err(ioerr)?;
            for row in p.records {
                let i=next.ok_or_else(||err("log index overflow"))?;
                if row.key!=self.key(i) || i>end {return self.corrupt("noncontiguous durable log");}
                let bytes=row.key.len().checked_add(row.value.len()).ok_or_else(||err("log byte count overflow"))?;
                if out.len()==self.limits.max_entries || used.checked_add(bytes).is_none_or(|n|n>self.limits.max_bytes) {
                    return if limited && !out.is_empty() {Ok(out)} else { Err(err("requested log result exceeds configured bound")) };
                }
                used+=bytes;
                let e=self.decode_entry(&row.value,i)?;
                if out.last().is_some_and(|prior|!follows(&prior.log_id(),&e.log_id())){return self.corrupt("descending advanced LogId in retained page");}
                out.push(e);
                next=i.checked_add(1);
            }
            if !p.has_more {
                if next!=end.checked_add(1) {return self.corrupt("anchored log range incomplete");}
                return Ok(out);
            }
            if limited && !out.is_empty() {return Ok(out);}
        }
    }
}
impl<C:RaftTypeConfig,K:LogCodec<C>> StoreAdapter<C,K> {
    /// One adapter per durable group, all clones share ordered submissions. A host-wide
    /// semaphore must be passed by the supervisor, not allocated per request/group.
    pub async fn open(db:GroupDb,codec:K,limits:StoreLimits,permits:Arc<Semaphore>)->io::Result<Self> {
        if limits.max_entries==0 || limits.max_bytes==0 || limits.page_entries==0 || limits.page_bytes==0 ||
            limits.page_entries>limits.max_entries || limits.page_bytes>limits.max_bytes || limits.recovery_timeout.is_zero() {
            return Err(err("invalid storage adapter limits"));
        }
        let markers=[Marker::Vote,Marker::Committed,Marker::Purged,Marker::First,Marker::Last];
        for (i,m) in markers.iter().enumerate() {
            let k=codec.marker_key(*m);
            if markers[..i].iter().any(|prev|codec.marker_key(*prev)==k)
                || k.is_empty() || k.starts_with(b"\x00meta-storage-") { return Err(err("invalid canonical marker key roster")); }
        }
        db.require_limits(limits.batch).map_err(ioerr)?;
        limits.batch.validate_log_adapter_limits(codec.max_encoded_entry_bytes()?,codec.max_encoded_id_bytes()?,
            codec.max_encoded_vote_bytes()?,markers.map(|m|codec.marker_key(m)),codec.log_key(0).len(),
            codec.log_end().len(),limits.max_entries,limits.max_bytes,limits.page_entries,limits.page_bytes).map_err(ioerr)?;
        db.claim_log_owner().map_err(ioerr)?;
        let this=Self(Arc::new(Inner{db,codec,limits,permits,live:OnceLock::new(),gate:Mutex::new(0),delivery_epoch:AtomicU64::new(0),retained_root_bytes:AtomicU64::new(0),writer:Arc::new(tokio::sync::Mutex::new(())),_type:PhantomData}));
        if let Err(e)=this.run(|s,_|s.verify_recovery()).await {this.0.db.quarantine();return Err(e);}

        Ok(this)
    }
    async fn run_write<T:Send+'static>(&self,f:impl FnOnce(&Inner<C,K>,&mut u64)->io::Result<T>+Send+'static)->io::Result<T>{
        let guard=self.0.writer.clone().lock_owned().await;
        // Moving the guard into the submitted job prevents a cancelled waiter
        // from releasing write ordering before the previous disk operation ends.
        self.run(move|s,epoch|{let _guard=guard;f(s,epoch)}).await
    }
    async fn run<T:Send+'static>(&self,f:impl FnOnce(&Inner<C,K>,&mut u64)->io::Result<T>+Send+'static)->io::Result<T>{
        let s=self.0.clone();
        let permit=s.permits.clone().acquire_owned().await.map_err(ioerr)?;
        tokio::task::spawn_blocking(move||{let _permit=permit;let mut epoch=s.gate.lock().map_err(|_|{s.db.quarantine();err("log submission gate poisoned")})?;f(&s,&mut epoch)})
            .await.map_err(|e|{self.0.db.quarantine();ioerr(e)})?
    }
}
impl StoreAdapter<crate::codec::MetaConfig,super::CanonicalLogCodec> {
    /// Local exclusive pre-Raft verification before any RPC and election.
    pub async fn verify_startup_state(&mut self,state:&crate::state_machine::StateMachine)
        ->io::Result<super::StartupRelation>{
        self.startup_reader().verify_startup_state(&state.startup_reader()).await
    }
    pub(crate) fn peer_guard(&self,horizon:crate::live_horizon::LiveHorizon,config:&openraft::Config)->io::Result<crate::peer::PeerFrameGuard>{
        crate::peer::PeerFrameGuard::new(horizon,self.0.codec,self.0.limits,config)
    }
    pub(crate) fn startup_reader(&self)->StoreReader<crate::codec::MetaConfig,super::CanonicalLogCodec>{
        StoreReader(Self(self.0.clone()))
    }
    pub(crate) async fn verify_placement(&self,placement:&meta_protocol::state_model::GroupPlacementIdentity)->io::Result<()>{
        let expected=crate::state_machine::physical_identity(placement)?;
        self.run(move|s,_|s.db.require_identity(&expected).map_err(ioerr)).await
    }
    pub(crate) async fn arm_live(&mut self,state:&crate::state_machine::StateMachine,horizon:crate::live_horizon::LiveHorizon)->io::Result<()>{
        state.arm_live(self.0.db.clone(),horizon).await?;
        self.run_write(move|s,_|{
            let v=s.db.read_view().map_err(ioerr)?;let m=s.meta(&v)?;
            for id in [m.first,m.last,m.purged,s.read_id(&v,Marker::Committed)?].into_iter().flatten(){horizon.check_id(&id)?;}
            if let Some(vote)=s.vote()?{horizon.check_vote(&vote)?;}
            s.live.set(horizon).map_err(|_|err("live Raft log horizon already armed"))
        }).await
    }
}
impl StoreReader<crate::codec::MetaConfig,super::CanonicalLogCodec>{
    /// Recover an uncertain original bootstrap control proposal only from
    /// the real retained typed log and applied marker. A current leader
    /// may not submit a second Genesis/Ready while the original remains
    /// unresolved, even if a later collector has a different Ack roster.
    pub(crate) async fn require_no_unresolved_root_control(&self,command:&meta_protocol::command_model::TypedCommand)->io::Result<()>{
        use meta_protocol::command_model::TypedCommand;
        let genesis=matches!(command,TypedCommand::RootGenesis(_));
        if !genesis&&!matches!(command,TypedCommand::RootGenesisReady(_)){return Ok(())}
        self.0.run(move|s,_|{
            use openraft::entry::EntryPayload;
            let view=s.db.read_view().map_err(ioerr)?;
            let Some(marker)=s.unreleased_root(&view)?else{return Err(err("root bootstrap original retention marker unavailable"))};
            if (genesis&&marker.committed_at.is_some())||(!genesis&&marker.ready.is_some()){
                return Err(err("original root bootstrap control already applied; inspect durable marker"))
            }
            let m=s.meta(&view)?;s.root_count(&m)?;
            let mut cursor=view.log_cursor(ScanStart::Beginning,None).map_err(ioerr)?;let started=Instant::now();
            loop{
                if started.elapsed()>=s.limits.recovery_timeout{return Err(err("original root control lookup deadline"))}
                let page=cursor.next_page(s.limits.page_entries,s.limits.page_bytes).map_err(ioerr)?;
                for row in page.records{
                    let index=u64::from_be_bytes(row.key.as_slice().try_into().map_err(|_|err("root control retained key malformed"))?);
                    let entry=s.decode_entry(&row.value,index)?;
                    let same=match entry.payload{
                        EntryPayload::Normal(TypedCommand::RootGenesis(_))=>genesis,
                        EntryPayload::Normal(TypedCommand::RootGenesisReady(_))=>!genesis,
                        _=>false,
                    };
                    if same{return Err(err("original root bootstrap control retained with unresolved outcome; observe marker, do not reissue"))}
                }
                if !page.has_more{return Ok(())}
            }
        }).await
    }
    pub(crate) async fn unreleased_root_capacity(&self)->io::Result<Option<(u64,u64,u64,u64)>>{
        self.0.run(|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;
            let Some(marker)=s.unreleased_root(&view)?else{return Ok(None)};
            let meta=s.meta(&view)?;let used=s.root_count(&meta)?;
            let bytes=s.retained_root_bytes.load(Ordering::Acquire);
            s.root_capacity(&marker,used,bytes)?;
            Ok(Some((used,bytes,marker.unreleased_max_log_entries,marker.unreleased_max_log_bytes)))
        }).await
    }
    pub(crate) async fn verify_startup_state(&self,state:&crate::state_machine::StartupStateReader)
        ->io::Result<super::StartupRelation>{
        let applied=state.applied_for(self.0.0.db.clone()).await?;
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;
            let m=s.meta(&view)?;
            let committed=s.read_id(&view,Marker::Committed)?;
            if s.vote()?.is_some_and(|v|v.leader_id.term==u64::MAX){return s.corrupt("live Raft vote term exhausted")}
            let exact=|i|s.read_entry(&view,i).map(|e|e.log_id());
            let result=super::startup::validate(m.first,m.last,m.purged,committed,applied,exact);
            if result.is_err(){s.db.quarantine();}
            result
        }).await
    }
}
impl<C:RaftTypeConfig,K:LogCodec<C>> RaftLogReader<C> for StoreAdapter<C,K> {
    async fn try_get_log_entries<RB:RangeBounds<u64>+Clone+Debug+OptionalSend>(&mut self,range:RB)->io::Result<Vec<C::Entry>> {
        match interval(&range) {Some(r)=>self.run(move|s,_|s.page(r,false)).await,None=>self.run(|s,_|{s.db.check_healthy().map_err(ioerr)?;Ok(vec![])}).await}
    }
    async fn limited_get_log_entries(&mut self,start:u64,end:u64)->io::Result<Vec<C::Entry>> {
        match interval(&(start..end)) {Some(r)=>self.run(move|s,_|s.page(r,true)).await,None=>self.run(|s,_|{s.db.check_healthy().map_err(ioerr)?;Ok(vec![])}).await}
    }
    async fn read_vote(&mut self)->io::Result<Option<VoteOf<C>>>{self.run(|s,_|s.vote()).await}
    async fn entries_stream<RB:RangeBounds<u64>+Clone+Debug+OptionalSend>(&mut self,range:RB)->impl Stream<Item=io::Result<C::Entry>>+OptionalSend {
        self.stream_entries(None,interval(&range)).await.map_io()
    }
    async fn leader_bounded_stream<RB:RangeBounds<u64>+Clone+Debug+OptionalSend>(&mut self,leader:LeaderIdOf<C>,range:RB)->impl Stream<Item=LeaderBoundedStreamResult<C>>+OptionalSend {
        self.stream_entries(Some(leader),interval(&range)).await.stream
    }
}
// Stream pages are owned only until drained; no pinned RocksDB snapshot crosses await.
struct StreamAdapter<C:RaftTypeConfig,S> {stream:S,_c:PhantomData<C>}
impl<C:RaftTypeConfig,S:Stream<Item=LeaderBoundedStreamResult<C>>> StreamAdapter<C,S> {
    fn map_io(self)->impl Stream<Item=io::Result<C::Entry>> {
        use futures_util::StreamExt;
        self.stream.map(|r|r.map_err(ioerr))
    }
}
struct StreamState<C:RaftTypeConfig,K> {
    store:StoreAdapter<C,K>,leader:Option<LeaderIdOf<C>>,range:Option<(u64,u64)>,
    epoch:Option<u64>,buffer:VecDeque<C::Entry>,done:bool,
    pending:Option<LeaderBoundedStreamError<C>>,
}
impl<C:RaftTypeConfig,K:LogCodec<C>> StoreAdapter<C,K> {
    async fn stream_entries(&self,leader:Option<LeaderIdOf<C>>,requested:Option<(u64,u64)>)->StreamAdapter<C,impl Stream<Item=LeaderBoundedStreamResult<C>>+OptionalSend> {
        // The upstream default streams an atomic materialized read. Capture
        // the real retained interval when this async operation creates the
        // stream (not on the first poll). Later appends cannot extend it.
        let initial_leader=leader.clone();
        let initial=self.run(move|s,epoch|{
            if let Some(l)=initial_leader {
                let vote=s.vote()?;
                if vote.as_ref().is_none_or(|v|v.leader_id()!=&l || !v.is_committed()) {
                    return Ok(Err(LeaderBoundedStreamError::LeaderChanged(LeaderChanged::new(l,vote))));
                }
            }
            let view=s.db.read_view().map_err(ioerr)?;
            let m=s.meta(&view)?;
            let actual=match (requested,m.first,m.last) {
                (Some((start,end)),Some(first),Some(last))=>{
                    let start=start.max(first.index());let end=end.min(last.index());
                    (start<=end).then_some((start,end))
                }
                _=>None,
            };
            Ok(Ok((*epoch,actual)))
        }).await;
        let (epoch,range,pending)=match initial {
            Ok(Ok((e,r)))=>(Some(e),r,None),
            Ok(Err(e))=>(None,None,Some(e)),
            Err(e)=>(None,None,Some(e.into())),
        };
        let state=StreamState{store:Self(self.0.clone()),leader,range,epoch,buffer:VecDeque::new(),done:false,pending};
        let stream=stream::unfold(state,|mut st|async move {
            if st.done {return None;}
            if let Some(e)=st.pending.take() {st.done=true;return Some((Err(e),st));}
            let leader=st.leader.clone();let range=st.range;let expected=st.epoch;let needs_page=st.buffer.is_empty();
            let result=st.store.run(move|s,epoch|{
                s.db.check_healthy().map_err(ioerr)?;
                let vote=if leader.is_some(){s.vote()?}else{None};
                if let Some(l)=leader {
                    if vote.as_ref().is_none_or(|v|v.leader_id()!=&l || !v.is_committed()) {
                        return Ok(Err(LeaderBoundedStreamError::LeaderChanged(LeaderChanged::new(l,vote))));
                    }
                }
                if expected.is_some_and(|v|v!=*epoch) {return Err(err("log range changed during bounded replication stream"));}
                let page=if needs_page {range.map(|r|s.page(r,true)).transpose()?.unwrap_or_default()}else{vec![]};
                Ok(Ok((*epoch,page)))
            }).await;
            let (epoch,page)=match result {
                Ok(Ok(v))=>v,
                Ok(Err(e))=>{st.done=true;return Some((Err(e),st));}
                Err(e)=>{st.done=true;return Some((Err(e.into()),st));}
            };
            st.epoch=Some(epoch);
            if needs_page {
                if page.is_empty(){
                    if st.store.0.delivery_epoch.load(Ordering::Acquire)!=epoch {
                        st.done=true;return Some((Err(err("log or vote changed before stream completion").into()),st));
                    }
                    if let Err(e)=st.store.0.db.check_healthy(){st.done=true;return Some((Err(ioerr(e).into()),st));}
                    return None;
                }
                let last=page.last().expect("nonempty page").log_id_parts().1;
                st.range=st.range.and_then(|(_,end)|last.checked_add(1).filter(|n|*n<=end).map(|n|(n,end)));
                st.buffer=page.into();
            }
            let e=st.buffer.pop_front().expect("nonempty page");
            // The blocking job may return before this future is polled again.
            // Recheck the live publication sequence synchronously, with no
            // subsequent await before handing out the buffered item.
            if st.store.0.delivery_epoch.load(Ordering::Acquire)!=epoch {
                st.done=true;return Some((Err(err("log or vote changed before stream delivery").into()),st));
            }
            if let Err(e)=st.store.0.db.check_healthy() {
                st.done=true;return Some((Err(ioerr(e).into()),st));
            }
            Some((Ok(e),st))
        });
        StreamAdapter{stream,_c:PhantomData}
    }
}
impl<C:RaftTypeConfig,K:LogCodec<C>> RaftLogStorage<C> for StoreAdapter<C,K> {
    type LogReader=StoreReader<C,K>;
    async fn get_log_reader(&mut self)->Self::LogReader {StoreReader(Self(self.0.clone()))}
    async fn get_log_state(&mut self)->io::Result<LogState<C>> {
        self.run(|s,_|{let v=s.db.read_view().map_err(ioerr)?;let m=s.meta(&v)?;
            Ok(LogState{last_purged_log_id:m.purged.clone(),last_log_id:m.last.or(m.purged)})}).await
    }
    async fn save_vote(&mut self,vote:&VoteOf<C>)->io::Result<()> {
        let raw=self.0.codec.encode_vote(vote)?;
        if raw.len()>self.0.codec.max_encoded_vote_bytes()? {return Err(err("canonical Vote exceeded declared bound"));}
        self.run_write(move|s,epoch|{
            let k=s.codec.marker_key(Marker::Vote);
            s.live_vote(&s.codec.decode_vote(&raw)?)?;
            if s.db.read(Family::HardState,k).map_err(ioerr)?.as_deref()==Some(raw.as_slice()){return Ok(());}
            let mut b=s.batch();b.put(Family::HardState,k,&raw).map_err(ioerr)?;
            s.fencing_commit(epoch,b)
        }).await
    }
    async fn save_committed(&mut self,id:Option<LogIdOf<C>>)->io::Result<()> {
        self.run_write(move|s,_|{if let Some(id)=&id{s.live_id(id)?;}let mut b=s.batch();s.set_id(&mut b,Marker::Committed,id.as_ref())?;s.commit(b)}).await
    }
    async fn read_committed(&mut self)->io::Result<Option<LogIdOf<C>>> {
        self.run(|s,_|s.read_id(&s.db.read_view().map_err(ioerr)?,Marker::Committed)).await
    }
    async fn append<I>(&mut self,entries:I,callback:IOFlushed<C>)->io::Result<()> where I:IntoIterator<Item=C::Entry>+OptionalSend,I::IntoIter:OptionalSend {
        let encoded=(||{
            let mut result=Vec::new();let mut used=0usize;
            let max_entry=self.0.codec.max_encoded_entry_bytes()?;
            for entry in entries {
                let id=entry.log_id();
                let bytes=self.0.codec.encode_entry(&entry)?;
                if bytes.len()>max_entry {return Err(err("canonical codec exceeded declared entry bound"));}
                used=used.checked_add(bytes.len()).and_then(|v|v.checked_add(8)).ok_or_else(||err("append byte overflow"))?;
                if result.len()==self.0.limits.max_entries || used>self.0.limits.max_bytes {return Err(err("append exceeds configured bounds"));}
                result.push((id,bytes));
            }
            Ok(result)
        })();
        let records=match encoded {Ok(v)=>v,Err(e)=>{callback.io_completed(Err(err(&e.to_string())));return Err(e);}};
        // Callback moves with the blocking operation; cancellation of awaiting future
        // cannot falsely acknowledge or transfer the write to a new owner.
        let s=self.0.clone();
        let writer=s.writer.clone().lock_owned().await;
        let permit=match s.permits.clone().acquire_owned().await {Ok(v)=>v,Err(e)=>{callback.io_completed(Err(ioerr(&e)));return Err(ioerr(e));}};
        tokio::task::spawn_blocking(move||{
            let _permit=permit;let _writer=writer;
            let result=(||{
                let _guard=s.gate.lock().map_err(|_|{s.db.quarantine();err("log submission gate poisoned")})?;
                let v=s.db.read_view().map_err(ioerr)?;
                let mut m=s.meta(&v)?;let mut b=s.batch();
                let root=s.unreleased_root(&v)?;
                let mut root_bytes=s.retained_root_bytes.load(Ordering::Acquire);
                if let Some(marker)=&root{s.root_capacity(marker,s.root_count(&m)?,root_bytes)?;}

                let mut previous:Option<LogIdOf<C>>=None;
                for (id,bytes) in records {
                    let i=id.index();
                    s.live_id(&id)?;
                    if previous.as_ref().is_some_and(|p|!follows(p,&id)){return Err(err("append input is not contiguous in advanced LogId order"));}
                    previous=Some(id.clone());
                    if m.purged.as_ref().is_some_and(|p|i<=p.index()){return Err(err("append intersects purged prefix"));}
                    if m.last.as_ref().is_some_and(|l|i<=l.index()) {
                        if m.first.as_ref().is_none_or(|f|i<f.index()){return Err(err("append precedes durable first anchor"));}
                        let Some(existing)=v.read(Family::RaftLog,&s.key(i)).map_err(ioerr)? else{return s.corrupt("missing anchored duplicate entry");};
                        s.decode_entry(&existing,i)?;
                        if existing!=bytes{return Err(err("append overlaps a different durable entry; truncate first"));}
                        continue;
                    }
                    if let Some(l)=m.last.as_ref().or(m.purged.as_ref()) {if !follows(l,&id){return Err(err("append would create a log hole or descending advanced LogId"));}}
                    if let Some(marker)=&root{
                        let count=i.checked_add(1).ok_or_else(||err("root retained count overflow"))?;
                        if m.first.is_none()&&i!=0{return s.corrupt("unreleased root initial log must begin at index zero")}
                        let charge=u64::try_from(bytes.len().checked_add(8).ok_or_else(||err("root retained row byte overflow"))?).map_err(ioerr)?;
                        root_bytes=root_bytes.checked_add(charge).ok_or_else(||err("root retained bytes overflow"))?;
                        s.root_capacity(marker,count,root_bytes)?;
                    }
                    b.put(Family::RaftLog,&s.key(i),&bytes).map_err(ioerr)?;
                    if m.first.is_none(){m.first=Some(id.clone());}
                    m.last=Some(id);
                }
                if previous.is_none(){return Ok(());}
                s.set_id(&mut b,Marker::First,m.first.as_ref())?;
                s.set_id(&mut b,Marker::Last,m.last.as_ref())?;
                s.commit(b)?;
                if root.is_some(){s.retained_root_bytes.store(root_bytes,Ordering::Release);}
                Ok(())
            })();
            callback.io_completed(result.as_ref().map(|_|()).map_err(ioerr));
            result
        }).await.map_err(|e|{self.0.db.quarantine();ioerr(e)})?
    }
    async fn truncate_after(&mut self,last:Option<LogIdOf<C>>)->io::Result<()> {
        self.run_write(move|s,epoch|{
            if let Some(id)=&last{s.live_id(id)?;}
            let v=s.db.read_view().map_err(ioerr)?;let mut m=s.meta(&v)?;
            if let (Some(last),Some(p))=(&last,&m.purged) {
                if last.index()<p.index(){return Err(err("truncate intersects purged prefix"));}
                if last.index()==p.index() && last!=p {return Err(err("truncate purged boundary log id mismatch"));}
            }
            let Some(tail)=m.last.as_ref() else{return Ok(());};
            if let Some(last)=&last {
                if last.index()==tail.index(){return if last==tail {Ok(())}else{Err(err("truncate tail log id mismatch"))};}
                // Official Suite delete_logs_after_11 requires a beyond-tail no-op.
                if last.index()>tail.index(){return Ok(());}
            }
            let first=m.first.as_ref().expect("anchor validated").index();
            let start=last.as_ref().and_then(|l|l.index().checked_add(1)).unwrap_or(0).max(first);
            let root=s.unreleased_root(&v)?;
            let remaining_root_bytes=if root.is_some(){
                let removed=s.retained_range_bytes(&v,start,tail.index())?;
                Some(s.retained_root_bytes.load(Ordering::Acquire).checked_sub(removed).ok_or_else(||err("root retained byte accounting underflow"))?)
            }else{None};
            if start<=first {m.first=None;m.last=None;}
            else {
                let e=s.read_entry(&v,start-1)?.log_id();
                if last.as_ref()!=Some(&e){return Err(err("truncate boundary log id mismatch"));}
                m.last=Some(e);
            }
            let mut b=s.batch();b.delete_log_range(&s.key(start),&s.end_key(u64::MAX)).map_err(ioerr)?;
            s.set_id(&mut b,Marker::First,m.first.as_ref())?;s.set_id(&mut b,Marker::Last,m.last.as_ref())?;
            s.fencing_commit(epoch,b)?;
            if let Some(bytes)=remaining_root_bytes{s.retained_root_bytes.store(bytes,Ordering::Release);}
            Ok(())
        }).await
    }
    async fn purge(&mut self,id:LogIdOf<C>)->io::Result<()> {
        self.run_write(move|s,epoch|{
            s.live_id(&id)?;
            let v=s.db.read_view().map_err(ioerr)?;let mut m=s.meta(&v)?;
            if let Some(raw)=v.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?{
                let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
                if marker.retention_released.is_none(){return Err(err("initial root all-voter genesis retention barrier"))}
            }
            if let Some(p)=&m.purged {if id.index()<p.index(){return Err(err("purge moves backwards"));}if id.index()==p.index(){return if id==*p {Ok(())}else{Err(err("purge boundary log id mismatch"))};}if id<=*p{return Err(err("purge moves backwards in advanced LogId order"));}}
            if let (Some(f),Some(l))=(&m.first,&m.last) {
                if id.index()>=f.index() && id.index()<=l.index() && s.read_entry(&v,id.index())?.log_id()!=id {return Err(err("purge boundary log id mismatch"));}
                if id.index()>=l.index(){
                    if id<*l{return Err(err("purge moves backwards from retained tail in advanced LogId order"));}
                    m.first=None;m.last=None;
                }
                else if id.index()>=f.index(){m.first=Some(s.read_entry(&v,id.index()+1)?.log_id());}
                else if !follows(&id,f){return Err(err("purge would create a durable hole or descending advanced LogId"));}
            }
            let mut b=s.batch();b.delete_log_range(&s.key(0),&s.end_key(id.index())).map_err(ioerr)?;
            s.set_id(&mut b,Marker::Purged,Some(&id))?;s.set_id(&mut b,Marker::First,m.first.as_ref())?;s.set_id(&mut b,Marker::Last,m.last.as_ref())?;
            s.fencing_commit(epoch,b)
        }).await
    }
}

impl<C:RaftTypeConfig,K:LogCodec<C>> RaftLogReader<C> for StoreReader<C,K> {
    async fn try_get_log_entries<RB:RangeBounds<u64>+Clone+Debug+OptionalSend>(&mut self,range:RB)->io::Result<Vec<C::Entry>> {self.0.try_get_log_entries(range).await}
    async fn limited_get_log_entries(&mut self,start:u64,end:u64)->io::Result<Vec<C::Entry>>{self.0.limited_get_log_entries(start,end).await}
    async fn read_vote(&mut self)->io::Result<Option<VoteOf<C>>>{self.0.read_vote().await}
    async fn entries_stream<RB:RangeBounds<u64>+Clone+Debug+OptionalSend>(&mut self,range:RB)->impl Stream<Item=io::Result<C::Entry>>+OptionalSend {
        self.0.stream_entries(None,interval(&range)).await.map_io()
    }
    async fn leader_bounded_stream<RB:RangeBounds<u64>+Clone+Debug+OptionalSend>(&mut self,leader:LeaderIdOf<C>,range:RB)->impl Stream<Item=LeaderBoundedStreamResult<C>>+OptionalSend {
        self.0.stream_entries(Some(leader),interval(&range)).await.stream
    }
}
