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
    fn membership_limits(&self)->meta_protocol::storage_model::MembershipLimits;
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
    live:OnceLock<crate::live_horizon::LiveHorizon>, live_recovery:OnceLock<crate::recovery_floor_guard::GroupRecoveryRuntime>, gate: Mutex<u64>, delivery_epoch: AtomicU64, retained_root_bytes:AtomicU64, retained_hold:Mutex<Option<RetentionHoldIdentity>>, writer: Arc<tokio::sync::Mutex<()>>, _type: PhantomData<C>,
}
pub struct StoreAdapter<C: RaftTypeConfig,K>(Arc<Inner<C,K>>);
/// Reader handles have no mutation trait or public access to the write owner.
pub struct StoreReader<C: RaftTypeConfig,K>(StoreAdapter<C,K>);
impl<C:RaftTypeConfig,K> Clone for StoreReader<C,K> {
    fn clone(&self)->Self { Self(StoreAdapter(self.0.0.clone())) }
}
fn err(message: &str)->io::Error { io::Error::other(message.to_owned()) }
fn ioerr(e: impl std::fmt::Display)->io::Error { io::Error::other(e.to_string()) }
#[derive(Clone,Debug,Eq,PartialEq)]
enum RetentionHoldIdentity{Genesis([u8;32]),Target(meta_protocol::storage_model::PersistedLogId,[u8;32]),Recovery(meta_protocol::storage_model::PersistedLogId),Released(meta_protocol::storage_model::PersistedLogId)}
struct RetentionHold{max_entries:u64,max_bytes:u64,identity:RetentionHoldIdentity,protected_applied:Option<meta_protocol::storage_model::PersistedLogId>}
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
    fn retention_hold(&self,v:&ReadView<'_>)->io::Result<Option<RetentionHold>>{
        use meta_protocol::group_provision_model::{GroupBootstrapMarker,GROUP_BOOTSTRAP_KEY};
        let root=v.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?
            .map(|raw|meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)).transpose()?;
        let target=v.read(Family::HardState,GROUP_BOOTSTRAP_KEY).map_err(ioerr)?
            .map(|raw|GroupBootstrapMarker::decode(&raw).map_err(ioerr)).transpose()?;
        if root.is_some()&&target.is_some(){return self.corrupt("root and target bootstrap markers coexist")}
        if let Some(marker)=root{
            let max_entries=marker.unreleased_max_log_entries;let max_bytes=marker.unreleased_max_log_bytes;
            if marker.retention_released.is_none(){
                return Ok(Some(RetentionHold{max_entries,max_bytes,identity:RetentionHoldIdentity::Genesis(marker.signed_manifest_sha256),protected_applied:None}))
            }
            let cut=match crate::recovery_floor_guard::selected(v,self.live_recovery.get().map(|c|&c.placement),self.codec.membership_limits())?{
                crate::recovery_floor_guard::Gate::Proven(cut)|crate::recovery_floor_guard::Gate::Historical(cut)=>cut,
                _=>return Err(err("released root recovery floor unavailable")),
            };
            let identity=cut.pending.as_ref().map_or(RetentionHoldIdentity::Released(cut.floor.recorded_at),|p|RetentionHoldIdentity::Recovery(p.created()));
            let applied=v.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?.map(|raw|meta_protocol::storage_model::PersistedLogId::decode(&raw).map_err(ioerr)).transpose()?;
            return Ok(Some(RetentionHold{max_entries,max_bytes,identity,protected_applied:applied}))
        }
        let Some(marker)=target else{return Ok(None)};
        let max_entries=marker.unreleased_max_log_entries;let max_bytes=marker.unreleased_max_log_bytes;
        let applied=v.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?
            .map(|raw|meta_protocol::storage_model::PersistedLogId::decode(&raw).map_err(ioerr)).transpose()?;
        if marker.committed_at.is_some_and(|commit|applied.is_none_or(|at|!commit.at_or_before(at))){return self.corrupt("target bootstrap marker ahead of durable applied")}
        match crate::recovery_floor_guard::selected(v,self.live_recovery.get().map(|c|&c.placement),self.codec.membership_limits())?{
            crate::recovery_floor_guard::Gate::Held=>Ok(Some(RetentionHold{max_entries,max_bytes,
              identity:RetentionHoldIdentity::Target(marker.root_created,marker.manifest_sha256),protected_applied:applied})),
            crate::recovery_floor_guard::Gate::Proven(cut)|crate::recovery_floor_guard::Gate::Historical(cut)=>{
              let identity=cut.pending.as_ref().map_or(RetentionHoldIdentity::Released(cut.floor.recorded_at),|p|RetentionHoldIdentity::Recovery(p.created()));
              Ok(Some(RetentionHold{max_entries,max_bytes,identity,protected_applied:applied}))
            },
            crate::recovery_floor_guard::Gate::Diagnostic=>self.corrupt("explicit target marker cannot use diagnostic retention"),
        }
    }
    fn retained_count(&self,m:&Meta<C>)->io::Result<u64>{
        match (&m.first,&m.last){
            (Some(f),Some(l))=>l.index().checked_sub(f.index()).and_then(|n|n.checked_add(1)).ok_or_else(||err("retained physical log count overflow")),
            (None,None)=>Ok(0),_=>self.corrupt("invalid retained log range"),
        }
    }
    fn hold_count(&self,v:&ReadView<'_>,m:&Meta<C>,hold:&RetentionHold)->io::Result<u64>{
        match &hold.identity{
            RetentionHoldIdentity::Genesis(_)=>self.root_count(m),
            RetentionHoldIdentity::Target(..)=>{
                if m.purged.is_some()||m.first.as_ref().is_some_and(|id|id.index()!=0){return self.corrupt("held target bootstrap lost original log prefix")}
                let count=self.root_count(m)?;
                if let Some(applied)=hold.protected_applied{
                    let actual=self.read_entry(v,applied.index)?.log_id();
                    let exact=meta_protocol::storage_model::PersistedLogId::decode(&self.codec.encode_id(&actual)?).map_err(ioerr)?;
                    if exact!=applied{return self.corrupt("target held log does not contain exact durable applied boundary")}
                }
                Ok(count)
            },
            RetentionHoldIdentity::Released(_)=>self.retained_count(m),
            RetentionHoldIdentity::Recovery(created)=>{
                let (Some(first),Some(last))=(&m.first,&m.last)else{return self.corrupt("pending scope original creation log absent")};
                if created.index<first.index()||created.index>last.index(){return self.corrupt("pending scope original creation log no longer retained")}
                let actual=meta_protocol::storage_model::PersistedLogId::decode(&self.codec.encode_id(&self.read_entry(v,created.index)?.log_id())?).map_err(ioerr)?;
                if actual!=*created{return self.corrupt("pending scope retained full creation LogId differs")}
                self.retained_count(m)
            }
        }
    }
    fn hold_usage(&self,v:&ReadView<'_>,m:&Meta<C>,hold:&RetentionHold)->io::Result<(u64,u64)>{
        let count=self.hold_count(v,m,hold)?;
        let mut cached=self.retained_hold.lock().map_err(|_|err("physical retention accounting poisoned"))?;
        let bytes=if cached.as_ref()==Some(&hold.identity){self.retained_root_bytes.load(Ordering::Acquire)}else{
            let bytes=match (&m.first,&m.last){(Some(f),Some(l))=>self.retained_range_bytes(v,f.index(),l.index())?,(None,None)=>0,_=>return self.corrupt("invalid retained log range")};
            self.retained_root_bytes.store(bytes,Ordering::Release);*cached=Some(hold.identity.clone());bytes
        };
        // A previously durable released suffix may exceed the new continuous
        // signed-cap admission. Preserve and permit exact duplicate/truncate
        // recovery; every new append must still pass the original hard cap.
        if matches!(&hold.identity,RetentionHoldIdentity::Genesis(_)|RetentionHoldIdentity::Target(..)){self.root_capacity(hold.max_entries,hold.max_bytes,count,bytes)?;}
        Ok((count,bytes))
    }
    fn root_count(&self,m:&Meta<C>)->io::Result<u64>{
        if m.purged.is_some()||m.first.as_ref().is_some_and(|f|f.index()!=0){
            return self.corrupt("unreleased root lost original log prefix")
        }
        m.last.as_ref().map_or(Ok(0),|l|l.index().checked_add(1).ok_or_else(||err("root retained count overflow")))
    }
    fn root_capacity(&self,max_entries:u64,max_bytes:u64,count:u64,bytes:u64)->io::Result<()>{
        super::retention::require_hard(count,bytes,max_entries,max_bytes)
    }
    fn root_capacity_cut(&self,view:&ReadView<'_>,meta:&Meta<C>,provision:bool)->io::Result<Option<(u64,u64,u64,u64)>>{
        if let Some(hold)=self.retention_hold(view)?{
            let(count,bytes)=self.hold_usage(view,meta,&hold)?;
            return Ok(Some((count,bytes,hold.max_entries,hold.max_bytes)))
        }
        if !provision{return Ok(None)}
        let raw=view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.ok_or_else(||err("scope provision requires exact original root signed cap"))?;
        let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
        if marker.retention_released.is_none(){return Err(err("scope provision before original release"))}
        let count=self.retained_count(meta)?;
        let bytes=match (&meta.first,&meta.last){(Some(f),Some(l))=>self.retained_range_bytes(view,f.index(),l.index())?,(None,None)=>0,_=>return self.corrupt("invalid retained log range")};
        self.root_capacity(marker.unreleased_max_log_entries,marker.unreleased_max_log_bytes,count,bytes)?;Ok(Some((count,bytes,marker.unreleased_max_log_entries,marker.unreleased_max_log_bytes)))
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
        let root=self.retention_hold(&v)?;let mut root_bytes=0u64;
        if let Some(id)=&m.purged{
            let target=meta_protocol::storage_model::PersistedLogId::decode(&self.codec.encode_id(id)?).map_err(ioerr)?;
            match crate::recovery_floor_guard::selected(&v,None,self.codec.membership_limits())?{
                crate::recovery_floor_guard::Gate::Proven(cut)|crate::recovery_floor_guard::Gate::Historical(cut)=>{
                    if !target.at_or_before(cut.floor.floor()){return self.corrupt("durable purged prefix exceeds original historical recovery floor")}
                },
                crate::recovery_floor_guard::Gate::Diagnostic=>(), // low-level unactivated official fixtures only
                crate::recovery_floor_guard::Gate::Held=>return self.corrupt("unreleased group lost retained recovery prefix"),
            }
        }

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
        if let Some(hold)=root{
            let count=self.hold_count(&v,&m,&hold)?;
            if matches!(&hold.identity,RetentionHoldIdentity::Genesis(_)|RetentionHoldIdentity::Target(..)){self.root_capacity(hold.max_entries,hold.max_bytes,count,root_bytes)?;}
            self.retained_root_bytes.store(root_bytes,Ordering::Release);
            *self.retained_hold.lock().map_err(|_|err("physical retention accounting poisoned"))?=Some(hold.identity);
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
    fn floor_purge_commit(&self,epoch:&mut u64,b:AtomicBatch,cut:&crate::recovery_floor_guard::FloorCut)->io::Result<bool>{
        let context=self.live_recovery.get().ok_or_else(||err("physical recovery clock is not armed"))?;
        let busy=epoch.checked_add(1).ok_or_else(||err("stream generation exhausted"))?;
        let next=busy.checked_add(1).ok_or_else(||err("stream generation exhausted"))?;
        self.delivery_epoch.store(busy,Ordering::Release);
        let result=self.db.commit_checked(b,||{
            let now=context.clock.now().map_err(|_|meta_storage::GroupError::CommitAdmissionRejected)?;
            cut.require_purge_time(now).map_err(|_|meta_storage::GroupError::CommitAdmissionRejected)
        });
        *epoch=next;self.delivery_epoch.store(next,Ordering::Release);
        match result.map_err(ioerr)?{CommitOutcome::Applied=>Ok(true),CommitOutcome::CompareFailed=>Ok(false)}
    }
    fn vote_at(&self,view:&ReadView<'_>)->io::Result<Option<VoteOf<C>>> {
        view.read(Family::HardState,self.codec.marker_key(Marker::Vote)).map_err(ioerr)?
            .map(|b|self.codec.decode_vote(&b).or_else(|_|self.corrupt("invalid durable vote"))).transpose()
    }
    fn vote(&self)->io::Result<Option<VoteOf<C>>> {
        self.vote_at(&self.db.read_view().map_err(ioerr)?)
    }
    // OpenRaft saves a new commit before applying the submitted entries.
    // The tail anchor is updated atomically with append/truncate, so the
    // common case needs no second decode of a potentially large command.
    fn require_commit_target(&self, view: &ReadView<'_>, id: &LogIdOf<C>) -> io::Result<()> {
        let tail = self.read_id(view, Marker::Last)?;
        if tail.as_ref() == Some(id) {
            return Ok(());
        }
        if tail.as_ref().is_some_and(|last| id.index() <= last.index())
            && self.read_id(view, Marker::First)?.is_some_and(|first| id.index() >= first.index())
        {
            if self.read_entry(view, id.index())?.log_id() != *id {
                return Err(err("commit differs from exact retained LogId"));
            }
            return Ok(());
        }
        // Snapshot installation can cover a cut outside the local log.
        // Never infer its leader from the index or a later snapshot.
        let purged = self.read_id(view, Marker::Purged)?;
        if purged.as_ref() == Some(id) {
            return Ok(());
        }
        if tail.or(purged).is_none_or(|last| id.index() > last.index() && id > &last) {
            let applied = view.read(Family::HardState, meta_protocol::state_model::LAST_APPLIED_KEY)
                .map_err(ioerr)?;
            if applied.as_deref() == Some(self.codec.encode_id(id)?.as_slice()) {
                return Ok(());
            }
        }
        Err(err("commit has no exact retained, purged or applied LogId"))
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
        let this=Self(Arc::new(Inner{db,codec,limits,permits,live:OnceLock::new(),live_recovery:OnceLock::new(),gate:Mutex::new(0),delivery_epoch:AtomicU64::new(0),retained_root_bytes:AtomicU64::new(0),retained_hold:Mutex::new(None),writer:Arc::new(tokio::sync::Mutex::new(())),_type:PhantomData}));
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
    pub(crate) async fn arm_live(&mut self,state:&crate::state_machine::StateMachine,horizon:crate::live_horizon::LiveHorizon,
        recovery:crate::recovery_floor_guard::GroupRecoveryRuntime)->io::Result<()>{
        self.verify_placement(&recovery.placement).await?;
        // Actual worst seven operations: tombstone+three log IDs and exact
        // selected-generation/verified-floor/full applied membership preimages.
        let floor_key=meta_protocol::group_recovery_floor::group_recovery_floor_key(1).map_err(ioerr)?.len();
        let floor_value=meta_protocol::group_recovery_floor::GroupRecoveryFloor::max_encoded_bytes().map_err(ioerr)?;
        let selector_key=meta_protocol::state_model::ACTIVE_GENERATION_KEY.len();
        let selector_value=meta_protocol::state_model::encode_active_generation(1).map_err(ioerr)?.len();
        let membership_key=meta_protocol::state_model::APPLIED_MEMBERSHIP_KEY.len();
        let membership_value=meta_protocol::storage_model::max_encoded_envelope_bytes(self.0.codec.membership_limits().max_payload_bytes).map_err(ioerr)?;
        let codec=&self.0.codec;let id=codec.max_encoded_id_bytes()?;
        let marker=[Marker::Purged,Marker::First,Marker::Last].into_iter().try_fold(0usize,|n,m|n.checked_add(codec.marker_key(m).len())?.checked_add(id)).ok_or_else(||err("physical floor guard bound overflow"))?;
        let target_key=meta_protocol::group_provision_model::GROUP_BOOTSTRAP_KEY.len();
        let target_value=meta_protocol::group_provision_model::GroupBootstrapMarker::max_encoded_bytes().map_err(ioerr)?;
        let total=[codec.log_key(0).len(),codec.log_end().len(),marker,floor_key,floor_value,selector_key,selector_value,membership_key,membership_value,target_key,target_value].into_iter().try_fold(0usize,|n,v|n.checked_add(v)).ok_or_else(||err("physical floor guard bound overflow"))?;
        let key=[floor_key,selector_key,membership_key,target_key,codec.log_end().len(),codec.marker_key(Marker::Purged).len(),codec.marker_key(Marker::First).len(),codec.marker_key(Marker::Last).len()].into_iter().max().ok_or_else(||err("physical floor key bound"))?;
        if !self.0.limits.batch.covers(8,key,floor_value.max(selector_value).max(membership_value).max(target_value).max(id),total){return Err(err("physical batch cannot cover exact recovery floor purge guard"))}
        state.arm_live(self.0.db.clone(),horizon,recovery.clone()).await?;
        self.run_write(move|s,_|{
            let v=s.db.read_view().map_err(ioerr)?;let m=s.meta(&v)?;
            if let Some(purged)=&m.purged{
                let target=meta_protocol::storage_model::PersistedLogId::decode(&s.codec.encode_id(purged)?).map_err(ioerr)?;
                let cut=match crate::recovery_floor_guard::selected(&v,Some(&recovery.placement),s.codec.membership_limits())?{
                    crate::recovery_floor_guard::Gate::Proven(cut)|crate::recovery_floor_guard::Gate::Historical(cut)=>cut,
                    _=>return Err(err("existing live purged prefix lacks verified original recovery floor")),
                };
                // This prefix is already physically and durably purged. Reopen
                // proves its immutable historical floor/full LogId, not current
                // permission to purge again. Expired/revoked authorization
                // must leave the same Raft peer and maintenance owner reachable.
                if !target.at_or_before(cut.floor.floor()){return Err(err("existing live purged prefix exceeds verified historical recovery floor"))}
            }
            for id in [m.first,m.last,m.purged,s.read_id(&v,Marker::Committed)?].into_iter().flatten(){horizon.check_id(&id)?;}
            if let Some(vote)=s.vote()?{horizon.check_vote(&vote)?;}
            s.live_recovery.set(recovery).map_err(|_|err("live physical recovery context already armed"))?;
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
        use meta_protocol::{command_model::TypedCommand,floor_advance::FloorAdvanceAction};
        // All-voter recovery control is one exact original phase. A new
        // leader may re-observe the selected pending/completed proof; it must
        // not append a replacement while an earlier submitted phase remains
        // in the unapplied retained suffix.
        #[derive(PartialEq,Eq)]
        enum RecoveryPhase{Begin,FloorTerminal(meta_protocol::storage_model::PersistedLogId),ScopeRelease(meta_protocol::storage_model::PersistedLogId),
            Role(meta_protocol::floor_advance::FloorAdvanceAttempt,Vec<u8>),Grant(meta_protocol::floor_advance::FloorAdvanceAttempt,Vec<u8>,u64),Anchor(Vec<u8>),Emergency(Vec<u8>)}
        fn phase(command:&TypedCommand)->io::Result<Option<RecoveryPhase>>{
            use meta_protocol::snapshot_admin_role::{RoleAction,GrantAction};
            Ok(match command{
                TypedCommand::FloorAdvance(c)=>Some(match c.details().map_err(ioerr)?.1{
                    FloorAdvanceAction::Begin{..}=>RecoveryPhase::Begin,
                    FloorAdvanceAction::Release(p)=>RecoveryPhase::FloorTerminal(p.pending.created),
                    FloorAdvanceAction::Cancel{attempt,..}=>RecoveryPhase::FloorTerminal(attempt.created)}),
                TypedCommand::ScopeRecoveryRelease(c)=>Some(RecoveryPhase::ScopeRelease(c.proof().map_err(ioerr)?.pending.created)),
                TypedCommand::SnapshotArchiveAdminRole(c)=>{let(i,_)=c.details().map_err(ioerr)?;match i.action{RoleAction::IssueFloorAdvance{attempt,..}=>Some(RecoveryPhase::Role(attempt,i.route.scope_id)),_=>None}},
                TypedCommand::SnapshotInstallGrant(c)=>{let(i,_)=c.details().map_err(ioerr)?;match i.action{GrantAction::IssueFloorAdvance{attempt,..}=>Some(RecoveryPhase::Grant(attempt,i.route.scope_id,i.target.node_id)),_=>None}},
                TypedCommand::RootRecoveryAnchor(c)=>Some(RecoveryPhase::Anchor(c.intent().map_err(ioerr)?.operation_id)),
                TypedCommand::RootEmergency(c)=>Some(RecoveryPhase::Emergency(c.intent().map_err(ioerr)?.operation_id)),
                _=>None,
            })
        }
        let recovery_kind=phase(command)?;
        if let Some(kind)=recovery_kind{
            return self.0.run(move|s,_|{
                use openraft::entry::EntryPayload;
                let view=s.db.read_view().map_err(ioerr)?;
                let raw=view.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("actual recovery command lacks applied boundary"))?;
                let applied=meta_protocol::storage_model::PersistedLogId::decode(&raw).map_err(ioerr)?;
                let start=applied.index.checked_add(1).ok_or_else(||err("recovery applied boundary exhausted"))?;let key=s.key(start);
                let mut cursor=view.log_cursor(ScanStart::Inclusive(&key),None).map_err(ioerr)?;let began=Instant::now();
                loop{
                    if began.elapsed()>=s.limits.recovery_timeout{return Err(err("unresolved group recovery lookup deadline"))}
                    let page=cursor.next_page(s.limits.page_entries,s.limits.page_bytes).map_err(ioerr)?;
                    for row in page.records{
                        let index=u64::from_be_bytes(row.key.as_slice().try_into().map_err(|_|err("recovery retained key malformed"))?);
                        let entry=s.decode_entry(&row.value,index)?;
                        let prior=match entry.payload{EntryPayload::Normal(command)=>phase(&command)?,_=>None};
                        if prior.as_ref()==Some(&kind){return Err(err("original group recovery phase retained with unresolved outcome; observe actual selected state"))}
                    }
                    if !page.has_more{return Ok(())}
                }
            }).await
        }
        let phase=match command{
            TypedCommand::RootGenesis(_)=>0,TypedCommand::RootGenesisReady(_)=>1,TypedCommand::RootGenesisRetention(_)=>2,
            TypedCommand::RootGroup(meta_protocol::group_provision_model::RootGroupCommand::TargetBootstrap{..})=>3,
            _=>return Ok(()),
        };
        self.0.run(move|s,_|{
            use openraft::entry::EntryPayload;
            let view=s.db.read_view().map_err(ioerr)?;
            if phase==3{
                use meta_protocol::group_provision_model::{GROUP_BOOTSTRAP_KEY,GroupBootstrapMarker};
                let raw=view.read(Family::HardState,GROUP_BOOTSTRAP_KEY).map_err(ioerr)?.ok_or_else(||err("original target bootstrap marker unavailable"))?;
                let marker=GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;
                if marker.committed_at.is_some(){return Err(err("original target bootstrap already applied; inspect durable marker"))}
            }else{
                let Some(marker)=s.unreleased_root(&view)?else{return Err(err("root bootstrap original retention marker unavailable"))};
                if match phase{0=>marker.committed_at.is_some(),1=>marker.ready.is_some(),2=>marker.retention_released.is_some(),_=>true}{
                    return Err(err("original root bootstrap control already applied; inspect durable marker"))
                }
            }
            let m=s.meta(&view)?;s.root_count(&m)?;
            let applied=view.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?
                .map(|raw|meta_protocol::storage_model::PersistedLogId::decode(&raw).map_err(ioerr)).transpose()?;
            let mut cursor=view.log_cursor(ScanStart::Beginning,None).map_err(ioerr)?;let started=Instant::now();
            loop{
                if started.elapsed()>=s.limits.recovery_timeout{return Err(err("original root control lookup deadline"))}
                let page=cursor.next_page(s.limits.page_entries,s.limits.page_bytes).map_err(ioerr)?;
                for row in page.records{
                    let index=u64::from_be_bytes(row.key.as_slice().try_into().map_err(|_|err("root control retained key malformed"))?);
                    let entry=s.decode_entry(&row.value,index)?;
                    let entry_id=crate::codec::log_from_library(&entry.log_id());
                    let same=match entry.payload{
                        EntryPayload::Normal(TypedCommand::RootGenesis(_))=>phase==0,
                        EntryPayload::Normal(TypedCommand::RootGenesisReady(_))=>phase==1,
                        EntryPayload::Normal(TypedCommand::RootGenesisRetention(_))=>phase==2,
                        EntryPayload::Normal(TypedCommand::RootGroup(meta_protocol::group_provision_model::RootGroupCommand::TargetBootstrap{..}))=>phase==3,
                        _=>false,
                    };
                    if same{
                        // Stage14 has a deterministic typed rejection for a
                        // stale proof. Once actual full apply passed that exact
                        // entry and release marker is still absent, a newly
                        // qualified proof may be proposed. Unapplied entries
                        // remain unknown and cannot be resubmitted.
                        if phase==2&&applied.is_some_and(|id|entry_id.at_or_before(id)){continue}
                        return Err(err("original root bootstrap control retained with unresolved outcome; observe marker, do not reissue"))
                    }
                }
                if !page.has_more{return Ok(())}
            }
        }).await
    }
    pub(crate) async fn coverage_progress_active(&self)->io::Result<bool>{
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;
            Ok(super::coverage_reservation::selected(&view,None,s.codec.max_encoded_entry_bytes()?)?.is_some())
        }).await
    }
    pub(crate) async fn coverage_intermediate_required(&self)->io::Result<bool>{
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;let meta=s.meta(&view)?;
            let Some(used)=s.root_capacity_cut(&view,&meta,false)?else{return Ok(false)};
            let Some(reserve)=super::coverage_reservation::selected(&view,None,s.codec.max_encoded_entry_bytes()?)?else{return Ok(false)};
            super::coverage_reservation::needs_intermediate(&reserve,used,s.codec.max_encoded_entry_bytes()?)
        }).await
    }
    /// Trigger maintenance before ordinary admission reaches the retained
    /// lower half. This is a scheduling hint only; the actual signed repair
    /// reserve and selected proof are rechecked under the proposal owner.
    pub(crate) async fn floor_log_pressure(&self)->io::Result<bool>{
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;let meta=s.meta(&view)?;
            let Some((count,bytes,max_entries,max_bytes))=s.root_capacity_cut(&view,&meta,false)?else{return Ok(false)};
            if let Some(reserve)=super::coverage_reservation::selected(&view,None,s.codec.max_encoded_entry_bytes()?)?{if super::coverage_reservation::needs_intermediate(&reserve,(count,bytes,max_entries,max_bytes),s.codec.max_encoded_entry_bytes()?)?{return Ok(true)}}
            if count<max_entries/4&&bytes<max_bytes/4{return Ok(false)}
            let Some(last)=meta.last.as_ref() else{return Ok(false)};
            let generation=meta_protocol::state_model::decode_active_generation(&view.read(Family::HardState,meta_protocol::state_model::ACTIVE_GENERATION_KEY).map_err(ioerr)?.ok_or_else(||err("actual floor pressure selector absent"))?).map_err(ioerr)?;
            let Some(raw)=view.read(Family::State,&meta_protocol::group_recovery_floor::group_recovery_floor_key(generation).map_err(ioerr)?).map_err(ioerr)?else{return Ok(false)};
            let floor=meta_protocol::group_recovery_floor::GroupRecoveryFloor::decode(&raw).map_err(ioerr)?;
            if last.index()<=floor.floor().index{return Ok(false)}
            let first=meta.first.as_ref().ok_or_else(||err("actual retained floor pressure prefix absent"))?.index().max(floor.floor().index.checked_add(1).ok_or_else(||err("floor log pressure index overflow"))?);
            if first>last.index(){return Ok(false)}
            let unqualified=last.index().checked_sub(first).and_then(|n|n.checked_add(1)).ok_or_else(||err("floor log pressure count overflow"))?;
            let unqualified_bytes=s.retained_range_bytes(&view,first,last.index())?;
            Ok(unqualified>=max_entries/4||unqualified_bytes>=max_bytes/4)
        }).await
    }
    pub(crate) async fn root_control_capacity(&self,command:&meta_protocol::command_model::TypedCommand,receipt_credit:Option<crate::state_machine::receipt_archive_provider_read::ReceiptCapacityCredit>)->io::Result<Option<super::source_reservation::RootProposalCapacity>>{
        let command=command.clone();
        let provision=matches!(command,meta_protocol::command_model::TypedCommand::RootScope(_));
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;let meta=s.meta(&view)?;
            let Some(used)=s.root_capacity_cut(&view,&meta,provision)?else{
                if matches!(command,meta_protocol::command_model::TypedCommand::SourceBootstrap(_)){return Err(err("explicit source bootstrap requires current durable source pending"))}
                if let meta_protocol::command_model::TypedCommand::ArchiveControl(c)=&command{if c.is_coverage_control(s.codec.max_encoded_entry_bytes()?).map_err(ioerr)?{return Err(err("coverage control requires actual released signed physical owner"))}}
                return Ok(None)
            };
            let repair=super::source_reservation::repair_roster(&view,s.codec.membership_limits())?;
            let mut source=super::source_reservation::selected(&view,&command,s.codec.membership_limits(),repair,s.live_recovery.get().map(|v|v.crypto.as_ref()))?;
            if let super::source_reservation::SourceReservation::SourceImport(reserve)=&mut source{
                use openraft::entry::EntryPayload;
                use meta_protocol::{command_model::TypedCommand,root_recovery_anchor::RootRecoveryAnchorAction,state_model::{self,OperationReceipt,ReceiptBudget},root_directory_model::ROOT_DIRECTORY_SCOPE};
                use super::source_reservation::SourceRepairKind as K;
                let generation=state_model::decode_active_generation(&view.read(Family::HardState,state_model::ACTIVE_GENERATION_KEY).map_err(ioerr)?.ok_or_else(||err("source special reservation selector absent"))?).map_err(ioerr)?;
                let applied=meta_protocol::storage_model::PersistedLogId::decode(&view.read(Family::HardState,state_model::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("source special reservation applied absent"))?).map_err(ioerr)?;
                let original=s.read_entry(&view,reserve.created.index)?;
                if crate::codec::log_from_library(&original.log_id)!=reserve.created||!matches!(original.payload,EntryPayload::Normal(TypedCommand::RootScope(ref c)) if c.route==reserve.route&&c.intent().is_ok_and(|i|i.spec.policy.scope_id()==meta_protocol::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE)){return Err(err("source special reservation original creation log differs"))}
                let(_,budget)=ReceiptBudget::decode(&view.read(Family::State,&state_model::receipt_budget_key(generation,ROOT_DIRECTORY_SCOPE).map_err(ioerr)?).map_err(ioerr)?.ok_or_else(||err("source repair original root receipt budget absent"))?).map_err(ioerr)?;
                let marker=meta_protocol::root_genesis::RootGenesisCommitment::decode(&view.read(Family::HardState,meta_protocol::root_genesis::ROOT_GENESIS_KEY).map_err(ioerr)?.ok_or_else(||err("source repair original signer marker absent"))?).map_err(ioerr)?;
                let crypto=s.live_recovery.get().ok_or_else(||err("source repair exact current signature provider absent"))?;
                let mut renew=false;let mut emergency=false;let began=Instant::now();
                let start=reserve.created.index.checked_add(1).ok_or_else(||err("source special reservation index overflow"))?;
                let tail=meta.last.as_ref().ok_or_else(||err("source special reservation retained tail absent"))?.index();
                for index in start..=tail{
                    if began.elapsed()>=s.limits.recovery_timeout{return Err(err("source special control retained scan deadline"))}
                    let entry=s.read_entry(&view,index)?;
                    let control=match entry.payload{
                        EntryPayload::Normal(TypedCommand::RootRecoveryAnchor(c)) if c.route==reserve.route=>{let i=c.intent().map_err(ioerr)?;if matches!(i.action,RootRecoveryAnchorAction::Renew{..}){Some((K::Renew,i.operation_id.clone(),i.digest().map_err(ioerr)?))}else{None}},
                        EntryPayload::Normal(TypedCommand::RootEmergency(c))=>{let i=c.intent().map_err(ioerr)?;if i.route==reserve.route&&c.verify(&marker,crypto.crypto.as_ref()).is_ok(){Some((K::Emergency,i.operation_id.clone(),i.digest().map_err(ioerr)?))}else{None}},
                        _=>None,
                    };
                    let Some((kind,op,digest))=control else{continue};
                    if index>applied.index{return Err(err("original source repair control has unresolved retained outcome"))}
                    if let Some(raw)=view.read(Family::Auxiliary,&state_model::receipt_key(generation,ROOT_DIRECTORY_SCOPE,&op).map_err(ioerr)?).map_err(ioerr)?{
                        let receipt=state_model::decode_operation_receipt(&raw,budget.max_receipt_payload as usize,budget.max_roster_anchors as usize).map_err(ioerr)?;
                        // Exact known receipt proves that original effect,
                        // not authorization to submit another. A rejected
                        // physical control/conflicting op still consumed
                        // retained bytes; it cannot mint reserve credit.
                        let known=match (&receipt,kind){(OperationReceipt::RootRecoveryAnchor(r),K::Renew)=>r.intent_sha256==digest&&r.operation_id==op,
                            (OperationReceipt::RootEmergency(r),K::Emergency)=>r.intent_sha256==digest&&r.operation_id==op,_=>false};
                        let receipt_index=receipt.applied_revision().map_err(ioerr)?;if receipt_index>applied.index{return Err(err("source repair receipt beyond actual applied"))}
                        // Old exact replay was not a new source recovery
                        // phase. Its physical bytes remain charged, but
                        // never consume the dedicated post-create slot.
                        if known&&receipt_index<=reserve.created.index{continue}
                    }
                    match kind{K::Renew=>renew=true,K::Emergency=>emergency=true}
                }
                let remaining=u64::from(!renew)+u64::from(!emergency);
                reserve.remaining=reserve.remaining.checked_add(remaining).ok_or_else(||err("source repair reserved control count overflow"))?;
                if let Some(kind)=reserve.special{
                    if match kind{K::Renew=>renew,K::Emergency=>emergency}{return Err(err("original bounded source repair slot already consumed"))}
                    reserve.consumes_next=true;
                }
            }
            if matches!(&source,super::source_reservation::SourceReservation::Provision{..}|super::source_reservation::SourceReservation::SourceImport(super::source_reservation::SourceImportReserve{consumes_next:true,..})|super::source_reservation::SourceReservation::Pending{consumes_next:true,..}){
                // The progress/remaining reserve is based on actual applied
                // state, not a possibly acknowledged-but-unapplied retained
                // source page or scope creation. Resolve the original log
                // outcome before considering another reserved source step.
                use openraft::entry::EntryPayload;
                use meta_protocol::command_model::TypedCommand;
                let applied=view.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?
                    .map(|raw|meta_protocol::storage_model::PersistedLogId::decode(&raw).map_err(ioerr)).transpose()?
                    .ok_or_else(||err("actual source reservation lacks applied boundary"))?;
                if let Some(tail)=&meta.last{
                    let began=Instant::now();
                    let start=applied.index.checked_add(1).ok_or_else(||err("source applied boundary exhausted"))?;
                    for index in start..=tail.index(){
                        if began.elapsed()>s.limits.recovery_timeout{return Err(err("unresolved source log scan deadline"))}
                        let entry=s.read_entry(&view,index)?;
                        if matches!(&entry.payload,EntryPayload::Normal(TypedCommand::RootScope(_)|TypedCommand::SourceBootstrap(_)))||matches!(&entry.payload,EntryPayload::Normal(TypedCommand::SourceAuthority(c)) if matches!(&c.intent,meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(_))){
                            return Err(err("original source bootstrap proposal remains unresolved in actual retained log"))
                        }
                    }
                }
            }
            let coverage=super::coverage_reservation::selected(&view,Some(&command),s.codec.max_encoded_entry_bytes()?)?;
            if coverage.as_ref().is_some_and(|v|v.consumes){
                use openraft::entry::EntryPayload;
                use meta_protocol::command_model::TypedCommand;
                let applied=meta_protocol::storage_model::PersistedLogId::decode(&view.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("coverage original applied boundary absent"))?).map_err(ioerr)?;
                if let Some(tail)=&meta.last{
                    let start=applied.index.checked_add(1).ok_or_else(||err("coverage retained index overflow"))?;let began=Instant::now();
                    for index in start..=tail.index(){
                        if began.elapsed()>=s.limits.recovery_timeout{return Err(err("original unresolved coverage scan deadline"))}
                        let entry=s.read_entry(&view,index)?;
                        if let EntryPayload::Normal(TypedCommand::ArchiveControl(c))=&entry.payload{
                            if c.is_coverage_control(s.codec.max_encoded_entry_bytes()?).map_err(ioerr)?{return Err(err("original coverage proposal retained with unresolved outcome"))}
                        }
                    }
                }
            }

            let mut receipt=super::receipt_reservation::selected(&view,&command)?;
            if receipt.as_ref().is_some_and(|v|v.consumes){
                use openraft::entry::EntryPayload;
                use meta_protocol::command_model::TypedCommand;
                let applied=meta_protocol::storage_model::PersistedLogId::decode(&view.read(Family::HardState,meta_protocol::state_model::LAST_APPLIED_KEY).map_err(ioerr)?.ok_or_else(||err("receipt original applied boundary absent"))?).map_err(ioerr)?;
                if let Some(tail)=&meta.last{
                    let start=applied.index.checked_add(1).ok_or_else(||err("receipt retained index overflow"))?;let began=Instant::now();
                    for index in start..=tail.index(){
                        if began.elapsed()>=s.limits.recovery_timeout{return Err(err("original unresolved receipt scan deadline"))}
                        let entry=s.read_entry(&view,index)?;
                        if matches!(&entry.payload,EntryPayload::Normal(TypedCommand::ArchiveControl(_))){
                            return Err(err("original archive proposal retained with unresolved outcome"))
                        }
                    }
                }
            }
            let mut receipt_fence=None;
            if let Some(r)=receipt.as_mut(){if r.consumes{
                r.consumes=match &receipt_credit{Some(credit)=>super::receipt_reservation::current_credit(&view,&command,s.codec.entry_limits().max_command_bytes,credit)?,None=>false};
                if r.consumes{if let Some(credit)=receipt_credit.as_ref(){
                    receipt_fence=Some((credit.vote,credit.applied));
                    // The existing signed repair roster contains exactly
                    // two election blanks and two membership transitions.
                    // Derive their actual retained charge since the original
                    // active receipt creation, never a second durable ledger.
                    // Any additional churn is ordinary consumed slack.
                    if let Some(origin)=r.origin.as_ref(){
                        use openraft::entry::EntryPayload;
                        use meta_protocol::{command_model::TypedCommand,receipt_archive_model::control::ArchiveAction};
                        let first=meta.first.as_ref().map(|id|id.index());
                        let after=origin.created.index.checked_add(1).ok_or_else(||err("receipt original creation index overflow"))?;
                        if first.is_some_and(|i|i<=origin.created.index){
                            let entry=s.read_entry(&view,origin.created.index)?;
                            if crate::codec::log_from_library(&entry.log_id)!=origin.created||!matches!(&entry.payload,EntryPayload::Normal(TypedCommand::ArchiveControl(c)) if c.route==origin.route&&c.decode_for_policy(origin.limits).is_ok_and(|(_,a)|matches!(a,ArchiveAction::Begin{operation_id,target} if operation_id==origin.operation&&target==origin.target))){return Err(err("receipt original retained Begin identity differs"))}
                        }else if !meta.purged.as_ref().is_some_and(|id|origin.created.at_or_before(crate::codec::log_from_library(id))){
                            return Err(err("receipt original Begin missing without genuine purged boundary"))
                        }
                        if let (Some(first),Some(tail))=(first,meta.last.as_ref()){
                            let start=after.max(first);let began=Instant::now();let mut blanks=0u64;let mut memberships=0u64;
                            for index in start..=tail.index(){
                                if began.elapsed()>=s.limits.recovery_timeout{return Err(err("receipt original consensus overhead scan deadline"))}
                                let entry=s.read_entry(&view,index)?;
                                let designated=match entry.payload{
                                    EntryPayload::Blank if blanks<2=>{blanks+=1;true},
                                    EntryPayload::Membership(_) if memberships<2=>{memberships+=1;true},
                                    _=>false,
                                };
                                if designated{
                                    let raw=view.read(Family::RaftLog,&s.key(index)).map_err(ioerr)?.ok_or_else(||err("receipt retained consensus entry absent"))?;
                                    let charge=u64::try_from(raw.len().checked_add(8).ok_or_else(||err("receipt consensus log byte overflow"))?).map_err(ioerr)?;
                                    r.consensus_overhead.0=r.consensus_overhead.0.checked_add(1).ok_or_else(||err("receipt consensus count overflow"))?;
                                    r.consensus_overhead.1=r.consensus_overhead.1.checked_add(charge).ok_or_else(||err("receipt consensus charge overflow"))?;
                                }
                            }
                        }
                    }
                }}
            }}
            Ok(Some(super::source_reservation::RootProposalCapacity{used,source,repair,coverage,receipt,receipt_fence}))
        }).await
    }
    #[cfg(test)]
    pub(crate) async fn observed_retention_capacity(&self)->io::Result<Option<(u64,u64,u64,u64)>>{
        self.root_capacity_for_proposal(false).await
    }
    #[cfg(test)]
    async fn root_capacity_for_proposal(&self,provision:bool)->io::Result<Option<(u64,u64,u64,u64)>>{
        self.0.run(move|s,_|{let view=s.db.read_view().map_err(ioerr)?;let meta=s.meta(&view)?;s.root_capacity_cut(&view,&meta,provision)}).await
    }
    pub(crate) async fn verify_startup_state(&self,state:&crate::state_machine::StartupStateReader)
        ->io::Result<super::StartupRelation>{
        let applied=state.applied_for(self.0.0.db.clone()).await?;
        self.0.run(move|s,_|{
            let view=s.db.read_view().map_err(ioerr)?;
            let m=s.meta(&view)?;
            let committed=s.read_id(&view,Marker::Committed)?;
            let vote=s.vote_at(&view)?;
            let exact=|i|s.read_entry(&view,i).map(|e|e.log_id());
            let result=super::startup::validate(m.first,m.last,m.purged,committed,applied,exact).and_then(|relation|{
                let boundary=[m.first,m.last,m.purged,committed,applied].into_iter().flatten().max_by_key(|id|id.leader_id);
                // Only the original signed, not-yet-committed membership
                // entry can predate persistence of an election vote.
                let mut signed_initial=false;
                if let Some(id)=boundary.filter(|id|id.leader_id.term==0&&id.index==0){
                    if m.first==Some(id)&&m.last==Some(id)&&m.purged.is_none()&&committed.is_none()&&applied.is_none(){
                        use meta_protocol::{root_genesis::{ROOT_GENESIS_KEY,RootGenesisCommitment},group_provision_model::{GROUP_BOOTSTRAP_KEY,GroupBootstrapMarker}};
                        if let openraft::entry::EntryPayload::Membership(membership)=s.read_entry(&view,0)?.payload{
                            let stored=crate::codec::stored_from_library(&openraft::StoredMembership::new(Some(id),membership));
                            let limits=s.codec.membership_limits();
                            let root=view.read(Family::HardState,ROOT_GENESIS_KEY).map_err(ioerr)?;
                            let target=view.read(Family::HardState,GROUP_BOOTSTRAP_KEY).map_err(ioerr)?;
                            signed_initial=match(root,target){
                                (Some(raw),None)=>{let marker=RootGenesisCommitment::decode(&raw).map_err(ioerr)?;marker.committed_at.is_none()&&marker.require_initial_membership(&stored,limits).is_ok()},
                                (None,Some(raw))=>{let marker=GroupBootstrapMarker::decode(&raw).map_err(ioerr)?;marker.committed_at.is_none()&&marker.require_initial_membership(&stored,limits).is_ok()},
                                _=>false,
                            };
                        }
                    }
                }
                super::startup::validate_vote(vote,boundary,signed_initial)?;
                Ok(relation)
            });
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
            let next = s.codec.decode_vote(&raw)?;
            s.live_vote(&next)?;
            if let Some(previous) = s.vote()? {
                match RaftVote::partial_cmp(&next, &previous) {
                    Some(std::cmp::Ordering::Equal) => return Ok(()),
                    Some(std::cmp::Ordering::Greater) => (),
                    _ => return Err(err("Raft vote would regress or conflict with durable vote")),
                }
            }
            let mut b=s.batch();b.put(Family::HardState,k,&raw).map_err(ioerr)?;
            s.fencing_commit(epoch,b)
        }).await
    }
    async fn save_committed(&mut self,id:Option<LogIdOf<C>>)->io::Result<()> {
        self.run_write(move |s, _| {
            if let Some(next) = &id {
                s.live_id(next)?;
            }
            let view = s.db.read_view().map_err(ioerr)?;
            let previous = s.read_id(&view, Marker::Committed)?;
            if previous == id {
                return Ok(());
            }
            let next = id.as_ref().ok_or_else(|| err("cannot clear durable committed LogId"))?;
            if previous.as_ref().is_some_and(|old| next.index() <= old.index() || next <= old) {
                return Err(err("commit would regress or conflict with durable committed LogId"));
            }
            s.require_commit_target(&view, next)?;
            drop(view);
            let mut batch = s.batch();
            s.set_id(&mut batch, Marker::Committed, Some(next))?;
            s.commit(batch)
        }).await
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
                let root=s.retention_hold(&v)?;
                let mut root_bytes=if let Some(hold)=&root{s.hold_usage(&v,&m,hold)?.1}else{0};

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
                    if let Some(hold)=&root{
                        let first=m.first.as_ref().map_or(i,|f|f.index());
                        let count=i.checked_sub(first).and_then(|n|n.checked_add(1)).ok_or_else(||err("root retained count overflow"))?;
                        if matches!(&hold.identity,RetentionHoldIdentity::Genesis(_)|RetentionHoldIdentity::Target(..))&&first!=0{return s.corrupt("unreleased root initial log must begin at index zero")}
                        let charge=u64::try_from(bytes.len().checked_add(8).ok_or_else(||err("root retained row byte overflow"))?).map_err(ioerr)?;
                        root_bytes=root_bytes.checked_add(charge).ok_or_else(||err("root retained bytes overflow"))?;
                        s.root_capacity(hold.max_entries,hold.max_bytes,count,root_bytes)?;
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
            // The state machine can lag save_committed. Until it catches
            // up these entries are the only source of committed replay.
            if s.read_id(&v, Marker::Committed)?.is_some_and(|id| id.index() >= start) {
                return Err(err("truncate would remove committed Raft entries"));
            }
            let root=s.retention_hold(&v)?;
            let remaining_root_bytes=if let Some(hold)=&root{
                if matches!(&hold.identity,RetentionHoldIdentity::Recovery(created) if created.index>=start){return Err(err("truncate would remove committed pending scope creation"))}
                if hold.protected_applied.is_some_and(|id|id.index>=start){return Err(err("truncate would remove exact committed group applied prefix"))}
                let (_,bytes)=s.hold_usage(&v,&m,hold)?;
                let removed=s.retained_range_bytes(&v,start,tail.index())?;
                Some(bytes.checked_sub(removed).ok_or_else(||err("root retained byte accounting underflow"))?)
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
            for _ in 0..3{
            let v=s.db.read_view().map_err(ioerr)?;let mut m=s.meta(&v)?;
            if let Some(p)=&m.purged {if id.index()<p.index(){return Err(err("purge moves backwards"));}if id.index()==p.index(){return if id==*p {Ok(())}else{Err(err("purge boundary log id mismatch"))};}if id<=*p{return Err(err("purge moves backwards in advanced LogId order"));}}
            let floor=crate::recovery_floor_guard::selected(&v,s.live_recovery.get().map(|c|&c.placement),s.codec.membership_limits())?;
            let floor=match floor{
                crate::recovery_floor_guard::Gate::Diagnostic=>None,
                crate::recovery_floor_guard::Gate::Held|crate::recovery_floor_guard::Gate::Historical(_)=>return Err(err("actual group recovery floor is not currently qualified")),
                crate::recovery_floor_guard::Gate::Proven(cut)=>{
                    let target=meta_protocol::storage_model::PersistedLogId::decode(&s.codec.encode_id(&id)?).map_err(ioerr)?;
                    if !cut.permits_purge(target)?{return Err(err("purge exceeds exact durable recovery floor"))}
                    Some(cut)
                }
            };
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
            if let Some(cut)=floor{
                cut.compare(&mut b)?;
                if s.floor_purge_commit(epoch,b,&cut)?{
                    *s.retained_hold.lock().map_err(|_|err("physical retention accounting poisoned"))?=None;
                    return Ok(())
                }
                // Normal concurrent selected floor/selector/membership change:
                // replan exact preimages under this same ordered log gate.
                continue
            }else{return s.fencing_commit(epoch,b)}
            }
            Err(err("current recovery floor changed during bounded purge revalidation"))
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
