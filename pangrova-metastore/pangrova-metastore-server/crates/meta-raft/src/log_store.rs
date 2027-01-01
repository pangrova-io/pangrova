//! OpenRaft log records, votes, commit and purge markers for one physical group.
//! The writer is unique. Readers share its ordered view without mutation rights.
mod admission;
mod bounds;
mod codec;
mod order;
mod reader;
mod reconcile;
mod retention;
mod startup;
mod writer;

pub use codec::CanonicalLogCodec;
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, LogRecordLayout, ReadView, ScanStart,
};
use openraft::{
    entry::RaftEntry,
    type_config::alias::{LogIdOf, VoteOf},
    RaftTypeConfig,
};
use order::follows;
pub(crate) use retention::repair_control_entries;
pub use startup::StartupRelation;
use std::{
    fmt::Debug,
    io,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Marker {
    Vote,
    Committed,
    Purged,
    First,
    Last,
}
/// Canonical codecs are supplied by the single typed Meta model. No alternate encoding here.
pub trait LogCodec<C: RaftTypeConfig>: Send + Sync + 'static {
    fn marker_key(&self, marker: Marker) -> &[u8];
    fn id_term(&self, id: &LogIdOf<C>) -> u64;
    fn membership_limits(&self) -> meta_protocol::storage::MembershipLimits;
    fn vote_term(&self, vote: &VoteOf<C>) -> u64;
    fn log_key(&self, index: u64) -> [u8; 8];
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

#[derive(Clone, Copy)]
pub struct LogStoreLimits {
    pub batch: BatchLimits,
    pub max_entries: usize,
    pub max_bytes: usize,
    pub page_entries: usize,
    pub page_bytes: usize,
    pub recovery_timeout: Duration,
}
struct Inner<C: RaftTypeConfig, K> {
    db: GroupDb,
    codec: K,
    limits: LogStoreLimits,
    permits: Arc<Semaphore>,
    // One ordered local storage submission gate. The sequence invalidates buffered
    // replication pages after destructive changes; it is not a persisted Raft epoch.
    live: OnceLock<crate::live_horizon::LiveHorizon>,
    live_recovery: OnceLock<crate::recovery_floor::GroupRecoveryRuntime>,
    gate: Mutex<u64>,
    delivery_epoch: AtomicU64,
    retained_root_bytes: AtomicU64,
    retained_hold: Mutex<Option<RetentionHoldIdentity>>,
    writer: Arc<tokio::sync::Mutex<()>>,
    _type: PhantomData<C>,
}
pub struct RaftLogStore<C: RaftTypeConfig, K>(Arc<Inner<C, K>>);
/// Reader handles have no mutation trait or public access to the write owner.
pub struct LogStoreReader<C: RaftTypeConfig, K>(RaftLogStore<C, K>);
impl<C: RaftTypeConfig, K> Clone for LogStoreReader<C, K> {
    fn clone(&self) -> Self {
        Self(RaftLogStore(self.0 .0.clone()))
    }
}
fn err(message: &str) -> io::Error {
    io::Error::other(message.to_owned())
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
enum RetentionHoldIdentity {
    Genesis([u8; 32]),
    Target(meta_protocol::storage::PersistedLogId, [u8; 32]),
    Recovery(meta_protocol::storage::PersistedLogId),
    Released(meta_protocol::storage::PersistedLogId),
}
struct RetentionHold {
    max_entries: u64,
    max_bytes: u64,
    identity: RetentionHoldIdentity,
    protected_applied: Option<meta_protocol::storage::PersistedLogId>,
}
struct Meta<C: RaftTypeConfig> {
    first: Option<LogIdOf<C>>,
    last: Option<LogIdOf<C>>,
    purged: Option<LogIdOf<C>>,
}
impl<C: RaftTypeConfig, K: LogCodec<C>> Inner<C, K> {
    fn live_id(&self, id: &LogIdOf<C>) -> io::Result<()> {
        if let Some(horizon) = self.live.get() {
            horizon.check(id.index(), self.codec.id_term(id))?;
        }
        Ok(())
    }
    fn live_vote(&self, vote: &VoteOf<C>) -> io::Result<()> {
        if let Some(horizon) = self.live.get() {
            horizon.check(0, self.codec.vote_term(vote))?;
        }
        Ok(())
    }
    fn key(&self, i: u64) -> [u8; 8] {
        self.codec.log_key(i)
    }
    fn end_key(&self, i: u64) -> Vec<u8> {
        i.checked_add(1)
            .map(|n| self.key(n).to_vec())
            .unwrap_or_else(|| self.codec.log_end())
    }
    fn corrupt<T>(&self, detail: &str) -> io::Result<T> {
        self.db.quarantine();
        Err(err(detail))
    }
    fn read_id(&self, v: &ReadView<'_>, m: Marker) -> io::Result<Option<LogIdOf<C>>> {
        let raw = v
            .read(Family::HardState, self.codec.marker_key(m))
            .map_err(ioerr)?;
        raw.map(|b| {
            self.codec
                .decode_id(&b)
                .or_else(|_| self.corrupt("invalid durable log-id marker"))
        })
        .transpose()
    }
    fn decode_entry(&self, b: &[u8], i: u64) -> io::Result<C::Entry> {
        let e = self
            .codec
            .decode_entry(i, b)
            .or_else(|_| self.corrupt("invalid durable log entry"))?;
        if e.log_id_parts().1 != i {
            return self.corrupt("log entry index differs from key");
        }
        Ok(e)
    }
    fn read_entry(&self, v: &ReadView<'_>, i: u64) -> io::Result<C::Entry> {
        let Some(b) = v.read(Family::RaftLog, &self.key(i)).map_err(ioerr)? else {
            return self.corrupt("missing anchored log entry");
        };
        self.decode_entry(&b, i)
    }
    fn meta(&self, v: &ReadView<'_>) -> io::Result<Meta<C>> {
        let m = Meta {
            first: self.read_id(v, Marker::First)?,
            last: self.read_id(v, Marker::Last)?,
            purged: self.read_id(v, Marker::Purged)?,
        };
        match (&m.first, &m.last) {
            (None, None) => {
                let mut c = v.log_cursor(ScanStart::Beginning, None).map_err(ioerr)?;
                if !c
                    .next_page(1, self.limits.max_bytes)
                    .map_err(ioerr)?
                    .records
                    .is_empty()
                {
                    return self.corrupt("unanchored durable log");
                }
            }
            (Some(f), Some(l)) if f.index() <= l.index() && f <= l => {
                if let Some(p) = &m.purged {
                    if !follows(p, f) {
                        return self
                            .corrupt("purged boundary is not contiguous in advanced LogId order");
                    }
                }
                if self.read_entry(v, f.index())?.log_id() != *f
                    || self.read_entry(v, l.index())?.log_id() != *l
                {
                    return self.corrupt("log anchor does not identify exact entry");
                }
                let mut c = v
                    .log_cursor(ScanStart::Beginning, Some(&self.key(f.index())))
                    .map_err(ioerr)?;
                if !c
                    .next_page(1, self.limits.max_bytes)
                    .map_err(ioerr)?
                    .records
                    .is_empty()
                {
                    return self.corrupt("unanchored log prefix");
                }
                let mut c = v
                    .log_cursor(ScanStart::Exclusive(&self.key(l.index())), None)
                    .map_err(ioerr)?;
                if !c
                    .next_page(1, self.limits.max_bytes)
                    .map_err(ioerr)?
                    .records
                    .is_empty()
                {
                    return self.corrupt("unanchored log suffix");
                }
            }
            _ => return self.corrupt("invalid durable first/last anchors"),
        }
        Ok(m)
    }
    fn unreleased_root(
        &self,
        v: &ReadView<'_>,
    ) -> io::Result<Option<meta_protocol::root::genesis::RootGenesisCommitment>> {
        let Some(raw) = v
            .read(
                Family::HardState,
                meta_protocol::root::genesis::ROOT_GENESIS_KEY,
            )
            .map_err(ioerr)?
        else {
            return Ok(None);
        };
        let marker =
            meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(|_| {
                self.db.quarantine();
                err("invalid durable root retention commitment")
            })?;
        Ok(marker.retention_released.is_none().then_some(marker))
    }
    fn retention_hold(&self, v: &ReadView<'_>) -> io::Result<Option<RetentionHold>> {
        use meta_protocol::group::provision::{GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY};
        let root = v
            .read(
                Family::HardState,
                meta_protocol::root::genesis::ROOT_GENESIS_KEY,
            )
            .map_err(ioerr)?
            .map(|raw| {
                meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)
            })
            .transpose()?;
        let target = v
            .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
            .map_err(ioerr)?
            .map(|raw| GroupBootstrapMarker::decode(&raw).map_err(ioerr))
            .transpose()?;
        if root.is_some() && target.is_some() {
            return self.corrupt("root and target bootstrap markers coexist");
        }
        if let Some(marker) = root {
            let max_entries = marker.unreleased_max_log_entries;
            let max_bytes = marker.unreleased_max_log_bytes;
            if marker.retention_released.is_none() {
                return Ok(Some(RetentionHold {
                    max_entries,
                    max_bytes,
                    identity: RetentionHoldIdentity::Genesis(marker.signed_manifest_sha256),
                    protected_applied: None,
                }));
            }
            let cut = match crate::recovery_floor::selected(
                v,
                self.live_recovery.get().map(|c| &c.placement),
                self.codec.membership_limits(),
            )? {
                crate::recovery_floor::Gate::Proven(cut)
                | crate::recovery_floor::Gate::Historical(cut) => cut,
                _ => return Err(err("released root recovery floor unavailable")),
            };
            let identity = cut.pending.as_ref().map_or(
                RetentionHoldIdentity::Released(cut.floor.recorded_at),
                |p| RetentionHoldIdentity::Recovery(p.created()),
            );
            let applied = v
                .read(Family::HardState, meta_protocol::state::LAST_APPLIED_KEY)
                .map_err(ioerr)?
                .map(|raw| meta_protocol::storage::PersistedLogId::decode(&raw).map_err(ioerr))
                .transpose()?;
            return Ok(Some(RetentionHold {
                max_entries,
                max_bytes,
                identity,
                protected_applied: applied,
            }));
        }
        let Some(marker) = target else {
            return Ok(None);
        };
        let max_entries = marker.unreleased_max_log_entries;
        let max_bytes = marker.unreleased_max_log_bytes;
        let applied = v
            .read(Family::HardState, meta_protocol::state::LAST_APPLIED_KEY)
            .map_err(ioerr)?
            .map(|raw| meta_protocol::storage::PersistedLogId::decode(&raw).map_err(ioerr))
            .transpose()?;
        if marker
            .committed_at
            .is_some_and(|commit| applied.is_none_or(|at| !commit.at_or_before(at)))
        {
            return self.corrupt("target bootstrap marker ahead of durable applied");
        }
        match crate::recovery_floor::selected(
            v,
            self.live_recovery.get().map(|c| &c.placement),
            self.codec.membership_limits(),
        )? {
            crate::recovery_floor::Gate::Held => Ok(Some(RetentionHold {
                max_entries,
                max_bytes,
                identity: RetentionHoldIdentity::Target(
                    marker.root_created,
                    marker.manifest_sha256,
                ),
                protected_applied: applied,
            })),
            crate::recovery_floor::Gate::Proven(cut)
            | crate::recovery_floor::Gate::Historical(cut) => {
                let identity = cut.pending.as_ref().map_or(
                    RetentionHoldIdentity::Released(cut.floor.recorded_at),
                    |p| RetentionHoldIdentity::Recovery(p.created()),
                );
                Ok(Some(RetentionHold {
                    max_entries,
                    max_bytes,
                    identity,
                    protected_applied: applied,
                }))
            }
            crate::recovery_floor::Gate::Diagnostic => {
                self.corrupt("explicit target marker cannot use diagnostic retention")
            }
        }
    }
    fn retained_count(&self, m: &Meta<C>) -> io::Result<u64> {
        match (&m.first, &m.last) {
            (Some(f), Some(l)) => l
                .index()
                .checked_sub(f.index())
                .and_then(|n| n.checked_add(1))
                .ok_or_else(|| err("retained physical log count overflow")),
            (None, None) => Ok(0),
            _ => self.corrupt("invalid retained log range"),
        }
    }
    fn hold_count(&self, v: &ReadView<'_>, m: &Meta<C>, hold: &RetentionHold) -> io::Result<u64> {
        match &hold.identity {
            RetentionHoldIdentity::Genesis(_) => self.root_count(m),
            RetentionHoldIdentity::Target(..) => {
                if m.purged.is_some() || m.first.as_ref().is_some_and(|id| id.index() != 0) {
                    return self.corrupt("held target bootstrap lost original log prefix");
                }
                let count = self.root_count(m)?;
                if let Some(applied) = hold.protected_applied {
                    let actual = self.read_entry(v, applied.index)?.log_id();
                    let exact = meta_protocol::storage::PersistedLogId::decode(
                        &self.codec.encode_id(&actual)?,
                    )
                    .map_err(ioerr)?;
                    if exact != applied {
                        return self.corrupt(
                            "target held log does not contain exact durable applied boundary",
                        );
                    }
                }
                Ok(count)
            }
            RetentionHoldIdentity::Released(_) => self.retained_count(m),
            RetentionHoldIdentity::Recovery(created) => {
                let (Some(first), Some(last)) = (&m.first, &m.last) else {
                    return self.corrupt("pending scope original creation log absent");
                };
                if created.index < first.index() || created.index > last.index() {
                    return self.corrupt("pending scope original creation log no longer retained");
                }
                let actual = meta_protocol::storage::PersistedLogId::decode(
                    &self
                        .codec
                        .encode_id(&self.read_entry(v, created.index)?.log_id())?,
                )
                .map_err(ioerr)?;
                if actual != *created {
                    return self.corrupt("pending scope retained full creation LogId differs");
                }
                self.retained_count(m)
            }
        }
    }
    fn hold_usage(
        &self,
        v: &ReadView<'_>,
        m: &Meta<C>,
        hold: &RetentionHold,
    ) -> io::Result<(u64, u64)> {
        let count = self.hold_count(v, m, hold)?;
        let mut cached = self
            .retained_hold
            .lock()
            .map_err(|_| err("physical retention accounting poisoned"))?;
        let bytes = if cached.as_ref() == Some(&hold.identity) {
            self.retained_root_bytes.load(Ordering::Acquire)
        } else {
            let bytes = match (&m.first, &m.last) {
                (Some(f), Some(l)) => self.retained_range_bytes(v, f.index(), l.index())?,
                (None, None) => 0,
                _ => return self.corrupt("invalid retained log range"),
            };
            self.retained_root_bytes.store(bytes, Ordering::Release);
            *cached = Some(hold.identity.clone());
            bytes
        };
        // A previously durable released suffix may exceed the new continuous
        // signed-cap admission. Preserve and permit exact duplicate/truncate
        // recovery; every new append must still pass the original hard cap.
        if matches!(
            &hold.identity,
            RetentionHoldIdentity::Genesis(_) | RetentionHoldIdentity::Target(..)
        ) {
            self.root_capacity(hold.max_entries, hold.max_bytes, count, bytes)?;
        }
        Ok((count, bytes))
    }
    fn root_count(&self, m: &Meta<C>) -> io::Result<u64> {
        if m.purged.is_some() || m.first.as_ref().is_some_and(|f| f.index() != 0) {
            return self.corrupt("unreleased root lost original log prefix");
        }
        m.last.as_ref().map_or(Ok(0), |l| {
            l.index()
                .checked_add(1)
                .ok_or_else(|| err("root retained count overflow"))
        })
    }
    fn root_capacity(
        &self,
        max_entries: u64,
        max_bytes: u64,
        count: u64,
        bytes: u64,
    ) -> io::Result<()> {
        retention::require_hard(count, bytes, max_entries, max_bytes)
    }
    fn root_capacity_cut(
        &self,
        view: &ReadView<'_>,
        meta: &Meta<C>,
        provision: bool,
    ) -> io::Result<Option<(u64, u64, u64, u64)>> {
        if let Some(hold) = self.retention_hold(view)? {
            let (count, bytes) = self.hold_usage(view, meta, &hold)?;
            return Ok(Some((count, bytes, hold.max_entries, hold.max_bytes)));
        }
        if !provision {
            return Ok(None);
        }
        let raw = view
            .read(
                Family::HardState,
                meta_protocol::root::genesis::ROOT_GENESIS_KEY,
            )
            .map_err(ioerr)?
            .ok_or_else(|| err("scope provision requires exact original root signed cap"))?;
        let marker =
            meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
        if marker.retention_released.is_none() {
            return Err(err("scope provision before original release"));
        }
        let count = self.retained_count(meta)?;
        let bytes = match (&meta.first, &meta.last) {
            (Some(f), Some(l)) => self.retained_range_bytes(view, f.index(), l.index())?,
            (None, None) => 0,
            _ => return self.corrupt("invalid retained log range"),
        };
        self.root_capacity(
            marker.unreleased_max_log_entries,
            marker.unreleased_max_log_bytes,
            count,
            bytes,
        )?;
        Ok(Some((
            count,
            bytes,
            marker.unreleased_max_log_entries,
            marker.unreleased_max_log_bytes,
        )))
    }

    fn retained_range_bytes(&self, v: &ReadView<'_>, start: u64, tail: u64) -> io::Result<u64> {
        let started = Instant::now();
        let end = self.end_key(tail);
        let key = self.key(start);
        let mut cursor = v
            .log_cursor(ScanStart::Inclusive(&key), Some(&end))
            .map_err(ioerr)?;
        let mut next = Some(start);
        let mut bytes = 0u64;
        loop {
            if started.elapsed() >= self.limits.recovery_timeout {
                return Err(err("root truncate exact byte scan deadline"));
            }
            let page = cursor
                .next_page(self.limits.page_entries, self.limits.page_bytes)
                .map_err(ioerr)?;
            for row in page.records {
                let Some(index) = next else {
                    return self.corrupt("root truncate range overflow");
                };
                if index > tail || row.key != self.key(index) {
                    return self.corrupt("root truncate range missing or malformed");
                }
                self.decode_entry(&row.value, index)?;
                let charge = u64::try_from(
                    row.key
                        .len()
                        .checked_add(row.value.len())
                        .ok_or_else(|| err("root retained row byte overflow"))?,
                )
                .map_err(ioerr)?;
                bytes = bytes
                    .checked_add(charge)
                    .ok_or_else(|| err("root retained byte overflow"))?;
                next = index.checked_add(1);
            }
            if !page.has_more {
                if next != tail.checked_add(1) {
                    return self.corrupt("root truncate range incomplete");
                }
                return Ok(bytes);
            }
        }
    }
    fn verify_recovery(&self) -> io::Result<()> {
        let started = Instant::now();
        let v = self.db.read_view().map_err(ioerr)?;
        let m = self.meta(&v)?;
        let root = self.retention_hold(&v)?;
        let mut root_bytes = 0u64;
        if let Some(id) = &m.purged {
            let target = meta_protocol::storage::PersistedLogId::decode(&self.codec.encode_id(id)?)
                .map_err(ioerr)?;
            match crate::recovery_floor::selected(&v, None, self.codec.membership_limits())? {
                crate::recovery_floor::Gate::Proven(cut)
                | crate::recovery_floor::Gate::Historical(cut) => {
                    if !target.at_or_before(cut.floor.floor()) {
                        return self.corrupt(
                            "durable purged prefix exceeds original historical recovery floor",
                        );
                    }
                }
                crate::recovery_floor::Gate::Diagnostic => (), // low-level unactivated official fixtures only
                crate::recovery_floor::Gate::Held => {
                    return self.corrupt("unreleased group lost retained recovery prefix")
                }
            }
        }

        if let (Some(f), Some(l)) = (&m.first, &m.last) {
            let mut next = Some(f.index());
            let mut previous = m.purged.clone();
            let mut c = v.log_cursor(ScanStart::Beginning, None).map_err(ioerr)?;
            loop {
                if started.elapsed() >= self.limits.recovery_timeout {
                    return self.corrupt("durable log recovery scan timed out");
                }
                let page = c
                    .next_page(self.limits.page_entries, self.limits.page_bytes)
                    .map_err(ioerr)?;
                for row in page.records {
                    let Some(i) = next else {
                        return self.corrupt("extra durable entry beyond maximum index");
                    };
                    if i > l.index() || row.key != self.key(i) {
                        return self.corrupt("hole or malformed key during recovery");
                    }
                    if root.is_some() {
                        let charge = u64::try_from(
                            row.key
                                .len()
                                .checked_add(row.value.len())
                                .ok_or_else(|| err("root retained row byte overflow"))?,
                        )
                        .map_err(ioerr)?;
                        root_bytes = root_bytes
                            .checked_add(charge)
                            .ok_or_else(|| err("root retained byte overflow"))?;
                    }
                    let id = self.decode_entry(&row.value, i)?.log_id();
                    if previous.as_ref().is_some_and(|old| !follows(old, &id)) {
                        return self.corrupt("descending advanced LogId during recovery");
                    }
                    previous = Some(id);
                    next = i.checked_add(1);
                }
                if !page.has_more {
                    if next != l.index().checked_add(1) {
                        return self.corrupt("durable log recovery missing range");
                    }
                    break;
                }
            }
        }
        if let Some(committed) = self.read_id(&v, Marker::Committed)? {
            if m.purged
                .as_ref()
                .is_some_and(|p| p.index() == committed.index() && *p != committed)
            {
                return self.corrupt("committed marker disagrees with exact purged LogId");
            }
            if let (Some(f), Some(l)) = (&m.first, &m.last) {
                if committed.index() >= f.index()
                    && committed.index() <= l.index()
                    && self.read_entry(&v, committed.index())?.log_id() != committed
                {
                    return self.corrupt("committed marker disagrees with exact retained LogId");
                }
            }
            // A snapshot may legitimately put committed outside the retained
            // interval. Cross-check against the actual state-machine checkpoint
            // and wait_for_recovery in the lifecycle owner, not this log adapter.
        }
        if let Some(hold) = root {
            let count = self.hold_count(&v, &m, &hold)?;
            if matches!(
                &hold.identity,
                RetentionHoldIdentity::Genesis(_) | RetentionHoldIdentity::Target(..)
            ) {
                self.root_capacity(hold.max_entries, hold.max_bytes, count, root_bytes)?;
            }
            self.retained_root_bytes
                .store(root_bytes, Ordering::Release);
            *self
                .retained_hold
                .lock()
                .map_err(|_| err("physical retention accounting poisoned"))? = Some(hold.identity);
        }
        self.vote()?;
        if started.elapsed() >= self.limits.recovery_timeout {
            return self.corrupt("durable log recovery scan timed out");
        }
        Ok(())
    }
    fn set_id(&self, b: &mut AtomicBatch, m: Marker, id: Option<&LogIdOf<C>>) -> io::Result<()> {
        let k = self.codec.marker_key(m);
        match id {
            Some(x) => {
                let bytes = self.codec.encode_id(x)?;
                if bytes.len() > self.codec.max_encoded_id_bytes()? {
                    return Err(err("canonical LogId exceeded declared bound"));
                }
                b.put(Family::HardState, k, &bytes)
            }
            None => b.delete(Family::HardState, k),
        }
        .map_err(ioerr)
    }
    fn commit(&self, b: AtomicBatch) -> io::Result<()> {
        match self.db.commit(b).map_err(ioerr)? {
            CommitOutcome::Applied => Ok(()),
            CommitOutcome::CompareFailed => {
                self.corrupt("unexpected concurrent durable control update")
            }
        }
    }
    fn batch(&self) -> AtomicBatch {
        AtomicBatch::new(self.limits.batch)
    }
    fn fencing_commit(&self, epoch: &mut u64, b: AtomicBatch) -> io::Result<()> {
        let busy = epoch
            .checked_add(1)
            .ok_or_else(|| err("stream generation exhausted"))?;
        let next = busy
            .checked_add(1)
            .ok_or_else(|| err("stream generation exhausted"))?;
        self.delivery_epoch.store(busy, Ordering::Release);
        let result = self.commit(b);
        *epoch = next;
        self.delivery_epoch.store(next, Ordering::Release);
        result
    }
    fn floor_purge_commit(
        &self,
        epoch: &mut u64,
        b: AtomicBatch,
        cut: &crate::recovery_floor::FloorCut,
    ) -> io::Result<bool> {
        let context = self
            .live_recovery
            .get()
            .ok_or_else(|| err("physical recovery clock is not armed"))?;
        let busy = epoch
            .checked_add(1)
            .ok_or_else(|| err("stream generation exhausted"))?;
        let next = busy
            .checked_add(1)
            .ok_or_else(|| err("stream generation exhausted"))?;
        self.delivery_epoch.store(busy, Ordering::Release);
        let result = self.db.commit_checked(b, || {
            let now = context
                .clock
                .now()
                .map_err(|_| meta_storage::GroupError::CommitAdmissionRejected)?;
            cut.require_purge_time(now)
                .map_err(|_| meta_storage::GroupError::CommitAdmissionRejected)
        });
        *epoch = next;
        self.delivery_epoch.store(next, Ordering::Release);
        match result.map_err(ioerr)? {
            CommitOutcome::Applied => Ok(true),
            CommitOutcome::CompareFailed => Ok(false),
        }
    }
    fn vote_at(&self, view: &ReadView<'_>) -> io::Result<Option<VoteOf<C>>> {
        view.read(Family::HardState, self.codec.marker_key(Marker::Vote))
            .map_err(ioerr)?
            .map(|b| {
                self.codec
                    .decode_vote(&b)
                    .or_else(|_| self.corrupt("invalid durable vote"))
            })
            .transpose()
    }
    fn vote(&self) -> io::Result<Option<VoteOf<C>>> {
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
            && self
                .read_id(view, Marker::First)?
                .is_some_and(|first| id.index() >= first.index())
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
        if tail
            .or(purged)
            .is_none_or(|last| id.index() > last.index() && id > &last)
        {
            let applied = view
                .read(Family::HardState, meta_protocol::state::LAST_APPLIED_KEY)
                .map_err(ioerr)?;
            if applied.as_deref() == Some(self.codec.encode_id(id)?.as_slice()) {
                return Ok(());
            }
        }
        Err(err("commit has no exact retained, purged or applied LogId"))
    }
    fn page(&self, requested: (u64, u64), limited: bool) -> io::Result<Vec<C::Entry>> {
        let v = self.db.read_view().map_err(ioerr)?;
        let m = self.meta(&v)?;
        let (Some(f), Some(l)) = (m.first, m.last) else {
            return Ok(vec![]);
        };
        let start = requested.0.max(f.index());
        let end = requested.1.min(l.index());
        if start > end {
            return Ok(vec![]);
        }
        let stop = self.end_key(end);
        let mut c = v
            .log_cursor(ScanStart::Inclusive(&self.key(start)), Some(&stop))
            .map_err(ioerr)?;
        let mut out: Vec<C::Entry> = Vec::new();
        let mut used = 0usize;
        let mut next = Some(start);
        loop {
            let p = c
                .next_page(self.limits.page_entries, self.limits.page_bytes)
                .map_err(ioerr)?;
            for row in p.records {
                let i = next.ok_or_else(|| err("log index overflow"))?;
                if row.key != self.key(i) || i > end {
                    return self.corrupt("noncontiguous durable log");
                }
                let bytes = row
                    .key
                    .len()
                    .checked_add(row.value.len())
                    .ok_or_else(|| err("log byte count overflow"))?;
                if out.len() == self.limits.max_entries
                    || used
                        .checked_add(bytes)
                        .is_none_or(|n| n > self.limits.max_bytes)
                {
                    return if limited && !out.is_empty() {
                        Ok(out)
                    } else {
                        Err(err("requested log result exceeds configured bound"))
                    };
                }
                used += bytes;
                let e = self.decode_entry(&row.value, i)?;
                if out
                    .last()
                    .is_some_and(|prior| !follows(&prior.log_id(), &e.log_id()))
                {
                    return self.corrupt("descending advanced LogId in retained page");
                }
                out.push(e);
                next = i.checked_add(1);
            }
            if !p.has_more {
                if next != end.checked_add(1) {
                    return self.corrupt("anchored log range incomplete");
                }
                return Ok(out);
            }
            if limited && !out.is_empty() {
                return Ok(out);
            }
        }
    }
}
impl<C: RaftTypeConfig, K: LogCodec<C>> RaftLogStore<C, K> {
    /// One adapter per durable group, all clones share ordered submissions. A host-wide
    /// semaphore must be passed by the supervisor, not allocated per request/group.
    pub async fn open(
        db: GroupDb,
        codec: K,
        limits: LogStoreLimits,
        permits: Arc<Semaphore>,
    ) -> io::Result<Self> {
        if limits.max_entries == 0
            || limits.max_bytes == 0
            || limits.page_entries == 0
            || limits.page_bytes == 0
            || limits.page_entries > limits.max_entries
            || limits.page_bytes > limits.max_bytes
            || limits.recovery_timeout.is_zero()
        {
            return Err(err("invalid storage adapter limits"));
        }
        let markers = [
            Marker::Vote,
            Marker::Committed,
            Marker::Purged,
            Marker::First,
            Marker::Last,
        ];
        for (i, m) in markers.iter().enumerate() {
            let k = codec.marker_key(*m);
            if markers[..i].iter().any(|prev| codec.marker_key(*prev) == k)
                || k.is_empty()
                || k.starts_with(b"\x00meta-storage-")
            {
                return Err(err("invalid canonical marker key roster"));
            }
        }
        db.require_limits(limits.batch).map_err(ioerr)?;
        limits
            .batch
            .validate_log_store(
                LogRecordLayout {
                    encoded_entry: codec.max_encoded_entry_bytes()?,
                    encoded_id: codec.max_encoded_id_bytes()?,
                    encoded_vote: codec.max_encoded_vote_bytes()?,
                    marker_keys: markers.map(|m| codec.marker_key(m)),
                    log_key_bytes: codec.log_key(0).len(),
                    log_end_bytes: codec.log_end().len(),
                },
                limits.max_entries,
                limits.max_bytes,
                limits.page_entries,
                limits.page_bytes,
            )
            .map_err(ioerr)?;
        db.claim_log_owner().map_err(ioerr)?;
        let this = Self(Arc::new(Inner {
            db,
            codec,
            limits,
            permits,
            live: OnceLock::new(),
            live_recovery: OnceLock::new(),
            gate: Mutex::new(0),
            delivery_epoch: AtomicU64::new(0),
            retained_root_bytes: AtomicU64::new(0),
            retained_hold: Mutex::new(None),
            writer: Arc::new(tokio::sync::Mutex::new(())),
            _type: PhantomData,
        }));
        if let Err(e) = this.run(|s, _| s.verify_recovery()).await {
            this.0.db.quarantine();
            return Err(e);
        }

        Ok(this)
    }
    async fn run_write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Inner<C, K>, &mut u64) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let guard = self.0.writer.clone().lock_owned().await;
        // Moving the guard into the submitted job prevents a cancelled waiter
        // from releasing write ordering before the previous disk operation ends.
        self.run(move |s, epoch| {
            let _guard = guard;
            f(s, epoch)
        })
        .await
    }
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Inner<C, K>, &mut u64) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let s = self.0.clone();
        let permit = s.permits.clone().acquire_owned().await.map_err(ioerr)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut epoch = s.gate.lock().map_err(|_| {
                s.db.quarantine();
                err("log submission gate poisoned")
            })?;
            f(&s, &mut epoch)
        })
        .await
        .map_err(|e| {
            self.0.db.quarantine();
            ioerr(e)
        })?
    }
}
impl RaftLogStore<crate::codec::MetaConfig, CanonicalLogCodec> {
    /// Local exclusive pre-Raft verification before any RPC and election.
    pub async fn verify_startup_state(
        &mut self,
        state: &crate::replica::RaftReplica,
    ) -> io::Result<StartupRelation> {
        self.reader()
            .verify_startup_state(&state.local_reader())
            .await
    }
    pub(crate) fn peer_guard(
        &self,
        horizon: crate::live_horizon::LiveHorizon,
        config: &openraft::Config,
    ) -> io::Result<crate::peer::PeerFrameGuard> {
        crate::peer::PeerFrameGuard::new(horizon, self.0.codec, self.0.limits, config)
    }
    pub(crate) fn reader(&self) -> LogStoreReader<crate::codec::MetaConfig, CanonicalLogCodec> {
        LogStoreReader(Self(self.0.clone()))
    }
    pub(crate) async fn verify_placement(
        &self,
        placement: &meta_protocol::state::GroupPlacementIdentity,
    ) -> io::Result<()> {
        let expected = crate::replica::physical_identity(placement)?;
        self.run(move |s, _| s.db.require_identity(&expected).map_err(ioerr))
            .await
    }
    pub(crate) async fn arm_live(
        &mut self,
        state: &crate::replica::RaftReplica,
        horizon: crate::live_horizon::LiveHorizon,
        recovery: crate::recovery_floor::GroupRecoveryRuntime,
    ) -> io::Result<()> {
        self.verify_placement(&recovery.placement).await?;
        // Actual worst seven operations: tombstone+three log IDs and exact
        // selected-generation/verified-floor/full applied membership preimages.
        let floor_key = meta_protocol::group::floor::group_recovery_floor_key(1)
            .map_err(ioerr)?
            .len();
        let floor_value =
            meta_protocol::group::floor::GroupRecoveryFloor::max_encoded_bytes().map_err(ioerr)?;
        let selector_key = meta_protocol::state::ACTIVE_GENERATION_KEY.len();
        let selector_value = meta_protocol::state::encode_active_generation(1)
            .map_err(ioerr)?
            .len();
        let membership_key = meta_protocol::state::APPLIED_MEMBERSHIP_KEY.len();
        let membership_value = meta_protocol::storage::max_encoded_envelope_bytes(
            self.0.codec.membership_limits().max_payload_bytes,
        )
        .map_err(ioerr)?;
        let codec = &self.0.codec;
        let id = codec.max_encoded_id_bytes()?;
        let marker = [Marker::Purged, Marker::First, Marker::Last]
            .into_iter()
            .try_fold(0usize, |n, m| {
                n.checked_add(codec.marker_key(m).len())?.checked_add(id)
            })
            .ok_or_else(|| err("physical floor guard bound overflow"))?;
        let target_key = meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY.len();
        let target_value =
            meta_protocol::group::provision::GroupBootstrapMarker::max_encoded_bytes()
                .map_err(ioerr)?;
        let total = [
            codec.log_key(0).len(),
            codec.log_end().len(),
            marker,
            floor_key,
            floor_value,
            selector_key,
            selector_value,
            membership_key,
            membership_value,
            target_key,
            target_value,
        ]
        .into_iter()
        .try_fold(0usize, |n, v| n.checked_add(v))
        .ok_or_else(|| err("physical floor guard bound overflow"))?;
        let key = [
            floor_key,
            selector_key,
            membership_key,
            target_key,
            codec.log_end().len(),
            codec.marker_key(Marker::Purged).len(),
            codec.marker_key(Marker::First).len(),
            codec.marker_key(Marker::Last).len(),
        ]
        .into_iter()
        .max()
        .ok_or_else(|| err("physical floor key bound"))?;
        if !self.0.limits.batch.covers(
            8,
            key,
            floor_value
                .max(selector_value)
                .max(membership_value)
                .max(target_value)
                .max(id),
            total,
        ) {
            return Err(err(
                "physical batch cannot cover exact recovery floor purge guard",
            ));
        }
        state
            .arm_live(self.0.db.clone(), horizon, recovery.clone())
            .await?;
        self.run_write(move |s, _| {
            let v = s.db.read_view().map_err(ioerr)?;
            let m = s.meta(&v)?;
            if let Some(purged) = &m.purged {
                let target =
                    meta_protocol::storage::PersistedLogId::decode(&s.codec.encode_id(purged)?)
                        .map_err(ioerr)?;
                let cut =
                    match crate::recovery_floor::selected(
                        &v,
                        Some(&recovery.placement),
                        s.codec.membership_limits(),
                    )? {
                        crate::recovery_floor::Gate::Proven(cut)
                        | crate::recovery_floor::Gate::Historical(cut) => cut,
                        _ => return Err(err(
                            "existing live purged prefix lacks verified original recovery floor",
                        )),
                    };
                // This prefix is already physically and durably purged. Reopen
                // proves its immutable historical floor/full LogId, not current
                // permission to purge again. Expired/revoked authorization
                // must leave the same Raft peer and maintenance owner reachable.
                if !target.at_or_before(cut.floor.floor()) {
                    return Err(err(
                        "existing live purged prefix exceeds verified historical recovery floor",
                    ));
                }
            }
            for id in [m.first, m.last, m.purged, s.read_id(&v, Marker::Committed)?]
                .into_iter()
                .flatten()
            {
                horizon.check_id(&id)?;
            }
            if let Some(vote) = s.vote()? {
                horizon.check_vote(&vote)?;
            }
            s.live_recovery
                .set(recovery)
                .map_err(|_| err("live physical recovery context already armed"))?;
            s.live
                .set(horizon)
                .map_err(|_| err("live Raft log horizon already armed"))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    mod log;
    mod renewal;
    mod suite;
}
