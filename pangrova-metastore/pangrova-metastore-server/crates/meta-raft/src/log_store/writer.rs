//! Serialize durable votes, commits, appends, truncation and purging.
use super::{
    err, ioerr, order::follows, LogCodec, LogStoreReader, Marker, RaftLogStore,
    RetentionHoldIdentity,
};
use meta_storage::Family;
use openraft::{
    entry::RaftEntry,
    storage::{IOFlushed, LogState, RaftLogStorage},
    type_config::alias::{LogIdOf, VoteOf},
    vote::RaftVote,
    OptionalSend, RaftTypeConfig,
};
use std::{io, sync::atomic::Ordering};

impl<C: RaftTypeConfig, K: LogCodec<C>> RaftLogStorage<C> for RaftLogStore<C, K> {
    type LogReader = LogStoreReader<C, K>;
    async fn get_log_reader(&mut self) -> Self::LogReader {
        LogStoreReader(Self(self.0.clone()))
    }
    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        self.run(|s, _| {
            let v = s.db.read_view().map_err(ioerr)?;
            let m = s.meta(&v)?;
            Ok(LogState {
                last_purged_log_id: m.purged.clone(),
                last_log_id: m.last.or(m.purged),
            })
        })
        .await
    }
    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        let raw = self.0.codec.encode_vote(vote)?;
        if raw.len() > self.0.codec.max_encoded_vote_bytes()? {
            return Err(err("canonical Vote exceeded declared bound"));
        }
        self.run_write(move |s, epoch| {
            let k = s.codec.marker_key(Marker::Vote);
            let next = s.codec.decode_vote(&raw)?;
            s.live_vote(&next)?;
            if let Some(previous) = s.vote()? {
                match RaftVote::partial_cmp(&next, &previous) {
                    Some(std::cmp::Ordering::Equal) => return Ok(()),
                    Some(std::cmp::Ordering::Greater) => (),
                    _ => return Err(err("Raft vote would regress or conflict with durable vote")),
                }
            }
            let mut b = s.batch();
            b.put(Family::HardState, k, &raw).map_err(ioerr)?;
            s.fencing_commit(epoch, b)
        })
        .await
    }
    async fn save_committed(&mut self, id: Option<LogIdOf<C>>) -> io::Result<()> {
        self.run_write(move |s, _| {
            if let Some(next) = &id {
                s.live_id(next)?;
            }
            let view = s.db.read_view().map_err(ioerr)?;
            let previous = s.read_id(&view, Marker::Committed)?;
            if previous == id {
                return Ok(());
            }
            let next = id
                .as_ref()
                .ok_or_else(|| err("cannot clear durable committed LogId"))?;
            if previous
                .as_ref()
                .is_some_and(|old| next.index() <= old.index() || next <= old)
            {
                return Err(err(
                    "commit would regress or conflict with durable committed LogId",
                ));
            }
            s.require_commit_target(&view, next)?;
            drop(view);
            let mut batch = s.batch();
            s.set_id(&mut batch, Marker::Committed, Some(next))?;
            s.commit(batch)
        })
        .await
    }
    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<C>>> {
        self.run(|s, _| s.read_id(&s.db.read_view().map_err(ioerr)?, Marker::Committed))
            .await
    }
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let encoded = (|| {
            let mut result = Vec::new();
            let mut used = 0usize;
            let max_entry = self.0.codec.max_encoded_entry_bytes()?;
            for entry in entries {
                let id = entry.log_id();
                let bytes = self.0.codec.encode_entry(&entry)?;
                if bytes.len() > max_entry {
                    return Err(err("canonical codec exceeded declared entry bound"));
                }
                used = used
                    .checked_add(bytes.len())
                    .and_then(|v| v.checked_add(8))
                    .ok_or_else(|| err("append byte overflow"))?;
                if result.len() == self.0.limits.max_entries || used > self.0.limits.max_bytes {
                    return Err(err("append exceeds configured bounds"));
                }
                result.push((id, bytes));
            }
            Ok(result)
        })();
        let records = match encoded {
            Ok(v) => v,
            Err(e) => {
                callback.io_completed(Err(err(&e.to_string())));
                return Err(e);
            }
        };
        // Callback moves with the blocking operation; cancellation of awaiting future
        // cannot falsely acknowledge or transfer the write to a new owner.
        let s = self.0.clone();
        let writer = s.writer.clone().lock_owned().await;
        let permit = match s.permits.clone().acquire_owned().await {
            Ok(v) => v,
            Err(e) => {
                callback.io_completed(Err(ioerr(&e)));
                return Err(ioerr(e));
            }
        };
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _writer = writer;
            let result = (|| {
                let _guard = s.gate.lock().map_err(|_| {
                    s.db.quarantine();
                    err("log submission gate poisoned")
                })?;
                let v = s.db.read_view().map_err(ioerr)?;
                let mut m = s.meta(&v)?;
                let mut b = s.batch();
                let root = s.retention_hold(&v)?;
                let mut root_bytes = if let Some(hold) = &root {
                    s.hold_usage(&v, &m, hold)?.1
                } else {
                    0
                };

                let mut previous: Option<LogIdOf<C>> = None;
                for (id, bytes) in records {
                    let i = id.index();
                    s.live_id(&id)?;
                    if previous.as_ref().is_some_and(|p| !follows(p, &id)) {
                        return Err(err(
                            "append input is not contiguous in advanced LogId order",
                        ));
                    }
                    previous = Some(id.clone());
                    if m.purged.as_ref().is_some_and(|p| i <= p.index()) {
                        return Err(err("append intersects purged prefix"));
                    }
                    if m.last.as_ref().is_some_and(|l| i <= l.index()) {
                        if m.first.as_ref().is_none_or(|f| i < f.index()) {
                            return Err(err("append precedes durable first anchor"));
                        }
                        let Some(existing) = v.read(Family::RaftLog, &s.key(i)).map_err(ioerr)?
                        else {
                            return s.corrupt("missing anchored duplicate entry");
                        };
                        s.decode_entry(&existing, i)?;
                        if existing != bytes {
                            return Err(err(
                                "append overlaps a different durable entry; truncate first",
                            ));
                        }
                        continue;
                    }
                    if let Some(l) = m.last.as_ref().or(m.purged.as_ref()) {
                        if !follows(l, &id) {
                            return Err(err(
                                "append would create a log hole or descending advanced LogId",
                            ));
                        }
                    }
                    if let Some(hold) = &root {
                        let first = m.first.as_ref().map_or(i, |f| f.index());
                        let count = i
                            .checked_sub(first)
                            .and_then(|n| n.checked_add(1))
                            .ok_or_else(|| err("root retained count overflow"))?;
                        if matches!(
                            &hold.identity,
                            RetentionHoldIdentity::Genesis(_) | RetentionHoldIdentity::Target(..)
                        ) && first != 0
                        {
                            return s
                                .corrupt("unreleased root initial log must begin at index zero");
                        }
                        let charge = u64::try_from(
                            bytes
                                .len()
                                .checked_add(8)
                                .ok_or_else(|| err("root retained row byte overflow"))?,
                        )
                        .map_err(ioerr)?;
                        root_bytes = root_bytes
                            .checked_add(charge)
                            .ok_or_else(|| err("root retained bytes overflow"))?;
                        s.root_capacity(hold.max_entries, hold.max_bytes, count, root_bytes)?;
                    }
                    b.put(Family::RaftLog, &s.key(i), &bytes).map_err(ioerr)?;
                    if m.first.is_none() {
                        m.first = Some(id.clone());
                    }
                    m.last = Some(id);
                }
                if previous.is_none() {
                    return Ok(());
                }
                s.set_id(&mut b, Marker::First, m.first.as_ref())?;
                s.set_id(&mut b, Marker::Last, m.last.as_ref())?;
                s.commit(b)?;
                if root.is_some() {
                    s.retained_root_bytes.store(root_bytes, Ordering::Release);
                }
                Ok(())
            })();
            callback.io_completed(result.as_ref().map(|_| ()).map_err(ioerr));
            result
        })
        .await
        .map_err(|e| {
            self.0.db.quarantine();
            ioerr(e)
        })?
    }
    async fn truncate_after(&mut self, last: Option<LogIdOf<C>>) -> io::Result<()> {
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
            let Some(first)=m.first.as_ref() else{return Err(err("log store metadata missing first anchor"));};
            let first=first.index();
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
    async fn purge(&mut self, id: LogIdOf<C>) -> io::Result<()> {
        self.run_write(move |s, epoch| {
            s.live_id(&id)?;
            for _ in 0..3 {
                let v = s.db.read_view().map_err(ioerr)?;
                let mut m = s.meta(&v)?;
                if let Some(p) = &m.purged {
                    if id.index() < p.index() {
                        return Err(err("purge moves backwards"));
                    }
                    if id.index() == p.index() {
                        return if id == *p {
                            Ok(())
                        } else {
                            Err(err("purge boundary log id mismatch"))
                        };
                    }
                    if id <= *p {
                        return Err(err("purge moves backwards in advanced LogId order"));
                    }
                }
                let floor = crate::recovery_floor::selected(
                    &v,
                    s.live_recovery.get().map(|c| &c.placement),
                    s.codec.membership_limits(),
                )?;
                let floor = match floor {
                    crate::recovery_floor::Gate::Diagnostic => None,
                    crate::recovery_floor::Gate::Held
                    | crate::recovery_floor::Gate::Historical(_) => {
                        return Err(err(
                            "actual group recovery floor is not currently qualified",
                        ))
                    }
                    crate::recovery_floor::Gate::Proven(cut) => {
                        let target = meta_protocol::storage::PersistedLogId::decode(
                            &s.codec.encode_id(&id)?,
                        )
                        .map_err(ioerr)?;
                        if !cut.permits_purge(target)? {
                            return Err(err("purge exceeds exact durable recovery floor"));
                        }
                        Some(cut)
                    }
                };
                if let (Some(f), Some(l)) = (&m.first, &m.last) {
                    if id.index() >= f.index()
                        && id.index() <= l.index()
                        && s.read_entry(&v, id.index())?.log_id() != id
                    {
                        return Err(err("purge boundary log id mismatch"));
                    }
                    if id.index() >= l.index() {
                        if id < *l {
                            return Err(err(
                                "purge moves backwards from retained tail in advanced LogId order",
                            ));
                        }
                        m.first = None;
                        m.last = None;
                    } else if id.index() >= f.index() {
                        m.first = Some(s.read_entry(&v, id.index() + 1)?.log_id());
                    } else if !follows(&id, f) {
                        return Err(err(
                            "purge would create a durable hole or descending advanced LogId",
                        ));
                    }
                }
                let mut b = s.batch();
                b.delete_log_range(&s.key(0), &s.end_key(id.index()))
                    .map_err(ioerr)?;
                s.set_id(&mut b, Marker::Purged, Some(&id))?;
                s.set_id(&mut b, Marker::First, m.first.as_ref())?;
                s.set_id(&mut b, Marker::Last, m.last.as_ref())?;
                if let Some(cut) = floor {
                    cut.compare(&mut b)?;
                    if s.floor_purge_commit(epoch, b, &cut)? {
                        *s.retained_hold
                            .lock()
                            .map_err(|_| err("physical retention accounting poisoned"))? = None;
                        return Ok(());
                    }
                    // Normal concurrent selected floor/selector/membership change:
                    // replan exact preimages under this same ordered log gate.
                    continue;
                } else {
                    return s.fencing_commit(epoch, b);
                }
            }
            Err(err(
                "current recovery floor changed during bounded purge revalidation",
            ))
        })
        .await
    }
}
