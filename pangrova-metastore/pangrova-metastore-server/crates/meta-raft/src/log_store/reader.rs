//! Bounded log reads and leader-fenced replication streams.
use super::{bounds::interval, err, ioerr, LogCodec, LogStoreReader, RaftLogStore};
use futures_util::{stream, Stream};
use openraft::{
    entry::RaftEntry,
    errors::LeaderChanged,
    storage::{LeaderBoundedStreamError, LeaderBoundedStreamResult},
    type_config::alias::{LeaderIdOf, VoteOf},
    vote::RaftVote,
    OptionalSend, RaftLogReader, RaftTypeConfig,
};
use std::{
    collections::VecDeque, fmt::Debug, io, marker::PhantomData, ops::RangeBounds,
    sync::atomic::Ordering,
};

impl<C: RaftTypeConfig, K: LogCodec<C>> RaftLogReader<C> for RaftLogStore<C, K> {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<C::Entry>> {
        match interval(&range) {
            Some(r) => self.run(move |s, _| s.page(r, false)).await,
            None => {
                self.run(|s, _| {
                    s.db.check_healthy().map_err(ioerr)?;
                    Ok(vec![])
                })
                .await
            }
        }
    }
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<C::Entry>> {
        match interval(&(start..end)) {
            Some(r) => self.run(move |s, _| s.page(r, true)).await,
            None => {
                self.run(|s, _| {
                    s.db.check_healthy().map_err(ioerr)?;
                    Ok(vec![])
                })
                .await
            }
        }
    }
    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        self.run(|s, _| s.vote()).await
    }
    async fn entries_stream<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Stream<Item = io::Result<C::Entry>> + OptionalSend {
        self.stream_entries(None, interval(&range)).await.map_io()
    }
    async fn leader_bounded_stream<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        leader: LeaderIdOf<C>,
        range: RB,
    ) -> impl Stream<Item = LeaderBoundedStreamResult<C>> + OptionalSend {
        self.stream_entries(Some(leader), interval(&range))
            .await
            .stream
    }
}
// Stream pages are owned only until drained; no pinned RocksDB snapshot crosses await.
struct ReplicationStream<C: RaftTypeConfig, S> {
    stream: S,
    _c: PhantomData<C>,
}
impl<C: RaftTypeConfig, S: Stream<Item = LeaderBoundedStreamResult<C>>> ReplicationStream<C, S> {
    fn map_io(self) -> impl Stream<Item = io::Result<C::Entry>> {
        use futures_util::StreamExt;
        self.stream.map(|r| r.map_err(ioerr))
    }
}
struct StreamState<C: RaftTypeConfig, K> {
    store: RaftLogStore<C, K>,
    leader: Option<LeaderIdOf<C>>,
    range: Option<(u64, u64)>,
    epoch: Option<u64>,
    buffer: VecDeque<C::Entry>,
    done: bool,
    pending: Option<LeaderBoundedStreamError<C>>,
}
impl<C: RaftTypeConfig, K: LogCodec<C>> RaftLogStore<C, K> {
    async fn stream_entries(
        &self,
        leader: Option<LeaderIdOf<C>>,
        requested: Option<(u64, u64)>,
    ) -> ReplicationStream<C, impl Stream<Item = LeaderBoundedStreamResult<C>> + OptionalSend> {
        // The upstream default streams an atomic materialized read. Capture
        // the real retained interval when this async operation creates the
        // stream (not on the first poll). Later appends cannot extend it.
        let initial_leader = leader.clone();
        let initial = self
            .run(move |s, epoch| {
                if let Some(l) = initial_leader {
                    let vote = s.vote()?;
                    if vote
                        .as_ref()
                        .is_none_or(|v| v.leader_id() != &l || !v.is_committed())
                    {
                        return Ok(Err(LeaderBoundedStreamError::LeaderChanged(
                            LeaderChanged::new(l, vote),
                        )));
                    }
                }
                let view = s.db.read_view().map_err(ioerr)?;
                let m = s.meta(&view)?;
                let actual = match (requested, m.first, m.last) {
                    (Some((start, end)), Some(first), Some(last)) => {
                        let start = start.max(first.index());
                        let end = end.min(last.index());
                        (start <= end).then_some((start, end))
                    }
                    _ => None,
                };
                Ok(Ok((*epoch, actual)))
            })
            .await;
        let (epoch, range, pending) = match initial {
            Ok(Ok((e, r))) => (Some(e), r, None),
            Ok(Err(e)) => (None, None, Some(e)),
            Err(e) => (None, None, Some(e.into())),
        };
        let state = StreamState {
            store: Self(self.0.clone()),
            leader,
            range,
            epoch,
            buffer: VecDeque::new(),
            done: false,
            pending,
        };
        let stream = stream::unfold(state, |mut st| async move {
            if st.done {
                return None;
            }
            if let Some(e) = st.pending.take() {
                st.done = true;
                return Some((Err(e), st));
            }
            let leader = st.leader.clone();
            let range = st.range;
            let expected = st.epoch;
            let needs_page = st.buffer.is_empty();
            let result = st
                .store
                .run(move |s, epoch| {
                    s.db.check_healthy().map_err(ioerr)?;
                    let vote = if leader.is_some() { s.vote()? } else { None };
                    if let Some(l) = leader {
                        if vote
                            .as_ref()
                            .is_none_or(|v| v.leader_id() != &l || !v.is_committed())
                        {
                            return Ok(Err(LeaderBoundedStreamError::LeaderChanged(
                                LeaderChanged::new(l, vote),
                            )));
                        }
                    }
                    if expected.is_some_and(|v| v != *epoch) {
                        return Err(err("log range changed during bounded replication stream"));
                    }
                    let page = if needs_page {
                        range
                            .map(|r| s.page(r, true))
                            .transpose()?
                            .unwrap_or_default()
                    } else {
                        vec![]
                    };
                    Ok(Ok((*epoch, page)))
                })
                .await;
            let (epoch, page) = match result {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    st.done = true;
                    return Some((Err(e), st));
                }
                Err(e) => {
                    st.done = true;
                    return Some((Err(e.into()), st));
                }
            };
            st.epoch = Some(epoch);
            if needs_page {
                if page.is_empty() {
                    if st.store.0.delivery_epoch.load(Ordering::Acquire) != epoch {
                        st.done = true;
                        return Some((
                            Err(err("log or vote changed before stream completion").into()),
                            st,
                        ));
                    }
                    if let Err(e) = st.store.0.db.check_healthy() {
                        st.done = true;
                        return Some((Err(ioerr(e).into()), st));
                    }
                    return None;
                }
                let Some(last) = page.last() else {
                    st.done = true;
                    return Some((
                        Err(err("log stream page lost its tail identity").into()),
                        st,
                    ));
                };
                let last = last.log_id_parts().1;
                st.range = st.range.and_then(|(_, end)| {
                    last.checked_add(1).filter(|n| *n <= end).map(|n| (n, end))
                });
                st.buffer = page.into();
            }
            let Some(e) = st.buffer.pop_front() else {
                st.done = true;
                return Some((
                    Err(err("log stream buffer empty after a nonempty page").into()),
                    st,
                ));
            };
            // The blocking job may return before this future is polled again.
            // Recheck the live publication sequence synchronously, with no
            // subsequent await before handing out the buffered item.
            if st.store.0.delivery_epoch.load(Ordering::Acquire) != epoch {
                st.done = true;
                return Some((
                    Err(err("log or vote changed before stream delivery").into()),
                    st,
                ));
            }
            if let Err(e) = st.store.0.db.check_healthy() {
                st.done = true;
                return Some((Err(ioerr(e).into()), st));
            }
            Some((Ok(e), st))
        });
        ReplicationStream {
            stream,
            _c: PhantomData,
        }
    }
}
impl<C: RaftTypeConfig, K: LogCodec<C>> RaftLogReader<C> for LogStoreReader<C, K> {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<C::Entry>> {
        self.0.try_get_log_entries(range).await
    }
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<C::Entry>> {
        self.0.limited_get_log_entries(start, end).await
    }
    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        self.0.read_vote().await
    }
    async fn entries_stream<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Stream<Item = io::Result<C::Entry>> + OptionalSend {
        self.0.stream_entries(None, interval(&range)).await.map_io()
    }
    async fn leader_bounded_stream<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        leader: LeaderIdOf<C>,
        range: RB,
    ) -> impl Stream<Item = LeaderBoundedStreamResult<C>> + OptionalSend {
        self.0
            .stream_entries(Some(leader), interval(&range))
            .await
            .stream
    }
}
