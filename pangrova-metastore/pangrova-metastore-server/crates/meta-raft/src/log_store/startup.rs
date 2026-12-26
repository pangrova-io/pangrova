//! Local pre-Raft cross-owner validation, not readiness or an election vote.
//! Persistent state may be ahead of local log flush; upstream must recover
//! that hole with a durable snapshot before serving. An overlap disagreement
//! cannot be silently repaired. Physical storage retains the full u64 domain.
use crate::codec::MetaConfig;
use openraft::type_config::alias::{LogIdOf, VoteOf};
use std::io;
type Id = LogIdOf<MetaConfig>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartupRelation {
    Empty,
    LocalConsistent,
    /// Quorum-committed durable marker ahead of the local applied boundary;
    /// normal OpenRaft recovery must reapply exact retained entries.
    ReplayCommitted,
    /// Persistent state is legitimately ahead of the locally flushed log.
    /// Normal recovery must rebuild/cover the hole, never serve yet.
    AppliedAheadOfLocalLog,
}
fn bad(msg: &str) -> io::Error {
    io::Error::other(msg)
}
/// A durable committed log ID records a leader already granted a quorum.
/// Lost older votes cannot be reconstructed from log data: a later vote
/// may have survived elsewhere. Never synthesize a vote on restart.
pub(super) fn validate_vote(
    vote: Option<VoteOf<MetaConfig>>,
    boundary: Option<Id>,
    signed_initial: bool,
) -> io::Result<()> {
    if vote.is_some_and(|v| v.leader_id.term == u64::MAX) {
        return Err(bad("live Raft vote term exhausted"));
    }
    let Some(last) = boundary else { return Ok(()) };
    if vote.is_some_and(|v| {
        v.leader_id > last.leader_id || (v.leader_id == last.leader_id && v.committed)
    }) {
        return Ok(());
    }
    // OpenRaft initialize writes only (0, initializer, 0) before a real
    // term-one election. The caller checks its exact signed membership.
    if signed_initial && last.leader_id.term == 0 && last.index == 0 {
        return Ok(());
    }
    Err(bad(
        "durable Raft vote does not cover exact prior committed leader",
    ))
}
pub(super) fn validate(
    first: Option<Id>,
    last: Option<Id>,
    purged: Option<Id>,
    committed: Option<Id>,
    applied: Option<Id>,
    mut exact: impl FnMut(u64) -> io::Result<Id>,
) -> io::Result<StartupRelation> {
    // Raft next_index/ApplyBatch::end cannot represent MAX+1. Storage
    // still accepts MAX for exact diagnostic/recovery; no live Raft start.
    for id in [&first, &last, &purged, &committed, &applied]
        .into_iter()
        .flatten()
    {
        if id.index == u64::MAX || id.leader_id.term == u64::MAX {
            return Err(bad("live Raft index or term exhausted"));
        }
    }
    let tail = last.or(purged);
    // Snapshot recovery may place a committed marker before or after the
    // retained interval. All known cuts must still belong to one advanced
    // LogId history; never try to read a physically unavailable entry.
    if let Some(c) = committed {
        for boundary in [purged, first, last].into_iter().flatten() {
            if c.index.cmp(&boundary.index) != c.cmp(&boundary) {
                return Err(bad(
                    "durable committed and local log boundary contradict log order",
                ));
            }
        }
    }
    if let Some(p) = purged {
        if applied.is_none_or(|a| a.index < p.index || a < p || (a.index == p.index && a != p)) {
            return Err(bad("durable applied disagrees with exact purged boundary"));
        }
    }
    if let Some(a) = applied {
        if let Some(t) = tail {
            if a.index <= t.index {
                if purged.is_none_or(|p| a.index > p.index)
                    && (first.is_none_or(|f| a.index < f.index) || exact(a.index)? != a)
                {
                    return Err(bad("durable applied disagrees with exact retained LogId"));
                }
            } else if a <= t {
                return Err(bad("durable applied ahead by index but not advanced LogId"));
            }
        }
    } else if first.is_some_and(|f| f.index != 0) {
        return Err(bad("nonempty initial log does not start at index zero"));
    }
    if let (Some(c), Some(a)) = (committed, applied) {
        if c.index == a.index && c != a {
            return Err(bad("durable committed/applied exact identity mismatch"));
        }
        if (c.index > a.index && c < a) || (c.index < a.index && c > a) {
            return Err(bad("durable committed/applied inverted advanced order"));
        }
    }
    if let Some(c) = committed {
        if applied.is_none_or(|a| c.index > a.index) {
            if first.is_none_or(|f| c.index < f.index)
                || last.is_none_or(|l| c.index > l.index)
                || exact(c.index)? != c
            {
                return Err(bad(
                    "committed recovery boundary has no exact retained entry",
                ));
            }
            return Ok(StartupRelation::ReplayCommitted);
        }
    }
    if applied.is_some_and(|a| tail.is_none_or(|t| a.index > t.index)) {
        return Ok(StartupRelation::AppliedAheadOfLocalLog);
    }
    if tail.is_none() && applied.is_none() && committed.is_none() {
        Ok(StartupRelation::Empty)
    } else {
        Ok(StartupRelation::LocalConsistent)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use openraft::{impls::leader_id_adv::LeaderId, LogId};
    fn id(term: u64, node_id: u64, index: u64) -> Id {
        LogId::new(LeaderId { term, node_id }, index)
    }
    #[test]
    fn exact_startup_vote_covers_prior_committed_leader() {
        use openraft::impls::Vote;
        let last = id(2, 3, 11);
        for vote in [
            None,
            Some(Vote::new_committed(1, 9)),
            Some(Vote::new_committed(2, 2)),
            Some(Vote::new(2, 3)),
        ] {
            assert!(validate_vote(vote, Some(last), false).is_err());
        }
        for vote in [Vote::new_committed(2, 3), Vote::new(2, 4), Vote::new(3, 1)] {
            assert!(validate_vote(Some(vote), Some(last), false).is_ok());
        }
        assert!(validate_vote(Some(Vote::new_committed(u64::MAX, 1)), None, false).is_err());
        assert!(validate_vote(None, None, false).is_ok());
        assert!(validate_vote(None, Some(id(0, 1, 0)), true).is_ok());
        assert!(validate_vote(None, Some(id(0, 1, 0)), false).is_err());
        assert!(validate_vote(None, Some(id(1, 1, 0)), true).is_err());
        assert!(validate_vote(None, Some(id(0, 1, 1)), true).is_err());
    }
    #[test]
    fn committed_and_purged_must_describe_one_advanced_log_history() {
        let purged = id(2, 2, 10);
        let first = id(3, 1, 11);
        let applied = id(4, 1, 20);
        let retained = |index| match index {
            11 => Ok(first),
            20 => Ok(applied),
            _ => panic!("cannot read a purged entry at {index}"),
        };
        let check = |committed| {
            validate(
                Some(first),
                Some(applied),
                Some(purged),
                Some(committed),
                Some(applied),
                retained,
            )
        };
        // Earlier index from a later leader, and the same term with a higher
        // leader ID, are both impossible even when the applied cut is newer.
        for incompatible in [id(3, 1, 8), id(2, 3, 8), id(2, 1, 10), id(2, 3, 10)] {
            assert!(
                check(incompatible).is_err(),
                "accepted incompatible committed cut {incompatible}"
            );
        }
        // After a snapshot install the durable applied point may extend past
        // the local log. A commit between the two cuts must not regress either.
        let snapshot_only = |committed| {
            validate(
                None,
                None,
                Some(purged),
                Some(committed),
                Some(applied),
                |_| panic!("no retained entry exists after snapshot installation"),
            )
        };
        assert!(snapshot_only(id(1, 9, 12)).is_err());
        assert!(snapshot_only(id(2, 1, 12)).is_err());
        assert_eq!(
            snapshot_only(id(2, 2, 12)).unwrap(),
            StartupRelation::AppliedAheadOfLocalLog
        );
        // A lagging marker is legitimate; no old bytes or inferred history needed.
        for compatible in [
            id(1, 9, 8),
            id(2, 1, 8),
            id(2, 2, 8),
            purged,
            first,
            applied,
        ] {
            assert_eq!(check(compatible).unwrap(), StartupRelation::LocalConsistent);
        }
    }
    #[test]
    fn detached_committed_marker_respects_retained_first_and_last() {
        let purged = id(2, 1, 10);
        let first = id(2, 2, 11);
        let last = id(4, 2, 14);
        let applied = id(5, 1, 20);
        let check = |purged, committed| {
            validate(
                Some(first),
                Some(last),
                purged,
                Some(committed),
                Some(applied),
                |_| panic!("cannot read beyond retained interval"),
            )
        };
        // A detached commit after the retained tail cannot cite an older
        // term or lower-numbered leader at the same term.
        for incompatible in [id(3, 1, 15), id(4, 1, 15)] {
            assert!(
                check(Some(purged), incompatible).is_err(),
                "accepted impossible detached commit {incompatible}"
            );
        }
        // A log range may be locally ahead of old persisted markers when
        // recovered from state. No purged marker may be available here.
        for incompatible in [id(3, 1, 9), id(2, 3, 9)] {
            assert!(
                check(None, incompatible).is_err(),
                "accepted impossible detached commit {incompatible}"
            );
        }
        for compatible in [
            id(4, 2, 15),
            id(4, 3, 15),
            id(5, 1, 19),
            first,
            last,
            applied,
        ] {
            assert_eq!(
                check(Some(purged), compatible).unwrap(),
                StartupRelation::AppliedAheadOfLocalLog
            );
        }
        for compatible in [id(1, 9, 9), id(2, 1, 9), id(2, 2, 9)] {
            assert_eq!(
                check(None, compatible).unwrap(),
                StartupRelation::AppliedAheadOfLocalLog
            );
        }
    }
    #[test]
    fn exact_local_startup_relation_and_exhaustion() {
        let p = id(1, 0, 1);
        let a = id(2, 0, 2);
        let t = id(2, 1, 3);
        let read = |i| match i {
            2 => Ok(a),
            3 => Ok(t),
            _ => Err(bad("unexpected retained index")),
        };
        assert_eq!(
            validate(Some(a), Some(t), Some(p), Some(t), Some(a), read).unwrap(),
            StartupRelation::ReplayCommitted
        );
        assert_eq!(
            validate(Some(a), Some(t), Some(p), Some(a), Some(a), read).unwrap(),
            StartupRelation::LocalConsistent
        );
        assert!(validate(Some(a), Some(t), Some(p), Some(t), Some(id(1, 0, 2)), read).is_err());
        assert!(validate(Some(a), Some(t), Some(p), Some(t), Some(id(1, 1, 1)), read).is_err());
        assert!(validate(Some(a), Some(t), Some(p), None, None, read).is_err());
        assert!(validate(Some(a), Some(t), Some(p), Some(id(2, 1, 4)), Some(a), read).is_err());
        assert!(validate(Some(a), Some(t), Some(p), Some(id(2, 1, 2)), Some(a), read).is_err());
        assert_eq!(
            validate(Some(a), Some(t), Some(p), Some(t), Some(id(3, 0, 4)), read).unwrap(),
            StartupRelation::AppliedAheadOfLocalLog
        );
        assert!(validate(Some(a), Some(t), Some(p), Some(t), Some(id(1, 0, 4)), read).is_err());
        assert!(validate(
            Some(id(1, 0, u64::MAX)),
            Some(id(1, 0, u64::MAX)),
            None,
            None,
            None,
            read
        )
        .is_err());
        assert!(validate(None, None, None, None, Some(id(u64::MAX, 0, 0)), read).is_err());
        assert_eq!(
            validate(None, None, None, None, None, read).unwrap(),
            StartupRelation::Empty
        );
    }
}
