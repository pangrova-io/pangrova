//! Exact OpenRaft advanced LogId total order, not term-only ordering.
use openraft::{vote::RaftCommittedLeaderId, LogId};

pub(crate) fn follows<L: RaftCommittedLeaderId>(previous: &LogId<L>, next: &LogId<L>) -> bool {
    previous.index().checked_add(1) == Some(next.index()) && previous < next
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::impls::leader_id_adv::LeaderId;
    fn id(term: u64, node_id: u64, index: u64) -> LogId<LeaderId<u64, u64>> {
        LogId::new(LeaderId { term, node_id }, index)
    }
    #[test]
    fn actual_advanced_leader_order_preserves_valid_and_rejects_descending() {
        for (a, b) in [
            (id(0, 0, 0), id(0, 0, 1)),
            (id(1, 1, 1), id(1, 2, 2)),
            (id(1, u64::MAX, 2), id(2, 0, 3)),
            (
                id(u64::MAX, u64::MAX, u64::MAX - 1),
                id(u64::MAX, u64::MAX, u64::MAX),
            ),
        ] {
            assert!(follows(&a, &b));
        }
        for (a, b) in [
            (id(2, 0, 1), id(1, u64::MAX, 2)),
            (id(1, 2, 1), id(1, 1, 2)),
        ] {
            // Exact pre-fix append condition checked only consecutive index.
            // This independently exercises actual pinned LogId ordering,
            // not a claim of linked old-store execution.
            assert_eq!(a.index().checked_add(1), Some(b.index()));
            assert!(!follows(&a, &b));
        }
        assert!(!follows(&id(1, 1, 0), &id(1, 1, 2)));
        assert!(!follows(&id(1, 1, u64::MAX), &id(2, 1, 0)));
    }
}
