// SPDX-License-Identifier: Apache-2.0
//! Pause a business commit after selection. Taking over must invalidate the
//! whole batch, even if the old process still has a valid membership lease.
use super::*;
use meta_protocol::{
    coordinator::CoordinatorFence,
    execution::owner::{LeadershipPurpose, LeadershipTerm},
    source::materialization::MaterializationCell,
};

pub(super) fn commit_requires_original_role_and_term(
    db: &GroupDb,
    bounds: BatchLimits,
    target: &MetaScopeRoute,
    holder: &CoordinatorFence,
    membership: PersistedStoredMembership,
    applied: PersistedLogId,
) {
    let clock = state::clock_key(1, directory::EXECUTION_OWNER_SCOPE).unwrap();
    let entry = MaterializationCell::Clock("test-tenant".into());
    let key = entry.key(1).unwrap();
    let mut begin = AtomicBatch::new(bounds);
    begin
        .put(
            Family::State,
            &clock,
            &state::encode_clock(t(3), 6).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(begin).unwrap(), CommitOutcome::Applied);

    for purpose in [
        LeadershipPurpose::CoordinatorLeader,
        LeadershipPurpose::MaintenanceControl,
        LeadershipPurpose::TableMaintenance {
            table_id: [1; 16],
            attempt_id: [2; 16],
        },
    ] {
        let term_key = purpose.key(1).unwrap();
        let term = LeadershipTerm {
            purpose,
            holder: holder.clone(),
            epoch: 6,
            acquired_at: t(3),
            expires_at: t(7),
            released: false,
        };
        let install = |next: &LeadershipTerm, revision| {
            let mut batch = AtomicBatch::new(bounds);
            batch
                .put(Family::State, &term_key, &next.encode(revision).unwrap())
                .unwrap();
            assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        };
        install(&term, 6);
        let stage = |role, epoch, now| {
            let view = db.read_view().unwrap();
            let mut selected = Selected::at_prior(
                &view,
                1,
                applied,
                membership.clone(),
                crate::ApplyLimits {
                    max_anchors: 10,
                    max_receipt_bytes: 32768,
                    scan_records: 64,
                    scan_bytes: 1048576,
                },
            );
            let proof = selected.leadership(target, role, epoch, now).unwrap()?;
            assert_eq!(&proof.holder, holder);
            assert_eq!(proof.valid_through, term.expires_at);
            let mut batch = AtomicBatch::new(bounds);
            selected.compare(&mut batch).unwrap();
            batch
                .put(Family::State, &key, &entry.encode(applied.index).unwrap())
                .unwrap();
            Some(batch)
        };
        let other = match purpose {
            LeadershipPurpose::TableMaintenance {
                table_id,
                attempt_id,
            } => {
                let sibling = LeadershipPurpose::TableMaintenance {
                    table_id: [3; 16],
                    attempt_id,
                };
                assert!(stage(sibling, 6, t(4)).is_none());
                let lookup = LeadershipPurpose::table_lookup(table_id).unwrap();
                assert!(stage(lookup, 6, t(4)).is_none());
                LeadershipPurpose::TableMaintenance {
                    table_id,
                    attempt_id: [4; 16],
                }
            }
            LeadershipPurpose::CoordinatorLeader => LeadershipPurpose::MaintenanceControl,
            LeadershipPurpose::MaintenanceControl => LeadershipPurpose::CoordinatorLeader,
        };
        assert!(stage(other, 6, t(4)).is_none());
        assert!(stage(purpose, 5, t(4)).is_none());
        assert!(stage(purpose, 6, t(2)).is_none());
        assert!(stage(purpose, 6, t(7)).is_none());
        let paused = stage(purpose, 6, t(4)).unwrap();
        if purpose.table().is_some() {
            let mut retire = AtomicBatch::new(bounds);
            retire.delete(Family::State, &term_key).unwrap();
            assert_eq!(db.commit(retire).unwrap(), CommitOutcome::Applied);
        } else {
            install(
                &LeadershipTerm {
                    released: true,
                    ..term.clone()
                },
                7,
            );
        }
        assert!(stage(purpose, 6, t(4)).is_none());
        // Even a reacquisition by the same member must not rescue the old command.
        install(
            &LeadershipTerm {
                epoch: 8,
                acquired_at: t(4),
                ..term.clone()
            },
            8,
        );
        assert!(stage(purpose, 6, t(4)).is_none());
        assert_eq!(db.commit(paused).unwrap(), CommitOutcome::CompareFailed);
        assert!(db.read(Family::State, &key).unwrap().is_none());
        assert_eq!(
            db.commit(stage(purpose, 8, t(4)).unwrap()).unwrap(),
            CommitOutcome::Applied
        );
        assert_eq!(
            db.read(Family::State, &key).unwrap(),
            Some(entry.encode(applied.index).unwrap())
        );
        let mut clear = AtomicBatch::new(bounds);
        clear.delete(Family::State, &key).unwrap();
        clear.delete(Family::State, &term_key).unwrap();
        assert_eq!(db.commit(clear).unwrap(), CommitOutcome::Applied);
    }
    let mut end = AtomicBatch::new(bounds);
    end.delete(Family::State, &clock).unwrap();
    assert_eq!(db.commit(end).unwrap(), CommitOutcome::Applied);
}
