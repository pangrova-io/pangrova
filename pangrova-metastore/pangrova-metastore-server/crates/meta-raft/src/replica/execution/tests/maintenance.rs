// SPDX-License-Identifier: Apache-2.0
//! Two independently enrolled processes, one durable maintenance term.
use super::*;
use owner::{
    ExecutionOwnerRejection,
    LeadershipPurpose::{CoordinatorLeader, MaintenanceControl},
    LeadershipTerm,
};

#[tokio::test]
async fn maintenance_term_excludes_competitors_fences_stale_holders_and_survives_reopen() {
    Box::pin(run_original_query_journal(JournalScenario::Maintenance)).await;
}

fn observed(db: &GroupDb) -> Option<LeadershipTerm> {
    let key = MaintenanceControl.key(generation(db)).unwrap();
    LeadershipTerm::decode_slot(&value(db, Family::State, &key), MaintenanceControl)
        .unwrap()
        .1
}

fn control(db: &GroupDb) -> Option<LeadershipTerm> {
    let key = CoordinatorLeader.key(generation(db)).unwrap();
    let raw = value(db, Family::State, &key);
    assert!(LeadershipTerm::decode_slot(&raw, MaintenanceControl).is_err());
    LeadershipTerm::decode_slot(&raw, CoordinatorLeader)
        .unwrap()
        .1
}

fn acquire_control() -> ExecutionAction {
    ExecutionAction::AcquireLeadership {
        purpose: CoordinatorLeader,
        lease_millis: 5000,
    }
}

fn release_control(epoch: i64) -> ExecutionAction {
    ExecutionAction::ReleaseLeadership {
        purpose: CoordinatorLeader,
        epoch,
    }
}

fn committed(response: TypedResponse) -> LeadershipTerm {
    let TypedResponse::ExecutionOwner(receipt) = response else {
        panic!("expected maintenance grant, got {response:?}")
    };
    let ExecutionOwnerOutcome::Leadership { term } = receipt.outcome else {
        panic!("wrong outcome")
    };
    assert_eq!(receipt.owner, term.holder);
    term
}

fn conflict(response: TypedResponse) {
    assert!(
        matches!(
            response,
            TypedResponse::ExecutionOwnerRejected {
                reason: ExecutionOwnerRejection::Conflict,
                ..
            }
        ),
        "expected a fenced conflict, got {response:?}"
    );
}

fn acquire() -> ExecutionAction {
    ExecutionAction::AcquireLeadership {
        purpose: MaintenanceControl,
        lease_millis: 5_000,
    }
}
fn renew(epoch: i64) -> ExecutionAction {
    ExecutionAction::RenewLeadership {
        purpose: MaintenanceControl,
        epoch,
        lease_millis: 5_000,
    }
}
fn release(epoch: i64) -> ExecutionAction {
    ExecutionAction::ReleaseLeadership {
        purpose: MaintenanceControl,
        epoch,
    }
}

pub(super) async fn transfer(
    db: &GroupDb,
    sm: &RaftReplica,
    mut owner: QualifiedExecutionFixture,
    limits: ApplyLimits,
) -> (QualifiedExecutionFixture, LeadershipTerm) {
    assert_eq!(observed(db), None);
    let mut peer = qualify_execution_coordinator(
        db,
        sm,
        &[],
        &mut Vec::new(),
        owner.root,
        limits,
        CoordinatorIdentity {
            coordinator_id: "maintenance-peer".into(),
            incarnation: "peer-inc".into(),
        },
        [74; 32],
        None,
        "-maintenance",
        &["lake"],
    )
    .await;
    let switch = |selected: &mut QualifiedExecutionFixture,
                  old: &mut CoordinatorFence,
                  cert: &mut [u8; 32],
                  revision: &mut u64| {
        std::mem::swap(&mut selected.coordinator, old);
        std::mem::swap(&mut selected.certificate, cert);
        std::mem::swap(&mut selected.enrollment_revision, revision);
    };
    let original = peer
        .operation(db, sm, b"acquire-maintenance", "", acquire(), 5, 40)
        .await;
    let first = committed(original.clone());
    assert_eq!(first.purpose, MaintenanceControl);
    assert!(control(db).is_none());
    let control_grant = committed(
        peer.operation(db, sm, b"control", "", acquire_control(), 5, 40)
            .await,
    );
    assert_eq!(control_grant.purpose, CoordinatorLeader);
    assert!(control_grant.epoch > first.epoch);
    assert_eq!(control(db), Some(control_grant.clone()));
    conflict(
        peer.operation(
            db,
            sm,
            b"wrong-purpose-release",
            "",
            release_control(first.epoch),
            5,
            40,
        )
        .await,
    );
    conflict(
        peer.operation(
            db,
            sm,
            b"wrong-purpose-renew",
            "",
            renew(control_grant.epoch),
            5,
            40,
        )
        .await,
    );
    assert_eq!(control(db), Some(control_grant.clone()));
    assert_eq!(first.acquired_at, time(&peer.root, 5));
    assert_eq!(first.expires_at, time(&peer.root, 10));
    assert_eq!(observed(db).as_ref(), Some(&first));
    conflict(
        peer.operation(db, sm, b"overlap", "", acquire(), 6, 40)
            .await,
    );
    conflict(
        peer.operation(db, sm, b"wrong-epoch", "", renew(first.epoch + 1), 6, 40)
            .await,
    );
    let live = committed(
        peer.operation(db, sm, b"renew", "", renew(first.epoch), 7, 40)
            .await,
    );
    assert_eq!(live.epoch, first.epoch);
    assert_eq!(live.acquired_at, first.acquired_at);
    assert_eq!(live.expires_at, time(&peer.root, 12));
    assert_eq!(
        peer.operation(db, sm, b"acquire-maintenance", "", acquire(), 8, 40)
            .await,
        original
    );
    assert_eq!(observed(db), Some(live.clone()));
    switch(
        &mut peer,
        &mut owner.coordinator,
        &mut owner.certificate,
        &mut owner.enrollment_revision,
    );
    conflict(
        peer.operation(db, sm, b"other-renew", "", renew(first.epoch), 9, 40)
            .await,
    );
    conflict(
        peer.operation(db, sm, b"other-release", "", release(first.epoch), 9, 40)
            .await,
    );
    conflict(
        peer.operation(db, sm, b"too-early", "", acquire(), 11, 40)
            .await,
    );
    assert_eq!(observed(db), Some(live));
    let second = committed(
        peer.operation(db, sm, b"takeover", "", acquire(), 12, 40)
            .await,
    );
    let next = committed(
        peer.operation(db, sm, b"control-peer", "", acquire_control(), 12, 40)
            .await,
    );
    assert_ne!(control_grant.holder, next.holder);
    assert!(next.epoch > control_grant.epoch);
    assert_eq!(next.purpose, CoordinatorLeader);
    assert!(second.epoch > first.epoch);
    assert_ne!(second.holder, first.holder);
    switch(
        &mut peer,
        &mut owner.coordinator,
        &mut owner.certificate,
        &mut owner.enrollment_revision,
    );
    conflict(
        peer.operation(db, sm, b"stale-release", "", release(first.epoch), 13, 40)
            .await,
    );
    conflict(
        peer.operation(db, sm, b"stale-renew", "", renew(first.epoch), 13, 40)
            .await,
    );
    conflict(
        peer.operation(
            db,
            sm,
            b"stale-control",
            "",
            release_control(control_grant.epoch),
            13,
            40,
        )
        .await,
    );
    assert_eq!(control(db), Some(next.clone()));
    assert_eq!(observed(db), Some(second.clone()));
    switch(
        &mut peer,
        &mut owner.coordinator,
        &mut owner.certificate,
        &mut owner.enrollment_revision,
    );
    (peer, second)
}

pub(super) async fn after_restart(
    db: &GroupDb,
    sm: &RaftReplica,
    owner: &mut QualifiedExecutionFixture,
    active: LeadershipTerm,
) {
    assert_eq!(observed(db), Some(active.clone()));
    let prior = control(db).unwrap();
    assert_eq!(prior.holder, active.holder);
    let renewal = ExecutionAction::RenewLeadership {
        purpose: CoordinatorLeader,
        epoch: prior.epoch,
        lease_millis: 5000,
    };
    let continued = committed(
        owner
            .operation(db, sm, b"control-renew", "", renewal, 14, 40)
            .await,
    );
    assert_eq!(continued.epoch, prior.epoch);
    assert!(continued.expires_at > prior.expires_at);
    let released = committed(
        owner
            .operation(
                db,
                sm,
                b"control-exit",
                "",
                release_control(continued.epoch),
                14,
                40,
            )
            .await,
    );
    assert!(released.released);
    assert_eq!(control(db), Some(released));
    assert_eq!(observed(db), Some(active.clone()));
    conflict(
        owner
            .operation(db, sm, b"reacquire-live", "", acquire(), 14, 40)
            .await,
    );
    let result = owner
        .operation(db, sm, b"release", "", release(active.epoch), 14, 40)
        .await;
    let retained = committed(result.clone());
    assert!(retained.released);
    assert_eq!(retained.epoch, active.epoch);
    assert_eq!(retained.acquired_at, active.acquired_at);
    assert_eq!(observed(db), Some(retained));
    conflict(
        owner
            .operation(db, sm, b"released-renew", "", renew(active.epoch), 14, 40)
            .await,
    );
    let next = committed(
        owner
            .operation(db, sm, b"reacquire", "", acquire(), 15, 40)
            .await,
    );
    assert!(next.epoch > active.epoch);
    assert_eq!(next.acquired_at, time(&owner.root, 15));
    assert_eq!(next.holder, active.holder);
    assert_eq!(
        owner
            .operation(db, sm, b"release", "", release(active.epoch), 15, 40)
            .await,
        result
    );
    conflict(
        owner
            .operation(db, sm, b"late-release", "", release(active.epoch), 15, 40)
            .await,
    );
    conflict(
        owner
            .operation(db, sm, b"late-renew", "", renew(next.epoch), 20, 40)
            .await,
    );
    assert_eq!(observed(db), Some(next));
}
