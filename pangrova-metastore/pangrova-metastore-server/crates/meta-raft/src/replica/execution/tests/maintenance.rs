// SPDX-License-Identifier: Apache-2.0
//! Two independently enrolled processes, one durable maintenance term.
use super::*;
use owner::{ExecutionOwnerRejection, MaintenanceTerm};

#[tokio::test]
async fn maintenance_term_excludes_competitors_fences_stale_holders_and_survives_reopen() {
    Box::pin(run_original_query_journal(JournalScenario::Maintenance)).await;
}

fn observed(db: &GroupDb) -> Option<MaintenanceTerm> {
    let key = owner::maintenance_key(generation(db)).unwrap();
    MaintenanceTerm::decode_slot(&value(db, Family::State, &key))
        .unwrap()
        .1
}

fn committed(response: TypedResponse) -> MaintenanceTerm {
    let TypedResponse::ExecutionOwner(receipt) = response else {
        panic!("expected maintenance grant, got {response:?}")
    };
    let ExecutionOwnerOutcome::Maintenance { term } = receipt.outcome else {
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
    ExecutionAction::AcquireMaintenance {
        lease_millis: 5_000,
    }
}
fn renew(epoch: i64) -> ExecutionAction {
    ExecutionAction::RenewMaintenance {
        epoch,
        lease_millis: 5_000,
    }
}
fn release(epoch: i64) -> ExecutionAction {
    ExecutionAction::ReleaseMaintenance { epoch }
}

pub(super) async fn transfer(
    db: &GroupDb,
    sm: &RaftReplica,
    mut owner: QualifiedExecutionFixture,
    limits: ApplyLimits,
) -> (QualifiedExecutionFixture, MaintenanceTerm) {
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
    active: MaintenanceTerm,
) {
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
