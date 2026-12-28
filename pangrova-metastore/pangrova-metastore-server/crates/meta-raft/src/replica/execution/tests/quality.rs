//! Exercise the real issuer admission plus the execution journal. Only the
//! first event of a scheduled read depends on the maintenance lease.
use super::*;
use meta_protocol::source::query::QueryOrigin;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Case {
    Current,
    Expired,
    ChangedEpoch,
    WrongRegistration,
    UnknownStart,
}

#[tokio::test]
async fn quality_enqueue_accepts_current_holder_after_renewal() {
    Box::pin(run_original_query_journal(JournalScenario::Quality(
        Case::Current,
    )))
    .await;
}
#[tokio::test]
async fn quality_enqueue_expiry_before_commit_preserves_verified_custody() {
    Box::pin(run_original_query_journal(JournalScenario::Quality(
        Case::Expired,
    )))
    .await;
}
#[tokio::test]
async fn quality_enqueue_release_and_reacquire_cannot_inherit_old_admission() {
    Box::pin(run_original_query_journal(JournalScenario::Quality(
        Case::ChangedEpoch,
    )))
    .await;
}
#[tokio::test]
async fn quality_enqueue_wrong_registration_cannot_reserve() {
    Box::pin(run_original_query_journal(JournalScenario::Quality(
        Case::WrongRegistration,
    )))
    .await;
}

async fn term(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    op: &[u8],
    action: ExecutionAction,
    now: i64,
) -> owner::LeadershipTerm {
    let response = f.operation(db, sm, op, "", action, now, 40).await;
    let TypedResponse::ExecutionOwner(receipt) = response else {
        panic!("quality maintenance lease rejected {response:?}");
    };
    let ExecutionOwnerOutcome::Leadership { term } = receipt.outcome else {
        panic!("expected maintenance lease");
    };
    term
}

pub(super) async fn begin(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    case: Case,
) -> QueryOrigin {
    let grant = term(
        db,
        sm,
        f,
        b"quality-begin",
        ExecutionAction::AcquireLeadership {
            purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
            lease_millis: 12_000,
        },
        4,
    )
    .await;
    assert_eq!(grant.holder, f.coordinator);
    assert_eq!(grant.expires_at, time(&f.root, 16));
    QueryOrigin::ScheduledQuality {
        epoch: grant.epoch,
        holder_generation: grant.holder.generation,
        holder_token: grant.holder.token + i64::from(case == Case::WrongRegistration),
    }
}

pub(super) async fn before_commit(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    case: Case,
    origin: QueryOrigin,
) -> i64 {
    let QueryOrigin::ScheduledQuality { epoch, .. } = origin else {
        panic!("scheduled admission")
    };
    match case {
        Case::Current => {
            let renewed = term(
                db,
                sm,
                f,
                b"quality-renew",
                ExecutionAction::RenewLeadership {
                    purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                    epoch,
                    lease_millis: 12_000,
                },
                5,
            )
            .await;
            assert_eq!(renewed.epoch, epoch);
            assert_eq!(renewed.expires_at, time(&f.root, 17));
        }
        Case::ChangedEpoch => {
            let release = term(
                db,
                sm,
                f,
                b"quality-release",
                ExecutionAction::ReleaseLeadership {
                    purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                    epoch,
                },
                5,
            )
            .await;
            assert!(release.released);
            let next = term(
                db,
                sm,
                f,
                b"quality-again",
                ExecutionAction::AcquireLeadership {
                    purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                    lease_millis: 12_000,
                },
                5,
            )
            .await;
            assert_eq!(next.holder, release.holder);
            assert!(next.epoch > epoch);
        }
        Case::Expired => (),
        Case::UnknownStart | Case::WrongRegistration => panic!("wrong registration was admitted"),
    }
    // Current succeeds only through its same-epoch renewal. An unrenewed
    // lease expires at exactly this instant while the query anchor stays live.
    16
}
