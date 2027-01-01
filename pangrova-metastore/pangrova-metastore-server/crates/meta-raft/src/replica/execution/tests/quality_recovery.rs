//! Recovery through the same signed execution fixture and production journal.
use super::*;
use meta_protocol::journal::{
    acceptance::{self as journal, QueryJournalRecord},
    command::QueryJournalCommand,
};
use meta_protocol::source::query::QueryOrigin;
use std::{future::Future, pin::Pin};

#[tokio::test]
async fn quality_enqueue_unknown_start_survives_expiry_and_recovery() {
    Box::pin(run_original_query_journal(JournalScenario::Quality(
        quality::Case::UnknownStart,
    )))
    .await;
}

pub(super) struct Standby(CoordinatorFence, [u8; 32], u64);
impl Standby {
    pub(super) fn switch(&mut self, owner: &mut QualifiedExecutionFixture) {
        std::mem::swap(&mut self.0, &mut owner.coordinator);
        std::mem::swap(&mut self.1, &mut owner.certificate);
        std::mem::swap(&mut self.2, &mut owner.enrollment_revision);
    }
}
// Construct these fixtures behind a function boundary. Boxing at the call
// site still puts each full future on the caller's debug stack.
pub(super) fn standby<'a>(
    db: &'a GroupDb,
    sm: &'a RaftReplica,
    owner: QualifiedExecutionFixture,
    limits: ApplyLimits,
) -> Pin<Box<impl Future<Output = (QualifiedExecutionFixture, Standby)> + 'a>> {
    Box::pin(async move {
        let mut standby = Standby(
            owner.coordinator,
            owner.certificate,
            owner.enrollment_revision,
        );
        let mut live = qualify_execution_coordinator(
            db,
            sm,
            &[],
            &mut Vec::new(),
            owner.root,
            limits,
            CoordinatorIdentity {
                coordinator_id: "quality-recovery".into(),
                incarnation: "standby".into(),
            },
            [76; 32],
            None,
            "-quality-recovery",
            &["lake"],
        )
        .await;
        standby.switch(&mut live);
        (live, standby)
    })
}

fn budget(db: &GroupDb) -> ReceiptBudget {
    ReceiptBudget::decode(&value(
        db,
        Family::State,
        &state::receipt_budget_key(generation(db), EXECUTION_OWNER_SCOPE).unwrap(),
    ))
    .unwrap()
    .1
}
fn primary(db: &GroupDb, query: &str) -> Vec<u8> {
    value(
        db,
        Family::State,
        &journal::query_acceptance_key(generation(db), query).unwrap(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn recover<'a>(
    db: &'a GroupDb,
    sm: &'a mut RaftReplica,
    f: &'a mut QualifiedExecutionFixture,
    query: &'a str,
    mut standby: Option<Standby>,
    origin: QueryOrigin,
    commands: Option<(Box<QueryJournalCommand>, QueryJournalCommand)>,
) -> Pin<Box<impl Future<Output = ()> + 'a>> {
    Box::pin(async move {
        let old = primary(db, query);
        let (revision, prior) = QueryJournalRecord::decode(&old, 65536).unwrap();
        let transfer = prior.selected_transfer_observation(false, 65536).unwrap();
        let QueryOrigin::ScheduledQuality { epoch, .. } = origin else {
            panic!("original scheduled query")
        };
        if let Some(peer) = standby.as_mut() {
            peer.switch(f);
        }
        let acquired = f
            .operation(
                db,
                sm,
                b"quality-recovery-lease",
                "",
                ExecutionAction::AcquireLeadership {
                    purpose: meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
                    lease_millis: 12_000,
                },
                18,
                40,
            )
            .await;
        let TypedResponse::ExecutionOwner(grant) = acquired else {
            panic!("recovery leader {acquired:?}")
        };
        let ExecutionOwnerOutcome::Leadership { term } = grant.outcome else {
            panic!("expected recovery lease")
        };
        assert!(term.epoch > epoch);
        let close = |maintenance_epoch| ExecutionAction::CloseExpiredScheduledQuality {
            maintenance_epoch,
            after: None,
        };
        let before = budget(db);
        let stale = f
            .operation(db, sm, b"quality-stale", "", close(epoch), 19, 40)
            .await;
        assert!(matches!(
            stale,
            TypedResponse::ExecutionOwnerRejected {
                reason: owner::ExecutionOwnerRejection::PermissionDenied,
                ..
            }
        ));
        for op in [b"quality-no-expiry-1", b"quality-no-expiry-2"] {
            let response = f.operation(db, sm, op, "", close(term.epoch), 23, 40).await;
            assert!(
                matches!(
                    response,
                    TypedResponse::ScheduledQualityScan { next: None, .. }
                ),
                "{response:?}"
            );
            assert_eq!(budget(db), before);
        }
        let action = close(term.epoch);
        let response = f
            .operation(db, sm, b"quality-recover", "", action.clone(), 24, 40)
            .await;
        let Some((mut ack, mut commit)) = commands else {
            assert!(
                matches!(response, TypedResponse::ScheduledQualityScan { .. }),
                "{response:?}"
            );
            assert_eq!(budget(db), before);
            assert_eq!(primary(db, query), old);
            assert!(!prior.permits_retirement());
            return;
        };
        let TypedResponse::ExecutionOwner(receipt) = &response else {
            panic!("closure missing {response:?}")
        };
        let ExecutionOwnerOutcome::ScheduledQuality {
            closed: Some(closed),
            ..
        } = &receipt.outcome
        else {
            panic!("missing closure")
        };
        assert_eq!(closed.execution_id, query);
        assert_eq!(closed.verified_revision, revision);
        assert_eq!(closed.event_id, transfer.event_id);
        assert_eq!(closed.draft_sha256, transfer.draft_sha256);
        let bytes = primary(db, query);
        let (closed_revision, record) = QueryJournalRecord::decode(&bytes, 65536).unwrap();
        assert_eq!(closed_revision, receipt.applied_revision);
        assert!(record.permits_retirement() && !record.terminal() && record.accepted().is_none());
        assert_eq!(
            record.selected_transfer_observation(false, 65536).unwrap(),
            transfer
        );
        let after = budget(db);
        assert_eq!(
            after.reserved_count + prior.future_receipt_count(),
            before.reserved_count
        );
        assert_eq!(after.used_count, before.used_count + 1);
        let replay = f
            .operation(db, sm, b"quality-recover", "", action.clone(), 25, 40)
            .await;
        assert_eq!(response, replay);
        assert_eq!(budget(db), after);
        if let Some(peer) = standby.as_mut() {
            peer.switch(f);
        }
        ack.observed_at = time(&f.root, 25);
        commit.observed_at = time(&f.root, 25);
        assert!(matches!(
            apply(sm, &mut f.root, TypedCommand::QueryJournal(*ack)).await,
            TypedResponse::QueryJournal(_)
        ));
        assert!(matches!(
            apply(sm, &mut f.root, TypedCommand::QueryJournal(commit)).await,
            TypedResponse::ArchiveUnavailable { .. }
        ));
        assert_eq!(primary(db, query), bytes);
        assert_eq!(budget(db), after);
        let rows = sm.qualification_records().await.unwrap();
        let (_, membership) = sm.applied_state().await.unwrap();
        let next = crate::replica::snapshot::fixture::admin::id(f.root.next_index);
        let snapshot = sm
            .fixture_snapshot(Some(next), membership, rows)
            .await
            .unwrap();
        sm.install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        f.root.next_index += 1;
        assert_eq!(primary(db, query), bytes);
        if let Some(peer) = standby.as_mut() {
            peer.switch(f);
        }
        assert_eq!(
            response,
            f.operation(db, sm, b"quality-recover", "", action.clone(), 26, 40)
                .await
        );
        assert!(matches!(
            f.operation(db, sm, b"quality-after-recovery", "", action, 26, 40)
                .await,
            TypedResponse::ScheduledQualityScan { .. }
        ));
        assert_eq!(budget(db), after);
    })
}
