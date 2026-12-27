//! Exercise the last ReadIndex after a real provider has returned the archived
//! SQL OPEN receipt. Only the preceding selection varies, never the live caller,
//! operation, archive bytes or final authorization.
use super::*;
use crate::replica::{
    source::authority::{
        self, SourceAuthorityOriginal, SourceAuthorityPrepared, SourceAuthorityResolved,
        SourceAuthorityStatus, SourceCaller, SourceMutation, SourceSqlSessionReadOutcome,
    },
    ReceiptAdmissionRequest, SelectedSqlSessionObservation,
};
use meta_protocol::{
    receipt::admission::{ReceiptAdmissionIntent, ReceiptAdmissionPurpose},
    source::publication::SourceIntentPreimage,
};

pub(super) async fn qualify(
    group: &RootGroup,
    provider: &ActualColdProvider,
    original: SourceAuthorityOriginal,
    read: &OriginalSqlSessionRead,
    certificate: [u8; 32],
    deadline: ReadDeadline,
) {
    let raft = group.qualification_raft();
    let (first, publication) = authority::resolve(
        &raft,
        original,
        SourceCaller::initial(certificate),
        deadline,
        provider.clock.clone(),
    )
    .await
    .unwrap();
    let SourceAuthorityResolved::Cold {
        mut original,
        actor,
        activation_version: activation,
    } = first
    else {
        panic!("archived source operation must require a provider");
    };
    let deadline = publication.continuation(provider.clock.as_ref()).unwrap();
    let preimage = SourceIntentPreimage {
        scope_id: original.route.scope_id.clone(),
        operation_id: original.operation_id.clone(),
        absolute_deadline: original.absolute_deadline,
        intent: original.intent.clone(),
    };
    assert_eq!(preimage.digest().unwrap(), original.intent_sha256);
    let request = ReceiptAdmissionRequest {
        route: original.route.clone(),
        user_certificate: certificate,
        intent: Arc::new(ReceiptAdmissionIntent::SourceAuthority {
            preimage: Box::new(preimage),
            resolve: true,
        }),
    };
    let activity = || {
        (
            provider.opens.load(Ordering::SeqCst),
            provider.reads.load(Ordering::SeqCst),
        )
    };
    let before = activity();
    let result = group
        .cold_receipt_admission(
            request,
            deadline,
            provider.clock.clone(),
            &actor,
            activation,
        )
        .await
        .unwrap();
    let (bounded, clock, _) = result.finish_timing(deadline).unwrap();
    let after = activity();
    assert_eq!(after.0, before.0 + 1);
    assert!(after.1 > before.1);
    original.archive_evidence = Some(result.evidence.unwrap());

    let mut cert = actor.clone();
    cert.certificate_sha256[0] ^= 1;
    let mut enrollment = actor.clone();
    enrollment.enrollment_revision += 1;
    let mut digest = actor.clone();
    digest.enrollment_sha256[0] ^= 1;
    let mut process = actor.clone();
    process.permanent_process_sha256[0] ^= 1;
    let mut route = actor.clone();
    route.registry_route.directory_revision += 1;
    for (field, previous, version) in [
        ("certificate", cert, activation),
        ("enrollment revision", enrollment, activation),
        ("enrollment digest", digest, activation),
        ("permanent process", process, activation),
        ("registry route", route, activation),
        ("archive activation", actor.clone(), activation + 1),
        ("unchanged", actor.clone(), activation),
    ] {
        previous
            .commitment(ReceiptAdmissionPurpose::SourceAuthorityResolve)
            .unwrap();
        let caller = || SourceCaller::resume(certificate, previous.clone(), version);
        let resolved =
            authority::resolve(&raft, original.clone(), caller(), bounded, clock.clone()).await;
        // The archived operation can replay, but this preflight never submits
        // a new command or extends the original proposal deadline.
        let prepared = authority::prepare(
            &raft,
            SourceMutation::Command(original.clone()),
            caller(),
            bounded,
            clock.clone(),
        )
        .await;
        let history = authority::read_source_sql_session(
            &raft,
            original.route.clone(),
            read.clone(),
            original.archive_evidence.clone(),
            caller(),
            bounded,
            clock.clone(),
        )
        .await;
        assert_eq!(
            activity(),
            after,
            "reselection must not reopen the provider"
        );
        if previous == actor && version == activation {
            let (
                SourceAuthorityResolved::Status(SourceAuthorityStatus::Receipt(receipt)),
                publication,
            ) = resolved.unwrap()
            else {
                panic!("exact source status replay required")
            };
            publication.check(clock.as_ref()).unwrap();
            let (SourceAuthorityPrepared::Known(replayed), publication) = prepared.unwrap() else {
                panic!("exact source mutation replay required")
            };
            publication.check(clock.as_ref()).unwrap();
            assert_eq!(replayed, receipt);
            Box::pin(replay_window(group, &original, &receipt, caller)).await;
            assert!(matches!(
                history.unwrap(),
                SourceSqlSessionReadOutcome::Selected(
                    SelectedSqlSessionObservation::Observed { .. }
                )
            ));
        } else {
            assert!(
                matches!(resolved, Err(ReadFailure::PermissionDenied)),
                "status accepted changed {field}"
            );
            assert!(
                matches!(prepared, Err(ReadFailure::PermissionDenied)),
                "mutation accepted changed {field}"
            );
            assert!(
                matches!(history, Err(ReadFailure::PermissionDenied)),
                "history accepted changed {field}"
            );
        }
    }
}

/// Recheck the actual hot record or the exact provider evidence on the last
/// ReadIndex. Advance only the status clock. The original operation deadline
/// is long past, but the SQL receipt still has one second of replay left.
pub(super) async fn replay_window(
    group: &RootGroup,
    original: &SourceAuthorityOriginal,
    receipt: &meta_protocol::source::publication::SourceAuthorityReceipt,
    caller: impl Fn() -> SourceCaller,
) {
    use meta_protocol::source::publication::SourceOutcome;
    let SourceOutcome::SqlSession { expires_at, .. } = &receipt.outcome else {
        panic!("expected SQL receipt")
    };
    let end = shift(*expires_at, 7 * 24 * 60 * 60);
    let start = shift(end, -1);
    let raft = group.qualification_raft();
    let deadline = ReadDeadline::start(start, shift(end, 3)).unwrap();
    let clock = Arc::new(ActualClock(Mutex::new(start)));
    let (SourceAuthorityResolved::Status(SourceAuthorityStatus::Receipt(found)), status) =
        authority::resolve(&raft, original.clone(), caller(), deadline, clock.clone())
            .await
            .unwrap()
    else {
        panic!("live history must resolve the original receipt")
    };
    assert_eq!(&found, receipt);
    let prepare = || {
        authority::prepare(
            &raft,
            SourceMutation::Command(original.clone()),
            caller(),
            deadline,
            clock.clone(),
        )
    };
    let (SourceAuthorityPrepared::Known(found), preflight) = prepare().await.unwrap() else {
        panic!("live preflight must retain the operation")
    };
    assert_eq!(&found, receipt);
    status.check(clock.as_ref()).unwrap();
    preflight.check(clock.as_ref()).unwrap();
    *clock.0.lock().unwrap() = end;
    assert!(deadline.check(end, Some(start)).is_ok());
    for proof in [status, preflight] {
        assert_eq!(
            proof.check(clock.as_ref()),
            Err(ReadFailure::DeadlineExceeded),
            "late SQL receipt published after the exclusive replay boundary"
        );
    }
    assert_eq!(
        authority::resolve(&raft, original.clone(), caller(), deadline, clock.clone())
            .await
            .err(),
        Some(ReadFailure::Unavailable),
        "expired history must not produce a receipt or a missing-operation result"
    );
    assert_eq!(
        prepare().await.err(),
        Some(ReadFailure::Unavailable),
        "expired history must not authorize reusing this operation id"
    );
}

/// Observe both original history lookups one second before the live recovery
/// floor ends. The request is live for four seconds and the active session
/// has long since expired. Only the selected recovery horizon bounds this cut.
pub(super) async fn history_floor(
    group: &RootGroup,
    db: &GroupDb,
    route: &MetaScopeRoute,
    read: &OriginalSqlSessionRead,
    certificate: [u8; 32],
) {
    use meta_protocol::{
        group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
        source::session::{SqlSessionReadIntent, SqlSessionReadPurpose, SqlSessionReceiptRead},
    };
    let generation = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let floor = GroupRecoveryFloor::decode(
        &db.read(
            Family::State,
            &group_recovery_floor_key(generation).unwrap(),
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap()
    .effective_deadline();
    let start = shift(floor, -1);
    let clock = Arc::new(ActualClock(Mutex::new(start)));
    let OriginalSqlSessionRead::Open(open) = read else {
        panic!("archived OPEN required");
    };
    let mut limits = Vec::new();
    for read in [
        SqlSessionReceiptRead::Open(open.clone()),
        SqlSessionReceiptRead::Assignment(SqlSessionReadIntent {
            owner: open.owner.clone(),
            session_id: [31; 16],
            purpose: SqlSessionReadPurpose::AssignmentReceipt {
                operation_id: b"cold-set".to_vec(),
            },
        }),
    ] {
        let deadline = ReadDeadline::start(start, shift(start, 4)).unwrap();
        let intent = match &read {
            SqlSessionReceiptRead::Open(open) => OriginalSqlSessionRead::Open(open.clone()),
            SqlSessionReceiptRead::Assignment(set) => OriginalSqlSessionRead::Known(set.clone()),
        };
        let SourceSqlSessionReadOutcome::Cold { publication, .. } =
            authority::read_source_sql_session(
                &group.qualification_raft(),
                route.clone(),
                intent,
                None,
                SourceCaller::initial(certificate),
                deadline,
                clock.clone(),
            )
            .await
            .unwrap()
        else {
            panic!("source history must require archive evidence");
        };
        let bounded = publication.continuation(clock.as_ref()).unwrap();
        assert_eq!(bounded.absolute_deadline(), floor);
        assert!(bounded.monotonic_end() < deadline.monotonic_end());
        assert_eq!(
            publication.check(&ActualClock(Mutex::new(floor))),
            Err(crate::replica::ReadFailure::DeadlineExceeded)
        );
        // The provider side must enforce its own selection even if its
        // incoming request would let it run beyond the floor.
        let request = ReceiptAdmissionRequest {
            route: route.clone(),
            user_certificate: certificate,
            intent: Arc::new(ReceiptAdmissionIntent::SourceAuthorityHistory { read }),
        };
        let selected = group
            .receipt_admission_selection(request, deadline, clock.clone())
            .await
            .unwrap();
        assert!(selected.archive.hot_receipt.is_none());
        assert_ne!(selected.archive.root.count, 0);
        limits.push(selected.expires_at);
    }
    assert_eq!(
        limits,
        [floor, floor],
        "cold history exceeded its selected floor"
    );
}
