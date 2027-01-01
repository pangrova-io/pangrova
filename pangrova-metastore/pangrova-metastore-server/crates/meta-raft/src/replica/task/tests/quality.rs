// SPDX-License-Identifier: Apache-2.0
//! Real child grant, parent work and tenant slot from the accepted-journal fixture.
use super::*;
use meta_protocol::task::window::QualityReadStage;

pub(in crate::replica) async fn exercise(
    f: &mut QualifiedExecutionFixture,
    db: &GroupDb,
    sm: &RaftReplica,
    child: &AnchorReceipt,
) {
    let owner = owner_fence(child);
    let identity = TaskWindowIdentity {
        execution_id: child.execution_id.clone(),
        window_id: QualityReadStage::Counts.window().to_vec(),
        attempt_number: 1,
    };
    let mut open = open_action(f, &owner, 1, 1, 1, 16);
    let TaskWindowAction::Open {
        roster_manifest, ..
    } = &mut open
    else {
        unreachable!()
    };
    roster_manifest.content_sha256 = [1; 32];
    let denied = |r: TypedResponse| {
        assert!(
            matches!(
                &r,
                TypedResponse::TaskWindowRejected {
                    reason: TaskWindowRejection::PermissionDenied,
                    ..
                }
            ),
            "{r:?}"
        )
    };
    for (i, name) in ["iceberg-read-output/v1", "table-free-output/v1", "other"]
        .iter()
        .enumerate()
    {
        denied(
            submit(
                f,
                db,
                sm,
                format!("forbidden-{i}").as_bytes(),
                task_identity(&child.execution_id, name),
                open.clone(),
                5,
                20,
            )
            .await,
        );
    }
    let accepted = submit(
        f,
        db,
        sm,
        b"counts-open",
        identity.clone(),
        open.clone(),
        5,
        20,
    )
    .await;
    assert!(!receipt(accepted).released);
    let attempt = [3; 16];
    denied(
        submit(
            f,
            db,
            sm,
            b"counts-write",
            identity.clone(),
            reserve_action(
                &owner,
                0,
                TaskWindowSinkContract::ExternalWrites,
                attempt,
                1,
            ),
            5,
            20,
        )
        .await,
    );
    let reserved = submit(
        f,
        db,
        sm,
        b"counts-reserve",
        identity.clone(),
        reserve_action(
            &owner,
            0,
            TaskWindowSinkContract::PureIdempotent,
            attempt,
            1,
        ),
        5,
        20,
    )
    .await;
    assert!(!receipt(reserved).released);
    let mut dispatch = dispatch_action(&owner, 0, 1, attempt);
    if let TaskWindowAction::Dispatch {
        worker_incarnation_sha256,
        ..
    } = &mut dispatch
    {
        *worker_incarnation_sha256 = [2; 32];
    }
    let issued = submit(
        f,
        db,
        sm,
        b"counts-dispatch",
        identity.clone(),
        dispatch,
        5,
        20,
    )
    .await;
    assert!(!receipt(issued).released);
    let complete = complete_action(
        &identity,
        &owner,
        0,
        1,
        attempt,
        TaskWindowOutcome::Finished,
        interval(0, 0),
        TaskWindowDrainState::Drained,
        Some(1),
        Some(manifest("task-window/counts-out")),
    );
    let result = submit(
        f,
        db,
        sm,
        b"counts-complete",
        identity.clone(),
        complete,
        5,
        20,
    )
    .await;
    assert!(receipt(result).released);
    let samples = TaskWindowIdentity {
        window_id: QualityReadStage::Samples.window().to_vec(),
        ..identity
    };
    denied(submit(f, db, sm, b"same-child", samples, open, 5, 20).await);
}
