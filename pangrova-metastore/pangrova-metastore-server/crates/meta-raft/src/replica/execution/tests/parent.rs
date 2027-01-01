// SPDX-License-Identifier: Apache-2.0
//! A child's charge is its parent's immutable tenant reservation. Neither a
//! late completion nor a drain-only successor may create a second charge.
use super::*;
use meta_protocol::{
    execution::{
        owner::{ExecutionOwnerRejection as Reject, ExpectedExecution},
        tenant::{quality_child_key, QualityChild, QuerySlot},
    },
    source::publication::DdlExecutionOwner,
};
use std::{future::Future, pin::Pin};

#[tokio::test]
async fn original_quality_child_is_exclusive_and_recovery_only_after_expiry() {
    Box::pin(run_original_query_journal(JournalScenario::Parent)).await;
}

fn grant(db: &GroupDb, id: &str) -> AnchorState {
    let key = state::authoritative_anchor_key(generation(db), id).unwrap();
    AnchorState::decode(&value(db, Family::State, &key))
        .unwrap()
        .1
}
fn expected(a: &AnchorState) -> ExpectedExecution {
    ExpectedExecution {
        owner_id: a.anchor.owner_id.clone(),
        owner_incarnation: a.anchor.owner_incarnation.clone(),
        token: a.anchor.fencing_token,
        version: a.version,
    }
}
fn acquire(id: &str, token: i64, tenant: &str) -> ExecutionAction {
    ExecutionAction::AcquireQualityRead {
        parent_execution_id: id.into(),
        parent_fencing_token: token,
        tenant_id: tenant.into(),
        lease_millis: 25_000,
    }
}
fn reject(r: TypedResponse, expect: Reject) {
    assert!(
        matches!(&r,TypedResponse::ExecutionOwnerRejected{reason,..} if *reason==expect),
        "{r:?}"
    );
}
fn committed(r: &TypedResponse) -> &ExecutionOwnerOutcome {
    let TypedResponse::ExecutionOwner(w) = r else {
        panic!("{r:?}")
    };
    &w.outcome
}

pub(super) struct Proof {
    parent: AnchorState,
    slot: Vec<u8>,
    child: AnchorState,
    original: Box<TypedResponse>,
}

pub(super) fn exercise<'a>(
    db: &'a GroupDb,
    sm: &'a mut RaftReplica,
    f: &'a mut QualifiedExecutionFixture,
    owner: &'a DdlExecutionOwner,
    tenant: &'a str,
) -> Pin<Box<impl Future<Output = Proof> + 'a>> {
    Box::pin(async move {
        let id = &owner.execution_id;
        let child = || acquire(id, owner.fence, tenant);
        reject(
            f.operation(db, sm, b"before-work", "first", child(), 5, 20)
                .await,
            Reject::PermissionDenied,
        );
        ddl::work(db, sm, f, owner).await;
        let parent = grant(db, id);
        let slot_key = QuerySlot::for_anchor(&parent)
            .unwrap()
            .key(generation(db))
            .unwrap();
        let slot = value(db, Family::Auxiliary, &slot_key);
        reject(
            f.operation(
                db,
                sm,
                b"wrong-fence",
                "first",
                acquire(id, owner.fence + 1, tenant),
                5,
                20,
            )
            .await,
            Reject::Conflict,
        );
        reject(
            f.operation(
                db,
                sm,
                b"cross-tenant",
                "first",
                acquire(id, owner.fence, "other"),
                5,
                20,
            )
            .await,
            Reject::PermissionDenied,
        );
        reject(
            f.operation(db, sm, b"past-parent", "first", child(), 5, 25)
                .await,
            Reject::PermissionDenied,
        );
        let r = f
            .operation(db, sm, b"first-read", "first", child(), 5, 20)
            .await;
        assert!(
            matches!(committed(&r),ExecutionOwnerOutcome::Anchor{quality_parent:Some((p,t)),query_tenant:Some(q),coordinator_work:None,anchor_version:1,..} if p==id && *t==owner.fence && q==tenant)
        );
        let first = grant(db, "first");
        assert_eq!(first.anchor.expires_at, time(&f.root, 30));
        assert!(first.anchor.fencing_token > owner.fence);
        assert!(QuerySlot::for_anchor(&first).is_none());
        assert_eq!(value(db, Family::Auxiliary, &slot_key), slot);
        reject(
            f.operation(
                db,
                sm,
                b"child-contender",
                "contender",
                ExecutionAction::AcquireTenant {
                    tenant_id: tenant.into(),
                    lease_millis: 20_000,
                    max_concurrent_queries: 1,
                },
                5,
                20,
            )
            .await,
            Reject::TenantCapacity,
        );
        reject(
            f.operation(db, sm, b"exclusive", "next", child(), 5, 20)
                .await,
            Reject::Conflict,
        );
        reject(
            f.operation(
                db,
                sm,
                b"nested",
                "next",
                acquire("first", first.anchor.fencing_token, tenant),
                5,
                20,
            )
            .await,
            Reject::PermissionDenied,
        );
        reject(
            f.operation(
                db,
                sm,
                b"work-child",
                "first",
                ExecutionAction::ReserveCoordinatorWork {
                    old: expected(&first),
                    domain_id: "12345678-1234-4234-9234-123456789abc".into(),
                },
                5,
                20,
            )
            .await,
            Reject::PermissionDenied,
        );
        Box::pin(crate::replica::task::tests::quality::exercise(
            f,
            db,
            sm,
            &first.anchor,
        ))
        .await;
        let retired = f
            .operation(
                db,
                sm,
                b"retire-first",
                "first",
                ExecutionAction::Retire {
                    old: expected(&first),
                },
                5,
                20,
            )
            .await;
        assert!(matches!(
            committed(&retired),
            ExecutionOwnerOutcome::Anchor {
                retired: true,
                quality_parent: Some(_),
                query_tenant: Some(_),
                ..
            }
        ));
        assert_eq!(grant(db, id), parent);
        assert_eq!(value(db, Family::Auxiliary, &slot_key), slot);
        let original = Box::new(
            f.operation(db, sm, b"next-read", "next", child(), 5, 20)
                .await,
        );
        assert!(matches!(
            committed(&original),
            ExecutionOwnerOutcome::Anchor {
                publication_revision: Some(0),
                ..
            }
        ));
        let next = grant(db, "next");
        assert!(next.anchor.fencing_token > first.anchor.fencing_token);
        let link = quality_child_key(generation(db), id).unwrap();
        assert_eq!(
            QualityChild::decode(&value(db, Family::Auxiliary, &link))
                .unwrap()
                .1,
            QualityChild::for_anchor(&next).unwrap()
        );
        assert_eq!(
            f.operation(db, sm, b"first-read", "first", child(), 5, 20)
                .await,
            r
        );
        assert!(grant(db, "first").retired);
        ddl::snapshot(sm, f).await;
        Proof {
            parent,
            slot,
            child: next,
            original,
        }
    })
}

pub(super) fn recover<'a>(
    db: &'a GroupDb,
    sm: &'a mut RaftReplica,
    f: &'a mut QualifiedExecutionFixture,
    mut standby: quality_recovery::Standby,
    proof: Proof,
) -> Pin<Box<impl Future<Output = ()> + 'a>> {
    Box::pin(async move {
        let Proof {
            parent,
            child,
            slot,
            original,
        } = proof;
        let id = &parent.anchor.execution_id;
        let tenant = parent.query_tenant.as_deref().unwrap();
        let replay = || acquire(id, parent.anchor.fencing_token, tenant);
        assert_eq!(
            f.operation(db, sm, b"next-read", "next", replay(), 6, 20)
                .await,
            *original
        );
        assert_eq!(grant(db, "next"), child);
        let key = QuerySlot::for_anchor(&parent)
            .unwrap()
            .key(generation(db))
            .unwrap();
        assert_eq!(value(db, Family::Auxiliary, &key), slot);
        let exit = f
            .operation(
                db,
                sm,
                b"exit-parent",
                id,
                ExecutionAction::ExitCoordinatorWork {
                    old: expected(&parent),
                    domain_id: parent.coordinator_work.as_ref().unwrap().domain_id.clone(),
                },
                6,
                20,
            )
            .await;
        committed(&exit);
        let exited = grant(db, id);
        reject(
            f.operation(
                db,
                sm,
                b"retire-parent",
                id,
                ExecutionAction::Retire {
                    old: expected(&exited),
                },
                6,
                20,
            )
            .await,
            Reject::Protected,
        );
        reject(
            f.operation(db, sm, b"post-exit", "after", replay(), 6, 20)
                .await,
            Reject::PermissionDenied,
        );
        let renew = f
            .operation(
                db,
                sm,
                b"late-renew",
                "",
                ExecutionAction::RenewOwned {
                    lease_millis: 25_000,
                },
                25,
                40,
            )
            .await;
        assert!(
            matches!(committed(&renew),ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.is_empty())
        );
        assert_eq!(grant(db, "next"), child);
        standby.switch(f);
        let claim = || ExecutionAction::ClaimExpired {
            max_batch: 2,
            lease_millis: 10_000,
        };
        let early = f
            .operation(db, sm, b"early-claim", "", claim(), 25, 40)
            .await;
        assert!(
            matches!(committed(&early),ExecutionOwnerOutcome::ClaimedExpired{anchors} if anchors.is_empty())
        );
        let changed = f.operation(db, sm, b"claim", "", claim(), 31, 40).await;
        assert!(
            matches!(committed(&changed),ExecutionOwnerOutcome::ClaimedExpired{anchors} if anchors.len()==1 && anchors[0].execution_id=="next")
        );
        let drain = grant(db, "next");
        assert_eq!(drain.recovery_drain_state, 1);
        assert_ne!(drain.anchor.owner_id, child.anchor.owner_id);
        assert!(drain.anchor.fencing_token > child.anchor.fencing_token);
        assert_eq!(drain.quality_parent, child.quality_parent);
        assert_eq!(grant(db, id), exited);
        ddl::snapshot(sm, f).await;
        let retire = f
            .operation(
                db,
                sm,
                b"retire-recovered",
                "next",
                ExecutionAction::Retire {
                    old: expected(&drain),
                },
                32,
                40,
            )
            .await;
        committed(&retire);
        assert!(grant(db, "next").retired);
        assert!(db
            .read(
                Family::Auxiliary,
                &quality_child_key(generation(db), id).unwrap()
            )
            .unwrap()
            .is_none());
        assert_eq!(
            value(
                db,
                Family::Auxiliary,
                &QuerySlot::for_anchor(&exited)
                    .unwrap()
                    .key(generation(db))
                    .unwrap()
            ),
            slot
        );
        ddl::snapshot(sm, f).await;
    })
}
