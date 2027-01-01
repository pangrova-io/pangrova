//! Wire tests for the authenticated close page, including exact cursor and receipt fields.
use super::*;
use crate::codec::wire_route;
use meta_protocol::{
    command::InstantValue,
    coordinator::{CoordinatorFence, CoordinatorIdentity},
    execution::owner::ClosedScheduledQuality,
    root::directory::EXECUTION_OWNER_SCOPE,
};
use wire::{execution_owner_mutation_receipt::Outcome, execution_owner_mutation_request::Action};

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 123_456_000,
    }
}

fn cursor() -> ScheduledQualityCursor {
    ScheduledQualityCursor {
        eligible_after: at(1_800_000_000),
        execution_id: "quality-job".into(),
    }
}

fn original(after: Option<ScheduledQualityCursor>) -> ExecutionOwnerIntent {
    ExecutionOwnerIntent {
        operation_id: b"close-expired-quality".to_vec(),
        execution_id: String::new(),
        owner: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator-a".into(),
                incarnation: "inc-one".into(),
            },
            generation: 3,
            token: 7,
        },
        absolute_deadline: at(1_800_000_002),
        action: ExecutionAction::CloseExpiredScheduledQuality {
            maintenance_epoch: 11,
            after,
        },
    }
}

#[test]
fn exact_maintenance_term_and_cursor_are_part_of_the_original_intent() {
    for next in [None, Some(cursor())] {
        let expected = original(next.clone());
        let close = wire::ExecutionCloseExpiredScheduledQuality {
            maintenance_epoch: Some(11),
            after: next.map(|position| wire::ScheduledQualityCursor {
                eligible_after: Some(wire_time(position.eligible_after)),
                execution_id: position.execution_id,
            }),
        };
        let request = |action| wire::ExecutionOwnerMutationRequest {
            route: Some(wire_route(MetaScopeRoute {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"root".to_vec(),
                scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: 23,
                authority_epoch: 11,
            })),
            operation_id: expected.operation_id.clone(),
            execution_id: String::new(),
            owner: Some(wire_coordinator_fence(expected.owner.clone())),
            absolute_deadline: Some(wire_time(expected.absolute_deadline)),
            intent_sha256: expected.digest().unwrap().to_vec(),
            action: Some(Action::CloseExpiredScheduledQuality(action)),
        };
        let raw = request(close.clone()).encode_to_vec();
        let (_, decoded, digest) =
            mutation(wire::ExecutionOwnerMutationRequest::decode(raw.as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, expected);
        assert_eq!(digest, expected.digest().unwrap());
        for epoch in [None, Some(0), Some(12)] {
            let mut changed = close.clone();
            changed.maintenance_epoch = epoch;
            assert_eq!(
                mutation(request(changed)).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
        if let Some(after) = &close.after {
            let mut changed = close.clone();
            changed.after = None;
            assert!(mutation(request(changed)).is_err());
            for instant in [None, Some(wire_time(at(1_800_000_001)))] {
                let mut changed = close.clone();
                changed.after = Some(wire::ScheduledQualityCursor {
                    eligible_after: instant,
                    execution_id: after.execution_id.clone(),
                });
                assert!(mutation(request(changed)).is_err());
            }
        }
    }
}

#[test]
fn close_page_preserves_optional_evidence_and_checks_publication_deadline() {
    let intent = original(None);
    let event = ClosedScheduledQuality {
        execution_id: cursor().execution_id,
        event_id: [3; 16],
        draft_sha256: [4; 32],
        verified_revision: 18,
    };
    let empty = ExecutionOwnerReceipt {
        operation_id: intent.operation_id.clone(),
        intent_sha256: intent.digest().unwrap(),
        absolute_deadline: intent.absolute_deadline,
        applied_revision: 19,
        owner: intent.owner.clone(),
        outcome: ExecutionOwnerOutcome::ScheduledQuality {
            closed: None,
            next: None,
        },
    };
    assert_eq!(
        receipt(empty, || Ok(())).unwrap_err(),
        ReadFailure::Unavailable
    );
    for next in [None, Some(cursor())] {
        let closed = Some(event.clone());
        let expected = wire::ScheduledQualityPage {
            closed: closed.as_ref().map(|c| wire::ClosedScheduledQuality {
                execution_id: c.execution_id.clone(),
                event_id: vec![3; 16],
                draft_sha256: vec![4; 32],
                verified_revision: Some(18),
            }),
            next: next.as_ref().map(|position| wire::ScheduledQualityCursor {
                eligible_after: Some(wire_time(at(1_800_000_000))),
                execution_id: position.execution_id.clone(),
            }),
        };
        let value = ExecutionOwnerReceipt {
            operation_id: intent.operation_id.clone(),
            intent_sha256: intent.digest().unwrap(),
            absolute_deadline: intent.absolute_deadline,
            applied_revision: 19,
            owner: intent.owner.clone(),
            outcome: ExecutionOwnerOutcome::ScheduledQuality { closed, next },
        };
        assert_eq!(
            receipt(value.clone(), || Err(ReadFailure::DeadlineExceeded)).unwrap_err(),
            ReadFailure::DeadlineExceeded
        );
        let reply = receipt(value, || Ok(())).unwrap();
        assert_eq!(reply.outcome, Some(Outcome::ScheduledQuality(expected)));
        assert_eq!(reply.applied_revision, Some(19));
        assert_eq!(reply.operation_id, intent.operation_id);
    }
}

#[test]
fn child_mutate_and_resolve_bind_the_charged_parent_fence_and_tenant() {
    let child = wire::ExecutionAcquireQualityRead {
        parent_execution_id: "parent".into(),
        parent_fencing_token: Some(7),
        tenant_id: "租户a".into(),
        lease_millis: Some(5000),
    };
    let expected = ExecutionOwnerIntent {
        operation_id: b"op".to_vec(),
        execution_id: "execution".into(),
        owner: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator".into(),
                incarnation: "one".into(),
            },
            generation: 1,
            token: 1,
        },
        absolute_deadline: InstantValue {
            epoch_second: 30,
            nano: 0,
        },
        action: ExecutionAction::AcquireQualityRead {
            parent_execution_id: child.parent_execution_id.clone(),
            parent_fencing_token: 7,
            tenant_id: child.tenant_id.clone(),
            lease_millis: 5000,
        },
    };
    let request = |v| wire::ExecutionOwnerMutationRequest {
        route: Some(wire_route(MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 23,
            authority_epoch: 11,
        })),
        operation_id: expected.operation_id.clone(),
        execution_id: expected.execution_id.clone(),
        owner: Some(wire_coordinator_fence(expected.owner.clone())),
        absolute_deadline: Some(wire_time(expected.absolute_deadline)),
        intent_sha256: expected.digest().unwrap().to_vec(),
        action: Some(Action::AcquireQualityRead(v)),
    };
    let raw = request(child.clone()).encode_to_vec();
    let (_, decoded, digest) =
        mutation(wire::ExecutionOwnerMutationRequest::decode(raw.as_slice()).unwrap()).unwrap();
    assert_eq!(decoded, expected);
    assert_eq!(
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>(),
        "7a6c053de17175425aeec9b0aab9d0165db0dc002d912f4800c4445a24a3481d"
    );
    for bad in [
        wire::ExecutionAcquireQualityRead {
            parent_fencing_token: None,
            ..child.clone()
        },
        wire::ExecutionAcquireQualityRead {
            parent_fencing_token: Some(8),
            ..child.clone()
        },
        wire::ExecutionAcquireQualityRead {
            lease_millis: None,
            ..child.clone()
        },
        wire::ExecutionAcquireQualityRead {
            tenant_id: "other".into(),
            ..child.clone()
        },
        wire::ExecutionAcquireQualityRead {
            parent_execution_id: "other".into(),
            ..child.clone()
        },
    ] {
        assert_eq!(
            mutation(request(bad)).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
    let original = ExecutionOwnerReceipt {
        operation_id: expected.operation_id.clone(),
        intent_sha256: digest,
        absolute_deadline: expected.absolute_deadline,
        applied_revision: 9,
        owner: expected.owner.clone(),
        outcome: ExecutionOwnerOutcome::Anchor {
            anchor: AnchorReceipt {
                execution_id: expected.execution_id.clone(),
                owner_id: expected.owner.identity.coordinator_id.clone(),
                owner_incarnation: expected.owner.identity.incarnation.clone(),
                fencing_token: 9,
                acquired_at: at(10),
                expires_at: at(15),
            },
            anchor_version: 1,
            recovery_drain_state: 0,
            retired: false,
            coordinator_work: None,
            quality_parent: Some(("parent".into(), 7)),
            query_tenant: Some(child.tenant_id.clone()),
            publication_revision: Some(7),
        },
    };
    original.require_replay(&expected).unwrap();
    let response = receipt(original, || Ok(())).unwrap();
    assert_eq!(response.publication_revision, Some(7));
    let Some(Outcome::Anchor(value)) = response.outcome else {
        panic!("missing quality ownership");
    };
    assert_eq!(value.query_tenant, Some(child.tenant_id));
    assert_eq!(
        value.quality_parent,
        Some(wire::ExecutionQualityParent {
            execution_id: child.parent_execution_id,
            fencing_token: child.parent_fencing_token,
        })
    );
}
