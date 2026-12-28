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
