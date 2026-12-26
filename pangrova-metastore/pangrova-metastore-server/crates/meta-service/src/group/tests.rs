use super::reply::{Expected, State, observation};
use crate::codec::{wire_log, wire_time};
use meta_protocol::{
    command_model::InstantValue,
    group_provision_model::{RootGroupOutcome, RootGroupReceipt, RootGroupReceiptBinding},
    rpc as wire,
    storage_model::PersistedLogId,
};
use std::io::ErrorKind;

fn at(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 2,
        node_id: 3,
        index,
    }
}
fn time(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn expected() -> Expected {
    Expected {
        operation_id: vec![1],
        intent_sha256: [2; 32],
        absolute_deadline: time(4),
        group_id: vec![5],
        binding: RootGroupReceiptBinding {
            outcome: RootGroupOutcome::Refreshed,
            commitment_sha256: [6; 32],
            created: Some(at(8)),
        },
    }
}
fn receipt() -> wire::RootGroupMutationReceipt {
    wire::RootGroupMutationReceipt {
        operation_id: vec![1],
        intent_sha256: vec![2; 32],
        original_deadline: Some(wire_time(time(4))),
        group_id: vec![5],
        commitment_sha256: vec![6; 32],
        created: Some(wire_log(at(8))),
        changed: Some(wire_log(at(11))),
        outcome: 2,
    }
}
#[test]
fn refresh_receipt_binds_the_original_even_after_its_deadline() {
    let bytes = expected().receipt(receipt()).unwrap();
    let r = RootGroupReceipt::decode(&bytes, 512).unwrap();
    assert_eq!(r.outcome, RootGroupOutcome::Refreshed);
    assert_eq!(r.changed, at(11));
    for bad in [
        wire::RootGroupMutationReceipt {
            operation_id: vec![9],
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            intent_sha256: vec![7; 32],
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            original_deadline: Some(wire_time(time(8))),
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            group_id: vec![8],
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            commitment_sha256: vec![7; 32],
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            created: Some(wire_log(at(7))),
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            changed: Some(wire_log(at(8))),
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            changed: Some(wire_log(PersistedLogId { term: 1, ..at(13) })),
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            outcome: 3,
            ..receipt()
        },
        wire::RootGroupMutationReceipt {
            outcome: 37,
            ..receipt()
        },
    ] {
        assert_eq!(
            expected().receipt(bad).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
}

#[test]
fn missing_is_a_bound_observation_and_never_a_receipt() {
    let mut missing = wire::RootRecoveryOperationMissing {
        operation_id: vec![1],
        intent_sha256: vec![2; 32],
        applied: Some(wire_log(at(11))),
    };
    assert_eq!(
        expected().missing(missing.clone()).kind(),
        ErrorKind::NotFound
    );
    missing.intent_sha256.clear();
    assert_eq!(
        expected().missing(missing.clone()).kind(),
        ErrorKind::InvalidData
    );
    missing.intent_sha256 = vec![2; 32];
    missing.applied = Some(wire_log(at(0)));
    assert_eq!(expected().missing(missing).kind(), ErrorKind::InvalidData);
}

#[test]
fn status_validates_both_log_domains_and_preserves_expired_pending() {
    use wire::root_group_observation::State as S;
    let check = |state| {
        observation(
            vec![1],
            wire::RootGroupObservation {
                group_id: vec![1],
                applied: Some(wire_log(at(10))),
                observed_at: Some(wire_time(time(10))),
                state: Some(state),
            },
            time(11),
        )
    };
    let mut q = wire::RootGroupQualified {
        created: Some(wire_log(at(7))),
        activated: Some(wire_log(at(10))),
        initial_membership: Some(wire_log(PersistedLogId {
            term: 0,
            node_id: 19,
            index: 0,
        })),
        bootstrap_committed: Some(wire_log(PersistedLogId {
            term: 1,
            node_id: 19,
            index: 45,
        })),
        manifest_sha256: vec![2; 32],
        body_sha256: vec![3; 32],
        descriptor_sha256: vec![4; 32],
        proof_sha256: vec![5; 32],
    };
    assert!(matches!(
        check(S::Qualified(q.clone())).unwrap().state,
        State::Qualified { .. }
    ));
    q.activated = Some(wire_log(at(11)));
    assert!(check(S::Qualified(q.clone())).is_err());
    q.activated = Some(wire_log(at(10)));
    q.initial_membership = Some(wire_log(at(1)));
    assert!(check(S::Qualified(q)).is_err());
    let mut p = wire::RootGroupPending {
        created: Some(wire_log(at(7))),
        changed: Some(wire_log(at(7))),
        manifest_sha256: vec![1; 32],
        authorization_sha256: vec![1; 32],
        expires_at: Some(wire_time(time(8))),
    };
    assert!(matches!(
        check(S::Pending(p.clone())).unwrap().state,
        State::Pending { .. }
    ));
    p.authorization_sha256 = vec![2; 32];
    assert!(check(S::Pending(p)).is_err());
}

#[test]
fn an_observation_requires_a_canonical_trusted_timestamp_inside_the_read_deadline() {
    for observed in [
        InstantValue {
            epoch_second: 10,
            nano: 1,
        },
        time(11),
    ] {
        let result = observation(
            vec![1],
            wire::RootGroupObservation {
                group_id: vec![1],
                applied: Some(wire_log(at(10))),
                observed_at: Some(wire_time(observed)),
                state: Some(wire::root_group_observation::State::Absent(
                    wire::RootGroupKnownAbsent {},
                )),
            },
            time(11),
        );
        assert!(result.is_err());
    }
}
