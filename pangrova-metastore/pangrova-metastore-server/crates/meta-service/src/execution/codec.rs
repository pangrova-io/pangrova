//! Strict original typed ExecutionOwner wire mapping. No authenticated role
//! or new fence can be supplied by a request; the persisted intent is exact.
use crate::{
    codec::{invalid, require_sha256_bytes, required, route, time, wire_time},
    registry::{fence, wire_coordinator_fence},
    transport::{
        LARGE_WIRE_BYTES as BULK_REPLY_BYTES, ORDINARY_WIRE_BYTES as ORDINARY_REPLY_BYTES,
    },
};
use meta_protocol::{
    command::{AnchorReceipt, MetaScopeRoute},
    execution::owner::{
        CoordinatorWork, ExecutionAction, ExecutionOwnerIntent, ExecutionOwnerOutcome,
        ExecutionOwnerReceipt, ExecutionOwnerRejection, ExpectedExecution, ScheduledQualityCursor,
    },
    rpc as wire,
    state::AnchorState,
};
use meta_raft::replica::ReadFailure;
use prost::Message;
use tonic::Status;
fn table_uuid(bytes: Vec<u8>) -> Result<[u8; 16], Status> {
    let value: [u8; 16] = bytes.try_into().map_err(|_| invalid("maintenance UUID"))?;
    if value == [0; 16] {
        return Err(invalid("nil maintenance UUID"));
    }
    Ok(value)
}
pub(super) fn lookup(
    raw: i32,
    table_id: Vec<u8>,
) -> Result<meta_protocol::execution::owner::LeadershipPurpose, Status> {
    if raw == wire::LeadershipPurpose::TableMaintenance as i32 {
        return meta_protocol::execution::owner::LeadershipPurpose::table_lookup(table_uuid(
            table_id,
        )?)
        .map_err(|_| invalid("maintenance table"));
    }
    if !table_id.is_empty() {
        return Err(invalid("foreign maintenance scope"));
    }
    purpose(raw, None)
}
pub(super) fn purpose(
    raw: i32,
    table: Option<wire::TableMaintenanceTarget>,
) -> Result<meta_protocol::execution::owner::LeadershipPurpose, Status> {
    if raw == wire::LeadershipPurpose::TableMaintenance as i32 {
        let target = required(table, "maintenance table")?;
        return Ok(
            meta_protocol::execution::owner::LeadershipPurpose::TableMaintenance {
                table_id: table_uuid(target.table_id)?,
                attempt_id: table_uuid(target.attempt_id)?,
            },
        );
    }
    if table.is_some() {
        return Err(invalid("foreign table target"));
    }
    meta_protocol::execution::owner::LeadershipPurpose::decode(
        u8::try_from(raw).map_err(|_| invalid("leadership purpose"))?,
    )
    .map_err(|_| invalid("leadership purpose"))
}
pub(super) fn leadership_term(
    term: meta_protocol::execution::owner::LeadershipTerm,
) -> wire::LeadershipTerm {
    wire::LeadershipTerm {
        purpose: i32::from(term.purpose.number()),
        table: match term.purpose {
            meta_protocol::execution::owner::LeadershipPurpose::TableMaintenance {
                table_id,
                attempt_id,
            } => Some(wire::TableMaintenanceTarget {
                table_id: table_id.to_vec(),
                attempt_id: attempt_id.to_vec(),
            }),
            _ => None,
        },
        holder: Some(wire_coordinator_fence(term.holder)),
        acquired_at: Some(wire_time(term.acquired_at)),
        epoch: Some(term.epoch),
        expires_at: Some(wire_time(term.expires_at)),
        released: Some(term.released),
    }
}

fn old(v: Option<wire::ExecutionExpectedOwner>) -> Result<ExpectedExecution, Status> {
    let v = required(v, "expected old execution owner")?;
    Ok(ExpectedExecution {
        owner_id: v.owner_id,
        owner_incarnation: v.owner_incarnation,
        token: required(v.fencing_token, "old fencing token")?,
        version: required(v.version, "old owner version")?,
    })
}
pub(super) fn mutation(
    v: wire::ExecutionOwnerMutationRequest,
) -> Result<(MetaScopeRoute, ExecutionOwnerIntent, [u8; 32]), Status> {
    use wire::execution_owner_mutation_request::Action as A;
    let r = route(required(v.route, "execution owner route")?)?;
    if r.scope_id != meta_protocol::root::directory::EXECUTION_OWNER_SCOPE {
        return Err(invalid("execution owner scope"));
    }
    let action = match required(v.action, "exact execution action")? {
        A::CloseExpiredScheduledQuality(v) => ExecutionAction::CloseExpiredScheduledQuality {
            maintenance_epoch: required(v.maintenance_epoch, "maintenance epoch")?,
            after: v
                .after
                .map(|cursor| -> Result<_, Status> {
                    Ok(ScheduledQualityCursor {
                        eligible_after: time(required(
                            cursor.eligible_after,
                            "scheduled quality cursor time",
                        )?)?,
                        execution_id: cursor.execution_id,
                    })
                })
                .transpose()?,
        },
        A::AcquireLeadership(v) => ExecutionAction::AcquireLeadership {
            purpose: purpose(v.purpose, v.table)?,
            lease_millis: required(v.lease_millis, "maintenance lease")?,
        },
        A::RenewLeadership(v) => ExecutionAction::RenewLeadership {
            purpose: purpose(v.purpose, v.table)?,
            epoch: required(v.epoch, "maintenance epoch")?,
            lease_millis: required(v.lease_millis, "maintenance lease")?,
        },
        A::ReleaseLeadership(v) => ExecutionAction::ReleaseLeadership {
            purpose: purpose(v.purpose, v.table)?,
            epoch: required(v.epoch, "maintenance epoch")?,
        },
        A::AcquireQualityRead(v) => ExecutionAction::AcquireQualityRead {
            parent_execution_id: v.parent_execution_id,
            parent_fencing_token: required(v.parent_fencing_token, "quality parent fencing token")?,
            tenant_id: v.tenant_id,
            lease_millis: required(v.lease_millis, "quality read lease")?,
        },
        A::AcquireFresh(v) => {
            let lease_millis = required(v.lease_millis, "execution lease")?;
            match v.tenant_permit {
                Some(permit) => ExecutionAction::AcquireTenant {
                    lease_millis,
                    tenant_id: permit.tenant_id,
                    max_concurrent_queries: required(
                        permit.max_concurrent_queries,
                        "tenant query limit",
                    )?,
                },
                None => ExecutionAction::AcquireFresh { lease_millis },
            }
        }
        A::ReserveCoordinatorWork(v) => ExecutionAction::ReserveCoordinatorWork {
            old: old(v.expected)?,
            domain_id: v.domain_id,
        },
        A::ExitCoordinatorWork(v) => ExecutionAction::ExitCoordinatorWork {
            old: old(v.expected)?,
            domain_id: v.domain_id,
        },
        A::RecoverCoordinatorWork(v) => ExecutionAction::RecoverCoordinatorWork {
            old: old(v.expected)?,
            domain_id: v.domain_id,
            reservation_operation_id: v.reservation_operation_id,
        },
        A::RetireOwner(v) => ExecutionAction::Retire {
            old: old(v.expected)?,
        },
        A::SealShuffle(v) => ExecutionAction::SealShuffle {
            old: old(v.expected)?,
        },
        A::ReplaceExpired(v) => ExecutionAction::ReplaceExpired {
            old: old(v.expected)?,
            lease_millis: required(v.lease_millis, "execution lease")?,
        },
        A::YieldOwner(v) => ExecutionAction::Yield {
            old: old(v.expected)?,
        },
        A::RenewOwned(v) => ExecutionAction::RenewOwned {
            lease_millis: required(v.lease_millis, "execution lease")?,
        },
        A::YieldOwned(_) => ExecutionAction::YieldOwned,
        A::ClaimExpired(v) => ExecutionAction::ClaimExpired {
            lease_millis: required(v.lease_millis, "execution lease")?,
            max_batch: required(v.max_batch, "claim batch")?,
        },
    };
    let intent = ExecutionOwnerIntent {
        operation_id: v.operation_id,
        execution_id: v.execution_id,
        owner: fence(required(v.owner, "current Coordinator fence")?)?,
        absolute_deadline: time(required(v.absolute_deadline, "original deadline")?)?,
        action,
    };
    let digest = require_sha256_bytes(v.intent_sha256)?;
    if intent
        .digest()
        .map_err(|_| invalid("invalid exact execution intent"))?
        != digest
    {
        return Err(invalid("execution intent digest mismatch"));
    }
    Ok((r, intent, digest))
}
// Exact resolution and current ownership must expose the same parent identity.
pub(super) fn ownership(state: AnchorState) -> wire::PersistedExecutionOwnership {
    wire::PersistedExecutionOwnership {
        anchor: Some(anchor(state.anchor)),
        version: Some(state.version),
        recovery_drain_state: Some(state.recovery_drain_state.into()),
        retired: Some(state.retired),
        coordinator_work: state.coordinator_work.map(coordinator_work),
        quality_parent: state.quality_parent.map(|(execution_id, token)| {
            wire::ExecutionQualityParent {
                execution_id,
                fencing_token: Some(token),
            }
        }),
        query_tenant: state.query_tenant,
    }
}

fn coordinator_work(work: CoordinatorWork) -> wire::ExecutionCoordinatorWork {
    wire::ExecutionCoordinatorWork {
        token: Some(work.token),
        domain_id: work.domain_id,
        incarnation_id: work.incarnation_id,
        exited: Some(work.exited),
    }
}

pub(super) fn anchor(a: AnchorReceipt) -> wire::CurrentExecutionAnchor {
    wire::CurrentExecutionAnchor {
        execution_id: a.execution_id,
        owner_id: a.owner_id,
        owner_incarnation: a.owner_incarnation,
        fencing_token: Some(a.fencing_token),
        acquired_at: Some(wire_time(a.acquired_at)),
        expires_at: Some(wire_time(a.expires_at)),
    }
}
pub(super) fn quality_cursor(cursor: ScheduledQualityCursor) -> wire::ScheduledQualityCursor {
    wire::ScheduledQualityCursor {
        eligible_after: Some(wire_time(cursor.eligible_after)),
        execution_id: cursor.execution_id,
    }
}

pub(super) fn receipt(
    v: ExecutionOwnerReceipt,
    check_publication: impl FnOnce() -> Result<(), ReadFailure>,
) -> Result<wire::ExecutionOwnerMutationReceipt, ReadFailure> {
    let bulk = matches!(
        &v.outcome,
        ExecutionOwnerOutcome::RenewedOwned { .. } | ExecutionOwnerOutcome::ClaimedExpired { .. }
    );
    // Signed original canonical receipt bound guaranteed by scope admission
    // before Apply. Type-specific protobuf guard additionally verifies the
    // exact response including its outer oneof frame (max 8 bytes).
    if v.encode(1024 * 1024).is_err() {
        return Err(ReadFailure::Unavailable);
    }
    let publication_revision = match &v.outcome {
        ExecutionOwnerOutcome::Anchor { publication_revision, .. } => *publication_revision,
        _ => None,
    };
    use wire::execution_owner_mutation_receipt::Outcome;
    let outcome = match v.outcome {
        ExecutionOwnerOutcome::ShuffleSealed { has_scope } => {
            Outcome::ShuffleSealed(wire::ExecutionShuffleSealed {
                has_scope: Some(has_scope),
            })
        }
        ExecutionOwnerOutcome::ScheduledQuality { closed, next } => {
            Outcome::ScheduledQuality(wire::ScheduledQualityPage {
                closed: closed.map(|event| wire::ClosedScheduledQuality {
                    execution_id: event.execution_id,
                    event_id: event.event_id.to_vec(),
                    draft_sha256: event.draft_sha256.to_vec(),
                    verified_revision: Some(event.verified_revision),
                }),
                next: next.map(quality_cursor),
            })
        }
        ExecutionOwnerOutcome::Leadership { term } => Outcome::Leadership(leadership_term(term)),
        ExecutionOwnerOutcome::Anchor {
            anchor,
            anchor_version,
            recovery_drain_state,
            retired,
            coordinator_work,
            quality_parent,
            query_tenant,
            ..
        } => Outcome::Anchor(ownership(AnchorState {
            anchor,
            version: anchor_version,
            shuffle_sealed: false,
            recovery_drain_state,
            retired,
            coordinator_work,
            quality_parent,
            query_tenant,
            publication_revision,
        })),
        ExecutionOwnerOutcome::RenewedOwned { anchors } => {
            Outcome::RenewedOwned(wire::ExecutionRenewedOwned {
                anchors: anchors.into_iter().map(anchor).collect(),
            })
        }
        ExecutionOwnerOutcome::OwnedLeaseCapacity => {
            Outcome::OwnedLeaseCapacity(wire::ExecutionOwnedLeaseCapacity {})
        }
        ExecutionOwnerOutcome::YieldedOwned { count } => {
            Outcome::YieldedOwned(wire::ExecutionYieldedOwned { count: Some(count) })
        }
        ExecutionOwnerOutcome::ClaimedExpired { anchors } => {
            Outcome::ClaimedExpired(wire::ExecutionClaimedExpired {
                anchors: anchors.into_iter().map(anchor).collect(),
            })
        }
    };
    let wire = wire::ExecutionOwnerMutationReceipt {
        operation_id: v.operation_id,
        intent_sha256: v.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(v.absolute_deadline)),
        applied_revision: Some(v.applied_revision),
        publication_revision,
        owner: Some(wire_coordinator_fence(v.owner)),
        outcome: Some(outcome),
    };
    let bound = if bulk {
        BULK_REPLY_BYTES
    } else {
        ORDINARY_REPLY_BYTES
    };
    if wire.encoded_len().checked_add(8).is_none_or(|v| v > bound) {
        return Err(ReadFailure::Unavailable);
    }
    check_publication()?;
    Ok(wire)
}
pub(super) fn rejection(v: ExecutionOwnerRejection) -> wire::ExecutionOwnerRejected {
    use wire::execution_owner_rejected::Reason as R;
    wire::ExecutionOwnerRejected {
        reason: match v {
            ExecutionOwnerRejection::PermissionDenied => R::PermissionDenied,
            ExecutionOwnerRejection::StaleRoute => R::StaleRoute,
            ExecutionOwnerRejection::ClockRegression => R::ClockRegression,
            ExecutionOwnerRejection::Conflict => R::Conflict,
            ExecutionOwnerRejection::Protected => R::Protected,
            ExecutionOwnerRejection::Capacity => R::Capacity,
            ExecutionOwnerRejection::TenantCapacity => R::TenantCapacity,
        } as i32,
    }
}
pub(super) fn unavailable(v: ReadFailure) -> wire::CurrentAnchorUnavailable {
    use wire::current_anchor_unavailable::Reason as R;
    wire::CurrentAnchorUnavailable {
        reason: match v {
            ReadFailure::NoQuorum => R::NoQuorum,
            ReadFailure::Unavailable => R::Unavailable,
            ReadFailure::StaleRoute => R::StaleRoute,
            ReadFailure::PermissionDenied => R::PermissionDenied,
            ReadFailure::DeadlineExceeded => R::DeadlineExceeded,
        } as i32,
    }
}

#[cfg(test)]
mod quality;

#[cfg(test)]
#[test]
fn shuffle_seal_requires_the_original_execution_and_publishes_explicit_scope_presence() {
    use crate::codec::wire_route;
    use meta_protocol::{
        command::InstantValue,
        coordinator::{CoordinatorFence, CoordinatorIdentity},
        root::directory::EXECUTION_OWNER_SCOPE,
    };
    use wire::{execution_owner_mutation_receipt::Outcome, execution_owner_mutation_request::Action};

    let owner = CoordinatorFence {
        identity: CoordinatorIdentity {
            coordinator_id: "owner".into(),
            incarnation: "inc".into(),
        },
        generation: 2,
        token: 5,
    };
    let intent = ExecutionOwnerIntent {
        operation_id: b"shuffle-seal".to_vec(),
        execution_id: "execution".into(),
        owner: owner.clone(),
        absolute_deadline: InstantValue {
            epoch_second: 1_800_000_000,
            nano: 0,
        },
        action: ExecutionAction::SealShuffle {
            old: ExpectedExecution {
                owner_id: owner.identity.coordinator_id.clone(),
                owner_incarnation: owner.identity.incarnation.clone(),
                token: 7,
                version: 3,
            },
        },
    };
    let request = |expected| wire::ExecutionOwnerMutationRequest {
        route: Some(wire_route(MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 23,
            authority_epoch: 11,
        })),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.execution_id.clone(),
        owner: Some(wire_coordinator_fence(owner.clone())),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256: intent.digest().unwrap().to_vec(),
        action: Some(Action::SealShuffle(wire::ExecutionSealShuffle { expected })),
    };
    let mut expected = wire::ExecutionExpectedOwner {
        owner_id: owner.identity.coordinator_id.clone(),
        owner_incarnation: owner.identity.incarnation.clone(),
        fencing_token: Some(7),
        version: Some(3),
    };
    let raw = request(Some(expected.clone())).encode_to_vec();
    let (_, decoded, digest) =
        mutation(wire::ExecutionOwnerMutationRequest::decode(raw.as_slice()).unwrap()).unwrap();
    assert_eq!(decoded, intent);
    assert!(mutation(request(None)).is_err());
    expected.fencing_token = Some(8);
    assert!(mutation(request(Some(expected))).is_err());
    for has_scope in [false, true] {
        let original = ExecutionOwnerReceipt {
            operation_id: intent.operation_id.clone(),
            intent_sha256: digest,
            absolute_deadline: intent.absolute_deadline,
            applied_revision: 12,
            owner: owner.clone(),
            outcome: ExecutionOwnerOutcome::ShuffleSealed { has_scope },
        };
        let reply = receipt(original, || Ok(())).unwrap().encode_to_vec();
        let reply = wire::ExecutionOwnerMutationReceipt::decode(reply.as_slice()).unwrap();
        assert_eq!(reply.publication_revision, None);
        assert_eq!(
            reply.outcome,
            Some(Outcome::ShuffleSealed(wire::ExecutionShuffleSealed {
                has_scope: Some(has_scope),
            }))
        );
    }
}

#[cfg(test)]
mod bulk_wire_tests {
    use super::*;
    use meta_protocol::{
        command::InstantValue,
        coordinator::{CoordinatorFence, CoordinatorIdentity},
    };
    #[test]
    fn original_canonical_bulk_always_has_bounded_real_mutate_and_resolve_reply() {
        let owner = CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "界".repeat(128),
                incarnation: "é".repeat(64),
            },
            generation: u64::MAX,
            token: i64::MAX,
        };
        let t = InstantValue {
            epoch_second: 1_800_000_000,
            nano: 999_999_000,
        };
        let expires = InstantValue {
            epoch_second: 1_800_000_001,
            nano: 999_999_000,
        };
        let anchors = (0..500)
            .map(|i| AnchorReceipt {
                execution_id: format!("{i:04}{}", "🟢".repeat(124)),
                owner_id: owner.identity.coordinator_id.clone(),
                owner_incarnation: owner.identity.incarnation.clone(),
                fencing_token: i64::MAX - i as i64,
                acquired_at: t,
                expires_at: expires,
            })
            .collect::<Vec<_>>();
        let r = ExecutionOwnerReceipt {
            operation_id: vec![7; 128],
            intent_sha256: [4; 32],
            absolute_deadline: expires,
            applied_revision: u64::MAX,
            owner: owner.clone(),
            outcome: ExecutionOwnerOutcome::RenewedOwned {
                anchors: anchors.clone(),
            },
        };
        let raw = r.encode(1024 * 1024).unwrap();
        let overhead = meta_protocol::storage::max_encoded_envelope_bytes(0).unwrap();
        let exact = raw.len() - overhead;
        assert!(r.encode(exact).is_ok());
        assert!(r.encode(exact - 1).is_err());
        use meta_raft::replica::{check_publication, ReadDeadline, TrustedReadClock};
        struct Clock(InstantValue);
        impl TrustedReadClock for Clock {
            fn now(&self) -> std::io::Result<InstantValue> {
                Ok(self.0)
            }
        }
        let limit = InstantValue {
            epoch_second: t.epoch_second + 4,
            ..t
        };
        let status = ReadDeadline::start(t, limit).unwrap();
        let publish =
            |value, now| receipt(value, || check_publication(status, &Clock(now), t, expires));
        // A late receipt cannot be returned under an expired Coordinator
        // lease. A mutation must still distinguish that from a rejection.
        let expired = publish(r.clone(), expires).unwrap_err();
        assert_eq!(expired, ReadFailure::PermissionDenied);
        assert_eq!(
            super::super::post_commit_failure(expired),
            ReadFailure::Unavailable
        );
        assert_eq!(
            super::super::post_commit_failure(publish(r.clone(), limit).unwrap_err()),
            ReadFailure::DeadlineExceeded
        );
        let result = publish(r, t).unwrap();
        let mutation = wire::ExecutionOwnerMutationResponse {
            result: Some(wire::execution_owner_mutation_response::Result::Receipt(
                result.clone(),
            )),
        };
        let resolve = wire::ResolveExecutionOwnerResponse {
            result: Some(wire::resolve_execution_owner_response::Result::Receipt(
                result,
            )),
        };
        assert!(mutation.encoded_len() > ORDINARY_REPLY_BYTES);
        assert!(
            mutation.encoded_len() <= 4 * exact + 4096
                && mutation.encoded_len() <= BULK_REPLY_BYTES
        );
        assert!(
            resolve.encoded_len() <= 4 * exact + 4096 && resolve.encoded_len() <= BULK_REPLY_BYTES
        );
        let one = ExecutionOwnerReceipt {
            operation_id: vec![7; 128],
            intent_sha256: [4; 32],
            absolute_deadline: expires,
            applied_revision: u64::MAX,
            owner,
            outcome: ExecutionOwnerOutcome::Anchor {
                anchor: anchors[0].clone(),
                quality_parent: None,
                query_tenant: Some("tenant".into()),
                publication_revision: None,
                coordinator_work: Some(CoordinatorWork {
                    token: anchors[0].fencing_token,
                    domain_id: "12345678-1234-4234-9234-123456789abc".into(),
                    incarnation_id: anchors[0].owner_incarnation.clone(),
                    exited: true,
                }),
                anchor_version: i64::MAX,
                recovery_drain_state: 2,
                retired: false,
            },
        };
        assert!(publish(one, t).unwrap().encoded_len() + 8 <= ORDINARY_REPLY_BYTES);
    }
}
