//! QueryJournal request bounds, exact domain fields and wire responses.
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    journal::command::{
        QueryJournalCommand, QueryJournalIntent, QueryJournalOutcome, QueryJournalReceipt,
    },
    journal::provider::QueryJournalProviderPolicy,
    rpc as wire,
    source::transport::SourceTransportActor,
    storage::PersistedLogId,
};
use meta_raft::replica::{
    QueryJournalAcceptanceSelector, QueryJournalOriginal, ReadFailure, SelectedJournalClaim,
};
use tonic::Status;
pub(super) fn failure(f: ReadFailure) -> wire::SourceAuthorityUnavailable {
    crate::error::source_authority_unavailable(f)
}
pub(super) fn hash(v: Vec<u8>) -> Result<[u8; 32], Status> {
    let h: [u8; 32] = v.try_into().map_err(|_| invalid("exact journal SHA"))?;
    if h == [0; 32] {
        return Err(invalid("zero journal SHA"));
    }
    Ok(h)
}
pub(super) fn acceptance_selector(
    query_id: Option<String>,
    audit_query_id: Option<String>,
    key: Vec<u8>,
    request: Vec<u8>,
) -> Result<QueryJournalAcceptanceSelector, Status> {
    let selector = match (query_id, audit_query_id) {
        (Some(id), None) => QueryJournalAcceptanceSelector::QueryId(id),
        (None, Some(id)) => QueryJournalAcceptanceSelector::TerminalAudit(id),
        (None, None) => {
            return Ok(QueryJournalAcceptanceSelector::Original {
                idempotency_key_sha256: hash(key)?,
                scoped_request_sha256: hash(request)?,
            });
        }
        (Some(_), Some(_)) => return Err(invalid("duplicate journal selector")),
    };
    if !key.is_empty() || !request.is_empty() || !selector.is_valid() {
        return Err(invalid("query journal requires one exact selector"));
    }
    Ok(selector)
}
pub(super) fn event(v: Vec<u8>) -> Result<[u8; 16], Status> {
    let id: [u8; 16] = v
        .try_into()
        .map_err(|_| invalid("exact journal event id"))?;
    if id == [0; 16] {
        return Err(invalid("zero journal event id"));
    }
    Ok(id)
}
pub(super) fn wire_actor(
    route: MetaScopeRoute,
    actor: SourceTransportActor,
    role: i32,
    applied: PersistedLogId,
    observed: InstantValue,
    expires: InstantValue,
) -> wire::CurrentSourceActorObservation {
    wire::CurrentSourceActorObservation {
        route: Some(wire_route(route)),
        root_route: Some(wire_route(actor.root_route)),
        registry_route: Some(wire_route(actor.registry_route)),
        applied: Some(wire_log(applied)),
        observed_at: Some(wire_time(observed)),
        expires_at: Some(wire_time(expires)),
        role,
        certificate_sha256: actor.certificate_sha256.to_vec(),
        enrollment_revision: Some(actor.enrollment_revision),
        enrollment_sha256: actor.enrollment_sha256.to_vec(),
        permanent_process_sha256: actor.permanent_process_sha256.to_vec(),
    }
}
pub(super) fn policy(
    v: QueryJournalProviderPolicy,
    sha: [u8; 32],
    acceptance: [u8; 32],
) -> wire::QueryJournalProviderPolicyObservation {
    wire::QueryJournalProviderPolicyObservation {
        provider: v.provider as i32,
        provider_scope_sha256: v.scope_sha256.to_vec(),
        exact_key_prefix: v.key_prefix,
        signer_sha256: v.signer_sha256.to_vec(),
        maximum_event_bytes: Some(v.maximum_event_bytes),
        provider_policy_sha256: sha.to_vec(),
        provider_acceptance_sha256: acceptance.to_vec(),
    }
}
pub(super) fn original_request(
    w: wire::QueryJournalMutationRequest,
) -> Result<QueryJournalOriginal, Status> {
    let route = route(required(w.route, "exact execution owner route")?)?;
    let intent = QueryJournalIntent::try_from(required(w.action, "exact original journal action")?)
        .map_err(|_| invalid("invalid journal intent envelope or canonical body"))?;
    let absolute_deadline = time(required(w.absolute_deadline, "original journal deadline")?)?;
    let intent_sha256 = hash(w.intent_sha256)?;
    if intent.operation_id().ok().as_ref() != Some(&w.operation_id)
        || QueryJournalCommand::intent_digest(&intent, absolute_deadline).ok()
            != Some(intent_sha256)
    {
        return Err(invalid("original journal digest/action mismatch"));
    }
    Ok(QueryJournalOriginal {
        route,
        intent,
        operation_id: w.operation_id,
        intent_sha256,
        absolute_deadline,
    })
}
pub(super) fn receipt(r: QueryJournalReceipt) -> wire::QueryJournalMutationReceipt {
    use wire::query_journal_mutation_receipt::Outcome;
    let outcome = match r.outcome {
        QueryJournalOutcome::Qualified {
            policy_sha256,
            acceptance_sha256,
        } => Outcome::Qualified(wire::QueryJournalQualifiedOutcome {
            scope_policy_sha256: policy_sha256.to_vec(),
            provider_acceptance_sha256: acceptance_sha256.to_vec(),
        }),
        QueryJournalOutcome::Progress {
            action,
            query_id,
            event_id,
            primary_sha256,
        } => Outcome::Progress(wire::QueryJournalProgressOutcome {
            action: action.into(),
            query_id,
            event_id: event_id.to_vec(),
            primary_sha256: primary_sha256.to_vec(),
        }),
    };
    wire::QueryJournalMutationReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        applied_revision: Some(r.applied_revision),
        outcome: Some(outcome),
    }
}
pub(super) fn frames(
    v: &SelectedJournalClaim,
) -> Result<
    (
        wire::QueryJournalAcceptedEvent,
        Option<wire::QueryJournalTerminalEvent>,
    ),
    ReadFailure,
> {
    let a = &v.accepted.acceptance;
    let accepted = wire::QueryJournalAcceptedEvent {
        event_id: a.accepted.event_id.to_vec(),
        timestamp_ms: Some(a.accepted.timestamp_ms),
        canonical_immutable_ref: v.accepted_frame.canonical_reference.clone(),
        original_event_acceptance_sha256: a.accepted.acceptance_sha256.to_vec(),
    };
    let terminal = match (&a.terminal, &v.terminal_frame) {
        (Some(t), Some(v)) => Some(wire::QueryJournalTerminalEvent {
            state: t.state as i32,
            event_id: t.event_id.to_vec(),
            timestamp_ms: Some(t.timestamp_ms),
            canonical_immutable_ref: v.canonical_reference.clone(),
        }),
        (None, None) => None,
        _ => return Err(ReadFailure::Unavailable),
    };
    Ok((accepted, terminal))
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        journal::{acceptance::JournalProviderActor, command::JournalEventSelector},
        root::directory::EXECUTION_OWNER_SCOPE,
    };
    use sha2::{Digest, Sha256};
    use wire::query_journal_mutation_request::Action;

    #[test]
    fn journal_history_is_exclusive_with_the_original_request_selector() {
        use QueryJournalAcceptanceSelector::{Original, QueryId, TerminalAudit};
        let audit = Some("query-1".to_string());
        assert_eq!(
            acceptance_selector(None, audit.clone(), vec![], vec![]).unwrap(),
            TerminalAudit("query-1".into())
        );
        assert!(acceptance_selector(audit.clone(), audit.clone(), vec![], vec![]).is_err());
        assert!(acceptance_selector(None, audit, vec![1; 32], vec![2; 32]).is_err());
        assert_eq!(
            acceptance_selector(Some("query-1".into()), None, vec![], vec![]).unwrap(),
            QueryId("query-1".into())
        );
        assert_eq!(
            acceptance_selector(None, None, vec![1; 32], vec![2; 32]).unwrap(),
            Original {
                idempotency_key_sha256: [1; 32],
                scoped_request_sha256: [2; 32]
            }
        );
        for bad in [
            "",
            " ",
            "q\0id",
            meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID,
            &"x".repeat(129),
        ] {
            assert!(acceptance_selector(Some(bad.into()), None, vec![], vec![]).is_err());
            assert!(acceptance_selector(None, Some(bad.into()), vec![], vec![]).is_err());
        }
        for (key, request) in [
            (vec![1; 32], vec![2; 32]),
            (vec![1; 32], vec![]),
            (vec![], vec![2; 32]),
            (vec![0; 32], vec![1; 31]),
        ] {
            assert!(acceptance_selector(Some("query-1".into()), None, key, request).is_err());
        }
        for (key, request) in [
            (vec![], vec![]),
            (vec![1; 32], vec![]),
            (vec![], vec![2; 32]),
            (vec![0; 32], vec![2; 32]),
            (vec![1; 32], vec![0; 32]),
            (vec![1; 31], vec![2; 32]),
            (vec![1; 32], vec![2; 33]),
        ] {
            assert!(acceptance_selector(None, None, key, request).is_err());
        }
    }

    #[test]
    fn journal_envelope_is_checked_even_when_the_domain_digest_is_valid() {
        let intent = QueryJournalIntent::Start {
            selector: JournalEventSelector {
                query_id: "query-1".into(),
                event_id: [1; 16],
                draft_sha256: [2; 32],
            },
            actor: JournalProviderActor {
                certificate_sha256: [3; 32],
                enrollment_revision: 4,
            },
            terminal: false,
        };
        let body = intent.encode_body().unwrap();
        let deadline = InstantValue {
            epoch_second: 200,
            nano: 0,
        };
        let envelope = wire::IntentEnvelope {
            schema_version: Some(1),
            kind: Some(u32::from(intent.tag())),
            intent_sha256: Some(Sha256::digest(&body).to_vec()),
            canonical_original_body: body,
        };
        let request = |value| wire::QueryJournalMutationRequest {
            route: Some(wire::ReadRoute {
                cluster_incarnation: vec![1],
                group_id: vec![2],
                scope_id: EXECUTION_OWNER_SCOPE.to_vec(),
                owner_epoch: Some(1),
                directory_revision: Some(1),
                authority_epoch: Some(1),
            }),
            operation_id: intent.operation_id().unwrap(),
            absolute_deadline: Some(wire_time(deadline)),
            intent_sha256: QueryJournalCommand::intent_digest(&intent, deadline)
                .unwrap()
                .to_vec(),
            action: Some(Action::Start(value)),
        };
        assert_eq!(
            original_request(request(envelope.clone())).unwrap().intent,
            intent
        );
        for invalid in [
            wire::IntentEnvelope {
                kind: Some(8),
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                schema_version: None,
                ..envelope.clone()
            },
            wire::IntentEnvelope {
                intent_sha256: Some(vec![0; 31]),
                ..envelope.clone()
            },
        ] {
            assert!(
                matches!(original_request(request(invalid)), Err(e) if e.code() == tonic::Code::InvalidArgument)
            );
        }
    }
}
