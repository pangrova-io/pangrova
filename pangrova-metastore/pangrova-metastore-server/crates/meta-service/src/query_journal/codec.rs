//! QueryJournal request bounds, exact domain fields and wire responses.
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    query_journal_command::{
        QueryJournalCommand, QueryJournalIntent, QueryJournalOutcome, QueryJournalReceipt,
    },
    query_journal_provider::QueryJournalProviderPolicy,
    rpc as wire,
    source_transport_model::SourceTransportActor,
    storage_model::PersistedLogId,
};
use meta_raft::state_machine::{
    query_journal_read::{QueryJournalOriginal, SelectedJournalClaim},
    ReadFailure,
};
use tonic::Status;
pub(super) fn failure(f: ReadFailure) -> wire::SourceAuthorityUnavailable {
    wire::SourceAuthorityUnavailable {
        reason: match f {
            ReadFailure::NoQuorum => 7,
            ReadFailure::StaleRoute => 1,
            ReadFailure::PermissionDenied => 2,
            ReadFailure::DeadlineExceeded => 8,
            ReadFailure::Unavailable => 10,
        },
    }
}
pub(super) fn hash(v: Vec<u8>) -> Result<[u8; 32], Status> {
    let h: [u8; 32] = v.try_into().map_err(|_| invalid("exact journal SHA"))?;
    if h == [0; 32] {
        return Err(invalid("zero journal SHA"));
    }
    Ok(h)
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
    use wire::query_journal_mutation_request::Action;
    let route = route(required(w.route, "exact execution owner route")?)?;
    let (tag, body) = match required(w.action, "exact original journal action")? {
        Action::QualifyProvider(v) => (1, v.canonical_original_body),
        Action::Reserve(v) => (2, v.canonical_original_body),
        Action::Start(v) => (3, v.canonical_original_body),
        Action::Ack(v) => (4, v.canonical_original_body),
        Action::Verify(v) => (5, v.canonical_original_body),
        Action::Commit(v) => (6, v.canonical_original_body),
        Action::ReserveTerminal(v) => (7, v.canonical_original_body),
        Action::StartTerminal(v) => (8, v.canonical_original_body),
        Action::AckTerminal(v) => (9, v.canonical_original_body),
        Action::VerifyTerminal(v) => (10, v.canonical_original_body),
        Action::CommitTerminal(v) => (11, v.canonical_original_body),
    };
    let intent =
        QueryJournalIntent::decode_body(&body).map_err(|_| invalid("canonical journal intent"))?;
    let absolute_deadline = time(required(w.absolute_deadline, "original journal deadline")?)?;
    let intent_sha256 = hash(w.intent_sha256)?;
    if intent.tag() != tag
        || intent.operation_id().ok().as_ref() != Some(&w.operation_id)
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
