//! Authenticated acceptance claims and the deadlines of their redemption.
use super::codec::{hash, wire_actor};
use crate::{
    codec::{invalid, required, route, time, wire_log, wire_route, wire_time},
    transport::ReadCursorSeal,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    rpc as wire,
    source::session::SqlOwner,
    source::transport::SourceTransportActor,
    storage::PersistedLogId,
};
use meta_raft::replica::{
    DeadlineFailure, JournalClaimIdentity, JournalReadCut, QueryJournalAcceptanceReadIntent,
    QueryJournalAcceptanceSelector, QueryJournalAcceptedFrameIdentity, ReadDeadline, ReadFailure,
    SelectedJournalClaim, TrustedReadClock,
};
use tonic::Status;

pub(super) const DOMAIN: &[u8] = b"PANGROVA-META-QUERY-JOURNAL-ACCEPTED-FRAME-READ-V17\0";
fn log(v: wire::RaftLogId) -> Result<PersistedLogId, Status> {
    let id = crate::codec::log(v)?;
    if id.index == 0 {
        return Err(invalid("zero journal index"));
    }
    Ok(id)
}
fn claim_actor(
    value: wire::CurrentSourceActorObservation,
    expected_route: &MetaScopeRoute,
    role: i32,
    applied: PersistedLogId,
    observed: InstantValue,
    expires: InstantValue,
) -> Result<SourceTransportActor, Status> {
    if value.role != role
        || route(required(value.route, "claim actor target")?)? != *expected_route
        || log(required(value.applied, "claim actor cut")?)? != applied
        || time(required(value.observed_at, "claim actor observation")?)? != observed
        || time(required(value.expires_at, "claim actor expiry")?)? != expires
    {
        return Err(invalid("journal actor cut mismatch"));
    }
    Ok(SourceTransportActor {
        certificate_sha256: hash(value.certificate_sha256)?,
        enrollment_revision: required(value.enrollment_revision, "claim actor revision")?,
        enrollment_sha256: hash(value.enrollment_sha256)?,
        permanent_process_sha256: hash(value.permanent_process_sha256)?,
        root_route: route(required(value.root_route, "claim actor root")?)?,
        registry_route: route(required(value.registry_route, "claim actor registry")?)?,
    })
}
pub(super) fn make_claim(
    intent: &QueryJournalAcceptanceReadIntent,
    cut: &JournalReadCut<SelectedJournalClaim>,
) -> wire::QueryJournalAcceptedFrameClaim {
    let v = &cut.value;
    let identity = &v.accepted_frame.identity;
    let original = &v.accepted.acceptance;
    wire::QueryJournalAcceptedFrameClaim {
        source_route: Some(wire_route(intent.source_route.clone())),
        execution_route: Some(wire_route(intent.execution_route.clone())),
        applied: Some(wire_log(cut.applied)),
        observed_at: Some(wire_time(cut.observed)),
        expires_at: Some(wire_time(cut.expires)),
        tenant: original.subject.tenant.clone(),
        principal: original.subject.principal.clone(),
        query_id: identity.query_id.clone(),
        original_idempotency_key_sha256: original.idempotency_key_sha256.to_vec(),
        original_scoped_request_sha256: original.request_fingerprint.to_vec(),
        primary_revision: Some(identity.primary_revision),
        original_issuer: Some(wire_actor(
            intent.source_route.clone(),
            v.issuer.clone(),
            4,
            cut.applied,
            cut.observed,
            cut.expires,
        )),
        intended_provider: Some(wire_actor(
            intent.execution_route.clone(),
            v.provider_actor.clone(),
            8,
            cut.applied,
            cut.observed,
            cut.expires,
        )),
        canonical_accepted_body_sha256: identity.acceptance_sha256.to_vec(),
        accepted_ref_sha256: identity.reference_sha256.to_vec(),
        terminal_ref_sha256: v
            .terminal_frame
            .as_ref()
            .map(|f| f.identity.reference_sha256.to_vec()),
        original_replay_valid_through: v.accepted.original_replay_valid_through.map(wire_time),
        sealed_token: Vec::new(),
        terminal_audit: intent.selector.terminal_audit(),
    }
}
pub(super) fn decode_claim(
    w: wire::QueryJournalAcceptedFrameClaim,
) -> Result<JournalClaimIdentity, Status> {
    let source_route = route(required(w.source_route, "claim source route")?)?;
    let execution_route = route(required(w.execution_route, "claim execution route")?)?;
    let original_applied = log(required(w.applied, "claim cut")?)?;
    let original_observed = time(required(w.observed_at, "claim observed")?)?;
    let expires = time(required(w.expires_at, "claim expires")?)?;
    let issuer = claim_actor(
        required(w.original_issuer, "claim issuer")?,
        &source_route,
        4,
        original_applied,
        original_observed,
        expires,
    )?;
    let provider = claim_actor(
        required(w.intended_provider, "claim provider")?,
        &execution_route,
        8,
        original_applied,
        original_observed,
        expires,
    )?;
    let primary_revision = required(w.primary_revision, "claim primary revision")?;
    if primary_revision == 0
        || primary_revision > original_applied.index
        || original_observed >= expires
    {
        return Err(invalid("claim invalid original cut"));
    }
    let acceptance_sha256 = hash(w.canonical_accepted_body_sha256)?;
    let accepted_frame = QueryJournalAcceptedFrameIdentity {
        query_id: w.query_id,
        primary_revision,
        acceptance_sha256,
        reference_sha256: hash(w.accepted_ref_sha256)?,
        terminal: false,
    };
    let terminal_frame = match w.terminal_ref_sha256 {
        Some(v) => Some(QueryJournalAcceptedFrameIdentity {
            reference_sha256: hash(v)?,
            terminal: true,
            ..accepted_frame.clone()
        }),
        None => None,
    };
    let original_replay_valid_through = w.original_replay_valid_through.map(time).transpose()?;
    if terminal_frame.is_some() != original_replay_valid_through.is_some()
        || (w.terminal_audit && terminal_frame.is_none())
    {
        return Err(invalid("claim terminal retention shape"));
    }
    let idempotency_key_sha256 = hash(w.original_idempotency_key_sha256)?;
    let scoped_request_sha256 = hash(w.original_scoped_request_sha256)?;
    let selector = if w.terminal_audit {
        QueryJournalAcceptanceSelector::TerminalAuditClaim {
            idempotency_key_sha256,
            scoped_request_sha256,
        }
    } else {
        QueryJournalAcceptanceSelector::Original {
            idempotency_key_sha256,
            scoped_request_sha256,
        }
    };
    Ok(JournalClaimIdentity {
        intent: QueryJournalAcceptanceReadIntent {
            source_route,
            execution_route,
            owner: SqlOwner {
                tenant: w.tenant,
                principal: w.principal,
            },
            selector,
        },
        issuer,
        provider,
        original_applied,
        original_observed,
        expires,
        accepted_frame,
        terminal_frame,
        original_replay_valid_through,
    })
}
/// Untrusted claim bytes are checked against the TLS peer at admission,
/// after the current ReadIndex and again once both frames are encoded.
pub(super) struct FrameProof<'a> {
    pub(super) seal: &'a ReadCursorSeal,
    pub(super) certificate: [u8; 32],
    pub(super) canonical: &'a [u8],
    pub(super) token: &'a [u8],
}

impl FrameProof<'_> {
    fn require(&self, now: InstantValue) -> Result<(), ReadFailure> {
        if !self
            .seal
            .verify_bytes(DOMAIN, self.canonical, &self.certificate, self.token, now)
        {
            return Err(ReadFailure::PermissionDenied);
        }
        now.validate_micros().map_err(|_| ReadFailure::Unavailable)
    }

    pub(super) fn start(
        &self,
        clock: &dyn TrustedReadClock,
        intended_provider: [u8; 32],
        absolute: InstantValue,
        expires: InstantValue,
    ) -> Result<ReadDeadline, ReadFailure> {
        let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
        // Use one wall sample. A second, later start would make shortening
        // with the original seal sample look like a clock rollback.
        let deadline = ReadDeadline::start(now, absolute);
        if self.certificate != intended_provider {
            return Err(ReadFailure::PermissionDenied);
        }
        self.require(now)?;
        deadline
            .and_then(|d| d.shorten_to(now, expires))
            .map_err(deadline_failure)
    }

    pub(super) fn check(
        &self,
        clock: &dyn TrustedReadClock,
        deadline: ReadDeadline,
        observed: InstantValue,
        expires: InstantValue,
    ) -> Result<InstantValue, ReadFailure> {
        let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
        self.require(now)?;
        deadline
            .check(now, Some(observed))
            .map_err(deadline_failure)?;
        if now >= expires {
            return Err(ReadFailure::PermissionDenied);
        }
        Ok(now)
    }
}

fn deadline_failure(failure: DeadlineFailure) -> ReadFailure {
    match failure {
        DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
        DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
    }
}
