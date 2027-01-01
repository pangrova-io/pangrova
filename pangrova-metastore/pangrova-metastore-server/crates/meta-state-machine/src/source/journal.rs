//! Sole selected ApplyCore query journal owner. All physical I/O is outside
//! deterministic apply; exact START admission is distinct from receipt replay.
use super::read::selected_floor_deadline;
use super::*;
use meta_protocol::{
    execution::owner::{self, ExecutionOwnerBudget},
    journal::acceptance::{
        self as journal, JournalPairOccupancy, QueryJournalIdempotency, QueryJournalRecord,
    },
    journal::command::{
        JournalTransportRole, QueryJournalCommand, QueryJournalIntent, QueryJournalOutcome,
        QueryJournalReceipt,
    },
    journal::provider::{query_journal_provider_key, QueryJournalProviderAuthority},
    root::directory::EXECUTION_OWNER_SCOPE,
    storage::{PersistedLogId, PersistedStoredMembership},
};
use sha2::{Digest, Sha256};
pub(super) mod cdc;
pub(crate) mod closure;
mod history;
pub use history::{list_query_terminal_audits, QueryAuditListing, QueryAuditPage};
mod quality;
pub(super) use quality::quality_observation;
mod read_task;
pub(super) mod write;
pub(super) mod stage;
pub(super) use read_task::{quality_expiry, ready_worker};
pub(super) use read_task::{original_child_expiry, write_source_expiry, OriginalQualityChild, WriteSourceQualityCut};
pub use read_task::{read_accepted_task_authority, ReadTaskApproval};

fn owner_and_subject(
    record: &QueryJournalRecord,
) -> (&published::DdlExecutionOwner, &sql::SqlOwner) {
    match record {
        QueryJournalRecord::Pending(v) | QueryJournalRecord::Closed { original: v, .. } => {
            (&v.draft.owner, &v.draft.subject)
        }
        QueryJournalRecord::Accepted { value, .. } => (&value.original_owner, &value.subject),
    }
}
/// Cross-domain original SQL admission remains in the exact same selected
/// group. Neither a caller draft nor a local identity grants tenant membership.
fn current_admission(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    query: &str,
    owner: &sql::SqlOwner,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<OriginalQueryAdmission>> {
    let Some((source_route, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    if source_route.group_id != route.group_id
        || source_route.cluster_incarnation != route.cluster_incarnation
        || selected_source_policy(selected, &source_route, now, provider)?.is_none()
        || !active_tenant_member(selected, &owner.tenant, &owner.principal)?
    {
        return Ok(None);
    }
    let Some((_, admission, receipt)) =
        read::live_freeze(selected, &source_route, query.as_bytes(), now)?
    else {
        return Ok(None);
    };
    if &admission.owner != owner
        || publication::require_freeze_outcome(&admission, &receipt).is_err()
    {
        return Ok(None);
    }
    Ok(Some(admission))
}
struct SelectedJournalCommand {
    route: MetaScopeRoute,
    authority: QueryJournalProviderAuthority,
    domain_budget: ExecutionOwnerBudget,
    budget_key: Vec<u8>,
    key: Vec<u8>,
    index_key: Vec<u8>,
    old: Option<(u64, QueryJournalRecord)>,
    index: Option<(u64, QueryJournalIdempotency)>,
    expected: published::DdlExecutionOwner,
    owned: Option<OwnedDdl>,
    admission: Option<OriginalQueryAdmission>,
    initial_expiry: Option<meta_protocol::command::InstantValue>,
}
/// Identity only. The caller must still prove the admitted Shuffle operation
/// and restrict the requested phase to a specific task or to the terminal leg.
fn shuffle_successor(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    expected: &published::DdlExecutionOwner,
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<OwnedDdl>> {
    use meta_protocol::root::directory::SHUFFLE_CUSTODY_SCOPE;
    let Some((shuffle, _)) = selected.active_route(SHUFFLE_CUSTODY_SCOPE)? else {
        return Ok(None);
    };
    if route.scope_id != EXECUTION_OWNER_SCOPE
        || shuffle.group_id != route.group_id
        || shuffle.cluster_incarnation != route.cluster_incarnation
        || !selected.current_scope_clock(SHUFFLE_CUSTODY_SCOPE, now)?
    {
        return Ok(None);
    }
    let Some(member_expires_at) = selected.coordinator_owner_purpose(
        expected.coordinator_certificate_sha256,
        expected.coordinator_enrollment_revision,
        &expected.owner_id,
        &expected.owner_incarnation,
        route,
        now,
        CoordinatorPurpose::ExistingExecutionRead,
    )? else {
        return Ok(None);
    };
    // The ordinary selection excludes every recovery fence. Select this exact
    // replacement and reverse row without granting access to any other intent.
    let Some((_, anchor)) = selected.execution_anchor(&expected.execution_id, |a| {
        a.owner_id == expected.owner_id
            && a.owner_incarnation == expected.owner_incarnation
            && a.fencing_token == expected.fence
    })? else {
        return Ok(None);
    };
    if anchor.retired
        || anchor.recovery_drain_state != 1
        || anchor.query_tenant.is_none()
        || anchor.quality_parent.is_some()
        || anchor.coordinator_work_pending()
    {
        return Ok(None);
    }
    let current = OwnedDdl {
        owner: expected.clone(),
        anchor,
        execution_route: route.clone(),
        member_expires_at,
    };
    if selected.exhausted || current.current().require(expected, route, now).is_err() {
        return Ok(None);
    }
    Ok(Some(current))
}

/// A successor may publish only the terminal frame of this exact accepted read.
/// The original SQL owner still controls all initial, write and task admission.
fn shuffle_terminal(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    expected: &published::DdlExecutionOwner,
    record: &QueryJournalRecord,
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<OwnedDdl>> {
    let Some(current) = shuffle_successor(selected, route, expected, now)? else {
        return Ok(None);
    };
    let view = selected.view;
    if !current.anchor.shuffle_sealed
        || !crate::require_shuffle_journal(
            view, selected.generation, selected.applied, &current.anchor,
            record, Some(expected), |key| selected.get(key),
        )?
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(current))
}

fn select_journal_command(
    selected: &mut Selected<'_, '_>,
    cmd: &QueryJournalCommand,
    prior_id: PersistedLogId,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SelectedJournalCommand>> {
    let g = selected.generation;
    let prev = prior_id.index;
    let Some((route, activation)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    if route != cmd.route || activation != cmd.activation_version {
        return Ok(None);
    }
    let (role, cert, enrollment) = cmd.intent.transport_subject();
    let role = match role {
        JournalTransportRole::Coordinator => RootActorRole::Coordinator,
        JournalTransportRole::JournalProvider => RootActorRole::QueryJournalProvider,
        JournalTransportRole::Administrator => return Ok(None),
    };
    if !selected.require_transport_subject(
        &role,
        cert,
        Some(enrollment),
        &cmd.transport,
        &route,
        prior_id,
    )? {
        return Ok(None);
    }
    let provider_key = query_journal_provider_key(g).map_err(err)?;
    let Some(raw) = selected.get(provider_key)? else {
        return Ok(None);
    };
    let (pr, authority) = QueryJournalProviderAuthority::decode(&raw).map_err(err)?;
    prior(pr, prev)?;
    if authority.verify_selected(provider).is_err() {
        return Ok(None);
    }
    let policy = &authority.policy;
    let max = policy.maximum_event_bytes;
    let budget_key = owner::budget_key(g).map_err(err)?;
    let Some(raw) = selected.get(budget_key.clone())? else {
        return Ok(None);
    };
    let (br, domain_budget) = ExecutionOwnerBudget::decode(&raw).map_err(err)?;
    prior(br, prev)?;
    if max != domain_budget.max_journal_event_bytes {
        return Err(err("query journal scope provider and budget mismatch"));
    }
    let Some((query, _)) = cmd.intent.progress_identity() else {
        return Ok(None);
    };
    let key = journal::query_acceptance_key(g, query).map_err(err)?;
    let old = match selected.get(key.clone())? {
        None => None,
        Some(raw) => {
            let (r, v) = QueryJournalRecord::decode(&raw, max).map_err(err)?;
            prior(r, prev)?;
            v.require_at(prior_id).map_err(err)?;
            if v.query_id() != query {
                return Err(err("query journal selected key mismatch"));
            }
            Some((r, v))
        }
    };
    if selected.exhausted {
        return Ok(None);
    }
    // Stable original actor and original draft owner are selected before replay.
    let (expected, subject) = match (&cmd.intent, &old) {
        (QueryJournalIntent::Reserve(v), None) => (&v.owner, &v.subject),
        (QueryJournalIntent::Reserve(v), Some((_, r))) => {
            let (owner, subject) = owner_and_subject(r);
            let index = QueryJournalIdempotency::for_record(r, max).map_err(err)?;
            if owner != &v.owner
                || subject != &v.subject
                || index.idempotency_key_sha256 != v.idempotency_key_sha256
            {
                return Ok(None);
            }
            (owner, subject)
        }
        (_, Some((_, r))) => owner_and_subject(r),
        _ => return Ok(None),
    };
    let index_key = journal::query_idempotency_key(
        g,
        &subject.principal,
        match (&cmd.intent, &old) {
            (QueryJournalIntent::Reserve(v), _) => v.idempotency_key_sha256,
            (_, Some((_, r))) => {
                QueryJournalIdempotency::for_record(r, max)
                    .map_err(err)?
                    .idempotency_key_sha256
            }
            _ => return Ok(None),
        },
    )
    .map_err(err)?;
    let index = match selected.get_family(Family::Auxiliary, index_key.clone())? {
        None => None,
        Some(raw) => {
            let (r, v) = QueryJournalIdempotency::decode(&raw).map_err(err)?;
            prior(r, prev)?;
            Some((r, v))
        }
    };
    if let Some((r, v)) = &old {
        let Some((ir, iv)) = &index else {
            return Err(err("query journal selected primary without original index"));
        };
        if r != ir || *iv != QueryJournalIdempotency::for_record(v, max).map_err(err)? {
            return Err(err("query journal selected pair mismatch"));
        }
    }
    let original = expected;
    let expected = match &cmd.intent {
        QueryJournalIntent::ReserveTerminal(draft) => &draft.owner,
        QueryJournalIntent::Start { terminal: true, .. }
        | QueryJournalIntent::Verify { terminal: true, .. }
        | QueryJournalIntent::Commit { terminal: true, .. } => old.as_ref()
            .and_then(|(_, v)| v.shuffle_successor()).unwrap_or(original),
        _ => original,
    };
    if expected.execution_id != original.execution_id {
        return Ok(None);
    }
    // ACK only preserves known immutable physical custody from the same
    // original starter. It does not require a renewed/active foreground owner.
    // New physical work, verification, and all published accepted events do.
    let mut owned = None;
    let mut admission = None;
    let mut initial_expiry = None;
    if !cmd.intent.custody_only() {
        let purpose = if matches!(cmd.intent, QueryJournalIntent::Reserve(_)) {
            CoordinatorPurpose::NewQuery
        } else {
            CoordinatorPurpose::ExistingExecutionRead
        };
        let candidate = if expected == original {
            selected.ddl_owner_purpose(expected, &route, cmd.observed_at, purpose)?
        } else {
            let Some((_, record)) = &old else { return Ok(None) };
            shuffle_terminal(selected, &route, expected, record, cmd.observed_at)?
        };
        let Some(current) = candidate else {
            return Ok(None);
        };
        if current.anchor.retired
            || current.anchor.query_tenant.as_deref() != Some(subject.tenant.as_str())
            || (matches!(cmd.intent, QueryJournalIntent::Reserve(_))
                && current.anchor.recovery_drain_state != 0)
        {
            return Ok(None);
        }
        let initial = matches!(
            cmd.intent,
            QueryJournalIntent::Reserve(_)
                | QueryJournalIntent::ReserveWrite(_)
                | QueryJournalIntent::Start {
                    terminal: false,
                    ..
                }
                | QueryJournalIntent::Verify {
                    terminal: false,
                    ..
                }
                | QueryJournalIntent::Commit {
                    terminal: false,
                    ..
                }
        );
        if initial {
            let Some(a) =
                current_admission(selected, &route, query, subject, cmd.observed_at, provider)?
            else {
                return Ok(None);
            };
            let Some(until) = quality::initial_expiry(selected, &current, &a, cmd.observed_at)?
            else {
                return Ok(None);
            };
            initial_expiry = Some(until);
            admission = Some(a);
        }
        owned = Some(current);
    }
    if selected.exhausted {
        return Ok(None);
    }
    let expected = expected.clone();
    Ok(Some(SelectedJournalCommand {
        route,
        authority,
        domain_budget,
        budget_key,
        key,
        index_key,
        old,
        index,
        expected,
        owned,
        admission,
        initial_expiry,
    }))
}
fn owner_expiry(
    current: &OwnedDdl,
    admission: Option<&OriginalQueryAdmission>,
) -> meta_protocol::command::InstantValue {
    let end = current
        .member_expires_at
        .min(current.anchor.anchor.expires_at);
    admission.map_or(end, |query| end.min(query.expires_at))
}

/// Use the same selection as Apply before receipt disclosure. Only an ACK
/// preserving existing custody can be authorized without a foreground owner.
/// A status request carries its own deadline, independent of the original.
pub fn qualify_query_journal_transport(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    cmd: &QueryJournalCommand,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
    requested_until: meta_protocol::command::InstantValue,
) -> io::Result<Option<meta_protocol::command::InstantValue>> {
    let mut selected = selected_for_read(view, g, applied, membership, limits);
    let Some(facts) = select_journal_command(&mut selected, cmd, applied, provider)? else {
        return Ok(None);
    };
    let end = match facts.owned.as_ref() {
        Some(current) => requested_until.min(
            facts
                .initial_expiry
                .unwrap_or_else(|| owner_expiry(current, None)),
        ),
        None if cmd.intent.custody_only() => requested_until,
        None => return Ok(None),
    };
    Ok((cmd.observed_at < end).then_some(end))
}
/// QualifyProvider is owned by the pending root scope stage, not an ordinary
/// execution-scope actor. It must compare the exact pending creation LogId.
pub fn stage_query_journal(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &QueryJournalCommand,
    batch: &mut AtomicBatch,
    snapshot_limits: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let unavailable = || TypedResponse::ArchiveUnavailable {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
    };
    if cmd.validate().is_err() {
        return Ok(unavailable());
    }
    let prior_id = previous.ok_or_else(|| err("query journal before applied baseline"))?;
    let prev = prior_id.index;
    let membership_raw = view
        .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
        .map_err(err)?
        .ok_or_else(|| err("missing applied membership"))?;
    let membership = PersistedStoredMembership::decode(&membership_raw, snapshot_limits.membership)
        .map_err(err)?;
    let mut selected = Selected::at_prior_committed(view, g, prior_id, membership, snapshot_limits);
    macro_rules! deny {
        () => {{
            selected.compare(batch)?;
            return Ok(unavailable());
        }};
    }
    let Some(SelectedJournalCommand {
        route,
        authority,
        domain_budget,
        budget_key,
        key,
        index_key,
        old,
        index,
        expected,
        owned,
        admission,
        initial_expiry,
    }) = select_journal_command(&mut selected, cmd, prior_id, provider)?
    else {
        deny!()
    };
    let policy = &authority.policy;
    let max = policy.maximum_event_bytes;
    let Some((query, event)) = cmd.intent.progress_identity() else {
        deny!()
    };
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: EXECUTION_OWNER_SCOPE,
            operation: &cmd.operation_id,
            kind: ReceiptKind::QueryJournal,
            intent_sha256: cmd.intent_sha256,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    // The archive has already compared this exact clock on replay or denial.
    // A scheduled admission may have also selected it to reject clock rollback.
    // New operations retain their own clock comparison below.
    if !matches!(&decision, AdmissionDecision::ProvenNewOperation) {
        let clock = state::clock_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
        selected.raw.remove(&(Family::State, clock));
    }
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(receipt)) => {
            if receipt.absolute_deadline != cmd.absolute_deadline
                || cmd.intent.require_outcome(&receipt.outcome).is_err()
            {
                return Err(err("query journal original exact replay mismatch"));
            }
            selected.compare(batch)?;
            return Ok(TypedResponse::QueryJournal(receipt));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("query journal replay wrong receipt kind"));
        }
        AdmissionDecision::Conflict | AdmissionDecision::NotAdmittedUnavailable => {
            deny!()
        }
        AdmissionDecision::ProvenNewOperation => {}
    }
    if cmd.observed_at >= cmd.absolute_deadline {
        deny!();
    }
    let floor_deadline = if cmd.intent.custody_only() {
        None
    } else {
        let Some(deadline) =
            selected_floor_deadline(&mut selected, &route, cmd.observed_at, prior_id)?
        else {
            deny!()
        };
        Some(deadline)
    };
    if cmd.intent.may_enter_io() {
        let Some(current) = owned.as_ref() else {
            deny!()
        };
        let horizon = initial_expiry
            .unwrap_or_else(|| owner_expiry(current, None))
            .min(floor_deadline.ok_or_else(|| err("missing selected journal START floor"))?);
        if journal::require_start_deadline(cmd.observed_at, cmd.absolute_deadline, horizon).is_err()
        {
            deny!();
        }
    }
    let clock_key = state::clock_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let Some(raw) = selected.get(clock_key.clone())? else {
        deny!()
    };
    let (cr, clock) = state::decode_clock(&raw).map_err(err)?;
    prior(cr, prev)?;
    if cmd.observed_at < clock {
        deny!();
    }
    let live = || {
        owned
            .as_ref()
            .map(OwnedDdl::current)
            .ok_or_else(|| err("missing selected original journal owner"))
    };
    let next = match &cmd.intent {
        QueryJournalIntent::Reserve(draft) => {
            if old.is_some() || index.is_some() {
                deny!();
            }
            QueryJournalRecord::reserve(
                draft.clone(),
                policy,
                admission
                    .as_ref()
                    .ok_or_else(|| err("missing selected query admission"))?,
                &live()?,
                &route,
                cmd.observed_at,
                applied,
            )
        }
        other => {
            let Some((_, record)) = &old else { deny!() };
            match other {
                QueryJournalIntent::ReserveWrite(draft) => {
                    let Some(admission) = admission.as_ref() else {
                        deny!()
                    };
                    let Some(owner) = owned.as_ref() else { deny!() };
                    if (admission.origin.maintenance_term().is_some()
                        && !matches!(
                            admission.origin,
                            meta_protocol::source::query::QueryOrigin::ScheduledCdc(_)
                        ))
                        || record.require_original_admission(admission).is_err()
                        || owner.anchor.recovery_drain_state != 0
                        || owner.anchor.coordinator_work.as_ref().is_none_or(|w| {
                            w.exited
                                || w.token != expected.fence
                                || w.incarnation_id != expected.owner_incarnation
                        })
                    {
                        deny!();
                    }
                    record.reserve_write(
                        draft.clone(),
                        policy,
                        &live()?,
                        &route,
                        cmd.observed_at,
                        applied,
                    )
                }
                QueryJournalIntent::ReserveTerminal(draft) => record.reserve_terminal(
                    draft.clone(),
                    policy,
                    &live()?,
                    &route,
                    cmd.observed_at,
                    applied,
                ),
                QueryJournalIntent::Start {
                    selector,
                    actor,
                    terminal,
                } => {
                    if selector.require(record, *terminal, max).is_err() {
                        deny!();
                    }
                    record.start(
                        *terminal,
                        &cmd.operation_id,
                        actor.clone(),
                        policy,
                        admission.as_ref(),
                        &live()?,
                        &route,
                        cmd.observed_at,
                        cmd.absolute_deadline,
                        applied,
                    )
                }
                QueryJournalIntent::Ack {
                    selector,
                    actor,
                    start_sha256,
                    revision,
                    terminal,
                } => {
                    if selector.require(record, *terminal, max).is_err() {
                        deny!();
                    }
                    record.acknowledge(
                        *terminal,
                        actor,
                        *start_sha256,
                        revision.clone(),
                        max,
                        applied,
                    )
                }
                QueryJournalIntent::Verify {
                    selector,
                    start_sha256,
                    revision,
                    observed_draft_sha256,
                    terminal,
                    actor,
                } => {
                    if selector.require(record, *terminal, max).is_err() {
                        deny!();
                    }
                    record.verify(
                        *terminal,
                        *start_sha256,
                        revision,
                        *observed_draft_sha256,
                        policy,
                        admission.as_ref(),
                        &live()?,
                        &route,
                        cmd.observed_at,
                        actor.clone(),
                        applied,
                    )
                }
                QueryJournalIntent::Commit {
                    selector,
                    owner,
                    terminal,
                } => {
                    if owner != &expected || selector.require(record, *terminal, max).is_err() {
                        deny!();
                    }
                    if *terminal {
                        record.commit_terminal(policy, &live()?, &route, cmd.observed_at, applied)
                    } else {
                        record.commit(
                            policy,
                            admission
                                .as_ref()
                                .ok_or_else(|| err("missing selected query admission"))?,
                            &live()?,
                            &route,
                            cmd.observed_at,
                            applied,
                        )
                    }
                }
                _ => {
                    deny!()
                }
            }
        }
    };
    let Ok(next) = next else { deny!() };
    // Only the first original accepted journal may install the exact scheduled refresh lease.
    // Receipt replay returned above; later terminal and provider operations never claim a new occurrence.
    let materialization_claim = if matches!(cmd.intent, QueryJournalIntent::Commit { terminal: false, .. })
        && matches!(old.as_ref().map(|(_, record)| record), Some(QueryJournalRecord::Pending(_)))
    {
        if let Some(admission) = admission.as_ref() {
            if let meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(run) = admission.origin {
                let Some(horizon) = initial_expiry else { deny!() };
                let Some(claim) = selected.claim_scheduled_materialization(
                    run, &admission.owner, &expected, cmd.observed_at, horizon, revision,
                )? else { deny!() };
                Some(claim)
            } else { None }
        } else { None }
    } else { None };
    let next_index = QueryJournalIdempotency::for_record(&next, max).map_err(err)?;
    let new_key =
        journal::query_idempotency_key(g, &next_index.principal, next_index.idempotency_key_sha256)
            .map_err(err)?;
    if new_key != index_key {
        return Err(err(
            "query journal transition changed original idempotency key",
        ));
    }
    let old_occupancy = match (&old, &index) {
        (Some((r, v)), Some((ir, i))) => {
            Some(JournalPairOccupancy::for_record(g, v, *r, i, *ir, max).map_err(err)?)
        }
        (None, None) => None,
        _ => {
            deny!()
        }
    };
    let next_occupancy =
        JournalPairOccupancy::for_record(g, &next, revision, &next_index, revision, max)
            .map_err(err)?;
    let Some(next_budget) = domain_budget
        .replace_journal_pair(old_occupancy, Some(next_occupancy))
        .map_err(err)?
    else {
        deny!()
    };
    let primary = next.encode(revision, max).map_err(err)?;
    let index_bytes = next_index.encode(revision).map_err(err)?;
    let receipt = QueryJournalReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        absolute_deadline: cmd.absolute_deadline,
        applied_revision: revision,
        outcome: QueryJournalOutcome::Progress {
            action: cmd.intent.tag(),
            query_id: query.into(),
            event_id: event,
            primary_sha256: Sha256::digest(&primary).into(),
        },
    };
    let rb_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let Some(rb_raw) = selected.get(rb_key.clone())? else {
        deny!()
    };
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, prev)?;
    let receipt_key =
        state::receipt_key(g, EXECUTION_OWNER_SCOPE, &cmd.operation_id).map_err(err)?;
    if selected
        .get_family(Family::Auxiliary, receipt_key.clone())?
        .is_some()
    {
        return Err(err("proven new journal receipt already stored"));
    }
    if selected.exhausted {
        deny!();
    }
    let receipt_bytes = receipt
        .encode(rb.max_receipt_payload as usize)
        .map_err(err)?;
    let amount = u64::try_from(
        receipt_key
            .len()
            .checked_add(receipt_bytes.len())
            .ok_or_else(|| err("journal receipt bytes overflow"))?,
    )
    .map_err(err)?;
    let (next_count, next_bytes) =
        QueryJournalReceipt::future_receipt_reserve(&next, rb.max_receipt_payload as usize)
            .map_err(err)?;
    let next_rb = if matches!(cmd.intent, QueryJournalIntent::ReserveWrite(_)) {
        // Reserve the exact remaining four phases. Keep the terminal
        // reservation untouched, including after an ambiguous provider PUT.
        let Some((_, prior)) = &old else { deny!() };
        let (count, bytes) =
            QueryJournalReceipt::future_receipt_reserve(prior, rb.max_receipt_payload as usize)
                .map_err(err)?;
        let Some(extra) = next_bytes.checked_sub(bytes) else {
            deny!()
        };
        if next_count.checked_sub(count) != Some(4) || amount.checked_mul(4) != Some(extra) {
            return Err(err("write journal reserve phase mismatch"));
        }
        let Some(budget) = rb
            .reserve_and_admit_encoded_bytes(amount, 4, extra)
            .map_err(err)?
        else {
            deny!()
        };
        budget
    } else if let Some((_, r)) = &old {
        let (old_count, old_bytes) =
            QueryJournalReceipt::future_receipt_reserve(r, rb.max_receipt_payload as usize)
                .map_err(err)?;
        if old_count.checked_sub(1) != Some(next_count)
            || old_bytes.checked_sub(amount) != Some(next_bytes)
        {
            return Err(err("query journal receipt reserve phase mismatch"));
        }
        rb.admit_reserved_encoded_bytes(amount, amount)
            .map_err(err)?
    } else {
        let Some(b) = rb
            .reserve_and_admit_encoded_bytes(amount, next_count, next_bytes)
            .map_err(err)?
        else {
            deny!()
        };
        b
    };
    selected.compare(batch)?;
    if let Some((key, value)) = materialization_claim {
        batch.put(Family::State, &key, &value).map_err(err)?;
    }
    batch.put(Family::State, &key, &primary).map_err(err)?;
    batch
        .put(Family::Auxiliary, &index_key, &index_bytes)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &budget_key,
            &next_budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &rb_key,
            &next_rb.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &receipt_bytes)
        .map_err(err)?;
    Ok(if cmd.intent.may_enter_io() {
        TypedResponse::QueryJournalEntered { receipt }
    } else {
        TypedResponse::QueryJournal(receipt)
    })
}

/// Initial exact signed provider qualification under the actual current root
/// administrator and selected pending scope. It never accepts ordinary work
/// or creates a provider enrollment. Stage16 must validate this same proof
/// before making the scope Active.
pub fn stage_pending_qualification(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &QueryJournalCommand,
    batch: &mut AtomicBatch,
    snapshot: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    use crate::root::admin;
    use meta_protocol::{
        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
        root::scope::scope_recovery_pending_key,
    };
    let unavailable = || TypedResponse::ArchiveUnavailable {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: applied.index,
    };
    if cmd.validate().is_err() {
        return Ok(unavailable());
    }
    let QueryJournalIntent::QualifyProvider {
        scope_policy_sha256,
        created,
        administrator_certificate,
        administrator_revision,
        evidence,
    } = &cmd.intent
    else {
        return Ok(unavailable());
    };
    let Some(before) = previous else {
        return Err(err("query journal qualification before baseline"));
    };
    let root_raw = crate::preimage::need(
        view,
        Family::State,
        &state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?,
    )?;
    let (_, root_route, root_activation) = state::decode_route(&root_raw).map_err(err)?;
    let current = match admin::authorize(
        view,
        g,
        previous,
        &root_route,
        root_activation,
        *administrator_certificate,
        *administrator_revision,
        cmd.observed_at,
        batch,
        snapshot.membership,
    )? {
        Ok(v) => v,
        Err(_) => return Ok(unavailable()),
    };
    let marker = RootGenesisCommitment::decode(&crate::preimage::need(
        view,
        Family::HardState,
        ROOT_GENESIS_KEY,
    )?)
    .map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|r| !r.released_at.at_or_before(before))
    {
        return Ok(unavailable());
    }
    let actor_raw = crate::preimage::need(
        view,
        Family::State,
        &directory::actor_enrollment_key(g, *administrator_certificate).map_err(err)?,
    )?;
    let process_raw = crate::preimage::need(
        view,
        Family::State,
        &RootActorProcess::for_actor(&current.administrator)
            .map_err(err)?
            .key(g)
            .map_err(err)?,
    )?;
    if cmd
        .transport
        .require_selected(
            &RootActorRole::Administrator,
            &root_route,
            &root_route,
            &cmd.route,
            &actor_raw,
            &process_raw,
            before,
        )
        .is_err()
    {
        return Ok(unavailable());
    }
    let pending_key = scope_recovery_pending_key(g).map_err(err)?;
    let Some(pending_raw) = view.read(Family::State, &pending_key).map_err(err)? else {
        return Ok(unavailable());
    };
    let meta_protocol::group::floor::advance::GroupRecoveryPending::ScopeProvision(pending) =
        meta_protocol::group::floor::advance::GroupRecoveryPending::decode(&pending_raw)
            .map_err(err)?
    else {
        return Ok(unavailable());
    };
    if pending.route != cmd.route || pending.created != *created {
        return Ok(unavailable());
    }
    let directory_key = directory::scope_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let directory_raw = crate::preimage::need(view, Family::State, &directory_key)?;
    let directory = ScopeRoute::decode(&directory_raw).map_err(err)?;
    prior(directory.directory_revision, before.index)?;
    if pending
        .require_route(&directory, &current.group, &current.group_raw, before)
        .is_err()
    {
        return Ok(unavailable());
    }
    let route_key = state::route_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let route_raw = crate::preimage::need(view, Family::State, &route_key)?;
    let (rr, route, activation) = state::decode_route(&route_raw).map_err(err)?;
    prior(rr, before.index)?;
    if route != pending.route || activation != cmd.activation_version {
        return Ok(unavailable());
    }
    let policy_key = query_journal_provider_key(g).map_err(err)?;
    let policy_raw = crate::preimage::need(view, Family::State, &policy_key)?;
    let (pr, policy) = QueryJournalProviderAuthority::decode(&policy_raw).map_err(err)?;
    prior(pr, before.index)?;
    if policy.scope_policy_sha256 != *scope_policy_sha256 {
        return Ok(unavailable());
    }
    for (k, v) in [
        (&pending_key, &pending_raw),
        (&directory_key, &directory_raw),
        (&route_key, &route_raw),
        (&current.clock_key, &current.clock_raw),
        (&policy_key, &policy_raw),
    ] {
        batch.compare(Family::State, k, Some(v)).map_err(err)?;
    }
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        before.index,
        crate::archive::admission::OperationIdentity {
            scope: EXECUTION_OWNER_SCOPE,
            operation: &cmd.operation_id,
            kind: ReceiptKind::QueryJournal,
            intent_sha256: cmd.intent_sha256,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(receipt)) => {
            if receipt.absolute_deadline != cmd.absolute_deadline
                || !matches!(&receipt.outcome,QueryJournalOutcome::Qualified{policy_sha256,..} if policy_sha256==scope_policy_sha256)
            {
                return Err(err("query journal qualification receipt mismatch"));
            }
            return Ok(TypedResponse::QueryJournal(receipt));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("query journal qualification receipt wrong kind"));
        }
        AdmissionDecision::ProvenNewOperation => (),
        _ => return Ok(unavailable()),
    }
    if cmd.observed_at >= cmd.absolute_deadline {
        return Ok(unavailable());
    }
    let Ok(next) = policy.qualify(*scope_policy_sha256, evidence.clone(), provider) else {
        return Ok(unavailable());
    };
    let acceptance = next.verify_selected(provider).map_err(err)?;
    let receipt = QueryJournalReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        absolute_deadline: cmd.absolute_deadline,
        applied_revision: applied.index,
        outcome: QueryJournalOutcome::Qualified {
            policy_sha256: *scope_policy_sha256,
            acceptance_sha256: acceptance,
        },
    };
    let rb_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let rb_raw = crate::preimage::need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, before.index)?;
    let receipt_key =
        state::receipt_key(g, EXECUTION_OWNER_SCOPE, &cmd.operation_id).map_err(err)?;
    let value = OperationReceipt::QueryJournal(receipt.clone());
    let Some((rb, receipt_bytes)) = rb
        .admit_receipt(EXECUTION_OWNER_SCOPE, &value)
        .map_err(err)?
    else {
        return Ok(unavailable());
    };
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &rb_key,
            &rb.encode(applied.index).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &receipt_bytes)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &policy_key,
            &next.encode(applied.index).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &current.clock_key,
            &state::encode_clock(cmd.observed_at, applied.index).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::QueryJournal(receipt))
}

/// Receipt replay supplies the original request. Diagnostic history selects the
/// primary directly, but must prove that same request through the reverse index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryJournalAcceptanceSelector {
    Original {
        idempotency_key_sha256: [u8; 32],
        scoped_request_sha256: [u8; 32],
    },
    QueryId(String),
    /// Read only the terminal evidence of an exact owned query. Never a receipt replay.
    TerminalAudit(String),
    /// Independently select the signed original request again on provider redemption.
    TerminalAuditClaim {
        idempotency_key_sha256: [u8; 32],
        scoped_request_sha256: [u8; 32],
    },
}

impl QueryJournalAcceptanceSelector {
    pub fn terminal_audit(&self) -> bool {
        matches!(
            self,
            Self::TerminalAudit(_) | Self::TerminalAuditClaim { .. }
        )
    }

    pub fn is_valid(&self) -> bool {
        match self {
            Self::Original {
                idempotency_key_sha256,
                scoped_request_sha256,
            }
            | Self::TerminalAuditClaim {
                idempotency_key_sha256,
                scoped_request_sha256,
            } => *idempotency_key_sha256 != [0; 32] && *scoped_request_sha256 != [0; 32],
            Self::QueryId(query) | Self::TerminalAudit(query) => {
                state::execution_owner_scope(query)
                    .is_ok_and(|scope| scope == EXECUTION_OWNER_SCOPE)
            }
        }
    }
}

/// Original retained acceptance read, after actual current private
/// AuthenticationIssuer admission. This observation is never an execution
/// grant or proof of new admission. Pending/missing remain non-admitted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalAcceptanceReadIntent {
    pub source_route: MetaScopeRoute,
    pub execution_route: MetaScopeRoute,
    pub owner: sql::SqlOwner,
    pub selector: QueryJournalAcceptanceSelector,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalAcceptanceObservation {
    pub primary_revision: u64,
    pub acceptance: journal::QueryJournalAcceptance,
    pub write_commit: Option<journal::VerifiedWriteCommit>,
    pub original_write_progress: Option<(u8, Option<[u8; 32]>)>,
    pub write_frames: Option<journal::WriteReferences>,
    pub maximum_event_bytes: u64,
    pub valid_through: meta_protocol::command::InstantValue,
    pub original_replay_valid_through: Option<meta_protocol::command::InstantValue>,
}
/// Selection of the current issuer and retained acceptance is bound to
/// this read view. Only the current provider may receive both frame
/// references, from the same generation and applied revision.
pub enum SelectedQueryJournalAcceptance<'view, 'db> {
    Accepted(PinnedJournalAcceptance<'view, 'db>),
    PendingHeld(meta_protocol::command::InstantValue),
    NotAccepted(meta_protocol::command::InstantValue),
    Conflict(meta_protocol::command::InstantValue),
    ReceiptExpired(meta_protocol::command::InstantValue),
    Unavailable,
    Absent(meta_protocol::command::InstantValue),
}

pub struct PinnedJournalAcceptance<'view, 'db> {
    observation: QueryJournalAcceptanceObservation,
    execution_retired: Option<bool>,
    execution: &'view MetaScopeRoute,
    issuer: &'view meta_protocol::source::transport::SourceTransportActor,
    crypto: &'view rustls::crypto::CryptoProvider,
    provider_view: Selected<'view, 'db>,
}

fn selected_for_read<'a, 'b>(
    view: &'a ReadView<'b>,
    g: u64,
    applied: PersistedLogId,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> Selected<'a, 'b> {
    Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    }
}
fn selected_journal_policy(
    selected: &mut Selected<'_, '_>,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(QueryJournalProviderAuthority, [u8; 32])>> {
    let g = selected.generation;
    let Some(raw) = selected.get(query_journal_provider_key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, authority) = QueryJournalProviderAuthority::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let Ok(acceptance_sha256) = authority.verify_selected(provider) else {
        return Ok(None);
    };
    let Some(raw) = selected.get(owner::budget_key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, budget) = ExecutionOwnerBudget::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    if budget.max_journal_event_bytes != authority.policy.maximum_event_bytes {
        return Err(err("query journal selected policy budget mismatch"));
    }
    Ok(Some((authority, acceptance_sha256)))
}
/// Recheck the foreground journal and its owner at the exact file mutation cut.
pub(super) fn ordinary_owner(
    selected: &mut Selected<'_, '_>,
    plan: &meta_protocol::source::ordinary::Allocation,
    target: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let Some(attempt) = plan.original().map_err(err)?.attempt else {
        return Ok(false);
    };
    let Some(owner) = attempt.execution_owner else {
        return Ok(false);
    };
    let query = &attempt.query_or_job_id;
    let Some((policy, _)) = selected_journal_policy(selected, provider)? else {
        return Ok(false);
    };
    let max = policy.policy.maximum_event_bytes;
    let Some((revision, record)) = selected_record(selected, query, max)? else {
        return Ok(false);
    };
    let Some(accepted) = record.active_accepted() else {
        return Ok(false);
    };
    let original = &accepted.original_owner;
    if accepted.terminal.is_some()
        || accepted.assignment_statement_sha256.is_some()
        || original.execution_id != *query
        || original.owner_id != owner.owner_id
        || original.owner_incarnation != owner.owner_incarnation
        || original.fence != owner.fencing_token as i64
        || accepted.subject.tenant != plan.source.table.tenant
        || accepted.subject.principal != plan.principal
    {
        return Ok(false);
    }
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let index = selected_index(
        selected,
        &expected.principal,
        expected.idempotency_key_sha256,
    )?;
    let Some(admission) =
        current_admission(selected, target, query, &accepted.subject, now, provider)?
    else {
        return Ok(false);
    };
    Ok(!selected.exhausted
        && index == Some((revision, expected))
        && record.require_original_admission(&admission).is_ok())
}

/// Recover the active original of this pre-enrolled private query. No operation, subject or owner is minted here.
pub(in crate::source) fn private_paimon_owner(selected: &mut Selected<'_, '_>, query: &str,
    admission: &OriginalQueryAdmission) -> io::Result<Option<(published::DdlExecutionOwner, [u8;32])>> {
    accepted_foreground_original(selected, query, admission)
}

pub(in crate::source) fn accepted_foreground_original(selected: &mut Selected<'_, '_>, query: &str,
    admission: &OriginalQueryAdmission) -> io::Result<Option<(published::DdlExecutionOwner, [u8;32])>> {
    let max = meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((revision, record)) = selected_record(selected, query, max)? else { return Ok(None); };
    let Some(accepted) = record.active_accepted() else { return Ok(None); };
    if accepted.terminal.is_some() || accepted.subject != admission.owner || accepted.original_owner.execution_id != query
        || accepted.assignment_statement_sha256.is_some() || record.require_original_admission(admission).is_err()
    { return Ok(None); }
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let pair = selected_index(selected, &expected.principal, expected.idempotency_key_sha256)?;
    if selected.exhausted { return Ok(None); }
    if pair != Some((revision, expected)) { return Err(err("foreground SQL original primary/index mismatch")); }
    Ok(Some((accepted.original_owner.clone(), accepted.accepted.acceptance_sha256)))
}

/// Exact original successful foreground acceptance, authenticated terminal event and completed retirement.
pub(in crate::source) fn retired_foreground_reader_owner(s:&mut Selected<'_, '_>,query:&str,principal:&str,
    tenant:&str,now:meta_protocol::command::InstantValue)
    -> io::Result<Option<(published::DdlExecutionOwner,[u8;32],u64,u64)>> {
    let max=meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES;
    let Some((primary,record))=selected_record(s,query,max)? else{return Ok(None);};
    let Some(accepted)=record.accepted() else{return Ok(None);};
    let Some(end)=&accepted.terminal else{return Ok(None);};
    if accepted.original_owner.execution_id!=query || accepted.subject.principal!=principal || accepted.subject.tenant!=tenant
        || accepted.assignment_statement_sha256.is_some() || end.state!=meta_protocol::journal::acceptance::TerminalQueryState::Finished
        || end.timestamp_ms==0 {return Ok(None);}
    let index=QueryJournalIdempotency::for_record(&record,max).map_err(err)?;
    if selected_index(s,&index.principal,index.idempotency_key_sha256)?!=Some((primary,index))
        || selected_retirement(s,accepted,primary,now)?!=Some(true) {return Ok(None);}
    let owner=&accepted.original_owner;
    let Some((retired,anchor))=s.execution_anchor(query,|a|a.owner_id==owner.owner_id
        && a.owner_incarnation==owner.owner_incarnation && a.fencing_token==owner.fence)? else{return Ok(None);};
    if !anchor.retired || s.exhausted{return Ok(None);}
    Ok(Some((owner.clone(),accepted.accepted.acceptance_sha256,retired,end.timestamp_ms)))
}

fn selected_record(
    selected: &mut Selected<'_, '_>,
    query: &str,
    max: u64,
) -> io::Result<Option<(u64, QueryJournalRecord)>> {
    let Some(raw) =
        selected.get(journal::query_acceptance_key(selected.generation, query).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (rev, record) = QueryJournalRecord::decode(&raw, max).map_err(err)?;
    prior(rev, selected.previous)?;
    record.require_at(selected.applied).map_err(err)?;
    if query != record.query_id() {
        return Err(err("query journal primary key body mismatch"));
    }
    Ok(Some((rev, record)))
}
fn selected_index(
    selected: &mut Selected<'_, '_>,
    principal: &str,
    key_sha: [u8; 32],
) -> io::Result<Option<(u64, QueryJournalIdempotency)>> {
    let Some(raw) = selected.get_family(
        Family::Auxiliary,
        journal::query_idempotency_key(selected.generation, principal, key_sha).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (rev, index) = QueryJournalIdempotency::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    if principal != index.principal || key_sha != index.idempotency_key_sha256 {
        return Err(err("query journal idempotency key body mismatch"));
    }
    Ok(Some((rev, index)))
}
/// A pending event still needs its original publisher. Only a completed
/// journal can retain a historical identity after a later grant.
pub fn require_journal_owner(
    original: &published::DdlExecutionOwner,
    current: &meta_protocol::command::AnchorReceipt,
    work: Option<&owner::CoordinatorWork>,
    terminal: bool,
) -> io::Result<()> {
    original
        .require_query(current.execution_id.as_bytes())
        .map_err(err)?;
    // Even after receipt archival and a later grant, the journal identifies
    // the only process that could have reserved the original work.
    if work.is_some_and(|w| {
        w.token != original.fence
            || w.incarnation_id != original.owner_incarnation
            || (!w.exited && w.token != current.fencing_token)
    }) {
        return Err(err(
            "Coordinator work differs from the original journal owner",
        ));
    }
    if terminal && current.fencing_token > original.fence {
        return Ok(());
    }
    if current.fencing_token != original.fence
        || current.owner_id != original.owner_id
        || current.owner_incarnation != original.owner_incarnation
    {
        return Err(err("journal owner differs from its execution grant"));
    }
    Ok(())
}

/// A retained terminal fact can precede physical cleanup. Only a later
/// committed Retire and release of the original tenant slot prove completion.
fn selected_retirement(
    selected: &mut Selected<'_, '_>,
    original: &journal::QueryJournalAcceptance,
    primary_revision: u64,
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<bool>> {
    let query = &original.original_owner.execution_id;
    let Some((revision, anchor)) = selected.execution_anchor(query, |_| true)? else {
        // Missing anchor evidence cannot turn a historical status into a drained receipt.
        return Ok(None);
    };
    let terminal = original.terminal.is_some();
    require_journal_owner(
        &original.original_owner,
        &anchor.anchor,
        anchor.coordinator_work.as_ref(),
        terminal,
    )?;
    if anchor.query_tenant.as_deref() != Some(original.subject.tenant.as_str()) {
        return Err(err("journal and tenant execution grant disagree"));
    }
    if !anchor.retired {
        return Ok(Some(false));
    }
    if !terminal
        || revision <= primary_revision
        || anchor.version <= 1
        || anchor.anchor.expires_at > now
        || anchor.coordinator_work_pending()
    {
        return Err(err("invalid journal execution retirement"));
    }
    let slot = meta_protocol::execution::tenant::QuerySlot {
        tenant_id: original.subject.tenant.clone(),
        execution_id: query.clone(),
    };
    let key = slot.key(selected.generation).map_err(err)?;
    if selected.get_family(Family::Auxiliary, key)?.is_some() {
        return Err(err("retired journal execution still owns a tenant slot"));
    }
    Ok((!selected.exhausted).then_some(true))
}

/// All owner history reads require the same issuer, route, clocks, tenant and provider cut.
fn journal_reader(
    selected: &mut Selected<'_, '_>,
    source_route: &MetaScopeRoute,
    execution_route: &MetaScopeRoute,
    owner: &sql::SqlOwner,
    actor: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(meta_protocol::command::InstantValue, u64)>> {
    let applied = selected.applied;
    let Some((source, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    let Some((execution, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    if &source != source_route
        || &execution != execution_route
        || source.group_id != execution.group_id
        || source.cluster_incarnation != execution.cluster_incarnation
        || !selected.require_transport_subject(
            &RootActorRole::AuthenticationIssuer,
            actor.certificate_sha256,
            Some(actor.enrollment_revision),
            actor,
            &source,
            applied,
        )?
        || selected_source_policy(selected, &source, now, provider)?.is_none()
        || !active_tenant_member(selected, &owner.tenant, &owner.principal)?
        || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
    {
        return Ok(None);
    }
    let Some(floor) = selected_floor_deadline(selected, &execution, now, applied)? else {
        return Ok(None);
    };
    let Some((authority, _)) = selected_journal_policy(selected, provider)? else {
        return Ok(None);
    };
    let max = authority.policy.maximum_event_bytes;
    Ok(Some((floor, max)))
}

/// Read on the genuine current AuthenticationIssuer TLS channel only. The
/// current issuer selects and authenticates the exact request independently;
/// historical accepted identity does not need or renew the old anchor.
pub fn read_query_journal_acceptance<'view, 'db>(
    view: &'view ReadView<'db>,
    g: u64,
    applied: PersistedLogId,
    intent: &'view QueryJournalAcceptanceReadIntent,
    actor: &'view meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &'view rustls::crypto::CryptoProvider,
) -> io::Result<SelectedQueryJournalAcceptance<'view, 'db>> {
    use SelectedQueryJournalAcceptance::*;
    if !intent.selector.is_valid() {
        return Ok(Unavailable);
    }
    let mut selected = selected_for_read(view, g, applied, membership, limits);
    let Some((floor, max)) = journal_reader(
        &mut selected,
        &intent.source_route,
        &intent.execution_route,
        &intent.owner,
        actor,
        now,
        provider,
    )?
    else {
        return Ok(Unavailable);
    };
    // Both directions use at most one primary and one index point read. A missing
    // counterpart is corruption, while exhaustion cannot establish an absence.
    let (query, indexed, fingerprint) = match &intent.selector {
        QueryJournalAcceptanceSelector::Original {
            idempotency_key_sha256,
            scoped_request_sha256,
        }
        | QueryJournalAcceptanceSelector::TerminalAuditClaim {
            idempotency_key_sha256,
            scoped_request_sha256,
        } => {
            let Some(pair) = selected_index(
                &mut selected,
                &intent.owner.principal,
                *idempotency_key_sha256,
            )?
            else {
                return Ok(if selected.exhausted {
                    Unavailable
                } else {
                    Absent(floor)
                });
            };
            (
                pair.1.query_id.clone(),
                Some(pair),
                Some(*scoped_request_sha256),
            )
        }
        QueryJournalAcceptanceSelector::QueryId(id)
        | QueryJournalAcceptanceSelector::TerminalAudit(id) => (id.clone(), None, None),
    };
    let Some((pr, record)) = selected_record(&mut selected, &query, max)? else {
        if selected.exhausted {
            return Ok(Unavailable);
        }
        if indexed.is_some() {
            return Err(err("query journal idempotency without primary"));
        }
        return Ok(Absent(floor));
    };
    // Do not disclose even a reservation or an expired receipt to another owner.
    // Key-based replay retains its original fail-closed conflict semantics.
    let (_, subject) = owner_and_subject(&record);
    if indexed.is_none() && subject != &intent.owner {
        return Ok(Absent(floor));
    }
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let (ir, index) = match indexed {
        Some(pair) => pair,
        None => {
            let Some(pair) = selected_index(
                &mut selected,
                &expected.principal,
                expected.idempotency_key_sha256,
            )?
            else {
                if selected.exhausted {
                    return Ok(Unavailable);
                }
                return Err(err("query journal primary without idempotency"));
            };
            pair
        }
    };
    if ir != pr || index != expected {
        return Err(err("query journal retained primary/index mismatch"));
    }
    if subject != &intent.owner || selected.exhausted {
        return Ok(Unavailable);
    }
    let audit = intent.selector.terminal_audit();
    if audit
        && record
            .accepted()
            .is_none_or(|value| value.terminal.is_none())
    {
        return Ok(Absent(floor));
    }
    let Some(acceptance) = record.accepted() else {
        if let QueryJournalRecord::Closed { original, .. } = &record {
            return Ok(
                if fingerprint.is_none_or(|sha| sha == original.draft.request_fingerprint) {
                    NotAccepted(floor)
                } else {
                    Conflict(floor)
                },
            );
        }
        let QueryJournalRecord::Pending(pending) = &record else {
            return Err(err("unrecognized retained journal phase"));
        };
        return Ok(
            if fingerprint.is_none_or(|sha| sha == pending.draft.request_fingerprint) {
                PendingHeld(floor)
            } else {
                Conflict(floor)
            },
        );
    };
    if !audit && !record.require_retained_at(now).map_err(err)? {
        return Ok(ReceiptExpired(floor));
    }
    let original_replay_valid_through = acceptance.replay_valid_through().map_err(err)?;
    // Replay lifetime is immutable. A fresh audit observation is limited by the
    // current floor and call deadline, even when that lifetime is already over.
    let valid_through = if audit {
        floor
    } else {
        original_replay_valid_through.map_or(floor, |expiry| expiry.min(floor))
    };
    if now >= valid_through {
        return Ok(Unavailable);
    }
    // Once retention ends the same key yields ReceiptExpired, even for a
    // different fingerprint. A queued conflict cannot outlive that boundary.
    if fingerprint.is_some_and(|sha| sha != acceptance.request_fingerprint) {
        return Ok(Conflict(valid_through));
    }
    let execution_retired = match intent.selector {
        QueryJournalAcceptanceSelector::QueryId(_) => {
            // The query ID observation remains a history read. A replacement
            // anchor never makes a still-open original journal look retired.
            let original = &acceptance.original_owner;
            let adopted = if record.terminal() {
                None
            } else {
                selected.execution_anchor(&original.execution_id, |a| a.fencing_token > original.fence)?
            };
            if let Some((_, anchor)) = adopted {
                if !crate::require_shuffle_journal(view, g, applied, &anchor, &record, None,
                    |key| selected.get(key))? || selected.exhausted {
                    return Ok(Unavailable);
                }
                Some(false)
            } else {
                selected_retirement(&mut selected, acceptance, pr, now)?
            }
        }
        QueryJournalAcceptanceSelector::Original { .. }
        | QueryJournalAcceptanceSelector::TerminalAudit(_)
        | QueryJournalAcceptanceSelector::TerminalAuditClaim { .. } => None,
    };
    let write_commit = match (&intent.selector, record.write_commit()) {
        (QueryJournalAcceptanceSelector::QueryId(_), Some(link)) => {
            let Some(commit) = write::selected_commit(&mut selected, link)? else {
                return Ok(Unavailable);
            };
            if selected.exhausted {
                return Ok(Unavailable);
            }
            Some(commit)
        }
        _ => None,
    };
    // A query-ID lookup may identify the original custody phase, but absence
    // is never a negative provider outcome and cannot authorize a retry.
    let original_write_progress = if matches!(&intent.selector, QueryJournalAcceptanceSelector::QueryId(_)) {
        let QueryJournalRecord::Accepted { custody, .. } = &record else {
            return Ok(Unavailable);
        };
        let frames = custody.frames();
        let phase = match (frames.len(), write_commit.is_some()) {
            (0, false) => 1,
            (1, false) if frames[0].committed_at.is_none() => 2,
            (1, false) => 3,
            (2, false) if frames[1].committed_at.is_none() => 4,
            (2, false) => 5,
            (2, true) => 6,
            _ => return Err(err("inconsistent original write custody")),
        };
        Some((phase, frames.first().map(|f| f.draft.commit_fingerprint)))
    } else {
        None
    };
    // The provider selection has always had its own bounded read allowance.
    // Start it empty on this same pin. Issuer reads cannot consume its budget
    // or pre-populate its independent provider and policy checks.
    let provider_view = selected_for_read(view, g, applied, selected.membership, limits);
    Ok(Accepted(PinnedJournalAcceptance {
        execution_retired,
        observation: QueryJournalAcceptanceObservation {
            primary_revision: pr,
            acceptance: acceptance.clone(),
            write_commit,
            original_write_progress,
            write_frames: if audit {
                None
            } else {
                record.write_references(max).map_err(err)?
            },
            maximum_event_bytes: max,
            valid_through,
            original_replay_valid_through,
        },
        execution: &intent.execution_route,
        issuer: actor,
        crypto: provider,
        provider_view,
    }))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalTransferReadPurpose {
    LiveOriginalOwner,
    OriginalStartedCustody,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalTransferReadIntent {
    pub route: MetaScopeRoute,
    pub selector: meta_protocol::journal::command::JournalEventSelector,
    pub terminal: bool,
    pub purpose: JournalTransferReadPurpose,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalTransferObservation {
    pub primary_revision: u64,
    pub transfer: journal::JournalSelectedTransfer,
    pub policy: meta_protocol::journal::provider::QueryJournalProviderPolicy,
    pub policy_sha256: [u8; 32],
    pub acceptance_sha256: [u8; 32],
    pub purpose: JournalTransferReadPurpose,
    pub valid_through: Option<meta_protocol::command::InstantValue>,
}
/// No arbitrary object lookup: exact selected original transfer and exact
/// role8 actor. Live read allows a newly qualified independent verifier only
/// after durable ACK. Original historical custody permits only the same
/// starter to resolve a known ACK, never new SDK work or publish rights.
pub fn read_query_journal_transfer(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    intent: &QueryJournalTransferReadIntent,
    actor: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<QueryJournalTransferObservation>> {
    let mut selected = selected_for_read(view, g, applied, membership, limits);
    let Some((current, authority, acceptance_sha256)) = current_provider(
        &mut selected,
        &intent.route,
        actor.certificate_sha256,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    if &current != actor {
        return Ok(None);
    }
    // The transfer uses exactly these actor, clock, policy, route and recovery
    // records too. Keep them charged to this one selected read before adding
    // the query pair, optional owner and initial admission.
    selected_transfer(
        selected,
        intent,
        &current,
        now,
        provider,
        authority,
        acceptance_sha256,
    )
}

fn selected_transfer(
    mut selected: Selected<'_, '_>,
    intent: &QueryJournalTransferReadIntent,
    actor: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
    authority: QueryJournalProviderAuthority,
    acceptance_sha256: [u8; 32],
) -> io::Result<Option<QueryJournalTransferObservation>> {
    use meta_protocol::source::input::FrameTransferPhase;
    let route = &intent.route;
    let applied = selected.applied;
    let max = authority.policy.maximum_event_bytes;
    let Some((pr, record)) = selected_record(&mut selected, &intent.selector.query_id, max)? else {
        return Ok(None);
    };
    let expected_index = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let Some((ir, index)) = selected_index(
        &mut selected,
        &expected_index.principal,
        expected_index.idempotency_key_sha256,
    )?
    else {
        if selected.exhausted {
            return Ok(None);
        }
        return Err(err(
            "query journal current transfer missing original idempotency",
        ));
    };
    if ir != pr || index != expected_index {
        return Err(err("query journal current transfer primary/index mismatch"));
    }
    if intent
        .selector
        .require(&record, intent.terminal, max)
        .is_err()
    {
        return Ok(None);
    }
    let transfer = record
        .selected_transfer_observation(intent.terminal, max)
        .map_err(err)?;
    let exact_starter = transfer.starter.as_ref().is_some_and(|s| {
        s.certificate_sha256 == actor.certificate_sha256
            && s.enrollment_revision == actor.enrollment_revision
    });
    let mut valid_through = None;
    match intent.purpose {
        JournalTransferReadPurpose::OriginalStartedCustody => {
            if !exact_starter || matches!(transfer.phase, FrameTransferPhase::Reserved) {
                return Ok(None);
            }
        }
        JournalTransferReadPurpose::LiveOriginalOwner => {
            if matches!(record, QueryJournalRecord::Closed { .. }) {
                return Ok(None);
            }
            if matches!(transfer.phase, FrameTransferPhase::Started { .. }) && !exact_starter {
                return Ok(None);
            }
            let Some(floor) = selected_floor_deadline(&mut selected, route, now, applied)? else {
                return Ok(None);
            };
            let (original, subject) = owner_and_subject(&record);
            let candidate = match (intent.terminal, record.shuffle_successor()) {
                (true, Some(owner)) => shuffle_terminal(&mut selected, route, owner, &record, now)?,
                _ => selected.ddl_owner(original, route, now)?,
            };
            let Some(live) = candidate else {
                return Ok(None);
            };
            let mut expires = live
                .anchor
                .anchor
                .expires_at
                .min(live.member_expires_at)
                .min(floor);
            if !intent.terminal {
                let Some(admission) = current_admission(
                    &mut selected,
                    route,
                    &intent.selector.query_id,
                    subject,
                    now,
                    provider,
                )?
                else {
                    return Ok(None);
                };
                let Some(until) = quality::initial_expiry(&mut selected, &live, &admission, now)?
                else {
                    return Ok(None);
                };
                expires = expires.min(until);
            }
            valid_through = Some(expires);
        }
    }
    if selected.exhausted {
        return Ok(None);
    }
    Ok(Some(QueryJournalTransferObservation {
        primary_revision: pr,
        transfer,
        policy_sha256: authority.policy.commitment().map_err(err)?,
        policy: authority.policy,
        acceptance_sha256,
        purpose: intent.purpose,
        valid_through,
    }))
}

/// Exact ingress START preflight uses the same current selected live transfer
/// and min original lease/frozen admission/recovery floor as Apply. A request
/// is refused rather than rewriting its stable absolute deadline.
pub fn qualify_query_journal_start(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    intent: &QueryJournalTransferReadIntent,
    actor: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    deadline: meta_protocol::command::InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    if intent.purpose != JournalTransferReadPurpose::LiveOriginalOwner {
        return Ok(false);
    }
    // START originates from the command's original transport proof. Preserve
    // its route and actor checks before testing the clock and policy.
    let mut selected = selected_for_read(view, g, applied, membership, limits);
    let Some((route, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(false);
    };
    if route != intent.route
        || !selected.require_transport_subject(
            &RootActorRole::QueryJournalProvider,
            actor.certificate_sha256,
            Some(actor.enrollment_revision),
            actor,
            &route,
            applied,
        )?
        || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
    {
        return Ok(false);
    }
    let Some((authority, acceptance_sha256)) = selected_journal_policy(&mut selected, provider)?
    else {
        return Ok(false);
    };
    let Some(selected) = selected_transfer(
        selected,
        intent,
        actor,
        now,
        provider,
        authority,
        acceptance_sha256,
    )?
    else {
        return Ok(false);
    };
    Ok(matches!(
        selected.transfer.phase,
        meta_protocol::source::input::FrameTransferPhase::Reserved
    ) && selected
        .valid_through
        .is_some_and(|h| journal::require_start_deadline(now, deadline, h).is_ok()))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalAcceptedFrameIdentity {
    pub query_id: String,
    pub primary_revision: u64,
    pub acceptance_sha256: [u8; 32],
    pub reference_sha256: [u8; 32],
    pub terminal: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryJournalAcceptedFrameObservation {
    pub identity: QueryJournalAcceptedFrameIdentity,
    pub canonical_reference: Vec<u8>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedJournalClaim {
    pub accepted: QueryJournalAcceptanceObservation,
    pub accepted_frame: QueryJournalAcceptedFrameObservation,
    pub terminal_frame: Option<QueryJournalAcceptedFrameObservation>,
    pub issuer: meta_protocol::source::transport::SourceTransportActor,
    pub provider_actor: meta_protocol::source::transport::SourceTransportActor,
    pub policy: meta_protocol::journal::provider::QueryJournalProviderPolicy,
    pub policy_sha256: [u8; 32],
    pub provider_acceptance_sha256: [u8; 32],
    pub canonical_body: Vec<u8>,
}
/// Select the intended dedicated role8 from genuine current root/process state.
/// The caller's certificate digest is a selector, not permission. This is
/// paired with the independent current role4 original accepted read below.
fn select_journal_provider_actor(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    cert: [u8; 32],
) -> io::Result<Option<meta_protocol::source::transport::SourceTransportActor>> {
    let Some((root, _)) = selected.active_route(ROOT_DIRECTORY_SCOPE)? else {
        return Ok(None);
    };
    let Some((registry, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    if &registry != target {
        return Ok(None);
    }
    let Some(raw) =
        selected.get(directory::actor_enrollment_key(selected.generation, cert).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (revision, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let expected = RootActorProcess::for_actor(&actor).map_err(err)?;
    let Some(process) = selected.get(expected.key(selected.generation).map_err(err)?)? else {
        return Ok(None);
    };
    if selected.exhausted {
        return Ok(None);
    }
    Ok(
        meta_protocol::source::transport::SourceTransportActor::from_selected(
            &RootActorRole::QueryJournalProvider,
            root,
            registry,
            target,
            cert,
            &raw,
            &process,
            selected.applied,
        )
        .ok(),
    )
}
/// Current role8 self only. The actual RPC supplies its own mTLS digest,
/// not a request identity; no original query/physical I/O authority is minted.
pub fn read_current_query_journal_provider_actor(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    tls_certificate: [u8; 32],
    now: meta_protocol::command::InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<meta_protocol::source::transport::SourceTransportActor>> {
    let mut selected = selected_for_read(view, g, applied, membership, limits);
    Ok(
        current_provider(&mut selected, target, tls_certificate, now, crypto)?
            .map(|(actor, _, _)| actor),
    )
}

fn current_provider(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    certificate: [u8; 32],
    now: meta_protocol::command::InstantValue,
    crypto: &rustls::crypto::CryptoProvider,
) -> io::Result<
    Option<(
        meta_protocol::source::transport::SourceTransportActor,
        QueryJournalProviderAuthority,
        [u8; 32],
    )>,
> {
    if !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)? {
        return Ok(None);
    }
    let Some((authority, digest)) = selected_journal_policy(selected, crypto)? else {
        return Ok(None);
    };
    let Some(actor) = select_journal_provider_actor(selected, target, certificate)? else {
        return Ok(None);
    };
    Ok(Some((actor, authority, digest)))
}
/// A claim can only be assembled from the exact selected issuer, original
/// acceptance and a separately authorized provider. Both frame identities
/// bind the same canonical body, policy and provider.
impl PinnedJournalAcceptance<'_, '_> {
    /// Point-in-time execution status. This is not a capability to fetch a frame.
    pub fn execution_retired(&self) -> Option<bool> {
        self.execution_retired
    }

    pub fn observation(&self) -> &QueryJournalAcceptanceObservation {
        &self.observation
    }

    pub fn frames(
        mut self,
        intended_provider_certificate: [u8; 32],
        expected: Option<(
            &meta_protocol::source::transport::SourceTransportActor,
            &QueryJournalAcceptedFrameIdentity,
            Option<&QueryJournalAcceptedFrameIdentity>,
        )>,
    ) -> io::Result<Option<SelectedJournalClaim>> {
        let accepted = self.observation;
        if expected.is_some_and(|(_, _, terminal)| {
            terminal.is_some() != accepted.acceptance.terminal.is_some()
        }) {
            return Ok(None);
        }
        let Some(provider_actor) = select_journal_provider_actor(
            &mut self.provider_view,
            self.execution,
            intended_provider_certificate,
        )?
        else {
            return Ok(None);
        };
        let Some((authority, provider_acceptance_sha256)) =
            selected_journal_policy(&mut self.provider_view, self.crypto)?
        else {
            return Ok(None);
        };
        let policy_sha256 = authority.policy.commitment().map_err(err)?;
        let maximum = accepted.maximum_event_bytes;
        let reference = accepted
            .acceptance
            .canonical_event_reference(false, maximum)
            .map_err(err)?;
        let canonical_body = accepted
            .acceptance
            .canonical_accepted_bytes(maximum)
            .map_err(err)?;
        let acceptance_sha256 = Sha256::digest(&canonical_body).into();
        let frame = |terminal: bool, canonical_reference: Vec<u8>| {
            let identity = QueryJournalAcceptedFrameIdentity {
                query_id: accepted.acceptance.original_owner.execution_id.clone(),
                primary_revision: accepted.primary_revision,
                acceptance_sha256,
                reference_sha256: Sha256::digest(&canonical_reference).into(),
                terminal,
            };
            QueryJournalAcceptedFrameObservation {
                identity,
                canonical_reference,
            }
        };
        let accepted_frame = frame(false, reference);
        if expected.is_some_and(|(provider, original, _)| {
            original != &accepted_frame.identity || provider != &provider_actor
        }) {
            return Ok(None);
        }
        let terminal_frame = if accepted.acceptance.terminal.is_some() {
            let reference = accepted
                .acceptance
                .canonical_event_reference(true, maximum)
                .map_err(err)?;
            let terminal = frame(true, reference);
            if expected.is_some_and(|(_, _, original)| original != Some(&terminal.identity)) {
                return Ok(None);
            }
            Some(terminal)
        } else {
            None
        };
        Ok(Some(SelectedJournalClaim {
            accepted,
            accepted_frame,
            terminal_frame,
            issuer: self.issuer.clone(),
            provider_actor,
            policy: authority.policy,
            policy_sha256,
            provider_acceptance_sha256,
            canonical_body,
        }))
    }
}

/// Dispatch and retirement consult the same primary under the execution
/// transaction. A missing record has different semantics for the two actions.
pub(crate) fn execution_journal(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &str,
    max_event_bytes: u64,
    batch: Option<&mut AtomicBatch>,
) -> io::Result<Option<(u64, QueryJournalRecord)>> {
    let key = journal::query_acceptance_key(generation, query).map_err(err)?;
    let raw = view.read(Family::State, &key).map_err(err)?;
    if let Some(batch) = batch {
        batch
            .compare(Family::State, &key, raw.as_deref())
            .map_err(err)?;
    }
    let Some(bytes) = raw else {
        return Ok(None);
    };
    let (revision, record) = QueryJournalRecord::decode(&bytes, max_event_bytes).map_err(err)?;
    prior(revision, applied.index)?;
    record.require_at(applied).map_err(err)?;
    if record.query_id() != query {
        return Err(err("execution journal identity mismatch"));
    }
    Ok(Some((revision, record)))
}

/// The proposed execution marker and the journal limit of its owning scope.
pub(crate) struct WorkReservation<'a> {
    pub anchor: &'a AnchorState,
    pub command: &'a owner::ExecutionOwnerCommand,
    pub action: &'a owner::ExecutionAction,
    pub deadline: meta_protocol::command::InstantValue,
    pub max_event_bytes: u64,
}

/// Only the committed, still open admission of the exact original process
/// may start local work. A pending terminal transfer already closes admission.
pub(crate) fn permits_coordinator_work(
    view: &ReadView<'_>,
    hard: &crate::SelectedHardState,
    reservation: WorkReservation<'_>,
    batch: &mut AtomicBatch,
    capacity: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    let WorkReservation {
        anchor,
        action,
        command,
        deadline,
        max_event_bytes,
    } = reservation;
    let generation = hard.generation;
    let applied = hard
        .applied
        .ok_or_else(|| err("work before applied baseline"))?;
    let grant = &anchor.anchor;
    let Some((revision, record)) = execution_journal(
        view,
        generation,
        applied,
        &grant.execution_id,
        max_event_bytes,
        Some(batch),
    )?
    else {
        return Ok(false);
    };
    let Some(accepted) = record.active_accepted() else {
        return Ok(false);
    };
    let original = &accepted.original_owner;
    if anchor.query_tenant.as_deref() != Some(accepted.subject.tenant.as_str())
        || original.owner_id != grant.owner_id
        || original.owner_incarnation != grant.owner_incarnation
        || original.fence != grant.fencing_token
        || original.coordinator_certificate_sha256 != command.certificate_sha256
        || original.coordinator_enrollment_revision != command.enrollment_revision
    {
        return Ok(false);
    }
    let index = QueryJournalIdempotency::for_record(&record, max_event_bytes).map_err(err)?;
    let key =
        journal::query_idempotency_key(generation, &index.principal, index.idempotency_key_sha256)
            .map_err(err)?;
    let raw = crate::preimage::need(view, Family::Auxiliary, &key)?;
    if raw != index.encode(revision).map_err(err)? {
        return Err(err("coordinator work journal primary/index mismatch"));
    }
    batch
        .compare(Family::Auxiliary, &key, Some(&raw))
        .map_err(err)?;
    // Journal acceptance can outlive the admission which authorized it. Recheck from
    // this same view only for the first dispatch, never for exit or receipt replay.
    let mut selected =
        Selected::at_prior_committed(view, generation, applied, hard.membership.clone(), capacity);
    let Some(admission) = current_admission(
        &mut selected,
        &command.route,
        &grant.execution_id,
        &accepted.subject,
        command.observed_at,
        provider,
    )?
    else {
        return Ok(false);
    };
    if matches!(action, owner::ExecutionAction::AcquireQualityRead { .. })
        && (accepted.assignment_statement_sha256.is_some()
            || matches!(
                admission.origin,
                meta_protocol::source::query::QueryOrigin::ScheduledQuality { .. }
                    | meta_protocol::source::query::QueryOrigin::ScheduledCdc(_)
                    | meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(_)
            ))
    {
        return Ok(false);
    }
    let mut horizon = admission.expires_at.min(grant.expires_at);
    if let meta_protocol::source::query::QueryOrigin::ScheduledCdc(run) = admission.origin {
        let Some(until) = selected.scheduled_cdc_until(
            run,
            &admission.owner,
            Some(original),
            command.observed_at,
        )?
        else {
            return Ok(false);
        };
        horizon = horizon.min(until);
    }
    if let meta_protocol::source::query::QueryOrigin::ScheduledRun(run) = admission.origin {
        let Some(until) = selected.scheduled_run_until(
            run,
            &admission.owner,
            Some(original),
            command.observed_at,
        )?
        else {
            return Ok(false);
        };
        horizon = horizon.min(until);
    }
    if let meta_protocol::source::query::QueryOrigin::ScheduledMaterialization(run) = admission.origin {
        let Some(until) = selected.scheduled_materialization_until(
            run, &admission.owner, Some(original), command.observed_at,
        )? else { return Ok(false) };
        horizon = horizon.min(until);
    }
    if selected.exhausted
        || record.require_original_admission(&admission).is_err()
        || journal::require_start_deadline(command.observed_at, deadline, horizon).is_err()
    {
        return Ok(false);
    }
    // Both selectors depend on the same routes, processes and clocks. Only
    // identical bytes (including absence) can share a comparison at commit.
    for ((family, key), value) in &selected.raw {
        batch
            .compare_shared(*family, key, value.as_deref())
            .map_err(err)?;
    }
    Ok(true)
}

/// A request that never reserved a journal event has no pending work here.
/// An existing reservation holds the charge through the terminal commit.
pub(crate) fn permits_retirement(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &str,
    max_event_bytes: u64,
    batch: Option<&mut AtomicBatch>,
) -> io::Result<bool> {
    Ok(
        execution_journal(view, generation, applied, query, max_event_bytes, batch)?
            .is_none_or(|(_, record)| record.permits_retirement()),
    )
}

/// A parsed foreground DDL cannot be authorized by a session alone. Join its original
/// admission to the accepted open journal and its exact idempotency index in this view.
/// Metadata-only access to the genuine active accepted foreground owner. Does not authorize any I/O.
pub(in crate::source) fn original_dataset_acceptance(s:&mut Selected<'_, '_>,query:&str)
        ->io::Result<Option<(published::DdlExecutionOwner,[u8;32])>> {
    let Some((revision,record))=selected_record(s,query,meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES)? else{return Ok(None)};
    let Some(a)=record.accepted() else{return Ok(None)};
    let idx=QueryJournalIdempotency::for_record(&record,meta_protocol::journal::provider::MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
    if a.terminal.is_some() || a.assignment_statement_sha256.is_some() || a.original_owner.execution_id!=query ||
        selected_index(s,&idx.principal,idx.idempotency_key_sha256)?!=Some((revision,idx)) || s.exhausted{return Ok(None)}
    Ok(Some((a.original_owner.clone(),a.accepted.acceptance_sha256)))
}

pub(super) fn permits_ddl_statement(
    selected: &mut Selected<'_, '_>,
    owner: &published::DdlExecutionOwner,
    acceptance_sha256: [u8; 32],
    admission: &OriginalQueryAdmission,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    if admission.origin.maintenance_term().is_some() {
        return Ok(false);
    }
    permits_active_statement(selected, owner, acceptance_sha256, admission, now, provider)
}

pub(super) fn permits_active_statement(
    selected: &mut Selected<'_, '_>,
    owner: &published::DdlExecutionOwner,
    acceptance_sha256: [u8; 32],
    admission: &OriginalQueryAdmission,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<bool> {
    if !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)? {
        return Ok(false);
    }
    let Some((policy, _)) = selected_journal_policy(selected, provider)? else {
        return Ok(false);
    };
    let max = policy.policy.maximum_event_bytes;
    let Some((revision, record)) = selected_record(selected, &owner.execution_id, max)? else {
        return Ok(false);
    };
    let Some(accepted) = record.active_accepted() else {
        return Ok(false);
    };
    if accepted.original_owner != *owner
        || accepted.subject != admission.owner
        || accepted.accepted.acceptance_sha256 != acceptance_sha256
        || accepted.assignment_statement_sha256.is_some()
        || record.require_original_admission(admission).is_err()
    {
        return Ok(false);
    }
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let index = selected_index(
        selected,
        &expected.principal,
        expected.idempotency_key_sha256,
    )?;
    if selected.exhausted {
        return Ok(false);
    }
    if index != Some((revision, expected)) {
        return Err(err("DDL journal primary/index mismatch"));
    }
    Ok(true)
}
