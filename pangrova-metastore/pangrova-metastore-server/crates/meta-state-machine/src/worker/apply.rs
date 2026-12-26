//! Worker typed stage of the sole StateMachine apply. No independent commit,
//! clock, backend or response authority. Read exact current generation, stage
//! compare preimages, state, quota, receipt and clock in the caller's batch.
use meta_protocol::{
    capability::OriginalInventoryValidator,
    command::InstantValue,
    root::directory::{
        self, GroupDescriptor, RootActorEnrollment, RootActorProcess, RouteState, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{self, OperationReceipt, ReceiptBudget},
    storage::{
        max_encoded_envelope_bytes, MembershipLimits, PersistedLogId, PersistedStoredMembership,
    },
    worker::{
        self, WorkerAction, WorkerCommand, WorkerInput, WorkerLeaseRecord, WorkerMember,
        WorkerOutcome, WorkerReceipt, WorkerRegistrationRecord, WorkerRegistryBudget,
        WorkerRejection, WorkerRetiredIdentity, MAX_WORKER_MEMBER_RECEIPT_PAYLOAD,
        MAX_WORKER_SMALL_PAYLOAD, MAX_WORKER_STATIC_PAYLOAD,
    },
};
use meta_storage::{AtomicBatch, BatchLimits, Family, ReadView};
use std::io;

pub(super) fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
pub(super) fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn prior(rev: u64, previous: Option<u64>) -> io::Result<()> {
    if rev > previous.unwrap_or(0) {
        return Err(err(
            "worker record revision exceeds selected applied boundary",
        ));
    }
    Ok(())
}
fn compare(
    view: &ReadView<'_>,
    batch: &mut AtomicBatch,
    family: Family,
    key: &[u8],
) -> io::Result<Option<Vec<u8>>> {
    let raw = view.read(family, key).map_err(ioerr)?;
    batch.compare(family, key, raw.as_deref()).map_err(ioerr)?;
    Ok(raw)
}
fn required(
    view: &ReadView<'_>,
    batch: &mut AtomicBatch,
    family: Family,
    key: &[u8],
) -> io::Result<Vec<u8>> {
    compare(view, batch, family, key)?
        .ok_or_else(|| err("provisioned worker scope is missing required record"))
}

/// Physical readiness for the committed policy. Not a logical quota, not a
/// caller-selected policy. Insufficient local capacity must fail storage startup
/// before the group accepts Worker command features; never choose a different
/// logical outcome on different voters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerApplyLimits {
    pub max_receipt_payload: usize,
}
impl WorkerApplyLimits {
    pub fn require_physical(
        self,
        limits: BatchLimits,
        membership_payload: usize,
    ) -> io::Result<()> {
        if self.max_receipt_payload < MAX_WORKER_MEMBER_RECEIPT_PAYLOAD {
            return Err(err("worker committed receipt capacity not serviceable"));
        }
        let key = worker::max_worker_key_bytes().max(state::max_state_key_bytes());
        let static_size = max_encoded_envelope_bytes(MAX_WORKER_STATIC_PAYLOAD).map_err(ioerr)?;
        let small = max_encoded_envelope_bytes(
            MAX_WORKER_SMALL_PAYLOAD
                .max(self.max_receipt_payload)
                .max(membership_payload)
                .max(16_384),
        )
        .map_err(ioerr)?;
        let watch_slot = usize::try_from(meta_protocol::watch::max_slot_bytes().map_err(ioerr)?)
            .map_err(ioerr)?;
        let group = max_encoded_envelope_bytes(300_000).map_err(ioerr)?;
        let value = static_size.max(small).max(watch_slot).max(group);
        // Two actual large registration records (old compare and new put);
        // all other exact compares/writes are small, including original outer
        // generation, progress, membership and activation checks.
        let entries = 48usize;
        let bytes = entries
            .checked_mul(key)
            .and_then(|n| n.checked_add(static_size.checked_mul(2)?))
            .and_then(|n| n.checked_add(group))
            .and_then(|n| n.checked_add(small.max(watch_slot).checked_mul(entries - 3)?))
            .ok_or_else(|| err("worker physical batch bound overflow"))?;
        if !limits.covers(entries, key, value, bytes) {
            return Err(err(
                "physical group batch cannot serve worker committed policy",
            ));
        }
        Ok(())
    }
    fn require_budget(self, budget: &ReceiptBudget) -> io::Result<()> {
        worker::require_full_worker_receipt_policy(budget).map_err(ioerr)?;
        if usize::try_from(budget.max_receipt_payload).map_err(ioerr)? > self.max_receipt_payload {
            return Err(err(
                "local physical capacity cannot serve committed worker receipt policy",
            ));
        }
        Ok(())
    }
}

/// Same sole pinned capability parser for deterministic apply and snapshot
/// static-record validation. False is invalid input; local pin failure is I/O.
pub fn verify_inventory(bytes: &[u8]) -> io::Result<bool> {
    static VALIDATOR: std::sync::OnceLock<Result<OriginalInventoryValidator, &'static str>> =
        std::sync::OnceLock::new();
    let validator = VALIDATOR
        .get_or_init(OriginalInventoryValidator::from_pinned_source)
        .as_ref()
        .map_err(ioerr)?;
    Ok(validator.validate(bytes).is_ok())
}

fn denied(command: &WorkerCommand, revision: u64, reason: WorkerRejection) -> WorkerReceipt {
    WorkerReceipt {
        identity: command.intent.identity.clone(),
        operation_id: command.intent.operation_id.clone(),
        intent_sha256: command.intent_sha256,
        applied_revision: revision,
        absolute_deadline: command.intent.absolute_deadline,
        outcome: WorkerOutcome::Rejected(reason),
    }
}

/// Run before the *sole* shared hot/archive operation gate. This checks the
/// same selected generation, original root role, permanent process, directory
/// and membership; it neither grants a role nor writes Worker state. Returned
/// root floor is used only for genuinely new effects after receipt resolution.
pub(crate) struct AuthorizedWorker {
    pub root_floor: InstantValue,
    pub qualified_worker_pool_id: Option<String>,
}

pub(super) fn authorize(
    view: &ReadView<'_>,
    g: u64,
    command: &WorkerCommand,
    applied: PersistedLogId,
    previous: Option<PersistedLogId>,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
) -> io::Result<Result<AuthorizedWorker, WorkerReceipt>> {
    command.validate().map_err(ioerr)?;
    let deny = |reason| Ok(Err(denied(command, applied.index, reason)));
    let Some(before) = previous else {
        return deny(WorkerRejection::StaleRoute);
    };
    let prev = Some(before.index);
    let registry = &command.route;
    // No valid runtime registry before original signed root ready + recovery release.
    let marker_raw = required(view, batch, Family::HardState, ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(ioerr)?;
    if marker.committed_at.is_none_or(|v| !v.at_or_before(before))
        || marker
            .ready
            .as_ref()
            .is_none_or(|v| !v.ready_at.at_or_before(before))
        || marker
            .retention_released
            .as_ref()
            .is_none_or(|v| !v.released_at.at_or_before(before))
    {
        return deny(WorkerRejection::StaleRoute);
    }
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
    let root_raw = required(view, batch, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(ioerr)?;
    prior(root.directory_revision, prev)?;
    let root_route = root.binding().map_err(ioerr)?;
    if root.state != RouteState::Active
        || root.transfer_id.is_some()
        || root_route.scope_id != ROOT_DIRECTORY_SCOPE
        || root_route.cluster_incarnation != registry.cluster_incarnation
        || root_route.group_id != registry.group_id
    {
        return deny(WorkerRejection::StaleRoute);
    }
    let root_route_key = state::route_key(g, ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
    let root_route_raw = required(view, batch, Family::State, &root_route_key)?;
    let (rr, selected_root, _) = state::decode_route(&root_route_raw).map_err(ioerr)?;
    prior(rr, prev)?;
    if selected_root != root_route {
        return deny(WorkerRejection::StaleRoute);
    }
    let registry_key = directory::scope_key(g, &registry.scope_id).map_err(ioerr)?;
    let Some(registry_raw) = compare(view, batch, Family::State, &registry_key)? else {
        return deny(WorkerRejection::StaleRoute);
    };
    let directory = ScopeRoute::decode(&registry_raw).map_err(ioerr)?;
    prior(directory.directory_revision, prev)?;
    if directory.state != RouteState::Active
        || directory.transfer_id.is_some()
        || directory.binding().map_err(ioerr)? != *registry
    {
        return deny(WorkerRejection::StaleRoute);
    }
    if !crate::root::admin::scope_qualified(view, g, &directory, before, batch)? {
        return deny(WorkerRejection::StaleRoute);
    }
    // Current route comparison is owned by the shared receipt gate (replay)
    // or original Worker planner (new operation), never independently duplicated.
    let key = state::route_key(g, &registry.scope_id).map_err(ioerr)?;
    let Some(raw) = view.read(Family::State, &key).map_err(ioerr)? else {
        return deny(WorkerRejection::StaleRoute);
    };
    let (rev, selected, activation) = state::decode_route(&raw).map_err(ioerr)?;
    prior(rev, prev)?;
    if selected != *registry || activation != command.activation_version {
        return deny(WorkerRejection::StaleRoute);
    }
    let group_key = directory::group_key(g, &root_route.group_id).map_err(ioerr)?;
    let group_raw = required(view, batch, Family::State, &group_key)?;
    let (gr, group) = GroupDescriptor::decode(&group_raw).map_err(ioerr)?;
    prior(gr, prev)?;
    // Original ApplyCore already compares the physical applied membership.
    let membership_raw = view
        .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
        .map_err(ioerr)?
        .ok_or_else(|| err("worker authority missing actual applied membership"))?;
    let membership =
        PersistedStoredMembership::decode(&membership_raw, membership_limits).map_err(ioerr)?;
    let required_features = worker::FEATURE_WORKER_REGISTRY
        | directory::FEATURE_ROOT_DIRECTORY
        | meta_protocol::receipt::archive::retention::FEATURE_ARCHIVE
        | meta_protocol::watch::FEATURE_WATCH_JOURNAL;
    if group.cluster_incarnation != registry.cluster_incarnation
        || group.group_id != registry.group_id
        || group.capability_set & required_features != required_features
        || group
            .require_current_membership(&membership, before)
            .is_err()
    {
        return deny(WorkerRejection::StaleRoute);
    }
    let actor_key =
        directory::actor_enrollment_key(g, command.authority.certificate_sha256).map_err(ioerr)?;
    let Some(actor_raw) = compare(view, batch, Family::State, &actor_key)? else {
        return deny(WorkerRejection::Fenced);
    };
    let (ar, actor) = RootActorEnrollment::decode(&actor_raw).map_err(ioerr)?;
    prior(ar, prev)?;
    if actor.certificate_sha256 != command.authority.certificate_sha256 {
        return Err(err("worker root enrollment key mismatch"));
    }
    let expected_process = RootActorProcess::for_actor(&actor).map_err(ioerr)?;
    let process_key = expected_process.key(g).map_err(ioerr)?;
    let process_raw = required(view, batch, Family::State, &process_key)?;
    let (pr, process) = RootActorProcess::decode(&process_raw).map_err(ioerr)?;
    prior(pr, prev)?;
    if process != expected_process {
        return Err(err("worker root permanent process index mismatch"));
    }
    if !command
        .authority
        .matches_current(
            &command.intent.identity,
            &root_route,
            registry,
            ar,
            &actor,
            pr,
            &process,
        )
        .map_err(ioerr)?
    {
        return deny(WorkerRejection::Fenced);
    }
    // Actual original generated capability contract, not a digest or Java relay.
    // Invalid caller facts fail closed without creating a durable operation receipt.
    if let WorkerAction::Register { registration, .. } = &command.intent.action {
        if !verify_inventory(&registration.capability_inventory)? {
            return deny(WorkerRejection::QualificationMismatch);
        }
    }
    let clock_key = state::clock_key(g, ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
    let clock_raw = required(view, batch, Family::State, &clock_key)?;
    let (cr, root_floor) = state::decode_clock(&clock_raw).map_err(ioerr)?;
    prior(cr, prev)?;
    Ok(Ok(AuthorizedWorker {
        root_floor,
        qualified_worker_pool_id: actor.qualified_worker_pool_id,
    }))
}

/// No view read, state change or clock floor update is performed after stale
/// route. An existing operation receipt is read by the same shared operation
/// key and exact typed decoder; there is no second ledger or fallback.
pub(super) fn stage(
    view: &ReadView<'_>,
    generation: u64,
    command: &WorkerCommand,
    applied: PersistedLogId,
    previous_id: Option<PersistedLogId>,
    batch: &mut AtomicBatch,
    limits: WorkerApplyLimits,
    authority: AuthorizedWorker,
) -> io::Result<WorkerReceipt> {
    let revision = applied.index;
    let previous = previous_id.map(|p| p.index);
    command.validate().map_err(ioerr)?;
    let scope = &command.intent.scope_id;
    let route_key = state::route_key(generation, scope).map_err(ioerr)?;
    let Some(route_raw) = compare(view, batch, Family::State, &route_key)? else {
        return WorkerReceipt::stale_route(command, revision).map_err(ioerr);
    };
    let (route_rev, route, activation) = state::decode_route(&route_raw).map_err(ioerr)?;
    prior(route_rev, previous)?;
    if route.scope_id != *scope {
        return Err(err("durable route key/scope mismatch"));
    }
    if route != command.route || activation != command.activation_version {
        return WorkerReceipt::stale_route(command, revision).map_err(ioerr);
    }
    let clock_key = state::clock_key(generation, scope).map_err(ioerr)?;
    let clock_raw = required(view, batch, Family::State, &clock_key)?;
    let (clock_rev, clock_floor) = state::decode_clock(&clock_raw).map_err(ioerr)?;
    prior(clock_rev, previous)?;
    let receipt_budget_key = state::receipt_budget_key(generation, scope).map_err(ioerr)?;
    let receipt_budget_raw = required(view, batch, Family::State, &receipt_budget_key)?;
    let (receipt_budget_rev, receipt_budget) =
        ReceiptBudget::decode(&receipt_budget_raw).map_err(ioerr)?;
    prior(receipt_budget_rev, previous)?;
    limits.require_budget(&receipt_budget)?;
    let receipt_key =
        state::receipt_key(generation, scope, &command.intent.operation_id).map_err(ioerr)?;
    let receipt_raw = compare(view, batch, Family::Auxiliary, &receipt_key)?;
    // Same original finite receipt namespace across all typed commands.
    // A different typed operation using the same ID is an exact conflict, not an
    // unrecognized value to overwrite. Same intent digest with wrong kind is
    // corruption and stops apply.
    let existing = receipt_raw
        .as_ref()
        .map(|raw| {
            state::decode_operation_receipt(
                raw,
                receipt_budget.max_receipt_payload as usize,
                receipt_budget.max_roster_anchors as usize,
            )
        })
        .transpose()
        .map_err(ioerr)?;
    let worker_receipt = if let Some(existing) = existing {
        if existing.operation_id().map_err(ioerr)? != command.intent.operation_id.as_slice() {
            return Err(err("shared operation receipt key mismatch"));
        }
        prior(existing.applied_revision().map_err(ioerr)?, previous)?;
        match existing {
            OperationReceipt::Worker(receipt) => Some(receipt),
            OperationReceipt::RootActor(_)
            | OperationReceipt::RootScope(_)
            | OperationReceipt::CoordinatorMembership(_)
            | OperationReceipt::RootRecoveryAnchor(_)
            | OperationReceipt::ExecutionOwner(_)
            | OperationReceipt::RootEmergency(_)
            | OperationReceipt::RootGroup(_)
            | OperationReceipt::SourceAuthority(_)
            | OperationReceipt::QueryJournal(_)
            | OperationReceipt::TaskWindow(_) => {
                return Err(err("foreign singleton receipt in worker registry scope"))
            }
        }
    } else {
        None
    };
    let worker_budget_key = worker::worker_budget_key(generation, scope).map_err(ioerr)?;
    let worker_budget_raw = required(view, batch, Family::State, &worker_budget_key)?;
    let (worker_budget_rev, worker_budget) =
        WorkerRegistryBudget::decode(&worker_budget_raw).map_err(ioerr)?;
    prior(worker_budget_rev, previous)?;

    // Replay is immutable by receipt, must not touch current member or tombstones.
    if worker_receipt.is_some() {
        let plan = worker::plan_worker_mutation(
            WorkerInput {
                qualified_worker_pool_id: authority.qualified_worker_pool_id.as_deref(),
                route: &route,
                activation_version: activation,
                clock_floor,
                current: None,
                receipt: worker_receipt.as_ref(),
                prior_retired_identity: None,
                displaced_retired_identity: None,
                receipt_budget: &receipt_budget,
                worker_budget: &worker_budget,
            },
            command,
            revision,
        )
        .map_err(ioerr)?;
        if plan.changed.is_some()
            || plan.retired.is_some()
            || plan.persist_receipt
            || plan.new_worker_budget.is_some()
            || plan.new_receipt_budget.is_some()
            || plan.new_clock_floor.is_some()
        {
            return Err(err("worker replay proposed a durable mutation"));
        }
        return Ok(plan.receipt);
    }

    if command.observed_at < clock_floor || command.observed_at < authority.root_floor {
        return Ok(denied(command, revision, WorkerRejection::Fenced));
    }
    let identity = &command.intent.identity;
    let registration_key = worker::registration_key(generation, scope, identity).map_err(ioerr)?;
    let lease_key = worker::lease_key(generation, scope, identity).map_err(ioerr)?;
    let registration_raw = compare(view, batch, Family::State, &registration_key)?;
    let lease_raw = compare(view, batch, Family::State, &lease_key)?;
    let current = match (&registration_raw, &lease_raw) {
        (Some(a), Some(b)) => {
            let r = WorkerRegistrationRecord::decode(a).map_err(ioerr)?;
            prior(r.revision, previous)?;
            let l = WorkerLeaseRecord::decode(b).map_err(ioerr)?;
            prior(l.revision, previous)?;
            if r.fence.identity.worker_id != identity.worker_id {
                return Err(err("worker registration key identity mismatch"));
            }
            Some(WorkerMember::join_records(r, l).map_err(ioerr)?)
        }
        (None, None) => None,
        _ => {
            return Err(err(
                "worker registration and lease must form one exact pair",
            ))
        }
    };
    let incoming_tombstone_key =
        worker::retired_identity_key(generation, scope, identity).map_err(ioerr)?;
    let incoming_raw = compare(view, batch, Family::Auxiliary, &incoming_tombstone_key)?;
    let incoming_tombstone = incoming_raw
        .as_ref()
        .map(|raw| WorkerRetiredIdentity::decode(raw))
        .transpose()
        .map_err(ioerr)?;
    if let Some(t) = &incoming_tombstone {
        prior(t.retired_revision, previous)?;
        if t.fence.identity != *identity {
            return Err(err("worker tombstone key identity mismatch"));
        }
    }
    let displaced = if let Some(old) = current.as_ref().filter(|m| m.fence.identity != *identity) {
        let k =
            worker::retired_identity_key(generation, scope, &old.fence.identity).map_err(ioerr)?;
        let raw = compare(view, batch, Family::Auxiliary, &k)?;
        let tombstone = raw
            .as_ref()
            .map(|raw| WorkerRetiredIdentity::decode(raw))
            .transpose()
            .map_err(ioerr)?;
        if let Some(t) = &tombstone {
            prior(t.retired_revision, previous)?;
            if t.fence != old.fence {
                return Err(err("worker predecessor tombstone identity mismatch"));
            }
        }
        Some((k, raw, tombstone))
    } else {
        None
    };
    let plan = worker::plan_worker_mutation(
        WorkerInput {
            qualified_worker_pool_id: authority.qualified_worker_pool_id.as_deref(),
            route: &route,
            activation_version: activation,
            clock_floor,
            current: current.as_ref(),
            receipt: None,
            prior_retired_identity: incoming_tombstone.as_ref(),
            displaced_retired_identity: displaced.as_ref().and_then(|(_, _, t)| t.as_ref()),
            receipt_budget: &receipt_budget,
            worker_budget: &worker_budget,
        },
        command,
        revision,
    )
    .map_err(ioerr)?;
    if let Some(next) = &plan.changed {
        if !plan.persist_receipt || next.revision != revision || next.fence.identity != *identity {
            return Err(err(
                "worker changed without original exact receipt and identity",
            ));
        }
        let (r, l) = next.split_records().map_err(ioerr)?;
        crate::watch::stage_worker_change(
            view,
            generation,
            scope,
            applied,
            previous_id,
            l.clone(),
            plan.registration_changed,
            batch,
        )?;
        let r = r.encode().map_err(ioerr)?;
        let l = l.encode().map_err(ioerr)?;
        let actual = worker::actual_record_bytes(&registration_key, &r)
            .map_err(ioerr)?
            .checked_add(worker::actual_record_bytes(&lease_key, &l).map_err(ioerr)?)
            .ok_or_else(|| err("worker encoded bytes overflow"))?;
        let previous_bytes = match (&registration_raw, &lease_raw) {
            (Some(a), Some(b)) => worker::actual_record_bytes(&registration_key, a)
                .map_err(ioerr)?
                .checked_add(worker::actual_record_bytes(&lease_key, b).map_err(ioerr)?)
                .ok_or_else(|| err("worker previous bytes overflow"))?,
            (None, None) => 0,
            _ => return Err(err("worker pair disappeared during plan")),
        };
        let mut expected = worker_budget;
        expected.used_bytes = expected
            .used_bytes
            .checked_sub(previous_bytes)
            .and_then(|n| n.checked_add(actual))
            .ok_or_else(|| err("worker occupancy bytes mismatch"))?;
        if current.is_none() {
            expected.used_members = expected
                .used_members
                .checked_add(1)
                .ok_or_else(|| err("worker occupancy member overflow"))?;
        }
        if plan.registration_changed {
            batch
                .put(Family::State, &registration_key, &r)
                .map_err(ioerr)?;
        } else if registration_raw.as_deref() != Some(r.as_slice()) {
            return Err(err(
                "unchanged worker registration differs from stored bytes",
            ));
        }
        batch.put(Family::State, &lease_key, &l).map_err(ioerr)?;
        if let Some(retired) = &plan.retired {
            let (k, raw) = if retired.fence.identity == *identity {
                (&incoming_tombstone_key, &incoming_raw)
            } else {
                let Some((k, raw, _)) = &displaced else {
                    return Err(err("worker retirement has no exact observed predecessor"));
                };
                (k, raw)
            };
            if raw.is_some()
                || retired.retired_revision != revision
                || current.as_ref().is_none_or(|m| m.fence != retired.fence)
            {
                return Err(err(
                    "worker retirement would overwrite or invent predecessor",
                ));
            }
            let value = retired.encode().map_err(ioerr)?;
            expected.used_retired_identities = expected
                .used_retired_identities
                .checked_add(1)
                .ok_or_else(|| err("retired worker occupancy overflow"))?;
            expected.used_bytes = expected
                .used_bytes
                .checked_add(worker::actual_record_bytes(k, &value).map_err(ioerr)?)
                .ok_or_else(|| err("retired worker occupancy bytes overflow"))?;
            batch.put(Family::Auxiliary, k, &value).map_err(ioerr)?;
        }
        if plan.new_worker_budget != (expected != worker_budget).then_some(expected) {
            return Err(err(
                "worker planner quota differs from exact encoded physical records",
            ));
        }
        if let Some(next_budget) = plan.new_worker_budget {
            batch
                .put(
                    Family::State,
                    &worker_budget_key,
                    &next_budget.encode(revision).map_err(ioerr)?,
                )
                .map_err(ioerr)?;
        }
    } else if plan.retired.is_some()
        || plan.registration_changed
        || plan.new_worker_budget.is_some()
    {
        return Err(err("worker rejection proposed a durable member mutation"));
    }
    match (plan.persist_receipt, plan.new_receipt_budget) {
        (true, Some(next_budget)) => {
            let value = plan
                .receipt
                .encode(receipt_budget.max_receipt_payload as usize)
                .map_err(ioerr)?;
            let bytes = worker::actual_record_bytes(&receipt_key, &value).map_err(ioerr)?;
            if plan.receipt.operation_id != command.intent.operation_id
                || plan.receipt.intent_sha256 != command.intent_sha256
                || plan.receipt.absolute_deadline != command.intent.absolute_deadline
                || plan.receipt.applied_revision != revision
                || receipt_budget.admit_encoded_bytes(bytes).map_err(ioerr)? != Some(next_budget)
            {
                return Err(err(
                    "worker receipt and occupancy differ from exact original operation",
                ));
            }
            batch
                .put(Family::Auxiliary, &receipt_key, &value)
                .map_err(ioerr)?;
            batch
                .put(
                    Family::State,
                    &receipt_budget_key,
                    &next_budget.encode(revision).map_err(ioerr)?,
                )
                .map_err(ioerr)?;
        }
        (false, None) => {
            if plan.changed.is_some() {
                return Err(err("worker not admitted but proposed member changes"));
            }
        }
        _ => {
            return Err(err(
                "worker receipt and shared occupancy must be one atomic pair",
            ))
        }
    }
    if let Some(floor) = plan.new_clock_floor {
        if floor != command.observed_at {
            return Err(err(
                "worker planner clock differs from original accepted time",
            ));
        }
        batch
            .put(
                Family::State,
                &clock_key,
                &state::encode_clock(floor, revision).map_err(ioerr)?,
            )
            .map_err(ioerr)?;
    }
    Ok(plan.receipt)
}
