//! Original generic execution owner, same selected ApplyCore transaction as
//! root global token, exact Coordinator authority and shared receipt ledger.
//! No storage I/O/provider call or detached approval during deterministic apply.
use super::transition;
use crate::CommittedCapacity;

use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedResponse},
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorFence, CoordinatorInvalidationMark,
        CoordinatorLifecycle, CoordinatorMembershipCell, COORDINATOR_REGISTRY_SCOPE,
    },
    execution::owner::{
        self as model, ExecutionAction, ExecutionExpiryIndex, ExecutionOwnerBudget,
        ExecutionOwnerCommand, ExecutionOwnerIntent, ExecutionOwnerOutcome, ExecutionOwnerReceipt,
        ExecutionOwnerRejection as Reject, ExecutionProtection, ExecutionReadWindow,
        ExecutionReadWindowIndex, ExecutionTokenHighwater, ExpectedExecution, WindowProof,
    },
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, ScopeRoute,
        EXECUTION_OWNER_SCOPE, ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{self, AnchorState, OperationReceipt, OwnerIndex, ReceiptBudget},
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use std::io;
type SelectedResult<T> = io::Result<Result<T, Reject>>;
pub(crate) struct ExecutionAuthority {
    pub membership_expiry: InstantValue,
    pub clock_key: Vec<u8>,
    pub clock_raw: Vec<u8>,
    pub invalidation_mark: Option<CoordinatorInvalidationMark>,
    pub invalidation_qualified: bool,
}
/// Every accepted mutation or exact replay requires a current enrolled and
/// qualified Coordinator in this same actual root/registry/target group.
#[allow(clippy::too_many_arguments)]
pub(crate) fn authorize(
    view: &ReadView<'_>,
    g: u64,
    before: PersistedLogId,
    route: &MetaScopeRoute,
    activation: u64,
    owner: &CoordinatorFence,
    certificate: [u8; 32],
    role: RootActorRole,
    enrollment_revision: u64,
    now: InstantValue,
    allow_draining: bool,
    batch: &mut AtomicBatch,
    membership_limits: MembershipLimits,
    required_features: u64,
) -> SelectedResult<ExecutionAuthority> {
    if route.scope_id != EXECUTION_OWNER_SCOPE {
        return Ok(Err(Reject::StaleRoute));
    }
    let prev = before.index;
    let marker_raw = need(view, Family::HardState, ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker
        .retention_released
        .as_ref()
        .is_none_or(|v| !v.released_at.at_or_before(before))
    {
        return Ok(Err(Reject::StaleRoute));
    }
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&marker_raw))
        .map_err(err)?;
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(err)?;
    prior(root.directory_revision, prev)?;
    if root.cluster_incarnation != route.cluster_incarnation
        || root.home_group_id != route.group_id
        || !root
            .permits_ordinary(&root.binding().map_err(err)?)
            .map_err(err)?
    {
        return Ok(Err(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &root_key, Some(&root_raw))
        .map_err(err)?;
    let group_key = directory::group_key(g, &root.home_group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, group) = directory::GroupDescriptor::decode(&group_raw).map_err(err)?;
    prior(gr, prev)?;
    let member_raw = need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?;
    let member = PersistedStoredMembership::decode(&member_raw, membership_limits).map_err(err)?;
    if group.group_id != route.group_id
        || group.cluster_incarnation != route.cluster_incarnation
        || group.capability_set & required_features != required_features
        || group.require_current_membership(&member, before).is_err()
    {
        return Ok(Err(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &group_key, Some(&group_raw))
        .map_err(err)?;
    let target_dir_key = directory::scope_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let Some(target_dir_raw) = view.read(Family::State, &target_dir_key).map_err(err)? else {
        return Ok(Err(Reject::StaleRoute));
    };
    let target_dir = ScopeRoute::decode(&target_dir_raw).map_err(err)?;
    prior(target_dir.directory_revision, prev)?;
    if !target_dir.permits_ordinary(route).map_err(err)? {
        return Ok(Err(Reject::StaleRoute));
    }
    if !crate::root::admin::scope_qualified(view, g, &target_dir, before, batch)? {
        return Ok(Err(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &target_dir_key, Some(&target_dir_raw))
        .map_err(err)?;
    let key = state::route_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let raw = need(view, Family::State, &key)?;
    let (rr, actual, act) = state::decode_route(&raw).map_err(err)?;
    prior(rr, prev)?;
    if &actual != route || act != activation {
        return Ok(Err(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    let registry_key = directory::scope_key(g, COORDINATOR_REGISTRY_SCOPE).map_err(err)?;
    let registry_raw = need(view, Family::State, &registry_key)?;
    let registry = ScopeRoute::decode(&registry_raw).map_err(err)?;
    prior(registry.directory_revision, prev)?;
    let registry_route = registry.binding().map_err(err)?;
    if registry.home_group_id != route.group_id
        || registry.cluster_incarnation != route.cluster_incarnation
        || !registry.permits_ordinary(&registry_route).map_err(err)?
    {
        return Ok(Err(Reject::StaleRoute));
    }
    if !crate::root::admin::scope_qualified(view, g, &registry, before, batch)? {
        return Ok(Err(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &registry_key, Some(&registry_raw))
        .map_err(err)?;
    let rk = state::route_key(g, COORDINATOR_REGISTRY_SCOPE).map_err(err)?;
    let rv = need(view, Family::State, &rk)?;
    let (rr, stored, _) = state::decode_route(&rv).map_err(err)?;
    prior(rr, prev)?;
    if stored != registry_route {
        return Err(err(
            "original Coordinator directory/physical route mismatch",
        ));
    }
    batch.compare(Family::State, &rk, Some(&rv)).map_err(err)?;
    let actor_key = directory::actor_enrollment_key(g, certificate).map_err(err)?;
    let Some(actor_raw) = view.read(Family::State, &actor_key).map_err(err)? else {
        return Ok(Err(Reject::PermissionDenied));
    };
    let (ar, actor) = RootActorEnrollment::decode(&actor_raw).map_err(err)?;
    prior(ar, prev)?;
    if actor.certificate_sha256 != certificate {
        return Err(err("original execution actor enrollment key mismatch"));
    }
    let task_window_role = role == RootActorRole::TaskWindow;
    let expected_registry_epoch = if task_window_role {
        route.authority_epoch
    } else {
        registry_route.authority_epoch
    };
    let scopes_allowed = if task_window_role {
        actor.allowed_scopes.as_slice() == [EXECUTION_OWNER_SCOPE.to_vec()]
    } else {
        actor
            .allowed_scopes
            .binary_search(&EXECUTION_OWNER_SCOPE.to_vec())
            .is_ok()
            && actor
                .allowed_scopes
                .binary_search(&COORDINATOR_REGISTRY_SCOPE.to_vec())
                .is_ok()
    };
    if !actor.active
        || actor.role != role
        || ar != enrollment_revision
        || actor.logical_id != owner.identity.coordinator_id
        || actor.process_incarnation != owner.identity.incarnation
        || actor.cluster_incarnation != route.cluster_incarnation
        || actor.root_authority_epoch != root.authority_epoch
        || actor.registry_authority_epoch != expected_registry_epoch
        || !scopes_allowed
    {
        return Ok(Err(Reject::PermissionDenied));
    }
    let process = RootActorProcess::for_actor(&actor).map_err(err)?;
    let pk = process.key(g).map_err(err)?;
    let pv = need(view, Family::State, &pk)?;
    let (pr, index) = RootActorProcess::decode(&pv).map_err(err)?;
    prior(pr, prev)?;
    if index != process {
        return Err(err(
            "original execution actor permanent process mismatch",
        ));
    }
    batch
        .compare(Family::State, &actor_key, Some(&actor_raw))
        .map_err(err)?;
    batch.compare(Family::State, &pk, Some(&pv)).map_err(err)?;
    let (membership_certificate, membership_revision) = if task_window_role {
        // The independent TaskWindow actor still requires the live Coordinator
        // lease and enrollment of its bound owning process; its own key never
        // impersonates the Coordinator certificate.
        let ck = coordinator::member_key(g, &owner.identity.coordinator_id).map_err(err)?;
        let Some(cv) = view.read(Family::State, &ck).map_err(err)? else {
            return Ok(Err(Reject::PermissionDenied));
        };
        let (cr, c) = CoordinatorMembershipCell::decode(&cv).map_err(err)?;
        prior(cr, prev)?;
        if c.member.fence != *owner {
            return Ok(Err(Reject::PermissionDenied));
        }
        let coord_cert = c.enrollment.certificate_sha256;
        let coord_key = directory::actor_enrollment_key(g, coord_cert).map_err(err)?;
        let Some(coord_raw) = view.read(Family::State, &coord_key).map_err(err)? else {
            return Ok(Err(Reject::PermissionDenied));
        };
        let (coord_rev, coord_actor) = RootActorEnrollment::decode(&coord_raw).map_err(err)?;
        prior(coord_rev, prev)?;
        if coord_actor.certificate_sha256 != coord_cert
            || !coord_actor.active
            || coord_actor.role != RootActorRole::Coordinator
            || coord_actor.logical_id != owner.identity.coordinator_id
            || coord_actor.process_incarnation != owner.identity.incarnation
            || coord_actor.cluster_incarnation != route.cluster_incarnation
            || coord_actor.root_authority_epoch != root.authority_epoch
            || coord_actor.registry_authority_epoch != registry_route.authority_epoch
            || coord_rev != c.enrollment.enrollment_revision
            || coord_actor
                .allowed_scopes
                .binary_search(&EXECUTION_OWNER_SCOPE.to_vec())
                .is_err()
            || coord_actor
                .allowed_scopes
                .binary_search(&COORDINATOR_REGISTRY_SCOPE.to_vec())
                .is_err()
        {
            return Ok(Err(Reject::PermissionDenied));
        }
        let coord_process = RootActorProcess::for_actor(&coord_actor).map_err(err)?;
        let coord_pk = coord_process.key(g).map_err(err)?;
        let coord_pv = need(view, Family::State, &coord_pk)?;
        let (coord_pr, coord_index) = RootActorProcess::decode(&coord_pv).map_err(err)?;
        prior(coord_pr, prev)?;
        if coord_index != coord_process {
            return Err(err("TaskWindow owner Coordinator permanent process mismatch"));
        }
        batch
            .compare(Family::State, &coord_key, Some(&coord_raw))
            .map_err(err)?;
        batch
            .compare(Family::State, &coord_pk, Some(&coord_pv))
            .map_err(err)?;
        (coord_cert, coord_rev)
    } else {
        (certificate, ar)
    };
    let ck = coordinator::member_key(g, &owner.identity.coordinator_id).map_err(err)?;
    let Some(cv) = view.read(Family::State, &ck).map_err(err)? else {
        return Ok(Err(Reject::PermissionDenied));
    };
    let (cr, c) = CoordinatorMembershipCell::decode(&cv).map_err(err)?;
    prior(cr, prev)?;
    if c.member.fence != *owner
        || c.enrollment.enrollment_revision != membership_revision
        || c.enrollment.certificate_sha256 != membership_certificate
        || c.enrollment
            .require_current_credential(&registry_route, membership_certificate)
            .is_err()
        || c.member.expires_at <= now
        || !(c.member.lifecycle == CoordinatorLifecycle::Ready
            || allow_draining && c.member.lifecycle == CoordinatorLifecycle::Draining)
    {
        return Ok(Err(Reject::PermissionDenied));
    }
    let ik = coordinator::credential_key(g, membership_certificate).map_err(err)?;
    let iv = need(view, Family::Auxiliary, &ik)?;
    let (ir, index) = CoordinatorCredentialIndex::decode(&iv).map_err(err)?;
    prior(ir, prev)?;
    if index
        .require_current(&c, &registry_route, membership_certificate)
        .is_err()
    {
        return Err(err("original live Coordinator credential reverse mismatch"));
    }
    let tk = coordinator::retired_key(g, &owner.identity).map_err(err)?;
    if view.read(Family::Auxiliary, &tk).map_err(err)?.is_some() {
        return Err(err("live original Coordinator has terminal tombstone"));
    }
    batch.compare(Family::State, &ck, Some(&cv)).map_err(err)?;
    batch
        .compare(Family::Auxiliary, &ik, Some(&iv))
        .map_err(err)?;
    batch.compare(Family::Auxiliary, &tk, None).map_err(err)?;
    for scope in [ROOT_DIRECTORY_SCOPE, COORDINATOR_REGISTRY_SCOPE] {
        let k = state::clock_key(g, scope).map_err(err)?;
        let v = need(view, Family::State, &k)?;
        let (r, t) = state::decode_clock(&v).map_err(err)?;
        prior(r, prev)?;
        if now < t {
            return Ok(Err(Reject::ClockRegression));
        }
        if scope == COORDINATOR_REGISTRY_SCOPE {
            c.require_clock_floor(t).map_err(err)?;
        }
        batch.compare(Family::State, &k, Some(&v)).map_err(err)?;
    }
    let clock_key = state::clock_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (r, t) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(r, prev)?;
    if now < t {
        return Ok(Err(Reject::ClockRegression));
    }
    Ok(Ok(ExecutionAuthority {
        membership_expiry: c.member.expires_at,
        clock_key,
        clock_raw,
        invalidation_mark: c.member.invalidation_mark,
        invalidation_qualified: c.member.invalidation_qualified,
    }))
}
fn byte_count(key: &[u8], value: &[u8]) -> io::Result<u64> {
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .ok_or_else(|| err("execution physical byte overflow"))?,
    )
    .map_err(err)
}
fn sum(a: u64, b: u64) -> io::Result<u64> {
    a.checked_add(b)
        .ok_or_else(|| err("execution physical occupancy overflow"))
}
fn windows(
    view: &ReadView<'_>,
    g: u64,
    execution: &str,
    previous: u64,
    protection: Option<&ExecutionProtection>,
    budget: ExecutionOwnerBudget,
    capacity: CommittedCapacity,
    mut batch: Option<&mut AtomicBatch>,
) -> io::Result<WindowProof> {
    let (lo, hi) = model::window_index_range(g, execution).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut rows = Vec::new();
    loop {
        let page = cursor
            .next_page(capacity.page_records(), capacity.page_bytes())
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("execution original read-window range made no progress"));
        }
        for row in page.records {
            if rows.len() >= budget.max_windows_per_execution as usize {
                return Err(err(
                    "execution original read-window roster exceeds committed bound",
                ));
            }
            let (rev, index) = ExecutionReadWindowIndex::decode(&row.value).map_err(err)?;
            prior(rev, previous)?;
            if index.window.execution_id != execution
                || model::window_index_key(g, execution, index.window.read_id).map_err(err)?
                    != row.key
            {
                return Err(err("execution read-window reverse key mismatch"));
            }
            let key = model::read_window_key(g, index.window.read_id).map_err(err)?;
            let raw = need(view, Family::State, &key)?;
            let (r, w) = ExecutionReadWindow::decode(&raw).map_err(err)?;
            prior(r, previous)?;
            if r != rev {
                return Err(err(
                    "execution read-window primary/reverse revision mismatch",
                ));
            }
            index.require(&w, r).map_err(err)?;
            if let Some(batch) = batch.as_deref_mut() {
                batch
                    .compare(Family::Auxiliary, &row.key, Some(&row.value))
                    .map_err(err)?;
                batch
                    .compare(Family::State, &key, Some(&raw))
                    .map_err(err)?;
            }
            rows.push((r, w, index));
        }
        if !page.has_more {
            break;
        }
    }
    let proof = WindowProof::verify(
        execution,
        protection,
        &rows,
        budget.max_windows_per_execution,
    )
    .map_err(err)?;
    if proof.summary().windows > budget.windows || proof.summary().bytes > budget.bytes {
        return Err(err(
            "execution window roster exceeds global committed occupancy",
        ));
    }
    Ok(proof)
}
/// Deterministic committed policy capacity check. Physical batch/snapshot
/// coverage is validated once at claim/startup, never inside apply.
pub(crate) fn require_execution_policy(
    budget: ExecutionOwnerBudget,
    capacity: CommittedCapacity,
) -> io::Result<()> {
    if budget.future_records().map_err(err)? > capacity.max_records
        || budget.future_bytes().map_err(err)? > capacity.max_stream_bytes
    {
        return Err(err(
            "execution committed policy exceeds committed group capacity",
        ));
    }
    Ok(())
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    selected: &crate::SelectedHardState,
    applied: PersistedLogId,
    cmd: &ExecutionOwnerCommand,
    batch: &mut AtomicBatch,
    snapshot: CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let g = selected.generation;
    let revision = applied.index;
    let intent = match cmd.intent() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::ExecutionOwnerRejected {
                operation_id: Vec::new(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                reason: Reject::Conflict,
            })
        }
    };
    let op = &intent.operation_id;
    let digest = cmd.intent_sha256;
    let reject = |reason| TypedResponse::ExecutionOwnerRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let Some(before) = selected.applied else {
        return Ok(reject(Reject::StaleRoute));
    };
    let prev = before.index;
    let authority = match authorize(
        view,
        g,
        before,
        &cmd.route,
        cmd.activation_version,
        &intent.owner,
        cmd.certificate_sha256,
        RootActorRole::Coordinator,
        cmd.enrollment_revision,
        cmd.observed_at,
        matches!(
            &intent.action,
            ExecutionAction::ReleaseLeadership { .. }
                | ExecutionAction::Yield { .. }
                | ExecutionAction::Retire { .. }
                | ExecutionAction::ExitCoordinatorWork { .. }
                | ExecutionAction::RenewOwned { .. }
                | ExecutionAction::YieldOwned
        ),
        batch,
        snapshot.membership,
        ExecutionOwnerCommand::REQUIRED_FEATURES,
    )? {
        Ok(v) => v,
        Err(r) => return Ok(reject(r)),
    };
    let token_key = model::token_key(g).map_err(err)?;
    let token_raw = need(view, Family::State, &token_key)?;
    let (tr, highwater) = ExecutionTokenHighwater::decode(&token_raw).map_err(err)?;
    prior(tr, prev)?;
    batch
        .compare(Family::State, &token_key, Some(&token_raw))
        .map_err(err)?;
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: EXECUTION_OWNER_SCOPE,
            operation: op,
            kind: ReceiptKind::ExecutionOwner,
            intent_sha256: digest,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::ExecutionOwner(r)) => {
            r.require_replay(&intent).map_err(err)?;
            r.require_issued(highwater).map_err(err)?;
            return Ok(TypedResponse::ExecutionOwner(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("exact execution receipt kind changed"))
        }
        AdmissionDecision::Conflict => return Ok(reject(Reject::Conflict)),
        AdmissionDecision::NotAdmittedUnavailable => {
            return Ok(TypedResponse::ArchiveUnavailable {
                operation_id: op.clone(),
                intent_sha256: digest,
                applied_revision: revision,
            })
        }
        AdmissionDecision::ProvenNewOperation => (),
    }
    if !crate::recovery::horizon::require_current(
        view,
        g,
        before,
        &cmd.route,
        cmd.observed_at,
        snapshot.membership,
        batch,
    )? {
        return Ok(TypedResponse::ArchiveUnavailable {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    }
    batch
        .compare(
            Family::State,
            &authority.clock_key,
            Some(&authority.clock_raw),
        )
        .map_err(err)?;
    let advance = |batch: &mut AtomicBatch| {
        batch
            .put(
                Family::State,
                &authority.clock_key,
                &state::encode_clock(cmd.observed_at, revision).map_err(err)?,
            )
            .map_err(err)
    };
    let budget_key = model::budget_key(g).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (br, budget) = ExecutionOwnerBudget::decode(&budget_raw).map_err(err)?;
    prior(br, prev)?;
    if require_execution_policy(budget, snapshot).is_err() {
        return Ok(reject(Reject::Capacity));
    }
    batch
        .compare(Family::State, &budget_key, Some(&budget_raw))
        .map_err(err)?;
    if matches!(
        intent.action,
        ExecutionAction::AcquireLeadership { .. }
            | ExecutionAction::RenewLeadership { .. }
            | ExecutionAction::ReleaseLeadership { .. }
            | ExecutionAction::CloseExpiredScheduledQuality { .. }
    ) {
        if !matches!(intent.action, ExecutionAction::ReleaseLeadership { .. })
            && (!require_current_catalog(view, g, before, &cmd.route, cmd.observed_at, batch)?
                || !current_invalidation(view, g, before, &authority, batch)?)
        {
            return Ok(reject(Reject::PermissionDenied));
        }
        if matches!(
            intent.action,
            ExecutionAction::CloseExpiredScheduledQuality { .. }
        ) {
            return scheduled::stage(
                view,
                selected,
                before,
                applied,
                &intent,
                cmd.observed_at,
                budget,
                snapshot,
                provider,
                batch,
                &advance,
            );
        }
        return maintenance::stage(
            view,
            g,
            prev,
            revision,
            &intent,
            cmd.observed_at,
            authority.membership_expiry,
            budget,
            snapshot,
            batch,
            &advance,
        );
    }
    if matches!(intent.action, ExecutionAction::ClaimExpired { .. }) {
        return stage_claim(
            view,
            g,
            before,
            revision,
            &intent,
            cmd.observed_at,
            highwater,
            budget,
            snapshot,
            batch,
            &advance,
            &token_key,
            &budget_key,
        );
    }
    if matches!(
        intent.action,
        ExecutionAction::RenewOwned { .. } | ExecutionAction::YieldOwned
    ) {
        if cmd.observed_at >= intent.absolute_deadline {
            return Ok(reject(Reject::Conflict));
        }
        return stage_bulk(
            view,
            g,
            prev,
            revision,
            &intent,
            cmd.observed_at,
            highwater,
            budget,
            snapshot,
            batch,
            &advance,
        );
    }
    let acquire = matches!(
        intent.action,
        ExecutionAction::AcquireFresh { .. } | ExecutionAction::AcquireTenant { .. }
    );
    let reserve = matches!(
        intent.action,
        ExecutionAction::ReserveCoordinatorWork { .. }
    );
    let quality = matches!(intent.action, ExecutionAction::AcquireQualityRead { .. });
    // Reserve selects the source route and its clock with the original admission below.
    if acquire && !require_current_catalog(view, g, before, &cmd.route, cmd.observed_at, batch)? {
        return Ok(reject(Reject::PermissionDenied));
    }
    if (acquire || reserve || quality) && !current_invalidation(view, g, before, &authority, batch)?
    {
        return Ok(reject(Reject::PermissionDenied));
    }
    if intent
        .execution_id
        .starts_with(meta_protocol::source::generation::EXECUTION_PREFIX)
    {
        // Artifact IDs are reserved for the exact registered job. A borrowed quality
        // slot or a foreground tenant grant cannot stand in for its execution.
        if quality || matches!(intent.action, ExecutionAction::AcquireTenant { .. }) {
            return Ok(reject(Reject::PermissionDenied));
        }
        if acquire {
            match crate::source::authorize_generation_execution(
                view,
                selected,
                before,
                snapshot,
                &intent.execution_id,
                batch,
            )? {
                Some(true) => (),
                Some(false) => return Ok(reject(Reject::PermissionDenied)),
                None => return Ok(reject(Reject::Capacity)),
            }
        }
        // ReplaceExpired only grants a recovery drain. Never block cleanup
        // after revocation or reinterpret that grant as new execution.
    }
    let anchor_key = state::authoritative_anchor_key(g, &intent.execution_id).map_err(err)?;
    let anchor_raw = view.read(Family::State, &anchor_key).map_err(err)?;
    let anchor = anchor_raw
        .as_ref()
        .map(|raw| {
            let (ar, a) = AnchorState::decode(raw).map_err(err)?;
            prior(ar, prev)?;
            if a.anchor.execution_id != intent.execution_id {
                return Err(err("execution anchor key mismatch"));
            }
            Ok((ar, a))
        })
        .transpose()?;
    let original_index = if let Some((ar, a)) = &anchor {
        let k = state::authoritative_owner_index_key(
            g,
            &a.anchor.owner_id,
            &a.anchor.owner_incarnation,
            &intent.execution_id,
        )
        .map_err(err)?;
        let raw = need(view, Family::Auxiliary, &k)?;
        let (ir, index) = OwnerIndex::decode(&raw).map_err(err)?;
        prior(ir, prev)?;
        if ir != *ar || index.token != a.anchor.fencing_token || index.version != a.version {
            return Err(err("execution anchor/owner index mismatch"));
        }
        Some((k, raw, index))
    } else {
        None
    };
    batch
        .compare(Family::State, &anchor_key, anchor_raw.as_deref())
        .map_err(err)?;
    if let Some((k, raw, _)) = &original_index {
        batch
            .compare(Family::Auxiliary, k, Some(raw))
            .map_err(err)?;
    }
    let new_index_key = state::authoritative_owner_index_key(
        g,
        &intent.owner.identity.coordinator_id,
        &intent.owner.identity.incarnation,
        &intent.execution_id,
    )
    .map_err(err)?;
    if original_index
        .as_ref()
        .is_none_or(|(k, _, _)| k != &new_index_key)
    {
        if view
            .read(Family::Auxiliary, &new_index_key)
            .map_err(err)?
            .is_some()
        {
            return Err(err("execution unexpected duplicate owner index"));
        }
        batch
            .compare(Family::Auxiliary, &new_index_key, None)
            .map_err(err)?;
    }
    let pkey = model::protection_key(g, &intent.execution_id).map_err(err)?;
    let praw = view.read(Family::State, &pkey).map_err(err)?;
    let protection = praw
        .as_ref()
        .map(|raw| {
            let (r, p) = ExecutionProtection::decode(raw).map_err(err)?;
            prior(r, prev)?;
            if p.execution_id != intent.execution_id {
                return Err(err("execution original protection key mismatch"));
            }
            Ok((r, p))
        })
        .transpose()?;
    if anchor.is_some() && protection.is_none() {
        return Err(err(
            "existing execution lacks actual durable read-window protection state",
        ));
    }
    batch
        .compare(Family::State, &pkey, praw.as_deref())
        .map_err(err)?;
    let proof = windows(
        view,
        g,
        &intent.execution_id,
        prev,
        protection.as_ref().map(|(_, p)| p),
        budget,
        snapshot,
        Some(batch),
    )?;
    if matches!(
        intent.action,
        ExecutionAction::AcquireFresh { .. }
            | ExecutionAction::AcquireTenant { .. }
            | ExecutionAction::AcquireQualityRead { .. }
            | ExecutionAction::ReplaceExpired { .. }
    ) && original_index
        .as_ref()
        .is_none_or(|(k, _, _)| k != &new_index_key)
    {
        let rb = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
        let raw = need(view, Family::State, &rb)?;
        let (rr, receipt_policy) = ReceiptBudget::decode(&raw).map_err(err)?;
        prior(rr, prev)?;
        if require_bulk_renewal_policy(receipt_policy, snapshot).is_err() {
            return Ok(reject(Reject::Capacity));
        }
        if owner_count(
            view,
            g,
            prev,
            &intent.owner,
            budget,
            receipt_policy,
            snapshot,
        )? >= u64::from(receipt_policy.max_roster_anchors)
        {
            advance(batch)?;
            return Ok(reject(Reject::Capacity));
        }
    }
    let mut plan = match transition::plan(
        &intent,
        cmd.observed_at,
        anchor.as_ref().map(|(_, a)| a),
        original_index.as_ref().map(|(_, _, i)| *i),
        &proof,
        highwater,
        budget,
    )
    .map_err(err)?
    {
        Ok(v) => v,
        Err(reason) => {
            advance(batch)?;
            return Ok(reject(reason));
        }
    };
    let sealing = matches!(intent.action, ExecutionAction::SealShuffle { .. });
    let shuffle_phase = if sealing || matches!(intent.action, ExecutionAction::Retire { .. }) {
        let phase = crate::shuffle::Selection {
            view, g, before, at: cmd.observed_at, batch,
        }.cleanup_phase(&intent.execution_id)?;
        // The caller cannot turn a failed inventory read into an empty scope.
        if !sealing && phase.is_some_and(|value| value != meta_protocol::shuffle::ledger::CLEANED) {
            advance(batch)?;
            return Ok(reject(Reject::Protected));
        }
        phase
    } else {
        None
    };
    let slots = super::tenant::SelectedSlots {
        view,
        generation: g,
        previous: before,
        capacity: snapshot,
        budget,
    };
    let parent;
    let work_anchor = if quality {
        parent = match slots.quality_parent(&plan.anchor, batch)? {
            Ok(anchor) => anchor,
            Err(reason) => {
                advance(batch)?;
                return Ok(reject(reason));
            }
        };
        &parent
    } else {
        &plan.anchor
    };
    if (reserve || quality)
        && !crate::source::journal::permits_coordinator_work(
            view,
            selected,
            crate::source::journal::WorkReservation {
                anchor: work_anchor,
                action: &intent.action,
                command: cmd,
                deadline: intent.absolute_deadline,
                max_event_bytes: budget.max_journal_event_bytes,
            },
            batch,
            snapshot,
            provider,
        )?
    {
        return Ok(reject(Reject::PermissionDenied));
    }
    let publication_revision = match &intent.action {
        ExecutionAction::AcquireTenant { tenant_id, .. }
        | ExecutionAction::AcquireQualityRead { tenant_id, .. } => {
            let Some(value) =
                crate::source::read::select_publication_revision(view, g, prev, tenant_id, batch)?
            else {
                return Ok(reject(Reject::PermissionDenied));
            };
            Some(value)
        }
        _ => None,
    };
    if plan.anchor.version == 1 && anchor.is_none() {
        plan.anchor.publication_revision = publication_revision;
    }
    if matches!(&intent.action,ExecutionAction::ReplaceExpired{..}|ExecutionAction::Retire{..}|ExecutionAction::RecoverCoordinatorWork{..}) {
        if let Some((_,old))=&anchor {
            if old.query_tenant.is_some() && !crate::source::original_read_control_drained(view,g,before.index,&old.anchor.execution_id)? {
                advance(batch)?;return Ok(reject(Reject::PermissionDenied));
            }
        }
    }
    let charge = match slots.plan(
        &intent.action,
        &cmd.route,
        anchor.as_ref().map(|(_, a)| a),
        &plan.anchor,
        revision,
        batch,
    )? {
        Ok(change) => change,
        Err(reason) => {
            advance(batch)?;
            return Ok(reject(reason));
        }
    };
    let reader_retirement = if matches!(&intent.action,
        ExecutionAction::ReplaceExpired { .. } | ExecutionAction::Retire { .. }
            | ExecutionAction::RecoverCoordinatorWork { .. })
    {
        anchor.as_ref().filter(|(_, original)| original.query_tenant.is_some())
            .map(|(_, original)| crate::source::plan_reader_retirement(
                view, g, before, &original.anchor, budget.max_journal_event_bytes, false))
            .transpose()?
    } else {
        None
    };
    let schedule_retirement = if reader_retirement.is_some() {
        let (_, original) = anchor.as_ref().ok_or_else(|| err("missing original retired execution"))?;
        crate::source::plan_schedule_retirement(
            view, g, before, &original.anchor, cmd.observed_at, revision, budget.max_journal_event_bytes,
        )?
    } else {
        None
    };
    let retained_retirement = if reader_retirement.is_some() {
        let (_, original) = anchor.as_ref().ok_or_else(|| err("missing original retired execution"))?;
        crate::source::plan_retained_retirement(
            view, g, before, &original.anchor, cmd.observed_at, revision, budget.max_journal_event_bytes,
        )?
    } else {
        None
    };
    let value = plan.anchor.encode(revision).map_err(err)?;
    let iv = OwnerIndex {
        token: plan.anchor.anchor.fencing_token,
        version: plan.anchor.version,
    }
    .encode(revision)
    .map_err(err)?;
    let mut old = 0;
    if let Some(raw) = &anchor_raw {
        old = sum(old, byte_count(&anchor_key, raw)?)?;
    }
    if let Some((k, raw, _)) = &original_index {
        old = sum(old, byte_count(k, raw)?)?;
    }
    let mut new = sum(
        byte_count(&anchor_key, &value)?,
        byte_count(&new_index_key, &iv)?,
    )?;
    let new_protection = if protection.is_none() {
        let v = proof.summary().encode(revision).map_err(err)?;
        new = sum(new, byte_count(&pkey, &v)?)?;
        Some(v)
    } else {
        None
    };
    let next_protection_revision = protection.as_ref().map_or(revision, |(r, _)| *r);
    let expiry = prepare_expiry(
        view,
        g,
        anchor.as_ref().map(|(r, a)| (a, *r)),
        protection.as_ref().map(|(r, p)| (p, *r)),
        &plan.anchor,
        revision,
        proof.summary(),
        next_protection_revision,
        batch,
    )?;
    let (old_slot, new_slot) = charge.occupancy()?;
    old = sum(old, old_slot)?;
    new = sum(new, new_slot)?;
    old = sum(old, expiry.old_bytes()?)?;
    new = sum(new, expiry.new_bytes()?)?;
    let Some(next_budget) = charge.window_budget(budget)
        .replace_occupancy(old, new, anchor.is_none(), protection.is_none())
        .map_err(err)?
    else {
        advance(batch)?;
        return Ok(reject(Reject::Capacity));
    };
    let receipt = ExecutionOwnerReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        owner: intent.owner.clone(),
        outcome: if sealing {
            ExecutionOwnerOutcome::ShuffleSealed { has_scope: shuffle_phase.is_some() }
        } else {
            ExecutionOwnerOutcome::Anchor {
                anchor: plan.anchor.anchor.clone(),
                anchor_version: plan.anchor.version,
                recovery_drain_state: plan.anchor.recovery_drain_state,
                retired: plan.anchor.retired,
                coordinator_work: plan.anchor.coordinator_work.clone(),
                query_tenant: plan.anchor.query_tenant.clone(),
                publication_revision,
                quality_parent: plan.anchor.quality_parent.clone(),
            }
        },
    };
    let receipt_value = OperationReceipt::ExecutionOwner(receipt.clone());
    let rb_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, prev)?;
    if let ExecutionAction::RecoverCoordinatorWork {
        reservation_operation_id,
        ..
    } = &intent.action
    {
        let Some((_, previous)) = &anchor else {
            return Ok(reject(Reject::Conflict));
        };
        if !slots.retired_process(previous, reservation_operation_id, rb, batch)? {
            return Ok(reject(Reject::Protected));
        }
    }
    let Some((amount, receipt_bytes)) = rb
        .prepare_receipt(EXECUTION_OWNER_SCOPE, &receipt_value)
        .map_err(err)?
    else {
        advance(batch)?;
        return Ok(reject(Reject::Capacity));
    };
    let admitted = match &intent.action {
        ExecutionAction::ReserveCoordinatorWork { .. } => {
            let Some(slot) =
                model::CoordinatorWork::exit_receipt_bytes(&plan.anchor, rb).map_err(err)?
            else {
                advance(batch)?;
                return Ok(reject(Reject::Capacity));
            };
            rb.reserve_and_admit_encoded_bytes(amount, 1, slot)
        }
        ExecutionAction::ExitCoordinatorWork { .. }
        | ExecutionAction::RecoverCoordinatorWork { .. } => {
            // The exact prior marker and owner were selected under the same
            // compare as the transition. Never spend a journal slot on replay.
            let (_, pending) = anchor
                .as_ref()
                .ok_or_else(|| err("missing original work grant"))?;
            let slot = model::CoordinatorWork::exit_receipt_bytes(pending, rb)
                .map_err(err)?
                .ok_or_else(|| err("committed work exit exceeds receipt policy"))?;
            rb.admit_reserved_encoded_bytes(amount, slot).map(Some)
        }
        _ => rb.admit_encoded_bytes(amount),
    }
    .map_err(err)?;
    let Some(rb) = admitted else {
        advance(batch)?;
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    let rkey = state::receipt_key(g, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch.compare(Family::Auxiliary, &rkey, None).map_err(err)?;
    if let Some((k, _, _)) = &original_index {
        if k != &new_index_key {
            batch.delete(Family::Auxiliary, k).map_err(err)?;
        }
    }
    if let Some(readers) = reader_retirement {
        readers.stage(batch)?;
    }
    if let Some(schedule) = schedule_retirement {
        schedule.stage(batch)?;
    }
    if let Some(retained) = retained_retirement {
        retained.stage(batch)?;
    }
    charge.stage(batch)?;
    expiry.stage(batch)?;
    if plan.allocated {
        batch
            .put(
                Family::State,
                &token_key,
                &plan.token.encode(revision).map_err(err)?,
            )
            .map_err(err)?;
    }
    if let Some(v) = new_protection {
        batch.put(Family::State, &pkey, &v).map_err(err)?;
    }
    batch.put(Family::State, &anchor_key, &value).map_err(err)?;
    batch
        .put(Family::Auxiliary, &new_index_key, &iv)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &budget_key,
            &next_budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::State, &rb_key, &rb.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &rkey, &receipt_bytes)
        .map_err(err)?;
    advance(batch)?;
    Ok(TypedResponse::ExecutionOwner(receipt))
}

/// New grants and Coordinator dispatch require current catalog invalidation
/// qualification. Replaying an original receipt cannot start new work.
fn require_current_catalog(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
    now: InstantValue,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    use meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE as S;
    let k = directory::scope_key(g, S).map_err(err)?;
    let Some(raw) = view.read(Family::State, &k).map_err(err)? else {
        return Ok(false);
    };
    let dir = ScopeRoute::decode(&raw).map_err(err)?;
    prior(dir.directory_revision, applied.index)?;
    let binding = dir.binding().map_err(err)?;
    if dir.home_group_id != route.group_id
        || dir.cluster_incarnation != route.cluster_incarnation
        || !dir.permits_ordinary(&binding).map_err(err)?
    {
        return Ok(false);
    }
    if !crate::root::admin::scope_qualified(view, g, &dir, applied, batch)? {
        return Ok(false);
    }
    let rk = state::route_key(g, S).map_err(err)?;
    let rv = need(view, Family::State, &rk)?;
    let (r, actual, _) = state::decode_route(&rv).map_err(err)?;
    prior(r, applied.index)?;
    if actual != binding {
        return Err(err("source catalog directory/physical route mismatch"));
    }
    let ck = state::clock_key(g, S).map_err(err)?;
    let cv = need(view, Family::State, &ck)?;
    let (r, clock) = state::decode_clock(&cv).map_err(err)?;
    prior(r, applied.index)?;
    for (key, value) in [(k, raw), (rk, rv), (ck, cv)] {
        batch
            .compare(Family::State, &key, Some(&value))
            .map_err(err)?;
    }
    Ok(now >= clock)
}

fn current_invalidation(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    auth: &ExecutionAuthority,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    use meta_protocol::{
        root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        watch::{watermark_key, WatchWatermark},
    };
    let key = watermark_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?;
    let raw = need(view, Family::State, &key)?;
    let watermark = WatchWatermark::decode(&raw).map_err(err)?;
    watermark.require_applied(applied).map_err(err)?;
    let expected = match watermark.newest {
        None => CoordinatorInvalidationMark::Empty,
        Some(position) => CoordinatorInvalidationMark::Position(position),
    };
    batch
        .compare(Family::State, &key, Some(&raw))
        .map_err(err)?;
    Ok(auth.invalidation_qualified && auth.invalidation_mark == Some(expected))
}

#[allow(clippy::too_many_arguments)]
fn stage_bulk(
    view: &ReadView<'_>,
    g: u64,
    previous: u64,
    revision: u64,
    intent: &ExecutionOwnerIntent,
    now: InstantValue,
    highwater: ExecutionTokenHighwater,
    policy: ExecutionOwnerBudget,
    snapshot: CommittedCapacity,
    batch: &mut AtomicBatch,
    advance: &impl Fn(&mut AtomicBatch) -> io::Result<()>,
) -> io::Result<TypedResponse> {
    let scope = EXECUTION_OWNER_SCOPE;
    let rb_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, previous)?;
    if require_bulk_renewal_policy(rb, snapshot).is_err() {
        return Ok(TypedResponse::NotAdmitted {
            operation_id: intent.operation_id.clone(),
            intent_sha256: intent.digest().map_err(err)?,
            applied_revision: revision,
        });
    }
    let n = usize::try_from(rb.max_roster_anchors)
        .map_err(err)?
        .checked_add(1)
        .ok_or_else(|| err("bulk owner bound overflow"))?;
    let owner = &intent.owner.identity;
    let (lo, hi) = state::owner_index_range(g, scope, &owner.coordinator_id, &owner.incarnation)
        .map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut selected = std::collections::BTreeMap::new();
    'scan: loop {
        let page = cursor
            .next_page(snapshot.page_records(), snapshot.page_bytes())
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("owner roster made no progress"));
        }
        for row in page.records {
            let id = state::decode_owner_index_key(
                g,
                scope,
                &owner.coordinator_id,
                &owner.incarnation,
                &row.key,
            )
            .map_err(err)?;
            let (ir, index) = OwnerIndex::decode(&row.value).map_err(err)?;
            prior(ir, previous)?;
            let key = state::authoritative_anchor_key(g, &id).map_err(err)?;
            let raw = need(view, Family::State, &key)?;
            let (ar, anchor) = AnchorState::decode(&raw).map_err(err)?;
            prior(ar, previous)?;
            if ar != ir
                || anchor.anchor.execution_id != id
                || anchor.anchor.owner_id != owner.coordinator_id
                || anchor.anchor.owner_incarnation != owner.incarnation
                || index.token != anchor.anchor.fencing_token
                || index.version != anchor.version
            {
                return Err(err("exact original owner roster primary/reverse mismatch"));
            }
            highwater.require_issued(index.token).map_err(err)?;
            if anchor.retired {
                continue;
            }
            batch
                .compare(Family::State, &key, Some(&raw))
                .map_err(err)?;
            batch
                .compare(Family::Auxiliary, &row.key, Some(&row.value))
                .map_err(err)?;
            if selected
                .insert(id, (anchor, index, key, raw, row.key, row.value))
                .is_some()
            {
                return Err(err("duplicate original owner execution ID"));
            }
            if selected.len() == n {
                break 'scan;
            }
        }
        if !page.has_more {
            break;
        }
    }
    if selected.len() as u64 > policy.anchors {
        return Err(err("original owner roster exceeds global occupancy"));
    }
    let roster: Vec<_> = selected
        .values()
        .map(|(a, i, ..)| (a.clone(), *i))
        .collect();
    let plan = transition::plan_owned_leases(intent, now, revision, &roster, highwater, policy, rb)
        .map_err(err)?;
    let mut expiry_changes = Vec::with_capacity(plan.changed.len());
    for changed in &plan.changed {
        let (old, _, _, raw, _, _) = selected
            .get(&changed.anchor.execution_id)
            .ok_or_else(|| err("renewal selected roster changed"))?;
        let (ar, _) = AnchorState::decode(raw).map_err(err)?;
        let pk = model::protection_key(g, &changed.anchor.execution_id).map_err(err)?;
        let pv = need(view, Family::State, &pk)?;
        let (pr, protection) = ExecutionProtection::decode(&pv).map_err(err)?;
        prior(pr, previous)?;
        batch.compare(Family::State, &pk, Some(&pv)).map_err(err)?;
        let expiry = prepare_expiry(
            view,
            g,
            Some((old, ar)),
            Some((&protection, pr)),
            changed,
            revision,
            &protection,
            pr,
            batch,
        )?;
        if expiry.old_bytes()? != expiry.new_bytes()? {
            return Err(err("fixed owned lease mutation changed expiry occupancy"));
        }
        expiry_changes.push(expiry);
    }
    let receipt = OperationReceipt::ExecutionOwner(plan.receipt.clone());
    let Some((next, receipt_bytes)) = rb.admit_receipt(scope, &receipt).map_err(err)? else {
        advance(batch)?;
        return Ok(TypedResponse::NotAdmitted {
            operation_id: intent.operation_id.clone(),
            intent_sha256: intent.digest().map_err(err)?,
            applied_revision: revision,
        });
    };
    let rk = state::receipt_key(g, scope, &intent.operation_id).map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch.compare(Family::Auxiliary, &rk, None).map_err(err)?;
    for expiry in expiry_changes {
        expiry.stage(batch)?;
    }
    for changed in &plan.changed {
        let (_, _, key, raw, ik, iraw) = selected
            .get(&changed.anchor.execution_id)
            .ok_or_else(|| err("renewal selected roster changed"))?;
        let value = changed.encode(revision).map_err(err)?;
        let idx = OwnerIndex {
            token: changed.anchor.fencing_token,
            version: changed.version,
        }
        .encode(revision)
        .map_err(err)?;
        if byte_count(key, raw)? != byte_count(key, &value)?
            || byte_count(ik, iraw)? != byte_count(ik, &idx)?
        {
            return Err(err("fixed renewal changed physical occupancy"));
        }
        batch.put(Family::State, key, &value).map_err(err)?;
        batch.put(Family::Auxiliary, ik, &idx).map_err(err)?;
    }
    batch
        .put(Family::State, &rb_key, &next.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &rk, &receipt_bytes)
        .map_err(err)?;
    advance(batch)?;
    Ok(TypedResponse::ExecutionOwner(plan.receipt))
}

/// Deterministic committed receipt policy check shared by scope provision and
/// reopened selected receipt policies. Physical batch coverage is claim-time.
pub(crate) fn require_bulk_renewal_policy(
    rb: ReceiptBudget,
    snapshot: CommittedCapacity,
) -> io::Result<()> {
    if usize::try_from(rb.max_receipt_payload).map_err(err)? > model::MAX_EXECUTION_RECEIPT_PAYLOAD
    {
        return Err(err(
            "execution receipt policy exceeds canonical direct bulk response cap",
        ));
    }
    snapshot.require_committed_budget(&rb)?;
    if (rb.max_receipt_payload as usize) < model::MIN_EXECUTION_OWNER_RECEIPT_PAYLOAD {
        return Err(err(
            "execution receipt policy cannot encode original capacity result",
        ));
    }
    Ok(())
}

struct ExpiryChange {
    old: Option<(Vec<u8>, Vec<u8>)>,
    new: Option<(Vec<u8>, Vec<u8>)>,
    old_reserved: u64,
    new_reserved: u64,
}
impl ExpiryChange {
    fn old_bytes(&self) -> io::Result<u64> {
        self.old
            .as_ref()
            .map_or(Ok(self.old_reserved), |(k, v)| byte_count(k, v))
    }
    fn new_bytes(&self) -> io::Result<u64> {
        self.new
            .as_ref()
            .map_or(Ok(self.new_reserved), |(k, v)| byte_count(k, v))
    }
    fn stage(self, batch: &mut AtomicBatch) -> io::Result<()> {
        if let Some((key, _)) = &self.old {
            if self.new.as_ref().is_none_or(|(k, _)| k != key) {
                batch.delete(Family::Auxiliary, key).map_err(err)?
            }
        }
        if let Some((k, v)) = self.new {
            batch.put(Family::Auxiliary, &k, &v).map_err(err)?
        }
        Ok(())
    }
}
#[allow(clippy::too_many_arguments)]
fn prepare_expiry(
    view: &ReadView<'_>,
    g: u64,
    old_anchor: Option<(&AnchorState, u64)>,
    old_protection: Option<(&ExecutionProtection, u64)>,
    next: &AnchorState,
    next_revision: u64,
    next_protection: &ExecutionProtection,
    next_protection_revision: u64,
    batch: &mut AtomicBatch,
) -> io::Result<ExpiryChange> {
    let mut compared = None;
    let mut old_reserved = 0;
    let old = if let Some((a, ar)) = old_anchor {
        let (p, pr) = old_protection
            .ok_or_else(|| err("old original anchor lacks durable window protection"))?;
        let key = model::expiry_key(g, a.anchor.expires_at, &a.anchor.execution_id).map_err(err)?;
        let expected = ExecutionExpiryIndex::for_selected(a, ar, p, pr).map_err(err)?;
        let value = view.read(Family::Auxiliary, &key).map_err(err)?;
        match (&expected, &value) {
            (Some(index), Some(raw)) if index.encode().map_err(err)? == *raw => (),
            (None, None) => {
                old_reserved = ExecutionExpiryIndex::reserved_bytes(g, a, p).map_err(err)?;
            }
            _ => {
                return Err(err(
                    "original execution expiry index/primary/protection mismatch",
                ))
            }
        }
        batch
            .compare(Family::Auxiliary, &key, value.as_deref())
            .map_err(err)?;
        compared = Some(key.clone());
        value.map(|v| (key, v))
    } else {
        None
    };
    let new = ExecutionExpiryIndex::for_selected(
        next,
        next_revision,
        next_protection,
        next_protection_revision,
    )
    .map_err(err)?
    .map(|index| Ok::<_, io::Error>((index.key(g).map_err(err)?, index.encode().map_err(err)?)))
    .transpose()?;
    if let Some((key, _)) = &new {
        if compared.as_ref() != Some(key) {
            if view.read(Family::Auxiliary, key).map_err(err)?.is_some() {
                return Err(err("unexpected duplicate execution expiry index"));
            }
            batch.compare(Family::Auxiliary, key, None).map_err(err)?;
        }
    }
    Ok(ExpiryChange {
        old,
        new,
        old_reserved,
        new_reserved: ExecutionExpiryIndex::reserved_bytes(g, next, next_protection)
            .map_err(err)?,
    })
}

/// The single ApplyCore owner and outer progress CAS already pin this roster
/// count to the same selected cut; changed primary/index rows have additional
/// exact raw compares. No independent count or fallback authority.
fn owner_count(
    view: &ReadView<'_>,
    g: u64,
    previous: u64,
    owner: &CoordinatorFence,
    policy: ExecutionOwnerBudget,
    receipt_policy: ReceiptBudget,
    capacity: CommittedCapacity,
) -> io::Result<u64> {
    let who = &owner.identity;
    let (lo, hi) = state::owner_index_range(
        g,
        EXECUTION_OWNER_SCOPE,
        &who.coordinator_id,
        &who.incarnation,
    )
    .map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut count = 0u64;
    loop {
        let page = cursor
            .next_page(capacity.page_records(), capacity.page_bytes())
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("owner count range made no progress"));
        }
        for row in page.records {
            let id = state::decode_owner_index_key(
                g,
                EXECUTION_OWNER_SCOPE,
                &who.coordinator_id,
                &who.incarnation,
                &row.key,
            )
            .map_err(err)?;
            let (ir, index) = OwnerIndex::decode(&row.value).map_err(err)?;
            prior(ir, previous)?;
            let k = state::authoritative_anchor_key(g, &id).map_err(err)?;
            let raw = need(view, Family::State, &k)?;
            let (ar, a) = AnchorState::decode(&raw).map_err(err)?;
            prior(ar, previous)?;
            if ar != ir
                || a.anchor.execution_id != id
                || a.anchor.owner_id != who.coordinator_id
                || a.anchor.owner_incarnation != who.incarnation
                || index.token != a.anchor.fencing_token
                || index.version != a.version
            {
                return Err(err("owner count selected primary/reverse mismatch"));
            }
            if a.retired {
                continue;
            }
            count = count
                .checked_add(1)
                .ok_or_else(|| err("owner count overflow"))?;
            if count > policy.anchors {
                return Err(err("owner count exceeds authoritative global occupancy"));
            }
            if count >= u64::from(receipt_policy.max_roster_anchors) {
                return Ok(count);
            }
        }
        if !page.has_more {
            return Ok(count);
        }
    }
}
struct ClaimChange {
    key: Vec<u8>,
    value: Vec<u8>,
    old_owner: Vec<u8>,
    new_owner: Vec<u8>,
    new_index: Vec<u8>,
    expiry: ExpiryChange,
    reader_retirement: Option<crate::source::ReaderRetirement>,
    schedule_retirement: Option<crate::source::ScheduleRetirement>,
    retained_retirement: Option<crate::source::RetainedRetirement>,
}
#[allow(clippy::too_many_arguments)]
fn stage_claim(
    view: &ReadView<'_>,
    g: u64,
    before: PersistedLogId,
    revision: u64,
    intent: &ExecutionOwnerIntent,
    now: InstantValue,
    highwater: ExecutionTokenHighwater,
    policy: ExecutionOwnerBudget,
    snapshot: CommittedCapacity,
    batch: &mut AtomicBatch,
    advance: &impl Fn(&mut AtomicBatch) -> io::Result<()>,
    token_key: &[u8],
    budget_key: &[u8],
) -> io::Result<TypedResponse> {
    let previous = before.index;
    let slots = super::tenant::SelectedSlots {
        view,
        generation: g,
        previous: before,
        capacity: snapshot,
        budget: policy,
    };
    let ExecutionAction::ClaimExpired {
        lease_millis,
        max_batch,
    } = intent.action
    else {
        return Err(err("wrong typed claim action"));
    };
    let digest = intent.digest().map_err(err)?;
    let op = &intent.operation_id;
    let reject = |reason| TypedResponse::ExecutionOwnerRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    if lease_millis > policy.max_lease_millis || now >= intent.absolute_deadline {
        advance(batch)?;
        return Ok(reject(Reject::Capacity));
    }
    let rb_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rr, previous)?;
    if require_bulk_renewal_policy(rb, snapshot).is_err() {
        advance(batch)?;
        return Ok(reject(Reject::Capacity));
    }
    let cap = u64::from(rb.max_roster_anchors);
    let mut owned = owner_count(view, g, previous, &intent.owner, policy, rb, snapshot)?;
    let limit = usize::try_from(max_batch.min(rb.max_roster_anchors)).map_err(err)?;
    let (lo, hi) = model::expiry_range(g, now).map_err(err)?;
    let mut cursor = view
        .state_cursor(StateFamily::Auxiliary, ScanStart::Inclusive(&lo), Some(&hi))
        .map_err(err)?;
    let mut selected = std::collections::BTreeMap::new();
    let mut changes = Vec::new();
    let mut next_token = highwater;
    let mut next_policy = policy;
    // Protected entries do not consume the requested grant count. The
    // committed anchor inventory limits the scan even if none are eligible.
    let mut scanned = 0u64;
    let who = &intent.owner.identity;
    'scan: loop {
        let remaining = limit
            .checked_sub(changes.len())
            .ok_or_else(|| err("claim scan bound overflow"))?;
        if remaining == 0 {
            break;
        }
        let page = cursor
            .next_page(
                remaining.min(snapshot.page_records()),
                snapshot.page_bytes(),
            )
            .map_err(err)?;
        if page.records.is_empty() && page.has_more {
            return Err(err("expiry index made no progress"));
        }
        for row in page.records {
            scanned = scanned
                .checked_add(1)
                .ok_or_else(|| err("claim scan overflow"))?;
            if scanned > policy.anchors {
                return Err(err("more expiry entries than execution anchors"));
            }
            let expiry = ExecutionExpiryIndex::decode(&row.value).map_err(err)?;
            prior(expiry.revision(), previous)?;
            if expiry.key(g).map_err(err)? != row.key || expiry.eligible_after > now {
                return Err(err("selected expiry index key/eligibility mismatch"));
            }
            let key = state::authoritative_anchor_key(g, &expiry.execution_id).map_err(err)?;
            let raw = need(view, Family::State, &key)?;
            let (ar, anchor) = AnchorState::decode(&raw).map_err(err)?;
            prior(ar, previous)?;
            if anchor.query_tenant.is_some() && !crate::source::original_read_control_drained(view,g,before.index,&expiry.execution_id)? {continue;}
            let pk = model::protection_key(g, &expiry.execution_id).map_err(err)?;
            let pv = need(view, Family::State, &pk)?;
            let (pr, protection) = ExecutionProtection::decode(&pv).map_err(err)?;
            prior(pr, previous)?;
            expiry.require(&anchor, ar, &protection, pr).map_err(err)?;
            let old_owner = state::authoritative_owner_index_key(
                g,
                &anchor.anchor.owner_id,
                &anchor.anchor.owner_incarnation,
                &expiry.execution_id,
            )
            .map_err(err)?;
            let old_index = need(view, Family::Auxiliary, &old_owner)?;
            let (ir, index) = OwnerIndex::decode(&old_index).map_err(err)?;
            prior(ir, previous)?;
            if ir != ar
                || index.token != anchor.anchor.fencing_token
                || index.version != anchor.version
            {
                return Err(err("selected expiry anchor/owner index mismatch"));
            }
            // The active task's fence and the pending journal's original
            // publisher must remain usable until their work has drained.
            if !slots.execution_eligible(&expiry.execution_id, Some(&anchor), None)? {
                continue;
            }
            let new_owner = state::authoritative_owner_index_key(
                g,
                &who.coordinator_id,
                &who.incarnation,
                &expiry.execution_id,
            )
            .map_err(err)?;
            if old_owner != new_owner && owned >= cap {
                if changes.is_empty() {
                    advance(batch)?;
                    return Ok(reject(Reject::Capacity));
                }
                break 'scan;
            }
            batch
                .compare(Family::State, &key, Some(&raw))
                .map_err(err)?;
            batch.compare(Family::State, &pk, Some(&pv)).map_err(err)?;
            batch
                .compare(Family::Auxiliary, &old_owner, Some(&old_index))
                .map_err(err)?;
            if old_owner != new_owner {
                if view
                    .read(Family::Auxiliary, &new_owner)
                    .map_err(err)?
                    .is_some()
                {
                    return Err(err("duplicate new owner index on expired claim"));
                }
                batch
                    .compare(Family::Auxiliary, &new_owner, None)
                    .map_err(err)?;
            }
            let exact = windows(
                view,
                g,
                &expiry.execution_id,
                previous,
                Some(&protection),
                policy,
                snapshot,
                Some(batch),
            )?;
            if !exact.positively_drained() {
                return Err(err("expiry index contains undrained original read window"));
            }
            let one = ExecutionOwnerIntent {
                operation_id: op.clone(),
                execution_id: expiry.execution_id.clone(),
                owner: intent.owner.clone(),
                absolute_deadline: intent.absolute_deadline,
                action: ExecutionAction::ReplaceExpired {
                    old: ExpectedExecution {
                        owner_id: anchor.anchor.owner_id.clone(),
                        owner_incarnation: anchor.anchor.owner_incarnation.clone(),
                        token: index.token,
                        version: index.version,
                    },
                    lease_millis,
                },
            };
            let plan = transition::plan(
                &one,
                now,
                Some(&anchor),
                Some(index),
                &exact,
                next_token,
                next_policy,
            )
            .map_err(err)?
            .map_err(|_| err("eligible selected expiry failed exact current replacement"))?;
            let value = plan.anchor.encode(revision).map_err(err)?;
            let ni = OwnerIndex {
                token: plan.anchor.anchor.fencing_token,
                version: plan.anchor.version,
            }
            .encode(revision)
            .map_err(err)?;
            let expiry_change = prepare_expiry(
                view,
                g,
                Some((&anchor, ar)),
                Some((&protection, pr)),
                &plan.anchor,
                revision,
                &protection,
                pr,
                batch,
            )?;
            let old_bytes = sum(
                sum(byte_count(&key, &raw)?, byte_count(&old_owner, &old_index)?)?,
                expiry_change.old_bytes()?,
            )?;
            let new_bytes = sum(
                sum(byte_count(&key, &value)?, byte_count(&new_owner, &ni)?)?,
                expiry_change.new_bytes()?,
            )?;
            let Some(candidate_policy) = next_policy
                .replace_occupancy(old_bytes, new_bytes, false, false)
                .map_err(err)?
            else {
                if changes.is_empty() {
                    advance(batch)?;
                    return Ok(reject(Reject::Capacity));
                }
                break 'scan;
            };
            if selected
                .insert(expiry.execution_id.clone(), plan.anchor.anchor.clone())
                .is_some()
            {
                return Err(err("duplicate selected expired execution"));
            }
            let trial = ExecutionOwnerReceipt {
                operation_id: op.clone(),
                intent_sha256: digest,
                absolute_deadline: intent.absolute_deadline,
                applied_revision: revision,
                owner: intent.owner.clone(),
                outcome: ExecutionOwnerOutcome::ClaimedExpired {
                    anchors: selected.values().cloned().collect(),
                },
            };
            match trial.encode(rb.max_receipt_payload as usize) {
                Ok(_) => (),
                Err(meta_protocol::storage::CodecError::Bounds) => {
                    selected.remove(&expiry.execution_id);
                    if changes.is_empty() {
                        advance(batch)?;
                        return Ok(reject(Reject::Capacity));
                    }
                    break 'scan;
                }
                Err(e) => return Err(err(e)),
            }
            if old_owner != new_owner {
                owned = owned
                    .checked_add(1)
                    .ok_or_else(|| err("claim owner count overflow"))?;
            }
            next_policy = candidate_policy;
            next_token = plan.token;
            let reader_retirement = if anchor.query_tenant.is_some() {
                Some(crate::source::plan_reader_retirement(
                    view, g, before, &anchor.anchor, policy.max_journal_event_bytes, true,
                )?)
            } else {
                None
            };
            let schedule_retirement = if reader_retirement.is_some() {
                crate::source::plan_schedule_retirement(
                    view, g, before, &anchor.anchor, now, revision, policy.max_journal_event_bytes,
                )?
            } else {
                None
            };
            let retained_retirement = if reader_retirement.is_some() {
                crate::source::plan_retained_retirement(
                    view, g, before, &anchor.anchor, now, revision, policy.max_journal_event_bytes,
                )?
            } else {
                None
            };
            changes.push(ClaimChange {
                key,
                value,
                old_owner,
                new_owner,
                new_index: ni,
                expiry: expiry_change,
                reader_retirement,
                schedule_retirement,
                retained_retirement,
            });
        }
        if !page.has_more {
            break;
        }
    }
    let receipt = ExecutionOwnerReceipt {
        operation_id: op.clone(),
        intent_sha256: digest,
        absolute_deadline: intent.absolute_deadline,
        applied_revision: revision,
        owner: intent.owner.clone(),
        outcome: ExecutionOwnerOutcome::ClaimedExpired {
            anchors: selected.into_values().collect(),
        },
    };
    let r = OperationReceipt::ExecutionOwner(receipt.clone());
    let Some((next_receipt, receipt_bytes)) =
        rb.admit_receipt(EXECUTION_OWNER_SCOPE, &r).map_err(err)?
    else {
        advance(batch)?;
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    let rk = state::receipt_key(g, EXECUTION_OWNER_SCOPE, op).map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch.compare(Family::Auxiliary, &rk, None).map_err(err)?;
    if !changes.is_empty() {
        batch
            .put(
                Family::State,
                token_key,
                &next_token.encode(revision).map_err(err)?,
            )
            .map_err(err)?;
        batch
            .put(
                Family::State,
                budget_key,
                &next_policy.encode(revision).map_err(err)?,
            )
            .map_err(err)?
    }
    for c in changes {
        if let Some(readers) = c.reader_retirement {
            readers.stage(batch)?;
        }
        if let Some(schedule) = c.schedule_retirement {
            schedule.stage(batch)?;
        }
        if let Some(retained) = c.retained_retirement {
            retained.stage(batch)?;
        }
        c.expiry.stage(batch)?;
        if c.old_owner != c.new_owner {
            batch.delete(Family::Auxiliary, &c.old_owner).map_err(err)?;
        }
        batch.put(Family::State, &c.key, &c.value).map_err(err)?;
        batch
            .put(Family::Auxiliary, &c.new_owner, &c.new_index)
            .map_err(err)?;
    }
    batch
        .put(
            Family::State,
            &rb_key,
            &next_receipt.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &rk, &receipt_bytes)
        .map_err(err)?;
    advance(batch)?;
    Ok(TypedResponse::ExecutionOwner(receipt))
}

/// Point-in-time evidence for an owner considering retirement. A subsequent
/// mutation must still prove the same fence and drain conditions at apply.
pub fn retirement_ready(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    anchor: &AnchorState,
    observed: InstantValue,
) -> io::Result<bool> {
    if anchor.retired
        || anchor.anchor.acquired_at > observed
        || anchor.anchor.expires_at <= observed
        || anchor.coordinator_work_pending()
    {
        return Ok(false);
    }
    let Some(slots) = drained_read_windows(view, generation, applied, anchor)? else {
        return Ok(false);
    };
    slots.execution_drained(&anchor.anchor.execution_id, None)
}

pub(crate) fn shuffle_drained(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    anchor: &AnchorState,
    batch: &mut AtomicBatch,
) -> io::Result<bool> {
    let Some(slots) = drained_read_windows(view, generation, applied, anchor)? else {
        return Ok(false);
    };
    slots.shuffle_drained(anchor, batch)
}

fn drained_read_windows<'a, 'db>(
    view: &'a ReadView<'db>,
    generation: u64,
    applied: PersistedLogId,
    anchor: &AnchorState,
) -> io::Result<Option<super::tenant::SelectedSlots<'a, 'db>>> {
    let id = &anchor.anchor.execution_id;
    let raw = need(
        view,
        Family::State,
        &model::budget_key(generation).map_err(err)?,
    )?;
    let (revision, budget) = ExecutionOwnerBudget::decode(&raw).map_err(err)?;
    prior(revision, applied.index)?;
    let capacity = CommittedCapacity::from_view(view, generation)?;
    let raw = need(
        view,
        Family::State,
        &model::protection_key(generation, id).map_err(err)?,
    )?;
    let (revision, protection) = ExecutionProtection::decode(&raw).map_err(err)?;
    prior(revision, applied.index)?;
    if protection.execution_id != *id {
        return Err(err("execution protection key mismatch"));
    }
    if !windows(
        view,
        generation,
        id,
        applied.index,
        Some(&protection),
        budget,
        capacity,
        None,
    )?
    .positively_drained()
    {
        return Ok(None);
    }
    Ok(Some(super::tenant::SelectedSlots {
        view,
        generation,
        previous: applied,
        capacity,
        budget,
    }))
}

mod maintenance;
mod scheduled;
