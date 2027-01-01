//! Single selected-view archive control transition stage. No provider calls,
//! no standalone transaction/commit, no separate metadata owner. Ingress is
//! the authenticated archive control command boundary; this module makes only
//! selected-view decisions and stages caller-owned batch mutations.
use crate::archive::retirement::{
    stage_terminal_retirement, RetirementRejection, StagedRetirement, VerifiedRetirement,
};
use crate::CommittedCapacity;
use meta_common::digest::sha256 as sha;
use meta_protocol::{
    command::TypedResponse,
    receipt::archive::{
        control::{
            ArchiveAction, ArchiveControlCommand, ArchiveControlOutcome, ArchiveControlRejection,
        },
        retention::{
            advance_terminal_watermark, advance_verified_watermark, ArchiveRetentionPolicy,
            MAX_TERMINAL_HOT_BYTES, MAX_TERMINAL_HOT_RECEIPTS,
        },
        safety::{ArchiveRecoveryBarrierIdentity, ArchiveSafetyBarrier, VerifiedRetentionBarrier},
        transfer::ArchiveTransferState,
        ArchiveRoot,
    },
    state::{self, decode_operation_receipt, AnchorState, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use sha2::{Digest, Sha256};
use std::io;
fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[allow(clippy::too_many_arguments)]
pub fn require_current_archive_maintenance(
    view: &ReadView<'_>,
    generation: u64,
    target: &meta_protocol::command::MetaScopeRoute,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    anchor: &AnchorState,
    previous: PersistedLogId,
    clock: meta_protocol::command::InstantValue,
    limits: meta_protocol::snapshot::SnapshotLimits,
    pre: &mut crate::snapshot::AdminPreimages,
) -> io::Result<
    Option<(
        meta_protocol::snapshot::role::SnapshotArchiveAdminRole,
        [u8; 32],
        meta_protocol::snapshot::role::RootAdminFacts,
    )>,
> {
    use meta_protocol::{
        root::directory::{self, ScopeRoute, ROOT_DIRECTORY_SCOPE},
        scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    };
    let key = state::route_key(generation, ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
    let raw = need(view, Family::State, &key)?;
    let (rev, root, _) = state::decode_route(&raw).map_err(ioerr)?;
    prior(rev, previous.index)?;
    let ck = state::clock_key(generation, ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
    let cr = need(view, Family::State, &ck)?;
    let (rev, floor) = state::decode_clock(&cr).map_err(ioerr)?;
    prior(rev, previous.index)?;
    if clock < floor {
        return Ok(None);
    }
    let Some((role, hash, facts)) = crate::snapshot::require_current_admin(
        view,
        generation,
        &root,
        &actor.actor,
        anchor,
        actor.credential_sha256,
        meta_protocol::snapshot::role::RETENTION | meta_protocol::snapshot::role::INSTALL,
        previous,
        limits.membership,
        floor,
        clock,
        pre,
    )?
    else {
        return Ok(None);
    };
    if actor.scoped_role_sha256 != hash {
        return Ok(None);
    }
    let tk = directory::scope_key(generation, &target.scope_id).map_err(ioerr)?;
    let tr = need(view, Family::State, &tk)?;
    let d = ScopeRoute::decode(&tr).map_err(ioerr)?;
    let qk = scope_recovery_qualified_key(generation, &target.scope_id).map_err(ioerr)?;
    let qr = need(view, Family::State, &qk)?;
    let q = ScopeRecoveryQualified::decode(&qr).map_err(ioerr)?;
    if target.scope_id == ROOT_DIRECTORY_SCOPE
        || d.binding().map_err(ioerr)? != *target
        || !d.permits_ordinary(target).map_err(ioerr)?
        || q.require_route(&d, previous).is_err()
        || root.group_id != target.group_id
        || root.cluster_incarnation != target.cluster_incarnation
    {
        return Ok(None);
    }
    pre.add(key, Some(raw))?;
    pre.add(ck, Some(cr))?;
    pre.add(tk, Some(tr))?;
    pre.add(qk, Some(qr))?;
    Ok(Some((role, hash, facts)))
}
/// Original exact current BackupProvider enrollment/process. The writer and
/// read-only provider preview/reconcile share this selected authority check.
pub(crate) fn read_current_archive_provider(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    certificate: [u8; 32],
    enrollment_revision: u64,
    pre: &mut crate::snapshot::AdminPreimages,
) -> io::Result<Option<meta_protocol::receipt::archive::transfer::ProviderIdentity>> {
    use meta_protocol::{
        receipt::archive::transfer::ProviderIdentity,
        root::directory::{
            self, RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
        },
    };
    let provider_key = directory::actor_enrollment_key(generation, certificate).map_err(ioerr)?;
    let Some(provider_raw) = view.read(Family::State, &provider_key).map_err(ioerr)? else {
        return Ok(None);
    };
    let (pr, enrollment) = RootActorEnrollment::decode(&provider_raw).map_err(ioerr)?;
    prior(pr, previous.index)?;
    let root_route_key = state::route_key(generation, ROOT_DIRECTORY_SCOPE).map_err(ioerr)?;
    let root_route_raw = need(view, Family::State, &root_route_key)?;
    let (rr, root_route, _) = state::decode_route(&root_route_raw).map_err(ioerr)?;
    prior(rr, previous.index)?;
    // This owner proves the original provider against its actual co-located
    // root consensus cut. Independent remote group coordinates are not
    // interchangeable with root enrollment revisions.
    if root_route.scope_id != ROOT_DIRECTORY_SCOPE
        || root_route.group_id != route.group_id
        || root_route.cluster_incarnation != route.cluster_incarnation
        || !enrollment.active
        || enrollment.role != RootActorRole::BackupProvider
        || enrollment.certificate_sha256 != certificate
        || enrollment.cluster_incarnation != route.cluster_incarnation
        || enrollment.root_authority_epoch != root_route.authority_epoch
        || enrollment.registry_authority_epoch != root_route.authority_epoch
        || enrollment.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
        || pr != enrollment_revision
    {
        return Ok(None);
    }
    let expected = RootActorProcess::for_actor(&enrollment).map_err(ioerr)?;
    let pk = expected.key(generation).map_err(ioerr)?;
    let raw = need(view, Family::State, &pk)?;
    let (rev, process) = RootActorProcess::decode(&raw).map_err(ioerr)?;
    prior(rev, previous.index)?;
    if process != expected {
        return Ok(None);
    }
    let selected = ProviderIdentity {
        certificate_sha256: certificate,
        enrollment_revision: pr,
        enrollment_sha256: sha(&provider_raw),
        process_sha256: sha(&raw),
    };
    if route.scope_id != ROOT_DIRECTORY_SCOPE {
        pre.add(root_route_key, Some(root_route_raw))?;
    }
    pre.add(provider_key, Some(provider_raw))?;
    pre.add(pk, Some(raw))?;
    Ok(Some(selected))
}
fn require_current_archive_provider(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    provider: &meta_protocol::receipt::archive::transfer::ProviderIdentity,
    pre: &mut crate::snapshot::AdminPreimages,
) -> io::Result<bool> {
    Ok(read_current_archive_provider(
        view,
        generation,
        previous,
        route,
        provider.certificate_sha256,
        provider.enrollment_revision,
        pre,
    )?
    .as_ref()
        == Some(provider))
}
/// Verify actual permanent actor rows at the original START/admission cut.
/// Historical revocation after that cut preserves custody, never new I/O.
pub fn require_original_provider_slot_custody(
    view: &ReadView<'_>,
    g: u64,
    boundary: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    slot: &meta_protocol::receipt::archive::transfer::TransferSlot,
    pre: &mut crate::snapshot::AdminPreimages,
) -> io::Result<()> {
    use meta_protocol::{
        object::transfer::require_historical_actor,
        receipt::archive::transfer::ProviderDispatch,
        root::directory::{
            self, RootActorEnrollment, RootActorProcess, RootActorRole, ROOT_DIRECTORY_SCOPE,
        },
    };
    let load =
        |certificate: [u8; 32], pre: &mut crate::snapshot::AdminPreimages| -> io::Result<_> {
            let key = directory::actor_enrollment_key(g, certificate).map_err(ioerr)?;
            let raw = need(view, Family::State, &key)?;
            let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(ioerr)?;
            let process = RootActorProcess::for_actor(&actor).map_err(ioerr)?;
            let pk = process.key(g).map_err(ioerr)?;
            let pr = need(view, Family::State, &pk)?;
            let (prev, actual) = RootActorProcess::decode(&pr).map_err(ioerr)?;
            if actor.cluster_incarnation != route.cluster_incarnation
                || actor.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            {
                return Err(err("original provider slot historical actor route differs"));
            }
            pre.add(key, Some(raw))?;
            pre.add(pk, Some(pr.clone()))?;
            Ok((rev, actor, prev, actual, pr))
        };
    let Some(starter) = slot.original_starter() else {
        return Ok(());
    };
    let start = slot
        .start_log()
        .ok_or_else(|| err("original provider slot START missing"))?;
    let (rev, actor, prev, process, _) = load(starter.credential_sha256, pre)?;
    if actor.logical_id != starter.actor.owner_id
        || actor.process_incarnation != starter.actor.owner_incarnation
    {
        return Err(err("original provider slot starter process differs"));
    }
    require_historical_actor(
        start,
        boundary,
        prev,
        RootActorRole::Administrator,
        starter.credential_sha256,
        rev,
        &actor,
        prev,
        &process,
    )
    .map_err(ioerr)?;
    if let ProviderDispatch::ProviderAdmitted(a) = &slot.dispatch {
        let (rev, actor, prev, process, pr) = load(a.provider.certificate_sha256, pre)?;
        require_historical_actor(
            a.admitted_log,
            boundary,
            a.provider.enrollment_revision,
            RootActorRole::BackupProvider,
            a.provider.certificate_sha256,
            rev,
            &actor,
            prev,
            &process,
        )
        .map_err(ioerr)?;
        let mut original = actor;
        original.active = true;
        if sha(&original
            .encode(a.provider.enrollment_revision)
            .map_err(ioerr)?)
            != a.provider.enrollment_sha256
            || sha(&pr) != a.provider.process_sha256
        {
            return Err(err(
                "original provider slot admitted enrollment/process digest differs",
            ));
        }
    }
    Ok(())
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoverageExtensionPurpose {
    PreviewStarted,
    ReconcileAdmitted,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedCoverageExtension {
    pub route: meta_protocol::command::MetaScopeRoute,
    pub activation_version: u64,
    pub root_commitment: [u8; 32],
    pub policy_sha256: [u8; 32],
    pub archive_limits: meta_protocol::receipt::archive::ArchiveLimits,
    pub progress_sha256: [u8; 32],
    pub kind: meta_protocol::receipt::archive::index::coverage::extension::CoverageExtensionKind,
    pub original: meta_protocol::object::ImmutableObjectRef,
    pub before: meta_protocol::receipt::archive::safety::FixedRetentionEvidence,
    pub prior_retained_through: meta_protocol::command::InstantValue,
    pub required_through: meta_protocol::command::InstantValue,
    pub start: PersistedLogId,
    pub original_deadline: meta_protocol::command::InstantValue,
    pub claim: [u8; 32],
    pub admitted: Option<PersistedLogId>,
    pub admitted_preimage_sha256: Option<[u8; 32]>,
    pub original_actor: meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    pub original_provider: meta_protocol::receipt::archive::transfer::ProviderIdentity,
    pub current_provider: meta_protocol::receipt::archive::transfer::ProviderIdentity,
    pub current_actor: meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    pub expires_at: meta_protocol::command::InstantValue,
}
#[derive(Clone, Debug)]
pub struct SelectedCoverageRead {
    pub route: meta_protocol::command::MetaScopeRoute,
    pub activation_version: u64,
    pub selected_applied: PersistedLogId,
    pub root_commitment: [u8; 32],
    pub policy_sha256: [u8; 32],
    pub archive_limits: meta_protocol::receipt::archive::ArchiveLimits,
    pub root: ArchiveRoot,
    pub transfer: ArchiveTransferState,
    pub progress: meta_protocol::receipt::archive::index::coverage::CoverageProgress,
    pub progress_sha256: [u8; 32],
    pub current_provider: meta_protocol::receipt::archive::transfer::ProviderIdentity,
    pub current_actor: meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    pub expires_at: meta_protocol::command::InstantValue,
}
/// Selected bounded maintenance data, from the same actual route, clock,
/// original root role/anchor and enrolled provider used by every extension
/// and streamed current witness. No new authorization or write owner.
#[derive(Clone, Debug)]
pub struct SelectedCoverageMaintenance {
    pub route: meta_protocol::command::MetaScopeRoute,
    pub activation_version: u64,
    pub selected_applied: PersistedLogId,
    pub root_commitment: [u8; 32],
    pub policy_sha256: [u8; 32],
    pub archive_limits: meta_protocol::receipt::archive::ArchiveLimits,
    pub safety_sha256: [u8; 32],
    pub min_archive_protection_millis: u64,
    pub root: ArchiveRoot,
    pub transfer: ArchiveTransferState,
    pub progress: Option<meta_protocol::receipt::archive::index::coverage::CoverageProgress>,
    pub current_provider: meta_protocol::receipt::archive::transfer::ProviderIdentity,
    pub current_actor: meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    pub expires_at: meta_protocol::command::InstantValue,
}
#[allow(clippy::too_many_arguments)]
pub fn select_coverage_maintenance(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    activation: u64,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    provider: &meta_protocol::receipt::archive::transfer::ProviderIdentity,
    now: meta_protocol::command::InstantValue,
    deadline: meta_protocol::command::InstantValue,
    limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<Option<SelectedCoverageMaintenance>> {
    use meta_protocol::{
        root::directory::ROOT_DIRECTORY_SCOPE,
        snapshot::role::{INSTALL, RETENTION},
    };
    let key = state::route_key(g, &route.scope_id).map_err(ioerr)?;
    let raw = need(view, Family::State, &key)?;
    let (rev, actual, a) = state::decode_route(&raw).map_err(ioerr)?;
    prior(rev, previous.index)?;
    if actual != *route
        || a != activation
        || now.nano % 1000 != 0
        || deadline.nano % 1000 != 0
        || deadline <= now
    {
        return Ok(None);
    }
    let ck = state::clock_key(g, &route.scope_id).map_err(ioerr)?;
    let (cr, clock) = state::decode_clock(&need(view, Family::State, &ck)?).map_err(ioerr)?;
    prior(cr, previous.index)?;
    if now < clock {
        return Ok(None);
    }
    let pk = state::archive_retention_key(g, &route.scope_id).map_err(ioerr)?;
    let pr = need(view, Family::State, &pk)?;
    let (r, policy) = ArchiveRetentionPolicy::decode(&pr).map_err(ioerr)?;
    prior(r, previous.index)?;
    let bk = state::receipt_budget_key(g, &route.scope_id).map_err(ioerr)?;
    let (r, budget) = ReceiptBudget::decode(&need(view, Family::State, &bk)?).map_err(ioerr)?;
    prior(r, previous.index)?;
    let archive_limits = policy.limits(&budget).map_err(ioerr)?;
    let rk = state::archive_root_key(g, &route.scope_id).map_err(ioerr)?;
    let (r, root) =
        ArchiveRoot::decode(&need(view, Family::State, &rk)?, archive_limits).map_err(ioerr)?;
    prior(r, previous.index)?;
    let tk = state::archive_transfer_key(g, &route.scope_id).map_err(ioerr)?;
    let (r, transfer) = ArchiveTransferState::decode(
        &need(view, Family::State, &tk)?,
        archive_limits.max_object_bytes,
    )
    .map_err(ioerr)?;
    prior(r, previous.index)?;
    transfer.require_applied(r, previous).map_err(ioerr)?;
    transfer.require_current_route(route).map_err(ioerr)?;
    let sk = state::archive_safety_key(g, &route.scope_id).map_err(ioerr)?;
    let safety_raw = need(view, Family::State, &sk)?;
    let (r, safety) = ArchiveSafetyBarrier::decode(&safety_raw, archive_limits.max_object_bytes)
        .map_err(ioerr)?;
    prior(r, previous.index)?;
    if route.scope_id == ROOT_DIRECTORY_SCOPE {
        let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&need(
            view,
            Family::HardState,
            meta_protocol::root::genesis::ROOT_GENESIS_KEY,
        )?)
        .map_err(ioerr)?;
        if marker
            .retention_released
            .as_ref()
            .is_none_or(|r| !r.released_at.at_or_before(previous))
        {
            return Ok(None);
        }
    }
    if root
        .require_original_transfer(&transfer, archive_limits)
        .is_err()
    {
        return Ok(None);
    }
    if !meta_protocol::receipt::archive::safety::terminal_archive_scope(&route.scope_id)
        && (root.count != 0
            || safety.coverage.progress.is_some()
            || safety.coverage.completed.is_some())
    {
        return Err(err("nonterminal scope cannot own original coverage cursor"));
    }
    if let Some(progress) = &safety.coverage.progress {
        if progress.identity.route != *route
            || progress.identity.policy != sha(&pr)
            || progress
                .require_selected(&root, &transfer, previous, archive_limits)
                .is_err()
        {
            return Ok(None);
        }
    }
    if actor.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
        return Ok(None);
    }
    let ak = state::authoritative_anchor_key(g, &actor.actor.execution_id).map_err(ioerr)?;
    let (ar, anchor) = AnchorState::decode(&need(view, Family::State, &ak)?).map_err(ioerr)?;
    prior(ar, previous.index)?;
    let mut facts = crate::snapshot::AdminPreimages::default();
    let selected = if route.scope_id == ROOT_DIRECTORY_SCOPE {
        crate::snapshot::require_current_admin(
            view,
            g,
            route,
            &actor.actor,
            &anchor,
            actor.credential_sha256,
            INSTALL | RETENTION,
            previous,
            limits.membership,
            clock,
            now,
            &mut facts,
        )?
    } else {
        require_current_archive_maintenance(
            view, g, route, actor, &anchor, previous, now, limits, &mut facts,
        )?
    };
    let Some((role, role_sha, _)) = selected else {
        return Ok(None);
    };
    if role_sha != actor.scoped_role_sha256
        || !require_current_archive_provider(view, g, previous, route, provider, &mut facts)?
    {
        return Ok(None);
    }
    let expires = deadline.min(role.expires_at).min(anchor.anchor.expires_at);
    if expires <= now {
        return Ok(None);
    }
    Ok(Some(SelectedCoverageMaintenance {
        route: route.clone(),
        activation_version: activation,
        selected_applied: previous,
        root_commitment: root.commitment(archive_limits).map_err(ioerr)?,
        policy_sha256: sha(&pr),
        archive_limits,
        safety_sha256: sha(&safety_raw),
        min_archive_protection_millis: policy.min_archive_protection_millis,
        root,
        transfer,
        progress: safety.coverage.progress,
        current_provider: provider.clone(),
        current_actor: actor.clone(),
        expires_at: expires,
    }))
}
#[allow(clippy::too_many_arguments)]
fn select_current_coverage_context(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    activation: u64,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    provider: &meta_protocol::receipt::archive::transfer::ProviderIdentity,
    expected_progress: [u8; 32],
    now: meta_protocol::command::InstantValue,
    deadline: meta_protocol::command::InstantValue,
    require_original: bool,
    limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<Option<SelectedCoverageRead>> {
    let Some(selected) = select_coverage_maintenance(
        view, g, previous, route, activation, actor, provider, now, deadline, limits,
    )?
    else {
        return Ok(None);
    };
    let Some(progress) = selected.progress else {
        return Ok(None);
    };
    if progress.commitment().map_err(ioerr)? != expected_progress {
        return Ok(None);
    }
    let mut expires = selected.expires_at;
    if require_original {
        if progress.identity.actor != *actor
            || progress.identity.provider != *provider
            || now >= progress.identity.required
        {
            return Ok(None);
        }
        expires = expires.min(progress.identity.required);
    }
    if expires <= now {
        return Ok(None);
    }
    Ok(Some(SelectedCoverageRead {
        route: selected.route,
        activation_version: activation,
        selected_applied: previous,
        root_commitment: selected.root_commitment,
        policy_sha256: selected.policy_sha256,
        archive_limits: selected.archive_limits,
        root: selected.root,
        transfer: selected.transfer,
        progress,
        progress_sha256: expected_progress,
        current_provider: selected.current_provider,
        current_actor: selected.current_actor,
        expires_at: expires,
    }))
}
/// Public narrow original cursor read. Provider still verifies the streamed
/// exact pending path with CoverageProgress::require_next_original_read_source
/// before any physical I/O, and reselects same current authority afterwards.
#[allow(clippy::too_many_arguments)]
pub fn select_coverage_current_read(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    activation: u64,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    provider: &meta_protocol::receipt::archive::transfer::ProviderIdentity,
    expected_progress: [u8; 32],
    now: meta_protocol::command::InstantValue,
    deadline: meta_protocol::command::InstantValue,
    requested_retention: Option<meta_protocol::command::InstantValue>,
    limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<Option<SelectedCoverageRead>> {
    let Some(selected) = select_current_coverage_context(
        view,
        g,
        previous,
        route,
        activation,
        actor,
        provider,
        expected_progress,
        now,
        deadline,
        true,
        limits,
    )?
    else {
        return Ok(None);
    };
    if requested_retention.is_some_and(|v| v <= now || v > selected.progress.identity.required) {
        return Ok(None);
    }
    Ok(Some(selected))
}
/// Exact current selected TLS provider/current root maintenance authority.
/// Preview never authorizes physical PUT: only the first known actual
/// ProviderAdmit CAS response can. Reconcile is strictly read-only.
#[allow(clippy::too_many_arguments)]
pub fn select_coverage_extension(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    activation: u64,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    provider: &meta_protocol::receipt::archive::transfer::ProviderIdentity,
    kind: meta_protocol::receipt::archive::index::coverage::extension::CoverageExtensionKind,
    expected_progress: [u8; 32],
    now: meta_protocol::command::InstantValue,
    deadline: meta_protocol::command::InstantValue,
    purpose: CoverageExtensionPurpose,
    limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<Option<SelectedCoverageExtension>> {
    use meta_protocol::receipt::archive::index::coverage::extension::ExtensionPhase;
    let Some(selected) = select_current_coverage_context(
        view,
        g,
        previous,
        route,
        activation,
        actor,
        provider,
        expected_progress,
        now,
        deadline,
        false,
        limits,
    )?
    else {
        return Ok(None);
    };
    let progress = &selected.progress;
    let expires = selected.expires_at;
    let Some(ext) = &progress.extension else {
        return Ok(None);
    };
    let slot = ext.slot(kind);
    let (start, original_deadline, claim, admitted, admitted_preimage_sha256, original_provider) =
        match (&slot.phase, purpose) {
            (
                ExtensionPhase::Started {
                    at,
                    deadline: original,
                },
                CoverageExtensionPurpose::PreviewStarted,
            ) => {
                if progress.identity.actor != *actor
                    || progress.identity.provider != *provider
                    || now >= *original
                    || now >= slot.before.retained_through
                    || expires > *original
                {
                    return Ok(None);
                }
                (
                    *at,
                    *original,
                    progress.extension_claim(kind, provider).map_err(ioerr)?,
                    None,
                    None,
                    provider.clone(),
                )
            }
            (ExtensionPhase::Admitted(a), CoverageExtensionPurpose::ReconcileAdmitted) => (
                a.started,
                a.deadline,
                a.claim,
                Some(a.admitted),
                Some(a.prior_progress_sha256),
                a.provider.clone(),
            ),
            _ => return Ok(None),
        };
    Ok(Some(SelectedCoverageExtension {
        route: route.clone(),
        activation_version: activation,
        root_commitment: selected.root_commitment,
        policy_sha256: selected.policy_sha256,
        archive_limits: selected.archive_limits,
        progress_sha256: expected_progress,
        kind,
        original: slot.original.clone(),
        before: slot.before.clone(),
        prior_retained_through: slot.before.retained_through,
        required_through: progress.identity.required,
        start,
        original_deadline,
        claim,
        admitted,
        admitted_preimage_sha256,
        original_actor: progress.identity.actor.clone(),
        original_provider,
        current_provider: provider.clone(),
        current_actor: actor.clone(),
        expires_at: expires,
    }))
}
/// Read-after-known-success only. Caller must hold the actual first
/// acknowledged durable ProviderAdmit outcome; this read alone is NEVER
/// permission to perform the provider extension. Exact returned committed
/// safety envelope, original claim and full admitted identity are checked.
#[allow(clippy::too_many_arguments)]
pub fn select_coverage_extension_after_admit(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    route: &meta_protocol::command::MetaScopeRoute,
    activation: u64,
    actor: &meta_protocol::receipt::archive::transfer::ArchiveAuthority,
    provider: &meta_protocol::receipt::archive::transfer::ProviderIdentity,
    kind: meta_protocol::receipt::archive::index::coverage::extension::CoverageExtensionKind,
    expected_safety_sha256: [u8; 32],
    expected_admitted: PersistedLogId,
    original_claim: [u8; 32],
    now: meta_protocol::command::InstantValue,
    deadline: meta_protocol::command::InstantValue,
    limits: meta_protocol::snapshot::SnapshotLimits,
) -> io::Result<Option<SelectedCoverageExtension>> {
    let sk = state::archive_safety_key(g, &route.scope_id).map_err(ioerr)?;
    let raw = need(view, Family::State, &sk)?;
    if sha(&raw) != expected_safety_sha256 {
        return Ok(None);
    }
    let (rev, safety) = ArchiveSafetyBarrier::decode(&raw, 8 * 1024 * 1024).map_err(ioerr)?;
    if rev != expected_admitted.index || !expected_admitted.at_or_before(previous) {
        return Ok(None);
    }
    let Some(progress) = safety.coverage.progress else {
        return Ok(None);
    };
    let expected = progress.commitment().map_err(ioerr)?;
    let Some(selected) = select_coverage_extension(
        view,
        g,
        previous,
        route,
        activation,
        actor,
        provider,
        kind,
        expected,
        now,
        deadline,
        CoverageExtensionPurpose::ReconcileAdmitted,
        limits,
    )?
    else {
        return Ok(None);
    };
    if selected.admitted != Some(expected_admitted)
        || selected.claim != original_claim
        || selected.original_actor != *actor
        || selected.original_provider != *provider
        || now >= selected.original_deadline
        || selected.expires_at > selected.original_deadline
    {
        return Ok(None);
    }
    Ok(Some(selected))
}

fn prior(revision: u64, previous: u64) -> io::Result<()> {
    if revision > previous {
        return Err(err(
            "archive control current value exceeds original applied boundary",
        ));
    }
    Ok(())
}
fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(ioerr)?
        .ok_or_else(|| err("provisioned archive scope missing exact control state"))
}
fn response(revision: u64, sequence: u64, outcome: ArchiveControlOutcome) -> TypedResponse {
    TypedResponse::ArchiveControl {
        applied_revision: revision,
        sequence,
        outcome,
    }
}
fn deny(revision: u64, sequence: u64, reason: ArchiveControlRejection) -> TypedResponse {
    response(
        revision,
        sequence,
        ArchiveControlOutcome::NotAdmitted(reason),
    )
}
fn retirement_reason(v: RetirementRejection) -> ArchiveControlRejection {
    use ArchiveControlRejection as C;
    use RetirementRejection as R;
    match v {
        R::StaleRoute => C::StaleRoute,
        R::StaleRoot => C::StaleRoot,
        R::StalePolicy => C::StalePolicy,
        R::ActorOrTransferUnavailable => C::ActorOrTransferUnavailable,
        R::HotReceiptUnknown => C::HotReceiptUnknown,
        R::RetentionNotSafe => C::RetentionNotSafe,
        R::InvalidProof => C::InvalidProof,
    }
}

fn coverage_action_provider(
    action: &ArchiveAction,
) -> Option<&meta_protocol::receipt::archive::transfer::ProviderIdentity> {
    match action {
        ArchiveAction::BeginCoverage { provider, .. }
        | ArchiveAction::StepCoverage { provider, .. }
        | ArchiveAction::CompleteCoverage { provider, .. }
        | ArchiveAction::CancelCoverage { provider, .. }
        | ArchiveAction::PrepareCoverageExtension { provider, .. }
        | ArchiveAction::StartCoverageExtension { provider, .. }
        | ArchiveAction::AdmitCoverageExtension { provider, .. }
        | ArchiveAction::ObserveCoverageExtension { provider, .. } => Some(provider),
        ArchiveAction::RootBackup(_)
        | ArchiveAction::AdvanceWatermark
        | ArchiveAction::IssueSafetyBarrier { .. }
        | ArchiveAction::RebindRecoveryBarrier { .. }
        | ArchiveAction::Begin { .. }
        | ArchiveAction::ClaimRecovery { .. }
        | ArchiveAction::Start { .. }
        | ArchiveAction::ProviderAdmit { .. }
        | ArchiveAction::Acknowledge { .. }
        | ArchiveAction::Confirm { .. }
        | ArchiveAction::ReserveIndex { .. }
        | ArchiveAction::Retire { .. } => None,
    }
}

pub fn stage(
    view: &ReadView<'_>,
    generation: u64,
    previous_id: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &ArchiveControlCommand,
    batch: &mut AtomicBatch,
    snapshot_limits: CommittedCapacity,
) -> io::Result<TypedResponse> {
    stage_checked(
        view,
        generation,
        previous_id,
        applied,
        command,
        batch,
        snapshot_limits,
        None,
    )
}
/// Dry-run the sole planner for exact physical capacity classification.
/// The caller holds a real selected state cut and derives the prospective
/// next log from an actual committed local vote/tail. No database write,
/// network call, authority result or fake persisted phase is produced.
#[allow(clippy::too_many_arguments)]
pub fn preview_receipt_archive_control(
    view: &ReadView<'_>,
    generation: u64,
    previous: PersistedLogId,
    next: PersistedLogId,
    command: &ArchiveControlCommand,
    batch: &mut AtomicBatch,
    apply_limits: crate::ApplyLimits,
    snapshot_limits: meta_protocol::snapshot::SnapshotLimits,
    max_command: usize,
    check: &dyn Fn() -> io::Result<()>,
) -> io::Result<bool> {
    apply_limits.validate()?;
    let _ = snapshot_limits;
    if !command
        .is_receipt_work_control(max_command)
        .map_err(ioerr)?
    {
        return Ok(false);
    }
    let capacity = CommittedCapacity::from_view(view, generation)?;
    check()?;
    let response = stage_checked(
        view,
        generation,
        Some(previous),
        next,
        command,
        batch,
        capacity,
        Some(check),
    )?;
    check()?;
    Ok(
        matches!(response,TypedResponse::ArchiveControl{applied_revision,outcome:ArchiveControlOutcome::Updated{..}|ArchiveControlOutcome::Retired{..},..} if applied_revision==next.index),
    )
}
#[allow(clippy::too_many_arguments)]
fn stage_checked(
    view: &ReadView<'_>,
    generation: u64,
    previous_id: Option<PersistedLogId>,
    applied: PersistedLogId,
    command: &ArchiveControlCommand,
    batch: &mut AtomicBatch,
    snapshot_limits: CommittedCapacity,
    check: Option<&dyn Fn() -> io::Result<()>>,
) -> io::Result<TypedResponse> {
    use ArchiveControlRejection::*;
    let previous_id = previous_id
        .ok_or_else(|| err("archive control requires explicit provisioned original generation"))?;
    let previous = previous_id.index;
    let revision = applied.index;
    if previous.checked_add(1) != Some(revision) || !previous_id.at_or_before(applied) {
        return Err(err(
            "archive control must share exact contiguous applied index",
        ));
    }
    let scope = &command.route.scope_id;
    let route_key = state::route_key(generation, scope).map_err(ioerr)?;
    let Some(route_raw) = view.read(Family::State, &route_key).map_err(ioerr)? else {
        return Ok(deny(revision, 0, StaleRoute));
    };
    let (route_rev, route, activation) = state::decode_route(&route_raw).map_err(ioerr)?;
    prior(route_rev, previous)?;
    if route.scope_id != *scope {
        return Err(err("archive control route key identity mismatch"));
    }
    if route != command.route || activation != command.activation_version {
        return Ok(deny(revision, 0, StaleRoute));
    }
    let clock_key = state::clock_key(generation, scope).map_err(ioerr)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (clock_rev, stored_clock) = state::decode_clock(&clock_raw).map_err(ioerr)?;
    prior(clock_rev, previous)?;
    if command.observed_at.validate().is_err()
        || command.observed_at.nano % 1000 != 0
        || command.observed_at < stored_clock
    {
        return Ok(deny(revision, 0, ActorOrTransferUnavailable));
    }
    let clock = command.observed_at;
    let budget_key = state::receipt_budget_key(generation, scope).map_err(ioerr)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (budget_rev, budget) = ReceiptBudget::decode(&budget_raw).map_err(ioerr)?;
    prior(budget_rev, previous)?;
    let policy_key = state::archive_retention_key(generation, scope).map_err(ioerr)?;
    let policy_raw = need(view, Family::State, &policy_key)?;
    let (policy_rev, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(ioerr)?;
    prior(policy_rev, previous)?;
    if policy.scope_id != *scope || policy.safe_before > stored_clock {
        return Err(err("archive committed policy scope/clock mismatch"));
    }
    let limits = policy.limits(&budget).map_err(ioerr)?;
    let root_key = state::archive_root_key(generation, scope).map_err(ioerr)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let (root_rev, root) = ArchiveRoot::decode(&root_raw, limits).map_err(ioerr)?;
    prior(root_rev, previous)?;
    if root.scope_id != *scope {
        return Err(err("archive root scope mismatch"));
    }
    let commitment = root.commitment(limits).map_err(ioerr)?;
    let transfer_key = state::archive_transfer_key(generation, scope).map_err(ioerr)?;
    let transfer_raw = need(view, Family::State, &transfer_key)?;
    let (transfer_rev, transfer) =
        ArchiveTransferState::decode(&transfer_raw, limits.max_object_bytes).map_err(ioerr)?;
    prior(transfer_rev, previous)?;
    transfer
        .require_applied(transfer_rev, previous_id)
        .map_err(ioerr)?;
    transfer.require_current_route(&route).map_err(ioerr)?;
    if transfer.scope_id != *scope
        || transfer.cluster_incarnation != route.cluster_incarnation
        || transfer
            .active
            .receipt()
            .is_some_and(|a| a.root_commitment != commitment)
    {
        return Err(err(
            "archive current transfer identity differs from selected root",
        ));
    }
    let safety_key = state::archive_safety_key(generation, scope).map_err(ioerr)?;
    let safety_raw = need(view, Family::State, &safety_key)?;
    let (safety_rev, safety) =
        ArchiveSafetyBarrier::decode(&safety_raw, limits.max_object_bytes).map_err(ioerr)?;
    prior(safety_rev, previous)?;
    if safety.scope_id != *scope {
        return Err(err("archive safety barrier scope mismatch"));
    }
    let sequence = transfer.highwater;
    let (actor, action) = match command.decode_for_policy(limits) {
        Ok(v) => v,
        Err(_) => return Ok(deny(revision, sequence, InvalidProof)),
    };
    if command.expected_root != commitment {
        return Ok(deny(revision, sequence, StaleRoot));
    }
    // Late actual original ACK may survive a separately advanced retention
    // watermark or expired/rebound owner. It still requires same selected root,
    // scope, frozen sequence and exact original authenticated starter.
    let coverage_action = coverage_action_provider(&action).is_some();
    let original_ack = matches!(
        &action,
        ArchiveAction::Acknowledge { .. }
            | ArchiveAction::RootBackup(
                meta_protocol::receipt::archive::backup::RootBackupAction::Acknowledge { .. }
            )
    );
    if !original_ack && command.expected_policy_sha256 != sha(&policy_raw) {
        return Ok(deny(revision, sequence, StalePolicy));
    }
    if scope.as_slice() == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE
        && !matches!(&action, ArchiveAction::RootBackup(_))
    {
        let raw = need(
            view,
            Family::HardState,
            meta_protocol::root::genesis::ROOT_GENESIS_KEY,
        )?;
        let marker =
            meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(ioerr)?;
        if marker.retention_released.is_none() {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        }
    }
    if let ArchiveAction::Retire {
        sequence,
        leaf,
        path,
        index,
    } = &action
    {
        if safety.coverage.progress.is_some() {
            return Ok(deny(revision, *sequence, RetentionNotSafe));
        }
        return Ok(
            match stage_terminal_retirement(
                view,
                generation,
                previous_id,
                applied,
                VerifiedRetirement {
                    route: &route,
                    activation_version: activation,
                    observed_at: clock,
                    actor: &actor,
                    transfer_sequence: *sequence,
                    expected_root: commitment,
                    expected_policy_sha256: command.expected_policy_sha256,
                    old_path: path,
                    leaf,
                    new_index_object: index.clone(),
                },
                batch,
                snapshot_limits.membership,
            )? {
                StagedRetirement::Applied(plan) => response(
                    revision,
                    *sequence,
                    ArchiveControlOutcome::Retired {
                        root_commitment: plan.root.next.commitment(limits).map_err(ioerr)?,
                        receipt_sha256: plan.root.exact_hot_receipt_sha256,
                    },
                ),
                StagedRetirement::NotAdmitted(reason) => {
                    deny(revision, *sequence, retirement_reason(reason))
                }
            },
        );
    }
    // All non-ACK actions need current selected original anchor. For ACK the
    // actual ingress separately authenticates the frozen original starter;
    // never infer ACK from a later provider HEAD or reissue PUT.
    if actor.actor.execution_id != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
        return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
    }
    let anchor_key = state::anchor_key(
        generation,
        meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE,
        &actor.actor.execution_id,
    )
    .map_err(ioerr)?;
    let anchor_raw = if original_ack {
        None
    } else {
        match view.read(Family::State, &anchor_key).map_err(ioerr)? {
            Some(v) => Some(v),
            None => return Ok(deny(revision, sequence, ActorOrTransferUnavailable)),
        }
    };
    let anchor = match &anchor_raw {
        None => None,
        Some(raw) => {
            let (rev, a) = AnchorState::decode(raw).map_err(ioerr)?;
            prior(rev, previous)?;
            if a.anchor.execution_id != actor.actor.execution_id {
                return Err(err("archive anchor key identity mismatch"));
            }
            if actor.require_current(&a, clock).is_err() {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            }
            Some(a)
        }
    };
    let mut admin_preimages = crate::snapshot::AdminPreimages::default();
    let admin = if !original_ack {
        let a = anchor
            .as_ref()
            .ok_or_else(|| err("archive current scoped admin actor missing"))?;
        let caps = if matches!(&action, ArchiveAction::RootBackup(_)) {
            meta_protocol::snapshot::role::RETENTION | meta_protocol::snapshot::role::INSTALL
        } else {
            meta_protocol::snapshot::role::RETENTION
        };
        let selected_admin =
            if scope.as_slice() == meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE {
                crate::snapshot::require_current_admin(
                    view,
                    generation,
                    &route,
                    &actor.actor,
                    a,
                    actor.credential_sha256,
                    caps,
                    previous_id,
                    snapshot_limits.membership,
                    stored_clock,
                    clock,
                    &mut admin_preimages,
                )?
            } else if coverage_action || matches!(&action, ArchiveAction::ClaimRecovery { .. }) {
                require_current_archive_maintenance(
                    view,
                    generation,
                    &route,
                    &actor,
                    a,
                    previous_id,
                    clock,
                    snapshot_limits.protocol_snapshot_limits(),
                    &mut admin_preimages,
                )?
            } else {
                crate::snapshot::require_current_scoped_admin(
                    view,
                    generation,
                    &route,
                    &actor.actor,
                    a,
                    actor.credential_sha256,
                    caps,
                    previous_id,
                    snapshot_limits.membership,
                    stored_clock,
                    clock,
                    &mut admin_preimages,
                    false,
                )?
            };
        let Some((role, role_sha, facts)) = selected_admin else {
            return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
        };
        if role_sha != actor.scoped_role_sha256 {
            return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
        }
        Some((role, facts))
    } else {
        None
    };
    if let ArchiveAction::RootBackup(action) = &action {
        return crate::root::backup::stage(
            view,
            generation,
            previous_id,
            applied,
            &route,
            clock,
            stored_clock,
            &policy,
            &transfer,
            &actor,
            anchor.as_ref(),
            admin.as_ref(),
            &mut admin_preimages,
            action,
            &[
                (&route_key, &route_raw),
                (&clock_key, &clock_raw),
                (&budget_key, &budget_raw),
                (&policy_key, &policy_raw),
                (&root_key, &root_raw),
                (&transfer_key, &transfer_raw),
                (&safety_key, &safety_raw),
            ],
            &transfer_key,
            &clock_key,
            anchor_raw.as_ref().map(|r| (&anchor_key, r)),
            batch,
            snapshot_limits,
            limits.max_object_bytes,
        );
    }
    if coverage_action {
        use meta_protocol::receipt::archive::index::coverage::{
            CoverageIdentity, CoverageProgress,
        };
        let Some(provider) = coverage_action_provider(&action) else {
            return Ok(deny(revision, sequence, InvalidProof));
        };
        if !require_current_archive_provider(
            view,
            generation,
            previous_id,
            &route,
            provider,
            &mut admin_preimages,
        )? {
            return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
        }
        let mut next = safety.clone();
        match &action {
            ArchiveAction::CancelCoverage {
                expected_progress, ..
            } => {
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                if p.commitment().map_err(ioerr)? != *expected_progress
                    || p.identity.route != route
                    || !p.can_cancel_at(clock)
                {
                    return Ok(deny(revision, sequence, UnknownHeld));
                }
                if next
                    .coverage
                    .cancel_progress(*expected_progress, applied, clock)
                    .is_err()
                {
                    return Ok(deny(revision, sequence, UnknownHeld));
                }
            }
            ArchiveAction::BeginCoverage {
                expected_safety,
                required,
                ..
            } => {
                if !meta_protocol::receipt::archive::safety::terminal_archive_scope(scope) {
                    return Ok(deny(revision, sequence, InvalidProof));
                }
                if *expected_safety != sha(&safety_raw)
                    || *required < policy.required_archive_horizon(clock).map_err(ioerr)?
                    || safety.coverage.progress.is_some()
                {
                    return Ok(deny(revision, sequence, InvalidProof));
                }
                let identity = match CoverageIdentity::new(
                    route.clone(),
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    applied,
                    clock,
                    *required,
                    actor.clone(),
                    provider.clone(),
                    limits,
                ) {
                    Ok(v) => v,
                    Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                };
                next.coverage.progress =
                    match CoverageProgress::begin(identity, &root, &transfer, limits) {
                        Ok(v) => Some(v),
                        Err(_) => return Ok(deny(revision, sequence, InvalidProof)),
                    };
            }
            ArchiveAction::StepCoverage {
                expected_progress,
                evidence,
                ..
            } => {
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                next.coverage.progress = match p.advance(
                    *expected_progress,
                    &route,
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    &actor,
                    provider,
                    previous_id,
                    applied,
                    clock,
                    evidence,
                    limits,
                ) {
                    Ok(v) => Some(v),
                    Err(_) => return Ok(deny(revision, sequence, InvalidProof)),
                };
            }
            ArchiveAction::PrepareCoverageExtension {
                expected_progress,
                evidence,
                ..
            } => {
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                next.coverage.progress = match p.prepare_extension(
                    *expected_progress,
                    &route,
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    &actor,
                    provider,
                    previous_id,
                    applied,
                    clock,
                    evidence,
                    limits,
                ) {
                    Ok(v) => Some(v),
                    Err(_) => return Ok(deny(revision, sequence, InvalidProof)),
                };
            }
            ArchiveAction::StartCoverageExtension {
                expected_progress,
                kind,
                deadline,
                ..
            } => {
                let Some((role, _)) = &admin else {
                    return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
                };
                let Some(a) = &anchor else {
                    return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
                };
                if *deadline > role.expires_at.min(a.anchor.expires_at) {
                    return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
                }
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                next.coverage.progress = match p.start_extension(
                    *expected_progress,
                    &route,
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    &actor,
                    provider,
                    previous_id,
                    applied,
                    clock,
                    *kind,
                    *deadline,
                    limits,
                ) {
                    Ok(v) => Some(v),
                    Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                };
            }
            ArchiveAction::AdmitCoverageExtension {
                expected_progress,
                kind,
                start,
                claim,
                ..
            } => {
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                next.coverage.progress = match p.admit_extension(
                    *expected_progress,
                    &route,
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    &actor,
                    provider,
                    previous_id,
                    applied,
                    clock,
                    *kind,
                    *start,
                    *claim,
                    limits,
                ) {
                    Ok(v) => Some(v),
                    Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                };
            }
            ArchiveAction::ObserveCoverageExtension {
                expected_progress,
                kind,
                claim,
                observation,
                evidence,
                ..
            } => {
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                next.coverage.progress = match p.observe_extension(
                    *expected_progress,
                    &route,
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    &actor,
                    provider,
                    previous_id,
                    applied,
                    clock,
                    *kind,
                    *claim,
                    *observation,
                    evidence.clone(),
                    limits,
                ) {
                    Ok(v) => Some(v),
                    Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                };
            }
            ArchiveAction::CompleteCoverage {
                expected_progress, ..
            } => {
                let Some(p) = &safety.coverage.progress else {
                    return Ok(deny(revision, sequence, InvalidProof));
                };
                let completed = match p.complete(
                    *expected_progress,
                    &route,
                    &root,
                    &transfer,
                    sha(&policy_raw),
                    &actor,
                    provider,
                    previous_id,
                    applied,
                    clock,
                    limits,
                ) {
                    Ok(v) => v,
                    Err(_) => return Ok(deny(revision, sequence, InvalidProof)),
                };
                if safety.coverage.completed.as_ref().is_some_and(|old| {
                    old.covered_root == completed.covered_root && completed.minimum < old.minimum
                }) {
                    return Ok(deny(revision, sequence, InvalidProof));
                }
                next.coverage.completed = Some(completed);
                next.coverage.progress = None;
            }
            _ => return Ok(deny(revision, sequence, InvalidProof)),
        }
        let renewed_root = if matches!(&action, ArchiveAction::CompleteCoverage { .. })
            && transfer.active.is_idle()
        {
            let Some(proof) = &mut next.coverage.completed else {
                return Err(err("completed coverage state missing"));
            };
            let renewed = match proof.renew_idle_root(&root, &transfer, limits) {
                Ok(v) => v,
                Err(_) => return Ok(deny(revision, sequence, InvalidProof)),
            };
            if renewed != root {
                next.verified = None;
                Some(renewed.encode(revision, limits).map_err(ioerr)?)
            } else {
                None
            }
        } else {
            None
        };
        let raw = next
            .encode(revision, limits.max_object_bytes)
            .map_err(ioerr)?;
        for (key, old) in [
            (&route_key, &route_raw),
            (&clock_key, &clock_raw),
            (&budget_key, &budget_raw),
            (&policy_key, &policy_raw),
            (&root_key, &root_raw),
            (&transfer_key, &transfer_raw),
            (&safety_key, &safety_raw),
        ] {
            batch
                .compare(Family::State, key, Some(old))
                .map_err(ioerr)?;
        }
        if let Some(raw) = &anchor_raw {
            batch
                .compare(Family::State, &anchor_key, Some(raw))
                .map_err(ioerr)?;
        }
        admin_preimages.stage(batch)?;
        if let Some(raw) = renewed_root {
            batch.put(Family::State, &root_key, &raw).map_err(ioerr)?;
        }
        batch.put(Family::State, &safety_key, &raw).map_err(ioerr)?;
        batch
            .put(
                Family::State,
                &clock_key,
                &state::encode_clock(clock, revision).map_err(ioerr)?,
            )
            .map_err(ioerr)?;
        return Ok(response(
            revision,
            sequence,
            ArchiveControlOutcome::Updated {
                state_sha256: sha(&raw),
            },
        ));
    }
    // Root/transfer changes are blocked while an exact coverage traversal is
    // active. Late ACK still preserves actual custody, but invalidates coverage.
    if safety.coverage.progress.is_some() && !original_ack {
        return Ok(deny(revision, sequence, RetentionNotSafe));
    }
    if action.requires_live_ordinary_floor()
        && !crate::recovery::horizon::require_current(
            view,
            generation,
            previous_id,
            &route,
            clock,
            snapshot_limits.membership,
            batch,
        )?
    {
        return Ok(deny(revision, sequence, RetentionNotSafe));
    }
    // Late exact original ACK and explicit recovery claim remain allowed to
    // preserve UNKNOWN even if the retention actor/barrier is unavailable.
    // No new external I/O/VERIFY/watermark is admitted without current safety.
    let verified = if matches!(
        &action,
        ArchiveAction::Acknowledge { .. }
            | ArchiveAction::ClaimRecovery { .. }
            | ArchiveAction::IssueSafetyBarrier { .. }
            | ArchiveAction::RebindRecoveryBarrier { .. }
    ) {
        None
    } else {
        match safety.require_current(
            &actor,
            &root,
            &policy,
            sha(&route_raw),
            &route.cluster_incarnation,
            &route.group_id,
            previous_id,
            clock,
            limits,
        ) {
            Ok(v) => Some(v),
            Err(_) => return Ok(deny(revision, sequence, RetentionNotSafe)),
        }
    };
    // The first admitted issuer covers only the complete current single-Raft
    // terminal receipt roster, which has no external hold/drain/UNKNOWN owner.
    // This background command never scans other scopes or truncates a roster.
    if let Some(backup) = match &action {
        ArchiveAction::IssueSafetyBarrier { backup }
        | ArchiveAction::RebindRecoveryBarrier { backup, .. } => Some(backup),
        _ => None,
    } {
        if !meta_protocol::receipt::archive::safety::terminal_archive_scope(scope)
            || budget.used_count > MAX_TERMINAL_HOT_RECEIPTS
            || budget.used_bytes > MAX_TERMINAL_HOT_BYTES
        {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        }
        let floor_key =
            meta_protocol::group::floor::group_recovery_floor_key(generation).map_err(ioerr)?;
        let Some(floor_raw) = view.read(Family::State, &floor_key).map_err(ioerr)? else {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        };
        let floor =
            meta_protocol::group::floor::GroupRecoveryFloor::decode(&floor_raw).map_err(ioerr)?;
        floor.require_applied(previous_id).map_err(ioerr)?;
        let Ok(captured) = floor.captured_archive.scope(scope) else {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        };
        // Only consensus-committed exact same immutable all-voter qualified
        // floor, never the local Raft snapshot selector (which can differ per
        // replica). The shared recovery horizon gate already fences this raw cell.
        if floor.backup != *backup
            || captured.route != route
            || captured.root != root
            || captured.transfer != transfer
            || captured.policy_raw_sha256 != sha(&policy_raw)
            || captured.root_raw_sha256 != sha(&root_raw)
            || captured.transfer_raw_sha256 != sha(&transfer_raw)
        {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        }
        let until = backup.required_horizon();
        let backup_id = backup.applied();
        // Explicit active recovery, never ordinary issuer with active exception.
        // Exact previous committed barrier and fenced current holder. Unknown
        // STARTED slots cannot be rebound or replayed until original ACK appears.
        let mut rebound = None;
        let mut renewed_active_root: Option<ArchiveRoot> = None;
        let mut recovered_hot = None;
        let mut recovery_binding = None;
        match &action {
            ArchiveAction::IssueSafetyBarrier { .. } => {
                if !transfer.active.is_idle() {
                    return Ok(deny(revision, sequence, UnknownHeld));
                }
            }
            ArchiveAction::RebindRecoveryBarrier {
                sequence: s,
                prior_barrier_sha256,
                receipt,
                index,
                ..
            } => {
                let Some(old) = safety.verified.as_ref() else {
                    return Ok(deny(revision, sequence, RetentionNotSafe));
                };
                let Some(active) = transfer.active.receipt() else {
                    return Ok(deny(revision, sequence, UnknownHeld));
                };
                if *s != active.sequence
                    || *prior_barrier_sha256 != sha(&safety_raw)
                    || old.current_covered_root != commitment
                    || old.route_sha256 != sha(&route_raw)
                    || !old.issued_at.at_or_before(previous_id)
                    || !old.backup.applied().at_or_before(previous_id)
                    || backup_id.index < transfer_rev
                    || until < old.required_archive_through
                {
                    return Ok(deny(revision, sequence, RetentionNotSafe));
                }
                let key =
                    state::receipt_key(generation, scope, &active.operation_id).map_err(ioerr)?;
                let Some(raw) = view.read(Family::Auxiliary, &key).map_err(ioerr)? else {
                    return Ok(deny(revision, sequence, HotReceiptUnknown));
                };
                let original = decode_operation_receipt(
                    &raw,
                    limits.max_receipt_payload,
                    limits.max_roster_anchors,
                )
                .map_err(ioerr)?;
                if meta_protocol::receipt::archive::safety::classify_terminal_receipt(scope,&original).map_err(ioerr)?!=meta_protocol::receipt::archive::safety::TerminalReceiptClass::EligibleTerminal||original.operation_id().map_err(ioerr)?!=active.operation_id||!meta_protocol::receipt::archive::safety::within_terminal_watermark(&original,policy.safe_through_revision,policy.safe_before).map_err(ioerr)?{return Ok(deny(revision,sequence,RetentionNotSafe))}
                let a = anchor
                    .as_ref()
                    .ok_or_else(|| err("archive recovery missing current anchor"))?;
                let selected_transfer = if active.actor == actor {
                    transfer.clone()
                } else {
                    if require_current_archive_maintenance(
                        view,
                        generation,
                        &route,
                        &active.actor,
                        a,
                        previous_id,
                        clock,
                        snapshot_limits.protocol_snapshot_limits(),
                        &mut admin_preimages,
                    )?
                    .is_none()
                    {
                        return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
                    }
                    match transfer.handoff_recovery_role(
                        &active.actor,
                        &actor,
                        a,
                        clock,
                        limits.max_object_bytes,
                    ) {
                        Ok(v) => v,
                        Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                    }
                };
                let next = match selected_transfer.rebind_recovery(
                    &actor,
                    &old.actor,
                    a,
                    clock,
                    stored_clock,
                    *s,
                    &root,
                    &raw,
                    until,
                    receipt.as_ref(),
                    index.as_ref(),
                    limits,
                ) {
                    Ok(v) => v,
                    Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                };
                let next = if root.min_retained_through.is_some_and(|old| old < until) {
                    if captured.mode!=meta_protocol::receipt::archive::roster::CapturedArchiveMode::KnownReceiptCustody||floor.advanced_from.is_none()||floor.retained_through<until{return Ok(deny(revision,sequence,RetentionNotSafe))}
                    let (next, renewed) =
                        match next.rebind_retention_root(*s, &root, floor.retained_through, limits)
                        {
                            Ok(v) => v,
                            Err(_) => return Ok(deny(revision, sequence, UnknownHeld)),
                        };
                    renewed_active_root = Some(renewed);
                    next
                } else {
                    next
                };
                let raw_next = next
                    .encode(revision, limits.max_object_bytes)
                    .map_err(ioerr)?;
                recovery_binding = Some(ArchiveRecoveryBarrierIdentity {
                    sequence: *s,
                    prior_actor: old.actor.clone(),
                    prior_barrier_sha256: *prior_barrier_sha256,
                    prior_transfer_revision: transfer_rev,
                    prior_transfer_sha256: sha(&transfer_raw),
                    rebound_transfer_sha256: sha(&raw_next),
                });
                recovered_hot = Some((key, raw));
                rebound = Some(raw_next);
            }
            _ => return Err(err("nonissuer entered explicit archive safety planner")),
        }
        if !backup_id.at_or_before(previous_id)
            || backup_id.index == 0
            || backup_id.index < policy.safe_through_revision
            || floor.retained_through < until
            || until < policy.required_archive_horizon(clock).map_err(ioerr)?
            || backup
                .require(
                    &route.cluster_incarnation,
                    &route.group_id,
                    backup_id.index,
                    until,
                    clock,
                )
                .is_err()
            || renewed_active_root
                .as_ref()
                .unwrap_or(&root)
                .min_retained_through
                .is_some_and(|m| m < until)
        {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        }
        let mut accumulator = meta_protocol::receipt::archive::safety::TerminalHotRoster::new(
            scope,
            previous_id,
            budget,
        )
        .map_err(ioerr)?;
        let (start, end) = state::receipt_range(generation, scope).map_err(ioerr)?;
        let mut cursor = view
            .state_cursor(
                StateFamily::Auxiliary,
                ScanStart::Inclusive(&start),
                Some(&end),
            )
            .map_err(ioerr)?;
        loop {
            if let Some(check) = check {
                check()?;
            }
            let page = cursor
                .next_page(snapshot_limits.page_records(), snapshot_limits.page_bytes())
                .map_err(ioerr)?;
            if page.records.is_empty() && page.has_more {
                return Err(err("mixed terminal roster cursor made no progress"));
            }
            for row in page.records {
                if let Some(check) = check {
                    check()?;
                }
                let relative = row
                    .key
                    .get(9..)
                    .ok_or_else(|| err("mixed terminal roster malformed receipt key"))?;
                accumulator.observe(relative, &row.value).map_err(ioerr)?;
            }
            if !page.has_more {
                break;
            }
        }
        let roster = accumulator.finish().map_err(ioerr)?;
        if roster.terminal_count == 0 {
            return Ok(deny(revision, sequence, RetentionNotSafe));
        }
        let count = roster.count;
        let bytes = roster.bytes;
        let terminal_count = roster.terminal_count;
        let terminal_bytes = roster.terminal_bytes;
        let roster = roster.digest;
        let mut drain = Sha256::new();
        drain.update(b"PANGROVA-TERMINAL-DRAIN-V1\0");
        drain.update(rebound.as_ref().unwrap_or(&transfer_raw));
        let drain: [u8; 32] = drain.finalize().into();
        let mut unknown = Sha256::new();
        unknown.update(b"PANGROVA-TERMINAL-UNKNOWN-V1\0");
        unknown.update(roster);
        unknown.update(drain);
        let unknown = unknown.finalize().into();
        let epoch = safety
            .epoch
            .checked_add(1)
            .ok_or_else(|| err("archive safety epoch exhausted"))?;
        let maximum = advance_terminal_watermark(&policy, previous, clock).map_err(ioerr)?;
        let next = ArchiveSafetyBarrier {
            scope_id: scope.clone(),
            epoch,
            coverage: {
                let mut c = safety.coverage.clone();
                if rebound.is_some() {
                    c.progress = None;
                    c.completed = None;
                }
                c
            },
            verified: Some(VerifiedRetentionBarrier {
                actor: actor.clone(),
                issued_at: applied,
                route_sha256: sha(&route_raw),
                hot_roster_count: count,
                hot_roster_bytes: bytes,
                terminal_roster_count: terminal_count,
                terminal_roster_bytes: terminal_bytes,
                original_verified_root: commitment,
                current_covered_root: renewed_active_root
                    .as_ref()
                    .unwrap_or(&root)
                    .commitment(limits)
                    .map_err(ioerr)?,
                safe_through_revision: backup_id.index,
                safe_before: maximum.safe_before,
                required_archive_through: until,
                backup: backup.clone(),
                hold_epoch: epoch,
                hold_root_sha256: roster,
                drain_frontier_sha256: drain,
                unknown_frontier_sha256: unknown,
                recovery: recovery_binding,
            }),
        };
        let raw = next
            .encode(revision, limits.max_object_bytes)
            .map_err(ioerr)?;
        for (key, old) in [
            (&route_key, &route_raw),
            (&clock_key, &clock_raw),
            (&budget_key, &budget_raw),
            (&policy_key, &policy_raw),
            (&root_key, &root_raw),
            (&transfer_key, &transfer_raw),
            (&safety_key, &safety_raw),
        ] {
            batch
                .compare(Family::State, key, Some(old))
                .map_err(ioerr)?;
        }
        batch
            .compare(Family::State, &anchor_key, anchor_raw.as_deref())
            .map_err(ioerr)?;
        admin_preimages.stage(batch)?;
        if let Some((key, raw)) = &recovered_hot {
            batch
                .compare(Family::Auxiliary, key, Some(raw))
                .map_err(ioerr)?;
        }
        if let Some(new_transfer) = &rebound {
            batch
                .put(Family::State, &transfer_key, new_transfer)
                .map_err(ioerr)?;
        }
        if let Some(new_root) = renewed_active_root {
            batch
                .put(
                    Family::State,
                    &root_key,
                    &new_root.encode(revision, limits).map_err(ioerr)?,
                )
                .map_err(ioerr)?;
        }
        batch.put(Family::State, &safety_key, &raw).map_err(ioerr)?;
        batch
            .put(
                Family::State,
                &clock_key,
                &state::encode_clock(clock, revision).map_err(ioerr)?,
            )
            .map_err(ioerr)?;
        return Ok(response(
            revision,
            sequence,
            ArchiveControlOutcome::Updated {
                state_sha256: sha(&raw),
            },
        ));
    }
    // The existing ordinary gate already compares the exact selected floor.
    // A newly admitted original SDK operation must also fit its full exclusive
    // deadline within that actual authority, not merely be live at this sample.
    let floor_covers = |deadline: meta_protocol::command::InstantValue| -> io::Result<bool> {
        let key =
            meta_protocol::group::floor::group_recovery_floor_key(generation).map_err(ioerr)?;
        let raw = need(view, Family::State, &key)?;
        let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&raw).map_err(ioerr)?;
        floor.require_applied(previous_id).map_err(ioerr)?;
        Ok(floor.invalidated_at.is_none() && deadline <= floor.effective_deadline())
    };
    let mut hot: Option<(Vec<u8>, Vec<u8>)> = None;
    let mut next_policy = None;
    let exact_active = |s: u64| transfer.active.receipt().is_some_and(|a| a.sequence == s);
    let next = match action {
        ArchiveAction::AdvanceWatermark => {
            next_policy = Some(
                match advance_verified_watermark(
                    &policy,
                    &safety,
                    &actor,
                    &root,
                    &budget,
                    sha(&route_raw),
                    &route.cluster_incarnation,
                    &route.group_id,
                    previous_id,
                    clock,
                ) {
                    Ok(v) => v,
                    Err(_) => return Ok(deny(revision, sequence, RetentionNotSafe)),
                },
            );
            Ok(transfer.clone())
        }
        ArchiveAction::Begin {
            operation_id,
            target,
        } => {
            if !transfer.active.is_idle() {
                return Ok(deny(revision, sequence, UnknownHeld));
            }
            let key = state::receipt_key(generation, scope, &operation_id).map_err(ioerr)?;
            let Some(raw) = view.read(Family::Auxiliary, &key).map_err(ioerr)? else {
                return Ok(deny(revision, sequence, HotReceiptUnknown));
            };
            let r = decode_operation_receipt(
                &raw,
                limits.max_receipt_payload,
                limits.max_roster_anchors,
            )
            .map_err(ioerr)?;
            if meta_protocol::receipt::archive::safety::classify_terminal_receipt(scope, &r)
                .map_err(ioerr)?
                != meta_protocol::receipt::archive::safety::TerminalReceiptClass::EligibleTerminal
            {
                return Ok(deny(revision, sequence, RetentionNotSafe));
            }
            let rr = r.applied_revision().map_err(ioerr)?;
            prior(rr, previous)?;
            if r.operation_id().map_err(ioerr)? != operation_id {
                return Err(err("archive begin hot receipt key mismatch"));
            }
            if !meta_protocol::receipt::archive::safety::within_terminal_watermark(
                &r,
                policy.safe_through_revision,
                policy.safe_before,
            )
            .map_err(ioerr)?
            {
                return Ok(deny(revision, sequence, RetentionNotSafe));
            }
            let n = transfer.begin(
                &route,
                actor,
                anchor
                    .as_ref()
                    .ok_or_else(|| err("archive begin missing selected anchor"))?,
                clock,
                &root,
                &raw,
                target,
                applied,
                limits,
            );
            hot = Some((key, raw));
            n
        }
        ArchiveAction::ClaimRecovery { sequence: s } if exact_active(s) => transfer.claim_recovery(
            actor,
            anchor
                .as_ref()
                .ok_or_else(|| err("archive recovery missing selected anchor"))?,
            clock,
            limits.max_object_bytes,
        ),
        ArchiveAction::Start {
            sequence: s,
            kind,
            absolute_deadline,
        } if exact_active(s) => {
            let Some((role, _)) = admin.as_ref() else {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            };
            if absolute_deadline > role.expires_at || !floor_covers(absolute_deadline)? {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            }
            let horizon = verified
                .ok_or_else(|| err("archive start missing current safety barrier"))?
                .required_archive_through;
            transfer.start(
                &actor,
                anchor
                    .as_ref()
                    .ok_or_else(|| err("archive start missing selected anchor"))?,
                clock,
                kind,
                absolute_deadline,
                horizon,
                applied,
                limits.max_object_bytes,
            )
        }
        ArchiveAction::ProviderAdmit {
            sequence: s,
            kind,
            start_log,
            provider,
            claim_id,
        } if exact_active(s) => {
            let Some((role, _)) = admin.as_ref() else {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            };
            let Some(own) = transfer.active.receipt() else {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            };
            let slot = match kind {
                meta_protocol::receipt::archive::transfer::SlotKind::Receipt => Some(&own.receipt),
                meta_protocol::receipt::archive::transfer::SlotKind::Index => own.index.as_ref(),
            };
            let Some(slot) = slot else {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            };
            let horizon = verified
                .ok_or_else(|| err("archive admission missing current safety barrier"))?
                .required_archive_through;
            let Some(started_deadline) = slot.started_deadline else {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            };
            if started_deadline > role.expires_at
                || !floor_covers(started_deadline)?
                || slot.started_required_through.is_none_or(|v| v < horizon)
                || !require_current_archive_provider(
                    view,
                    generation,
                    previous_id,
                    &route,
                    &provider,
                    &mut admin_preimages,
                )?
            {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            }
            transfer.admit_provider(
                &actor,
                anchor
                    .as_ref()
                    .ok_or_else(|| err("archive admit missing current selected anchor"))?,
                clock,
                s,
                kind,
                start_log,
                provider,
                claim_id,
                applied,
                limits.max_object_bytes,
            )
        }
        ArchiveAction::Acknowledge {
            sequence: s,
            kind,
            claim,
            original,
        } if exact_active(s) => {
            let active = transfer
                .active
                .receipt()
                .ok_or_else(|| err("archive ACK missing selected transfer"))?;
            let slot = match kind {
                meta_protocol::receipt::archive::transfer::SlotKind::Receipt => {
                    Some(&active.receipt)
                }
                meta_protocol::receipt::archive::transfer::SlotKind::Index => active.index.as_ref(),
            };
            let Some(slot) = slot else {
                return Ok(deny(revision, sequence, ActorOrTransferUnavailable));
            };
            require_original_provider_slot_custody(
                view,
                generation,
                previous_id,
                &route,
                slot,
                &mut admin_preimages,
            )?;
            transfer.acknowledge(
                &actor,
                kind,
                &claim,
                original,
                applied,
                limits.max_object_bytes,
            )
        }
        ArchiveAction::Confirm {
            sequence: s,
            kind,
            original,
            observed_sha256,
            retention,
        } if exact_active(s) => transfer.confirm(
            &actor,
            anchor
                .as_ref()
                .ok_or_else(|| err("archive confirm missing selected anchor"))?,
            clock,
            kind,
            &original,
            observed_sha256,
            retention,
            verified
                .ok_or_else(|| err("archive confirm missing current safety barrier"))?
                .required_archive_through,
            applied,
            limits.max_object_bytes,
        ),
        ArchiveAction::ReserveIndex {
            sequence: s,
            leaf,
            path,
            target,
        } if exact_active(s) => transfer.reserve_index(
            &actor,
            anchor
                .as_ref()
                .ok_or_else(|| err("archive index missing selected anchor"))?,
            clock,
            &root,
            &path,
            &leaf,
            target,
            applied,
            limits,
        ),
        _ => return Ok(deny(revision, sequence, ActorOrTransferUnavailable)),
    };
    let next = match next {
        Ok(v) => v,
        Err(_) => return Ok(deny(revision, sequence, ActorOrTransferUnavailable)),
    };
    let next_bytes = next
        .encode(revision, limits.max_object_bytes)
        .map_err(ioerr)?;
    let policy_bytes = next_policy
        .map(|p| p.encode(revision))
        .transpose()
        .map_err(ioerr)?;
    for (key, raw) in [
        (&route_key, &route_raw),
        (&clock_key, &clock_raw),
        (&budget_key, &budget_raw),
        (&policy_key, &policy_raw),
        (&root_key, &root_raw),
        (&transfer_key, &transfer_raw),
        (&safety_key, &safety_raw),
    ] {
        batch
            .compare(Family::State, key, Some(raw))
            .map_err(ioerr)?;
    }
    if let Some(raw) = &anchor_raw {
        batch
            .compare(Family::State, &anchor_key, Some(raw))
            .map_err(ioerr)?
    }
    if let Some((key, raw)) = &hot {
        batch
            .compare(Family::Auxiliary, key, Some(raw))
            .map_err(ioerr)?;
    }
    admin_preimages.stage(batch)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(clock, revision).map_err(ioerr)?,
        )
        .map_err(ioerr)?;
    if let Some(raw) = policy_bytes {
        if let Some(proof) = &safety.coverage.completed {
            if let Ok(proof) = proof.carry_watermark(sha(&policy_raw), sha(&raw)) {
                let mut next = safety.clone();
                next.coverage.completed = Some(proof);
                batch
                    .put(
                        Family::State,
                        &safety_key,
                        &next
                            .encode(revision, limits.max_object_bytes)
                            .map_err(ioerr)?,
                    )
                    .map_err(ioerr)?;
            }
        }
        batch.put(Family::State, &policy_key, &raw).map_err(ioerr)?;
        Ok(response(
            revision,
            next.highwater,
            ArchiveControlOutcome::Updated {
                state_sha256: sha(&raw),
            },
        ))
    } else {
        batch
            .put(Family::State, &transfer_key, &next_bytes)
            .map_err(ioerr)?;
        Ok(response(
            revision,
            next.highwater,
            ArchiveControlOutcome::Updated {
                state_sha256: sha(&next_bytes),
            },
        ))
    }
}
