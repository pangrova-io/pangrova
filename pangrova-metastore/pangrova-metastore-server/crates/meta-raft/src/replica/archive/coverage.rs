//! Current original scoped retention-extension selection. Distinct write
//! preview and read-only reconciliation; no broad provider authority.
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    receipt::archive::{
        index::coverage::extension::{CoverageExtensionKind, ExtensionAdmission},
        safety::FixedRetentionEvidence,
        transfer::ArchiveAuthority,
        transfer::ProviderIdentity,
    },
    storage::{CodecError, PersistedLogId},
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageExtensionStartClaim {
    pub route: MetaScopeRoute,
    pub progress: [u8; 32],
    pub kind: CoverageExtensionKind,
    pub original: ImmutableObjectRef,
    pub owner: ArchiveAuthority,
    pub started: PersistedLogId,
    pub absolute_deadline: InstantValue,
    pub before: FixedRetentionEvidence,
    pub required: InstantValue,
}
impl CoverageExtensionStartClaim {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        self.original.validate(8 * 1024 * 1024)?;
        self.absolute_deadline.validate()?;
        self.required.validate()?;
        self.before.require(
            &self.original,
            self.before.required_through,
            self.before.observed_at,
            8 * 1024 * 1024,
        )?;
        if self.progress == [0; 32]
            || self.started.index == 0
            || self.owner.actor.fencing_token <= 0
            || self.owner.actor.execution_id
                != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
            || self.absolute_deadline.nano % 1000 != 0
            || self.required.nano % 1000 != 0
            || self.before.observed_at >= self.absolute_deadline
            || self.absolute_deadline > self.before.retained_through
            || self.absolute_deadline > self.required
            || self.before.retained_through >= self.required
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageExtensionReconcileClaim {
    pub original_start: CoverageExtensionStartClaim,
    pub original_admission: ExtensionAdmission,
    pub progress: [u8; 32],
    pub owner: ArchiveAuthority,
    pub absolute_deadline: InstantValue,
}
impl CoverageExtensionReconcileClaim {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.original_start.validate()?;
        self.absolute_deadline.validate()?;
        let a = &self.original_admission;
        let s = &self.original_start;
        if self.progress == [0; 32]
            || self.absolute_deadline.nano % 1000 != 0
            || a.started != s.started
            || a.deadline != s.absolute_deadline
            || a.prior_progress_sha256 != s.progress
            || a.claim == [0; 32]
            || !a.started.at_or_before(a.admitted)
            || a.admitted.index <= a.started.index
            || self.owner.actor.execution_id
                != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
            || self.owner.actor.fencing_token <= 0
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CoverageExtensionAuthorityClaim {
    Preview(CoverageExtensionStartClaim),
    Reconcile(CoverageExtensionReconcileClaim),
}
impl CoverageExtensionAuthorityClaim {
    pub fn absolute_deadline(&self) -> InstantValue {
        match self {
            Self::Preview(s) => s.absolute_deadline,
            Self::Reconcile(r) => r.absolute_deadline,
        }
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        match self {
            Self::Preview(s) => s.validate(),
            Self::Reconcile(r) => r.validate(),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageExtensionAuthorityObservation {
    pub applied: PersistedLogId,
    pub expires_at: InstantValue,
    pub provider: ProviderIdentity,
    pub preview_claim_id: Option<[u8; 32]>,
    pub provider_logical_id: String,
    pub provider_process_incarnation: String,
}
#[derive(Clone, Debug)]
pub struct CoverageExtensionAdmitted {
    pub publication: crate::replica::ReadPublication,
    pub admission: ExtensionAdmission,
    pub admitted_progress: [u8; 32],
    pub expires_at: InstantValue,
    pub provider_logical_id: String,
    pub provider_process_incarnation: String,
}

use crate::replica::{
    read::deadline::{ReadDeadline, RecoveryMaintenanceWindow},
    read::with_verified_view,
    root::control::load_root_actor,
    ReadFailure, TrustedReadClock,
};
use meta_protocol::{
    receipt::archive::control::{ArchiveAction, ArchiveControlCommand},
    root::directory::{self, RootActorRole, ScopeRoute, ROOT_DIRECTORY_SCOPE},
    snapshot::SnapshotLimits,
    state,
};
use meta_state_machine::archive::{CoverageExtensionPurpose, SelectedCoverageExtension};
use meta_storage::Family;
use std::{io, sync::Arc};
fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(crate) struct AuthorizedCoverageExtension {
    pub publication: crate::replica::ReadPublication,
    pub observation: CoverageExtensionAuthorityObservation,
    pub selected: SelectedCoverageExtension,
    pub admission: Option<ArchiveControlCommand>,
}
enum CoverageSelection {
    Current(CoverageExtensionAuthorityClaim),
    // Private continuation of an actual first known committed Updated only.
    // No service request can select this branch.
    AfterAdmission {
        original: CoverageExtensionStartClaim,
        admitted: PersistedLogId,
        expected_safety: [u8; 32],
        claim: [u8; 32],
    },
}
impl CoverageSelection {
    fn start(&self) -> &CoverageExtensionStartClaim {
        match self {
            Self::Current(CoverageExtensionAuthorityClaim::Preview(s))
            | Self::AfterAdmission { original: s, .. } => s,
            Self::Current(CoverageExtensionAuthorityClaim::Reconcile(r)) => &r.original_start,
        }
    }
    fn owner(&self) -> &ArchiveAuthority {
        match self {
            Self::Current(CoverageExtensionAuthorityClaim::Reconcile(r)) => &r.owner,
            _ => &self.start().owner,
        }
    }
    fn absolute(&self) -> InstantValue {
        match self {
            Self::Current(c) => c.absolute_deadline(),
            Self::AfterAdmission { original, .. } => original.absolute_deadline,
        }
    }
}
fn matches_start(s: &CoverageExtensionStartClaim, v: &SelectedCoverageExtension) -> bool {
    s.route == v.route
        && s.kind == v.kind
        && s.original == v.original
        && s.before == v.before
        && s.required == v.required_through
        && s.owner == v.original_actor
        && s.started == v.start
        && s.absolute_deadline == v.original_deadline
}
fn matches_original_admission(s: &ExtensionAdmission, v: &SelectedCoverageExtension) -> bool {
    s.started == v.start
        && Some(s.admitted) == v.admitted
        && s.deadline == v.original_deadline
        && s.provider == v.original_provider
        && Some(s.prior_progress_sha256) == v.admitted_preimage_sha256
        && s.claim == v.claim
}
#[allow(clippy::too_many_arguments)]
async fn read(
    raft: &ActualRaft,
    selection: CoverageSelection,
    provider_certificate: [u8; 32],
    original_peer: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<AuthorizedCoverageExtension, ReadFailure> {
    let start = selection.start();
    start
        .validate()
        .map_err(|_| ReadFailure::PermissionDenied)?;
    // Only the private continuation of a known committed admission can
    // carry a shorter remaining budget. External requests must match exactly.
    let deadline_matches = crate::replica::root::backup::require_claim_deadline(
        selection.absolute(),
        deadline.absolute_deadline(),
        matches!(&selection, CoverageSelection::AfterAdmission { .. }),
    );
    if original_peer != selection.owner().credential_sha256
        || provider_certificate == [0; 32]
        || !deadline_matches
    {
        return Err(ReadFailure::PermissionDenied);
    }
    if let CoverageSelection::Current(v) = &selection {
        v.validate().map_err(|_| ReadFailure::PermissionDenied)?;
    }
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            let start = selection.start();
            let owner = selection.owner();
            let route = &start.route;
            if route.group_id != group || route.cluster_incarnation != cluster {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let g = selected.generation;
            let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(error)?;
            let Some(root_raw) = view.read(Family::State, &root_key).map_err(error)? else {
                return inner.corrupt("current coverage root route absent");
            };
            let root = ScopeRoute::decode(&root_raw)
                .map_err(error)?
                .binding()
                .map_err(error)?;
            let provider_actor = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                &root,
                provider_certificate,
                RootActorRole::BackupProvider,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            if provider_actor.enrollment.allowed_scopes.as_slice()
                != [ROOT_DIRECTORY_SCOPE.to_vec()]
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let provider = crate::replica::root::backup::provider_identity(&provider_actor);
            let key = state::route_key(g, &route.scope_id).map_err(error)?;
            let Some(raw) = view.read(Family::State, &key).map_err(error)? else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let (rev, actual, activation) = state::decode_route(&raw).map_err(error)?;
            if actual != *route || rev > applied.index {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let picked = match &selection {
                CoverageSelection::Current(CoverageExtensionAuthorityClaim::Preview(s)) => {
                    meta_state_machine::archive::select_coverage_extension(
                        view,
                        g,
                        applied,
                        route,
                        activation,
                        owner,
                        &provider,
                        s.kind,
                        s.progress,
                        now,
                        deadline.absolute_deadline(),
                        CoverageExtensionPurpose::PreviewStarted,
                        snapshot,
                    )?
                }
                CoverageSelection::Current(CoverageExtensionAuthorityClaim::Reconcile(r)) => {
                    meta_state_machine::archive::select_coverage_extension(
                        view,
                        g,
                        applied,
                        route,
                        activation,
                        owner,
                        &provider,
                        start.kind,
                        r.progress,
                        now,
                        deadline.absolute_deadline(),
                        CoverageExtensionPurpose::ReconcileAdmitted,
                        snapshot,
                    )?
                }
                CoverageSelection::AfterAdmission {
                    admitted,
                    expected_safety,
                    claim,
                    ..
                } => meta_state_machine::archive::select_coverage_extension_after_admit(
                    view,
                    g,
                    applied,
                    route,
                    activation,
                    owner,
                    &provider,
                    start.kind,
                    *expected_safety,
                    *admitted,
                    *claim,
                    now,
                    deadline.absolute_deadline(),
                    snapshot,
                )?,
            };
            let Some(picked) = picked else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if !matches_start(start, &picked)
                || picked.current_actor != *owner
                || picked.current_provider != provider
                || picked.expires_at <= now
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let (preview_claim_id, admission) = match &selection {
                CoverageSelection::Current(CoverageExtensionAuthorityClaim::Preview(s)) => {
                    if picked.progress_sha256 != s.progress
                        || picked.admitted.is_some()
                        || picked.original_provider != provider
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let action = ArchiveAction::AdmitCoverageExtension {
                        expected_progress: s.progress,
                        provider: provider.clone(),
                        kind: s.kind,
                        start: s.started,
                        claim: picked.claim,
                    };
                    let command = ArchiveControlCommand::new(
                        route.clone(),
                        picked.activation_version,
                        now,
                        picked.root_commitment,
                        picked.policy_sha256,
                        owner,
                        &action,
                        picked.archive_limits,
                    )
                    .map_err(error)?;
                    (Some(picked.claim), Some(command))
                }
                CoverageSelection::Current(CoverageExtensionAuthorityClaim::Reconcile(r)) => {
                    if !matches_original_admission(&r.original_admission, &picked)
                        || r.progress != picked.progress_sha256
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    (None, None)
                }
                CoverageSelection::AfterAdmission {
                    original,
                    admitted,
                    claim,
                    ..
                } => {
                    if picked.admitted != Some(*admitted)
                        || picked.claim != *claim
                        || picked.admitted_preimage_sha256 != Some(original.progress)
                        || picked.original_provider != provider
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    (None, None)
                }
            };
            Ok(Ok(AuthorizedCoverageExtension {
                publication: crate::replica::ReadPublication::new(deadline, now, picked.expires_at),
                observation: CoverageExtensionAuthorityObservation {
                    applied,
                    expires_at: picked.expires_at,
                    provider,
                    provider_logical_id: provider_actor.enrollment.logical_id,
                    provider_process_incarnation: provider_actor.enrollment.process_incarnation,
                    preview_claim_id,
                },
                selected: picked,
                admission,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
pub(crate) async fn read_current_coverage_extension(
    raft: &ActualRaft,
    claim: CoverageExtensionAuthorityClaim,
    provider: [u8; 32],
    original_peer: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<AuthorizedCoverageExtension, ReadFailure> {
    read(
        raft,
        CoverageSelection::Current(claim),
        provider,
        original_peer,
        snapshot,
        deadline,
        clock,
    )
    .await
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_after_known_coverage_admit(
    raft: &ActualRaft,
    original: CoverageExtensionStartClaim,
    admitted: PersistedLogId,
    expected_safety: [u8; 32],
    claim: [u8; 32],
    provider: [u8; 32],
    original_peer: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<AuthorizedCoverageExtension, ReadFailure> {
    read(
        raft,
        CoverageSelection::AfterAdmission {
            original,
            admitted,
            expected_safety,
            claim,
        },
        provider,
        original_peer,
        snapshot,
        deadline,
        clock,
    )
    .await
}

/// Separate current coverage cursor authority, not captured snapshot
/// membership. A header is only spool admission, never provider I/O.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoverageWitnessClaim {
    pub root_route: MetaScopeRoute,
    pub scope_route: MetaScopeRoute,
    pub progress: [u8; 32],
    pub owner: ArchiveAuthority,
    pub original: ImmutableObjectRef,
    pub absolute_deadline: InstantValue,
    pub offset: u64,
    pub length: u64,
    pub usage: meta_protocol::receipt::archive::index::OriginalReadUse,
    pub required_through: InstantValue,
    pub witness_length: u64,
    pub witness_sha256: [u8; 32],
}
impl CoverageWitnessClaim {
    pub fn validate(&self) -> Result<(), CodecError> {
        use meta_protocol::receipt::archive::index::OriginalReadUse;
        self.root_route.validate()?;
        self.scope_route.validate()?;
        self.original.validate(8 * 1024 * 1024)?;
        self.absolute_deadline.validate()?;
        self.required_through.validate()?;
        if self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.root_route.cluster_incarnation != self.scope_route.cluster_incarnation
            || self.root_route.group_id != self.scope_route.group_id
            || self.progress == [0; 32]
            || self.witness_sha256 == [0; 32]
            || self.witness_length < 34
            || self.owner.actor.execution_id
                != meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID
            || self.owner.actor.fencing_token <= 0
            || self.absolute_deadline.nano % 1000 != 0
            || self.required_through.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        match self.usage {
            OriginalReadUse::Range { offset, length }
                if length > 0
                    && offset == self.offset
                    && length == self.length
                    && offset
                        .checked_add(length)
                        .is_some_and(|end| end <= self.original.size_bytes as u64) =>
            {
                Ok(())
            }
            OriginalReadUse::FixedRetention if self.offset == 0 && self.length == 0 => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
}

use crate::replica::root::backup::{BackupAuthorityObservation, CapturedWitnessPreflight};
use meta_protocol::{
    index::pages::{PathReadLimits, MAX_PAGE_BYTES},
    index::DEPTH,
    receipt::archive::index::{OriginalReadWitness, WitnessProofSource},
};
use meta_state_machine::archive::SelectedCoverageRead;
struct CoverageWitnessCut {
    selected: SelectedCoverageRead,
    budget: PathReadLimits,
    observation: BackupAuthorityObservation,
}
#[allow(clippy::too_many_arguments)]
async fn witness_cut(
    raft: &ActualRaft,
    claim: CoverageWitnessClaim,
    provider_certificate: [u8; 32],
    original_peer: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CoverageWitnessCut, ReadFailure> {
    claim
        .validate()
        .map_err(|_| ReadFailure::PermissionDenied)?;
    if original_peer != claim.owner.credential_sha256
        || provider_certificate == [0; 32]
        || deadline.absolute_deadline() > claim.absolute_deadline
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            let route = &claim.scope_route;
            let g = selected.generation;
            if route.group_id != group || route.cluster_incarnation != cluster {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let provider_actor = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                &claim.root_route,
                provider_certificate,
                RootActorRole::BackupProvider,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let provider = crate::replica::root::backup::provider_identity(&provider_actor);
            let key = state::route_key(g, &route.scope_id).map_err(error)?;
            let Some(raw) = view.read(Family::State, &key).map_err(error)? else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            let (rev, actual, activation) = state::decode_route(&raw).map_err(error)?;
            if actual != *route || rev > applied.index {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let Some(current) = meta_state_machine::archive::select_coverage_current_read(
                view,
                g,
                applied,
                route,
                activation,
                &claim.owner,
                &provider,
                claim.progress,
                now,
                deadline.absolute_deadline(),
                Some(claim.required_through),
                snapshot,
            )?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if claim
                .original
                .validate(current.archive_limits.max_object_bytes)
                .is_err()
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let per_page = current
                .archive_limits
                .max_object_bytes
                .min(MAX_PAGE_BYTES as u64);
            let budget = PathReadLimits {
                max_page_reads: DEPTH + 1,
                max_total_bytes: (DEPTH as u64 + 1)
                    .checked_mul(per_page)
                    .ok_or_else(|| error("coverage witness signed byte bound overflow"))?,
            };
            if claim.witness_length
                > OriginalReadWitness::maximum_stream_bytes(budget).map_err(error)?
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let observation = BackupAuthorityObservation {
                publication: crate::replica::ReadPublication::new(
                    deadline,
                    now,
                    current.expires_at,
                ),
                applied,
                expires_at: current.expires_at,
                provider,
                provider_logical_id: provider_actor.enrollment.logical_id,
                provider_process_incarnation: provider_actor.enrollment.process_incarnation,
                preview_claim_id: None,
            };
            Ok(Ok(CoverageWitnessCut {
                selected: current,
                budget,
                observation,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}
fn same_witness_cut(a: &CoverageWitnessCut, b: &CoverageWitnessCut) -> bool {
    let (x, y) = (&a.selected, &b.selected);
    x.route == y.route
        && x.activation_version == y.activation_version
        && x.root_commitment == y.root_commitment
        && x.policy_sha256 == y.policy_sha256
        && x.archive_limits == y.archive_limits
        && x.root == y.root
        && x.transfer == y.transfer
        && x.progress_sha256 == y.progress_sha256
        && x.current_provider == y.current_provider
        && x.current_actor == y.current_actor
        && x.selected_applied.at_or_before(y.selected_applied)
        && a.observation.provider_logical_id == b.observation.provider_logical_id
        && a.observation.provider_process_incarnation == b.observation.provider_process_incarnation
}
pub(crate) async fn current_coverage_witness_preflight(
    raft: &ActualRaft,
    claim: CoverageWitnessClaim,
    provider: [u8; 32],
    original_peer: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CapturedWitnessPreflight, ReadFailure> {
    let cut = witness_cut(
        raft,
        claim,
        provider,
        original_peer,
        snapshot,
        deadline,
        clock,
    )
    .await?;
    Ok(CapturedWitnessPreflight {
        maximum_bytes: OriginalReadWitness::maximum_stream_bytes(cut.budget)
            .map_err(|_| ReadFailure::Unavailable)?,
        expires_at: cut.observation.expires_at,
        selected_provider: cut.observation.provider,
    })
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn current_coverage_witness(
    raft: &ActualRaft,
    claim: CoverageWitnessClaim,
    source: Arc<dyn WitnessProofSource>,
    provider: [u8; 32],
    original_peer: [u8; 32],
    snapshot: SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<BackupAuthorityObservation, ReadFailure> {
    if source.len() != claim.witness_length || source.sha256() != claim.witness_sha256 {
        return Err(ReadFailure::PermissionDenied);
    }
    let before = witness_cut(
        raft,
        claim.clone(),
        provider,
        original_peer,
        snapshot,
        deadline,
        clock.clone(),
    )
    .await?;
    let deadline = before
        .observation
        .publication
        .continuation(clock.as_ref())?;
    let selected = before.selected.clone();
    let budget = before.budget;
    let target = claim.original.clone();
    let usage = claim.usage;
    // Exact pending cursor path, not just any reachable page. Verification
    // owns the bounded spool and service permit outside the Raft/DB gate.
    tokio::time::timeout_at(
        deadline.monotonic_end(),
        tokio::task::spawn_blocking(move || {
            selected.progress.require_next_original_read_source(
                &selected.root,
                &selected.transfer,
                selected.selected_applied,
                source.as_ref(),
                &target,
                usage,
                selected.archive_limits,
                budget,
            )
        }),
    )
    .await
    .map_err(|_| ReadFailure::DeadlineExceeded)?
    .map_err(|_| ReadFailure::Unavailable)?
    .map_err(|_| ReadFailure::PermissionDenied)?;
    let after = witness_cut(
        raft,
        claim,
        provider,
        original_peer,
        snapshot,
        deadline,
        clock,
    )
    .await?;
    if !same_witness_cut(&before, &after) {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(after.observation)
}

/// A bounded work description from the original root selected authority,
/// never a provider grant. Actual submissions and each provider I/O
/// independently revalidate current state, progress and original owner.
#[derive(Clone, Debug)]
pub struct CoverageMaintenanceWork {
    pub root_route: MetaScopeRoute,
    pub route: MetaScopeRoute,
    pub activation: u64,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires: InstantValue,
    pub root: meta_protocol::receipt::archive::ArchiveRoot,
    pub transfer: meta_protocol::receipt::archive::transfer::ArchiveTransferState,
    pub limits: meta_protocol::receipt::archive::ArchiveLimits,
    pub root_sha256: [u8; 32],
    pub policy_sha256: [u8; 32],
    pub safety_sha256: [u8; 32],
    pub owner: ArchiveAuthority,
    pub provider: ProviderIdentity,
    pub progress: Option<meta_protocol::receipt::archive::index::coverage::CoverageProgress>,
    pub required: InstantValue,
}
impl CoverageMaintenanceWork {
    pub(crate) fn command(
        &self,
        action: ArchiveAction,
        observed: InstantValue,
    ) -> Result<ArchiveControlCommand, CodecError> {
        if !matches!(
            &action,
            ArchiveAction::BeginCoverage { .. }
                | ArchiveAction::StepCoverage { .. }
                | ArchiveAction::CompleteCoverage { .. }
                | ArchiveAction::CancelCoverage { .. }
                | ArchiveAction::PrepareCoverageExtension { .. }
                | ArchiveAction::StartCoverageExtension { .. }
                | ArchiveAction::ObserveCoverageExtension { .. }
        ) {
            return Err(CodecError::Inconsistent);
        }
        if observed < self.observed || observed >= self.expires {
            return Err(CodecError::Inconsistent);
        }
        ArchiveControlCommand::new(
            self.route.clone(),
            self.activation,
            observed,
            self.root_sha256,
            self.policy_sha256,
            &self.owner,
            &action,
            self.limits,
        )
    }
}
pub(crate) async fn read_coverage_maintenance_work(
    raft: &ActualRaft,
    credential: [u8; 32],
    provider_certificate: [u8; 32],
    snapshot: SnapshotLimits,
    window: RecoveryMaintenanceWindow,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<Option<CoverageMaintenanceWork>, ReadFailure> {
    use meta_protocol::{
        group::floor::{group_recovery_floor_key, GroupRecoveryFloor},
        root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
        scope::recovery::slots::{RecoveryRoleSlots, RecoveryVersionUse},
        snapshot::role,
    };
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, now| {
            let g = selected.generation;
            let Some(marker_raw) = view
                .read(Family::HardState, ROOT_GENESIS_KEY)
                .map_err(error)?
            else {
                return Ok(Ok(None));
            };
            let marker = RootGenesisCommitment::decode(&marker_raw).map_err(error)?;
            if marker.retention_released.is_none() {
                return Ok(Ok(None));
            }
            let Some(raw) = view
                .read(Family::State, &group_recovery_floor_key(g).map_err(error)?)
                .map_err(error)?
            else {
                return inner.corrupt("released root missing original coverage scope roster");
            };
            let floor = GroupRecoveryFloor::decode(&raw).map_err(error)?;
            floor.require_applied(applied).map_err(error)?;
            let Some(root_raw) = view
                .read(
                    Family::State,
                    &directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(error)?,
                )
                .map_err(error)?
            else {
                return inner.corrupt("root coverage directory missing");
            };
            let root_route = ScopeRoute::decode(&root_raw)
                .map_err(error)?
                .binding()
                .map_err(error)?;
            let administrator = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                &root_route,
                credential,
                RootActorRole::Administrator,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let provider_actor = match load_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                now,
                &root_route,
                provider_certificate,
                RootActorRole::BackupProvider,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let provider = crate::replica::root::backup::provider_identity(&provider_actor);
            // Reuse the original root ordinary role selection (never pending grant).
            let key = role::role_key(g, ROOT_DIRECTORY_SCOPE).map_err(error)?;
            let Some(raw) = view.read(Family::State, &key).map_err(error)? else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let roles = RecoveryRoleSlots::decode(&raw).map_err(error)?;
            let Some(current) = roles.current.as_ref() else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let role = if roles.ordinary.is_some() {
                let Ok(role) = roles.root_ordinary() else {
                    return Ok(Err(ReadFailure::PermissionDenied));
                };
                role
            } else if current.usage == RecoveryVersionUse::Ordinary {
                current
            } else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            if administrator.enrollment.certificate_sha256 != role.record.credential_sha256 {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let owner = ArchiveAuthority {
                actor: role.record.actor.clone(),
                credential_sha256: credential,
                scoped_role_sha256: role.record_sha256().map_err(error)?,
            };
            // The new backup requires the maximum signed protection across the
            // whole selected group, not a smaller individual scope policy. Scope
            // provisioning may have introduced an exact higher bound before its
            // first snapshot; include it from this same selected pending identity.
            use meta_protocol::{
                group::floor::advance::GroupRecoveryPending,
                receipt::archive::retention::{archive_protection_horizon, ArchiveRetentionPolicy},
                root::scope::scope_recovery_pending_key,
            };
            let mut maximum = floor.max_archive_protection_millis;
            if let Some(raw) = view
                .read(
                    Family::State,
                    &scope_recovery_pending_key(g).map_err(error)?,
                )
                .map_err(error)?
            {
                if let GroupRecoveryPending::ScopeProvision(p) =
                    GroupRecoveryPending::decode(&raw).map_err(error)?
                {
                    if !p.created.at_or_before(applied)
                        || p.route.cluster_incarnation != root_route.cluster_incarnation
                        || p.route.group_id != root_route.group_id
                    {
                        return inner.corrupt("pending scope coverage protection source differs");
                    }
                    let key = directory::scope_key(g, &p.route.scope_id).map_err(error)?;
                    let Some(raw) = view.read(Family::State, &key).map_err(error)? else {
                        return inner.corrupt("pending coverage protection route missing");
                    };
                    let d = ScopeRoute::decode(&raw).map_err(error)?;
                    if d.binding().map_err(error)? != p.route
                        || d.state != directory::RouteState::Provisioning
                    {
                        return inner.corrupt("pending coverage protection route differs");
                    }
                    let key = state::archive_retention_key(g, &p.route.scope_id).map_err(error)?;
                    let Some(raw) = view.read(Family::State, &key).map_err(error)? else {
                        return inner.corrupt("pending coverage protection policy missing");
                    };
                    let (revision, policy) = ArchiveRetentionPolicy::decode(&raw).map_err(error)?;
                    if revision > applied.index || policy.scope_id != p.route.scope_id {
                        return inner.corrupt("pending coverage protection policy differs");
                    }
                    maximum = maximum.max(policy.min_archive_protection_millis);
                }
            }
            let threshold = window
                .extend(
                    archive_protection_horizon(deadline.absolute_deadline(), maximum)
                        .map_err(error)?,
                )
                .map_err(|_| error("next floor coverage horizon overflow"))?;
            let mut due = None;
            // The last exact all-voter floor has every active local scope. A newer
            // provisioning scope is not yet an ordinary archive scope; no caller
            // can inject an arbitrary route. Each prior member is independently
            // authorized against the actual current selected root.
            for scope in &floor.captured_archive.scopes {
                let route = &scope.route;
                let route_key = state::route_key(g, &route.scope_id).map_err(error)?;
                let Some(raw) = view.read(Family::State, &route_key).map_err(error)? else {
                    return inner.corrupt("prior floor scope route missing");
                };
                let (revision, actual, activation) = state::decode_route(&raw).map_err(error)?;
                if revision > applied.index || actual != *route {
                    return Ok(Err(ReadFailure::StaleRoute));
                }
                let Some(v) = meta_state_machine::archive::select_coverage_maintenance(
                    view,
                    g,
                    applied,
                    route,
                    activation,
                    &owner,
                    &provider,
                    now,
                    deadline.absolute_deadline(),
                    snapshot,
                )?
                else {
                    return Ok(Err(ReadFailure::PermissionDenied));
                };
                if v.root.count == 0 {
                    if v.progress.is_some() {
                        return inner.corrupt("empty archive has coverage progress");
                    }
                    continue;
                }
                if v.min_archive_protection_millis > maximum {
                    return inner.corrupt(
                        "current archive protection exceeds selected group signed maximum",
                    );
                }
                let required = if let Some(p) = &v.progress {
                    p.identity.required
                } else {
                    if v.root.min_retained_through.is_some_and(|h| h >= threshold) {
                        continue;
                    }
                    // Add exactly one further configured operation window so progress
                    // completing near its original deadline does not immediately renew.
                    window
                        .extend(threshold)
                        .map_err(|_| error("recurring archive coverage horizon overflow"))?
                };
                let active = v.progress.is_some();
                let work = CoverageMaintenanceWork {
                    root_route: root_route.clone(),
                    route: v.route,
                    activation: v.activation_version,
                    applied,
                    observed: now,
                    expires: v.expires_at,
                    root: v.root,
                    transfer: v.transfer,
                    limits: v.archive_limits,
                    root_sha256: v.root_commitment,
                    policy_sha256: v.policy_sha256,
                    safety_sha256: v.safety_sha256,
                    owner: v.current_actor,
                    provider: v.current_provider,
                    progress: v.progress,
                    required,
                };
                if active {
                    return Ok(Ok(Some(work)));
                }
                if due.is_none() {
                    due = Some(work)
                }
            }
            Ok(Ok(due))
        },
    )
    .await?;
    Ok(cut.value)
}
