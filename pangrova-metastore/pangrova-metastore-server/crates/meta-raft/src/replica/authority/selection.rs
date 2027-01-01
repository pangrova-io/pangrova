//! Request-time authority for an internal Coordinator's exact execution read.
//! No bearer authorization, watch/cache fallback or arbitrary storage lookup.
use crate::codec::stored_from_library;
use crate::replica::{
    apply::{Inner, Selected},
    execution::anchor::{read_current_anchor_checked, AnchorOutcome, AnchorRequest},
    read::deadline::{DeadlineFailure, ReadDeadline},
    read::{deadline_check, exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorFence, CoordinatorMembershipCell,
        CoordinatorPurpose, COORDINATOR_REGISTRY_SCOPE,
    },
    root::directory::{
        self, GroupDescriptor, RootActorEnrollment, RootActorRole, ScopeRoute, ROOT_DIRECTORY_SCOPE,
    },
    state,
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::replica) struct DirectoryCut {
    pub(in crate::replica) enrollment_revision: u64,
    pub(in crate::replica) enrollment: RootActorEnrollment,
    pub(in crate::replica) permanent_process_sha256: [u8; 32],
    pub(in crate::replica) root: MetaScopeRoute,
    pub(in crate::replica) target: MetaScopeRoute,
    pub(in crate::replica) registry: MetaScopeRoute,
    pub(in crate::replica) root_group: GroupDescriptor,
    pub(in crate::replica) registry_group: GroupDescriptor,
    pub(in crate::replica) target_group: GroupDescriptor,
    pub(in crate::replica) ordinary_floor: Option<(PersistedLogId, InstantValue)>,
}
/// Private and only constructed through actual root + registry ReadIndex.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::replica) struct VerifiedActorContext {
    pub(in crate::replica) task_window: bool,
    pub(in crate::replica) certificate: [u8; 32],
    pub(in crate::replica) fence: CoordinatorFence,
    pub(in crate::replica) member_revision: u64,
    pub(in crate::replica) credential_revision: u64,
    pub(in crate::replica) member_expires_at: InstantValue,
    pub(in crate::replica) cut: DirectoryCut,
    pub(in crate::replica) root_applied: PersistedLogId,
    pub(in crate::replica) registry_applied: PersistedLogId,
    pub(in crate::replica) observed: InstantValue,
}

/// Exact active Worker self-authorization for one own current-member point.
/// This is never a CoordinatorFence or a grant to read another Worker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerSelfCut {
    pub(crate) enrollment_revision: u64,
    pub(crate) enrollment: RootActorEnrollment,
    pub(crate) permanent_process_sha256: [u8; 32],
    pub(crate) root: MetaScopeRoute,
    pub(crate) target: MetaScopeRoute,
    pub(crate) root_group: GroupDescriptor,
    pub(crate) target_group: GroupDescriptor,
    pub(crate) ordinary_floor: (PersistedLogId, InstantValue),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedWorkerSelfContext {
    pub(crate) certificate: [u8; 32],
    pub(crate) cut: WorkerSelfCut,
    pub(crate) root_applied: PersistedLogId,
    pub(crate) worker_applied: PersistedLogId,
    pub(crate) observed: InstantValue,
}
impl VerifiedWorkerSelfContext {
    pub(crate) fn authority_expires_at(&self) -> InstantValue {
        self.cut.ordinary_floor.1
    }
    pub(in crate::replica) fn unchanged_at(&self, after: &Self, observed: InstantValue) -> bool {
        self.certificate == after.certificate
            && self.cut == after.cut
            && self.root_applied.at_or_before(after.root_applied)
            && self.worker_applied.at_or_before(after.worker_applied)
            && self.observed <= observed
            && observed <= after.observed
    }
}
mod actor;
mod enrollment;
use actor::{authorize_task_window_with_floor, authorize_with_floor};
pub(in crate::replica) use actor::{
    authorize_worker_point, authorize_worker_self, authorize_worker_self_root, PointActor,
};

pub(in crate::replica) fn short_deadline_until(
    deadline: ReadDeadline,
    expiry: InstantValue,
    clock: &dyn TrustedReadClock,
) -> Result<ReadDeadline, ReadFailure> {
    let now = crate::replica::read::checked_clock(clock)?;
    deadline.shorten_to(now, expiry).map_err(|e| match e {
        DeadlineFailure::Exceeded => ReadFailure::PermissionDenied,
        DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
    })
}
pub(in crate::replica) fn exact_membership(
    selected: &Selected,
    expected: &GroupDescriptor,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
) -> Result<(), ReadFailure> {
    if expected.cluster_incarnation != cluster || expected.group_id != group {
        return Err(ReadFailure::StaleRoute);
    }
    let membership = stored_from_library(&selected.applied.1);
    let nodes: Vec<_> = expected
        .replica_nodes
        .iter()
        .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
        .collect();
    if membership.log_id != Some(expected.membership_log_id)
        || !expected.membership_log_id.at_or_before(applied)
        || membership.membership.configs != expected.voter_configs
        || membership.membership.nodes != nodes
    {
        return Err(ReadFailure::Unavailable);
    }
    Ok(())
}
pub(in crate::replica) fn decode_scope(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    scope: &[u8],
    cluster: &[u8],
    applied: PersistedLogId,
) -> io::Result<Option<ScopeRoute>> {
    let Some(raw) = view
        .read(
            Family::State,
            &directory::scope_key(selected.generation, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(None);
    };
    let route = ScopeRoute::decode(&raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if route.cluster_incarnation != cluster
        || route.stable_scope_id != scope
        || route.directory_revision > applied.index
    {
        return inner.corrupt("directory scope identity/revision invalid");
    }
    Ok(Some(route))
}
pub(in crate::replica) fn decode_group(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    group: &[u8],
    cluster: &[u8],
    applied: PersistedLogId,
) -> io::Result<Option<GroupDescriptor>> {
    Ok(
        group_record(inner, view, selected, group, cluster, applied)?
            .map(|(descriptor, _)| descriptor),
    )
}
/// Keep the exact committed envelope when the signed operation binds its
/// revision as well as its decoded descriptor and membership.
pub(in crate::replica) fn group_record(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    group: &[u8],
    cluster: &[u8],
    applied: PersistedLogId,
) -> io::Result<Option<(GroupDescriptor, Vec<u8>)>> {
    let Some(raw) = view
        .read(
            Family::State,
            &directory::group_key(selected.generation, group).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(None);
    };
    let (rev, descriptor) = GroupDescriptor::decode(&raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if descriptor.group_id != group
        || descriptor.cluster_incarnation != cluster
        || rev > applied.index
    {
        return inner.corrupt("directory group identity/revision invalid");
    }
    Ok(Some((descriptor, raw)))
}

/// Only immutable validation of the bytes is shared. Each caller reads
/// both rows from its own pinned view and checks its own applied position.
fn verify_root_history(
    inner: &Inner,
    raw: Vec<u8>,
    applied: PersistedLogId,
) -> io::Result<meta_protocol::root::genesis::RootGenesisCommitment> {
    inner
        .root_history
        .lock()
        .map_err(|_| err("root history verifier poisoned"))?
        .verify(raw, applied)
        .map_err(err)
}

pub(in crate::replica) fn require_ready_root(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
) -> io::Result<Result<meta_protocol::root::genesis::RootGenesisCommitment, ReadFailure>> {
    let Some(raw) = view
        .read(
            Family::HardState,
            meta_protocol::root::genesis::ROOT_GENESIS_KEY,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::Unavailable));
    };
    let marker =
        meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(|e| {
            inner.db.quarantine();
            err(e)
        })?;
    if marker
        .ready
        .as_ref()
        .is_none_or(|r| !r.ready_at.at_or_before(applied))
    {
        return Ok(Err(ReadFailure::Unavailable));
    }
    let Some(raw) = view
        .read(
            Family::State,
            &meta_protocol::root::genesis::root_genesis_history_key(selected.generation)
                .map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("ready signed root lacks exact original history");
    };
    let verified = verify_root_history(inner, raw, applied).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if verified != marker {
        return inner.corrupt("root current history and committed physical marker differ");
    }
    Ok(Ok(marker))
}
/// Active directory scope must carry its exact original committed recovery
/// qualification. Not used by explicitly pending recovery or root bootstrap.
pub(in crate::replica) fn require_qualified_scope(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    scope: &ScopeRoute,
    applied: PersistedLogId,
) -> io::Result<Result<(), ReadFailure>> {
    if scope.stable_scope_id == ROOT_DIRECTORY_SCOPE {
        return Ok(Ok(()));
    }
    let key = meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
        selected.generation,
        &scope.stable_scope_id,
    )
    .map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return inner.corrupt("active scope lacks exact original recovery qualification");
    };
    let q = meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&raw)
        .map_err(err)?;
    if q.require_route(scope, applied).is_err() {
        return inner.corrupt("active scope exact original recovery qualification differs");
    }
    Ok(Ok(()))
}
/// Read-only status/maintenance can use Ready, but a new ordinary effect
/// or transport grant requires the exact current all-voter proven floor and
/// its qualified (not merely backup object) protection horizon.
pub(in crate::replica) fn require_live_ordinary_floor(
    inner: &Inner,
    view: &ReadView<'_>,
    observed: InstantValue,
) -> io::Result<Result<(PersistedLogId, InstantValue), ReadFailure>> {
    match crate::recovery_floor::selected(
        view,
        Some(&inner.placement),
        inner.entry_limits.membership,
    )? {
        crate::recovery_floor::Gate::Proven(cut) if cut.require_time(observed).is_ok() => {
            Ok(Ok((cut.floor.recorded_at, cut.floor.effective_deadline())))
        }
        _ => Ok(Err(ReadFailure::Unavailable)),
    }
}
impl VerifiedActorContext {
    /// Both authenticated selections must enclose the exact domain read.
    /// A renewed lease is a different selection even for the same process.
    pub(in crate::replica) fn unchanged_at(&self, after: &Self, observed: InstantValue) -> bool {
        self.task_window == after.task_window
            && self.certificate == after.certificate
            && self.cut == after.cut
            && self.fence == after.fence
            && self.member_revision == after.member_revision
            && self.credential_revision == after.credential_revision
            && self.member_expires_at == after.member_expires_at
            && self.root_applied.at_or_before(after.root_applied)
            && self.registry_applied.at_or_before(after.registry_applied)
            && self.observed <= observed
            && observed <= after.observed
    }

    pub(in crate::replica) fn authority_expires_at(&self) -> InstantValue {
        self.cut
            .ordinary_floor
            .map_or(self.member_expires_at, |(_, until)| {
                until.min(self.member_expires_at)
            })
    }
}
pub(in crate::replica) async fn authorize(
    root: &ActualRaft,
    registry: &ActualRaft,
    target: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    authorize_with_floor(root, registry, target, certificate, deadline, clock, false).await
}
pub(in crate::replica) async fn authorize_live(
    root: &ActualRaft,
    registry: &ActualRaft,
    target: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    authorize_with_floor(root, registry, target, certificate, deadline, clock, true).await
}

pub(in crate::replica) async fn authorize_task_window(
    root: &ActualRaft,
    registry: &ActualRaft,
    target: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    authorize_task_window_with_floor(root, registry, target, certificate, deadline, clock, false).await
}

pub(in crate::replica) async fn authorize_task_window_live(
    root: &ActualRaft,
    registry: &ActualRaft,
    target: MetaScopeRoute,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<VerifiedActorContext, ReadFailure> {
    authorize_task_window_with_floor(root, registry, target, certificate, deadline, clock, true).await
}
pub(in crate::replica) struct CoordinatorLease {
    fence: CoordinatorFence,
    member_revision: u64,
    credential_revision: u64,
    pub(in crate::replica) expires_at: InstantValue,
}

impl CoordinatorLease {
    pub(in crate::replica) fn into_receipt_cut(
        self,
    ) -> meta_protocol::receipt::admission::ReceiptCoordinatorCut {
        meta_protocol::receipt::admission::ReceiptCoordinatorCut {
            fence: self.fence,
            member_revision: self.member_revision,
            credential_revision: self.credential_revision,
            expires_at: self.expires_at,
        }
    }
}

/// The caller has checked the exact registry route, clock and applied boundary.
/// Read its credential and member together. Root enrollment alone never proves
/// that a process completed registration or still owns its current lease.
pub(in crate::replica) fn read_coordinator_lease(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    observed: InstantValue,
    enrollment: &RootActorEnrollment,
    enrollment_revision: u64,
    registry: &MetaScopeRoute,
    target: &MetaScopeRoute,
    purpose: CoordinatorPurpose,
) -> io::Result<Result<CoordinatorLease, ReadFailure>> {
    let certificate = enrollment.certificate_sha256;
    let Some(credential_raw) = view
        .read(
            Family::Auxiliary,
            &coordinator::credential_key(selected.generation, certificate).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (credential_revision, credential) = CoordinatorCredentialIndex::decode(&credential_raw)
        .map_err(|e| {
            inner.db.quarantine();
            err(e)
        })?;
    if credential_revision > applied.index || credential.certificate_sha256 != certificate {
        return inner.corrupt("credential key/revision mismatch");
    }
    if credential.retired {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let Some(member_raw) = view
        .read(
            Family::State,
            &coordinator::member_key(
                selected.generation,
                &credential.fence.identity.coordinator_id,
            )
            .map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("current credential missing member");
    };
    let (member_revision, cell) = CoordinatorMembershipCell::decode(&member_raw).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if member_revision > applied.index || cell.member.fence != credential.fence {
        return inner.corrupt("credential member identity/revision mismatch");
    }
    let Some(clock_raw) = view
        .read(
            Family::State,
            &state::clock_key(selected.generation, COORDINATOR_REGISTRY_SCOPE).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("registry missing clock floor");
    };
    let (_, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    if cell.require_clock_floor(floor).is_err() {
        return inner.corrupt("registry member beyond clock floor");
    }
    let registration = meta_state_machine::coordinator::CoordinatorLeaseEvidence {
        enrollment,
        enrollment_revision,
        registry,
        member: &cell,
        credential: &credential,
    };
    let Some(expires_at) = registration.authorized_until(target, observed, purpose) else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    Ok(Ok(CoordinatorLease {
        fence: credential.fence,
        member_revision,
        credential_revision,
        expires_at,
    }))
}

/// Resolve the live Coordinator membership lease owned by the process bound to
/// an independent TaskWindow actor. The TaskWindow certificate never replaces
/// the Coordinator credential in the membership cell.
pub(in crate::replica) fn task_window_coordinator_cut(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
    observed: InstantValue,
    enrollment: &RootActorEnrollment,
    root: &MetaScopeRoute,
    registry: &MetaScopeRoute,
    target: &MetaScopeRoute,
) -> io::Result<Result<CoordinatorLease, ReadFailure>> {
    if enrollment.role != RootActorRole::TaskWindow {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let member_key =
        coordinator::member_key(selected.generation, &enrollment.logical_id).map_err(err)?;
    let Some(member_raw) = view.read(Family::State, &member_key).map_err(err)? else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (member_revision, cell) = CoordinatorMembershipCell::decode(&member_raw).map_err(err)?;
    if member_revision > applied.index {
        return inner.corrupt("task window owner member exceeds applied boundary");
    }
    if cell.member.fence.identity.coordinator_id != enrollment.logical_id
        || cell.member.fence.identity.incarnation != enrollment.process_incarnation
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let coordinator_key = directory::actor_enrollment_key(
        selected.generation,
        cell.enrollment.certificate_sha256,
    )
    .map_err(err)?;
    let Some(coordinator_raw) = view.read(Family::State, &coordinator_key).map_err(err)? else {
        return Ok(Err(ReadFailure::PermissionDenied));
    };
    let (coordinator_revision, coordinator) =
        RootActorEnrollment::decode(&coordinator_raw).map_err(err)?;
    if coordinator_revision > applied.index
        || coordinator_revision != cell.enrollment.enrollment_revision
        || coordinator.certificate_sha256 != cell.enrollment.certificate_sha256
        || coordinator.role != RootActorRole::Coordinator
        || !coordinator.active
        || coordinator.logical_id != enrollment.logical_id
        || coordinator.process_incarnation != enrollment.process_incarnation
        || coordinator.cluster_incarnation != enrollment.cluster_incarnation
        || coordinator.root_authority_epoch != root.authority_epoch
        || coordinator.registry_authority_epoch != registry.authority_epoch
    {
        return Ok(Err(ReadFailure::PermissionDenied));
    }
    let process = directory::RootActorProcess::for_actor(&coordinator).map_err(err)?;
    let Some(process_raw) = view
        .read(Family::State, &process.key(selected.generation).map_err(err)?)
        .map_err(err)?
    else {
        return inner.corrupt("task window owner Coordinator process absent");
    };
    let (process_revision, index) = directory::RootActorProcess::decode(&process_raw).map_err(err)?;
    if process_revision > applied.index || index != process {
        return inner.corrupt("task window owner Coordinator process mismatch");
    }
    read_coordinator_lease(
        inner,
        view,
        selected,
        applied,
        observed,
        &coordinator,
        coordinator_revision,
        registry,
        target,
        CoordinatorPurpose::ExistingExecutionRead,
    )
}

/// Reads only the original internal current ExecutionAnchor operation. Root,
/// registry and target are actual same-owner Raft handles from trusted host
/// assembly; the certificate hash is derived from verified mTLS leaf DER.
/// This is *not* a generic ACL grant or write authorization.
pub(crate) async fn read_authorized_current_anchor(
    root: &ActualRaft,
    registry: &ActualRaft,
    target: &ActualRaft,
    request: AnchorRequest,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> AnchorOutcome {
    if deadline.absolute != request.absolute_deadline {
        return Err(ReadFailure::Unavailable);
    }
    deadline_check(deadline, clock.as_ref(), None)?;
    let before = authorize_live(
        root,
        registry,
        request.route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let descriptor = before.cut.target_group.clone();
    let after_first = before.observed;
    let answer = read_current_anchor_checked(
        target,
        request.clone(),
        deadline,
        clock.clone(),
        move |selected, cluster, group, applied, observed| {
            if observed < after_first {
                return Err(ReadFailure::Unavailable);
            }
            exact_membership(selected, &descriptor, cluster, group, applied)
        },
    )
    .await?;
    let after = authorize_live(
        root,
        registry,
        request.route,
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    if !before.unchanged_at(&after, answer.observed_at) {
        return Err(ReadFailure::Unavailable);
    }
    let publication = crate::replica::execution::anchor::AnchorPublication {
        actor: crate::replica::ReadPublication::new(
            deadline,
            after.observed,
            after.authority_expires_at(),
        ),
        live_expires_at: answer.live.as_ref().map(|a| a.expires_at),
    };
    publication.check(clock.as_ref())?;
    Ok((answer, publication))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replica::{execution::anchor::AnchorPublication, ReadPublication};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn final_actor_expiry_never_publishes_live_or_known_absence() {
        struct Clock(InstantValue, AtomicUsize);
        impl TrustedReadClock for Clock {
            fn now(&self) -> io::Result<InstantValue> {
                assert_eq!(self.1.fetch_add(1, Ordering::SeqCst), 0);
                Ok(self.0)
            }
        }
        let t = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        let deadline = ReadDeadline::start(t(8), t(13)).unwrap();
        let check = |wall, actor, anchor| {
            let publication = AnchorPublication {
                actor: ReadPublication::new(deadline, t(9), actor),
                live_expires_at: anchor,
            };
            let clock = Clock(wall, AtomicUsize::new(0));
            let result = publication.check(&clock);
            assert_eq!(clock.1.load(Ordering::SeqCst), 1);
            result
        };
        assert_eq!(
            check(t(10), t(10), Some(t(20))),
            Err(ReadFailure::PermissionDenied)
        );
        assert_eq!(
            check(t(10), t(10), None),
            Err(ReadFailure::PermissionDenied)
        );
        assert_eq!(
            check(t(10), t(20), Some(t(10))),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(check(t(10), t(20), None), Ok(()));
        assert_eq!(check(t(10), t(20), Some(t(11))), Ok(()));
        assert_eq!(
            check(t(10), t(10), Some(t(10))),
            Err(ReadFailure::PermissionDenied)
        );
        assert_eq!(
            check(t(13), t(13), Some(t(13))),
            Err(ReadFailure::DeadlineExceeded)
        );
        assert_eq!(check(t(8), t(20), None), Err(ReadFailure::Unavailable));
    }
}

/// Transport-only acknowledgement from the same actual selected committed
/// root descriptor, marker and applied boundary, one pinned view.
pub(crate) async fn local_root_genesis_ack(
    raft: &ActualRaft,
    placement: &meta_protocol::state::GroupPlacementIdentity,
    expected_signed: [u8; 32],
    expected_genesis: [u8; 32],
    expected_membership: [u8; 32],
    expected_id: meta_protocol::storage::PersistedLogId,
) -> io::Result<meta_protocol::root::genesis::RootGenesisAppliedAck> {
    let (descriptor, marker, applied) = local_root_cut(raft).await?;
    let own = descriptor
        .replica_nodes
        .iter()
        .find(|v| v.voter && &v.placement == placement)
        .ok_or_else(|| err("local root voter not selected"))?;
    if descriptor.membership_log_id.index != 0
        || marker.signed_manifest_sha256 != expected_signed
        || marker.root_genesis_sha256 != expected_genesis
        || marker.initial_membership_sha256 != expected_membership
        || marker.committed_at != Some(expected_id)
    {
        return Err(err(
            "actual root genesis acknowledgement differs from original commitment",
        ));
    }
    Ok(meta_protocol::root::genesis::RootGenesisAppliedAck {
        node_id: placement.node_id,
        storage_generation: placement.storage_generation,
        process_incarnation: own.process_incarnation.clone(),
        peer_certificate_sha256: own.peer_certificate_sha256,
        signed_manifest_sha256: marker.signed_manifest_sha256,
        root_genesis_sha256: marker.root_genesis_sha256,
        initial_membership_sha256: marker.initial_membership_sha256,
        genesis_applied: expected_id,
        local_applied: applied,
    })
}
async fn local_root_cut(
    raft: &ActualRaft,
) -> io::Result<(
    GroupDescriptor,
    meta_protocol::root::genesis::RootGenesisCommitment,
    meta_protocol::storage::PersistedLogId,
)> {
    raft.with_state_machine(|sm| {
        Box::pin(async move {
            let core = sm.current_read_core();
            let (cluster, group) = sm.current_group_identity();
            core.run(move |inner| local_root_selected_cut(inner, &cluster, &group))
                .await
        })
    })
    .await
    .map_err(err)?
}
/// The exact same local selected-directory check for a prepared, not-yet-run
/// root recovery owner. Opening/reading a second physical DB is forbidden.
pub(in crate::replica) fn local_root_selected_cut(
    inner: &Inner,
    cluster: &[u8],
    group: &[u8],
) -> io::Result<(
    GroupDescriptor,
    meta_protocol::root::genesis::RootGenesisCommitment,
    PersistedLogId,
)> {
    inner.db.check_healthy().map_err(err)?;
    let view = inner.db.read_view().map_err(err)?;
    let selected = inner.selected(&view)?;
    let applied = selected
        .applied
        .0
        .as_ref()
        .map(crate::codec::log_from_library)
        .ok_or_else(|| err("root local transport has no committed applied state"))?;
    let raw = view
        .read(
            Family::HardState,
            meta_protocol::root::genesis::ROOT_GENESIS_KEY,
        )
        .map_err(err)?
        .ok_or_else(|| err("root transport lacks signed physical genesis commitment"))?;
    let marker = meta_protocol::root::genesis::RootGenesisCommitment::decode(&raw).map_err(err)?;
    if marker
        .committed_at
        .is_none_or(|id| !id.at_or_before(applied))
    {
        return Err(err("root transport genesis not committed"));
    }
    let history_raw = view
        .read(
            Family::State,
            &meta_protocol::root::genesis::root_genesis_history_key(selected.generation)
                .map_err(err)?,
        )
        .map_err(err)?
        .ok_or_else(|| err("root selected portable genesis history absent"))?;
    if verify_root_history(inner, history_raw, applied)? != marker {
        return inner.corrupt("root transport selected history differs from exact local marker");
    }

    let route = decode_scope(
        inner,
        &view,
        &selected,
        ROOT_DIRECTORY_SCOPE,
        &cluster,
        applied,
    )?
    .ok_or_else(|| err("root local transport lacks current root scope"))?;
    if route.home_group_id != group
        || route.state != directory::RouteState::Active
        || route.transfer_id.is_some()
    {
        return Err(err("root transport route differs from current root owner"));
    }
    let group_descriptor = decode_group(inner, &view, &selected, &group, &cluster, applied)?
        .ok_or_else(|| err("root local transport lacks current descriptor"))?;
    exact_membership(&selected, &group_descriptor, &cluster, &group, applied)
        .map_err(|_| err("root local transport membership is not exact current descriptor"))?;
    if group_descriptor.membership_log_id.index == 0 {
        marker
            .require_initial_membership(
                &crate::codec::stored_from_library(&selected.applied.1),
                inner.entry_limits.membership,
            )
            .map_err(err)?;
    }
    inner.db.check_healthy().map_err(err)?;
    Ok((group_descriptor, marker, applied))
}

/// Non-root transport resolves the actual current root directory under
/// a fresh quorum barrier with one trusted host deadline. Caller still
/// checks exact current local membership for an assigned target group.
pub(crate) async fn read_directory_group(
    root: &ActualRaft,
    target_group: Vec<u8>,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<GroupDescriptor, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = require_ready_root(inner, view, selected, applied)? {
                return Ok(Err(e));
            }
            let Some(root_scope) = decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let root_route = root_scope.binding().map_err(err)?;
            if root_scope.state != directory::RouteState::Active || root_scope.transfer_id.is_some()
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
            )? {
                return Ok(Err(e));
            }
            let Some(root_descriptor) =
                decode_group(inner, view, selected, group, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            if let Err(e) = exact_membership(selected, &root_descriptor, cluster, group, applied) {
                return Ok(Err(e));
            }
            let Some(descriptor) =
                decode_group(inner, view, selected, &target_group, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            Ok(Ok(descriptor))
        },
    )
    .await?;
    Ok(cut.value)
}

/// Current selected root route lookup for actual local scope-owner selection.
/// No known-absent or redirect fallback, and no ordinary provisioning route.
pub(crate) async fn read_directory_scope(
    root: &ActualRaft,
    target_scope: Vec<u8>,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<ScopeRoute, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = require_ready_root(inner, view, selected, applied)? {
                return Ok(Err(e));
            }
            let Some(root_scope) = decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let root_route = root_scope.binding().map_err(err)?;
            if root_scope.state != directory::RouteState::Active || root_scope.transfer_id.is_some()
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
            )? {
                return Ok(Err(e));
            }
            let Some(root_descriptor) =
                decode_group(inner, view, selected, group, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            if let Err(e) = exact_membership(selected, &root_descriptor, cluster, group, applied) {
                return Ok(Err(e));
            }
            let Some(scope) = decode_scope(inner, view, selected, &target_scope, cluster, applied)?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            if scope.state != directory::RouteState::Active {
                return Ok(Err(ReadFailure::Unavailable));
            }
            let Some(_descriptor) = decode_group(
                inner,
                view,
                selected,
                &scope.home_group_id,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::StaleRoute));
            };
            Ok(Ok(scope))
        },
    )
    .await?;
    Ok(cut.value)
}

/// One actual fresh root cut for a remote-only nonroot group's current
/// placement. The service supplies the actual TLS leaf, never a user claim.
#[derive(Clone, Debug)]
pub struct DirectoryPlacementObservation {
    pub root_descriptor: Vec<u8>,
    pub group_descriptor: Vec<u8>,
    pub root_scope: Vec<u8>,
    pub qualified_witness: Option<Vec<u8>>,
    pub applied: PersistedLogId,
}
#[derive(Clone, Copy)]
pub(crate) enum DirectoryPlacementMode {
    Current,
    Pending {
        root_created: PersistedLogId,
        manifest_sha256: [u8; 32],
    },
}
pub(crate) async fn read_authorized_directory_placement(
    root: &ActualRaft,
    requester: meta_protocol::state::GroupPlacementIdentity,
    requester_process: Vec<u8>,
    requester_certificate: [u8; 32],
    local: meta_protocol::state::GroupPlacementIdentity,
    local_process: Vec<u8>,
    local_certificate: [u8; 32],
    mode: DirectoryPlacementMode,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<DirectoryPlacementObservation, ReadFailure> {
    let cut = with_verified_view(
        root,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = require_ready_root(inner, view, selected, applied)? {
                return Ok(Err(e));
            }
            if requester.cluster_incarnation != cluster
                || local.cluster_incarnation != cluster
                || local.group_id != group
                || requester.group_id == group
                || requester_process.is_empty()
                || requester_certificate == [0; 32]
                || local_process.is_empty()
                || local_certificate == [0; 32]
            {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let Some(root_scope) = decode_scope(
                inner,
                view,
                selected,
                ROOT_DIRECTORY_SCOPE,
                cluster,
                applied,
            )?
            else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let root_route = root_scope.binding().map_err(err)?;
            if root_scope.state != directory::RouteState::Active || root_scope.transfer_id.is_some()
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) = exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &root_route,
            )? {
                return Ok(Err(e));
            }
            let raw = |id: &[u8]| {
                view.read(
                    Family::State,
                    &directory::group_key(selected.generation, id).map_err(err)?,
                )
                .map_err(err)
            };
            let Some(root_raw) = raw(group)? else {
                return Ok(Err(ReadFailure::Unavailable));
            };
            let (revision, root_descriptor) = GroupDescriptor::decode(&root_raw).map_err(err)?;
            if revision > applied.index
                || root_descriptor.cluster_incarnation != cluster
                || root_descriptor.group_id != group
            {
                return inner.corrupt("actual root descriptor provenance differs");
            }
            if let Err(e) = exact_membership(selected, &root_descriptor, cluster, group, applied) {
                return Ok(Err(e));
            }
            if !root_descriptor.replica_nodes.iter().any(|n| {
                n.voter
                    && n.placement == local
                    && n.process_incarnation == local_process
                    && n.peer_certificate_sha256 == local_certificate
            }) {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            use meta_protocol::group::provision::{self, GroupProvisionWitness};
            let Some(witness_raw) = view
                .read(
                    Family::State,
                    &provision::group_provision_key(selected.generation, &requester.group_id)
                        .map_err(err)?,
                )
                .map_err(err)?
            else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let witness = GroupProvisionWitness::decode(&witness_raw).map_err(err)?;
            if witness.group_id() != requester.group_id || !witness.revision().at_or_before(applied)
            {
                return inner.corrupt("actual group provision witness provenance differs");
            }
            let (group_raw, qualified_witness) = match (mode, witness) {
                (DirectoryPlacementMode::Current, GroupProvisionWitness::Qualified(qualified)) => {
                    let Some(group_raw) = raw(&requester.group_id)? else {
                        return inner.corrupt("qualified group descriptor absent");
                    };
                    let (revision, descriptor) =
                        GroupDescriptor::decode(&group_raw).map_err(err)?;
                    if descriptor.cluster_incarnation != cluster
                        || descriptor.group_id != requester.group_id
                        || qualified
                            .require_descriptor_record(revision, &descriptor, applied)
                            .is_err()
                    {
                        return inner.corrupt(
                            "actual qualified remote group descriptor provenance differs",
                        );
                    }
                    if !descriptor.replica_nodes.iter().any(|n| {
                        n.placement == requester
                            && n.process_incarnation == requester_process
                            && n.peer_certificate_sha256 == requester_certificate
                    }) {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    (group_raw, Some(witness_raw))
                }
                (
                    DirectoryPlacementMode::Pending {
                        root_created,
                        manifest_sha256,
                    },
                    GroupProvisionWitness::Pending(pending),
                ) => {
                    // A prospective original target must never look active, and the exact
                    // signed current root cut/authorization must still be valid.
                    if raw(&requester.group_id)?.is_some() {
                        return inner
                            .corrupt("pending group already has active directory descriptor");
                    }
                    let manifest = &pending.original.manifest;
                    if pending.created != root_created
                        || manifest.digest().map_err(err)? != manifest_sha256
                        || pending
                            .require_current_root(
                                &root_route,
                                root_descriptor.membership_log_id,
                                &root_raw,
                                observed,
                            )
                            .is_err()
                        || !manifest.descriptor.replica_nodes.iter().any(|n| {
                            n.voter
                                && n.placement == requester
                                && n.process_incarnation == requester_process
                                && n.peer_certificate_sha256 == requester_certificate
                        })
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    (witness_raw, None)
                }
                _ => return Ok(Err(ReadFailure::PermissionDenied)), // exact explicit role, never fallback
            };
            Ok(Ok(DirectoryPlacementObservation {
                root_descriptor: root_raw,
                group_descriptor: group_raw,
                root_scope: root_scope.encode().map_err(err)?,
                qualified_witness,
                applied,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}

/// Exact actual *local* durable nonroot target witness. External current
/// signed authority is resolved before this bounded state callback and
/// again after it; no directory network IO inside the state owner.
pub(crate) async fn local_group_bootstrap_ack(
    raft: &ActualRaft,
    placement: meta_protocol::state::GroupPlacementIdentity,
    verified: meta_protocol::group::provision::VerifiedPendingGroupBootstrap,
    local: crate::replica::LocalRootRecoveryIdentity,
) -> io::Result<meta_protocol::group::provision::GroupBootstrapAck> {
    use meta_protocol::group::provision::{
        GroupBootstrapAck, GroupBootstrapMarker, GROUP_BOOTSTRAP_KEY,
    };
    raft.with_state_machine(move |sm| {
        Box::pin(async move {
            let core = sm.current_read_core();
            let (cluster, group) = sm.current_group_identity();
            core.run(move |inner| {
                if placement.cluster_incarnation != cluster || placement.group_id != group {
                    return Err(err("exact local target group identity differs"));
                }
                let view = inner.db.read_view().map_err(err)?;
                let selected = inner.selected(&view)?;
                if view
                    .read(
                        Family::HardState,
                        meta_protocol::root::genesis::ROOT_GENESIS_KEY,
                    )
                    .map_err(err)?
                    .is_some()
                {
                    return Err(err(
                        "root group is not an explicit nonroot bootstrap target",
                    ));
                }
                let raw = view
                    .read(Family::HardState, GROUP_BOOTSTRAP_KEY)
                    .map_err(err)?
                    .ok_or_else(|| err("actual original target bootstrap marker absent"))?;
                let marker = GroupBootstrapMarker::decode(&raw).map_err(err)?;
                let committed = marker
                    .committed_at
                    .ok_or_else(|| err("actual target bootstrap not committed"))?;
                let applied = selected
                    .applied
                    .0
                    .as_ref()
                    .map(crate::codec::log_from_library)
                    .ok_or_else(|| err("no local target applied state"))?;
                let expected = verified.marker();
                let pending = verified.pending();
                if (GroupBootstrapMarker {
                    committed_at: None,
                    ..marker.clone()
                }) != *expected
                    || !committed.at_or_before(applied)
                {
                    return Err(err(
                        "actual target marker differs from original signed bootstrap",
                    ));
                }
                let actual = crate::codec::stored_from_library(&selected.applied.1);
                marker
                    .require_initial_membership(&actual, inner.entry_limits.membership)
                    .map_err(err)?;
                let manifest = &pending.original.manifest;
                let own = manifest
                    .descriptor
                    .require_peer(
                        placement.node_id,
                        placement.storage_generation,
                        local.certificate_sha256,
                    )
                    .map_err(err)?;
                if !own.voter
                    || own.placement != placement
                    || own.process_incarnation != local.process_incarnation
                {
                    return Err(err("actual local target voter identity differs"));
                }
                let key = meta_protocol::root::scope::group_capacity_key(selected.generation)
                    .map_err(err)?;
                let capacity_raw = view
                    .read(Family::State, &key)
                    .map_err(err)?
                    .ok_or_else(|| err("actual target bootstrap group capacity absent"))?;
                let (revision, capacity) =
                    meta_protocol::root::scope::GroupScopeCapacity::decode(&capacity_raw)
                        .map_err(err)?;
                let expected_bytes = u64::try_from(
                    key.len()
                        .checked_add(capacity_raw.len())
                        .ok_or_else(|| err("target capacity byte bound"))?,
                )
                .map_err(err)?;
                if revision != committed.index
                    || capacity.max_records != manifest.body.max_group_records
                    || capacity.max_bytes != manifest.body.max_group_bytes
                    || capacity.reserved_records != 1
                    || capacity.reserved_bytes != expected_bytes
                    || capacity.reserved_hot_receipts != 0
                {
                    return Err(err("actual target bootstrap group policy differs"));
                }
                let (lo, hi) =
                    meta_protocol::state::generation_range(selected.generation).map_err(err)?;
                for family in [
                    meta_storage::StateFamily::State,
                    meta_storage::StateFamily::Auxiliary,
                ] {
                    let mut cursor = view
                        .state_cursor(family, meta_storage::ScanStart::Inclusive(&lo), Some(&hi))
                        .map_err(err)?;
                    let page = cursor
                        .next_page(2, inner.apply_limits.scan_bytes)
                        .map_err(err)?;
                    let expected = if family == meta_storage::StateFamily::State {
                        1
                    } else {
                        0
                    };
                    if page.has_more
                        || page.records.len() != expected
                        || expected == 1 && page.records[0].key != key
                    {
                        return Err(err("pending target has unexpected selected business state"));
                    }
                }
                Ok(GroupBootstrapAck {
                    placement,
                    process_incarnation: local.process_incarnation,
                    certificate_sha256: local.certificate_sha256,
                    root_created: marker.root_created,
                    authorization_sha256: pending.authorization_sha256().map_err(err)?,
                    manifest_sha256: marker.manifest_sha256,
                    body_sha256: marker.body_sha256,
                    initial_membership: marker.initial_membership,
                    initial_membership_sha256: marker.initial_membership_sha256,
                    committed_at: committed,
                    applied,
                })
            })
            .await
        })
    })
    .await
    .map_err(err)?
}
