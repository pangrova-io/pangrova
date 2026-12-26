//! Strong registry read helper on the one original pinned GroupDb ReadView.
//! The caller must have obtained the existing shared linearizable ReadIndex,
//! authenticated Coordinator role and exact directory route before opening.
//! No new read barrier, server, cursor token or scheduling authority.
use crate::replica::read::deadline::{DeadlineFailure, ReadDeadline};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    state::{self, ACTIVE_GENERATION_KEY, LAST_APPLIED_KEY},
    storage::PersistedLogId,
    worker::{
        self, WorkerFence, WorkerLeaseRecord, WorkerLifecycle, WorkerMember,
        WorkerRegistrationRecord, WorkerRegistryBudget, WorkerRetiredIdentity,
    },
};
use meta_storage::{Family, OrderedCursor, ReadView, ScanStart, StateFamily};
use std::io;

#[derive(Debug)]
pub enum WorkerReadError {
    // Explicit no-result errors, never translated into known absence.
    InvalidRequest,
    StaleRoute,
    ResyncRequired,
    NotApplied,
    Expired,
    Capacity,
    Unavailable(io::Error),
    Corrupt(&'static str),
}
impl std::fmt::Display for WorkerReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest => f.write_str("invalid worker read identity or requested scope"),
            Self::StaleRoute => f.write_str("worker read route is no longer current"),
            Self::ResyncRequired => {
                f.write_str("worker list cursor invalidated; restart from a fresh read revision")
            }
            Self::NotApplied => f.write_str("worker read barrier has not been applied"),
            Self::Expired => f.write_str("worker read deadline expired"),
            Self::Capacity => f.write_str("worker read page exceeds configured capacity"),
            Self::Unavailable(e) => write!(f, "worker registry read unavailable: {e}"),
            Self::Corrupt(reason) => write!(f, "worker registry invariant: {reason}"),
        }
    }
}
impl std::error::Error for WorkerReadError {}
type Result<T> = std::result::Result<T, WorkerReadError>;
fn storage(e: impl std::fmt::Display) -> WorkerReadError {
    WorkerReadError::Unavailable(io::Error::other(e.to_string()))
}
fn invalid(_: impl std::fmt::Display) -> WorkerReadError {
    WorkerReadError::InvalidRequest
}
fn corrupt(_: impl std::fmt::Display) -> WorkerReadError {
    WorkerReadError::Corrupt("invalid canonical worker registry record")
}
fn check_deadline(
    deadline: ReadDeadline,
    wall: InstantValue,
    observed: InstantValue,
) -> Result<()> {
    wall.validate()
        .map_err(|_| WorkerReadError::Unavailable(io::Error::other("trusted read time invalid")))?;
    match deadline.check(wall, Some(observed)) {
        Ok(()) => Ok(()),
        Err(DeadlineFailure::Exceeded) => Err(WorkerReadError::Expired),
        Err(DeadlineFailure::ClockRegressed) => Err(WorkerReadError::Unavailable(
            io::Error::other("trusted read clock regressed"),
        )),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerReadRevision {
    pub route: MetaScopeRoute,
    pub activation_version: u64,
    pub generation: u64,
    pub applied: PersistedLogId,
    pub observed_at: InstantValue,
    pub expires_at: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerObservation {
    pub member: WorkerMember,
    /// Candidate scheduling observation at the pinned read's trusted time only.
    /// Does not authorize dispatch or future reads.
    pub ready_at_revision: bool,
    pub transport_fenced: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerPoint {
    KnownAbsent,
    Fenced { expected: WorkerFence },
    Member(WorkerObservation),
}

/// Directory epochs belong to the immutable cursor revision. They carry no
/// per-member identity or permission and never cross into a new view.
#[derive(Clone, Copy)]
struct DirectoryEpochs {
    root: u64,
    registry: u64,
}

#[derive(Default)]
struct WorkerDirectory {
    epochs: Option<DirectoryEpochs>,
    #[cfg(test)]
    scope_reads: usize,
}

impl WorkerDirectory {
    fn scope(&mut self, session: &WorkerReadSession<'_, '_>, id: &[u8]) -> Result<ScopeRoute> {
        let key = directory::scope_key(session.revision.generation, id).map_err(corrupt)?;
        #[cfg(test)]
        {
            self.scope_reads += 1;
        }
        let raw = session
            .view
            .read(Family::State, &key)
            .map_err(storage)?
            .ok_or(WorkerReadError::StaleRoute)?;
        let route = ScopeRoute::decode(&raw).map_err(corrupt)?;
        session.part_revision(route.directory_revision)?;
        Ok(route)
    }

    fn epochs(&mut self, session: &WorkerReadSession<'_, '_>) -> Result<DirectoryEpochs> {
        if let Some(epochs) = self.epochs {
            return Ok(epochs);
        }
        let pinned = &session.revision.route;
        let root = self.scope(session, ROOT_DIRECTORY_SCOPE)?;
        let root_route = root.binding().map_err(corrupt)?;
        if root.stable_scope_id != ROOT_DIRECTORY_SCOPE
            || root.state != directory::RouteState::Active
            || root.transfer_id.is_some()
            || root_route.group_id != pinned.group_id
            || root_route.cluster_incarnation != pinned.cluster_incarnation
        {
            return Err(WorkerReadError::StaleRoute);
        }
        let registry = self.scope(session, &pinned.scope_id)?;
        if !registry.permits_ordinary(pinned).map_err(corrupt)? {
            return Err(WorkerReadError::StaleRoute);
        }
        let epochs = DirectoryEpochs {
            root: root_route.authority_epoch,
            registry: registry.authority_epoch,
        };
        self.epochs = Some(epochs);
        Ok(epochs)
    }
}

/// One exact selected view and one bounded lifetime. The expected route and
/// minimum applied log identity come from the trusted caller's *existing*
/// fresh read barrier; this helper only verifies they match the pinned view.
pub struct WorkerReadSession<'view, 'db> {
    view: &'view ReadView<'db>,
    revision: WorkerReadRevision,
    expected_members: u64,
    deadline: ReadDeadline,
}

/// Point and Watch run inside with_verified_view. Bind its exact scope
/// to that borrow so the validated state cannot be used on a later pin.
/// List needs a separate, fully validated view owned by the blocking task.
pub(in crate::replica) struct SelectedWorkerScope<'view, 'db> {
    view: &'view ReadView<'db>,
    revision: WorkerReadRevision,
    deadline: ReadDeadline,
}

impl<'view, 'db> SelectedWorkerScope<'view, 'db> {
    pub(in crate::replica) fn select(
        inner: &crate::replica::apply::Inner,
        view: &'view ReadView<'db>,
        selected: &crate::replica::apply::Selected,
        cluster: &[u8],
        group: &[u8],
        applied: PersistedLogId,
        observed_at: InstantValue,
        route: MetaScopeRoute,
        deadline: ReadDeadline,
    ) -> io::Result<std::result::Result<Self, crate::replica::ReadFailure>> {
        let activation_version = match crate::replica::read::exact_scope(
            inner,
            view,
            selected,
            cluster,
            group,
            applied,
            observed_at,
            &route,
        )? {
            Ok(activation) => activation,
            Err(error) => return Ok(Err(error)),
        };
        let revision = WorkerReadRevision {
            route,
            activation_version,
            generation: selected.generation,
            applied,
            observed_at,
            expires_at: deadline.absolute,
        };
        Ok(Ok(Self {
            view,
            revision,
            deadline,
        }))
    }

    pub(in crate::replica) fn open(
        self,
        cursor_activation: Option<u64>,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<WorkerReadSession<'view, 'db>> {
        let begin = begin_session(
            &self.revision.route,
            self.revision.observed_at,
            self.deadline,
            trusted_now,
        )?;
        if cursor_activation.is_some_and(|expected| expected != self.revision.activation_version) {
            return Err(WorkerReadError::StaleRoute);
        }
        WorkerReadSession::finish_open(self.view, self.revision, self.deadline, begin, trusted_now)
    }
}

fn begin_session(
    expected_route: &MetaScopeRoute,
    observed_at: InstantValue,
    deadline: ReadDeadline,
    trusted_now: &mut impl FnMut() -> Result<InstantValue>,
) -> Result<InstantValue> {
    worker::require_worker_registry_scope(&expected_route.scope_id).map_err(invalid)?;
    expected_route.validate().map_err(invalid)?;
    observed_at.validate().map_err(corrupt)?;
    deadline.absolute.validate().map_err(corrupt)?;
    if observed_at.nano % 1000 != 0 {
        return Err(WorkerReadError::Unavailable(io::Error::other(
            "qualified read time not canonical microsecond",
        )));
    }
    check_deadline(deadline, observed_at, observed_at)?;
    let begin = trusted_now()?;
    check_deadline(deadline, begin, observed_at)?;
    Ok(begin)
}

impl<'view, 'db> WorkerReadSession<'view, 'db> {
    pub(crate) fn open_after_shared_read_index(
        view: &'view ReadView<'db>,
        expected_route: &MetaScopeRoute,
        expected_activation: u64,
        minimum_applied: PersistedLogId,
        observed_at: InstantValue,
        deadline: ReadDeadline,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<Self> {
        let begin = begin_session(expected_route, observed_at, deadline, trusted_now)?;
        let Some(selector) = view
            .read(Family::HardState, ACTIVE_GENERATION_KEY)
            .map_err(storage)?
        else {
            return Err(WorkerReadError::NotApplied);
        };
        let generation = state::decode_active_generation(&selector).map_err(corrupt)?;
        let Some(applied_raw) = view
            .read(Family::HardState, LAST_APPLIED_KEY)
            .map_err(storage)?
        else {
            return Err(WorkerReadError::NotApplied);
        };
        let applied = PersistedLogId::decode(&applied_raw).map_err(corrupt)?;
        if applied.index == 0
            || applied.index < minimum_applied.index
            || applied.term != minimum_applied.term
            || applied.node_id != minimum_applied.node_id
        {
            return Err(WorkerReadError::NotApplied);
        }
        let route_key = state::route_key(generation, &expected_route.scope_id).map_err(corrupt)?;
        let Some(route_raw) = view.read(Family::State, &route_key).map_err(storage)? else {
            return Err(WorkerReadError::StaleRoute);
        };
        let (route_rev, route, activation_version) =
            state::decode_route(&route_raw).map_err(corrupt)?;
        if route_rev > applied.index {
            return Err(WorkerReadError::Corrupt(
                "worker route beyond selected applied revision",
            ));
        }
        if &route != expected_route || activation_version != expected_activation {
            return Err(WorkerReadError::StaleRoute);
        }
        let key = state::clock_key(generation, &route.scope_id).map_err(corrupt)?;
        let Some(raw) = view.read(Family::State, &key).map_err(storage)? else {
            return Err(WorkerReadError::Corrupt(
                "qualified worker scope lacks committed clock floor",
            ));
        };
        let (rev, floor) = state::decode_clock(&raw).map_err(corrupt)?;
        if rev > applied.index {
            return Err(WorkerReadError::Corrupt(
                "worker clock floor beyond selected applied revision",
            ));
        }
        if observed_at < floor {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted clock precedes committed worker clock floor",
            )));
        }
        let revision = WorkerReadRevision {
            route,
            activation_version,
            generation,
            applied,
            observed_at,
            expires_at: deadline.absolute,
        };
        Self::finish_open(view, revision, deadline, begin, trusted_now)
    }
    fn finish_open(
        view: &'view ReadView<'db>,
        revision: WorkerReadRevision,
        deadline: ReadDeadline,
        begin: InstantValue,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<Self> {
        let WorkerReadRevision {
            generation,
            applied,
            observed_at,
            ref route,
            ..
        } = revision;
        let key = worker::worker_budget_key(generation, &route.scope_id).map_err(corrupt)?;
        let Some(raw) = view.read(Family::State, &key).map_err(storage)? else {
            return Err(WorkerReadError::Corrupt(
                "qualified worker scope lacks committed registry policy",
            ));
        };
        let (rev, budget) = WorkerRegistryBudget::decode(&raw).map_err(corrupt)?;
        if rev > applied.index {
            return Err(WorkerReadError::Corrupt(
                "worker registry policy beyond selected applied revision",
            ));
        }
        let end = trusted_now()?;
        check_deadline(deadline, end, observed_at)?;
        if end < begin {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        Ok(Self {
            view,
            revision,
            expected_members: budget.used_members,
            deadline,
        })
    }
    pub fn revision(&self) -> &WorkerReadRevision {
        &self.revision
    }
    fn deadline(&self, now: InstantValue) -> Result<()> {
        check_deadline(self.deadline, now, self.revision.observed_at)
    }
    fn part_revision(&self, revision: u64) -> Result<()> {
        if revision > self.revision.applied.index {
            return Err(WorkerReadError::Corrupt(
                "worker record beyond selected applied revision",
            ));
        }
        Ok(())
    }
    fn transport_fenced(
        &self,
        member: &WorkerMember,
        directory: &mut WorkerDirectory,
    ) -> Result<bool> {
        let g = self.revision.generation;
        let epochs = directory.epochs(self)?;
        let key =
            RootActorProcess::worker_identity_key(g, &member.fence.identity).map_err(corrupt)?;
        let raw = self
            .view
            .read(Family::State, &key)
            .map_err(storage)?
            .ok_or(WorkerReadError::Corrupt(
                "worker member lacks permanent root process identity",
            ))?;
        let (index_rev, index) = RootActorProcess::decode(&raw).map_err(corrupt)?;
        self.part_revision(index_rev)?;
        if index.key(g).map_err(corrupt)? != key {
            return Err(WorkerReadError::Corrupt(
                "worker process index key mismatch",
            ));
        }
        let key = directory::actor_enrollment_key(g, index.certificate_sha256).map_err(corrupt)?;
        let raw = self
            .view
            .read(Family::State, &key)
            .map_err(storage)?
            .ok_or(WorkerReadError::Corrupt(
                "worker process lacks root enrollment",
            ))?;
        let (actor_rev, actor) = RootActorEnrollment::decode(&raw).map_err(corrupt)?;
        self.part_revision(actor_rev)?;
        if actor_rev < index_rev
            || RootActorProcess::for_actor(&actor).map_err(corrupt)? != index
            || actor.role != RootActorRole::Worker
        {
            return Err(WorkerReadError::Corrupt(
                "worker enrollment/process identity mismatch",
            ));
        }
        if actor.qualified_worker_pool_id != member.qualified_worker_pool_id {
            return Err(WorkerReadError::Corrupt(
                "immutable worker pool differs from exact root enrollment",
            ));
        }
        Ok(!actor.active
            || actor.cluster_incarnation != self.revision.route.cluster_incarnation
            || actor.root_authority_epoch != epochs.root
            || actor.registry_authority_epoch != epochs.registry
            || actor.allowed_scopes.as_slice()
                != std::slice::from_ref(&self.revision.route.scope_id))
    }
    fn complete_member(
        &self,
        registration: WorkerRegistrationRecord,
        lease_raw: &[u8],
        directory: &mut WorkerDirectory,
    ) -> Result<WorkerObservation> {
        self.part_revision(registration.revision)?;
        let lease = WorkerLeaseRecord::decode(lease_raw).map_err(corrupt)?;
        self.part_revision(lease.revision)?;
        let member = WorkerMember::join_records(registration, lease).map_err(corrupt)?;
        if member.registered_at > self.revision.observed_at {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read time precedes worker registration",
            )));
        }
        let tombstone_key = worker::retired_identity_key(
            self.revision.generation,
            &self.revision.route.scope_id,
            &member.fence.identity,
        )
        .map_err(corrupt)?;
        let tombstone = self
            .view
            .read(Family::Auxiliary, &tombstone_key)
            .map_err(storage)?;
        match (&member.lifecycle, tombstone) {
            (WorkerLifecycle::Retired, Some(raw)) => {
                let old = WorkerRetiredIdentity::decode(&raw).map_err(corrupt)?;
                self.part_revision(old.retired_revision)?;
                if old.fence != member.fence || old.retired_revision != member.revision {
                    return Err(WorkerReadError::Corrupt(
                        "retired worker lacks its exact terminal tombstone",
                    ));
                }
            }
            (WorkerLifecycle::Retired, None) | (_, Some(_)) => {
                return Err(WorkerReadError::Corrupt(
                    "worker lifecycle and terminal tombstone differ",
                ))
            }
            (_, None) => (),
        }
        let transport_fenced = self.transport_fenced(&member, directory)?;
        let ready_at_revision = !transport_fenced
            && member.lifecycle == WorkerLifecycle::Ready
            && member.expires_at > self.revision.observed_at;
        Ok(WorkerObservation {
            member,
            ready_at_revision,
            transport_fenced,
        })
    }
    /// Exact current logical ID point observation at the pinned read revision.
    /// Known absence is returned only after both canonical primary keys are
    /// absent; read errors and inconsistent pairs are never absence.
    pub(crate) fn point(
        &self,
        worker_id: &str,
        expected: Option<&WorkerFence>,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<WorkerPoint> {
        let begin = trusted_now()?;
        self.deadline(begin)?;
        let result = self.point_inner(worker_id, expected)?;
        let end = trusted_now()?;
        self.deadline(end)?;
        if end < begin {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        Ok(result)
    }
    fn point_inner(&self, worker_id: &str, expected: Option<&WorkerFence>) -> Result<WorkerPoint> {
        if let Some(f) = expected {
            f.validate().map_err(invalid)?;
            if f.identity.worker_id != worker_id {
                return Err(WorkerReadError::InvalidRequest);
            }
        }
        let s = &self.revision.route.scope_id;
        let g = self.revision.generation;
        let rkey = worker::registration_key_by_id(g, s, worker_id).map_err(invalid)?;
        let lkey = worker::lease_key_by_id(g, s, worker_id).map_err(invalid)?;
        let r = self.view.read(Family::State, &rkey).map_err(storage)?;
        let l = self.view.read(Family::State, &lkey).map_err(storage)?;
        match (r, l) {
            (None, None) => {
                if let Some(f) = expected {
                    let key = worker::retired_identity_key(g, s, &f.identity).map_err(corrupt)?;
                    if self
                        .view
                        .read(Family::Auxiliary, &key)
                        .map_err(storage)?
                        .is_some()
                    {
                        return Err(WorkerReadError::Corrupt(
                            "worker terminal high-water row absent",
                        ));
                    }
                }
                Ok(WorkerPoint::KnownAbsent)
            }
            (Some(r), Some(l)) => {
                let r = WorkerRegistrationRecord::decode(&r).map_err(corrupt)?;
                if r.fence.identity.worker_id != worker_id {
                    return Err(WorkerReadError::Corrupt(
                        "worker point key identity differs",
                    ));
                }
                let member = self.complete_member(r, &l, &mut WorkerDirectory::default())?;
                if let Some(f) = expected {
                    if member.member.fence != *f
                        || member.member.lifecycle == WorkerLifecycle::Retired
                        || member.member.expires_at <= self.revision.observed_at
                    {
                        return Ok(WorkerPoint::Fenced {
                            expected: f.clone(),
                        });
                    }
                }
                Ok(WorkerPoint::Member(member))
            }
            _ => Err(WorkerReadError::Corrupt(
                "worker static/lease pair incomplete",
            )),
        }
    }
    /// Cursor borrows this exact pinned session. No raw cursor token can be
    /// detached and resumed against another snapshot. The actual service owns
    /// asynchronous handle expiry/drop (even abandoned clients) and publication
    /// of the complete List snapshot. This helper does not start a session timer.
    pub(crate) fn list<'s>(
        &'s self,
        limits: WorkerListLimits,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<WorkerList<'s, 'view, 'db>> {
        let now = trusted_now()?;
        self.deadline(now)?;
        limits.validate()?;
        let (start, end) =
            worker::registration_range(self.revision.generation, &self.revision.route.scope_id)
                .map_err(corrupt)?;
        let cursor = self
            .view
            .state_cursor(StateFamily::State, ScanStart::Inclusive(&start), Some(&end))
            .map_err(storage)?;
        let end = trusted_now()?;
        self.deadline(end)?;
        if end < now {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        Ok(WorkerList {
            session: self,
            cursor,
            limits,
            directory: WorkerDirectory::default(),
            pending: None,
            finished: false,
            failed: false,
            last_now: end,
            emitted: 0,
        })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerListLimits {
    pub max_members: usize,
    pub max_response_bytes: usize,
    /// Physical iterator page limit already validated by GroupDb.
    pub scan_bytes: usize,
}
impl WorkerListLimits {
    fn validate(self) -> Result<()> {
        if self.max_members == 0
            || self.max_members > 128
            || self.max_response_bytes == 0
            || self.max_response_bytes > 8 * 1024 * 1024
            || self.scan_bytes == 0
        {
            return Err(WorkerReadError::Capacity);
        }
        Ok(())
    }
}
#[derive(Debug, Eq, PartialEq)]
pub struct WorkerPage {
    pub revision: WorkerReadRevision,
    pub members: Vec<WorkerObservation>,
    /// Exact canonical stored registration/lease key+envelope charge. Actual
    /// service also bounds serialized response framing before delivery.
    pub encoded_record_bytes: usize,
    pub has_more: bool,
}
pub struct WorkerList<'s, 'view, 'db> {
    session: &'s WorkerReadSession<'view, 'db>,
    cursor: OrderedCursor<'s, 'db>,
    limits: WorkerListLimits,
    directory: WorkerDirectory,
    // At most one fully validated member retained when the next would exceed
    // this page's byte budget. Its bytes still belong to this same ReadView.
    pending: Option<(WorkerObservation, usize)>,
    finished: bool,
    failed: bool,
    last_now: InstantValue,
    emitted: u64,
}
impl WorkerList<'_, '_, '_> {
    #[cfg(test)]
    pub(in crate::replica) fn directory_reads(&self) -> usize {
        self.directory.scope_reads
    }

    fn take_one(&mut self) -> Result<Option<(WorkerObservation, usize)>> {
        if let Some(pending) = self.pending.take() {
            return Ok(Some(pending));
        }
        if self.finished {
            return Ok(None);
        }
        let page = self
            .cursor
            .next_page(1, self.limits.scan_bytes)
            .map_err(storage)?;
        if page.records.is_empty() {
            if page.has_more {
                return Err(WorkerReadError::Corrupt("worker cursor made no progress"));
            }
            self.finished = true;
            return Ok(None);
        }
        if page.records.len() != 1 {
            return Err(WorkerReadError::Corrupt(
                "worker cursor returned multiple rows for one request",
            ));
        }
        self.finished = !page.has_more;
        let Some(row) = page.records.into_iter().next() else {
            return Err(WorkerReadError::Corrupt(
                "worker cursor returned an empty page after progress check",
            ));
        };
        let r = WorkerRegistrationRecord::decode(&row.value).map_err(corrupt)?;
        let g = self.session.revision.generation;
        let s = &self.session.revision.route.scope_id;
        let expected = worker::registration_key(g, s, &r.fence.identity).map_err(corrupt)?;
        if row.key != expected {
            return Err(WorkerReadError::Corrupt(
                "worker cursor registration key mismatch",
            ));
        }
        let lkey = worker::lease_key(g, s, &r.fence.identity).map_err(corrupt)?;
        let Some(lease) = self
            .session
            .view
            .read(Family::State, &lkey)
            .map_err(storage)?
        else {
            return Err(WorkerReadError::Corrupt("worker cursor missing lease"));
        };
        let charge = row
            .key
            .len()
            .checked_add(row.value.len())
            .and_then(|n| n.checked_add(lkey.len()))
            .and_then(|n| n.checked_add(lease.len()))
            .ok_or(WorkerReadError::Capacity)?;
        if charge > self.limits.max_response_bytes {
            return Err(WorkerReadError::Capacity);
        }
        let obs = self
            .session
            .complete_member(r, &lease, &mut self.directory)?;
        Ok(Some((obs, charge)))
    }
    /// Every successful page uses one fixed revision. An error permanently
    /// invalidates the entire cursor; callers discard partial List projection
    /// and explicitly restart after a new qualified read, never retry this cursor.
    pub(crate) fn next_page(
        &mut self,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<WorkerPage> {
        if self.failed {
            return Err(WorkerReadError::ResyncRequired);
        }
        let result = (|| {
            let begin = trusted_now()?;
            let page = self.next_page_inner(begin)?;
            let end = trusted_now()?;
            self.session.deadline(end)?;
            if end < begin {
                return Err(WorkerReadError::Unavailable(io::Error::other(
                    "trusted read clock regressed",
                )));
            }
            self.last_now = end;
            Ok(page)
        })();
        if result.is_err() {
            self.failed = true;
            self.pending = None;
        }
        result
    }
    fn next_page_inner(&mut self, now: InstantValue) -> Result<WorkerPage> {
        self.session.deadline(now)?;
        if now < self.last_now {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        self.last_now = now;
        let mut members = Vec::new();
        let mut bytes = 0usize;
        while members.len() < self.limits.max_members {
            let Some((obs, charge)) = self.take_one()? else {
                break;
            };
            let total = bytes.checked_add(charge).ok_or(WorkerReadError::Capacity)?;
            if total > self.limits.max_response_bytes {
                self.pending = Some((obs, charge));
                break;
            }
            members.push(obs);
            bytes = total;
        }
        let has_more = self.pending.is_some() || !self.finished;
        if members.is_empty() && has_more {
            return Err(WorkerReadError::Corrupt(
                "worker list page made no progress",
            ));
        }
        self.emitted = self
            .emitted
            .checked_add(members.len() as u64)
            .ok_or(WorkerReadError::Capacity)?;
        if self.emitted > self.session.expected_members
            || !has_more && self.emitted != self.session.expected_members
        {
            return Err(WorkerReadError::Corrupt(
                "worker roster does not match committed member count",
            ));
        }
        Ok(WorkerPage {
            revision: self.session.revision.clone(),
            members,
            encoded_record_bytes: bytes,
            has_more,
        })
    }
}

/// Incremental committed history page; event payload is only advisory small
/// exact lease, not permission or a full static inventory. The service seals
/// the cursor to current authenticated Coordinator and publishes it only after
/// the client has consumed the entire successful page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerWatchPage {
    pub events: Vec<meta_protocol::watch::WatchEvent>,
    pub next: meta_protocol::watch::WatchCursor,
    pub has_more: bool,
    pub encoded_record_bytes: usize,
}
impl WorkerReadSession<'_, '_> {
    fn watch_watermark(&self) -> Result<meta_protocol::watch::WatchWatermark> {
        use meta_protocol::watch::{self, WatchWatermark};
        let key = watch::watermark_key(self.revision.generation, &self.revision.route.scope_id)
            .map_err(corrupt)?;
        let Some(raw) = self.view.read(Family::State, &key).map_err(storage)? else {
            return Err(WorkerReadError::Corrupt(
                "qualified scope lacks watch watermark",
            ));
        };
        let value = WatchWatermark::decode(&raw).map_err(corrupt)?;
        value
            .require_applied(self.revision.applied)
            .map_err(corrupt)?;
        Ok(value)
    }
    fn watch_event(&self, seq: u64) -> Result<(meta_protocol::watch::WatchEvent, usize)> {
        use meta_protocol::watch::{self, WatchEvent};
        let scope = &self.revision.route.scope_id;
        let key = watch::event_key(self.revision.generation, scope, seq).map_err(corrupt)?;
        let Some(raw) = self.view.read(Family::Auxiliary, &key).map_err(storage)? else {
            return Err(WorkerReadError::Corrupt(
                "exact retained watch event absent",
            ));
        };
        let event = WatchEvent::decode(&raw).map_err(corrupt)?;
        event.require_scope(scope).map_err(corrupt)?;
        if event.position.sequence != seq {
            return Err(WorkerReadError::Corrupt("watch event key identity differs"));
        }
        self.part_revision(event.position.log.index)?;
        let charge = key
            .len()
            .checked_add(raw.len())
            .ok_or(WorkerReadError::Capacity)?;
        Ok((event, charge))
    }
    /// Every new poll uses an already authenticated fresh ReadIndex-selected
    /// session; no old pinned snapshot can masquerade as the newest Watch cut.
    /// A partial page advances only through the last complete event, never to a
    /// later selected revision. Compaction/route replacement requires full List.
    pub(crate) fn watch_page(
        &self,
        current: &meta_protocol::watch::WatchCursor,
        max_events: usize,
        max_bytes: usize,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<WorkerWatchPage> {
        use meta_protocol::watch::WatchResume;
        if max_events == 0 || max_events > 128 || max_bytes == 0 || max_bytes > 8 * 1024 * 1024 {
            return Err(WorkerReadError::Capacity);
        }
        let begin = trusted_now()?;
        self.deadline(begin)?;
        if current.route != self.revision.route || current.generation != self.revision.generation {
            return Err(WorkerReadError::ResyncRequired);
        }
        let watermark = self.watch_watermark()?;
        if current
            .preflight_resume(
                &self.revision.route,
                self.revision.generation,
                self.revision.applied,
                &watermark,
            )
            .map_err(corrupt)?
            != WatchResume::Continue
        {
            return Err(WorkerReadError::ResyncRequired);
        }
        let anchor = if let Some(seq) = current.required_anchor(&watermark) {
            Some(self.watch_event(seq)?.0)
        } else {
            None
        };
        if current
            .check_resume(
                &self.revision.route,
                self.revision.generation,
                self.revision.applied,
                &watermark,
                anchor.as_ref(),
            )
            .map_err(corrupt)?
            != WatchResume::Continue
        {
            return Err(WorkerReadError::ResyncRequired);
        }
        let newest = watermark.newest.map_or(0, |p| p.sequence);
        let mut next = current.clone();
        let mut events = Vec::new();
        let mut bytes = 0usize;
        while next.after.map_or(0, |p| p.sequence) < newest && events.len() < max_events {
            let seq = next
                .after
                .map_or(0, |p| p.sequence)
                .checked_add(1)
                .ok_or(WorkerReadError::Capacity)?;
            let (event, charge) = self.watch_event(seq)?;
            let total = bytes.checked_add(charge).ok_or(WorkerReadError::Capacity)?;
            if total > max_bytes {
                if events.is_empty() {
                    return Err(WorkerReadError::Capacity);
                }
                break;
            }
            next = next.advance(&event).map_err(corrupt)?;
            bytes = total;
            events.push(event);
        }
        let has_more = next.after.map_or(0, |p| p.sequence) < newest;
        if !has_more {
            next = next
                .complete(self.revision.applied, &watermark)
                .map_err(corrupt)?;
        }
        let end = trusted_now()?;
        self.deadline(end)?;
        if end < begin {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        Ok(WorkerWatchPage {
            events,
            next,
            has_more,
            encoded_record_bytes: bytes,
        })
    }
}
impl WorkerList<'_, '_, '_> {
    /// Initial Watch cursor only after the complete exact fixed-revision roster
    /// has been emitted. Incomplete or failed List cannot issue a cursor.
    pub(crate) fn completed_watch_cursor(
        &self,
        trusted_now: &mut impl FnMut() -> Result<InstantValue>,
    ) -> Result<meta_protocol::watch::WatchCursor> {
        if self.failed
            || !self.finished
            || self.pending.is_some()
            || self.emitted != self.session.expected_members
        {
            return Err(WorkerReadError::ResyncRequired);
        }
        let begin = trusted_now()?;
        self.session.deadline(begin)?;
        if begin < self.last_now {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        let watermark = self.session.watch_watermark()?;
        let r = &self.session.revision;
        let cursor = meta_protocol::watch::WatchCursor::from_snapshot(
            r.route.clone(),
            r.generation,
            r.applied,
            &watermark,
        )
        .map_err(corrupt)?;
        let end = trusted_now()?;
        self.session.deadline(end)?;
        if end < begin {
            return Err(WorkerReadError::Unavailable(io::Error::other(
                "trusted read clock regressed",
            )));
        }
        Ok(cursor)
    }
}
