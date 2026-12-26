//! Sole hard Coordinator registry lifecycle stage. Current root enrollment,
//! selected registry route/clock, permanent credential/tombstone keys and
//! shared receipt budget are one atomic state-machine transition. No cache
//! invalidation readiness is synthesized from registration or heartbeat.
use crate::preimage::{err, need, prior};
use meta_protocol::{
    command::TypedResponse,
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorEnrollment, CoordinatorLifecycle,
        CoordinatorMembershipAction as Action, CoordinatorMembershipCell,
        CoordinatorMembershipCommand, CoordinatorMembershipReceipt,
        CoordinatorMembershipRejection as Reject, CoordinatorPolicy, CoordinatorRegistryBudget,
        RetiredCoordinatorIdentity, COORDINATOR_REGISTRY_SCOPE,
    },
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, ScopeRoute,
        ROOT_DIRECTORY_SCOPE,
    },
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    state::{self, OperationReceipt, ReceiptBudget},
    storage::PersistedLogId,
};
use meta_storage::{AtomicBatch, Family, ReadView};
use std::io;
fn checked_len(key: &[u8], value: &[u8]) -> io::Result<u64> {
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .ok_or_else(|| err("coordinator registry bytes overflow"))?,
    )
    .map_err(err)
}
struct CoordinatorRegistryWrite {
    family: Family,
    key: Vec<u8>,
    old: Option<Vec<u8>>,
    new: Vec<u8>,
}
fn write(
    writes: &mut Vec<CoordinatorRegistryWrite>,
    family: Family,
    key: Vec<u8>,
    old: Option<Vec<u8>>,
    new: Vec<u8>,
) -> io::Result<()> {
    if writes.iter().any(|w| w.family == family && w.key == key) {
        return Err(err("duplicate coordinator planned key"));
    }
    writes.push(CoordinatorRegistryWrite {
        family,
        key,
        old,
        new,
    });
    Ok(())
}
fn credential(
    view: &ReadView<'_>,
    g: u64,
    cert: [u8; 32],
    previous: u64,
) -> io::Result<(Vec<u8>, Option<Vec<u8>>, Option<CoordinatorCredentialIndex>)> {
    let key = coordinator::credential_key(g, cert).map_err(err)?;
    let raw = view.read(Family::Auxiliary, &key).map_err(err)?;
    let cell = raw
        .as_ref()
        .map(|bytes| {
            let (rev, v) = CoordinatorCredentialIndex::decode(bytes).map_err(err)?;
            prior(rev, previous)?;
            if v.certificate_sha256 != cert {
                return Err(err("coordinator credential key mismatch"));
            }
            Ok(v)
        })
        .transpose()?;
    Ok((key, raw, cell))
}
fn tombstone(
    view: &ReadView<'_>,
    g: u64,
    identity: &coordinator::CoordinatorIdentity,
    previous: u64,
) -> io::Result<(Vec<u8>, Option<Vec<u8>>, Option<RetiredCoordinatorIdentity>)> {
    let key = coordinator::retired_key(g, identity).map_err(err)?;
    let raw = view.read(Family::Auxiliary, &key).map_err(err)?;
    let cell = raw
        .as_ref()
        .map(|bytes| {
            let v = RetiredCoordinatorIdentity::decode(bytes).map_err(err)?;
            prior(v.retired_revision, previous)?;
            if v.fence.identity != *identity {
                return Err(err("coordinator tombstone key mismatch"));
            }
            Ok(v)
        })
        .transpose()?;
    Ok((key, raw, cell))
}
pub(crate) fn stage(
    view: &ReadView<'_>,
    g: u64,
    previous: Option<PersistedLogId>,
    applied: PersistedLogId,
    cmd: &CoordinatorMembershipCommand,
    batch: &mut AtomicBatch,
    capacity: crate::CommittedCapacity,
) -> io::Result<TypedResponse> {
    let membership_limits = capacity.membership;
    let scan_bytes = capacity.page_bytes();
    let revision = applied.index;
    let intent = match cmd.intent() {
        Ok(v) => v,
        Err(_) => {
            return Ok(TypedResponse::CoordinatorMembershipRejected {
                operation_id: Vec::new(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: revision,
                reason: Reject::Conflict,
            })
        }
    };
    let op = &intent.operation_id;
    let digest = cmd.intent_sha256;
    let reject = |reason| TypedResponse::CoordinatorMembershipRejected {
        operation_id: op.clone(),
        intent_sha256: digest,
        applied_revision: revision,
        reason,
    };
    let Some(before) = previous else {
        return Ok(reject(Reject::StaleRoute));
    };
    let prev = before.index;
    // Actual root initialization and scope provisioning must be complete.
    let marker_raw = need(view, Family::HardState, ROOT_GENESIS_KEY)?;
    let marker = RootGenesisCommitment::decode(&marker_raw).map_err(err)?;
    if marker
        .ready
        .as_ref()
        .is_none_or(|ready| !ready.ready_at.at_or_before(before))
        || marker
            .retention_released
            .as_ref()
            .is_none_or(|release| !release.released_at.at_or_before(before))
    {
        return Ok(reject(Reject::StaleRoute));
    }
    batch
        .compare(Family::HardState, ROOT_GENESIS_KEY, Some(&marker_raw))
        .map_err(err)?;
    let root_key = directory::scope_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_raw = need(view, Family::State, &root_key)?;
    let root = ScopeRoute::decode(&root_raw).map_err(err)?;
    prior(root.directory_revision, prev)?;
    if root.state != directory::RouteState::Active
        || root.cluster_incarnation != cmd.route.cluster_incarnation
        || root.home_group_id != cmd.route.group_id
    {
        return Ok(reject(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &root_key, Some(&root_raw))
        .map_err(err)?;
    let group_key = directory::group_key(g, &root.home_group_id).map_err(err)?;
    let group_raw = need(view, Family::State, &group_key)?;
    let (gr, group) = directory::GroupDescriptor::decode(&group_raw).map_err(err)?;
    prior(gr, prev)?;
    let membership_raw = need(view, Family::HardState, state::APPLIED_MEMBERSHIP_KEY)?;
    let membership = meta_protocol::storage::PersistedStoredMembership::decode(
        &membership_raw,
        membership_limits,
    )
    .map_err(err)?;
    if group.cluster_incarnation != root.cluster_incarnation
        || group.group_id != root.home_group_id
        || group
            .require_current_membership(&membership, before)
            .is_err()
    {
        return Ok(reject(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &group_key, Some(&group_raw))
        .map_err(err)?;
    let scope = COORDINATOR_REGISTRY_SCOPE;
    let directory_key = directory::scope_key(g, scope).map_err(err)?;
    let Some(directory_raw) = view.read(Family::State, &directory_key).map_err(err)? else {
        return Ok(reject(Reject::StaleRoute));
    };
    let directory = ScopeRoute::decode(&directory_raw).map_err(err)?;
    prior(directory.directory_revision, prev)?;
    if directory.state != directory::RouteState::Active
        || directory.binding().map_err(err)? != cmd.route
    {
        return Ok(reject(Reject::StaleRoute));
    }
    if !crate::root::admin::scope_qualified(view, g, &directory, before, batch)? {
        return Ok(reject(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &directory_key, Some(&directory_raw))
        .map_err(err)?;
    let route_key = state::route_key(g, scope).map_err(err)?;
    let route_raw = need(view, Family::State, &route_key)?;
    let (rr, route, activation) = state::decode_route(&route_raw).map_err(err)?;
    prior(rr, prev)?;
    if route != cmd.route || activation != cmd.activation_version {
        return Ok(reject(Reject::StaleRoute));
    }
    batch
        .compare(Family::State, &route_key, Some(&route_raw))
        .map_err(err)?;
    // Same selected original root role and permanent process identity index.
    let actor_key = directory::actor_enrollment_key(g, intent.certificate_sha256).map_err(err)?;
    let Some(actor_raw) = view.read(Family::State, &actor_key).map_err(err)? else {
        return Ok(reject(Reject::PermissionDenied));
    };
    let (ar, actor) = RootActorEnrollment::decode(&actor_raw).map_err(err)?;
    prior(ar, prev)?;
    let identity = intent.action.actor();
    if actor.certificate_sha256 != intent.certificate_sha256 {
        return Err(err("root enrollment key mismatch"));
    }
    if !actor.active
        || ar != intent.enrollment_revision
        || actor.role != RootActorRole::Coordinator
        || actor.logical_id != identity.coordinator_id
        || actor.process_incarnation != identity.incarnation
        || actor.cluster_incarnation != route.cluster_incarnation
        || actor.root_authority_epoch != root.authority_epoch
        || actor.registry_authority_epoch != route.authority_epoch
        || actor.allowed_scopes.binary_search(&scope.to_vec()).is_err()
    {
        return Ok(reject(Reject::PermissionDenied));
    }
    let process = RootActorProcess::for_actor(&actor).map_err(err)?;
    let process_key = process.key(g).map_err(err)?;
    let process_raw = need(view, Family::State, &process_key)?;
    let (pr, index) = RootActorProcess::decode(&process_raw).map_err(err)?;
    prior(pr, prev)?;
    if process != index {
        return Err(err("root coordinator process index mismatch"));
    }
    batch
        .compare(Family::State, &actor_key, Some(&actor_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &process_key, Some(&process_raw))
        .map_err(err)?;
    let clock_key = state::clock_key(g, scope).map_err(err)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (cr, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(cr, prev)?;
    let root_clock_key = state::clock_key(g, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let root_clock_raw = need(view, Family::State, &root_clock_key)?;
    let (rcr, root_floor) = state::decode_clock(&root_clock_raw).map_err(err)?;
    prior(rcr, prev)?;
    if cmd.observed_at < floor || cmd.observed_at < root_floor {
        return Ok(reject(Reject::ClockRegression));
    }
    batch
        .compare(Family::State, &root_clock_key, Some(&root_clock_raw))
        .map_err(err)?;
    let decision = crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope,
            operation: op,
            kind: ReceiptKind::CoordinatorMembership,
            intent_sha256: digest,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )?;
    match decision {
        AdmissionDecision::ExactReplay(OperationReceipt::CoordinatorMembership(r)) => {
            if r.absolute_deadline != intent.absolute_deadline || r.fence.identity != *identity {
                return Err(err("coordinator original receipt identity mismatch"));
            }
            return Ok(TypedResponse::CoordinatorMembership(r));
        }
        AdmissionDecision::ExactReplay(_) => {
            return Err(err("coordinator original receipt kind mismatch"))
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
        membership_limits,
        batch,
    )? {
        return Ok(TypedResponse::ArchiveUnavailable {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    }
    batch
        .compare(Family::State, &clock_key, Some(&clock_raw))
        .map_err(err)?;
    let budget_key = coordinator::registry_budget_key(g).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (br, mut budget) = CoordinatorRegistryBudget::decode(&budget_raw).map_err(err)?;
    prior(br, prev)?;
    batch
        .compare(Family::State, &budget_key, Some(&budget_raw))
        .map_err(err)?;
    let member_key = coordinator::member_key(g, &identity.coordinator_id).map_err(err)?;
    let member_raw = view.read(Family::State, &member_key).map_err(err)?;
    let current = member_raw
        .as_ref()
        .map(|raw| {
            let (mr, cell) = CoordinatorMembershipCell::decode(raw).map_err(err)?;
            prior(mr, prev)?;
            cell.require_clock_floor(floor).map_err(err)?;
            if cell.member.fence.identity.coordinator_id != identity.coordinator_id {
                return Err(err("coordinator member key mismatch"));
            }
            Ok(cell)
        })
        .transpose()?;
    let (current_cert_key, current_cert_raw, current_cert) =
        credential(view, g, intent.certificate_sha256, prev)?;
    let (actor_retired_key, actor_retired_raw, actor_retired) = tombstone(view, g, identity, prev)?;
    let same_process = current
        .as_ref()
        .is_some_and(|c| c.member.fence.identity == *identity);
    if same_process {
        let c = current
            .as_ref()
            .ok_or_else(|| err("coordinator current missing"))?;
        if c.enrollment.certificate_sha256 != intent.certificate_sha256
            || c.enrollment.enrollment_revision != ar
            || c.enrollment
                .require_current_credential(&route, intent.certificate_sha256)
                .is_err()
        {
            return Ok(reject(Reject::Fenced));
        }
        let Some(index) = &current_cert else {
            return Err(err("current coordinator credential missing"));
        };
        if c.member.lifecycle == CoordinatorLifecycle::Retired {
            if !index.retired
                || actor_retired.as_ref().is_none_or(|t| {
                    t.fence != c.member.fence || t.certificate_sha256 != intent.certificate_sha256
                })
            {
                return Err(err("retired coordinator closure missing"));
            }
            return Ok(reject(Reject::Fenced));
        }
        if index
            .require_current(c, &route, intent.certificate_sha256)
            .is_err()
            || actor_retired.is_some()
        {
            return Err(err(
                "current coordinator credential/tombstone closure mismatch",
            ));
        }
    } else if current_cert.is_some() || actor_retired.is_some() {
        return Ok(reject(Reject::Fenced));
    }
    let policy = CoordinatorPolicy {
        max_lease_ms: budget.max_lease_ms,
    };
    let now = cmd.observed_at;
    let planned = match &intent.action {
        Action::Register {
            registration,
            expected,
            lease_millis,
        } => coordinator::register(
            &route,
            current.as_ref().map(|c| &c.member),
            expected.as_ref(),
            registration.clone(),
            actor_retired.is_some(),
            now,
            *lease_millis,
            policy,
            revision,
        ),
        Action::Renew {
            expected,
            lease_millis,
        } => {
            let Some(c) = current.as_ref().filter(|_| same_process) else {
                return Ok(reject(Reject::Fenced));
            };
            coordinator::renew(&c.member, expected, now, *lease_millis, policy).map(|member| {
                coordinator::RegistrationPlan {
                    member,
                    displaced: None,
                }
            })
        }
        Action::BeginDrain { expected } => {
            let Some(c) = current.as_ref().filter(|_| same_process) else {
                return Ok(reject(Reject::Fenced));
            };
            coordinator::begin_drain(&c.member, expected, now).map(|member| {
                coordinator::RegistrationPlan {
                    member,
                    displaced: None,
                }
            })
        }
        Action::Retire { expected } => {
            let Some(c) = current.as_ref().filter(|_| same_process) else {
                return Ok(reject(Reject::Fenced));
            };
            coordinator::unregister(&c.member, expected, now).map(|member| {
                coordinator::RegistrationPlan {
                    member,
                    displaced: None,
                }
            })
        }
        Action::MarkReady { expected, baseline } => {
            let Some(c) = current.as_ref().filter(|c| {
                same_process && c.member.fence == *expected && c.member.expires_at > now
            }) else {
                return Ok(reject(Reject::Fenced));
            };
            let Some(selected) = selected_catalog(view, g, before, &route, now, batch)? else {
                return Ok(reject(Reject::StaleRoute));
            };
            let verified = match baseline.require_current(
                &c.member,
                expected,
                &route,
                &selected.route,
                g,
                selected.activation,
                before,
                &selected.watermark,
            ) {
                Ok(v) => v,
                Err(_) => return Ok(reject(Reject::BaselineSuperseded)),
            };
            let roster = crate::catalog::baseline::scan_current_catalogs(
                view,
                g,
                before,
                scan_bytes,
                |_, _| Ok(()),
            )?;
            if roster.count != baseline.catalog_count
                || roster.digest != baseline.catalog_roster_sha256
            {
                return Ok(reject(Reject::BaselineSuperseded));
            }
            coordinator::mark_ready(&c.member, expected, now, &verified).map(|member| {
                coordinator::RegistrationPlan {
                    member,
                    displaced: None,
                }
            })
        }
        Action::CommitInvalidation { expected, progress } => {
            let Some(c) = current.as_ref().filter(|c| {
                same_process && c.member.fence == *expected && c.member.expires_at > now
            }) else {
                return Ok(reject(Reject::Fenced));
            };
            let Some(selected) = selected_catalog(view, g, before, &route, now, batch)? else {
                return Ok(reject(Reject::StaleRoute));
            };
            let mark = match progress.require_current(
                &c.member,
                expected,
                &route,
                &selected.route,
                g,
                selected.activation,
                before,
                &selected.watermark,
            ) {
                Ok(v) => v,
                Err(_) => return Ok(reject(Reject::BaselineSuperseded)),
            };
            let events = crate::catalog::invalidation::scan_catalog_events(
                view,
                g,
                &selected.watermark,
                progress.from,
                progress.to,
                |_, _| Ok(()),
            )?;
            if events.count != progress.event_count || events.digest != progress.events_sha256 {
                return Ok(reject(Reject::BaselineSuperseded));
            }
            coordinator::update_invalidation(&c.member, expected, now, mark).map(|member| {
                coordinator::RegistrationPlan {
                    member,
                    displaced: None,
                }
            })
        }
    };
    let plan = match planned {
        Ok(p) => p,
        Err(_) => return Ok(reject(Reject::InvalidTransition)),
    };
    let member = plan.member;
    let mut writes = Vec::with_capacity(4);
    let mut member_count = budget.members;
    let mut retired_count = budget.retired;
    let mut credentials_count = budget.credentials;
    if current.is_none() {
        member_count = member_count
            .checked_add(1)
            .ok_or_else(|| err("coordinator member count overflow"))?;
    }
    let retiring = member.lifecycle == CoordinatorLifecycle::Retired;
    if plan.displaced.is_some() {
        let old = current
            .as_ref()
            .ok_or_else(|| err("coordinator displacement without current member"))?;
        let old_cert = old.enrollment.certificate_sha256;
        let (key, raw, index) = credential(view, g, old_cert, prev)?;
        let index = index.ok_or_else(|| err("displaced coordinator credential missing"))?;
        let (tkey, traw, tomb) = tombstone(view, g, &old.member.fence.identity, prev)?;
        if old.member.lifecycle == CoordinatorLifecycle::Retired {
            if !index.retired
                || index.fence != old.member.fence
                || tomb
                    .as_ref()
                    .is_none_or(|t| t.fence != old.member.fence || t.certificate_sha256 != old_cert)
            {
                return Err(err("displaced retired coordinator closure mismatch"));
            }
            batch
                .compare(Family::Auxiliary, &key, raw.as_deref())
                .map_err(err)?;
            batch
                .compare(Family::Auxiliary, &tkey, traw.as_deref())
                .map_err(err)?;
        } else {
            if index.require_current(old, &route, old_cert).is_err() || tomb.is_some() {
                return Err(err("displaced live coordinator closure mismatch"));
            }
            let retired = RetiredCoordinatorIdentity {
                fence: old.member.fence.clone(),
                certificate_sha256: old_cert,
                retired_revision: revision,
            };
            write(
                &mut writes,
                Family::Auxiliary,
                tkey,
                traw,
                retired.encode().map_err(err)?,
            )?;
            write(
                &mut writes,
                Family::Auxiliary,
                key,
                raw,
                CoordinatorCredentialIndex {
                    certificate_sha256: old_cert,
                    fence: old.member.fence.clone(),
                    retired: true,
                }
                .encode(revision)
                .map_err(err)?,
            )?;
            retired_count = retired_count
                .checked_add(1)
                .ok_or_else(|| err("coordinator retired count overflow"))?;
        }
    }
    if retiring {
        let retired = RetiredCoordinatorIdentity {
            fence: member.fence.clone(),
            certificate_sha256: intent.certificate_sha256,
            retired_revision: revision,
        };
        write(
            &mut writes,
            Family::Auxiliary,
            actor_retired_key,
            actor_retired_raw,
            retired.encode().map_err(err)?,
        )?;
        retired_count = retired_count
            .checked_add(1)
            .ok_or_else(|| err("coordinator retired count overflow"))?;
    } else {
        batch
            .compare(Family::Auxiliary, &actor_retired_key, None)
            .map_err(err)?;
    }
    if !same_process {
        credentials_count = credentials_count
            .checked_add(1)
            .ok_or_else(|| err("coordinator credential count overflow"))?;
    }
    write(
        &mut writes,
        Family::Auxiliary,
        current_cert_key,
        current_cert_raw,
        CoordinatorCredentialIndex {
            certificate_sha256: intent.certificate_sha256,
            fence: member.fence.clone(),
            retired: retiring,
        }
        .encode(revision)
        .map_err(err)?,
    )?;
    let cell = CoordinatorMembershipCell {
        member: member.clone(),
        enrollment: CoordinatorEnrollment {
            cluster_incarnation: route.cluster_incarnation.clone(),
            authority_epoch: route.authority_epoch,
            enrollment_revision: ar,
            certificate_sha256: intent.certificate_sha256,
        },
    };
    write(
        &mut writes,
        Family::State,
        member_key,
        member_raw,
        cell.encode(revision).map_err(err)?,
    )?;
    let mut bytes = budget.bytes;
    for w in &writes {
        if let Some(old) = &w.old {
            bytes = bytes
                .checked_sub(checked_len(&w.key, old)?)
                .ok_or_else(|| err("coordinator registry old bytes underflow"))?
        }
        bytes = bytes
            .checked_add(checked_len(&w.key, &w.new)?)
            .ok_or_else(|| err("coordinator registry new bytes overflow"))?;
        batch
            .compare(w.family, &w.key, w.old.as_deref())
            .map_err(err)?;
    }
    if member_count > budget.max_members
        || retired_count > budget.max_retired
        || credentials_count > budget.max_credentials
        || bytes > budget.max_bytes
    {
        return Ok(reject(Reject::Capacity));
    }
    budget.members = member_count;
    budget.retired = retired_count;
    budget.credentials = credentials_count;
    budget.bytes = bytes;
    budget.validate().map_err(err)?;
    let receipt = CoordinatorMembershipReceipt::from_member(
        op.clone(),
        digest,
        intent.absolute_deadline,
        revision,
        &member,
    )
    .map_err(err)?;
    let receipt_value = OperationReceipt::CoordinatorMembership(receipt.clone());
    let rb_key = state::receipt_budget_key(g, scope).map_err(err)?;
    let rb_raw = need(view, Family::State, &rb_key)?;
    let (rbr, rb) = ReceiptBudget::decode(&rb_raw).map_err(err)?;
    prior(rbr, prev)?;
    let amount = match state::operation_receipt_storage_bytes(
        scope,
        &receipt_value,
        rb.max_receipt_payload as usize,
    ) {
        Ok(n) => n,
        Err(meta_protocol::storage::CodecError::Bounds) => return Ok(reject(Reject::Capacity)),
        Err(e) => return Err(err(e)),
    };
    let Some(rb) = rb.admit_encoded_bytes(amount).map_err(err)? else {
        return Ok(TypedResponse::NotAdmitted {
            operation_id: op.clone(),
            intent_sha256: digest,
            applied_revision: revision,
        });
    };
    let rk = state::receipt_key(g, scope, op).map_err(err)?;
    batch
        .compare(Family::State, &rb_key, Some(&rb_raw))
        .map_err(err)?;
    batch.compare(Family::Auxiliary, &rk, None).map_err(err)?;
    for w in writes {
        batch.put(w.family, &w.key, &w.new).map_err(err)?;
    }
    batch
        .put(
            Family::State,
            &budget_key,
            &budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::State, &rb_key, &rb.encode(revision).map_err(err)?)
        .map_err(err)?;
    batch
        .put(
            Family::Auxiliary,
            &rk,
            &receipt_value
                .encode(rb.max_receipt_payload as usize)
                .map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(now, revision).map_err(err)?,
        )
        .map_err(err)?;
    Ok(TypedResponse::CoordinatorMembership(receipt))
}

struct SelectedCatalog {
    route: meta_protocol::command::MetaScopeRoute,
    activation: u64,
    watermark: meta_protocol::watch::WatchWatermark,
}
fn selected_catalog(
    view: &ReadView<'_>,
    g: u64,
    previous: PersistedLogId,
    registry: &meta_protocol::command::MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
    batch: &mut AtomicBatch,
) -> io::Result<Option<SelectedCatalog>> {
    use meta_protocol::{
        root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        source::budget::{self, SourceDomainBudget},
        watch::{self, WatchWatermark},
    };
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let directory_key = directory::scope_key(g, scope).map_err(err)?;
    let Some(directory_raw) = view.read(Family::State, &directory_key).map_err(err)? else {
        return Ok(None);
    };
    let directory = ScopeRoute::decode(&directory_raw).map_err(err)?;
    prior(directory.directory_revision, previous.index)?;
    let route = directory.binding().map_err(err)?;
    if !directory.permits_ordinary(&route).map_err(err)?
        || route.group_id != registry.group_id
        || route.cluster_incarnation != registry.cluster_incarnation
    {
        return Ok(None);
    }
    if !crate::root::admin::scope_qualified(view, g, &directory, previous, batch)? {
        return Ok(None);
    }
    let route_key = state::route_key(g, scope).map_err(err)?;
    let route_raw = need(view, Family::State, &route_key)?;
    let (rr, physical, activation) = state::decode_route(&route_raw).map_err(err)?;
    prior(rr, previous.index)?;
    if physical != route {
        return Err(err("selected catalog physical route mismatch"));
    }
    let clock_key = state::clock_key(g, scope).map_err(err)?;
    let clock_raw = need(view, Family::State, &clock_key)?;
    let (cr, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(cr, previous.index)?;
    if now < floor {
        return Ok(None);
    }
    let wm_key = watch::watermark_key(g, scope).map_err(err)?;
    let wm_raw = need(view, Family::State, &wm_key)?;
    let watermark = WatchWatermark::decode(&wm_raw).map_err(err)?;
    watermark.require_applied(previous).map_err(err)?;
    let budget_key = budget::source_domain_budget_key(g).map_err(err)?;
    let budget_raw = need(view, Family::State, &budget_key)?;
    let (br, _) = SourceDomainBudget::decode(&budget_raw).map_err(err)?;
    prior(br, previous.index)?;
    use meta_protocol::{
        source::policy::{source_scope_policy_key, SourceScopePolicy},
        source::qualification::{
            catalog_config_qualification_key, InstallCatalogConfigQualification,
        },
    };
    let policy_key = source_scope_policy_key(g).map_err(err)?;
    let policy_raw = need(view, Family::State, &policy_key)?;
    let (pr, policy) = SourceScopePolicy::decode(&policy_raw).map_err(err)?;
    prior(pr, previous.index)?;
    let config_key = catalog_config_qualification_key(g).map_err(err)?;
    let config_raw = need(view, Family::State, &config_key)?;
    let (qr, config) = InstallCatalogConfigQualification::decode(&config_raw).map_err(err)?;
    prior(qr, previous.index)?;
    if qr < pr || config.require_policy(&policy).is_err() {
        return Err(err("active catalog config qualification mismatch"));
    }
    batch
        .compare(Family::State, &policy_key, Some(&policy_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &config_key, Some(&config_raw))
        .map_err(err)?;
    for (k, v) in [
        (directory_key.as_slice(), directory_raw.as_slice()),
        (route_key.as_slice(), route_raw.as_slice()),
        (clock_key.as_slice(), clock_raw.as_slice()),
        (wm_key.as_slice(), wm_raw.as_slice()),
        (budget_key.as_slice(), budget_raw.as_slice()),
    ] {
        batch.compare(Family::State, k, Some(v)).map_err(err)?
    }
    Ok(Some(SelectedCatalog {
        route,
        activation,
        watermark,
    }))
}
