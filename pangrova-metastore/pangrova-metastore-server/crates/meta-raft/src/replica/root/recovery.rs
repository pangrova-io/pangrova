//! Actual root-only initial recovery acknowledgement. The authenticated peer
//! requests evidence of this original voter's LOCAL applied grant, not a
//! linearizable read of a remote leader or permission to publish a snapshot.
//! Provider I/O occurs outside the serialized state gate; every selected
//! authority fact is independently rechecked afterward.
use crate::replica::{
    apply::{Inner, Selected},
    read::deadline::ReadDeadline,
    read::TrustedReadClock,
    RootRecoveryAuthority, SnapshotArchiveSession, SnapshotGrantIdentity,
};
use crate::ActualRaft;
use crate::{
    codec::log_from_library,
    peer::{PeerRole, VerifiedPeer},
};
use meta_common::digest::sha256 as sha;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    receipt::archive::{
        backup::proof::VerifiedBackupCoverage, index::coverage::OriginalCoverageReader,
        retention::ArchiveRetentionPolicy, snapshot, transfer::ArchiveActor, ArchiveRoot,
    },
    root::directory::{self, DirectoryBudget, GroupDescriptor, ROOT_DIRECTORY_SCOPE},
    root::genesis::{self, RootGenesisCommitment, RootGenesisHistory, RootGenesisRecoveryAck},
    scope::recovery::slots::{RecoveryGrantSlots, RecoveryRoleSlots, RecoveryVersionUse},
    snapshot::role,
    snapshot::{read_snapshot, SnapshotFamily, SnapshotLimits, SnapshotManifest},
    state::{self, AnchorState, GroupPlacementIdentity, RelativeValue},
    storage::{CodecError, MembershipLimits, PersistedLogId},
};
use meta_storage::{Family, ReadView};
use std::{
    io::{self, Read, Seek, SeekFrom},
    sync::Arc,
};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn require_clock(
    clock: &dyn TrustedReadClock,
    deadline: ReadDeadline,
    prior: Option<InstantValue>,
) -> io::Result<InstantValue> {
    let now = clock.now()?;
    if now.nano % 1000 != 0 {
        return Err(err("unqualified root recovery clock"));
    }
    deadline
        .check(now, prior)
        .map_err(|_| err("root recovery absolute deadline or clock regression"))?;
    Ok(now)
}
fn need(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
    view.read(family, key)
        .map_err(err)?
        .ok_or_else(|| err("original root recovery state absent"))
}
fn prior(revision: u64, applied: PersistedLogId) -> io::Result<()> {
    if revision == 0 || revision > applied.index {
        return Err(err("root recovery record beyond applied boundary"));
    }
    Ok(())
}

/// An owned, bounded version-specific original provider reader. Every range
/// operation uses the same session/deadline, never latest or raw caller URI.
pub trait RootRecoveryBackupReader: Read + Seek + Send {}
impl<T: Read + Seek + Send> RootRecoveryBackupReader for T {}
/// Special capability of the SAME fixed RootRecoveryAuthority session,
/// with original exact immutable recovery capture read and COMPLIANCE checks.
/// No generic provider credentials, permission fallback, or caller booleans.
pub trait RootRecoveryArchiveSession: SnapshotArchiveSession + OriginalCoverageReader {
    fn read_backup_manifest(&mut self, object: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError>;
    fn fixed_retention_backup(
        &mut self,
        object: &ImmutableObjectRef,
        required: InstantValue,
    ) -> Result<meta_protocol::receipt::archive::safety::FixedRetentionEvidence, CodecError>;
    fn open_exact_backup(
        &mut self,
        object: &ImmutableObjectRef,
        max_total_read_bytes: u64,
        deadline: ReadDeadline,
    ) -> io::Result<Box<dyn RootRecoveryBackupReader>>;
}
/// Actual local host TLS identity; only the service supplies verified own
/// certificate digest/process, never a peer-controlled request field.
#[derive(Clone, Debug)]
pub struct LocalRootRecoveryIdentity {
    pub process_incarnation: Vec<u8>,
    pub certificate_sha256: [u8; 32],
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct GrantFact {
    identity: SnapshotGrantIdentity,
    issued: PersistedLogId,
    target: GroupPlacementIdentity,
}
#[derive(Clone, Debug)]
pub(in crate::replica) struct RootCaptureFacts {
    pub(in crate::replica) route: MetaScopeRoute,
    pub(in crate::replica) actor: ArchiveActor,
    pub(in crate::replica) role_sha256: [u8; 32],
    pub(in crate::replica) applied: PersistedLogId,
    pub(in crate::replica) capture_log: PersistedLogId,
    pub(in crate::replica) expires_at: InstantValue,
    pub(in crate::replica) observed_at: InstantValue,
    pub(in crate::replica) ready_at: PersistedLogId,
    history_sha: [u8; 32],
    pub(in crate::replica) group: GroupDescriptor,
    root: ArchiveRoot,
    pub(in crate::replica) credential: [u8; 32],
    pub(in crate::replica) completed:
        Option<meta_protocol::receipt::archive::backup::CompletedRootBackup>,
    scope_grants: Vec<GrantFact>,
    pub(in crate::replica) purpose: meta_protocol::receipt::archive::backup::BackupPurpose,
    group_recovery: Option<meta_state_machine::scope::recovery::SelectedRecoveryRoster>,
    advance_recovery: Option<meta_state_machine::recovery::floor::SelectedFloorAdvanceRoster>,
    pub(in crate::replica) floor_roster:
        Option<meta_state_machine::scope::recovery::SelectedFloorRoster>,
    max_receipt: usize,
    max_anchors: usize,
    verify_max_receipt: usize,
    verify_max_anchors: usize,
    pub(in crate::replica) required_horizon: InstantValue,
    pub(in crate::replica) archive_root_sha256: [u8; 32],
    pub(in crate::replica) policy_sha256: [u8; 32],
    max_archive_object: u64,
    max_leaf: usize,
    pub(in crate::replica) floor: Option<meta_protocol::group::floor::GroupRecoveryFloor>,
    pub(in crate::replica) transfer:
        meta_protocol::receipt::archive::transfer::ArchiveTransferState,
    pub(in crate::replica) backup: meta_protocol::receipt::archive::backup::RootBackupTransfer,
}
impl RootCaptureFacts {
    /// Current ordinary holder may expire after this operation. The next
    /// published floor is authorized by its actual independently selected
    /// promoted all-voter roster, never a synthetic extension of the old
    /// ordinary role. Initial root uses the original exact current grants.
    pub(in crate::replica) fn next_floor_authorization_until(&self) -> InstantValue {
        if let Some(r) = &self.advance_recovery {
            r.roster.minimum_expiry
        } else if let Some(r) = &self.group_recovery {
            r.roster.minimum_expiry
        } else {
            self.expires_at
        }
    }
    pub(in crate::replica) fn same_authority(&self, next: &Self) -> bool {
        self.route == next.route
            && self.actor == next.actor
            && self.role_sha256 == next.role_sha256
            && self.credential == next.credential
            && self.ready_at == next.ready_at
            && self.history_sha == next.history_sha
            && self.group == next.group
            && self.root == next.root
            && self.archive_root_sha256 == next.archive_root_sha256
            && self.policy_sha256 == next.policy_sha256
            && self.max_archive_object == next.max_archive_object
            && self.max_leaf == next.max_leaf
            && self.max_receipt == next.max_receipt
            && self.max_anchors == next.max_anchors
            && self.verify_max_receipt == next.verify_max_receipt
            && self.verify_max_anchors == next.verify_max_anchors
            && self.completed == next.completed
            && self.transfer == next.transfer
            && self.backup == next.backup
            && self.floor == next.floor
            && self.scope_grants == next.scope_grants
            && self.purpose == next.purpose
            && self.capture_log == next.capture_log
            && match (&self.floor_roster, &next.floor_roster) {
                (None, None) => true,
                (Some(a), Some(b)) => a.routes == b.routes && a.grants == b.grants,
                _ => false,
            }
            && match (&self.group_recovery, &next.group_recovery) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    a.roster == b.roster && a.scopes == b.scopes && a.grants == b.grants
                }
                _ => false,
            }
            && match (&self.advance_recovery, &next.advance_recovery) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    a.roster == b.roster && a.scopes == b.scopes && a.grants == b.grants
                }
                _ => false,
            }
            && self.applied.at_or_before(next.applied)
            && self.observed_at <= next.observed_at
    }
    pub(in crate::replica) fn can_continue_original_capture(
        &self,
        attempt: &meta_protocol::receipt::archive::backup::RootBackupAttempt,
    ) -> bool {
        let authority = meta_protocol::receipt::archive::transfer::ArchiveAuthority {
            actor: self.actor.clone(),
            credential_sha256: self.credential,
            scoped_role_sha256: self.role_sha256,
        };
        attempt.holder == authority
            && self.purpose == attempt.capture.purpose
            && self
                .scope_grants
                .iter()
                .all(|g| g.issued.at_or_before(attempt.capture.applied))
            && self.required_horizon <= attempt.capture.required_through
            && match &self.purpose {
                meta_protocol::receipt::archive::backup::BackupPurpose::InitialRoot => true,
                meta_protocol::receipt::archive::backup::BackupPurpose::ScopeRecovery(p) => self
                    .group_recovery
                    .as_ref()
                    .is_some_and(|r| r.roster.purpose == *p),
                meta_protocol::receipt::archive::backup::BackupPurpose::FloorAdvance(p) => self
                    .advance_recovery
                    .as_ref()
                    .is_some_and(|r| r.roster.purpose == *p),
            }
    }
    pub(in crate::replica) fn captured_archive(
        &self,
    ) -> io::Result<&meta_protocol::receipt::archive::roster::CapturedArchiveRoster> {
        if let Some(f) = &self.floor {
            return Ok(&f.captured_archive);
        }
        if let Some(a) = &self.backup.attempt {
            if a.capture.applied == self.capture_log && a.capture.purpose == self.purpose {
                return Ok(&a.captured_archive);
            }
        }
        if let Some(c) = &self.completed {
            if c.proof.applied() == self.capture_log && c.purpose == self.purpose {
                return Ok(&c.captured_archive);
            }
        }
        Err(err("exact original captured archive roster not selected"))
    }
    pub(in crate::replica) fn verification_limits(&self) -> (usize, usize) {
        (self.verify_max_receipt, self.verify_max_anchors)
    }
    pub(in crate::replica) fn archive_limits(
        &self,
    ) -> meta_protocol::receipt::archive::ArchiveLimits {
        meta_protocol::receipt::archive::ArchiveLimits {
            max_object_bytes: self.max_archive_object,
            max_receipt_payload: self.max_receipt,
            max_roster_anchors: self.max_anchors,
            max_leaf_bytes: self.max_leaf,
        }
    }
    pub(in crate::replica) fn local_grant_identities(
        &self,
        placement: &GroupPlacementIdentity,
    ) -> io::Result<Vec<SnapshotGrantIdentity>> {
        let out: Vec<_> = self
            .scope_grants
            .iter()
            .filter(|v| &v.target == placement)
            .map(|v| v.identity.clone())
            .collect();
        if out.is_empty() {
            return Err(err("local original recovery grant roster absent"));
        }
        Ok(out)
    }
    fn grant(&self, placement: &GroupPlacementIdentity) -> io::Result<&GrantFact> {
        self.scope_grants
            .iter()
            .find(|v| &v.target == placement && v.identity.route.scope_id == ROOT_DIRECTORY_SCOPE)
            .ok_or_else(|| err("local original recovery grant not present"))
    }
}

/// Capture authority used by the sole SnapshotOwner's Ready/unreleased backup
/// capture. All original voter grants must already be applied and cover the
/// exact captured full LogId; no snapshot selector write occurs here.
pub(in crate::replica) fn read_root_capture_authority(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    placement: &GroupPlacementIdentity,
    credential: [u8; 32],
    now: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<RootCaptureFacts> {
    read_root_authority(
        inner,
        view,
        selected,
        placement,
        credential,
        now,
        membership_limits,
        None,
        None,
        false,
        false,
    )
}
/// Same selected root/grant/role/clock owner for original preview and
/// provider verify, with an exact explicitly selected active sequence only.
/// In no case is this a provider admission or authority for physical PUT.
pub(in crate::replica) fn read_root_backup_authority(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    placement: &GroupPlacementIdentity,
    credential: [u8; 32],
    now: InstantValue,
    membership_limits: MembershipLimits,
    target: PersistedLogId,
    expected_sequence: Option<u64>,
) -> io::Result<RootCaptureFacts> {
    read_root_authority(
        inner,
        view,
        selected,
        placement,
        credential,
        now,
        membership_limits,
        Some(target),
        expected_sequence,
        false,
        false,
    )
}
/// Read-only rehydration of the exact currently committed recoverable floor.
/// A newer grant can authorize reading this exact immutable prior artifact
/// under the CURRENT selected cut, but never authorizes installing its older
/// FSM state or rolling back current role/grant records.
pub(in crate::replica) fn read_released_floor_authority(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    placement: &GroupPlacementIdentity,
    credential: [u8; 32],
    now: InstantValue,
    membership_limits: MembershipLimits,
) -> io::Result<RootCaptureFacts> {
    read_root_authority(
        inner,
        view,
        selected,
        placement,
        credential,
        now,
        membership_limits,
        None,
        None,
        true,
        false,
    )
}
pub(in crate::replica) fn read_known_ack_recovery_authority(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    placement: &GroupPlacementIdentity,
    credential: [u8; 32],
    now: InstantValue,
    membership_limits: MembershipLimits,
    target: PersistedLogId,
    sequence: u64,
) -> io::Result<RootCaptureFacts> {
    read_root_authority(
        inner,
        view,
        selected,
        placement,
        credential,
        now,
        membership_limits,
        Some(target),
        Some(sequence),
        false,
        true,
    )
}
fn read_root_authority(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    placement: &GroupPlacementIdentity,
    credential: [u8; 32],
    now: InstantValue,
    membership_limits: MembershipLimits,
    target: Option<PersistedLogId>,
    expected_sequence: Option<u64>,
    released_floor: bool,
    known_ack_recovery: bool,
) -> io::Result<RootCaptureFacts> {
    inner
        .db
        .require_identity(&crate::replica::physical_identity(placement)?)
        .map_err(err)?;
    let actual = inner.entry_limits.membership;
    if (
        membership_limits.max_configs,
        membership_limits.max_voters_per_config,
        membership_limits.max_nodes,
        membership_limits.max_endpoint_bytes,
        membership_limits.max_payload_bytes,
    ) != (
        actual.max_configs,
        actual.max_voters_per_config,
        actual.max_nodes,
        actual.max_endpoint_bytes,
        actual.max_payload_bytes,
    ) {
        return Err(err(
            "root recovery membership bounds differ from actual owner",
        ));
    }
    let applied = selected
        .applied
        .0
        .as_ref()
        .map(log_from_library)
        .ok_or_else(|| err("root recovery has no local applied state"))?;
    let target = target.unwrap_or(applied);
    let marker =
        RootGenesisCommitment::decode(&need(view, Family::HardState, genesis::ROOT_GENESIS_KEY)?)
            .map_err(err)?;
    let ready = marker
        .ready
        .as_ref()
        .ok_or_else(|| err("root Ready not applied locally"))?;
    if (released_floor && marker.retention_released.is_none())
        || !ready.ready_at.at_or_before(applied)
        || !ready.ready_at.at_or_before(target)
    {
        return Err(err("root recovery not in original Ready/unreleased stage"));
    }
    let history_raw = need(
        view,
        Family::State,
        &genesis::root_genesis_history_key(selected.generation).map_err(err)?,
    )?;
    let history = RootGenesisHistory::decode(&history_raw).map_err(err)?;
    history.require_applied(applied).map_err(err)?;
    if history.marker != marker {
        return Err(err("root recovery local marker/history differ"));
    }
    let original = genesis::RootGenesisBody::decode(&history.canonical_genesis).map_err(err)?;
    let scope = ROOT_DIRECTORY_SCOPE;
    let (r, route, _) = state::decode_route(&need(
        view,
        Family::State,
        &state::route_key(selected.generation, scope).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, applied)?;
    if route.scope_id != scope
        || route.group_id != placement.group_id
        || route.cluster_incarnation != placement.cluster_incarnation
    {
        return Err(err("root recovery local route mismatch"));
    }
    let (r, clock_floor) = state::decode_clock(&need(
        view,
        Family::State,
        &state::clock_key(selected.generation, scope).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, applied)?;
    let (r, budget) = DirectoryBudget::decode(&need(
        view,
        Family::State,
        &directory::directory_budget_key(selected.generation).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, applied)?;
    let later_capture = !released_floor && marker.retention_released.is_some();
    if !released_floor
        && (budget.transfers != 0
            || if later_capture {
                budget.groups == 0 || budget.scopes == 0
            } else {
                budget.groups != 1 || budget.scopes != 1
            })
    {
        return Err(err("root recovery exact selected scope roster unavailable"));
    }
    let role_raw = need(
        view,
        Family::State,
        &role::role_key(selected.generation, scope).map_err(err)?,
    )?;
    let role_cell = RecoveryRoleSlots::decode(&role_raw).map_err(err)?;
    let role = &if role_cell.ordinary.is_some() {
        role_cell.root_ordinary().map_err(err)?
    } else {
        role_cell
            .current
            .as_ref()
            .filter(|r| r.usage == RecoveryVersionUse::Ordinary)
            .ok_or_else(|| err("root ordinary role absent"))?
    }
    .record;
    let (r, anchor) = AnchorState::decode(&need(
        view,
        Family::State,
        &state::anchor_key(selected.generation, scope, &role.actor.execution_id).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, applied)?;
    let mut preimages = meta_state_machine::snapshot::AdminPreimages::default();
    let Some((role, role_sha256, facts)) = meta_state_machine::snapshot::require_current_admin(
        view,
        selected.generation,
        &route,
        &role.actor,
        &anchor,
        credential,
        role::INSTALL | role::RETENTION,
        applied,
        membership_limits,
        clock_floor,
        now,
        &mut preimages,
    )?
    else {
        return Err(err("original root recovery current local role unavailable"));
    };
    if (!released_floor && !later_capture && facts.group != original.group)
        || facts
            .group
            .require_current_membership(
                &crate::codec::stored_from_library(&selected.applied.1),
                applied,
            )
            .is_err()
        || facts.root.stable_scope_id != scope
        || !facts.root.permits_ordinary(&route).map_err(err)?
    {
        return Err(err(
            "initial root recovery membership or route changed before release",
        ));
    }
    let mut expires_at = role.expires_at.min(anchor.anchor.expires_at);
    let mut scope_grants = Vec::new();
    let authority = meta_protocol::receipt::archive::transfer::ArchiveAuthority {
        actor: role.actor.clone(),
        credential_sha256: credential,
        scoped_role_sha256: role_sha256,
    };
    let mut grant_rows = Vec::new();
    let mut group_recovery = None;
    let mut advance_recovery = None;
    let mut floor_roster = None;
    let mut selected_floor = None;
    let mut purpose = meta_protocol::receipt::archive::backup::BackupPurpose::InitialRoot;
    if later_capture {
        use meta_protocol::group::floor::advance::GroupRecoveryPending;
        let pending_raw = need(
            view,
            Family::State,
            &meta_protocol::root::scope::scope_recovery_pending_key(selected.generation)
                .map_err(err)?,
        )?;
        let old_raw = need(
            view,
            Family::State,
            &meta_protocol::group::floor::group_recovery_floor_key(selected.generation)
                .map_err(err)?,
        )?;
        let old = meta_protocol::group::floor::GroupRecoveryFloor::decode(&old_raw).map_err(err)?;
        old.require_applied(applied).map_err(err)?;
        match GroupRecoveryPending::decode(&pending_raw).map_err(err)? {
            GroupRecoveryPending::ScopeProvision(pending) => {
                let selected_roster =
                    meta_state_machine::scope::recovery::read_group_recovery_roster(
                        view,
                        selected.generation,
                        applied,
                        &pending,
                        &facts.group,
                        &route,
                        &old,
                        target,
                        now,
                        clock_floor,
                        membership_limits,
                    )?
                    .ok_or_else(|| err("actual complete pending recovery roster unavailable"))?;
                purpose = meta_protocol::receipt::archive::backup::BackupPurpose::ScopeRecovery(
                    selected_roster.roster.purpose.clone(),
                );
                expires_at = expires_at.min(selected_roster.roster.minimum_expiry);
                for g in &selected_roster.grants {
                    scope_grants.push(GrantFact {
                        identity: SnapshotGrantIdentity {
                            route: g.route.clone(),
                            actor: g.actor.clone(),
                            credential_sha256: g.credential,
                            revision: g.revision,
                            sha256: g.sha256,
                        },
                        issued: g.issued,
                        target: g.target.clone(),
                    });
                }
                group_recovery = Some(selected_roster);
            }
            GroupRecoveryPending::FloorAdvance(pending) => {
                let group_raw = need(
                    view,
                    Family::State,
                    &directory::group_key(selected.generation, &facts.group.group_id)
                        .map_err(err)?,
                )?;
                let selected_roster =
                    meta_state_machine::recovery::floor::read_floor_advance_roster(
                        view,
                        selected.generation,
                        applied,
                        &pending,
                        &pending_raw,
                        &facts.group,
                        &group_raw,
                        &route,
                        &old,
                        &old_raw,
                        target,
                        now,
                    )?
                    .ok_or_else(|| {
                        err("actual complete maintenance recovery roster unavailable")
                    })?;
                purpose = meta_protocol::receipt::archive::backup::BackupPurpose::FloorAdvance(
                    selected_roster.roster.purpose.clone(),
                );
                expires_at = expires_at.min(selected_roster.roster.minimum_expiry);
                for g in &selected_roster.grants {
                    scope_grants.push(GrantFact {
                        identity: SnapshotGrantIdentity {
                            route: g.route.clone(),
                            actor: g.actor.clone(),
                            credential_sha256: g.credential,
                            revision: g.revision,
                            sha256: g.sha256,
                        },
                        issued: g.issued,
                        target: g.target.clone(),
                    });
                }
                advance_recovery = Some(selected_roster);
            }
        }
    } else if released_floor {
        let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&need(
            view,
            Family::State,
            &meta_protocol::group::floor::group_recovery_floor_key(selected.generation)
                .map_err(err)?,
        )?)
        .map_err(err)?;
        floor.require_applied(applied).map_err(err)?;
        let release = marker
            .retention_released
            .as_ref()
            .ok_or_else(|| err("root retention release absent"))?;
        let initial = genesis::RootGenesisRetentionProof::decode(
            history
                .canonical_release
                .as_deref()
                .ok_or_else(|| err("root original release proof absent"))?,
        )
        .map_err(err)?;
        if !release.released_at.at_or_before(floor.recorded_at) {
            return Err(err(
                "released recovery floor precedes original root release",
            ));
        }
        match (&floor.qualification_scope, &floor.advanced_from) {
            (None, None) => {
                if floor.recorded_at != release.released_at
                    || floor.proof_sha256 != release.proof_sha256
                    || floor.backup != initial.backup
                    || floor.retained_through
                        != initial.backup.minimum_retained_through().min(
                            initial
                                .acks
                                .iter()
                                .map(|a| a.retained_through)
                                .min()
                                .ok_or_else(|| err("empty original voter proof"))?,
                        )
                {
                    return Err(err(
                        "initial root floor differs from exact original release",
                    ));
                }
            }
            (Some(scope), None) => {
                let q =
                    meta_protocol::scope::recovery::release::ScopeRecoveryQualified::decode(&need(
                        view,
                        Family::State,
                        &meta_protocol::scope::recovery::release::scope_recovery_qualified_key(
                            selected.generation,
                            scope,
                        )
                        .map_err(err)?,
                    )?)
                    .map_err(err)?;
                floor.require_qualification(&q).map_err(err)?;
                let r = directory::ScopeRoute::decode(&need(
                    view,
                    Family::State,
                    &directory::scope_key(selected.generation, scope).map_err(err)?,
                )?)
                .map_err(err)?;
                q.require_route(&r, applied).map_err(err)?;
            }
            (None, Some(origin)) => {
                if !release.released_at.at_or_before(origin.prior.recorded_at)
                    || !initial.backup.applied().at_or_before(origin.prior.floor)
                    || origin.prior.floor.index >= floor.floor().index
                {
                    return Err(err(
                        "maintenance floor differs from original release lineage",
                    ));
                }
            }
            _ => return Err(err("ambiguous current floor lineage")),
        }
        let selected_roster = meta_state_machine::scope::recovery::read_current_floor_roster(
            view,
            selected.generation,
            applied,
            &facts.group,
            &route,
            &floor,
            now,
            membership_limits,
        )?
        .ok_or_else(|| err("actual current proven floor complete grant roster unavailable"))?;
        if !floor
            .captured_archive
            .scopes
            .iter()
            .map(|s| &s.route)
            .eq(selected_roster.routes.iter())
        {
            return Err(err(
                "current floor captured scope roster differs from qualified authority",
            ));
        }
        expires_at = expires_at
            .min(selected_roster.minimum_expiry)
            .min(floor.effective_deadline());
        for g in &selected_roster.grants {
            scope_grants.push(GrantFact {
                identity: SnapshotGrantIdentity {
                    route: g.route.clone(),
                    actor: g.actor.clone(),
                    credential_sha256: g.credential,
                    revision: g.revision,
                    sha256: g.sha256,
                },
                issued: g.issued,
                target: g.target.clone(),
            });
        }
        floor_roster = Some(selected_roster);
        selected_floor = Some(floor);
    } else {
        let grants_ok = if released_floor || known_ack_recovery {
            meta_state_machine::root::backup::require_floor_read_grants(
                view,
                selected.generation,
                applied,
                &route,
                now,
                clock_floor,
                &authority,
                &anchor,
                &role,
                &facts,
                ready.ready_at,
                target,
                &mut grant_rows,
            )?
        } else {
            meta_state_machine::root::backup::require_capture_grants(
                view,
                selected.generation,
                applied,
                &route,
                now,
                clock_floor,
                &authority,
                &anchor,
                &role,
                &facts,
                ready.ready_at,
                target,
                &mut grant_rows,
            )?
        };
        if !grants_ok {
            return Err(err(
                "root recovery exact current all-voter grant unavailable",
            ));
        }
        for ((_, raw), member) in grant_rows
            .into_iter()
            .zip(facts.group.replica_nodes.iter().filter(|n| n.voter))
        {
            let cell = RecoveryGrantSlots::decode(&raw).map_err(err)?;
            let version = cell
                .current
                .as_ref()
                .ok_or_else(|| err("root selected grant absent"))?;
            let grant = &version.record;
            expires_at = expires_at.min(grant.expires_at);
            scope_grants.push(GrantFact {
                identity: SnapshotGrantIdentity {
                    route: route.clone(),
                    actor: role.actor.clone(),
                    credential_sha256: credential,
                    revision: grant.last_change_log.index,
                    sha256: version.record_sha256().map_err(err)?,
                },
                issued: grant.issued_log,
                target: member.placement.clone(),
            });
        }
    }
    let (r, budget) = state::ReceiptBudget::decode(&need(
        view,
        Family::State,
        &state::receipt_budget_key(selected.generation, scope).map_err(err)?,
    )?)
    .map_err(err)?;
    prior(r, applied)?;
    inner.apply_limits.require_committed_budget(&budget)?;
    let policy_raw = need(
        view,
        Family::State,
        &state::archive_retention_key(selected.generation, scope).map_err(err)?,
    )?;
    let (r, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    prior(r, applied)?;
    if policy.scope_id != scope {
        return Err(err("root recovery archive policy scope mismatch"));
    }
    let limits = policy.limits(&budget).map_err(err)?;
    let (r, root) = ArchiveRoot::decode(
        &need(
            view,
            Family::State,
            &state::archive_root_key(selected.generation, scope).map_err(err)?,
        )?,
        limits,
    )
    .map_err(err)?;
    prior(r, applied)?;
    if root.scope_id != scope {
        return Err(err("root recovery archive root scope mismatch"));
    }
    let archive_root_sha256 = root.commitment(limits).map_err(err)?;
    let policy_sha256 = sha(&policy_raw);
    let (r, transfer) = meta_protocol::receipt::archive::transfer::ArchiveTransferState::decode(
        &need(
            view,
            Family::State,
            &state::archive_transfer_key(selected.generation, scope).map_err(err)?,
        )?,
        limits.max_object_bytes,
    )
    .map_err(err)?;
    prior(r, applied)?;
    if transfer.scope_id != scope
        || transfer.cluster_incarnation != route.cluster_incarnation
        || (!released_floor
            && match expected_sequence {
                None => !transfer.active.is_idle(),
                Some(seq) => transfer.active.backup_sequence() != Some(seq),
            })
    {
        return Err(err("root recovery original archive transfer unresolved"));
    }
    let key = meta_protocol::receipt::archive::backup::root_backup_key(selected.generation)
        .map_err(err)?;
    let (r, backup) = meta_protocol::receipt::archive::backup::RootBackupTransfer::decode(&need(
        view,
        Family::State,
        &key,
    )?)
    .map_err(err)?;
    prior(r, applied)?;
    backup.require_owner(&transfer).map_err(err)?;
    backup.require_applied(r, applied).map_err(err)?;
    if let Some(a) = &backup.attempt {
        a.capture
            .require_manifest(
                &a.canonical_manifest,
                inner.snapshot_limits,
                &route.cluster_incarnation,
                &route.group_id,
            )
            .map_err(err)?;
    }
    if backup
        .completed
        .as_ref()
        .is_some_and(|b| !b.completed_at.at_or_before(applied))
    {
        return Err(err("original root backup completion not durable"));
    }
    if !released_floor {
        match (expected_sequence, backup.attempt.as_ref()) {
            (None, None) => (),
            (Some(sequence), Some(attempt))
                if attempt.sequence == sequence
                    && attempt.capture.applied == target
                    && (known_ack_recovery
                        || attempt.holder == authority && attempt.capture.purpose == purpose) =>
            {
                ()
            }
            _ => {
                return Err(err(
                    "original root backup attempt is not exact current holder/capture",
                ))
            }
        }
    }
    if known_ack_recovery {
        let a = backup
            .attempt
            .as_ref()
            .ok_or_else(|| err("original known ACK recovery attempt absent"))?;
        purpose = a.capture.purpose.clone();
    }
    let completed = backup.completed.clone();
    if !released_floor
        && completed
            .as_ref()
            .is_some_and(|c| c.proof.applied() == target && c.purpose != purpose)
    {
        return Err(err("selected completed backup purpose mismatch"));
    }
    let required_horizon = if released_floor {
        selected_floor
            .as_ref()
            .ok_or_else(|| err("actual released floor absent"))?
            .minimum_retained_through()
    } else {
        policy
            .required_archive_horizon(now)
            .map_err(err)?
            .max(group_recovery.as_ref().map_or(now, |r| r.required_horizon))
            .max(
                advance_recovery
                    .as_ref()
                    .map_or(now, |r| r.required_horizon),
            )
    };
    let floor = selected_floor;

    Ok(RootCaptureFacts {
        route,
        actor: role.actor,
        role_sha256,
        applied,
        capture_log: target,
        expires_at,
        observed_at: now,
        ready_at: ready.ready_at,
        history_sha: sha(&history_raw),
        group: facts.group,
        root,
        credential,
        completed,
        scope_grants,
        purpose,
        group_recovery,
        advance_recovery,
        floor_roster,
        max_receipt: budget.max_receipt_payload as usize,
        max_anchors: budget.max_roster_anchors as usize,
        verify_max_receipt: inner.apply_limits.max_receipt_bytes,
        verify_max_anchors: inner.apply_limits.max_anchors,
        required_horizon,
        archive_root_sha256,
        policy_sha256,
        max_archive_object: limits.max_object_bytes,
        max_leaf: limits.max_leaf_bytes,
        floor,
        transfer,
        backup,
    })
}
fn require_peer(
    facts: &RootCaptureFacts,
    placement: &GroupPlacementIdentity,
    local: &LocalRootRecoveryIdentity,
    peer: &VerifiedPeer,
) -> io::Result<()> {
    let owner = facts
        .group
        .replica_nodes
        .iter()
        .find(|n| &n.placement == placement)
        .ok_or_else(|| err("local root voter absent"))?;
    if !owner.voter
        || owner.process_incarnation != local.process_incarnation
        || owner.peer_certificate_sha256 != local.certificate_sha256
        || peer.role != PeerRole::Voter
        || peer.membership_log_id != facts.group.membership_log_id
        || !facts.group.replica_nodes.iter().any(|n| {
            n.voter
                && n.placement == peer.placement
                && n.process_incarnation == peer.process_incarnation
        })
    {
        return Err(err(
            "original root recovery peer/local TLS identity no longer current",
        ));
    }
    Ok(())
}
#[derive(Clone, Copy)]
enum BackupReadTarget {
    Captured(PersistedLogId),
    Completed {
        completed_at: PersistedLogId,
        commitment: [u8; 32],
    },
}
/// Remote peers name the exact completed log and commitment, not arbitrary
/// portable proof bytes. The actual selected local durable owner supplies the
/// canonical backup under its current exact grant and original voter identity.
pub(crate) async fn read_completed_root_backup(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    peer: VerifiedPeer,
    completed_at: PersistedLogId,
    commitment: [u8; 32],
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
) -> io::Result<VerifiedBackupCoverage> {
    let facts = pinned(
        raft,
        placement,
        local,
        peer,
        BackupReadTarget::Completed {
            completed_at,
            commitment,
        },
        limits,
        clock,
        deadline,
        None,
    )
    .await?;
    Ok(facts
        .completed
        .ok_or_else(|| err("selected original completed backup absent"))?
        .proof)
}
async fn pinned(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    peer: VerifiedPeer,
    target: BackupReadTarget,
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
    prior_clock: Option<InstantValue>,
) -> io::Result<RootCaptureFacts> {
    let now = require_clock(clock.as_ref(), deadline, prior_clock)?;
    tokio::time::timeout_at(deadline.end,raft.with_state_machine(move|sm|Box::pin(async move{
  let core=sm.current_read_core();
  let facts=core.run(move|inner|{
   let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   // Read-only fact; possession of the current certificate digest is not
   // provider authorization. The fixed provider session must independently
   // authenticate this same exact original local grant and role.
   let cell=RecoveryRoleSlots::decode(&need(&view,Family::State,&role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;let role=&cell.current.as_ref().ok_or_else(||err("root ordinary role absent"))?.record;
   let now=require_clock(clock.as_ref(),deadline,Some(now))?;
   let (target,expected)=match target{
    BackupReadTarget::Captured(target)=>(target,None),
    BackupReadTarget::Completed{completed_at,commitment}=>{
     let applied=selected.applied.0.as_ref().map(log_from_library).ok_or_else(||err("local original applied boundary absent"))?;
     let raw=need(&view,Family::State,&meta_protocol::receipt::archive::backup::root_backup_key(selected.generation).map_err(err)?)?;
     let(revision,backup)=meta_protocol::receipt::archive::backup::RootBackupTransfer::decode(&raw).map_err(err)?;backup.require_applied(revision,applied).map_err(err)?;
     let completed=backup.completed.ok_or_else(||err("selected original completed backup absent"))?;
     if completed.completed_at!=completed_at||completed.proof.commitment().map_err(err)?!=commitment{return Err(err("requested completion differs from actual local durable backup"))}
     (completed.proof.applied(),Some(completed))
    }
   };
   let f=if selected.applied.0.as_ref().map(log_from_library)==Some(target){read_root_capture_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership)?}else{read_root_backup_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership,target,None)?};
   if expected.as_ref().is_some_and(|v|f.completed.as_ref()!=Some(v)){return Err(err("current root backup completion changed"))}
   require_peer(&f,&placement,&local,&peer)?;inner.db.check_healthy().map_err(err)?;Ok(f)
  }).await?;
  Ok::<_,io::Error>(facts)
 }))).await.map_err(err)?.map_err(err)?
}
/// Immutable facts selected from the sole actual local state owner before
/// external provider I/O. Fresh root provider role/transport still required;
/// this is neither a network bearer grant nor an install selector.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootBackupSessionFacts {
    pub route: MetaScopeRoute,
    pub captured_archive: meta_protocol::receipt::archive::roster::CapturedArchiveRoster,
    pub grants: Vec<SnapshotGrantIdentity>,
    pub proof: VerifiedBackupCoverage,
    pub expires_at: InstantValue,
    pub required_horizon: InstantValue,
    pub max_archive_object: u64,
    pub max_witness_bytes: u64,
    pub retained_through: InstantValue,
}
pub(crate) async fn root_backup_session_cut(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    peer: Option<VerifiedPeer>,
    expected_manifest: [u8; 32],
    released_floor: bool,
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
) -> io::Result<RootBackupSessionFacts> {
    let first = require_clock(clock.as_ref(), deadline, None)?;
    tokio::time::timeout_at(deadline.end,raft.with_state_machine(move|sm|Box::pin(async move{
  sm.current_read_core().run(move|inner|{
   let view=inner.db.read_view().map_err(err)?;let selected=inner.selected(&view)?;
   let slots=RecoveryRoleSlots::decode(&need(&view,Family::State,&role::role_key(selected.generation,ROOT_DIRECTORY_SCOPE).map_err(err)?)?).map_err(err)?;let role=&if slots.ordinary.is_some(){slots.root_ordinary().map_err(err)?}else{slots.current.as_ref().filter(|v|v.usage==RecoveryVersionUse::Ordinary).ok_or_else(||err("root original ordinary role missing"))?}.record;
   let now=require_clock(clock.as_ref(),deadline,Some(first))?;
   let f=if released_floor{read_released_floor_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership)?}else{
    let raw=need(&view,Family::State,&meta_protocol::receipt::archive::backup::root_backup_key(selected.generation).map_err(err)?)?;
    let(_,backup)=meta_protocol::receipt::archive::backup::RootBackupTransfer::decode(&raw).map_err(err)?;
    let completed=backup.completed.ok_or_else(||err("current original root backup completion absent"))?;
    read_root_backup_authority(inner,&view,&selected,&placement,role.credential_sha256,now,limits.membership,completed.proof.applied(),None)?
   };
   if let Some(peer)=peer.as_ref(){require_peer(&f,&placement,&local,peer)?;}else{
    let member=f.group.replica_nodes.iter().find(|n|n.voter&&n.placement==placement).ok_or_else(||err("current original local voter absent"))?;
    if member.process_incarnation!=local.process_incarnation||member.peer_certificate_sha256!=local.certificate_sha256{return Err(err("current original local recovery identity differs"))}
   }
   let proof=if let Some(floor)=&f.floor{floor.backup.clone()}else{f.completed.as_ref().ok_or_else(||err("current completed root backup absent"))?.proof.clone()};
   if proof.original_refs().0.content_sha256!=expected_manifest{return Err(err("current original backup manifest differs"))}
   inner.db.check_healthy().map_err(err)?;
   let max_witness_bytes=f.captured_archive()?.scopes.iter().map(|scope|meta_protocol::receipt::archive::index::OriginalReadWitness::maximum_stream_bytes(meta_protocol::index::pages::PathReadLimits{max_page_reads:meta_protocol::index::DEPTH+1,max_total_bytes:(meta_protocol::index::DEPTH as u64+1)*scope.limits.max_object_bytes.min(meta_protocol::index::pages::MAX_PAGE_BYTES as u64)})).collect::<Result<Vec<_>,_>>().map_err(err)?.into_iter().max().ok_or_else(||err("empty captured witness scope roster"))?;
   let retained_through=f.floor.as_ref().map_or(proof.minimum_retained_through(),|floor|floor.minimum_retained_through());
   Ok(RootBackupSessionFacts{route:f.route.clone(),captured_archive:f.captured_archive()?.clone(),grants:f.local_grant_identities(&placement)?,proof,expires_at:f.expires_at,
     required_horizon:f.required_horizon,max_archive_object:f.max_archive_object,max_witness_bytes,retained_through})
  }).await
 }))).await.map_err(err)?.map_err(err)?
}

/// Provider read counting independent of the provider's own version, deadline
/// and range enforcement; never allocate declared payload length in RAM.
/// Sequential verification code reads many small frame headers; bounded
/// read-ahead coalesces them into fewer exact authorized provider ranges while
/// charging every fetched provider byte to the same cumulative cap.
const PROVIDER_READ_AHEAD: usize = 64 * 1024;
struct BoundedReader {
    inner: Box<dyn RootRecoveryBackupReader>,
    size: u64,
    pos: u64,
    total: u64,
    cap: u64,
    pending: Vec<u8>,
}
impl Read for BoundedReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.pos > self.size {
            return Err(err("root recovery provider read beyond original object"));
        }
        if out.is_empty() {
            return Ok(0);
        }
        let len = out
            .len()
            .min(usize::try_from(self.size - self.pos).unwrap_or(usize::MAX));
        if len == 0 {
            let cap = out.len().min(1);
            return self.inner.read(&mut out[..cap]).and_then(|n| {
                if n == 0 {
                    Ok(0)
                } else {
                    Err(err("root recovery provider trailing bytes"))
                }
            });
        }
        let take = self.pending.len().min(len);
        if take > 0 {
            out[..take].copy_from_slice(&self.pending[..take]);
            self.pending.drain(..take);
            self.pos += take as u64;
        }
        if take == len {
            return Ok(len);
        }
        let want = len - take;
        if self
            .total
            .checked_add(want as u64)
            .is_none_or(|v| v > self.cap)
        {
            return Err(err("root recovery cumulative provider byte bound"));
        }
        let remaining = usize::try_from(self.size - self.pos).unwrap_or(usize::MAX);
        let desired = want.max(PROVIDER_READ_AHEAD).min(remaining);
        let fetch =
            desired.min(usize::try_from(self.cap.saturating_sub(self.total)).unwrap_or(usize::MAX));
        if fetch < want {
            return Err(err("root recovery cumulative provider byte bound"));
        }
        let mut buffer = vec![0u8; fetch];
        let mut got = 0usize;
        while got < fetch {
            let n = self.inner.read(&mut buffer[got..])?;
            if n == 0 {
                break;
            }
            if n > fetch - got {
                return Err(err("root recovery provider read length mismatch"));
            }
            got += n;
        }
        if got < want {
            return Err(err("root recovery provider read ended before exact object"));
        }
        self.total = self
            .total
            .checked_add(got as u64)
            .ok_or_else(|| err("root recovery cumulative provider byte bound"))?;
        if self.total > self.cap {
            return Err(err("root recovery cumulative provider byte bound"));
        }
        out[take..len].copy_from_slice(&buffer[..want]);
        if got > want {
            self.pending = buffer[want..got].to_vec();
        }
        self.pos += want as u64;
        Ok(len)
    }
}
impl Seek for BoundedReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(v) => Some(i128::from(v)),
            SeekFrom::End(n) => i128::from(self.size).checked_add(i128::from(n)),
            SeekFrom::Current(n) => i128::from(self.pos).checked_add(i128::from(n)),
        }
        .ok_or_else(|| err("root recovery provider seek overflow"))?;
        let next = u64::try_from(next).map_err(err)?;
        if next > self.size || self.inner.seek(SeekFrom::Start(next))? != next {
            return Err(err("root recovery provider seek outside exact object"));
        }
        self.pending.clear();
        self.pos = next;
        Ok(next)
    }
}
// Delegate the existing one archive verifier to the SAME fixed root recovery
// provider session. No separate provider or scope authority.
struct Session<'a>(&'a mut dyn RootRecoveryArchiveSession);
use meta_protocol::index::pages::PathReadLimits;
use meta_protocol::receipt::archive::{
    index::{OriginalReadUse, WitnessProofBuilder, WitnessProofSource, WitnessedArchiveReader},
    roster::CapturedArchiveScope,
    safety::FixedRetentionEvidence as CoverageRetention,
    transfer::SlotKind,
};
impl WitnessedArchiveReader for Session<'_> {
    fn new_witness(
        &mut self,
        r: [u8; 32],
        b: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        self.0.new_witness(r, b)
    }
    fn read_exact(
        &mut self,
        o: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        self.0.read_exact(o, usage, witness)
    }
}
impl OriginalCoverageReader for Session<'_> {
    fn fixed_retention_witnessed(
        &mut self,
        o: &ImmutableObjectRef,
        required: InstantValue,
        witness: &dyn WitnessProofSource,
    ) -> Result<CoverageRetention, CodecError> {
        self.0.fixed_retention_witnessed(o, required, witness)
    }
    fn read_known_custody(
        &mut self,
        scope: &CapturedArchiveScope,
        sequence: u64,
        kind: SlotKind,
        o: &ImmutableObjectRef,
    ) -> Result<Vec<u8>, CodecError> {
        self.0.read_known_custody(scope, sequence, kind, o)
    }
    fn fixed_retention_known_custody(
        &mut self,
        scope: &CapturedArchiveScope,
        sequence: u64,
        kind: SlotKind,
        o: &ImmutableObjectRef,
        required: InstantValue,
    ) -> Result<CoverageRetention, CodecError> {
        self.0
            .fixed_retention_known_custody(scope, sequence, kind, o, required)
    }
}
impl snapshot::AuthorizedSnapshotArchiveReader for Session<'_> {
    fn require_current_scope(
        &mut self,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        manifest: [u8; 32],
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.0.require_current_scope(route, root, manifest, applied)
    }
}
fn require_backup_rows(
    source: &mut BoundedReader,
    manifest: &SnapshotManifest,
    facts: &RootCaptureFacts,
    limits: SnapshotLimits,
) -> io::Result<()> {
    use meta_protocol::scope::recovery::slots::RecoveryAttemptIdentity;
    use std::collections::BTreeSet;
    let captured = facts.captured_archive()?;
    let mut archive_rows = BTreeSet::new();
    let mut history = false;
    let mut root = false;
    let mut backup_idle = false;
    let mut roles = BTreeSet::new();
    let mut grants = BTreeSet::new();
    source.seek(SeekFrom::Start(0))?;
    read_snapshot(
        source,
        manifest,
        &facts.route.cluster_incarnation,
        &facts.route.group_id,
        limits,
        |f, k, v| {
            state::validate_relative_record(
                f == SnapshotFamily::Auxiliary,
                k,
                v,
                facts.verify_max_receipt,
                facts.verify_max_anchors,
            )
            .map(|r| r.required_features)
        },
        |f, k, v| {
            let rec = state::validate_relative_record(
                f == SnapshotFamily::Auxiliary,
                k,
                v,
                facts.verify_max_receipt,
                facts.verify_max_anchors,
            )
            .map_err(err)?;
            let expected_scope = facts
                .group_recovery
                .as_ref()
                .map(|r| &r.scopes)
                .or(facts.advance_recovery.as_ref().map(|r| &r.scopes))
                .and_then(|r| r.iter().find(|s| s.route.scope_id == rec.scope_id));
            if facts.group_recovery.is_some() || facts.advance_recovery.is_some() {
                if expected_scope.is_none() {
                    return Err(err(
                        "pending group recovery capture contains unselected scope",
                    ));
                }
            } else if rec.scope_id != ROOT_DIRECTORY_SCOPE {
                return Err(err("initial root recovery capture contains other scope"));
            }
            let original = captured.scope(&rec.scope_id).map_err(err)?;
            let expected_row = match &rec.value {
                RelativeValue::Route { .. } => Some((1, original.route_raw_sha256)),
                RelativeValue::ReceiptBudget(_) => Some((2, original.budget_raw_sha256)),
                RelativeValue::ArchiveRoot(_) => Some((3, original.root_raw_sha256)),
                RelativeValue::ArchiveRetention(_) => Some((4, original.policy_raw_sha256)),
                RelativeValue::ArchiveTransfer(_) => Some((5, original.transfer_raw_sha256)),
                _ => None,
            };
            if let Some((kind, digest)) = expected_row {
                if sha(v) != digest || !archive_rows.insert((rec.scope_id.clone(), kind)) {
                    return Err(err("captured exact original archive root/route/policy/budget/namespace proof differs from immutable snapshot"));
                }
            }
            match rec.value {
                RelativeValue::Directory(row) => {
                    if matches!(
                        row.value,
                        directory::DirectoryRelativeValue::GenesisHistory(_)
                    ) {
                        if history || sha(v) != facts.history_sha {
                            return Err(err("root recovery backup history differs from actual selected root history"));
                        }
                        history = true
                    }
                }
                RelativeValue::SnapshotArchiveAdminRole(c) => {
                    let expected = expected_scope.map_or(facts.role_sha256, |s| s.role_sha256);
                    let version = match &facts.purpose {
                        meta_protocol::receipt::archive::backup::BackupPurpose::FloorAdvance(p) => {
                            c.pending_floor(
                                &meta_protocol::group::floor::advance::FloorAdvanceAttempt {
                                    created: p.created,
                                    pending_sha256: p.pending_sha256,
                                },
                            )
                            .map_err(err)?
                        }
                        meta_protocol::receipt::archive::backup::BackupPurpose::ScopeRecovery(
                            p,
                        ) => {
                            let a = RecoveryAttemptIdentity {
                                pending_scope_id: p.pending_scope_id.clone(),
                                created: p.pending_created,
                            };
                            if let Ok(v) = c.pending_for(&a) {
                                v
                            } else if rec.scope_id == ROOT_DIRECTORY_SCOPE {
                                c.current
                                    .as_ref()
                                    .filter(|v| {
                                        v.usage == RecoveryVersionUse::Ordinary
                                            && c.pending.is_none()
                                    })
                                    .ok_or_else(|| {
                                        err("original root role missing in scope capture")
                                    })?
                            } else {
                                return Err(err("pending scope role missing"));
                            }
                        }
                        meta_protocol::receipt::archive::backup::BackupPurpose::InitialRoot => c
                            .current
                            .as_ref()
                            .filter(|v| {
                                v.usage == RecoveryVersionUse::Ordinary && c.pending.is_none()
                            })
                            .ok_or_else(|| err("initial root role missing in capture"))?,
                    };
                    if version.record_sha256().map_err(err)? != expected
                        || !roles.insert(rec.scope_id)
                    {
                        return Err(err(
                            "root/scope recovery backup role differs from exact selected roster",
                        ));
                    }
                }
                RelativeValue::SnapshotInstallGrant(c) => {
                    let any = c
                        .current
                        .as_ref()
                        .or(c.pending.as_ref())
                        .ok_or_else(|| err("empty recovery grant cell in capture"))?;
                    let n = any.record.target.node_id;
                    let expected = facts
                        .scope_grants
                        .iter()
                        .find(|g| {
                            g.identity.route.scope_id == rec.scope_id && g.target.node_id == n
                        })
                        .ok_or_else(|| err("original scoped voter grant not selected"))?;
                    let version = if let Some(r) = &facts.advance_recovery {
                        let p = &r.roster.purpose;
                        c.pending_floor(
                            &meta_protocol::group::floor::advance::FloorAdvanceAttempt {
                                created: p.created,
                                pending_sha256: p.pending_sha256,
                            },
                        )
                        .map_err(err)?
                    } else if let Some(r) = &facts.group_recovery {
                        let a = RecoveryAttemptIdentity {
                            pending_scope_id: r.roster.purpose.pending_scope_id.clone(),
                            created: r.roster.purpose.pending_created,
                        };
                        if let Ok(v) = c.pending_for(&a) {
                            v
                        } else if rec.scope_id == ROOT_DIRECTORY_SCOPE {
                            let v = c
                                .current
                                .as_ref()
                                .ok_or_else(|| err("original root grant not captured"))?;
                            if v.usage != RecoveryVersionUse::Ordinary {
                                return Err(err("old qualified grant reused for newer capture"));
                            }
                            v
                        } else {
                            return Err(err("pending recovery grant not captured"));
                        }
                    } else {
                        let v = c
                            .current
                            .as_ref()
                            .ok_or_else(|| err("initial root grant absent"))?;
                        if c.pending.is_some() || v.usage != RecoveryVersionUse::Ordinary {
                            return Err(err("initial root capture contains staged grant"));
                        }
                        v
                    };
                    if version.record.target != expected.target
                        || version.record_sha256().map_err(err)? != expected.identity.sha256
                        || !grants.insert((rec.scope_id, n))
                    {
                        return Err(err(
                            "root recovery backup grant differs from exact selected voter grant",
                        ));
                    }
                }
                RelativeValue::ArchiveRoot(r) if rec.scope_id == ROOT_DIRECTORY_SCOPE => {
                    if root || r != original.root {
                        return Err(err(
                            "root recovery backup archive root differs from current",
                        ));
                    }
                    root = true
                }
                RelativeValue::RootBackup(v) => {
                    if backup_idle || v.attempt.is_some() {
                        return Err(err(
                            "root backup capture cannot self-reference its own pending attempt",
                        ));
                    }
                    backup_idle = true
                }
                _ => (),
            }
            Ok(())
        },
    )?;
    let scope_count = facts
        .group_recovery
        .as_ref()
        .map(|r| r.scopes.len())
        .or(facts.advance_recovery.as_ref().map(|r| r.scopes.len()))
        .unwrap_or(1);
    if !history
        || !root
        || !backup_idle
        || roles.len() != scope_count
        || grants.len() != facts.scope_grants.len()
        || archive_rows.len()
            != scope_count
                .checked_mul(5)
                .ok_or_else(|| err("scope archive proof count overflow"))?
        || captured.scopes.len() != scope_count
    {
        return Err(err(
            "recovery backup lacks exact complete original role/history/grant roster",
        ));
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
fn verify_root_backup_session(
    facts: &RootCaptureFacts,
    placement: &GroupPlacementIdentity,
    peer: &VerifiedPeer,
    backup: &VerifiedBackupCoverage,
    manifest: &SnapshotManifest,
    manifest_bytes: &[u8],
    authority: &dyn RootRecoveryAuthority,
    limits: SnapshotLimits,
    clock: &dyn TrustedReadClock,
    deadline: ReadDeadline,
) -> io::Result<(InstantValue, InstantValue)> {
    let grants = facts.local_grant_identities(placement)?;
    let now = require_clock(clock, deadline, Some(facts.observed_at))?;
    let until = backup.required_horizon();
    if until < facts.required_horizon {
        return Err(err(
            "root recovery backup protection below actual committed policy",
        ));
    }
    backup
        .require(
            &placement.cluster_incarnation,
            &placement.group_id,
            facts.ready_at.index,
            until,
            now,
        )
        .map_err(err)?;
    let mut session = authority.open_root_recovery(placement, peer, manifest, deadline)?;
    if session.local_grants()? != grants {
        return Err(err("root recovery provider session local grant differs"));
    }
    let (manifest_ref, content_ref) = backup.original_refs();
    let bound = u64::try_from(
        meta_protocol::storage::max_encoded_envelope_bytes(limits.max_manifest_bytes)
            .map_err(err)?,
    )
    .map_err(err)?;
    manifest_ref.validate(bound).map_err(err)?;
    content_ref.validate(limits.max_stream_bytes).map_err(err)?;
    let original_manifest = session.read_backup_manifest(manifest_ref).map_err(err)?;
    if original_manifest.as_slice() != manifest_bytes {
        return Err(err(
            "root recovery exact immutable manifest provider bytes differ",
        ));
    }
    let first = session
        .fixed_retention_backup(manifest_ref, until)
        .map_err(err)?;
    let second = session
        .fixed_retention_backup(content_ref, until)
        .map_err(err)?;
    let current = require_clock(clock, deadline, Some(now))?;
    if first.observed_at < now || second.observed_at < now {
        return Err(err(
            "root recovery retention observation stale before this session",
        ));
    }
    let cap = manifest
        .content
        .bytes
        .checked_mul(4)
        .ok_or_else(|| err("root recovery cumulative backup byte overflow"))?;
    let reader = session.open_exact_backup(content_ref, cap, deadline)?;
    let mut source = BoundedReader {
        inner: reader,
        size: manifest.content.bytes,
        pos: 0,
        total: 0,
        cap,
        pending: Vec::new(),
    };
    let verified = VerifiedBackupCoverage::verify(
        manifest_bytes,
        &placement.cluster_incarnation,
        &placement.group_id,
        manifest_ref.clone(),
        first,
        &original_manifest,
        content_ref.clone(),
        second,
        &mut source,
        until,
        current,
        limits,
        facts.verify_max_receipt,
        facts.verify_max_anchors,
    )?;
    if verified.minimum_retained_through() < backup.minimum_retained_through() {
        return Err(err("root recovery provider COMPLIANCE horizon regressed"));
    }
    let scope_count = facts
        .group_recovery
        .as_ref()
        .map(|r| r.scopes.len())
        .or(facts.advance_recovery.as_ref().map(|r| r.scopes.len()))
        .unwrap_or(1);
    let budget = crate::replica::snapshot::archive_proof_budget(limits, scope_count)?;
    let page_reads = budget.max_page_reads;
    let page_bytes = budget.max_page_bytes;
    let mut proof = snapshot::verify_hot_archive_disjoint(
        &mut source,
        manifest_bytes,
        &placement.cluster_incarnation,
        &placement.group_id,
        limits,
        facts.verify_max_receipt,
        facts.verify_max_anchors,
        budget,
        &mut Session(session.as_mut()),
    )?;
    if let Some(r) = &facts.advance_recovery {
        proof
            .require_route_roster(r.scopes.iter().map(|s| &s.route))
            .map_err(err)?;
    } else if let Some(r) = &facts.group_recovery {
        proof
            .require_route_roster(r.scopes.iter().map(|s| &s.route))
            .map_err(err)?;
    } else {
        proof
            .require_route_roster(std::iter::once(&facts.route))
            .map_err(err)?;
    }
    let mut coverage_clock = current;
    let reachable = proof
        .verify_captured_reachable_retention(
            &mut Session(session.as_mut()),
            until,
            current,
            meta_protocol::receipt::archive::index::coverage::CoverageBudget {
                max_pages: usize::try_from(page_reads).map_err(err)?,
                max_page_bytes: page_bytes,
                max_retention_calls: usize::try_from(
                    page_reads
                        .checked_mul(2)
                        .ok_or_else(|| err("coverage retention count overflow"))?,
                )
                .map_err(err)?,
                max_logical_receipt_bytes: limits.max_stream_bytes,
            },
            &mut || {
                coverage_clock = require_clock(clock, deadline, Some(coverage_clock))
                    .map_err(|_| CodecError::Inconsistent)?;
                Ok(coverage_clock)
            },
            facts.captured_archive()?,
        )
        .map_err(err)?;
    require_backup_rows(&mut source, manifest, facts, limits)?;
    // Proof is consumed at this actual qualification boundary, not used to
    // publish a selector. Same existing verifier rechecks original scope.
    proof
        .consume_for_selector(manifest_bytes, limits, &mut Session(session.as_mut()))
        .map_err(err)?;
    if session.local_grants()? != grants {
        return Err(err("root recovery grant changed during provider proof"));
    }
    let now = require_clock(clock, deadline, Some(coverage_clock))?;
    let provider_now = session.current_clock()?;
    if provider_now.nano % 1000 != 0 || provider_now < current {
        return Err(err("root recovery provider session clock regressed"));
    }
    deadline
        .check(provider_now, Some(current))
        .map_err(|_| err("root recovery provider session deadline"))?;
    Ok::<_, io::Error>((
        now.max(provider_now),
        reachable.map_or(verified.minimum_retained_through(), |v| {
            verified.minimum_retained_through().min(v)
        }),
    ))
}
/// Actual local voter proof; caller supplies authenticated peer context and
/// this process's own trusted identity, never a request-declared credential.
pub(crate) struct QualifiedRecoveryAck {
    pub ack: RootGenesisRecoveryAck,
    pub observed: InstantValue,
    pub expires: InstantValue,
}
async fn qualify_recovery_common(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    peer: VerifiedPeer,
    backup: VerifiedBackupCoverage,
    manifest_bytes: Vec<u8>,
    authority: Arc<dyn RootRecoveryAuthority>,
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
) -> io::Result<(
    RootCaptureFacts,
    RootCaptureFacts,
    VerifiedBackupCoverage,
    [u8; 32],
    (InstantValue, InstantValue),
)> {
    let manifest_sha = sha(&manifest_bytes);
    let manifest = SnapshotManifest::decode(&manifest_bytes, limits).map_err(err)?;
    backup
        .require_selected_manifest(&manifest_bytes, limits)
        .map_err(err)?;
    let facts = pinned(
        raft,
        placement.clone(),
        local.clone(),
        peer.clone(),
        BackupReadTarget::Captured(backup.applied()),
        limits,
        clock.clone(),
        deadline,
        None,
    )
    .await?;
    let durable = facts
        .completed
        .as_ref()
        .ok_or_else(|| err("actual original root backup has no durable completion"))?;
    if durable.proof != backup {
        return Err(err(
            "requested root backup differs from actual durable original completed proof",
        ));
    }
    let selected_backup = backup.clone();
    let selected_facts = facts.clone();
    let selected_placement = placement.clone();
    let selected_peer = peer.clone();
    let external_clock = clock.clone();
    let permit = tokio::time::timeout_at(
        deadline.end,
        authority.provider_io_permits().acquire_owned(),
    )
    .await
    .map_err(err)?
    .map_err(err)?;
    let verified_at = tokio::time::timeout_at(
        deadline.end,
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            verify_root_backup_session(
                &selected_facts,
                &selected_placement,
                &selected_peer,
                &selected_backup,
                &manifest,
                &manifest_bytes,
                authority.as_ref(),
                limits,
                external_clock.as_ref(),
                deadline,
            )
        }),
    )
    .await
    .map_err(err)?
    .map_err(err)??;
    let final_facts = pinned(
        raft,
        placement.clone(),
        local.clone(),
        peer,
        BackupReadTarget::Captured(backup.applied()),
        limits,
        clock.clone(),
        deadline,
        Some(verified_at.0),
    )
    .await?;
    Ok((facts, final_facts, backup, manifest_sha, verified_at))
}

pub(crate) async fn qualify_root_recovery(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    peer: VerifiedPeer,
    backup: VerifiedBackupCoverage,
    manifest_bytes: Vec<u8>,
    authority: Arc<dyn RootRecoveryAuthority>,
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
) -> io::Result<QualifiedRecoveryAck> {
    let (facts, final_facts, backup, manifest_sha, verified) = qualify_recovery_common(
        raft,
        placement.clone(),
        local.clone(),
        peer,
        backup,
        manifest_bytes,
        authority,
        limits,
        clock.clone(),
        deadline,
    )
    .await?;
    finish_root_recovery_ack(
        &facts,
        &final_facts,
        &placement,
        local,
        &backup,
        manifest_sha,
        verified,
        clock.as_ref(),
        deadline,
    )
}
pub(crate) struct QualifiedScopeRecoveryAck {
    pub ack: meta_protocol::scope::recovery::release::ScopeRecoveryVoterAck,
    pub observed: InstantValue,
    pub expires: InstantValue,
}
pub(crate) async fn qualify_scope_recovery(
    raft: &ActualRaft,
    placement: GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    peer: VerifiedPeer,
    backup: VerifiedBackupCoverage,
    manifest_bytes: Vec<u8>,
    authority: Arc<dyn RootRecoveryAuthority>,
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
) -> io::Result<QualifiedScopeRecoveryAck> {
    let (facts, final_facts, backup, _, verified) = qualify_recovery_common(
        raft,
        placement.clone(),
        local.clone(),
        peer,
        backup,
        manifest_bytes,
        authority,
        limits,
        clock.clone(),
        deadline,
    )
    .await?;
    finish_scope_recovery_ack(
        &facts,
        &final_facts,
        &placement,
        local,
        &backup,
        verified,
        clock.as_ref(),
        deadline,
    )
}
#[allow(clippy::too_many_arguments)]
fn finish_scope_recovery_ack(
    facts: &RootCaptureFacts,
    final_facts: &RootCaptureFacts,
    placement: &GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    backup: &VerifiedBackupCoverage,
    verified: (InstantValue, InstantValue),
    clock: &dyn TrustedReadClock,
    deadline: ReadDeadline,
) -> io::Result<QualifiedScopeRecoveryAck> {
    if !facts.same_authority(final_facts)
        || final_facts.required_horizon > backup.required_horizon()
    {
        return Err(err(
            "scope recovery selected authority changed after immutable proof",
        ));
    }
    let now = require_clock(clock, deadline, Some(final_facts.observed_at))?;
    if now >= final_facts.expires_at {
        return Err(err(
            "scope recovery local grant expired before acknowledgement",
        ));
    }
    let (voters, scopes) = if let Some(r) = &final_facts.group_recovery {
        (&r.roster.voters, &r.scopes)
    } else if let Some(r) = &final_facts.advance_recovery {
        (&r.roster.voters, &r.scopes)
    } else {
        return Err(err("scope or maintenance exact pending roster absent"));
    };
    let durable = final_facts
        .completed
        .as_ref()
        .ok_or_else(|| err("scope recovery exact completed backup absent"))?;
    if durable.purpose != final_facts.purpose
        || !durable.completed_at.at_or_before(final_facts.applied)
    {
        return Err(err(
            "scope recovery completion purpose or local progress changed",
        ));
    }
    let voter = voters
        .iter()
        .find(|v| &v.target == placement)
        .ok_or_else(|| err("local exact voter grant roster absent"))?;
    let count = u16::try_from(scopes.len()).map_err(err)?;
    Ok(QualifiedScopeRecoveryAck {
        observed: now,
        expires: final_facts.expires_at,
        ack: meta_protocol::scope::recovery::release::ScopeRecoveryVoterAck {
            node_id: placement.node_id,
            storage_generation: placement.storage_generation,
            process_incarnation: local.process_incarnation,
            peer_certificate_sha256: local.certificate_sha256,
            local_applied: final_facts.applied,
            complete_grant_roster_sha256: voter.grant_roster_sha256,
            complete_grant_roster_count: count,
            immutable_backup_sha256: backup.commitment().map_err(err)?,
            retained_through: verified.1,
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn finish_root_recovery_ack(
    facts: &RootCaptureFacts,
    final_facts: &RootCaptureFacts,
    placement: &GroupPlacementIdentity,
    local: LocalRootRecoveryIdentity,
    backup: &VerifiedBackupCoverage,
    manifest_sha: [u8; 32],
    verified_at: (InstantValue, InstantValue),
    clock: &dyn TrustedReadClock,
    deadline: ReadDeadline,
) -> io::Result<QualifiedRecoveryAck> {
    if facts.purpose != meta_protocol::receipt::archive::backup::BackupPurpose::InitialRoot
        || final_facts.purpose != facts.purpose
        || !facts.same_authority(final_facts)
        || final_facts.required_horizon > backup.required_horizon()
    {
        return Err(err(
            "root recovery current authority changed after original provider verification",
        ));
    }
    let now = require_clock(clock, deadline, Some(final_facts.observed_at))?;
    if now >= final_facts.expires_at {
        return Err(err(
            "root recovery exact local grant expired before acknowledgement",
        ));
    }
    let grant = final_facts.grant(placement)?;
    Ok(QualifiedRecoveryAck {
        observed: now,
        expires: final_facts.expires_at,
        ack: RootGenesisRecoveryAck {
            node_id: placement.node_id,
            storage_generation: placement.storage_generation,
            process_incarnation: local.process_incarnation,
            peer_certificate_sha256: local.certificate_sha256,
            ready_at: final_facts.ready_at,
            local_applied: final_facts.applied,
            grant_issued_at: grant.issued,
            grant_sha256: grant.identity.sha256,
            role_sha256: final_facts.role_sha256,
            recoverable_snapshot_applied: backup.applied(),
            snapshot_manifest_sha256: manifest_sha,
            immutable_archive_proof_sha256: backup.commitment().map_err(err)?,
            retained_through: verified_at.1,
        },
    })
}

#[cfg(test)]
pub(crate) mod tests;
