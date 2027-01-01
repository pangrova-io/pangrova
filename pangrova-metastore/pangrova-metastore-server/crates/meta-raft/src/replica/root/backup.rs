//! Actual dedicated provider reverse authorization in one fresh root
//! ReadIndex and one selected state view. The provider's TLS leaf comes from
//! the actual ingress; caller fields are exact claims, not grants.
use crate::replica::{
    apply::Selected,
    read::deadline::ReadDeadline,
    read::{with_verified_view, ReadFailure, TrustedReadClock},
    root::control::{select_root_actor, CurrentRootActor, RootActorSelection},
    root::recovery::{read_released_floor_authority, read_root_backup_authority, RootCaptureFacts},
};
use crate::ActualRaft;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    receipt::archive::{
        backup::{provider_claim_id, BackupSlotKind, RootBackupAction, RootBackupTransfer},
        control::{ArchiveAction, ArchiveControlCommand},
        index::{OriginalReadUse, OriginalReadWitness, WitnessProofSource},
        roster::CapturedArchiveScope,
        transfer::{ArchiveAuthority, SlotKind, SlotPhase},
        transfer::{
            OriginalProviderSlotKind, ProviderAdmission, ProviderDispatch, ProviderIdentity,
        },
    },
    root::directory::{RootActorRole, ROOT_DIRECTORY_SCOPE},
    scope::recovery::slots::{RecoveryRoleSlots, RecoveryVersionUse},
    snapshot::role::{self},
    state::GroupPlacementIdentity,
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::{io, sync::Arc};
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupSlotClaim {
    pub route: MetaScopeRoute,
    pub sequence: u64,
    pub kind: OriginalProviderSlotKind,
    pub archive_operation_id: Option<Vec<u8>>,
    pub target: ImmutableObjectTarget,
    pub owner: ArchiveAuthority,
    pub absolute_deadline: InstantValue,
    pub required_through: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupStartedClaim {
    pub slot: BackupSlotClaim,
    pub started_at: PersistedLogId,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupVerifyClaim {
    pub started: BackupStartedClaim,
    pub acknowledged_at: PersistedLogId,
    pub original: ImmutableObjectRef,
    pub required_through: InstantValue,
    pub admission: ProviderAdmission,
    pub current_owner: ArchiveAuthority,
    pub absolute_deadline: InstantValue,
}
#[derive(Clone)]
pub enum BackupRangeSelection {
    BackupObject,
    CapturedWitnessHeader {
        scope_route: MetaScopeRoute,
        witness_length: u64,
        witness_sha256: [u8; 32],
        usage: OriginalReadUse,
    },
    CapturedWitness {
        scope_route: MetaScopeRoute,
        witness: Arc<dyn WitnessProofSource>,
        usage: OriginalReadUse,
    },
    CapturedCustody {
        scope_route: MetaScopeRoute,
        sequence: u64,
        kind: SlotKind,
        usage: OriginalReadUse,
    },
}
impl std::fmt::Debug for BackupRangeSelection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BackupObject => f.write_str("BackupObject"),
            Self::CapturedWitnessHeader { witness_length, .. } => f
                .debug_struct("CapturedWitnessHeader")
                .field("length", witness_length)
                .finish(),
            Self::CapturedWitness { witness, .. } => f
                .debug_struct("CapturedWitness")
                .field("length", &witness.len())
                .finish(),
            Self::CapturedCustody { sequence, kind, .. } => f
                .debug_struct("CapturedCustody")
                .field("sequence", sequence)
                .field("kind", kind)
                .finish(),
        }
    }
}
#[derive(Clone, Debug)]
pub struct BackupRangeClaim {
    pub route: MetaScopeRoute,
    pub manifest_sha256: [u8; 32],
    pub original: ImmutableObjectRef,
    pub absolute_deadline: InstantValue,
    pub offset: u64,
    pub length: u64,
    pub required_through: InstantValue,
    pub selection: BackupRangeSelection,
}
#[derive(Clone, Debug)]
pub enum BackupAuthorityClaim {
    Preflight {
        slot: BackupSlotClaim,
        expected_applied: PersistedLogId,
    },
    Preview(BackupStartedClaim),
    Verify(BackupVerifyClaim),
    Read(BackupRangeClaim),
}
pub(in crate::replica) fn require_claim_deadline(
    original: InstantValue,
    actual: InstantValue,
    continuation: bool,
) -> bool {
    if continuation {
        actual <= original
    } else {
        actual == original
    }
}
impl BackupAuthorityClaim {
    pub fn route(&self) -> &MetaScopeRoute {
        match self {
            Self::Preflight { slot, .. } => &slot.route,
            Self::Preview(v) => &v.slot.route,
            Self::Verify(v) => &v.started.slot.route,
            Self::Read(v) => &v.route,
        }
    }
    pub fn absolute_deadline(&self) -> InstantValue {
        match self {
            Self::Preflight { slot, .. } => slot.absolute_deadline,
            Self::Preview(v) => v.slot.absolute_deadline,
            Self::Verify(v) => v.absolute_deadline,
            Self::Read(v) => v.absolute_deadline,
        }
    }
}
#[derive(Clone, Debug)]
pub struct BackupAuthorityObservation {
    pub publication: crate::replica::ReadPublication,
    pub applied: PersistedLogId,
    pub expires_at: InstantValue,
    pub provider: ProviderIdentity,
    pub provider_logical_id: String,
    pub provider_process_incarnation: String,
    pub preview_claim_id: Option<[u8; 32]>,
}
pub(crate) struct AuthorizedBackupOperation {
    pub observation: BackupAuthorityObservation,
    pub(crate) admission: Option<ArchiveControlCommand>,
    pub(in crate::replica) captured_preflight: Option<CapturedWitnessCut>,
}
#[derive(Clone)]
pub(in crate::replica) struct CapturedWitnessCut {
    scope: CapturedArchiveScope,
    budget: meta_protocol::index::pages::PathReadLimits,
    provider: ProviderIdentity,
    length: u64,
    sha256: [u8; 32],
    object: ImmutableObjectRef,
    usage: OriginalReadUse,
}
#[derive(Clone, Debug)]
pub struct CapturedWitnessPreflight {
    pub maximum_bytes: u64,
    pub expires_at: InstantValue,
    pub selected_provider: ProviderIdentity,
}
enum WitnessAdmission {
    None,
    HeaderOnly,
    Verified(Box<CapturedWitnessCut>),
}
pub(in crate::replica) fn provider_identity(a: &CurrentRootActor) -> ProviderIdentity {
    ProviderIdentity {
        certificate_sha256: a.enrollment.certificate_sha256,
        enrollment_revision: a.enrollment_revision,
        enrollment_sha256: a.enrollment_sha256,
        process_sha256: a.permanent_process_sha256,
    }
}
fn actual_owner(f: &RootCaptureFacts) -> ArchiveAuthority {
    ArchiveAuthority {
        actor: f.actor.clone(),
        credential_sha256: f.credential,
        scoped_role_sha256: f.role_sha256,
    }
}
fn load_backup(
    view: &ReadView<'_>,
    selected: &Selected,
    applied: PersistedLogId,
) -> io::Result<(u64, RootBackupTransfer)> {
    let raw = view
        .read(
            Family::State,
            &meta_protocol::receipt::archive::backup::root_backup_key(selected.generation)
                .map_err(err)?,
        )
        .map_err(err)?
        .ok_or_else(|| err("original root backup state absent"))?;
    let (rev, backup) = RootBackupTransfer::decode(&raw).map_err(err)?;
    backup.require_applied(rev, applied).map_err(err)?;
    Ok((rev, backup))
}
fn role_credential(view: &ReadView<'_>, selected: &Selected) -> io::Result<[u8; 32]> {
    let key = role::role_key(selected.generation, ROOT_DIRECTORY_SCOPE).map_err(err)?;
    let raw = view
        .read(Family::State, &key)
        .map_err(err)?
        .ok_or_else(|| err("original root backup role absent"))?;
    let cell = RecoveryRoleSlots::decode(&raw).map_err(err)?;
    let v = if cell.ordinary.is_some() {
        cell.root_ordinary().map_err(err)?
    } else {
        cell.current
            .as_ref()
            .filter(|v| v.usage == RecoveryVersionUse::Ordinary)
            .ok_or_else(|| err("current original root ordinary provider role absent"))?
    };
    Ok(v.record.credential_sha256)
}
fn require_start<'a>(
    facts: &'a RootCaptureFacts,
    started: &BackupStartedClaim,
) -> io::Result<&'a meta_protocol::receipt::archive::transfer::TransferSlot> {
    let a = facts
        .backup
        .attempt
        .as_ref()
        .ok_or_else(|| err("original root backup attempt absent"))?;
    if started.slot.archive_operation_id.is_some()
        || a.sequence != started.slot.sequence
        || facts.route != started.slot.route
        || a.capture.required_through != started.slot.required_through
    {
        return Err(err("original root backup route/sequence changed"));
    }
    let slot = match started
        .slot
        .kind
        .backup_kind()
        .ok_or_else(|| err("root backup slot purpose differs"))?
    {
        BackupSlotKind::Manifest => &a.manifest,
        BackupSlotKind::Content => &a.content,
    };
    if slot.target() != &started.slot.target
        || match &slot.phase {
            SlotPhase::Started(starter)
            | SlotPhase::Acknowledged(starter, _)
            | SlotPhase::Verified(starter, _, _) => starter != &started.slot.owner,
            SlotPhase::Reserved => true,
        }
    {
        return Err(err(
            "original root backup target or original starter changed",
        ));
    }
    let start = match &slot.dispatch {
        ProviderDispatch::Started { start_log } => *start_log,
        ProviderDispatch::ProviderAdmitted(v) => v.start_log,
        ProviderDispatch::Unstarted => {
            return Err(err("original root backup slot has not STARTED"))
        }
    };
    if start != started.started_at || slot.started_deadline != Some(started.slot.absolute_deadline)
    {
        return Err(err(
            "original root backup START full identity/deadline changed",
        ));
    }
    Ok(slot)
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_captured_witness_preflight(
    raft: &ActualRaft,
    local: GroupPlacementIdentity,
    claim: BackupRangeClaim,
    provider_certificate: [u8; 32],
    original_peer_certificate: [u8; 32],
    snapshot: meta_protocol::snapshot::SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<CapturedWitnessPreflight, ReadFailure> {
    if !matches!(
        claim.selection,
        BackupRangeSelection::CapturedWitnessHeader { .. }
    ) {
        return Err(ReadFailure::PermissionDenied);
    }
    let observed = read_current_backup_authority_inner(
        raft,
        local,
        BackupAuthorityClaim::Read(claim),
        provider_certificate,
        original_peer_certificate,
        snapshot,
        deadline,
        clock,
        WitnessAdmission::HeaderOnly,
    )
    .await?;
    let cut = observed
        .captured_preflight
        .ok_or(ReadFailure::PermissionDenied)?;
    Ok(CapturedWitnessPreflight {
        maximum_bytes: OriginalReadWitness::maximum_stream_bytes(cut.budget)
            .map_err(|_| ReadFailure::Unavailable)?,
        expires_at: observed.observation.expires_at,
        selected_provider: observed.observation.provider,
    })
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_current_backup_authority(
    raft: &ActualRaft,
    local: GroupPlacementIdentity,
    claim: BackupAuthorityClaim,
    provider_certificate: [u8; 32],
    original_peer_certificate: [u8; 32],
    snapshot: meta_protocol::snapshot::SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<AuthorizedBackupOperation, ReadFailure> {
    let ordinary = match &claim {
        BackupAuthorityClaim::Preflight { slot, .. } => slot.kind.archive_kind().is_some(),
        BackupAuthorityClaim::Preview(v) => v.slot.kind.archive_kind().is_some(),
        BackupAuthorityClaim::Verify(v) => v.started.slot.kind.archive_kind().is_some(),
        BackupAuthorityClaim::Read(_) => false,
    };
    if ordinary {
        return crate::replica::archive::provider::read_current_receipt_authority(
            raft,
            local,
            claim,
            provider_certificate,
            original_peer_certificate,
            snapshot,
            deadline,
            clock,
        )
        .await;
    }
    let mut deadline = deadline;
    let verified = if let BackupAuthorityClaim::Read(v) = &claim {
        match &v.selection {
            BackupRangeSelection::CapturedWitnessHeader { .. } => {
                return Err(ReadFailure::PermissionDenied)
            }
            BackupRangeSelection::CapturedWitness {
                scope_route,
                witness,
                usage,
            } => {
                let mut header = v.clone();
                header.selection = BackupRangeSelection::CapturedWitnessHeader {
                    scope_route: scope_route.clone(),
                    witness_length: witness.len(),
                    witness_sha256: witness.sha256(),
                    usage: *usage,
                };
                let observed = read_current_backup_authority_inner(
                    raft,
                    local.clone(),
                    BackupAuthorityClaim::Read(header),
                    provider_certificate,
                    original_peer_certificate,
                    snapshot,
                    deadline,
                    clock.clone(),
                    WitnessAdmission::HeaderOnly,
                )
                .await?;
                deadline = observed
                    .observation
                    .publication
                    .continuation(clock.as_ref())?;
                let cut = observed
                    .captured_preflight
                    .ok_or(ReadFailure::PermissionDenied)?;
                let source = witness.clone();
                let verify = cut.clone();
                // Local sealed spool proof is verified only after selected preflight
                // and outside the Raft/DB state gate. No external provider I/O here.
                tokio::time::timeout_at(
                    deadline.end,
                    tokio::task::spawn_blocking(move || {
                        verify.scope.require_original_read_source(
                            source.as_ref(),
                            &verify.object,
                            verify.usage,
                            verify.budget,
                        )
                    }),
                )
                .await
                .map_err(|_| ReadFailure::DeadlineExceeded)?
                .map_err(|_| ReadFailure::Unavailable)?
                .map_err(|_| ReadFailure::PermissionDenied)?;
                WitnessAdmission::Verified(Box::new(cut))
            }
            _ => WitnessAdmission::None,
        }
    } else {
        WitnessAdmission::None
    };
    read_current_backup_authority_inner(
        raft,
        local,
        claim,
        provider_certificate,
        original_peer_certificate,
        snapshot,
        deadline,
        clock,
        verified,
    )
    .await
}
#[allow(clippy::too_many_arguments)]
async fn read_current_backup_authority_inner(
    raft: &ActualRaft,
    local: GroupPlacementIdentity,
    claim: BackupAuthorityClaim,
    provider_certificate: [u8; 32],
    original_peer_certificate: [u8; 32],
    snapshot: meta_protocol::snapshot::SnapshotLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    witness_admission: WitnessAdmission,
) -> Result<AuthorizedBackupOperation, ReadFailure> {
    let captured = matches!(&claim,BackupAuthorityClaim::Read(v) if !matches!(v.selection,BackupRangeSelection::BackupObject));
    if claim.route().scope_id != ROOT_DIRECTORY_SCOPE
        || claim.route().cluster_incarnation != local.cluster_incarnation
        || claim.route().group_id != local.group_id
        || !require_claim_deadline(claim.absolute_deadline(), deadline.absolute, captured)
        || provider_certificate == original_peer_certificate
        || original_peer_certificate == [0; 32]
    {
        return Err(ReadFailure::PermissionDenied);
    }
    let cut = with_verified_view(
        raft,
        deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            let route = claim.route();
            let RootActorSelection {
                actor: provider_actor,
                marker,
                ..
            } = match select_root_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                route,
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
            let provider = provider_identity(&provider_actor);
            let (backup_revision, backup) = load_backup(view, selected, applied)?;
            if let Some(attempt) = &backup.attempt {
                attempt
                    .capture
                    .require_manifest(&attempt.canonical_manifest, snapshot, &cluster, &group)
                    .map_err(err)?;
            }
            // Explicit manifest selection, not historical root release status. The
            // previous proven floor remains readable while a new scope backup proceeds.
            let released = if let BackupAuthorityClaim::Read(read) = &claim {
                if marker.retention_released.is_some() {
                    let key =
                        meta_protocol::group::floor::group_recovery_floor_key(selected.generation)
                            .map_err(err)?;
                    let raw = view
                        .read(Family::State, &key)
                        .map_err(err)?
                        .ok_or_else(|| err("original proven floor absent"))?;
                    let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&raw)
                        .map_err(err)?;
                    floor.require_applied(applied).map_err(err)?;
                    floor.backup.original_refs().0.content_sha256 == read.manifest_sha256
                } else {
                    false
                }
            } else {
                false
            };

            let (target, seq, credential) = match &claim {
                BackupAuthorityClaim::Preflight {
                    slot,
                    expected_applied,
                } => {
                    if let Some(a) = backup.attempt.as_ref() {
                        if a.capture.applied != *expected_applied || a.sequence != slot.sequence {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        (
                            a.capture.applied,
                            Some(a.sequence),
                            original_peer_certificate,
                        )
                    } else {
                        (*expected_applied, None, original_peer_certificate)
                    }
                }
                BackupAuthorityClaim::Preview(v) => {
                    let Some(a) = backup.attempt.as_ref() else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    (
                        a.capture.applied,
                        Some(v.slot.sequence),
                        original_peer_certificate,
                    )
                }
                BackupAuthorityClaim::Verify(v) => {
                    let Some(a) = backup.attempt.as_ref() else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    (
                        a.capture.applied,
                        Some(v.started.slot.sequence),
                        original_peer_certificate,
                    )
                }
                BackupAuthorityClaim::Read(read) => {
                    let (target, sequence) = if released {
                        (applied, None)
                    } else if let Some(a) = backup.attempt.as_ref() {
                        if read.manifest_sha256 != a.capture.manifest_sha256
                            || !matches!(a.manifest.phase, SlotPhase::Verified(..))
                            || !matches!(a.content.phase, SlotPhase::Verified(..))
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        (a.capture.applied, Some(a.sequence))
                    } else {
                        let Some(b) = backup.completed.as_ref() else {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        };
                        if b.proof.original_refs().0.content_sha256 != read.manifest_sha256 {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        (b.proof.applied(), None)
                    };
                    (target, sequence, role_credential(view, selected)?)
                }
            };
            let facts = if released {
                read_released_floor_authority(
                    inner,
                    view,
                    selected,
                    &local,
                    credential,
                    observed,
                    inner.entry_limits.membership,
                )?
            } else if matches!(&claim, BackupAuthorityClaim::Verify(_)) {
                crate::replica::root::recovery::read_known_ack_recovery_authority(
                    inner,
                    view,
                    selected,
                    &local,
                    credential,
                    observed,
                    inner.entry_limits.membership,
                    target,
                    seq.ok_or_else(|| err("known ACK sequence absent"))?,
                )?
            } else {
                read_root_backup_authority(
                    inner,
                    view,
                    selected,
                    &local,
                    credential,
                    observed,
                    inner.entry_limits.membership,
                    target,
                    seq,
                )?
            };
            if facts.route != *route || facts.backup != backup || facts.applied != applied {
                return inner.corrupt("provider root selected cut inconsistent");
            }
            let expires_at = facts
                .expires_at
                .min(claim.absolute_deadline())
                .min(deadline.absolute);
            if expires_at <= observed {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            }
            let owner = actual_owner(&facts);
            let mut preview_claim_id = None;
            let mut admission = None;
            let mut captured_preflight = None;
            match &claim {
                BackupAuthorityClaim::Preflight {
                    slot,
                    expected_applied,
                } => {
                    if slot.owner != owner
                        || !expected_applied.at_or_before(applied)
                        || slot.target.content_sha256 == [0; 32]
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let kind = slot
                        .kind
                        .backup_kind()
                        .ok_or_else(|| err("root backup slot purpose differs"))?;
                    if slot.archive_operation_id.is_some() {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let maximum = match kind {
                        BackupSlotKind::Manifest => snapshot.max_manifest_bytes as u64,
                        BackupSlotKind::Content => snapshot.max_stream_bytes,
                    };
                    slot.target.validate(maximum).map_err(err)?;
                    if slot.required_through.nano % 1000 != 0
                        || slot.required_through < facts.required_horizon
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let runtime = inner
                        .live_recovery
                        .get()
                        .ok_or_else(|| err("actual provider recovery runtime unavailable"))?;
                    let window = crate::replica::read::deadline::RecoveryMaintenanceWindow::new(
                        runtime.recovery_timeout,
                    )
                    .map_err(|_| err("actual configured provider recovery window invalid"))?;
                    if window
                        .require_current_authorization(facts.expires_at, slot.absolute_deadline)
                        .is_err()
                        || window
                            .require_next_authorization(
                                facts.next_floor_authorization_until(),
                                slot.absolute_deadline,
                            )
                            .is_err()
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    if let Some(a) = facts.backup.attempt.as_ref() {
                        let original = match kind {
                            BackupSlotKind::Manifest => &a.manifest,
                            BackupSlotKind::Content => &a.content,
                        };
                        if a.holder != owner
                            || a.capture.required_through != slot.required_through
                            || original.target() != &slot.target
                            || !matches!(original.phase, SlotPhase::Reserved)
                            || !matches!(original.dispatch, ProviderDispatch::Unstarted)
                        {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                    } else {
                        // Idle preflight never authorizes an arbitrary provider retention
                        // duration. Derive the same bounded signed target from the selected
                        // current policy, original deadline, and configured host window.
                        let maximum = window
                            .protection_target(
                                facts.required_horizon,
                                observed,
                                slot.absolute_deadline,
                            )
                            .map_err(|_| {
                                err("original provider requested protection horizon outside bound")
                            })?;
                        if slot.required_through != maximum {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        }
                        facts
                            .transfer
                            .require_next_root_backup_target(
                                slot.sequence,
                                kind,
                                &slot.target,
                                facts.archive_limits().max_object_bytes,
                            )
                            .map_err(err)?;
                    }
                }
                BackupAuthorityClaim::Preview(v) => {
                    if v.slot.owner != owner {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let slot = require_start(&facts, v)?;
                    if !matches!(slot.phase, SlotPhase::Started(_))
                        || !matches!(slot.dispatch, ProviderDispatch::Started { .. })
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let kind = v
                        .slot
                        .kind
                        .backup_kind()
                        .ok_or_else(|| err("root backup slot purpose differs"))?;
                    let claim_id = provider_claim_id(
                        &facts.transfer,
                        facts
                            .backup
                            .attempt
                            .as_ref()
                            .ok_or_else(|| err("actual selected backup attempt absent"))?,
                        v.slot.sequence,
                        kind,
                        v.started_at,
                        &provider,
                    )
                    .map_err(err)?;
                    let action = ArchiveAction::RootBackup(RootBackupAction::ProviderAdmit {
                        sequence: v.slot.sequence,
                        kind,
                        start_log: v.started_at,
                        provider_certificate_sha256: provider.certificate_sha256,
                        provider_enrollment_revision: provider.enrollment_revision,
                        claim_id,
                    });
                    admission = Some(
                        ArchiveControlCommand::new(
                            route.clone(),
                            provider_actor.activation_version,
                            observed,
                            facts.archive_root_sha256,
                            facts.policy_sha256,
                            &owner,
                            &action,
                            facts.archive_limits(),
                        )
                        .map_err(err)?,
                    );
                    preview_claim_id = Some(claim_id);
                }
                BackupAuthorityClaim::Verify(v) => {
                    if v.current_owner != owner
                        || facts
                            .backup
                            .attempt
                            .as_ref()
                            .is_none_or(|a| a.holder != owner)
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let slot = require_start(&facts, &v.started)?;
                    let ProviderDispatch::ProviderAdmitted(admitted) = &slot.dispatch else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    let original = match &slot.phase {
                        SlotPhase::Acknowledged(_, o) | SlotPhase::Verified(_, o, _) => o,
                        _ => return Ok(Err(ReadFailure::PermissionDenied)),
                    };
                    let Some(a) = facts.backup.attempt.as_ref() else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    // Exact full ACK LogId is bound by durable slot owner; never infer from
                    // current HEAD, another member, or latest receipt.
                    if admitted != &v.admission
                        || original != &v.original
                        || slot.acknowledged_at != Some(v.acknowledged_at)
                        || !admitted.admitted_log.at_or_before(v.acknowledged_at)
                        || admitted.admitted_log.index >= v.acknowledged_at.index
                        || v.acknowledged_at.index > backup_revision
                        || !v.acknowledged_at.at_or_before(applied)
                        || v.required_through != a.capture.required_through
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                }
                BackupAuthorityClaim::Read(v) => {
                    let (manifest_sha, manifest_ref, content_ref, retained) = if released {
                        let Some(floor) = facts.floor.as_ref() else {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        };
                        let (m, c) = floor.backup.original_refs();
                        (m.content_sha256, m, c, floor.minimum_retained_through())
                    } else if let Some(a) = facts.backup.attempt.as_ref() {
                        // Exact both-Verified original slots before Finish, no partial/unknown
                        // object authorization. All original full IDs were verified by canonical
                        // RootBackupTransfer.require_applied and the current selected owner.
                        let (SlotPhase::Verified(_, m, mr), SlotPhase::Verified(_, c, cr)) =
                            (&a.manifest.phase, &a.content.phase)
                        else {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        };
                        (
                            a.capture.manifest_sha256,
                            m,
                            c,
                            mr.retained_through.min(cr.retained_through),
                        )
                    } else {
                        let Some(b) = facts.completed.as_ref() else {
                            return Ok(Err(ReadFailure::PermissionDenied));
                        };
                        let (m, c) = b.proof.original_refs();
                        (m.content_sha256, m, c, b.proof.minimum_retained_through())
                    };
                    let Some(requester) = facts.group.replica_nodes.iter().find(|n| {
                        n.voter && n.peer_certificate_sha256 == original_peer_certificate
                    }) else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    if v.manifest_sha256 != manifest_sha
                        || v.required_through < facts.required_horizon
                        || v.required_through > retained
                    {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    }
                    let require_range = |usage: OriginalReadUse| match usage {
                        OriginalReadUse::Range { offset, length } => {
                            offset == v.offset
                                && length == v.length
                                && length > 0
                                && offset
                                    .checked_add(length)
                                    .is_some_and(|end| end <= v.original.size_bytes as u64)
                        }
                        OriginalReadUse::FixedRetention => v.offset == 0 && v.length == 0,
                    };
                    match &v.selection {
                        BackupRangeSelection::BackupObject => {
                            if (v.original != *manifest_ref && v.original != *content_ref)
                                || !require_range(OriginalReadUse::Range {
                                    offset: v.offset,
                                    length: v.length,
                                })
                            {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                        }
                        BackupRangeSelection::CapturedWitnessHeader {
                            scope_route,
                            witness_length,
                            witness_sha256,
                            usage,
                        } => {
                            if !matches!(&witness_admission, WitnessAdmission::HeaderOnly) {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                            let captured = facts.captured_archive()?;
                            let scope = captured.scope(&scope_route.scope_id).map_err(err)?;
                            if scope.route != *scope_route
                                || !facts
                                    .local_grant_identities(&requester.placement)?
                                    .iter()
                                    .any(|g| g.route == *scope_route)
                                || !require_range(*usage)
                                || *witness_sha256 == [0; 32]
                            {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                            // Signed archive policy bounds every physical page and the canonical
                            // parser bounds full path depth; no caller-selected spool ceiling.
                            let max_page = scope
                                .limits
                                .max_object_bytes
                                .min(meta_protocol::index::pages::MAX_PAGE_BYTES as u64);
                            let budget = meta_protocol::index::pages::PathReadLimits {
                                max_page_reads: meta_protocol::index::DEPTH + 1,
                                max_total_bytes: (meta_protocol::index::DEPTH as u64 + 1)
                                    * max_page,
                            };
                            if *witness_length < 34
                                || *witness_length
                                    > OriginalReadWitness::maximum_stream_bytes(budget)
                                        .map_err(err)?
                            {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                            captured_preflight = Some(CapturedWitnessCut {
                                scope: scope.clone(),
                                budget,
                                provider: provider.clone(),
                                length: *witness_length,
                                sha256: *witness_sha256,
                                object: v.original.clone(),
                                usage: *usage,
                            });
                        }
                        BackupRangeSelection::CapturedWitness {
                            scope_route,
                            witness,
                            usage,
                        } => {
                            let WitnessAdmission::Verified(verified) = &witness_admission else {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            };
                            let captured = facts.captured_archive()?;
                            let scope = captured.scope(&scope_route.scope_id).map_err(err)?;
                            if scope.route != *scope_route
                                || !facts
                                    .local_grant_identities(&requester.placement)?
                                    .iter()
                                    .any(|g| g.route == *scope_route)
                                || !require_range(*usage)
                                || verified.scope != *scope
                                || verified.provider != provider
                                || verified.length != witness.len()
                                || verified.sha256 != witness.sha256()
                                || verified.object != v.original
                                || verified.usage != *usage
                            {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                        }
                        BackupRangeSelection::CapturedCustody {
                            scope_route,
                            sequence,
                            kind,
                            usage,
                        } => {
                            let captured = facts.captured_archive()?;
                            let scope = captured.scope(&scope_route.scope_id).map_err(err)?;
                            if scope.route != *scope_route
                                || !facts
                                    .local_grant_identities(&requester.placement)?
                                    .iter()
                                    .any(|g| g.route == *scope_route)
                                || !require_range(*usage)
                                || scope
                                    .require_custody_target(*sequence, *kind, &v.original, *usage)
                                    .is_err()
                            {
                                return Ok(Err(ReadFailure::PermissionDenied));
                            }
                        }
                    }
                }
            }
            Ok(Ok(AuthorizedBackupOperation {
                observation: BackupAuthorityObservation {
                    publication: crate::replica::ReadPublication::new(
                        deadline, observed, expires_at,
                    ),
                    applied,
                    expires_at,
                    provider,
                    provider_logical_id: provider_actor.enrollment.logical_id,
                    provider_process_incarnation: provider_actor.enrollment.process_incarnation,
                    preview_claim_id,
                },
                admission,
                captured_preflight,
            }))
        },
    )
    .await?;
    Ok(cut.value)
}

#[cfg(test)]
mod witness_deadline_tests {
    use super::*;
    #[test]
    fn captured_selected_grant_shortens_not_widens_original_wire_deadline() {
        let t = |epoch_second| InstantValue {
            epoch_second,
            nano: 0,
        };
        assert!(require_claim_deadline(t(20), t(19), true));
        assert!(require_claim_deadline(t(20), t(20), true));
        assert!(!require_claim_deadline(t(20), t(21), true));
        assert!(!require_claim_deadline(t(20), t(19), false));
        assert!(require_claim_deadline(t(20), t(20), false));
    }
}
