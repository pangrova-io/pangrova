//! Declarative metadata and domain phase classification for persisted commands.
//! The variant table lives in `command.rs`; this module owns the value types
//! and protocol-level helpers that table entries compose.
use crate::command::InstantValue;
use crate::group::floor::advance::{FloorAdvanceAction, FloorAdvanceAttempt, FloorAdvanceCommand};
use crate::group::provision::RootGroupCommand;
use crate::root::actor::{RootActorChange, RootActorIntent};
use crate::root::directory::{RootActorRole, FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE};
use crate::snapshot::role::{GrantAction, RoleAction};
use crate::source::publication::{SourceAuthorityCommand, SourceIntent};
use crate::storage::{CodecError, PersistedLogId};

/// Independent feature mask of the emergency recovery envelope. It has the
/// same value as the recovery anchor mask but is a distinct protocol contract.
pub const ROOT_EMERGENCY_REQUIRED_FEATURES: u64 = FEATURE_ROOT_DIRECTORY
    | crate::receipt::archive::retention::FEATURE_ARCHIVE
    | crate::command::FEATURE_RENEW_OWNED;

/// Reservation class decided solely from the typed command and host limits.
/// The one state-dependent revoke check remains explicit for the proposal gate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReservedClass {
    Ordinary,
    Reserved,
    RootActorRevoke {
        certificate: [u8; 32],
        expected_revision: u64,
    },
}

/// One exact recovery control phase. Two commands with equal phases are the
/// same original operation; a second retained phase is an unresolved outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecoveryPhase {
    FloorBegin,
    FloorTerminal(PersistedLogId),
    ScopeRelease(PersistedLogId),
    Role(FloorAdvanceAttempt, Vec<u8>),
    Grant(FloorAdvanceAttempt, Vec<u8>, u64),
    Anchor(Vec<u8>),
    Emergency(Vec<u8>),
}

/// Root bootstrap phase ordinal used by the retained-log guard.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootBootstrapPhase {
    Genesis = 0,
    Ready = 1,
    Retention = 2,
    TargetBootstrap = 3,
}

/// Declarative command metadata contract implemented by `TypedCommand`.
pub trait PersistedCommand {
    fn command_tag(&self) -> u16;
    fn command_features(&self) -> u64;
    fn command_activation_version(&self) -> u64;
    fn reserved_class(&self, max_command_bytes: usize) -> Result<ReservedClass, CodecError>;
    fn dispatch_time_mut(&mut self) -> Option<&mut InstantValue>;
    fn recovery_phase(&self) -> Result<Option<RecoveryPhase>, CodecError>;
    fn root_bootstrap_phase(&self) -> Option<RootBootstrapPhase>;
}

pub fn reserved_route(scope_id: &[u8]) -> ReservedClass {
    if scope_id == ROOT_DIRECTORY_SCOPE {
        ReservedClass::Reserved
    } else {
        ReservedClass::Ordinary
    }
}

pub fn reserved_root_actor(
    route_scope_id: &[u8],
    intent: &RootActorIntent,
) -> Result<ReservedClass, CodecError> {
    if route_scope_id != ROOT_DIRECTORY_SCOPE {
        return Ok(ReservedClass::Ordinary);
    }
    Ok(match &intent.change {
        RootActorChange::Enroll(enrollment) => {
            if enrollment.role == RootActorRole::BackupProvider {
                ReservedClass::Reserved
            } else {
                ReservedClass::Ordinary
            }
        }
        RootActorChange::Revoke {
            certificate,
            expected_revision,
        } => ReservedClass::RootActorRevoke {
            certificate: *certificate,
            expected_revision: *expected_revision,
        },
    })
}

pub fn reserved_root_group(command: &RootGroupCommand) -> ReservedClass {
    if matches!(command, RootGroupCommand::TargetBootstrap { .. }) {
        ReservedClass::Reserved
    } else {
        ReservedClass::Ordinary
    }
}

pub fn reserved_archive_control(
    command: &crate::receipt::archive::control::ArchiveControlCommand,
    max_command_bytes: usize,
) -> Result<ReservedClass, CodecError> {
    Ok(if command.is_root_backup_control(max_command_bytes)? {
        ReservedClass::Reserved
    } else {
        ReservedClass::Ordinary
    })
}

pub fn source_dispatch_time_mut(command: &mut SourceAuthorityCommand) -> Option<&mut InstantValue> {
    if matches!(
        &command.intent,
        SourceIntent::AttestSubject(_)
            | SourceIntent::Accept(_)
            | SourceIntent::Prepare(_)
            | SourceIntent::Stage(_)
            | SourceIntent::Task(_)
            | SourceIntent::TaskFrame(_)
            | SourceIntent::RevokeInsertRestrict(_)
            | SourceIntent::ManagedIcebergCatalog(_)
            | SourceIntent::FileSpace(_)
            | SourceIntent::StorageProfile(_)
            | SourceIntent::External(_)
            | SourceIntent::DeclareSnapshot(_)
            | SourceIntent::Quality(_)
            | SourceIntent::QualityResult(_)
            | SourceIntent::QualityAudit(_)
            | SourceIntent::TenantMembership(_)
            | SourceIntent::SecurityAudit(_)
            | SourceIntent::IndexPublication(_)
            | SourceIntent::IndexBuild(_)
            | SourceIntent::Generation(_)
            | SourceIntent::CompactionPage(_)
            | SourceIntent::PaimonPublication(_)
            | SourceIntent::TableMaintenance(_)
            | SourceIntent::Index(_)
            | SourceIntent::Embedding(_)
            | SourceIntent::AiModel(_)
            | SourceIntent::EventPublication(_)
            | SourceIntent::EventSlot(_)
            | SourceIntent::LanceOrdinarySlot(_)
            | SourceIntent::GeneratedPublication(_)
            | SourceIntent::LanceDeclaration(_)
            | SourceIntent::LanceNamespace(_)
            | SourceIntent::TrainingDataset(_)
            | SourceIntent::FeatureCatalog(_)
            | SourceIntent::StreamCheckpoint(_)
            | SourceIntent::MaterializationSeed(_)
            | SourceIntent::MaterializationRefresh(_)
            | SourceIntent::IcebergCreateSeed(_)
            | SourceIntent::OrdinaryIcebergAppend(_)
            | SourceIntent::MaterializationGc(_)
            | SourceIntent::MaterializationReader(_)
            | SourceIntent::Materialization(_)
            | SourceIntent::Stream(_)
            | SourceIntent::StageImport(_)
            | SourceIntent::Cdc(_)
            | SourceIntent::PaimonDropEmpty(_)
            | SourceIntent::PaimonDropPublished(_)
            | SourceIntent::PaimonRename(_)
            | SourceIntent::PaimonAddColumn(_)
            | SourceIntent::PaimonCreate(_)
            | SourceIntent::Privilege(_)
            | SourceIntent::LineageDelivery(_)
            | SourceIntent::Semantic(_)
    ) {
        Some(&mut command.observed_at)
    } else {
        None
    }
}

pub fn floor_recovery_phase(
    command: &FloorAdvanceCommand,
) -> Result<Option<RecoveryPhase>, CodecError> {
    Ok(Some(match command.details()?.1 {
        FloorAdvanceAction::Begin { .. } => RecoveryPhase::FloorBegin,
        FloorAdvanceAction::Release(proof) => RecoveryPhase::FloorTerminal(proof.pending.created),
        FloorAdvanceAction::Cancel { attempt, .. } => RecoveryPhase::FloorTerminal(attempt.created),
    }))
}

pub fn scope_release_recovery_phase(
    command: &crate::scope::recovery::release::ScopeRecoveryReleaseCommand,
) -> Result<Option<RecoveryPhase>, CodecError> {
    Ok(Some(RecoveryPhase::ScopeRelease(
        command.proof()?.pending.created,
    )))
}

pub fn role_recovery_phase(
    command: &crate::snapshot::role::ScopedAdminRoleCommand,
) -> Result<Option<RecoveryPhase>, CodecError> {
    let (intent, _) = command.details()?;
    Ok(match intent.action {
        RoleAction::IssueFloorAdvance { attempt, .. } => {
            Some(RecoveryPhase::Role(attempt, intent.route.scope_id))
        }
        _ => None,
    })
}

pub fn grant_recovery_phase(
    command: &crate::snapshot::role::GrantSnapshotInstallCommand,
) -> Result<Option<RecoveryPhase>, CodecError> {
    let (intent, _) = command.details()?;
    Ok(match intent.action {
        GrantAction::IssueFloorAdvance { attempt, .. } => Some(RecoveryPhase::Grant(
            attempt,
            intent.route.scope_id,
            intent.target.node_id,
        )),
        _ => None,
    })
}

pub fn anchor_recovery_phase(
    command: &crate::root::anchor::RootRecoveryAnchorCommand,
) -> Result<Option<RecoveryPhase>, CodecError> {
    Ok(Some(RecoveryPhase::Anchor(command.intent()?.operation_id)))
}

pub fn emergency_recovery_phase(
    command: &crate::root::emergency::RootEmergencyCommand,
) -> Result<Option<RecoveryPhase>, CodecError> {
    Ok(Some(RecoveryPhase::Emergency(
        command.intent()?.operation_id,
    )))
}

pub fn root_group_bootstrap_phase(command: &RootGroupCommand) -> Option<RootBootstrapPhase> {
    match command {
        RootGroupCommand::Root(_) => None,
        RootGroupCommand::TargetBootstrap { .. } => Some(RootBootstrapPhase::TargetBootstrap),
    }
}
