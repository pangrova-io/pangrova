//! Scope routing, canonical command dispatch and typed results shared by Meta domains.
//! Stable intent bytes are encoded independently of the RPC representation.
use crate::storage::{CodecError, Cursor};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const FEATURE_RENEW_OWNED: u64 = 1;
pub(crate) const MAX_ID_BYTES: usize = 128;
pub(crate) const MAX_TEXT_BYTES: usize = 4096;

// Keep the public protocol type stable for persisted commands and RPCs.
pub use crate::codec::InstantValue;

fn java_blank(c: char) -> bool {
    matches!(c,'\u{0009}'..='\u{000d}'|'\u{001c}'..='\u{001f}'|'\u{0020}'|'\u{1680}'|'\u{2000}'..='\u{2006}'|'\u{2008}'..='\u{200a}'|'\u{2028}'..='\u{2029}'|'\u{205f}'|'\u{3000}')
}
pub(crate) fn text(s: &str) -> Result<(), CodecError> {
    if s.len() > MAX_TEXT_BYTES || s.chars().all(java_blank) {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
pub(crate) fn opaque(b: &[u8]) -> Result<(), CodecError> {
    if b.is_empty() || b.len() > MAX_ID_BYTES {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
pub(crate) fn framed(p: &mut Vec<u8>, b: &[u8]) -> Result<(), CodecError> {
    p.extend(
        u16::try_from(b.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    p.extend(b);
    Ok(())
}
pub(crate) fn read_frame(r: &mut Cursor<'_>, max: usize) -> Result<Vec<u8>, CodecError> {
    let len = usize::from(r.u16()?);
    if len > max {
        return Err(CodecError::Bounds);
    }
    Ok(r.take(len)?.to_vec())
}
pub(crate) fn read_text(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, MAX_TEXT_BYTES)?).map_err(|_| CodecError::Utf8)?;
    text(&s)?;
    Ok(s)
}

/// Cluster, physical group and scope identity with their committed routing fences.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetaScopeRoute {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub scope_id: Vec<u8>,
    pub owner_epoch: u64,
    pub directory_revision: u64,
    pub authority_epoch: u64,
}
impl MetaScopeRoute {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.cluster_incarnation)?;
        opaque(&self.group_id)?;
        opaque(&self.scope_id)?;
        if self.owner_epoch == 0 || self.directory_revision == 0 || self.authority_epoch == 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.cluster_incarnation)?;
        framed(p, &self.group_id)?;
        framed(p, &self.scope_id)?;
        p.extend(self.owner_epoch.to_be_bytes());
        p.extend(self.directory_revision.to_be_bytes());
        p.extend(self.authority_epoch.to_be_bytes());
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            cluster_incarnation: read_frame(r, MAX_ID_BYTES)?,
            group_id: read_frame(r, MAX_ID_BYTES)?,
            scope_id: read_frame(r, MAX_ID_BYTES)?,
            owner_epoch: r.u64()?,
            directory_revision: r.u64()?,
            authority_epoch: r.u64()?,
        };
        v.validate()?;
        Ok(v)
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum TypedCommand {
    QueryJournal(crate::journal::command::QueryJournalCommand),
    FloorAdvance(crate::group::floor::advance::FloorAdvanceCommand),
    Worker(crate::worker::WorkerCommand),
    ArchiveControl(crate::receipt::archive::control::ArchiveControlCommand),
    RootActor(crate::root::actor::RootActorCommand),
    RootGenesis(crate::root::genesis::RootGenesisCommand),
    RootGenesisReady(crate::root::genesis::RootGenesisReadyCommand),
    RootGenesisRetention(crate::root::genesis::RootGenesisRetentionCommand),
    SnapshotInstallGrant(crate::snapshot::role::GrantSnapshotInstallCommand),
    SnapshotArchiveAdminRole(crate::snapshot::role::ScopedAdminRoleCommand),
    RootScope(crate::root::scope::RootScopeCommand),
    CoordinatorMembership(crate::coordinator::CoordinatorMembershipCommand),
    RootRecoveryAnchor(crate::root::anchor::RootRecoveryAnchorCommand),
    ExecutionOwner(crate::execution::owner::ExecutionOwnerCommand),
    ScopeRecoveryRelease(crate::scope::recovery::release::ScopeRecoveryReleaseCommand),
    RootEmergency(crate::root::emergency::RootEmergencyCommand),
    SourceAuthority(crate::source::publication::SourceAuthorityCommand),
    SourceBootstrap(crate::source::bootstrap::command::SourceBootstrapCommand),
    RootGroup(crate::group::provision::RootGroupCommand),
    TaskWindow(crate::task::window::TaskWindowCommand),
}
impl fmt::Debug for TypedCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::QueryJournal(_) => "TypedCommand::QueryJournal",
            Self::FloorAdvance(_) => "TypedCommand::FloorAdvance",
            Self::ScopeRecoveryRelease(_) => "TypedCommand::ScopeRecoveryRelease",
            Self::RootEmergency(_) => "TypedCommand::RootEmergency",
            Self::SourceAuthority(_) => "TypedCommand::SourceAuthority",
            Self::SourceBootstrap(_) => "TypedCommand::SourceBootstrap",
            Self::RootGroup(_) => "TypedCommand::RootGroup",
            Self::Worker(_) => "TypedCommand::Worker",
            Self::ArchiveControl(_) => "TypedCommand::ArchiveControl",
            Self::RootActor(_) => "TypedCommand::RootActor",
            Self::RootGenesis(_) => "TypedCommand::RootGenesis",
            Self::RootGenesisReady(_) => "TypedCommand::RootGenesisReady",
            Self::RootGenesisRetention(_) => "TypedCommand::RootGenesisRetention",
            Self::RootScope(_) => "TypedCommand::RootScope",
            Self::CoordinatorMembership(_) => "TypedCommand::CoordinatorMembership",
            Self::RootRecoveryAnchor(_) => "TypedCommand::RootRecoveryAnchor",
            Self::ExecutionOwner(_) => "TypedCommand::ExecutionOwner",
            Self::SnapshotInstallGrant(_) => "TypedCommand::SnapshotInstallGrant",
            Self::SnapshotArchiveAdminRole(_) => "TypedCommand::SnapshotArchiveAdminRole",
            Self::TaskWindow(_) => "TypedCommand::TaskWindow",
        })
    }
}
impl fmt::Display for TypedCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::QueryJournal(_) => "QueryJournal",
            Self::FloorAdvance(_) => "FloorAdvance",
            Self::ScopeRecoveryRelease(_) => "ScopeRecoveryRelease",
            Self::RootEmergency(_) => "RootEmergency",
            Self::SourceAuthority(_) => "SourceAuthority",
            Self::SourceBootstrap(_) => "SourceBootstrap",
            Self::RootGroup(_) => "RootGroup",
            Self::Worker(_) => "Worker",
            Self::ArchiveControl(_) => "ArchiveControl",
            Self::RootActor(_) => "RootActor",
            Self::RootGenesis(_) => "RootGenesis",
            Self::RootGenesisReady(_) => "RootGenesisReady",
            Self::RootGenesisRetention(_) => "RootGenesisRetention",
            Self::RootScope(_) => "RootScope",
            Self::CoordinatorMembership(_) => "CoordinatorMembership",
            Self::RootRecoveryAnchor(_) => "RootRecoveryAnchor",
            Self::ExecutionOwner(_) => "ExecutionOwner",
            Self::SnapshotInstallGrant(_) => "SnapshotInstallGrant",
            Self::SnapshotArchiveAdminRole(_) => "SnapshotArchiveAdminRole",
            Self::TaskWindow(_) => "TaskWindow",
        })
    }
}
impl TypedCommand {
    pub fn required_features(&self) -> u64 {
        match self {
            Self::QueryJournal(_) => {
                crate::journal::command::QueryJournalCommand::REQUIRED_FEATURES
            }
            Self::FloorAdvance(_) => {
                crate::group::floor::advance::FloorAdvanceCommand::REQUIRED_FEATURES
            }
            Self::ScopeRecoveryRelease(_) => {
                crate::root::directory::FEATURE_ROOT_DIRECTORY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            }
            Self::RootEmergency(_) => {
                crate::root::anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES
            }
            Self::SourceAuthority(_) => crate::source::publication::REQUIRED_FEATURES,
            Self::SourceBootstrap(_) => {
                crate::source::bootstrap::command::SourceBootstrapCommand::REQUIRED_FEATURES
            }
            Self::RootGroup(_) => crate::group::provision::RootGroupCommand::REQUIRED_FEATURES,
            Self::Worker(_) => {
                crate::worker::FEATURE_WORKER_REGISTRY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::watch::FEATURE_WATCH_JOURNAL
                    | crate::root::directory::FEATURE_ROOT_DIRECTORY
            }
            Self::ArchiveControl(_) => {
                crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                    | crate::root::directory::FEATURE_ROOT_DIRECTORY
            }
            Self::SnapshotInstallGrant(_) | Self::SnapshotArchiveAdminRole(_) => {
                crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                    | crate::root::directory::FEATURE_ROOT_DIRECTORY
            }
            Self::RootGenesisRetention(_) => {
                crate::root::directory::FEATURE_ROOT_DIRECTORY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                    | FEATURE_RENEW_OWNED
            }
            Self::RootActor(_) | Self::RootGenesis(_) | Self::RootGenesisReady(_) => {
                crate::root::directory::FEATURE_ROOT_DIRECTORY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
            }
            Self::RootScope(v) => v.required_features(),
            Self::CoordinatorMembership(_) => {
                crate::coordinator::CoordinatorMembershipCommand::REQUIRED_FEATURES
            }
            Self::RootRecoveryAnchor(_) => {
                crate::root::anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES
            }
            Self::ExecutionOwner(_) => {
                crate::execution::owner::ExecutionOwnerCommand::REQUIRED_FEATURES
            }
            Self::TaskWindow(_) => crate::task::window::TaskWindowCommand::REQUIRED_FEATURES,
        }
    }
    pub fn activation_version(&self) -> u64 {
        match self {
            Self::QueryJournal(v) => v.activation_version,
            Self::FloorAdvance(v) => v.activation_version,
            Self::ScopeRecoveryRelease(_) => {
                crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION
            }
            Self::RootEmergency(_) => crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION,
            Self::SourceAuthority(v) => v.activation_version,
            Self::SourceBootstrap(v) => v.activation_version,
            Self::RootGroup(v) => v.activation_version(),
            Self::Worker(v) => v.activation_version,
            Self::ArchiveControl(v) => v.activation_version,
            Self::RootActor(v) => v.activation_version,
            Self::RootGenesis(_) | Self::RootGenesisReady(_) | Self::RootGenesisRetention(_) => {
                crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION
            }
            Self::RootScope(v) => v.activation_version,
            Self::CoordinatorMembership(v) => v.activation_version,
            Self::RootRecoveryAnchor(v) => v.activation_version,
            Self::ExecutionOwner(v) => v.activation_version,
            Self::SnapshotInstallGrant(v) => v.activation_version,
            Self::SnapshotArchiveAdminRole(v) => v.activation_version,
            Self::TaskWindow(v) => v.activation_version,
        }
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match self {
            Self::QueryJournal(v) => {
                p.extend(36u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::FloorAdvance(v) => {
                p.extend(35u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::ScopeRecoveryRelease(v) => {
                p.extend(16u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootEmergency(v) => {
                p.extend(18u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::SourceAuthority(v) => {
                p.extend(v.discriminator().to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::SourceBootstrap(v) => {
                p.extend(32u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootGroup(v) => {
                p.extend(33u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::Worker(v) => {
                p.extend(2u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::ArchiveControl(v) => {
                p.extend(3u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootActor(v) => {
                p.extend(10u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootGenesis(v) => {
                p.extend(11u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootGenesisRetention(v) => {
                p.extend(14u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootGenesisReady(v) => {
                p.extend(13u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::ExecutionOwner(v) => {
                p.extend(19u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootRecoveryAnchor(v) => {
                p.extend(17u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::CoordinatorMembership(v) => {
                p.extend(15u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::RootScope(v) => {
                p.extend(12u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::SnapshotInstallGrant(v) => {
                p.extend(20u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::SnapshotArchiveAdminRole(v) => {
                p.extend(21u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
            Self::TaskWindow(v) => {
                p.extend(38u16.to_be_bytes());
                p.extend(v.encode_payload(max.checked_sub(2).ok_or(CodecError::Bounds)?)?);
            }
        }
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        p: &[u8],
        features: u64,
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(p);
        let v = match r.u16()? {
            36 => {
                if features != crate::journal::command::QueryJournalCommand::REQUIRED_FEATURES {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::QueryJournal(
                    crate::journal::command::QueryJournalCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            35 => {
                if features != crate::group::floor::advance::FloorAdvanceCommand::REQUIRED_FEATURES
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::FloorAdvance(
                    crate::group::floor::advance::FloorAdvanceCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            16 => {
                if features
                    != (crate::root::directory::FEATURE_ROOT_DIRECTORY
                        | crate::receipt::archive::retention::FEATURE_ARCHIVE
                        | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::ScopeRecoveryRelease(
                    crate::scope::recovery::release::ScopeRecoveryReleaseCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            18 => {
                if features != (crate::root::anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES) {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootEmergency(
                    crate::root::emergency::RootEmergencyCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            tag @ (22..=31 | 37 | 40 | 41 | 42) => {
                if features != crate::source::publication::REQUIRED_FEATURES {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                let v = crate::source::publication::SourceAuthorityCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?;
                if v.discriminator() != tag {
                    return Err(CodecError::Kind);
                }
                Self::SourceAuthority(v)
            }
            32 => {
                if features!=(crate::source::bootstrap::command::SourceBootstrapCommand::REQUIRED_FEATURES){return Err(CodecError::Feature)}
                let len = r.rest.len();
                Self::SourceBootstrap(
                    crate::source::bootstrap::command::SourceBootstrapCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            33 => {
                if features != (crate::group::provision::RootGroupCommand::REQUIRED_FEATURES) {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootGroup(crate::group::provision::RootGroupCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?)
            }
            2 => {
                if features
                    != (crate::worker::FEATURE_WORKER_REGISTRY
                        | crate::receipt::archive::retention::FEATURE_ARCHIVE
                        | crate::watch::FEATURE_WATCH_JOURNAL
                        | crate::root::directory::FEATURE_ROOT_DIRECTORY)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::Worker(crate::worker::WorkerCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?)
            }
            3 => {
                if features
                    != (crate::receipt::archive::retention::FEATURE_ARCHIVE
                        | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                        | crate::root::directory::FEATURE_ROOT_DIRECTORY)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::ArchiveControl(
                    crate::receipt::archive::control::ArchiveControlCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            10 => {
                if features
                    != (crate::root::directory::FEATURE_ROOT_DIRECTORY
                        | crate::receipt::archive::retention::FEATURE_ARCHIVE)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootActor(crate::root::actor::RootActorCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?)
            }
            11 => {
                if features
                    != (crate::root::directory::FEATURE_ROOT_DIRECTORY
                        | crate::receipt::archive::retention::FEATURE_ARCHIVE)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootGenesis(crate::root::genesis::RootGenesisCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?)
            }
            14 => {
                if features
                    != (crate::root::directory::FEATURE_ROOT_DIRECTORY
                        | crate::receipt::archive::retention::FEATURE_ARCHIVE
                        | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                        | FEATURE_RENEW_OWNED)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootGenesisRetention(
                    crate::root::genesis::RootGenesisRetentionCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            13 => {
                if features
                    != (crate::root::directory::FEATURE_ROOT_DIRECTORY
                        | crate::receipt::archive::retention::FEATURE_ARCHIVE)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootGenesisReady(
                    crate::root::genesis::RootGenesisReadyCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            20 => {
                if features
                    != (crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                        | crate::root::directory::FEATURE_ROOT_DIRECTORY)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::SnapshotInstallGrant(
                    crate::snapshot::role::GrantSnapshotInstallCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            21 => {
                if features
                    != (crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
                        | crate::root::directory::FEATURE_ROOT_DIRECTORY)
                {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::SnapshotArchiveAdminRole(
                    crate::snapshot::role::ScopedAdminRoleCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            19 => {
                if features != crate::execution::owner::ExecutionOwnerCommand::REQUIRED_FEATURES {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::ExecutionOwner(
                    crate::execution::owner::ExecutionOwnerCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            17 => {
                if features != crate::root::anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::RootRecoveryAnchor(
                    crate::root::anchor::RootRecoveryAnchorCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            15 => {
                if features != crate::coordinator::CoordinatorMembershipCommand::REQUIRED_FEATURES {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::CoordinatorMembership(
                    crate::coordinator::CoordinatorMembershipCommand::decode_payload(
                        r.take(len)?,
                        activation_version,
                        max.checked_sub(2).ok_or(CodecError::Bounds)?,
                    )?,
                )
            }
            12 => {
                let len = r.rest.len();
                Self::RootScope(crate::root::scope::RootScopeCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    features,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?)
            }
            38 => {
                if features != crate::task::window::TaskWindowCommand::REQUIRED_FEATURES {
                    return Err(CodecError::Feature);
                }
                let len = r.rest.len();
                Self::TaskWindow(crate::task::window::TaskWindowCommand::decode_payload(
                    r.take(len)?,
                    activation_version,
                    max.checked_sub(2).ok_or(CodecError::Bounds)?,
                )?)
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        Ok(v)
    }
}

/// Immutable anchor facts returned by an operation. Replaying this receipt must
/// preserve the original expiry. Current use still requires a live owner fence.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AnchorReceipt {
    pub execution_id: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fencing_token: i64,
    pub acquired_at: InstantValue,
    pub expires_at: InstantValue,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum TypedResponse {
    QueryJournal(crate::journal::command::QueryJournalReceipt),
    QueryJournalEntered {
        receipt: crate::journal::command::QueryJournalReceipt,
    },
    SourceAuthority(crate::source::publication::SourceAuthorityReceipt),
    SourceAuthorityRejected {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        reason: crate::source::publication::SourceAuthorityRejection,
    },
    SourceStageEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    CatalogConfigEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    SourceTaskEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    RootEmergency(crate::root::emergency::RootEmergencyReceipt),
    RootGroup(crate::group::provision::RootGroupReceipt),
    ExecutionOwner(crate::execution::owner::ExecutionOwnerReceipt),
    ExecutionOwnerRejected {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        reason: crate::execution::owner::ExecutionOwnerRejection,
    },
    RootRetentionRejected {
        applied_revision: u64,
        reason: crate::root::genesis::RootRetentionRejection,
    },
    RootRecoveryAnchor(crate::root::anchor::RootRecoveryAnchorReceipt),
    CoordinatorMembership(crate::coordinator::CoordinatorMembershipReceipt),
    CoordinatorMembershipRejected {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        reason: crate::coordinator::CoordinatorMembershipRejection,
    },
    RootScope(crate::root::scope::RootScopeReceipt),
    SnapshotAdmin {
        applied_revision: u64,
        outcome: crate::snapshot::role::AdminOutcome,
    },
    RootActor(crate::root::actor::RootActorReceipt),
    RootActorRejected {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        reason: crate::root::actor::RootActorRejection,
    },
    ArchiveUnavailable {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
    },
    ArchiveControl {
        applied_revision: u64,
        sequence: u64,
        outcome: crate::receipt::archive::control::ArchiveControlOutcome,
    },
    Worker(crate::worker::WorkerReceipt),
    ControlApplied {
        applied_revision: u64,
    },
    TaskWindow(crate::task::window::TaskWindowReceipt),
    TaskWindowRejected {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        reason: crate::task::window::TaskWindowRejection,
    },
    NotAdmitted {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
    },
    #[cfg(test)]
    RenewOwned {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        anchors: Vec<AnchorReceipt>,
    },
    #[cfg(test)]
    Rejected {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        reason: RenewalRejection,
    },
}

#[cfg(test)]
mod renewal_fixture;
#[cfg(test)]
pub(crate) use renewal_fixture::fixture;
#[cfg(test)]
pub use renewal_fixture::{RenewOwnedCommand, RenewOwnedIntent, RenewalRejection};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::{CoordinatorFence, CoordinatorIdentity};
    use crate::execution::owner::{ExecutionAction, ExecutionOwnerCommand, ExecutionOwnerIntent};
    fn intent() -> ExecutionOwnerIntent {
        ExecutionOwnerIntent {
            operation_id: b"op-a".to_vec(),
            execution_id: String::new(),
            owner: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: " coordinator-执行 ".into(),
                    incarnation: "inc-ß".into(),
                },
                generation: 1,
                token: 3,
            },
            absolute_deadline: InstantValue {
                epoch_second: 1798000000,
                nano: 1000,
            },
            action: ExecutionAction::RenewOwned {
                lease_millis: 30_000,
            },
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group-A".to_vec(),
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: (1u64 << 63) + 1,
            directory_revision: 3,
            authority_epoch: 4,
        }
    }
    fn typed(i: &ExecutionOwnerIntent, route: MetaScopeRoute) -> Result<TypedCommand, CodecError> {
        ExecutionOwnerCommand::from_intent(
            i,
            route,
            [7; 32],
            2,
            InstantValue {
                epoch_second: 1798000000,
                nano: 0,
            },
            1,
            None,
        )
        .map(TypedCommand::ExecutionOwner)
    }
    #[test]
    fn exact_stable_intent_and_route_rebind() {
        let i = intent();
        let a = typed(&i, route()).unwrap();
        let mut reroute = route();
        reroute.group_id = b"group-B".to_vec();
        reroute.owner_epoch += 1;
        reroute.directory_revision += 1;
        let b = typed(&i, reroute).unwrap();
        let ar = a.encode_payload(32768).unwrap();
        assert_ne!(ar, b.encode_payload(32768).unwrap());
        for change in 0..6 {
            let mut j = i.clone();
            match change {
                0 => j.operation_id.push(1),
                1 => j.owner.identity.coordinator_id.push('x'),
                2 => j.owner.identity.incarnation.push('x'),
                3 => j.owner.generation += 1,
                4 => {
                    j.action = ExecutionAction::RenewOwned {
                        lease_millis: 30001,
                    }
                }
                _ => j.absolute_deadline.nano += 1000,
            };
            assert_ne!(j.digest().unwrap(), i.digest().unwrap());
        }
        assert_eq!(
            TypedCommand::decode_payload(&ar, a.required_features(), 1, 32768).unwrap(),
            a
        );
        assert!(TypedCommand::decode_payload(&ar, 0, 1, 32768).is_err());
        assert!(TypedCommand::decode_payload(&ar, a.required_features(), 0, 32768).is_err());
    }
    #[test]
    fn reject_bad_digest_scope_expiry_input_and_bounds() {
        let TypedCommand::ExecutionOwner(good) = typed(&intent(), route()).unwrap() else {
            panic!()
        };
        for change in 0..7 {
            let mut x = good.clone();
            match change {
                0 => x.intent_sha256[0] ^= 1,
                1 => x.route.scope_id.push(1),
                2 => x.observed_at = intent().absolute_deadline,
                3 => x.enrollment_revision = 0,
                4 => x.certificate_sha256 = [0; 32],
                5 => x.observed_at.nano = 999,
                _ => x.route.owner_epoch = 0,
            };
            assert!(x.intent().is_err(), "change {change}");
        }
        let typed = TypedCommand::ExecutionOwner(good);
        let bytes = typed.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&bytes, typed.required_features(), 1, 1),
            Err(CodecError::Bounds)
        );
        let mut obsolete = bytes;
        obsolete[..2].copy_from_slice(&1u16.to_be_bytes());
        assert_eq!(
            TypedCommand::decode_payload(&obsolete, typed.required_features(), 1, 32768),
            Err(CodecError::Kind)
        );
    }
}
#[cfg(test)]
mod common_worker_entry_test {
    use super::*;
    use crate::storage::entry::{EntryBody, EntryLimits, PersistedEntry};
    use crate::storage::{MembershipLimits, PersistedLogId};
    use crate::worker::{
        WorkerAction, WorkerCommand, WorkerFence, WorkerIdentity, WorkerIntent,
        FEATURE_WORKER_REGISTRY,
    };
    #[test]
    fn worker_command_same_typed_entry_and_strict_activation() {
        let mut route = fixture().route;
        route.scope_id = crate::worker::WORKER_REGISTRY_SCOPE.to_vec();
        let identity = WorkerIdentity {
            worker_id: "worker-执行".into(),
            admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
            incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
        };
        let intent = WorkerIntent {
            scope_id: route.scope_id.clone(),
            operation_id: b"worker-op".to_vec(),
            identity: identity.clone(),
            action: WorkerAction::Renew {
                expected: WorkerFence {
                    identity,
                    generation: 4,
                    token: 5,
                },
                lease_millis: 30000,
            },
            absolute_deadline: InstantValue {
                epoch_second: 120,
                nano: 123_456,
            },
        };
        let authority = crate::worker::WorkerAdmissionAuthority {
            certificate_sha256: [1; 32],
            enrollment_revision: 1,
            enrollment_sha256: [2; 32],
            root_authority_epoch: 1,
            registry_authority_epoch: route.authority_epoch,
            permanent_process_sha256: [3; 32],
        };
        let c = TypedCommand::Worker(WorkerCommand {
            archive_evidence: None,
            authority,
            route,
            intent_sha256: intent.digest().unwrap(),
            intent,
            observed_at: InstantValue {
                epoch_second: 100,
                nano: 123_000,
            },
            activation_version: 1,
        });
        let limits = EntryLimits {
            max_entry_payload_bytes: 65536,
            max_command_bytes: 32768,
            membership: MembershipLimits {
                max_configs: 2,
                max_voters_per_config: 4,
                max_nodes: 4,
                max_endpoint_bytes: 128,
                max_payload_bytes: 4096,
            },
            supported_features: FEATURE_RENEW_OWNED
                | FEATURE_WORKER_REGISTRY
                | crate::receipt::archive::retention::FEATURE_ARCHIVE
                | crate::watch::FEATURE_WATCH_JOURNAL
                | crate::root::directory::FEATURE_ROOT_DIRECTORY,
        };
        let entry = PersistedEntry {
            log_id: PersistedLogId {
                term: 1,
                node_id: 2,
                index: 3,
            },
            body: EntryBody::Normal(c.clone()),
        };
        let bytes = entry.encode(limits).unwrap();
        assert_eq!(PersistedEntry::decode(3, &bytes, limits).unwrap(), entry);
        assert_eq!(
            PersistedEntry::decode(
                3,
                &bytes,
                EntryLimits {
                    supported_features: FEATURE_RENEW_OWNED,
                    ..limits
                }
            ),
            Err(CodecError::Feature)
        );
        let p = c.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&p, FEATURE_RENEW_OWNED, 1, 32768),
            Err(CodecError::Feature)
        );
        assert_eq!(
            TypedCommand::decode_payload(
                &p,
                FEATURE_WORKER_REGISTRY
                    | crate::receipt::archive::retention::FEATURE_ARCHIVE
                    | crate::watch::FEATURE_WATCH_JOURNAL
                    | crate::root::directory::FEATURE_ROOT_DIRECTORY,
                1,
                32768
            )
            .unwrap(),
            c
        );
    }
}
