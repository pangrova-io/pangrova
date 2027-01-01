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
pub(crate) fn canonical_uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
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

mod metadata;
pub use metadata::{PersistedCommand, RecoveryPhase, ReservedClass, RootBootstrapPhase};

macro_rules! typed_tag_value {
    ($lit:literal, $v:expr) => {
        ($lit as u16)
    };
    (dynamic, $v:expr) => {
        $v.discriminator()
    };
}
macro_rules! typed_tag_pattern {
    ($lit:literal) => {
        $lit
    };
    (dynamic) => {
        22..=31 | 37 | 40..=46 | 48..=61 | 63..=72 | 74..=76 | 78 | 108
    };
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandTagSpec {
    Fixed(u16),
    Dynamic,
}
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct CommandMetadataSpec {
    pub variant: &'static str,
    pub tag: CommandTagSpec,
    pub features_check: bool,
    pub required_features: Option<u64>,
}
#[cfg(test)]
macro_rules! typed_tag_spec {
    ($lit:literal) => {
        CommandTagSpec::Fixed($lit)
    };
    (dynamic) => {
        CommandTagSpec::Dynamic
    };
}

// Single declarative variant table: wire tag, feature requirement, activation
// version, decoding body, reservation class, dispatch timestamp, recovery phase
// and root bootstrap phase are declared once per variant.
macro_rules! typed_command_table {
    (
        ($bind:ident, $max:ident, $raw:ident, $act:ident, $feat:ident, $tag_var:ident, $max_sub:ident),
        $(
            $variant:ident($ty:path) {
                tag: $tag_spec:tt,
                features_check: $features_check:literal,
                features: $features:expr,
                activation: $activation:expr,
                decode: $decode:expr,
                reserved: $reserved:expr,
                dispatch: $dispatch:expr,
                recovery: $recovery:expr,
                bootstrap: $bootstrap:expr,
            }
        ),+ $(,)?
    ) => {
        #[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
        pub enum TypedCommand {
            $( $variant($ty), )+
        }
        impl fmt::Debug for TypedCommand {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self {
                    $( Self::$variant(_) => concat!("TypedCommand::", stringify!($variant)), )+
                })
            }
        }
        impl fmt::Display for TypedCommand {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self {
                    $( Self::$variant(_) => stringify!($variant), )+
                })
            }
        }
        #[allow(unused_variables)]
        impl TypedCommand {
            pub fn command_tag(&self) -> u16 {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            typed_tag_value!($tag_spec, $bind)
                        }
                    )+
                }
            }
            pub fn required_features(&self) -> u64 {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind: Option<&$ty> = Some(__v);
                            $features
                        }
                    )+
                }
            }
            pub fn activation_version(&self) -> u64 {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            $activation
                        }
                    )+
                }
            }
            pub fn reserved_class(
                &self,
                $max: usize,
            ) -> Result<ReservedClass, CodecError> {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            $reserved
                        }
                    )+
                }
            }
            pub fn dispatch_time_mut(&mut self) -> Option<&mut InstantValue> {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            $dispatch
                        }
                    )+
                }
            }
            pub fn recovery_phase(&self) -> Result<Option<RecoveryPhase>, CodecError> {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            $recovery
                        }
                    )+
                }
            }
            pub fn root_bootstrap_phase(&self) -> Option<RootBootstrapPhase> {
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            $bootstrap
                        }
                    )+
                }
            }
            pub fn encode_payload(&self, $max: usize) -> Result<Vec<u8>, CodecError> {
                let mut p = Vec::new();
                match self {
                    $(
                        Self::$variant(__v) => {
                            let $bind = __v;
                            let tag = typed_tag_value!($tag_spec, $bind);
                            // Never persist a command whose tag the log cannot route.
                            if !matches!(tag, typed_tag_pattern!($tag_spec)) {
                                return Err(CodecError::Kind);
                            }
                            p.extend(tag.to_be_bytes());
                            p.extend($bind.encode_payload(
                                $max.checked_sub(2).ok_or(CodecError::Bounds)?,
                            )?);
                        }
                    )+
                }
                if p.len() > $max {
                    return Err(CodecError::Bounds);
                }
                Ok(p)
            }
            pub fn decode_payload(
                p: &[u8],
                $feat: u64,
                $act: u64,
                $max: usize,
            ) -> Result<Self, CodecError> {
                if p.len() > $max {
                    return Err(CodecError::Bounds);
                }
                let mut r = Cursor::new(p);
                let $tag_var = r.u16()?;
                let variant = match $tag_var {
                    $(
                        typed_tag_pattern!($tag_spec) => {
                            let $bind: Option<&$ty> = None;
                            if $features_check && $feat != $features {
                                return Err(CodecError::Feature);
                            }
                            let $max_sub = $max.checked_sub(2).ok_or(CodecError::Bounds)?;
                            let len = r.rest.len();
                            let $raw = r.take(len)?;
                            $decode
                        }
                    )+
                    _ => return Err(CodecError::Kind),
                };
                r.finish()?;
                Ok(variant)
            }
        }
        impl PersistedCommand for TypedCommand {
            fn command_tag(&self) -> u16 {
                TypedCommand::command_tag(self)
            }
            fn command_features(&self) -> u64 {
                TypedCommand::required_features(self)
            }
            fn command_activation_version(&self) -> u64 {
                TypedCommand::activation_version(self)
            }
            fn reserved_class(
                &self,
                $max: usize,
            ) -> Result<ReservedClass, CodecError> {
                TypedCommand::reserved_class(self, $max)
            }
            fn dispatch_time_mut(&mut self) -> Option<&mut InstantValue> {
                TypedCommand::dispatch_time_mut(self)
            }
            fn recovery_phase(&self) -> Result<Option<RecoveryPhase>, CodecError> {
                TypedCommand::recovery_phase(self)
            }
            fn root_bootstrap_phase(&self) -> Option<RootBootstrapPhase> {
                TypedCommand::root_bootstrap_phase(self)
            }
        }
        #[cfg(test)]
        #[allow(unused_variables)]
        pub(crate) fn metadata_catalog() -> Vec<CommandMetadataSpec> {
            let mut entries = Vec::new();
            $(
                {
                    let $bind: Option<&$ty> = None;
                    let required_features = if $features_check { Some({ $features }) } else { None };
                    entries.push(CommandMetadataSpec {
                        variant: stringify!($variant),
                        tag: typed_tag_spec!($tag_spec),
                        features_check: $features_check,
                        required_features,
                    });
                }
            )+
            entries
        }
    };
}

typed_command_table! {
    (command, max_command_bytes, raw, activation_version, features, tag, max_sub),

    QueryJournal(crate::journal::command::QueryJournalCommand) {
        tag: 36,
        features_check: true,
        features: crate::journal::command::QueryJournalCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::QueryJournal(<crate::journal::command::QueryJournalCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: Some(&mut command.observed_at),
        recovery: Ok(None),
        bootstrap: None,
    },
    FloorAdvance(crate::group::floor::advance::FloorAdvanceCommand) {
        tag: 35,
        features_check: true,
        features: crate::group::floor::advance::FloorAdvanceCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::FloorAdvance(<crate::group::floor::advance::FloorAdvanceCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: None,
        recovery: metadata::floor_recovery_phase(command),
        bootstrap: None,
    },
    Worker(crate::worker::WorkerCommand) {
        tag: 2,
        features_check: true,
        features: crate::worker::FEATURE_WORKER_REGISTRY
            | crate::receipt::archive::retention::FEATURE_ARCHIVE
            | crate::watch::FEATURE_WATCH_JOURNAL
            | crate::root::directory::FEATURE_ROOT_DIRECTORY,
        activation: command.activation_version,
        decode: Self::Worker(<crate::worker::WorkerCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: Some(&mut command.observed_at),
        recovery: Ok(None),
        bootstrap: None,
    },
    ArchiveControl(crate::receipt::archive::control::ArchiveControlCommand) {
        tag: 3,
        features_check: true,
        features: crate::receipt::archive::retention::FEATURE_ARCHIVE
            | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            | crate::root::directory::FEATURE_ROOT_DIRECTORY,
        activation: command.activation_version,
        decode: Self::ArchiveControl(<crate::receipt::archive::control::ArchiveControlCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: metadata::reserved_archive_control(command, max_command_bytes),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: None,
    },
    RootActor(crate::root::actor::RootActorCommand) {
        tag: 10,
        features_check: true,
        features: crate::root::directory::FEATURE_ROOT_DIRECTORY
            | crate::receipt::archive::retention::FEATURE_ARCHIVE,
        activation: command.activation_version,
        decode: Self::RootActor(<crate::root::actor::RootActorCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: metadata::reserved_root_actor(&command.route.scope_id, &command.intent),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: None,
    },
    RootGenesis(crate::root::genesis::RootGenesisCommand) {
        tag: 11,
        features_check: true,
        features: crate::root::directory::FEATURE_ROOT_DIRECTORY
            | crate::receipt::archive::retention::FEATURE_ARCHIVE,
        activation: crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION,
        decode: Self::RootGenesis(<crate::root::genesis::RootGenesisCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Reserved),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: Some(RootBootstrapPhase::Genesis),
    },
    RootGenesisReady(crate::root::genesis::RootGenesisReadyCommand) {
        tag: 13,
        features_check: true,
        features: crate::root::directory::FEATURE_ROOT_DIRECTORY
            | crate::receipt::archive::retention::FEATURE_ARCHIVE,
        activation: crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION,
        decode: Self::RootGenesisReady(<crate::root::genesis::RootGenesisReadyCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Reserved),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: Some(RootBootstrapPhase::Ready),
    },
    RootGenesisRetention(crate::root::genesis::RootGenesisRetentionCommand) {
        tag: 14,
        features_check: true,
        features: crate::root::directory::FEATURE_ROOT_DIRECTORY
            | crate::receipt::archive::retention::FEATURE_ARCHIVE
            | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            | FEATURE_RENEW_OWNED,
        activation: crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION,
        decode: Self::RootGenesisRetention(<crate::root::genesis::RootGenesisRetentionCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Reserved),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: Some(RootBootstrapPhase::Retention),
    },
    SnapshotInstallGrant(crate::snapshot::role::GrantSnapshotInstallCommand) {
        tag: 20,
        features_check: true,
        features: crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            | crate::root::directory::FEATURE_ROOT_DIRECTORY,
        activation: command.activation_version,
        decode: Self::SnapshotInstallGrant(<crate::snapshot::role::GrantSnapshotInstallCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(metadata::reserved_route(&command.details()?.0.route.scope_id)),
        dispatch: None,
        recovery: metadata::grant_recovery_phase(command),
        bootstrap: None,
    },
    SnapshotArchiveAdminRole(crate::snapshot::role::ScopedAdminRoleCommand) {
        tag: 21,
        features_check: true,
        features: crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT
            | crate::root::directory::FEATURE_ROOT_DIRECTORY,
        activation: command.activation_version,
        decode: Self::SnapshotArchiveAdminRole(<crate::snapshot::role::ScopedAdminRoleCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(metadata::reserved_route(&command.details()?.0.route.scope_id)),
        dispatch: None,
        recovery: metadata::role_recovery_phase(command),
        bootstrap: None,
    },
    RootScope(crate::root::scope::RootScopeCommand) {
        tag: 12,
        features_check: false,
        features: command.expect("RootScope command").required_features(),
        activation: command.activation_version,
        decode: Self::RootScope(crate::root::scope::RootScopeCommand::decode_payload(
            raw, activation_version, features, max_sub,
        )?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: None,
    },
    CoordinatorMembership(crate::coordinator::CoordinatorMembershipCommand) {
        tag: 15,
        features_check: true,
        features: crate::coordinator::CoordinatorMembershipCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::CoordinatorMembership(<crate::coordinator::CoordinatorMembershipCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: Some(&mut command.observed_at),
        recovery: Ok(None),
        bootstrap: None,
    },
    RootRecoveryAnchor(crate::root::anchor::RootRecoveryAnchorCommand) {
        tag: 17,
        features_check: true,
        features: crate::root::anchor::RootRecoveryAnchorCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::RootRecoveryAnchor(<crate::root::anchor::RootRecoveryAnchorCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(metadata::reserved_route(&command.route.scope_id)),
        dispatch: None,
        recovery: metadata::anchor_recovery_phase(command),
        bootstrap: None,
    },
    ExecutionOwner(crate::execution::owner::ExecutionOwnerCommand) {
        tag: 19,
        features_check: true,
        features: crate::execution::owner::ExecutionOwnerCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::ExecutionOwner(<crate::execution::owner::ExecutionOwnerCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: Some(&mut command.observed_at),
        recovery: Ok(None),
        bootstrap: None,
    },
    ScopeRecoveryRelease(crate::scope::recovery::release::ScopeRecoveryReleaseCommand) {
        tag: 16,
        features_check: true,
        features: crate::root::directory::FEATURE_ROOT_DIRECTORY
            | crate::receipt::archive::retention::FEATURE_ARCHIVE
            | crate::snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
        activation: crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION,
        decode: Self::ScopeRecoveryRelease(<crate::scope::recovery::release::ScopeRecoveryReleaseCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: None,
        recovery: metadata::scope_release_recovery_phase(command),
        bootstrap: None,
    },
    RootEmergency(crate::root::emergency::RootEmergencyCommand) {
        tag: 18,
        features_check: true,
        features: metadata::ROOT_EMERGENCY_REQUIRED_FEATURES,
        activation: crate::root::genesis::RootGenesisCommand::ACTIVATION_VERSION,
        decode: Self::RootEmergency(<crate::root::emergency::RootEmergencyCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(metadata::reserved_route(&command.intent()?.route.scope_id)),
        dispatch: None,
        recovery: metadata::emergency_recovery_phase(command),
        bootstrap: None,
    },
    SourceAuthority(crate::source::publication::SourceAuthorityCommand) {
        tag: dynamic,
        features_check: true,
        features: crate::source::publication::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: {
            let v = crate::source::publication::SourceAuthorityCommand::decode_payload(
                raw, activation_version, max_sub,
            )?;
            if v.discriminator() != tag {
                return Err(CodecError::Kind);
            }
            Self::SourceAuthority(v)
        },
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: metadata::source_dispatch_time_mut(command),
        recovery: Ok(None),
        bootstrap: None,
    },
    SourceBootstrap(crate::source::bootstrap::command::SourceBootstrapCommand) {
        tag: 32,
        features_check: true,
        features: crate::source::bootstrap::command::SourceBootstrapCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::SourceBootstrap(<crate::source::bootstrap::command::SourceBootstrapCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: None,
    },
    RootGroup(crate::group::provision::RootGroupCommand) {
        tag: 33,
        features_check: true,
        features: crate::group::provision::RootGroupCommand::REQUIRED_FEATURES,
        activation: command.activation_version(),
        decode: Self::RootGroup(<crate::group::provision::RootGroupCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(metadata::reserved_root_group(command)),
        dispatch: None,
        recovery: Ok(None),
        bootstrap: metadata::root_group_bootstrap_phase(command),
    },
    Shuffle(crate::shuffle::registration::ShuffleCommand) {
        tag: 39,
        features_check: true,
        features: crate::shuffle::registration::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::Shuffle(crate::shuffle::registration::ShuffleCommand::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: Some(&mut command.observed_at),
        recovery: Ok(None),
        bootstrap: None,
    },
    TaskWindow(crate::task::window::TaskWindowCommand) {
        tag: 38,
        features_check: true,
        features: crate::task::window::TaskWindowCommand::REQUIRED_FEATURES,
        activation: command.activation_version,
        decode: Self::TaskWindow(<crate::task::window::TaskWindowCommand>::decode_payload(raw, activation_version, max_sub)?),
        reserved: Ok(ReservedClass::Ordinary),
        dispatch: Some(&mut command.observed_at),
        recovery: Ok(None),
        bootstrap: None,
    },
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
    QualityResultEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    GeneratedPublicationEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    IcebergCreateSeedEntered { receipt: crate::source::publication::SourceAuthorityReceipt },
    NativeProviderEntered {receipt:crate::source::publication::SourceAuthorityReceipt},
    OrdinaryIcebergAppendEntered { receipt: crate::source::publication::SourceAuthorityReceipt },
    MaterializationModeChangeEntered {receipt:crate::source::publication::SourceAuthorityReceipt},
    MaterializationEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    EventPublicationEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    EventSlotEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    PaimonPublicationEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    TrainingDatasetEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    LanceOrdinarySlotEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    StreamEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    SemanticEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    SourceTaskEntered {
        receipt: crate::source::publication::SourceAuthorityReceipt,
    },
    RootEmergency(crate::root::emergency::RootEmergencyReceipt),
    RootGroup(crate::group::provision::RootGroupReceipt),
    ExecutionOwner(crate::execution::owner::ExecutionOwnerReceipt),
    ScheduledQualityScan {
        operation_id: Vec<u8>,
        intent_sha256: [u8; 32],
        applied_revision: u64,
        next: Option<crate::execution::owner::ScheduledQualityCursor>,
    },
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
    Shuffle(Box<crate::shuffle::record::Receipt>),
    ShuffleRejected(crate::shuffle::record::Refusal),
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
    LanceBlobReadControlEntered { receipt: crate::source::publication::SourceAuthorityReceipt },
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
    #[test]
    fn every_variant_has_unique_tag_and_declared_feature_mapping() {
        use std::collections::BTreeSet;
        let catalog = metadata_catalog();
        assert_eq!(catalog.len(), 21);
        let names: BTreeSet<_> = catalog.iter().map(|entry| entry.variant).collect();
        assert_eq!(names.len(), catalog.len());
        let mut fixed = BTreeSet::new();
        for entry in &catalog {
            if let CommandTagSpec::Fixed(tag) = entry.tag {
                assert!(
                    fixed.insert(tag),
                    "duplicate tag {tag} for {}",
                    entry.variant
                );
            }
        }
        let dynamic_range = |tag: u16| matches!(tag, typed_tag_pattern!(dynamic));
        for tag in &fixed {
            assert!(
                !dynamic_range(*tag),
                "fixed tag {tag} overlaps the dynamic SourceAuthority range"
            );
        }
        let mut feature_variants = 0;
        for entry in &catalog {
            if entry.features_check {
                let features = entry
                    .required_features
                    .expect("checked variant declares mask");
                let tag = match entry.tag {
                    CommandTagSpec::Fixed(tag) => tag,
                    CommandTagSpec::Dynamic => 22,
                };
                assert_eq!(
                    TypedCommand::decode_payload(&tag.to_be_bytes(), features ^ 1, 0, 4096),
                    Err(CodecError::Feature),
                    "feature gate for {}",
                    entry.variant
                );
                feature_variants += 1;
            } else {
                assert_eq!(entry.variant, "RootScope");
                assert!(entry.required_features.is_none());
            }
        }
        assert_eq!(feature_variants, 20);
        assert!(catalog.iter().any(
            |entry| entry.variant == "SourceAuthority" && entry.tag == CommandTagSpec::Dynamic
        ));
    }
    #[test]
    fn lineage_delivery_raft_tag_enters_the_source_authority_decoder() {
        assert_eq!(
            TypedCommand::decode_payload(
                &48u16.to_be_bytes(),
                crate::source::publication::REQUIRED_FEATURES ^ 1,
                0,
                4096,
            ),
            Err(CodecError::Feature)
        );
        for tag in (49u16..=61).chain(63..=72).chain(74..=76).chain([78]) {
            assert_eq!(
                TypedCommand::decode_payload(
                    &tag.to_be_bytes(),
                    crate::source::publication::REQUIRED_FEATURES ^ 1,
                    0,
                    4096,
                ),
                Err(CodecError::Feature),
                "unroutable source tag {tag}",
            );
        }
    }
    #[test]
    fn reserved_route_classifies_only_the_root_directory_scope() {
        assert_eq!(
            metadata::reserved_route(crate::root::directory::ROOT_DIRECTORY_SCOPE),
            ReservedClass::Reserved
        );
        assert_eq!(
            metadata::reserved_route(b"ordinary-scope"),
            ReservedClass::Ordinary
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
        let mut c = TypedCommand::Worker(WorkerCommand {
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
        let dispatch = c.dispatch_time_mut().unwrap();
        assert_eq!(dispatch.epoch_second, 100);
        dispatch.epoch_second = 101;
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
