//! Canonical archive control command, not a general remote KV transaction.
//! Actual ingress must authenticate the specific original archive actor role;
//! normal command operation identity and receipt namespace remain separate.
use super::index::coverage::extension::{CoverageExtensionKind, ExtensionObservation};
use super::*;
use super::{
    index::OriginalPath,
    transfer::{ArchiveAuthority, RecoveryVerifiedEvidence, SlotKind},
};
use crate::{command::MetaScopeRoute, object::ImmutableObjectTarget, storage::PersistedLogId};
use serde::{Deserialize, Serialize};
/// Bounded sparse physical path plus typed leaf/actor/target framing.
pub const MIN_ARCHIVE_COMMAND_BYTES: usize = 2 * 1024 * 1024;

/// Complete canonical StepCoverage command envelope, including both raw
/// immutable objects and fixed original retention proofs. Same actual
/// actor/route bounds as the canonical command and no payload truncation.
pub fn minimum_coverage_command_bytes(max_receipt_payload: usize) -> Result<usize, CodecError> {
    let route = 3 * (2 + crate::command::MAX_ID_BYTES) + 24;
    let actor = 3 * (2 + crate::command::MAX_TEXT_BYTES) + 8 + 2 * 32;
    let provider = 3 * 32 + 8;
    let evidence = 2 * (32 + 3 * 12);
    let fixed = 2 + route + 12 + 2 * 32 + 4 + actor + 4 + 1 + 32 + provider + 2 * 4 + evidence;
    fixed
        .checked_add(crate::index::pages::MAX_PAGE_BYTES)
        .and_then(|v| {
            v.checked_add(crate::storage::max_encoded_envelope_bytes(max_receipt_payload).ok()?)
        })
        .ok_or(CodecError::Bounds)
}

#[derive(Clone, Debug)]
pub enum ArchiveAction {
    RootBackup(super::backup::RootBackupAction),
    BeginCoverage {
        expected_safety: Hash,
        provider: super::transfer::ProviderIdentity,
        required: InstantValue,
    },
    StepCoverage {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
        evidence: super::index::coverage::CoveragePageEvidence,
    },
    CompleteCoverage {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
    },
    CancelCoverage {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
    },
    PrepareCoverageExtension {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
        evidence: super::index::coverage::CoveragePageEvidence,
    },
    StartCoverageExtension {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
        kind: CoverageExtensionKind,
        deadline: InstantValue,
    },
    AdmitCoverageExtension {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
        kind: CoverageExtensionKind,
        start: PersistedLogId,
        claim: Hash,
    },
    ObserveCoverageExtension {
        expected_progress: Hash,
        provider: super::transfer::ProviderIdentity,
        kind: CoverageExtensionKind,
        claim: Hash,
        observation: ExtensionObservation,
        evidence: RecoveryVerifiedEvidence,
    },
    AdvanceWatermark,
    IssueSafetyBarrier {
        backup: super::backup::proof::VerifiedBackupCoverage,
    },
    RebindRecoveryBarrier {
        sequence: u64,
        prior_barrier_sha256: Hash,
        backup: super::backup::proof::VerifiedBackupCoverage,
        receipt: Option<RecoveryVerifiedEvidence>,
        index: Option<RecoveryVerifiedEvidence>,
    },
    Begin {
        operation_id: Vec<u8>,
        target: ImmutableObjectTarget,
    },
    ClaimRecovery {
        sequence: u64,
    },
    Start {
        sequence: u64,
        kind: SlotKind,
        absolute_deadline: InstantValue,
    },
    ProviderAdmit {
        sequence: u64,
        kind: SlotKind,
        start_log: PersistedLogId,
        provider: super::transfer::ProviderIdentity,
        claim_id: Hash,
    },
    Acknowledge {
        sequence: u64,
        kind: SlotKind,
        claim: super::transfer::ProviderAdmission,
        original: ImmutableObjectRef,
    },
    Confirm {
        sequence: u64,
        kind: SlotKind,
        original: ImmutableObjectRef,
        observed_sha256: Hash,
        retention: super::safety::FixedRetentionEvidence,
    },
    ReserveIndex {
        sequence: u64,
        leaf: ArchiveLeaf,
        path: OriginalPath,
        target: ImmutableObjectTarget,
    },
    Retire {
        sequence: u64,
        leaf: ArchiveLeaf,
        path: OriginalPath,
        index: ImmutableObjectRef,
    },
}
fn optional_evidence(
    p: &mut Vec<u8>,
    value: &Option<RecoveryVerifiedEvidence>,
    max: u64,
) -> Result<(), CodecError> {
    match value {
        None => p.push(0),
        Some(v) => {
            p.push(1);
            v.append(p, max)?
        }
    }
    Ok(())
}
fn read_evidence(
    r: &mut Cursor<'_>,
    max: u64,
) -> Result<Option<RecoveryVerifiedEvidence>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(RecoveryVerifiedEvidence::read(r, max)?)),
        _ => Err(CodecError::Kind),
    }
}
fn append_kind(p: &mut Vec<u8>, kind: SlotKind) {
    p.push(match kind {
        SlotKind::Receipt => 1,
        SlotKind::Index => 2,
    });
}
fn read_kind(r: &mut Cursor<'_>) -> Result<SlotKind, CodecError> {
    match r.u8()? {
        1 => Ok(SlotKind::Receipt),
        2 => Ok(SlotKind::Index),
        _ => Err(CodecError::Kind),
    }
}
fn seq(p: &mut Vec<u8>, sequence: u64) -> Result<(), CodecError> {
    if sequence == 0 {
        return Err(CodecError::Bounds);
    }
    p.extend(sequence.to_be_bytes());
    Ok(())
}
fn bytes(p: &mut Vec<u8>, raw: &[u8]) -> Result<(), CodecError> {
    p.extend(
        u32::try_from(raw.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    p.extend(raw);
    Ok(())
}
fn read_bytes<'a>(r: &mut Cursor<'a>, max: usize) -> Result<&'a [u8], CodecError> {
    let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
    if n > max {
        return Err(CodecError::Bounds);
    }
    r.take(n)
}

impl ArchiveAction {
    pub fn is_coverage(&self) -> bool {
        matches!(
            self,
            ArchiveAction::BeginCoverage { .. }
                | ArchiveAction::StepCoverage { .. }
                | ArchiveAction::CompleteCoverage { .. }
                | ArchiveAction::CancelCoverage { .. }
                | ArchiveAction::PrepareCoverageExtension { .. }
                | ArchiveAction::StartCoverageExtension { .. }
                | ArchiveAction::AdmitCoverageExtension { .. }
                | ArchiveAction::ObserveCoverageExtension { .. }
        )
    }
    pub fn is_receipt_transfer(&self) -> bool {
        matches!(
            self,
            ArchiveAction::Begin { .. }
                | ArchiveAction::Start { .. }
                | ArchiveAction::ProviderAdmit { .. }
                | ArchiveAction::Acknowledge { .. }
                | ArchiveAction::Confirm { .. }
                | ArchiveAction::ReserveIndex { .. }
                | ArchiveAction::Retire { .. }
        )
    }
    pub fn requires_live_ordinary_floor(&self) -> bool {
        !self.is_coverage()
            && !matches!(
                self,
                Self::RootBackup(_) | Self::Acknowledge { .. } | Self::ClaimRecovery { .. }
            )
    }
    fn encode(&self, limits: ArchiveLimits) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match self {
            Self::RootBackup(v) => v.append(&mut p)?,
            Self::BeginCoverage {
                expected_safety,
                provider,
                required,
            } => {
                if *expected_safety == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                required.validate()?;
                p.push(18);
                p.extend(expected_safety);
                provider.append(&mut p)?;
                required.append(&mut p);
            }
            Self::StepCoverage {
                expected_progress,
                provider,
                evidence,
            } => {
                if *expected_progress == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(19);
                p.extend(expected_progress);
                provider.append(&mut p)?;
                evidence.append(&mut p, limits)?;
            }
            Self::PrepareCoverageExtension {
                expected_progress,
                provider,
                evidence,
            } => {
                if *expected_progress == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(22);
                p.extend(expected_progress);
                provider.append(&mut p)?;
                evidence.append(&mut p, limits)?;
            }
            Self::StartCoverageExtension {
                expected_progress,
                provider,
                kind,
                deadline,
            } => {
                if *expected_progress == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                deadline.validate()?;
                p.push(23);
                p.extend(expected_progress);
                provider.append(&mut p)?;
                kind.append(&mut p);
                deadline.append(&mut p);
            }
            Self::AdmitCoverageExtension {
                expected_progress,
                provider,
                kind,
                start,
                claim,
            } => {
                if [*expected_progress, *claim].contains(&[0; 32]) || start.index == 0 {
                    return Err(CodecError::Inconsistent);
                }
                p.push(24);
                p.extend(expected_progress);
                provider.append(&mut p)?;
                kind.append(&mut p);
                start.append_payload(&mut p);
                p.extend(claim);
            }
            Self::ObserveCoverageExtension {
                expected_progress,
                provider,
                kind,
                claim,
                observation,
                evidence,
            } => {
                if [*expected_progress, *claim].contains(&[0; 32]) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(25);
                p.extend(expected_progress);
                provider.append(&mut p)?;
                kind.append(&mut p);
                p.extend(claim);
                observation.append(&mut p);
                evidence.append(&mut p, limits.max_object_bytes)?;
            }
            Self::CancelCoverage {
                expected_progress,
                provider,
            } => {
                if *expected_progress == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(21);
                p.extend(expected_progress);
                provider.append(&mut p)?;
            }
            Self::CompleteCoverage {
                expected_progress,
                provider,
            } => {
                if *expected_progress == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.push(20);
                p.extend(expected_progress);
                provider.append(&mut p)?;
            }
            Self::AdvanceWatermark => p.push(8),
            Self::IssueSafetyBarrier { backup } => {
                p.push(9);
                backup.append(&mut p)?;
            }
            Self::RebindRecoveryBarrier {
                sequence,
                prior_barrier_sha256,
                backup,
                receipt,
                index,
            } => {
                p.push(10);
                seq(&mut p, *sequence)?;
                if *prior_barrier_sha256 == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(prior_barrier_sha256);
                backup.append(&mut p)?;
                optional_evidence(&mut p, receipt, limits.max_object_bytes)?;
                optional_evidence(&mut p, index, limits.max_object_bytes)?;
            }
            Self::Begin {
                operation_id,
                target,
            } => {
                opaque(operation_id)?;
                p.push(1);
                framed(&mut p, operation_id)?;
                target.append(&mut p, limits.max_object_bytes)?;
            }
            Self::ClaimRecovery { sequence } => {
                p.push(2);
                seq(&mut p, *sequence)?;
            }
            Self::Start {
                sequence,
                kind,
                absolute_deadline,
            } => {
                p.push(3);
                seq(&mut p, *sequence)?;
                append_kind(&mut p, *kind);
                absolute_deadline.validate()?;
                if absolute_deadline.nano % 1000 != 0 {
                    return Err(CodecError::Bounds);
                }
                absolute_deadline.append(&mut p);
            }
            Self::ProviderAdmit {
                sequence,
                kind,
                start_log,
                provider,
                claim_id,
            } => {
                p.push(26);
                seq(&mut p, *sequence)?;
                append_kind(&mut p, *kind);
                if start_log.index == 0 || *claim_id == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                start_log.append_payload(&mut p);
                provider.append(&mut p)?;
                p.extend(claim_id);
            }
            Self::Acknowledge {
                sequence,
                kind,
                claim,
                original,
            } => {
                p.push(4);
                seq(&mut p, *sequence)?;
                append_kind(&mut p, *kind);
                claim.append(&mut p)?;
                original.append(&mut p, limits.max_object_bytes)?;
            }
            Self::Confirm {
                sequence,
                kind,
                original,
                observed_sha256,
                retention,
            } => {
                p.push(5);
                seq(&mut p, *sequence)?;
                append_kind(&mut p, *kind);
                original.append(&mut p, limits.max_object_bytes)?;
                if original.content_sha256 != *observed_sha256 {
                    return Err(CodecError::Checksum);
                }
                p.extend(observed_sha256);
                retention.append(&mut p)?;
                retention.require(
                    original,
                    retention.required_through,
                    retention.observed_at,
                    limits.max_object_bytes,
                )?;
            }
            Self::ReserveIndex {
                sequence,
                leaf,
                path,
                target,
            } => {
                p.push(6);
                seq(&mut p, *sequence)?;
                bytes(&mut p, &leaf.encode(limits)?)?;
                bytes(&mut p, &path.encode(limits)?)?;
                target.append(&mut p, limits.max_object_bytes)?;
            }
            Self::Retire {
                sequence,
                leaf,
                path,
                index,
            } => {
                p.push(7);
                seq(&mut p, *sequence)?;
                bytes(&mut p, &leaf.encode(limits)?)?;
                bytes(&mut p, &path.encode(limits)?)?;
                index.append(&mut p, limits.max_object_bytes)?;
            }
        }
        Ok(p)
    }
    fn decode(raw: &[u8], limits: ArchiveLimits) -> Result<Self, CodecError> {
        let mut r = Cursor::new(raw);
        let action = match r.u8()? {
            tag @ 11..=17 => Self::RootBackup(super::backup::RootBackupAction::read(tag, &mut r)?),
            27 => Self::RootBackup(super::backup::RootBackupAction::read(27, &mut r)?),
            18 => Self::BeginCoverage {
                expected_safety: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                required: InstantValue::read(&mut r)?,
            },
            19 => Self::StepCoverage {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                evidence: super::index::coverage::CoveragePageEvidence::read(&mut r, limits)?,
            },
            22 => Self::PrepareCoverageExtension {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                evidence: super::index::coverage::CoveragePageEvidence::read(&mut r, limits)?,
            },
            23 => Self::StartCoverageExtension {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                kind: CoverageExtensionKind::read(&mut r)?,
                deadline: InstantValue::read(&mut r)?,
            },
            24 => Self::AdmitCoverageExtension {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                kind: CoverageExtensionKind::read(&mut r)?,
                start: PersistedLogId::read_payload(&mut r)?,
                claim: hash(&mut r)?,
            },
            25 => Self::ObserveCoverageExtension {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                kind: CoverageExtensionKind::read(&mut r)?,
                claim: hash(&mut r)?,
                observation: ExtensionObservation::read(&mut r)?,
                evidence: RecoveryVerifiedEvidence::read(&mut r, limits.max_object_bytes)?,
            },
            21 => Self::CancelCoverage {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
            },
            20 => Self::CompleteCoverage {
                expected_progress: hash(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
            },
            8 => Self::AdvanceWatermark,
            9 => Self::IssueSafetyBarrier {
                backup: super::backup::proof::VerifiedBackupCoverage::read(&mut r)?,
            },
            10 => Self::RebindRecoveryBarrier {
                sequence: r.u64()?,
                prior_barrier_sha256: hash(&mut r)?,
                backup: super::backup::proof::VerifiedBackupCoverage::read(&mut r)?,
                receipt: read_evidence(&mut r, limits.max_object_bytes)?,
                index: read_evidence(&mut r, limits.max_object_bytes)?,
            },
            1 => Self::Begin {
                operation_id: read_frame(&mut r, MAX_OP_ID)?,
                target: ImmutableObjectTarget::read(&mut r, limits.max_object_bytes)?,
            },
            2 => Self::ClaimRecovery { sequence: r.u64()? },
            3 => Self::Start {
                sequence: r.u64()?,
                kind: read_kind(&mut r)?,
                absolute_deadline: InstantValue::read(&mut r)?,
            },
            26 => Self::ProviderAdmit {
                sequence: r.u64()?,
                kind: read_kind(&mut r)?,
                start_log: PersistedLogId::read_payload(&mut r)?,
                provider: super::transfer::ProviderIdentity::read(&mut r)?,
                claim_id: hash(&mut r)?,
            },
            4 => Self::Acknowledge {
                sequence: r.u64()?,
                kind: read_kind(&mut r)?,
                claim: super::transfer::ProviderAdmission::read(&mut r)?,
                original: ImmutableObjectRef::read(&mut r, limits.max_object_bytes)?,
            },
            5 => Self::Confirm {
                sequence: r.u64()?,
                kind: read_kind(&mut r)?,
                original: ImmutableObjectRef::read(&mut r, limits.max_object_bytes)?,
                observed_sha256: hash(&mut r)?,
                retention: super::safety::FixedRetentionEvidence::read(&mut r)?,
            },
            6 => Self::ReserveIndex {
                sequence: r.u64()?,
                leaf: ArchiveLeaf::decode(read_bytes(&mut r, limits.max_leaf_bytes)?, limits)?,
                path: OriginalPath::decode(
                    read_bytes(&mut r, crate::index::pages::MAX_PAGE_BYTES)?,
                    limits,
                )?,
                target: ImmutableObjectTarget::read(&mut r, limits.max_object_bytes)?,
            },
            7 => Self::Retire {
                sequence: r.u64()?,
                leaf: ArchiveLeaf::decode(read_bytes(&mut r, limits.max_leaf_bytes)?, limits)?,
                path: OriginalPath::decode(
                    read_bytes(&mut r, crate::index::pages::MAX_PAGE_BYTES)?,
                    limits,
                )?,
                index: ImmutableObjectRef::read(&mut r, limits.max_object_bytes)?,
            },
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if action.encode(limits)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(action)
    }
}
/// Exact typed control payload carried by the sole canonical normal entry.
/// `action` and `actor` are canonical bounded typed bytes (not generic RPC
/// data), validated again using the committed scope policy during Apply.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveControlCommand {
    pub route: MetaScopeRoute,
    pub activation_version: u64,
    pub observed_at: InstantValue,
    pub expected_root: Hash,
    pub expected_policy_sha256: Hash,
    actor: Vec<u8>,
    action: Vec<u8>,
}
impl ArchiveControlCommand {
    pub fn new(
        route: MetaScopeRoute,
        activation_version: u64,
        observed_at: InstantValue,
        expected_root: Hash,
        expected_policy_sha256: Hash,
        actor: &ArchiveAuthority,
        action: &ArchiveAction,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let mut a = Vec::new();
        actor.append(&mut a)?;
        let c = Self {
            route,
            activation_version,
            observed_at,
            expected_root,
            expected_policy_sha256,
            actor: a,
            action: action.encode(limits)?,
        };
        c.decode_for_policy(limits)?;
        Ok(c)
    }
    pub fn decode_for_policy(
        &self,
        limits: ArchiveLimits,
    ) -> Result<(ArchiveAuthority, ArchiveAction), CodecError> {
        self.route.validate()?;
        self.observed_at.validate()?;
        if self.observed_at.nano % 1000 != 0 || self.activation_version == 0 {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(&self.actor);
        let actor = ArchiveAuthority::read(&mut r)?;
        r.finish()?;
        let action = ArchiveAction::decode(&self.action, limits)?;
        match &action {
            ArchiveAction::RootBackup(_)
                if self.route.scope_id != crate::root::directory::ROOT_DIRECTORY_SCOPE =>
            {
                return Err(CodecError::Inconsistent)
            }
            ArchiveAction::ReserveIndex { leaf, .. } | ArchiveAction::Retire { leaf, .. }
                if leaf.scope_id != self.route.scope_id =>
            {
                return Err(CodecError::Inconsistent)
            }
            _ => (),
        };
        Ok((actor, action))
    }
    /// The typed tag belongs to the command budget, while the physical
    /// Raft entry header belongs only to storage accounting.
    fn action_for_command(&self, max_command_bytes: usize) -> Result<ArchiveAction, CodecError> {
        let limit = max_command_bytes
            .checked_sub(size_of::<u16>())
            .ok_or(CodecError::Bounds)?;
        self.checked_header(limit)?;
        Ok(self.decode_for_policy(Self::hard(limit))?.1)
    }
    pub fn requires_live_ordinary_floor(
        &self,
        max_command_bytes: usize,
    ) -> Result<bool, CodecError> {
        Ok(self
            .action_for_command(max_command_bytes)?
            .requires_live_ordinary_floor())
    }
    pub fn is_receipt_work_control(&self, max_command_bytes: usize) -> Result<bool, CodecError> {
        let action = self.action_for_command(max_command_bytes)?;
        Ok(action.is_receipt_transfer()
            || matches!(
                action,
                ArchiveAction::IssueSafetyBarrier { .. } | ArchiveAction::AdvanceWatermark
            ))
    }
    pub fn is_coverage_control(&self, max_command_bytes: usize) -> Result<bool, CodecError> {
        Ok(self.action_for_command(max_command_bytes)?.is_coverage())
    }
    pub fn is_root_backup_control(&self, max_command_bytes: usize) -> Result<bool, CodecError> {
        Ok(matches!(
            self.action_for_command(max_command_bytes)?,
            ArchiveAction::RootBackup(_)
        ))
    }
    fn hard(max: usize) -> ArchiveLimits {
        ArchiveLimits {
            max_object_bytes: 8 * 1024 * 1024,
            max_receipt_payload: max,
            max_roster_anchors: max / 40 + 1,
            max_leaf_bytes: crate::index::MAX_LEAF_BYTES,
        }
    }
    fn checked_header(&self, limit: usize) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        self.observed_at.append(&mut p);
        p.extend(self.expected_root);
        p.extend(self.expected_policy_sha256);
        // Both byte strings have a u32 length prefix. Classification must
        // check the same size without copying their potentially large bodies.
        let size = p
            .len()
            .checked_add(2 * size_of::<u32>())
            .and_then(|n| n.checked_add(self.actor.len()))
            .and_then(|n| n.checked_add(self.action.len()))
            .ok_or(CodecError::Bounds)?;
        if size > limit {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub(crate) fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        let mut p = self.checked_header(max)?;
        self.decode_for_policy(Self::hard(max))?;
        bytes(&mut p, &self.actor)?;
        bytes(&mut p, &self.action)?;
        Ok(p)
    }
    pub(crate) fn decode_payload(
        raw: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if raw.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let command = Self {
            route: MetaScopeRoute::read(&mut r)?,
            activation_version,
            observed_at: InstantValue::read(&mut r)?,
            expected_root: hash(&mut r)?,
            expected_policy_sha256: hash(&mut r)?,
            actor: read_bytes(&mut r, max)?.to_vec(),
            action: read_bytes(&mut r, max)?.to_vec(),
        };
        r.finish()?;
        command.decode_for_policy(Self::hard(max))?;
        if command.encode_payload(max)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(command)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ArchiveControlRejection {
    StaleRoute,
    StaleRoot,
    StalePolicy,
    ActorOrTransferUnavailable,
    HotReceiptUnknown,
    RetentionNotSafe,
    InvalidProof,
    UnknownHeld,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ArchiveControlOutcome {
    Updated {
        state_sha256: Hash,
    },
    Retired {
        root_commitment: Hash,
        receipt_sha256: Hash,
    },
    NotAdmitted(ArchiveControlRejection),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{TypedCommand, FEATURE_RENEW_OWNED},
        object::ObjectProvider,
        receipt::archive::retention::ArchiveGenesis,
        state::ReceiptBudget,
    };
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    #[test]
    fn recovery_has_distinct_canonical_action_and_exact_prior_barrier() {
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let limits = ArchiveLimits {
            max_object_bytes: 1024 * 1024,
            max_receipt_payload: 32768,
            max_roster_anchors: 8,
            max_leaf_bytes: 8192,
        };
        let actor = ArchiveAuthority {
            actor: super::super::transfer::ArchiveActor {
                execution_id: "execution".into(),
                owner_id: "owner".into(),
                owner_incarnation: "inc".into(),
                fencing_token: 2,
            },
            credential_sha256: [7; 32],
            scoped_role_sha256: [8; 32],
        };
        let backup =
            super::super::backup::proof::fixture_backup(b"cluster", b"group", 7, t(100), t(200));
        let action = ArchiveAction::RebindRecoveryBarrier {
            sequence: 1,
            prior_barrier_sha256: [9; 32],
            backup: backup.clone(),
            receipt: None,
            index: None,
        };
        let command = TypedCommand::ArchiveControl(
            ArchiveControlCommand::new(
                route.clone(),
                1,
                t(100),
                [1; 32],
                [2; 32],
                &actor,
                &action,
                limits,
            )
            .unwrap(),
        );
        let encoded = command.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&encoded, command.required_features(), 1, 32768).unwrap(),
            command
        );
        let idle = TypedCommand::ArchiveControl(
            ArchiveControlCommand::new(
                route.clone(),
                1,
                t(100),
                [1; 32],
                [2; 32],
                &actor,
                &ArchiveAction::IssueSafetyBarrier {
                    backup: backup.clone(),
                },
                limits,
            )
            .unwrap(),
        );
        assert_ne!(idle.encode_payload(32768).unwrap(), encoded);
        let malformed = ArchiveAction::RebindRecoveryBarrier {
            sequence: 1,
            prior_barrier_sha256: [0; 32],
            backup,
            receipt: None,
            index: None,
        };
        assert!(ArchiveControlCommand::new(
            route,
            1,
            t(100),
            [1; 32],
            [2; 32],
            &actor,
            &malformed,
            limits
        )
        .is_err());
    }
    #[test]
    fn one_canonical_control_and_normal_archive_sidecar_outside_stable_intent() {
        let route = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: crate::root::directory::EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let genesis = ArchiveGenesis::new(
            route.cluster_incarnation.clone(),
            route.scope_id.clone(),
            super::super::transfer::ArchiveNamespace {
                provider: ObjectProvider::S3,
                scope_sha256: [1; 32],
                key_prefix: "archive/original".into(),
            },
            t(100),
            1000,
            60000,
            1024 * 1024,
            8192,
        )
        .unwrap();
        let budget = ReceiptBudget {
            max_roster_anchors: 16,
            max_receipt_payload: 32768,
            max_count: 8,
            max_bytes: 65536,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        };
        let limits = genesis.retention.limits(&budget).unwrap();
        let actor = ArchiveAuthority {
            actor: super::super::transfer::ArchiveActor {
                execution_id: "execution".into(),
                owner_id: "owner".into(),
                owner_incarnation: "inc".into(),
                fencing_token: 1,
            },
            credential_sha256: [7; 32],
            scoped_role_sha256: [8; 32],
        };
        let command = TypedCommand::ArchiveControl(
            ArchiveControlCommand::new(
                route.clone(),
                1,
                t(101),
                genesis.root.commitment(limits).unwrap(),
                sha(&genesis.retention.encode(0).unwrap()),
                &actor,
                &ArchiveAction::AdvanceWatermark,
                limits,
            )
            .unwrap(),
        );
        let raw = command.encode_payload(32768).unwrap();
        let TypedCommand::ArchiveControl(control) = &command else {
            panic!("archive fixture");
        };
        let exact = raw.len();
        assert_eq!(control.is_coverage_control(exact), Ok(false));
        assert_eq!(control.is_receipt_work_control(exact), Ok(true));
        assert_eq!(control.is_root_backup_control(exact), Ok(false));
        assert_eq!(
            control.is_coverage_control(exact - 1),
            Err(CodecError::Bounds)
        );
        assert_eq!(
            control.is_receipt_work_control(exact - 1),
            Err(CodecError::Bounds)
        );
        assert_eq!(
            control.is_root_backup_control(exact - 1),
            Err(CodecError::Bounds)
        );
        assert_eq!(
            control.requires_live_ordinary_floor(exact - 1),
            Err(CodecError::Bounds)
        );
        assert_eq!(
            TypedCommand::decode_payload(&raw, command.required_features(), 1, 32768).unwrap(),
            command
        );
        assert!(TypedCommand::decode_payload(&raw, 0, 1, 32768).is_err());
        let mut malformed = raw.clone();
        malformed.push(0);
        assert!(
            TypedCommand::decode_payload(&malformed, command.required_features(), 1, 32768)
                .is_err()
        );
        use crate::coordinator::{CoordinatorFence, CoordinatorIdentity};
        use crate::execution::owner::{
            ExecutionAction, ExecutionOwnerCommand, ExecutionOwnerIntent,
        };

        let intent = ExecutionOwnerIntent {
            operation_id: b"op".to_vec(),
            execution_id: String::new(),
            owner: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: "owner".into(),
                    incarnation: "inc".into(),
                },
                generation: 1,
                token: 1,
            },
            action: ExecutionAction::RenewOwned { lease_millis: 1000 },
            absolute_deadline: t(120),
        };
        let digest = intent.digest().unwrap();
        let mut normal =
            ExecutionOwnerCommand::from_intent(&intent, route, [7; 32], 1, t(101), 1, None)
                .unwrap();
        let without = TypedCommand::ExecutionOwner(normal.clone())
            .encode_payload(32768)
            .unwrap();
        normal.archive_evidence = Some(genesis.empty_evidence(&budget).unwrap());
        assert_eq!(normal.intent().unwrap().digest().unwrap(), digest);
        let typed = TypedCommand::ExecutionOwner(normal);
        let with = typed.encode_payload(32768).unwrap();
        assert_ne!(without, with);
        assert_eq!(
            TypedCommand::decode_payload(&with, typed.required_features(), 1, 32768).unwrap(),
            typed
        );
        assert!(TypedCommand::decode_payload(&with, FEATURE_RENEW_OWNED, 1, 32768).is_err());
    }
}
