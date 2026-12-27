//! Exact original root-only Ready recovery backup: one discriminated active
//! archive owner/highwater, two immutable provider slots, one current
//! verified compact backup pointer. UNKNOWN never retries or guesses ACK.
pub mod proof;

use super::roster::{CapturedArchiveRoster, MAX_CAPTURED_ROSTER_BYTES};
use super::*;
use super::{
    backup::proof::VerifiedBackupCoverage,
    safety::FixedRetentionEvidence,
    transfer::{
        derive_provider_claim, ArchiveAuthority, ArchiveTransferState, OriginalProviderSlotKind,
        ProviderAdmission, ProviderDispatch, ProviderIdentity, SlotPhase, TransferSlot,
    },
};
use crate::scope::recovery::roster::RecoveryPurpose;
use crate::{
    command::InstantValue,
    object::ImmutableObjectTarget,
    root::directory::ROOT_DIRECTORY_SCOPE,
    snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
    snapshot::{SnapshotLimits, SnapshotManifest},
    state::{generation_prefix, AnchorState},
    storage::PersistedLogId,
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackupPurpose {
    InitialRoot,
    ScopeRecovery(RecoveryPurpose),
    FloorAdvance(crate::group::floor::advance::FloorAdvancePurpose),
}
impl BackupPurpose {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::InitialRoot => p.push(1),
            Self::ScopeRecovery(v) => {
                p.push(2);
                v.append(p)?
            }
            Self::FloorAdvance(v) => {
                p.push(3);
                v.append(p)?
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::InitialRoot),
            2 => Ok(Self::ScopeRecovery(RecoveryPurpose::read(r)?)),
            3 => Ok(Self::FloorAdvance(
                crate::group::floor::advance::FloorAdvancePurpose::read(r)?,
            )),
            _ => Err(CodecError::Kind),
        }
    }
    fn require_applied(&self, id: PersistedLogId) -> Result<(), CodecError> {
        match self {
            Self::ScopeRecovery(p) => {
                if !p.pending_created.at_or_before(id) || p.pending_created.index >= id.index {
                    return Err(CodecError::Inconsistent);
                }
            }
            Self::FloorAdvance(p) => p.require_capture(id)?,
            Self::InitialRoot => {}
        }
        Ok(())
    }
}
const MAX_BACKUP_STATE: usize = MAX_MANIFEST_BYTES + 80 * 1024 + 2 * MAX_CAPTURED_ROSTER_BYTES;
const MAX_OBJECT: u64 = i64::MAX as u64;
pub fn max_encoded_bytes() -> Result<usize, CodecError> {
    storage::max_encoded_envelope_bytes(MAX_BACKUP_STATE)
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackupSlotKind {
    Manifest,
    Content,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupCapture {
    pub purpose: BackupPurpose,
    pub applied: PersistedLogId,
    pub manifest_sha256: Hash,
    pub manifest_bytes: u64,
    pub content_sha256: Hash,
    pub content_bytes: u64,
    pub canonical_stream_sha256: Hash,
    pub required_through: InstantValue,
}
impl BackupCapture {
    pub fn from_manifest(
        purpose: BackupPurpose,
        manifest: &[u8],
        content_sha256: Hash,
        required_through: InstantValue,
        limits: SnapshotLimits,
        cluster: &[u8],
        group: &[u8],
    ) -> Result<Self, CodecError> {
        let body = SnapshotManifest::decode(manifest, limits)?;
        body.require_scope(cluster, group)?;
        let v = Self {
            purpose,
            applied: body.last_applied.ok_or(CodecError::Inconsistent)?,
            manifest_sha256: sha(manifest),
            manifest_bytes: u64::try_from(manifest.len()).map_err(|_| CodecError::Bounds)?,
            content_sha256,
            content_bytes: body.content.bytes,
            canonical_stream_sha256: body.content.sha256,
            required_through,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.required_through.validate()?;
        if self.applied.index == 0
            || self.manifest_bytes == 0
            || self.content_bytes == 0
            || self.manifest_bytes > MAX_OBJECT
            || self.content_bytes > MAX_OBJECT
            || self.required_through.nano % 1000 != 0
            || [
                self.manifest_sha256,
                self.content_sha256,
                self.canonical_stream_sha256,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.purpose.require_applied(self.applied)?;
        self.purpose.append(p)?;
        self.applied.append_payload(p);
        p.extend(self.manifest_sha256);
        p.extend(self.manifest_bytes.to_be_bytes());
        p.extend(self.content_sha256);
        p.extend(self.content_bytes.to_be_bytes());
        p.extend(self.canonical_stream_sha256);
        self.required_through.append(p);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            purpose: BackupPurpose::read(r)?,
            applied: PersistedLogId::read_payload(r)?,
            manifest_sha256: hash(r)?,
            manifest_bytes: r.u64()?,
            content_sha256: hash(r)?,
            content_bytes: r.u64()?,
            canonical_stream_sha256: hash(r)?,
            required_through: InstantValue::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_manifest(
        &self,
        raw: &[u8],
        limits: SnapshotLimits,
        cluster: &[u8],
        group: &[u8],
    ) -> Result<(), CodecError> {
        if Self::from_manifest(
            self.purpose.clone(),
            raw,
            self.content_sha256,
            self.required_through,
            limits,
            cluster,
            group,
        )? != *self
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Exact frozen capture derives both proposed immutable targets from the
    /// same original next reservation. This is preview only, never START.
    pub fn preview_target(
        &self,
        transfer: &ArchiveTransferState,
        kind: BackupSlotKind,
        max_archive_object: u64,
    ) -> Result<(u64, ImmutableObjectTarget), CodecError> {
        let next = transfer.reserve_root_backup(max_archive_object)?;
        let target = self.target(&next, next.highwater, kind)?;
        transfer.require_next_root_backup_target(
            next.highwater,
            kind,
            &target,
            max_archive_object,
        )?;
        Ok((next.highwater, target))
    }
    fn target(
        &self,
        transfer: &ArchiveTransferState,
        sequence: u64,
        kind: BackupSlotKind,
    ) -> Result<ImmutableObjectTarget, CodecError> {
        let (bytes, digest) = match kind {
            BackupSlotKind::Manifest => (self.manifest_bytes, self.manifest_sha256),
            BackupSlotKind::Content => (self.content_bytes, self.content_sha256),
        };
        let t = ImmutableObjectTarget {
            provider: transfer.namespace.provider,
            scope_sha256: transfer.namespace.scope_sha256,
            object_key: transfer.namespace.backup_key(
                &transfer.cluster_incarnation,
                &transfer.scope_id,
                sequence,
                kind == BackupSlotKind::Manifest,
            )?,
            size_bytes: i64::try_from(bytes).map_err(|_| CodecError::Bounds)?,
            content_sha256: digest,
        };
        t.validate(MAX_OBJECT)?;
        Ok(t)
    }
}
/// Never reused: exact original cluster/scope/sequence/slot/START and actual
/// provider enrollment/process derive the only admitted claim identifier.
pub fn provider_claim_id(
    transfer: &ArchiveTransferState,
    attempt: &RootBackupAttempt,
    sequence: u64,
    kind: BackupSlotKind,
    start_log: PersistedLogId,
    provider: &ProviderIdentity,
) -> Result<Hash, CodecError> {
    if transfer.active.backup_sequence() != Some(sequence) || attempt.sequence != sequence {
        return Err(CodecError::Inconsistent);
    }
    let route = &attempt.captured_archive.scope(ROOT_DIRECTORY_SCOPE)?.route;
    if route.cluster_incarnation != transfer.cluster_incarnation
        || route.scope_id != transfer.scope_id
    {
        return Err(CodecError::Inconsistent);
    }
    let (slot, purpose) = match kind {
        BackupSlotKind::Manifest => (&attempt.manifest, OriginalProviderSlotKind::BackupManifest),
        BackupSlotKind::Content => (&attempt.content, OriginalProviderSlotKind::BackupContent),
    };
    derive_provider_claim(
        route,
        sequence,
        purpose,
        None,
        slot,
        attempt.reserved_at,
        start_log,
        provider,
        MAX_OBJECT,
    )
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootBackupAttempt {
    pub sequence: u64,
    pub reserved_at: PersistedLogId,
    pub holder: ArchiveAuthority,
    pub capture: BackupCapture,
    pub canonical_manifest: Vec<u8>,
    pub captured_archive: CapturedArchiveRoster,
    pub manifest: TransferSlot,
    pub content: TransferSlot,
}
impl RootBackupAttempt {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.sequence == 0
            || self.capture.applied.index >= self.reserved_at.index
            || !self.capture.applied.at_or_before(self.reserved_at)
            || (!matches!(&self.content.phase, SlotPhase::Reserved)
                && !matches!(&self.manifest.phase, SlotPhase::Verified(..)))
        {
            return Err(CodecError::Inconsistent);
        }
        self.manifest.require_starter(&self.holder)?;
        self.content.require_starter(&self.holder)?;
        for slot in [&self.manifest, &self.content] {
            slot.require_reserved_at(
                self.reserved_at,
                slot.verified_at
                    .or(slot.acknowledged_at)
                    .or(slot.start_log())
                    .unwrap_or(self.reserved_at),
            )?;
            if slot.start_log().is_some()
                && slot.started_required_through != Some(self.capture.required_through)
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if !matches!(&self.content.phase, SlotPhase::Reserved) {
            let verified = self.manifest.verified_at.ok_or(CodecError::Inconsistent)?;
            let start = match &self.content.dispatch {
                ProviderDispatch::Started { start_log } => *start_log,
                ProviderDispatch::ProviderAdmitted(v) => v.start_log,
                _ => return Err(CodecError::Inconsistent),
            };
            if verified.index >= start.index || !verified.at_or_before(start) {
                return Err(CodecError::Inconsistent);
            }
        }
        p.extend(self.sequence.to_be_bytes());
        self.reserved_at.append_payload(p);
        self.holder.append(p)?;
        self.capture.append(p)?;
        if self.canonical_manifest.len() as u64 != self.capture.manifest_bytes
            || sha(&self.canonical_manifest) != self.capture.manifest_sha256
        {
            return Err(CodecError::Checksum);
        }
        manifest_bytes(p, &self.canonical_manifest)?;
        if self.captured_archive.captured != self.capture.applied {
            return Err(CodecError::Inconsistent);
        }
        self.captured_archive
            .require_backup_purpose(&self.capture.purpose)?;
        self.captured_archive.append(p)?;
        self.manifest.append(p, MAX_OBJECT)?;
        self.content.append(p, MAX_OBJECT)?;
        Ok(())
    }
    #[inline(never)]
    fn read(r: &mut Cursor<'_>) -> Result<Box<Self>, CodecError> {
        let v = Box::new(Self {
            sequence: r.u64()?,
            reserved_at: PersistedLogId::read_payload(r)?,
            holder: ArchiveAuthority::read(r)?,
            capture: BackupCapture::read(r)?,
            canonical_manifest: read_manifest(r)?,
            captured_archive: CapturedArchiveRoster::read(r)?,
            manifest: TransferSlot::read(r, MAX_OBJECT)?,
            content: TransferSlot::read(r, MAX_OBJECT)?,
        });
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn slot_mut(&mut self, kind: BackupSlotKind) -> &mut TransferSlot {
        match kind {
            BackupSlotKind::Manifest => &mut self.manifest,
            BackupSlotKind::Content => &mut self.content,
        }
    }
}
/// Compact historical chronology of two actually verified original slots.
/// No repeated refs, owner, phase tag, or authority. A completed pointer
/// cannot exist before both genuine terminal transitions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompletedBackupTransferCuts {
    pub reserved_at: PersistedLogId,
    manifest: crate::object::transfer::OriginalTransferCuts,
    manifest_admitted_at: PersistedLogId,
    content: crate::object::transfer::OriginalTransferCuts,
    content_admitted_at: PersistedLogId,
}
impl CompletedBackupTransferCuts {
    fn from_attempt(a: &RootBackupAttempt, finished: PersistedLogId) -> Result<Self, CodecError> {
        let admitted = |slot: &TransferSlot| match &slot.dispatch {
            ProviderDispatch::ProviderAdmitted(v) => Ok(v.admitted_log),
            _ => Err(CodecError::Inconsistent),
        };
        let v = Self {
            reserved_at: a.reserved_at,
            manifest: a.manifest.original_cuts()?,
            manifest_admitted_at: admitted(&a.manifest)?,
            content: a.content.original_cuts()?,
            content_admitted_at: admitted(&a.content)?,
        };
        v.require(a.capture.applied, finished)?;
        Ok(v)
    }
    fn require(
        &self,
        captured: PersistedLogId,
        finished: PersistedLogId,
    ) -> Result<(), CodecError> {
        use crate::object::transfer::OriginalTransferPhase::Verified;
        if captured.index >= self.reserved_at.index || !captured.at_or_before(self.reserved_at) {
            return Err(CodecError::Inconsistent);
        }
        for (cuts, admitted) in [
            (self.manifest, self.manifest_admitted_at),
            (self.content, self.content_admitted_at),
        ] {
            cuts.append(Verified, &mut Vec::new())?;
            cuts.require_reservation(self.reserved_at, finished)?;
            cuts.require_admission(admitted, finished)?;
        }
        let manifest_verified = self
            .manifest
            .verified_cut()
            .ok_or(CodecError::Inconsistent)?;
        let content_start = self.content.start_cut().ok_or(CodecError::Inconsistent)?;
        let content_verified = self
            .content
            .verified_cut()
            .ok_or(CodecError::Inconsistent)?;
        if manifest_verified.index >= content_start.index
            || !manifest_verified.at_or_before(content_start)
            || content_verified.index >= finished.index
            || !content_verified.at_or_before(finished)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        use crate::object::transfer::OriginalTransferPhase::Verified;
        self.reserved_at.append_payload(p);
        self.manifest.append(Verified, p)?;
        self.manifest_admitted_at.append_payload(p);
        self.content.append(Verified, p)?;
        self.content_admitted_at.append_payload(p);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        use crate::object::transfer::{OriginalTransferCuts, OriginalTransferPhase::Verified};
        Ok(Self {
            reserved_at: PersistedLogId::read_payload(r)?,
            manifest: OriginalTransferCuts::read(Verified, r)?,
            manifest_admitted_at: PersistedLogId::read_payload(r)?,
            content: OriginalTransferCuts::read(Verified, r)?,
            content_admitted_at: PersistedLogId::read_payload(r)?,
        })
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompletedRootBackup {
    pub purpose: BackupPurpose,
    pub sequence: u64,
    pub completed_at: PersistedLogId,
    pub cuts: CompletedBackupTransferCuts,
    pub captured_archive: CapturedArchiveRoster,
    pub proof: VerifiedBackupCoverage,
}
impl CompletedRootBackup {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.sequence == 0
            || self.completed_at.index == 0
            || !self.proof.applied().at_or_before(self.completed_at)
            || self.proof.applied().index >= self.completed_at.index
        {
            return Err(CodecError::Inconsistent);
        }
        self.purpose.require_applied(self.proof.applied())?;
        self.cuts.require(self.proof.applied(), self.completed_at)?;
        self.purpose.append(p)?;
        p.extend(self.sequence.to_be_bytes());
        self.completed_at.append_payload(p);
        self.cuts.append(p)?;
        self.captured_archive.require_capture(
            self.proof.applied(),
            &self
                .captured_archive
                .scopes
                .first()
                .ok_or(CodecError::Inconsistent)?
                .route
                .cluster_incarnation,
            &self
                .captured_archive
                .scopes
                .first()
                .ok_or(CodecError::Inconsistent)?
                .route
                .group_id,
        )?;
        self.captured_archive
            .require_backup_purpose(&self.purpose)?;
        self.captured_archive.append(p)?;
        self.proof.append(p)?;
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            purpose: BackupPurpose::read(r)?,
            sequence: r.u64()?,
            completed_at: PersistedLogId::read_payload(r)?,
            cuts: CompletedBackupTransferCuts::read(r)?,
            captured_archive: CapturedArchiveRoster::read(r)?,
            proof: VerifiedBackupCoverage::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
/// One compact exact known immutable canceled completed backup. This is
/// custody only, not a current floor, no new install/purge/read authorization.
/// A second such cancel must wait for original durable custody export.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AbandonedBackupCustody {
    pub purpose: crate::group::floor::advance::FloorAdvancePurpose,
    pub sequence: u64,
    pub completed_at: PersistedLogId,
    pub abandoned_at: PersistedLogId,
    pub cuts: CompletedBackupTransferCuts,
    pub proof: VerifiedBackupCoverage,
}
impl AbandonedBackupCustody {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.purpose.require_capture(self.proof.applied())?;
        self.cuts.require(self.proof.applied(), self.completed_at)?;
        if self.sequence == 0
            || !self.proof.applied().at_or_before(self.completed_at)
            || self.proof.applied().index >= self.completed_at.index
            || !self.completed_at.at_or_before(self.abandoned_at)
            || self.completed_at.index >= self.abandoned_at.index
        {
            return Err(CodecError::Inconsistent);
        }
        self.purpose.append(p)?;
        p.extend(self.sequence.to_be_bytes());
        self.completed_at.append_payload(p);
        self.abandoned_at.append_payload(p);
        self.cuts.append(p)?;
        self.proof.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            purpose: crate::group::floor::advance::FloorAdvancePurpose::read(r)?,
            sequence: r.u64()?,
            completed_at: PersistedLogId::read_payload(r)?,
            abandoned_at: PersistedLogId::read_payload(r)?,
            cuts: CompletedBackupTransferCuts::read(r)?,
            proof: VerifiedBackupCoverage::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
// Only an actually Reserved/Started attempt owns the two large slots.
// Keep this sole original active record off the inline stack; the canonical
// serializer and its full chronology remain byte-identical.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootBackupTransfer {
    pub attempt: Option<Box<RootBackupAttempt>>,
    pub completed: Option<CompletedRootBackup>,
    pub abandoned: Option<AbandonedBackupCustody>,
}
impl RootBackupTransfer {
    pub fn empty() -> Self {
        Self {
            attempt: None,
            completed: None,
            abandoned: None,
        }
    }
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match &self.attempt {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                v.append(&mut p)?;
            }
        }
        match &self.completed {
            None => p.push(0),
            Some(v) => {
                if self.attempt.as_ref().is_some_and(|a| {
                    a.sequence <= v.sequence
                        || v.completed_at.index >= a.reserved_at.index
                        || !v.completed_at.at_or_before(a.reserved_at)
                }) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                v.append(&mut p)?;
            }
        }
        match &self.abandoned {
            None => p.push(0),
            Some(v) => {
                if self.attempt.as_ref().is_some_and(|a| {
                    a.sequence <= v.sequence
                        || v.abandoned_at.index >= a.reserved_at.index
                        || !v.abandoned_at.at_or_before(a.reserved_at)
                }) || self.completed.as_ref().is_some_and(|c| {
                    c.sequence <= v.sequence
                        || v.abandoned_at.index >= c.cuts.reserved_at.index
                        || !v.abandoned_at.at_or_before(c.cuts.reserved_at)
                }) {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                v.append(&mut p)?;
            }
        }
        Ok(p)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        storage::encode(
            Kind::RootBackupTransfer,
            revision,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            &self.payload()?,
            MAX_BACKUP_STATE,
        )
    }
    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) = storage::decode(
            Kind::RootBackupTransfer,
            raw,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            MAX_BACKUP_STATE,
        )?;
        if features != FEATURE_SNAPSHOT_INSTALL_GRANT {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = Self {
            attempt: match r.u8()? {
                0 => None,
                1 => Some(RootBackupAttempt::read(&mut r)?),
                _ => return Err(CodecError::Kind),
            },
            completed: match r.u8()? {
                0 => None,
                1 => Some(CompletedRootBackup::read(&mut r)?),
                _ => return Err(CodecError::Kind),
            },
            abandoned: match r.u8()? {
                0 => None,
                1 => Some(AbandonedBackupCustody::read(&mut r)?),
                _ => return Err(CodecError::Kind),
            },
        };
        r.finish()?;
        if v.payload()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
    pub fn require_owner(&self, transfer: &ArchiveTransferState) -> Result<(), CodecError> {
        if transfer.scope_id != ROOT_DIRECTORY_SCOPE
            || transfer.active.backup_sequence() != self.attempt.as_ref().map(|v| v.sequence)
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(a) = &self.attempt {
            let root_scope = a.captured_archive.scope(ROOT_DIRECTORY_SCOPE)?;
            a.captured_archive.require_capture(
                a.capture.applied,
                &transfer.cluster_incarnation,
                &root_scope.route.group_id,
            )?;
            if root_scope.transfer.namespace != transfer.namespace
                || root_scope.transfer.highwater.checked_add(1) != Some(a.sequence)
            {
                return Err(CodecError::Inconsistent);
            }
            if a.sequence != transfer.highwater
                || a.manifest.target
                    != a.capture
                        .target(transfer, a.sequence, BackupSlotKind::Manifest)?
                || a.content.target
                    != a.capture
                        .target(transfer, a.sequence, BackupSlotKind::Content)?
            {
                return Err(CodecError::Inconsistent);
            }
            for (kind, slot) in [
                (BackupSlotKind::Manifest, &a.manifest),
                (BackupSlotKind::Content, &a.content),
            ] {
                match &slot.dispatch {
                    ProviderDispatch::Unstarted => (),
                    ProviderDispatch::Started { start_log } => {
                        if !a.capture.applied.at_or_before(*start_log)
                            || a.capture.applied.index >= start_log.index
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                    ProviderDispatch::ProviderAdmitted(v) => {
                        if !a.capture.applied.at_or_before(v.start_log)
                            || a.capture.applied.index >= v.start_log.index
                            || v.claim_id
                                != provider_claim_id(
                                    transfer,
                                    a,
                                    a.sequence,
                                    kind,
                                    v.start_log,
                                    &v.provider,
                                )?
                        {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                }
            }
        }
        if let Some(c) = &self.completed {
            let root_scope = c.captured_archive.scope(ROOT_DIRECTORY_SCOPE)?;
            c.captured_archive.require_capture(
                c.proof.applied(),
                &transfer.cluster_incarnation,
                &root_scope.route.group_id,
            )?;
            if root_scope.transfer.namespace != transfer.namespace
                || root_scope.transfer.highwater.checked_add(1) != Some(c.sequence)
            {
                return Err(CodecError::Inconsistent);
            }
            let (m, d) = c.proof.original_refs();
            if c.sequence > transfer.highwater
                || self
                    .attempt
                    .as_ref()
                    .is_some_and(|a| a.sequence <= c.sequence)
                || m.provider != transfer.namespace.provider
                || d.provider != transfer.namespace.provider
                || m.scope_sha256 != transfer.namespace.scope_sha256
                || d.scope_sha256 != transfer.namespace.scope_sha256
                || m.object_key
                    != transfer.namespace.backup_key(
                        &transfer.cluster_incarnation,
                        &transfer.scope_id,
                        c.sequence,
                        true,
                    )?
                || d.object_key
                    != transfer.namespace.backup_key(
                        &transfer.cluster_incarnation,
                        &transfer.scope_id,
                        c.sequence,
                        false,
                    )?
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(c) = &self.abandoned {
            let (m, d) = c.proof.original_refs();
            if c.sequence > transfer.highwater
                || m.provider != transfer.namespace.provider
                || d.provider != transfer.namespace.provider
                || m.scope_sha256 != transfer.namespace.scope_sha256
                || d.scope_sha256 != transfer.namespace.scope_sha256
                || m.object_key
                    != transfer.namespace.backup_key(
                        &transfer.cluster_incarnation,
                        &transfer.scope_id,
                        c.sequence,
                        true,
                    )?
                || d.object_key
                    != transfer.namespace.backup_key(
                        &transfer.cluster_incarnation,
                        &transfer.scope_id,
                        c.sequence,
                        false,
                    )?
            {
                return Err(CodecError::Inconsistent);
            }
        }
        self.payload()?;
        Ok(())
    }
    pub fn require_applied(
        &self,
        revision: u64,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        if revision > applied.index {
            return Err(CodecError::Inconsistent);
        }
        let check = |log: PersistedLogId| {
            if log.index > revision || !log.at_or_before(applied) {
                Err(CodecError::Inconsistent)
            } else {
                Ok(())
            }
        };
        if let Some(a) = &self.attempt {
            check(a.capture.applied)?;
            check(a.reserved_at)?;
            for slot in [&a.manifest, &a.content] {
                slot.require_reserved_at(a.reserved_at, applied)?;
                slot.require_applied(revision, applied)?;
            }
        }
        if let Some(c) = &self.completed {
            check(c.completed_at)?;
            c.cuts.require(c.proof.applied(), c.completed_at)?;
        }
        if let Some(c) = &self.abandoned {
            check(c.completed_at)?;
            check(c.abandoned_at)?;
            c.cuts.require(c.proof.applied(), c.completed_at)?;
        }
        Ok(())
    }
    /// Explicit completed but never-promoted known custody. No object is
    /// deleted or forgotten, and no original sequence is reused.
    pub fn cancel_completed(
        &self,
        transfer: &ArchiveTransferState,
        attempt: &crate::group::floor::advance::FloorAdvanceAttempt,
        at: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.require_owner(transfer)?;
        if self.attempt.is_some() || self.abandoned.is_some() || !transfer.active.is_idle() {
            return Err(CodecError::Inconsistent);
        }
        let c = self.completed.as_ref().ok_or(CodecError::Inconsistent)?;
        let BackupPurpose::FloorAdvance(p) = &c.purpose else {
            return Err(CodecError::Inconsistent);
        };
        if p.created != attempt.created || p.pending_sha256 != attempt.pending_sha256 {
            return Err(CodecError::Inconsistent);
        }
        let next = Self {
            attempt: None,
            completed: None,
            abandoned: Some(AbandonedBackupCustody {
                purpose: p.clone(),
                sequence: c.sequence,
                completed_at: c.completed_at,
                abandoned_at: at,
                cuts: c.cuts,
                proof: c.proof.clone(),
            }),
        };
        next.require_owner(transfer)?;
        Ok(next)
    }
    /// Never-submitted attempt only; the original sequence remains consumed
    /// forever and prior completed immutable coverage is preserved unchanged.
    pub fn cancel_unsubmitted(
        &self,
        transfer: &ArchiveTransferState,
        attempt: &crate::group::floor::advance::FloorAdvanceAttempt,
        max: u64,
    ) -> Result<(Self, ArchiveTransferState), CodecError> {
        self.require_owner(transfer)?;
        let a = self.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        let BackupPurpose::FloorAdvance(p) = &a.capture.purpose else {
            return Err(CodecError::Inconsistent);
        };
        if p.created != attempt.created
            || p.pending_sha256 != attempt.pending_sha256
            || [&a.manifest, &a.content].iter().any(|s| {
                s.dispatch != ProviderDispatch::Unstarted || !matches!(s.phase, SlotPhase::Reserved)
            })
        {
            return Err(CodecError::Inconsistent);
        }
        let next_transfer = transfer.complete_root_backup(a.sequence, max)?;
        let next = Self {
            attempt: None,
            completed: self.completed.clone(),
            abandoned: self.abandoned.clone(),
        };
        next.require_owner(&next_transfer)?;
        Ok((next, next_transfer))
    }
    /// Explicit active-attempt abandonment for an attempt that cannot be safely
    /// resumed or dispatched without the original node-local capture artifact or
    /// with an unacknowledged START. The exact original attempt sequence,
    /// reservation revision, capture identity and current holder fence are
    /// required. A fully acknowledged two-slot attempt is never abandoned: it
    /// must continue through VERIFY/FINISH without any re-PUT. The abandoned
    /// sequence remains consumed in the transfer highwater forever, so its
    /// immutable provider object keys can never be reused, while completed
    /// custody and every safety floor remain unchanged.
    pub fn abandon(
        &self,
        transfer: &ArchiveTransferState,
        holder: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
        reserved_at: PersistedLogId,
        manifest_sha256: Hash,
        content_sha256: Hash,
        applied: PersistedLogId,
        max_archive_object: u64,
    ) -> Result<(Self, ArchiveTransferState), CodecError> {
        self.require_owner(transfer)?;
        holder.require_current(anchor, clock)?;
        let a = self.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        if !a.reserved_at.at_or_before(applied) || a.reserved_at.index >= applied.index {
            return Err(CodecError::Inconsistent);
        }
        if a.sequence != sequence
            || a.reserved_at != reserved_at
            || a.capture.manifest_sha256 != manifest_sha256
            || a.capture.content_sha256 != content_sha256
            || a.holder != *holder
        {
            return Err(CodecError::Inconsistent);
        }
        let settled = |slot: &TransferSlot| {
            matches!(
                slot.phase,
                SlotPhase::Acknowledged(..) | SlotPhase::Verified(..)
            )
        };
        if settled(&a.manifest) && settled(&a.content) {
            return Err(CodecError::Inconsistent);
        }
        let next_transfer = transfer.complete_root_backup(a.sequence, max_archive_object)?;
        let next = Self {
            attempt: None,
            completed: self.completed.clone(),
            abandoned: self.abandoned.clone(),
        };
        next.require_owner(&next_transfer)?;
        next.require_applied(applied.index, applied)?;
        Ok((next, next_transfer))
    }
    pub fn begin(
        &self,
        transfer: &ArchiveTransferState,
        holder: ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        capture: BackupCapture,
        canonical_manifest: Vec<u8>,
        captured_archive: CapturedArchiveRoster,
        reserved_at: PersistedLogId,
        max_archive_object: u64,
    ) -> Result<(Self, ArchiveTransferState), CodecError> {
        self.require_owner(transfer)?;
        holder.require_current(anchor, clock)?;
        if self.attempt.is_some() || !transfer.active.is_idle() || capture.required_through <= clock
        {
            return Err(CodecError::Inconsistent);
        }
        let next_transfer = transfer.reserve_root_backup(max_archive_object)?;
        let sequence = next_transfer.highwater;
        let a = Box::new(RootBackupAttempt {
            sequence,
            reserved_at,
            holder,
            canonical_manifest,
            captured_archive,
            manifest: TransferSlot::reserved(capture.target(
                &next_transfer,
                sequence,
                BackupSlotKind::Manifest,
            )?),
            content: TransferSlot::reserved(capture.target(
                &next_transfer,
                sequence,
                BackupSlotKind::Content,
            )?),
            capture,
        });
        let next = Self {
            attempt: Some(a),
            completed: self.completed.clone(),
            abandoned: self.abandoned.clone(),
        };
        next.require_owner(&next_transfer)?;
        Ok((next, next_transfer))
    }
    fn current(
        &self,
        transfer: &ArchiveTransferState,
        holder: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
    ) -> Result<(), CodecError> {
        self.require_owner(transfer)?;
        holder.require_current(anchor, clock)?;
        if self
            .attempt
            .as_ref()
            .is_none_or(|v| v.sequence != sequence || &v.holder != holder)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn claim(
        &self,
        transfer: &ArchiveTransferState,
        holder: ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
    ) -> Result<Self, CodecError> {
        self.require_owner(transfer)?;
        holder.require_current(anchor, clock)?;
        let mut next = self.clone();
        let a = next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
        if a.sequence != sequence
            || holder.actor.execution_id != a.holder.actor.execution_id
            || holder.actor.fencing_token <= a.holder.actor.fencing_token
        {
            return Err(CodecError::Inconsistent);
        }
        a.holder = holder;
        next.require_owner(transfer)?;
        Ok(next)
    }
    pub fn start(
        &self,
        transfer: &ArchiveTransferState,
        holder: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
        kind: BackupSlotKind,
        absolute_deadline: InstantValue,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        absolute_deadline.validate()?;
        if absolute_deadline.nano % 1000 != 0
            || absolute_deadline <= clock
            || absolute_deadline > anchor.anchor.expires_at
        {
            return Err(CodecError::Inconsistent);
        }
        self.current(transfer, holder, anchor, clock, sequence)?;
        let mut next = self.clone();
        let a = next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
        if !a.capture.applied.at_or_before(applied) || a.capture.applied.index >= applied.index {
            return Err(CodecError::Inconsistent);
        }
        if kind == BackupSlotKind::Content {
            a.manifest.verified()?;
        }
        let required = a.capture.required_through;
        a.slot_mut(kind)
            .start_exact(holder, clock, absolute_deadline, required, applied)?;
        next.require_owner(transfer)?;
        Ok(next)
    }
    /// Exactly one first known CAS response may authorize the same physical
    /// provider request. Repeated identical claims are deliberately denied,
    /// including after response loss. No later status read creates permission.
    pub fn admit_provider(
        &self,
        transfer: &ArchiveTransferState,
        holder: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
        kind: BackupSlotKind,
        start_log: PersistedLogId,
        provider: ProviderIdentity,
        claim_id: Hash,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.current(transfer, holder, anchor, clock, sequence)?;
        if !start_log.at_or_before(applied)
            || start_log.index >= applied.index
            || claim_id
                != provider_claim_id(
                    transfer,
                    self.attempt.as_ref().ok_or(CodecError::Inconsistent)?,
                    sequence,
                    kind,
                    start_log,
                    &provider,
                )?
        {
            return Err(CodecError::Inconsistent);
        }
        let mut next = self.clone();
        let a = next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
        let slot = a.slot_mut(kind);
        if slot
            .started_deadline
            .is_none_or(|d| d > anchor.anchor.expires_at)
        {
            return Err(CodecError::Inconsistent);
        }
        slot.admit_exact(holder, clock, start_log, provider, claim_id, applied)?;
        next.require_owner(transfer)?;
        Ok(next)
    }
    /// Frozen original starter even if role revoked or higher fence now owns
    /// recovery. ACK is custody evidence only, not authorization/retry.
    pub fn acknowledge(
        &self,
        transfer: &ArchiveTransferState,
        starter: &ArchiveAuthority,
        sequence: u64,
        kind: BackupSlotKind,
        claim: &ProviderAdmission,
        original: ImmutableObjectRef,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.require_owner(transfer)?;
        let mut next = self.clone();
        let a = next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
        if a.sequence != sequence {
            return Err(CodecError::Inconsistent);
        }
        a.slot_mut(kind)
            .acknowledge_exact(starter, claim, original, applied, MAX_OBJECT)?;
        next.require_owner(transfer)?;
        Ok(next)
    }
    pub fn confirm(
        &self,
        transfer: &ArchiveTransferState,
        holder: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
        kind: BackupSlotKind,
        original: &ImmutableObjectRef,
        observed_sha256: Hash,
        retention: FixedRetentionEvidence,
        applied: PersistedLogId,
    ) -> Result<Self, CodecError> {
        self.current(transfer, holder, anchor, clock, sequence)?;
        let mut next = self.clone();
        let a = next.attempt.as_mut().ok_or(CodecError::Inconsistent)?;
        let horizon = a.capture.required_through;
        a.slot_mut(kind).confirm_exact(
            original,
            observed_sha256,
            retention,
            horizon,
            clock,
            applied,
            MAX_OBJECT,
        )?;
        next.require_owner(transfer)?;
        Ok(next)
    }
    pub fn finish(
        &self,
        transfer: &ArchiveTransferState,
        holder: &ArchiveAuthority,
        anchor: &AnchorState,
        clock: InstantValue,
        sequence: u64,
        manifest: &[u8],
        proof: VerifiedBackupCoverage,
        applied: PersistedLogId,
        limits: SnapshotLimits,
        group: &[u8],
        max_archive_object: u64,
    ) -> Result<(Self, ArchiveTransferState), CodecError> {
        self.current(transfer, holder, anchor, clock, sequence)?;
        self.require_applied(applied.index, applied)?;
        let a = self.attempt.as_ref().ok_or(CodecError::Inconsistent)?;
        a.capture
            .require_manifest(manifest, limits, &transfer.cluster_incarnation, group)?;
        if a.canonical_manifest != manifest {
            return Err(CodecError::Checksum);
        }
        proof.require_selected_manifest(manifest, limits)?;
        let (m, d) = proof.original_refs();
        let (mr, cr) = proof.original_retention();
        if m != a.manifest.verified()?
            || d != a.content.verified()?
            || mr != a.manifest.retention()?
            || cr != a.content.retention()?
            || d.content_sha256 != a.capture.content_sha256
            || proof.applied() != a.capture.applied
            || !a.capture.applied.at_or_before(applied)
            || a.capture.applied.index >= applied.index
        {
            return Err(CodecError::Inconsistent);
        }
        proof.require(
            &transfer.cluster_incarnation,
            group,
            a.capture.applied.index,
            a.capture.required_through,
            clock,
        )?;
        let next_transfer = transfer.complete_root_backup(sequence, max_archive_object)?;
        let next = Self {
            attempt: None,
            completed: Some(CompletedRootBackup {
                purpose: a.capture.purpose.clone(),
                sequence,
                completed_at: applied,
                cuts: CompletedBackupTransferCuts::from_attempt(a, applied)?,
                captured_archive: a.captured_archive.clone(),
                proof,
            }),
            abandoned: self.abandoned.clone(),
        };
        next.require_owner(&next_transfer)?;
        Ok((next, next_transfer))
    }
}
/// Existing outer ArchiveControl command3, explicit root-backup actions
/// only. Manifest bytes are bounded canonical metadata, never backup body.
#[derive(Clone, Debug)]
pub enum RootBackupAction {
    Begin {
        purpose: BackupPurpose,
        manifest: Vec<u8>,
        content_sha256: Hash,
        required_through: InstantValue,
    },
    Claim {
        sequence: u64,
    },
    Start {
        sequence: u64,
        kind: BackupSlotKind,
        absolute_deadline: InstantValue,
    },
    ProviderAdmit {
        sequence: u64,
        kind: BackupSlotKind,
        start_log: PersistedLogId,
        provider_certificate_sha256: Hash,
        provider_enrollment_revision: u64,
        claim_id: Hash,
    },
    Acknowledge {
        sequence: u64,
        kind: BackupSlotKind,
        claim: ProviderAdmission,
        original: ImmutableObjectRef,
    },
    Confirm {
        sequence: u64,
        kind: BackupSlotKind,
        original: ImmutableObjectRef,
        observed_sha256: Hash,
        retention: FixedRetentionEvidence,
    },
    Finish {
        sequence: u64,
        manifest: Vec<u8>,
        proof: VerifiedBackupCoverage,
    },
    Abandon {
        sequence: u64,
        reserved_at: PersistedLogId,
        manifest_sha256: Hash,
        content_sha256: Hash,
    },
}
const MAX_MANIFEST_BYTES: usize = 256 * 1024;
fn manifest_bytes(p: &mut Vec<u8>, raw: &[u8]) -> Result<(), CodecError> {
    if raw.is_empty() || raw.len() > MAX_MANIFEST_BYTES {
        return Err(CodecError::Bounds);
    }
    p.extend(
        u32::try_from(raw.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    p.extend(raw);
    Ok(())
}
fn read_manifest(r: &mut Cursor<'_>) -> Result<Vec<u8>, CodecError> {
    let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
    if n == 0 || n > MAX_MANIFEST_BYTES {
        return Err(CodecError::Bounds);
    }
    Ok(r.take(n)?.to_vec())
}
fn sequence(p: &mut Vec<u8>, s: u64) -> Result<(), CodecError> {
    if s == 0 {
        return Err(CodecError::Bounds);
    }
    p.extend(s.to_be_bytes());
    Ok(())
}
fn kind(p: &mut Vec<u8>, v: BackupSlotKind) {
    p.push(match v {
        BackupSlotKind::Manifest => 1,
        BackupSlotKind::Content => 2,
    })
}
fn read_kind(r: &mut Cursor<'_>) -> Result<BackupSlotKind, CodecError> {
    match r.u8()? {
        1 => Ok(BackupSlotKind::Manifest),
        2 => Ok(BackupSlotKind::Content),
        _ => Err(CodecError::Kind),
    }
}
impl RootBackupAction {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Begin {
                purpose,
                manifest,
                content_sha256,
                required_through,
            } => {
                p.push(11);
                purpose.append(p)?;
                manifest_bytes(p, manifest)?;
                if *content_sha256 == [0; 32] {
                    return Err(CodecError::Inconsistent);
                }
                p.extend(content_sha256);
                required_through.validate()?;
                required_through.append(p);
            }
            Self::Claim { sequence: s } => {
                p.push(12);
                sequence(p, *s)?;
            }
            Self::Start {
                sequence: s,
                kind: k,
                absolute_deadline,
            } => {
                p.push(13);
                sequence(p, *s)?;
                kind(p, *k);
                absolute_deadline.validate()?;
                if absolute_deadline.nano % 1000 != 0 {
                    return Err(CodecError::Bounds);
                }
                absolute_deadline.append(p);
            }
            Self::Acknowledge {
                sequence: s,
                kind: k,
                claim,
                original,
            } => {
                p.push(14);
                sequence(p, *s)?;
                kind(p, *k);
                claim.append(p)?;
                original.append(p, MAX_OBJECT)?;
            }
            Self::ProviderAdmit {
                sequence: s,
                kind: k,
                start_log,
                provider_certificate_sha256,
                provider_enrollment_revision,
                claim_id,
            } => {
                p.push(17);
                sequence(p, *s)?;
                kind(p, *k);
                if start_log.index == 0
                    || *provider_certificate_sha256 == [0; 32]
                    || *provider_enrollment_revision == 0
                    || *claim_id == [0; 32]
                {
                    return Err(CodecError::Inconsistent);
                }
                start_log.append_payload(p);
                p.extend(provider_certificate_sha256);
                p.extend(provider_enrollment_revision.to_be_bytes());
                p.extend(claim_id);
            }
            Self::Confirm {
                sequence: s,
                kind: k,
                original,
                observed_sha256,
                retention,
            } => {
                p.push(15);
                sequence(p, *s)?;
                kind(p, *k);
                original.append(p, MAX_OBJECT)?;
                if *observed_sha256 != original.content_sha256 {
                    return Err(CodecError::Checksum);
                }
                p.extend(observed_sha256);
                retention.append(p)?;
            }
            Self::Finish {
                sequence: s,
                manifest,
                proof,
            } => {
                p.push(16);
                sequence(p, *s)?;
                manifest_bytes(p, manifest)?;
                proof.append(p)?;
            }
            Self::Abandon {
                sequence: s,
                reserved_at,
                manifest_sha256,
                content_sha256,
            } => {
                p.push(27);
                sequence(p, *s)?;
                if reserved_at.index == 0
                    || *manifest_sha256 == [0; 32]
                    || *content_sha256 == [0; 32]
                {
                    return Err(CodecError::Inconsistent);
                }
                reserved_at.append_payload(p);
                p.extend(manifest_sha256);
                p.extend(content_sha256);
            }
        }
        Ok(())
    }
    pub(crate) fn read(tag: u8, r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = match tag {
            11 => Self::Begin {
                purpose: BackupPurpose::read(r)?,
                manifest: read_manifest(r)?,
                content_sha256: hash(r)?,
                required_through: InstantValue::read(r)?,
            },
            12 => Self::Claim { sequence: r.u64()? },
            13 => Self::Start {
                sequence: r.u64()?,
                kind: read_kind(r)?,
                absolute_deadline: InstantValue::read(r)?,
            },
            14 => Self::Acknowledge {
                sequence: r.u64()?,
                kind: read_kind(r)?,
                claim: ProviderAdmission::read(r)?,
                original: ImmutableObjectRef::read(r, MAX_OBJECT)?,
            },
            17 => Self::ProviderAdmit {
                sequence: r.u64()?,
                kind: read_kind(r)?,
                start_log: PersistedLogId::read_payload(r)?,
                provider_certificate_sha256: hash(r)?,
                provider_enrollment_revision: r.u64()?,
                claim_id: hash(r)?,
            },
            15 => Self::Confirm {
                sequence: r.u64()?,
                kind: read_kind(r)?,
                original: ImmutableObjectRef::read(r, MAX_OBJECT)?,
                observed_sha256: hash(r)?,
                retention: FixedRetentionEvidence::read(r)?,
            },
            16 => Self::Finish {
                sequence: r.u64()?,
                manifest: read_manifest(r)?,
                proof: VerifiedBackupCoverage::read(r)?,
            },
            27 => Self::Abandon {
                sequence: r.u64()?,
                reserved_at: PersistedLogId::read_payload(r)?,
                manifest_sha256: hash(r)?,
                content_sha256: hash(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn is_ack(&self) -> bool {
        matches!(self, Self::Acknowledge { .. })
    }
}
pub fn root_backup_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = generation_prefix(generation)?;
    k.extend([43, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    Ok(k)
}
pub fn validate_relative(
    aux: bool,
    key: &[u8],
    raw: &[u8],
) -> Result<(u64, RootBackupTransfer), CodecError> {
    if aux || root_backup_key(1)?.get(9..) != Some(key) {
        return Err(CodecError::Inconsistent);
    }
    RootBackupTransfer::decode(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{AnchorReceipt, MetaScopeRoute, TypedCommand},
        object::ObjectProvider,
        receipt::archive::transfer::{
            ArchiveActiveTransfer, ArchiveActor, ArchiveNamespace, SlotKind,
        },
        snapshot::{SnapshotFamily, SnapshotWriter},
        state,
        storage::{MembershipLimits, PersistedMembership, PersistedStoredMembership},
    };
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn limits() -> SnapshotLimits {
        SnapshotLimits {
            membership: MembershipLimits {
                max_configs: 2,
                max_voters_per_config: 5,
                max_nodes: 5,
                max_endpoint_bytes: 128,
                max_payload_bytes: 4096,
            },
            supported_features: 8 | 64 | 128,
            max_manifest_bytes: 8192,
            max_records: 16,
            max_stream_bytes: 1024 * 1024,
            max_key_bytes: 2048,
            max_value_bytes: 8192,
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        }
    }
    fn capture() -> (BackupCapture, Vec<u8>, Vec<u8>) {
        let route = route();
        let limits = limits();
        let mut writer = SnapshotWriter::new(Vec::new(), limits);
        let k = state::route_key(1, &route.scope_id).unwrap();
        let v = state::encode_route(&route, 1, 5).unwrap();
        writer
            .push(SnapshotFamily::State, &k[9..], &v, &mut |f, k, v| {
                state::validate_relative_record(f == SnapshotFamily::Auxiliary, k, v, 32768, 8)
                    .map(|r| r.required_features)
            })
            .unwrap();
        let (body, content) = writer.finish().unwrap();
        let m = SnapshotManifest {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            last_applied: Some(id(5)),
            membership: PersistedStoredMembership {
                log_id: None,
                membership: PersistedMembership {
                    configs: vec![],
                    nodes: vec![],
                },
            },
            content,
        }
        .encode(limits)
        .unwrap();
        (
            BackupCapture::from_manifest(
                BackupPurpose::InitialRoot,
                &m,
                sha(&body),
                t(200),
                limits,
                &route.cluster_incarnation,
                &route.group_id,
            )
            .unwrap(),
            m,
            body,
        )
    }
    fn actor(token: i64) -> ArchiveAuthority {
        ArchiveAuthority {
            actor: ArchiveActor {
                execution_id: "root-admin".into(),
                owner_id: "owner".into(),
                owner_incarnation: format!("inc-{token}"),
                fencing_token: token,
            },
            credential_sha256: [token as u8; 32],
            scoped_role_sha256: [(token + 5) as u8; 32],
        }
    }
    fn anchor(holder: &ArchiveAuthority) -> AnchorState {
        AnchorState {
            anchor: AnchorReceipt {
                execution_id: holder.actor.execution_id.clone(),
                owner_id: holder.actor.owner_id.clone(),
                owner_incarnation: holder.actor.owner_incarnation.clone(),
                fencing_token: holder.actor.fencing_token,
                acquired_at: t(1),
                expires_at: t(1000),
            },
            version: holder.actor.fencing_token,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: None,
            coordinator_work_token: None,
            coordinator_work_identity: None,
            coordinator_work_exited: false,
            quality_parent: None,
        }
    }
    fn captured(c: &BackupCapture, transfer: &ArchiveTransferState) -> CapturedArchiveRoster {
        let r = route();
        CapturedArchiveRoster {
            captured: c.applied,
            scopes: vec![super::super::roster::CapturedArchiveScope {
                route: r.clone(),
                root: ArchiveRoot::empty(r.scope_id.clone()).unwrap(),
                transfer: transfer.clone(),
                limits: ArchiveLimits {
                    max_object_bytes: 1024 * 1024,
                    max_receipt_payload: 32768,
                    max_roster_anchors: 8,
                    max_leaf_bytes: 8192,
                },
                mode: super::super::roster::CapturedArchiveMode::Idle,
                coverage: None,
                route_raw_sha256: [1; 32],
                root_raw_sha256: [2; 32],
                transfer_raw_sha256: [3; 32],
                budget_raw_sha256: [4; 32],
                policy_raw_sha256: [5; 32],
            }],
        }
    }
    fn owner() -> ArchiveTransferState {
        ArchiveTransferState {
            cluster_incarnation: b"cluster".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            namespace: ArchiveNamespace {
                provider: ObjectProvider::S3,
                scope_sha256: [9; 32],
                key_prefix: "archive/root".into(),
            },
            highwater: 0,
            active: ArchiveActiveTransfer::Idle,
        }
    }
    fn object(t: &ImmutableObjectTarget, version: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: t.provider,
            scope_sha256: t.scope_sha256,
            object_key: t.object_key.clone(),
            version_id: version.into(),
            size_bytes: t.size_bytes,
            content_sha256: t.content_sha256,
        }
    }
    fn retained(o: &ImmutableObjectRef) -> FixedRetentionEvidence {
        FixedRetentionEvidence::from_provider_observation(o, t(12), t(200), t(300), MAX_OBJECT)
            .unwrap()
    }
    #[test]
    fn floor_cancel_only_never_submitted_exact_pending_and_never_reuses_sequence() {
        use crate::group::floor::advance::{
            FloorAdvanceAttempt, FloorAdvancePurpose, PriorRecoveryFloor,
        };
        let (mut capture, manifest, _) = capture();
        let attempt = FloorAdvanceAttempt {
            created: id(3),
            pending_sha256: [7; 32],
        };
        capture.purpose = BackupPurpose::FloorAdvance(FloorAdvancePurpose {
            created: attempt.created,
            prior: PriorRecoveryFloor {
                floor: id(1),
                recorded_at: id(2),
                proof_sha256: [8; 32],
                state_sha256: [9; 32],
            },
            pending_sha256: attempt.pending_sha256,
            group_sha256: [10; 32],
            roster_sha256: [11; 32],
        });
        let a = actor(1);
        let aa = anchor(&a);
        let o = owner();
        let max = 1024 * 1024;
        let (state, owner) = RootBackupTransfer::empty()
            .begin(
                &o,
                a.clone(),
                &aa,
                t(6),
                capture.clone(),
                manifest.clone(),
                captured(&capture, &o),
                id(6),
                max,
            )
            .unwrap();
        let mut foreign = attempt.clone();
        foreign.pending_sha256 = [99; 32];
        assert!(state.cancel_unsubmitted(&owner, &foreign, max).is_err());
        let started = state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Manifest,
                t(50),
                id(7),
            )
            .unwrap();
        assert!(started.cancel_unsubmitted(&owner, &attempt, max).is_err());
        let (empty, idle) = state.cancel_unsubmitted(&owner, &attempt, max).unwrap();
        assert!(empty.attempt.is_none());
        assert!(idle.active.is_idle());
        assert_eq!(idle.highwater, 1);
        let (next, owner2) = empty
            .begin(
                &idle,
                a,
                &aa,
                t(8),
                capture.clone(),
                manifest,
                captured(&capture, &idle),
                id(8),
                max,
            )
            .unwrap();
        assert_eq!(owner2.highwater, 2);
        assert_ne!(
            state.attempt.unwrap().manifest.target.object_key,
            next.attempt.unwrap().manifest.target.object_key
        );
    }
    #[test]
    fn actual_canonical_original_two_slot_backup_unknown_ack_recovery_and_no_sequence_reuse() {
        let (capture, manifest, content) = capture();
        let a = actor(1);
        let aa = anchor(&a);
        let b = actor(2);
        let bb = anchor(&b);
        let max = 1024 * 1024;
        let owner = owner();
        let empty = RootBackupTransfer::empty();
        let (state, owner) = empty
            .begin(
                &owner,
                a.clone(),
                &aa,
                t(6),
                capture.clone(),
                manifest.clone(),
                captured(&capture, &owner),
                id(6),
                max,
            )
            .unwrap();
        assert!(state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Manifest,
                t(50),
                id(6)
            )
            .is_err());
        assert!(state
            .require_applied(
                6,
                PersistedLogId {
                    node_id: 2,
                    ..id(6)
                }
            )
            .is_err());
        assert_eq!(owner.active.backup_sequence(), Some(1));
        assert_eq!(owner.highwater, 1);
        assert!(owner.next_key(SlotKind::Receipt).is_err());
        assert!(empty.require_owner(&owner).is_err());
        let attempt = state.attempt.as_ref().unwrap();
        assert_eq!(attempt.canonical_manifest, manifest);
        let m = object(attempt.manifest.target(), "exact-v1");
        let d = object(attempt.content.target(), "exact-v2");
        assert!(state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Content,
                t(50),
                id(7)
            )
            .is_err());
        assert!(state
            .begin(
                &owner,
                a.clone(),
                &aa,
                t(7),
                capture.clone(),
                manifest.clone(),
                captured(&capture, &owner),
                id(6),
                max
            )
            .is_err());
        assert!(state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Manifest,
                t(7),
                id(7)
            )
            .is_err());
        let state = state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Manifest,
                t(50),
                id(7),
            )
            .unwrap();
        assert_eq!(
            state.attempt.as_ref().unwrap().manifest.started_deadline,
            Some(t(50))
        );
        assert!(state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Manifest,
                t(50),
                id(7)
            )
            .is_err());
        assert!(state
            .confirm(
                &owner,
                &a,
                &aa,
                t(12),
                1,
                BackupSlotKind::Manifest,
                &m,
                sha(&manifest),
                retained(&m),
                id(8)
            )
            .is_err());
        let held = state.claim(&owner, b.clone(), &bb, t(11), 1).unwrap();
        assert!(held
            .start(
                &owner,
                &b,
                &bb,
                t(11),
                1,
                BackupSlotKind::Manifest,
                t(50),
                id(11)
            )
            .is_err());
        let provider = ProviderIdentity {
            certificate_sha256: [11; 32],
            enrollment_revision: 3,
            enrollment_sha256: [12; 32],
            process_sha256: [13; 32],
        };
        let claim_id = provider_claim_id(
            &owner,
            state.attempt.as_ref().unwrap(),
            1,
            BackupSlotKind::Manifest,
            id(7),
            &provider,
        )
        .unwrap();
        let claim = ProviderAdmission {
            start_log: id(7),
            admitted_log: id(11),
            provider: provider.clone(),
            claim_id,
        };
        assert!(state
            .acknowledge(
                &owner,
                &a,
                1,
                BackupSlotKind::Manifest,
                &claim,
                m.clone(),
                id(12)
            )
            .is_err());
        assert!(held
            .admit_provider(
                &owner,
                &b,
                &bb,
                t(11),
                1,
                BackupSlotKind::Manifest,
                id(7),
                provider.clone(),
                claim_id,
                id(11)
            )
            .is_err());
        assert!(state
            .admit_provider(
                &owner,
                &a,
                &aa,
                t(50),
                1,
                BackupSlotKind::Manifest,
                id(7),
                provider.clone(),
                claim_id,
                id(11)
            )
            .is_err());
        let state = state
            .admit_provider(
                &owner,
                &a,
                &aa,
                t(8),
                1,
                BackupSlotKind::Manifest,
                id(7),
                provider.clone(),
                claim_id,
                id(11),
            )
            .unwrap();
        let state = state.claim(&owner, b.clone(), &bb, t(11), 1).unwrap();
        assert!(state
            .admit_provider(
                &owner,
                &b,
                &bb,
                t(11),
                1,
                BackupSlotKind::Manifest,
                id(7),
                provider.clone(),
                claim_id,
                id(12)
            )
            .is_err());
        assert!(state.require_applied(10, id(10)).is_err());
        assert!(state.require_applied(11, id(11)).is_ok());
        let mut wrong_boundary = id(11);
        wrong_boundary.node_id += 1;
        assert!(state.require_applied(11, wrong_boundary).is_err());
        assert_eq!(
            RootBackupTransfer::decode(&state.encode(11).unwrap()).unwrap(),
            (11, state.clone())
        );

        assert!(state
            .acknowledge(
                &owner,
                &b,
                1,
                BackupSlotKind::Manifest,
                &claim,
                m.clone(),
                id(12)
            )
            .is_err());
        let state = state
            .acknowledge(
                &owner,
                &a,
                1,
                BackupSlotKind::Manifest,
                &claim,
                m.clone(),
                id(12),
            )
            .unwrap();
        let replay = state
            .acknowledge(
                &owner,
                &a,
                1,
                BackupSlotKind::Manifest,
                &claim,
                m.clone(),
                id(13),
            )
            .unwrap();
        assert_eq!(replay, state);
        assert_eq!(
            replay.attempt.as_ref().unwrap().manifest.acknowledged_at,
            Some(id(12))
        );
        assert!(state.require_applied(11, id(11)).is_err());
        assert!(state.require_applied(12, id(12)).is_ok());

        assert!(state
            .acknowledge(
                &owner,
                &a,
                1,
                BackupSlotKind::Manifest,
                &claim,
                object(
                    state.attempt.as_ref().unwrap().manifest.target(),
                    "wrong-version"
                ),
                id(13)
            )
            .is_err());
        let state = state
            .confirm(
                &owner,
                &b,
                &bb,
                t(12),
                1,
                BackupSlotKind::Manifest,
                &m,
                sha(&manifest),
                retained(&m),
                id(13),
            )
            .unwrap();
        let state = state
            .start(
                &owner,
                &b,
                &bb,
                t(12),
                1,
                BackupSlotKind::Content,
                t(50),
                id(14),
            )
            .unwrap();
        let claim_id = provider_claim_id(
            &owner,
            state.attempt.as_ref().unwrap(),
            1,
            BackupSlotKind::Content,
            id(14),
            &provider,
        )
        .unwrap();
        let claim = ProviderAdmission {
            start_log: id(14),
            admitted_log: id(15),
            provider: provider.clone(),
            claim_id,
        };
        let state = state
            .admit_provider(
                &owner,
                &b,
                &bb,
                t(12),
                1,
                BackupSlotKind::Content,
                id(14),
                provider,
                claim_id,
                id(15),
            )
            .unwrap();
        let state = state
            .acknowledge(
                &owner,
                &b,
                1,
                BackupSlotKind::Content,
                &claim,
                d.clone(),
                id(16),
            )
            .unwrap();
        let state = state
            .confirm(
                &owner,
                &b,
                &bb,
                t(12),
                1,
                BackupSlotKind::Content,
                &d,
                sha(&content),
                retained(&d),
                id(17),
            )
            .unwrap();
        let proof = VerifiedBackupCoverage::verify(
            &manifest,
            b"cluster",
            b"group",
            m.clone(),
            retained(&m),
            &manifest,
            d.clone(),
            retained(&d),
            content.as_slice(),
            t(200),
            t(12),
            limits(),
            32768,
            8,
        )
        .unwrap();
        let (complete, idle) = state
            .finish(
                &owner,
                &b,
                &bb,
                t(12),
                1,
                &manifest,
                proof.clone(),
                id(18),
                limits(),
                b"group",
                max,
            )
            .unwrap();
        assert!(idle.active.is_idle());
        assert_eq!(idle.highwater, 1);
        assert!(complete.attempt.is_none());
        assert_eq!(&complete.completed.as_ref().unwrap().proof, &proof);
        assert_eq!(
            RootBackupTransfer::decode(&complete.encode(18).unwrap()).unwrap(),
            (18, complete.clone())
        );
        let mut forged = complete.clone();
        forged.completed.as_mut().unwrap().cuts.reserved_at = id(7);
        assert!(forged.encode(18).is_err());
        let mut forged = complete.clone();
        forged.completed.as_mut().unwrap().cuts.content_admitted_at = id(14);
        assert!(forged.encode(18).is_err());
        assert!(complete
            .require_applied(
                18,
                PersistedLogId {
                    node_id: 2,
                    ..id(18)
                }
            )
            .is_err());
        assert_eq!(
            ArchiveTransferState::decode(&idle.encode(18, max).unwrap(), max).unwrap(),
            (18, idle.clone())
        );
        // Known completed but unpromoted maintenance is kept by exact old
        // immutable refs in the sole bounded abandoned slot; never overwritten.
        use crate::group::floor::advance::{
            FloorAdvanceAttempt, FloorAdvancePurpose, PriorRecoveryFloor,
        };
        let purpose = FloorAdvancePurpose {
            created: id(3),
            prior: PriorRecoveryFloor {
                floor: id(1),
                recorded_at: id(2),
                proof_sha256: [8; 32],
                state_sha256: [9; 32],
            },
            pending_sha256: [7; 32],
            group_sha256: [10; 32],
            roster_sha256: [11; 32],
        };
        let attempt = FloorAdvanceAttempt {
            created: purpose.created,
            pending_sha256: purpose.pending_sha256,
        };
        let mut maintenance = complete.clone();
        maintenance.completed.as_mut().unwrap().purpose =
            BackupPurpose::FloorAdvance(purpose.clone());
        let abandoned = maintenance
            .cancel_completed(&idle, &attempt, id(19))
            .unwrap();
        assert!(abandoned.completed.is_none());
        assert_eq!(abandoned.abandoned.as_ref().unwrap().proof, proof);
        assert_eq!(abandoned.abandoned.as_ref().unwrap().purpose, purpose);
        assert_eq!(
            RootBackupTransfer::decode(&abandoned.encode(19).unwrap())
                .unwrap()
                .1,
            abandoned
        );
        assert!(abandoned.cancel_completed(&idle, &attempt, id(20)).is_err());
        let mut new_manifest = SnapshotManifest::decode(&manifest, limits()).unwrap();
        new_manifest.last_applied = Some(id(21));
        let new_manifest = new_manifest.encode(limits()).unwrap();
        let purpose2 = FloorAdvancePurpose {
            created: id(20),
            pending_sha256: [12; 32],
            ..purpose
        };
        let next_capture = BackupCapture::from_manifest(
            BackupPurpose::FloorAdvance(purpose2.clone()),
            &new_manifest,
            sha(&content),
            t(200),
            limits(),
            b"cluster",
            b"group",
        )
        .unwrap();
        let (next, owner2) = abandoned
            .begin(
                &idle,
                b.clone(),
                &bb,
                t(13),
                next_capture.clone(),
                new_manifest.clone(),
                captured(&next_capture, &idle),
                id(22),
                max,
            )
            .unwrap();
        assert_eq!(next.abandoned, abandoned.abandoned);
        assert_eq!(owner2.highwater, 2);
        let a2 = next.attempt.as_ref().unwrap();
        let m2 = object(a2.manifest.target(), "other-manifest-v2");
        let d2 = object(a2.content.target(), "other-content-v2");
        let p2 = VerifiedBackupCoverage::verify(
            &new_manifest,
            b"cluster",
            b"group",
            m2.clone(),
            retained(&m2),
            &new_manifest,
            d2.clone(),
            retained(&d2),
            content.as_slice(),
            t(200),
            t(12),
            limits(),
            32768,
            8,
        )
        .unwrap();
        let provider = ProviderIdentity {
            certificate_sha256: [11; 32],
            enrollment_revision: 3,
            enrollment_sha256: [12; 32],
            process_sha256: [13; 32],
        };
        let next = next
            .start(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                BackupSlotKind::Manifest,
                t(50),
                id(23),
            )
            .unwrap();
        let claim_id = provider_claim_id(
            &owner2,
            next.attempt.as_ref().unwrap(),
            2,
            BackupSlotKind::Manifest,
            id(23),
            &provider,
        )
        .unwrap();
        let next = next
            .admit_provider(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                BackupSlotKind::Manifest,
                id(23),
                provider.clone(),
                claim_id,
                id(24),
            )
            .unwrap();
        let claim = ProviderAdmission {
            start_log: id(23),
            admitted_log: id(24),
            claim_id,
            provider: provider.clone(),
        };
        let next = next
            .acknowledge(
                &owner2,
                &b,
                2,
                BackupSlotKind::Manifest,
                &claim,
                m2.clone(),
                id(25),
            )
            .unwrap();
        let next = next
            .confirm(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                BackupSlotKind::Manifest,
                &m2,
                sha(&new_manifest),
                retained(&m2),
                id(26),
            )
            .unwrap();
        let next = next
            .start(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                BackupSlotKind::Content,
                t(50),
                id(27),
            )
            .unwrap();
        let claim_id = provider_claim_id(
            &owner2,
            next.attempt.as_ref().unwrap(),
            2,
            BackupSlotKind::Content,
            id(27),
            &provider,
        )
        .unwrap();
        let next = next
            .admit_provider(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                BackupSlotKind::Content,
                id(27),
                provider.clone(),
                claim_id,
                id(28),
            )
            .unwrap();
        let claim = ProviderAdmission {
            start_log: id(27),
            admitted_log: id(28),
            claim_id,
            provider,
        };
        let next = next
            .acknowledge(
                &owner2,
                &b,
                2,
                BackupSlotKind::Content,
                &claim,
                d2.clone(),
                id(29),
            )
            .unwrap();
        let next = next
            .confirm(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                BackupSlotKind::Content,
                &d2,
                sha(&content),
                retained(&d2),
                id(30),
            )
            .unwrap();
        let (next_complete, owner2) = next
            .finish(
                &owner2,
                &b,
                &bb,
                t(13),
                2,
                &new_manifest,
                p2,
                id(31),
                limits(),
                b"group",
                max,
            )
            .unwrap();
        assert!(next_complete.require_owner(&owner2).is_ok());
        assert!(next_complete
            .cancel_completed(
                &owner2,
                &FloorAdvanceAttempt {
                    created: purpose2.created,
                    pending_sha256: purpose2.pending_sha256
                },
                id(32)
            )
            .is_err());
        assert_eq!(next_complete.abandoned, abandoned.abandoned);
        let (next, owner) = complete
            .begin(
                &idle,
                b.clone(),
                &bb,
                t(13),
                capture.clone(),
                manifest.clone(),
                captured(&capture, &idle),
                id(19),
                max,
            )
            .unwrap();
        assert_eq!(owner.highwater, 2);
        assert_ne!(
            next.attempt.as_ref().unwrap().manifest.target().object_key,
            m.object_key
        );
        assert_eq!(next.completed, complete.completed);
    }
    #[test]
    fn explicit_attempt_abandon_binds_attempt_fence_and_never_discards_acknowledged_attempt() {
        let (capture, manifest, _) = capture();
        let a = actor(1);
        let aa = anchor(&a);
        let b = actor(2);
        let bb = anchor(&b);
        let max = 1024 * 1024;
        let owner = owner();
        let (state, owner) = RootBackupTransfer::empty()
            .begin(
                &owner,
                a.clone(),
                &aa,
                t(6),
                capture.clone(),
                manifest.clone(),
                captured(&capture, &owner),
                id(6),
                max,
            )
            .unwrap();
        // Exact sequence/revision/capture/current holder are all required.
        assert!(state
            .abandon(
                &owner,
                &b,
                &bb,
                t(7),
                1,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(7),
                max
            )
            .is_err());
        assert!(state
            .abandon(
                &owner,
                &a,
                &bb,
                t(7),
                1,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(7),
                max
            )
            .is_err());
        assert!(state
            .abandon(
                &owner,
                &a,
                &aa,
                t(7),
                2,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(7),
                max
            )
            .is_err());
        assert!(state
            .abandon(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                id(5),
                capture.manifest_sha256,
                capture.content_sha256,
                id(7),
                max
            )
            .is_err());
        assert!(state
            .abandon(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                id(6),
                [9; 32],
                capture.content_sha256,
                id(7),
                max
            )
            .is_err());
        assert!(state
            .abandon(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                id(6),
                capture.manifest_sha256,
                [9; 32],
                id(7),
                max
            )
            .is_err());
        assert!(state
            .abandon(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(6),
                max
            )
            .is_err());
        let (abandoned, idle) = state
            .abandon(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(7),
                max,
            )
            .unwrap();
        assert!(abandoned.attempt.is_none());
        assert!(idle.active.is_idle());
        assert_eq!(idle.highwater, 1);
        assert_eq!(abandoned.completed, state.completed);
        assert_eq!(abandoned.abandoned, state.abandoned);
        assert_eq!(
            RootBackupTransfer::decode(&abandoned.encode(7).unwrap()).unwrap(),
            (7, abandoned.clone())
        );
        let (next, owner2) = abandoned
            .begin(
                &idle,
                a.clone(),
                &aa,
                t(8),
                capture.clone(),
                manifest.clone(),
                captured(&capture, &idle),
                id(8),
                max,
            )
            .unwrap();
        assert_eq!(owner2.highwater, 2);
        assert_eq!(next.attempt.as_ref().unwrap().sequence, 2);
        assert_ne!(
            state.attempt.as_ref().unwrap().manifest.target.object_key,
            next.attempt.as_ref().unwrap().manifest.target.object_key
        );
        // One settled slot (manifest verified) with content still Reserved may be
        // abandoned only because the attempt cannot finish without new content.
        let state = state
            .start(
                &owner,
                &a,
                &aa,
                t(7),
                1,
                BackupSlotKind::Manifest,
                t(50),
                id(7),
            )
            .unwrap();
        let provider = ProviderIdentity {
            certificate_sha256: [11; 32],
            enrollment_revision: 3,
            enrollment_sha256: [12; 32],
            process_sha256: [13; 32],
        };
        let claim_id = provider_claim_id(
            &owner,
            state.attempt.as_ref().unwrap(),
            1,
            BackupSlotKind::Manifest,
            id(7),
            &provider,
        )
        .unwrap();
        let claim = ProviderAdmission {
            start_log: id(7),
            admitted_log: id(8),
            provider: provider.clone(),
            claim_id,
        };
        let state = state
            .admit_provider(
                &owner,
                &a,
                &aa,
                t(8),
                1,
                BackupSlotKind::Manifest,
                id(7),
                provider.clone(),
                claim_id,
                id(8),
            )
            .unwrap();
        let m = object(
            state.attempt.as_ref().unwrap().manifest.target(),
            "exact-v1",
        );
        let state = state
            .acknowledge(
                &owner,
                &a,
                1,
                BackupSlotKind::Manifest,
                &claim,
                m.clone(),
                id(9),
            )
            .unwrap();
        let state = state
            .confirm(
                &owner,
                &a,
                &aa,
                t(12),
                1,
                BackupSlotKind::Manifest,
                &m,
                sha(&manifest),
                retained(&m),
                id(10),
            )
            .unwrap();
        let (partial, partial_idle) = state
            .abandon(
                &owner,
                &a,
                &aa,
                t(12),
                1,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(11),
                max,
            )
            .unwrap();
        assert!(partial.attempt.is_none());
        assert_eq!(partial_idle.highwater, 1);
        // Fully acknowledged two-slot attempt must continue to VERIFY/FINISH and
        // is never abandoned or made eligible for a new provider PUT sequence.
        let state = state
            .start(
                &owner,
                &a,
                &aa,
                t(12),
                1,
                BackupSlotKind::Content,
                t(50),
                id(11),
            )
            .unwrap();
        let claim_id = provider_claim_id(
            &owner,
            state.attempt.as_ref().unwrap(),
            1,
            BackupSlotKind::Content,
            id(11),
            &provider,
        )
        .unwrap();
        let claim = ProviderAdmission {
            start_log: id(11),
            admitted_log: id(12),
            provider: provider.clone(),
            claim_id,
        };
        let state = state
            .admit_provider(
                &owner,
                &a,
                &aa,
                t(12),
                1,
                BackupSlotKind::Content,
                id(11),
                provider,
                claim_id,
                id(12),
            )
            .unwrap();
        let d = object(state.attempt.as_ref().unwrap().content.target(), "exact-v2");
        let state = state
            .acknowledge(&owner, &a, 1, BackupSlotKind::Content, &claim, d, id(13))
            .unwrap();
        assert!(state
            .abandon(
                &owner,
                &a,
                &aa,
                t(12),
                1,
                id(6),
                capture.manifest_sha256,
                capture.content_sha256,
                id(14),
                max
            )
            .is_err());
    }
    #[test]
    fn root_backup_action_outer_codec_and_scope_is_exact() {
        let (c, manifest, _) = capture();
        let action = super::super::control::ArchiveAction::RootBackup(RootBackupAction::Begin {
            purpose: BackupPurpose::InitialRoot,
            manifest,
            content_sha256: c.content_sha256,
            required_through: c.required_through,
        });
        let command = TypedCommand::ArchiveControl(
            super::super::control::ArchiveControlCommand::new(
                route(),
                1,
                t(6),
                [1; 32],
                [2; 32],
                &actor(1),
                &action,
                ArchiveLimits {
                    max_object_bytes: 1024 * 1024,
                    max_receipt_payload: 32768,
                    max_roster_anchors: 8,
                    max_leaf_bytes: 8192,
                },
            )
            .unwrap(),
        );
        let encoded = command.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&encoded, command.required_features(), 1, 32768).unwrap(),
            command
        );
        let abandon = RootBackupAction::Abandon {
            sequence: 1,
            reserved_at: id(6),
            manifest_sha256: c.manifest_sha256,
            content_sha256: c.content_sha256,
        };
        let abandon_command = TypedCommand::ArchiveControl(
            super::super::control::ArchiveControlCommand::new(
                route(),
                1,
                t(7),
                [1; 32],
                [2; 32],
                &actor(1),
                &super::super::control::ArchiveAction::RootBackup(abandon),
                ArchiveLimits {
                    max_object_bytes: 1024 * 1024,
                    max_receipt_payload: 32768,
                    max_roster_anchors: 8,
                    max_leaf_bytes: 8192,
                },
            )
            .unwrap(),
        );
        let encoded = abandon_command.encode_payload(32768).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&encoded, abandon_command.required_features(), 1, 32768)
                .unwrap(),
            abandon_command
        );
        let mut wrong = route();
        wrong.scope_id = b"foreign".to_vec();
        assert!(super::super::control::ArchiveControlCommand::new(
            wrong,
            1,
            t(6),
            [1; 32],
            [2; 32],
            &actor(1),
            &action,
            ArchiveLimits {
                max_object_bytes: 1024 * 1024,
                max_receipt_payload: 32768,
                max_roster_anchors: 8,
                max_leaf_bytes: 8192
            }
        )
        .is_err());
    }
}

#[cfg(test)]
#[test]
fn original_root_backup_attempt_has_bounded_inline_owner() {
    assert!(std::mem::size_of::<Option<Box<RootBackupAttempt>>>() <= 16);
    assert!(std::mem::size_of::<RootBackupTransfer>() <= 2700);
}
