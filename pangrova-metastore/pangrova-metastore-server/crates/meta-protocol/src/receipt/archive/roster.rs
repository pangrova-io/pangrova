//! Bounded immutable proof roster for one exact original captured state cut.
//! It is never a current business archive root or generic key authority. The
//! real backup owner derives it from selected domain state, and the original
//! physical provider independently verifies every requested reachable ref.
use super::*;
use super::{
    index::{OriginalReadUse, OriginalReadWitness, WitnessProofSource},
    transfer::{ArchiveTransferState, SlotKind, SlotPhase, TransferSlot},
};
use crate::{
    command::MetaScopeRoute, index::pages::PathReadLimits, root::directory::ROOT_DIRECTORY_SCOPE,
    scope::recovery::roster::MAX_RECOVERY_SCOPES, storage::PersistedLogId,
};
pub const MAX_CAPTURED_SCOPE_BYTES: usize = 16 * 1024;
pub const MAX_CAPTURED_ROSTER_BYTES: usize =
    24 + 2 + MAX_RECOVERY_SCOPES * (2 + MAX_CAPTURED_SCOPE_BYTES);
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapturedArchiveMode {
    Idle,
    KnownReceiptCustody,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapturedArchiveScope {
    pub route: MetaScopeRoute,
    pub root: ArchiveRoot,
    pub transfer: ArchiveTransferState,
    pub limits: ArchiveLimits,
    pub mode: CapturedArchiveMode,
    pub coverage: Option<super::index::coverage::CompletedCoverage>,
    pub route_raw_sha256: Hash,
    pub root_raw_sha256: Hash,
    pub transfer_raw_sha256: Hash,
    pub budget_raw_sha256: Hash,
    pub policy_raw_sha256: Hash,
}
impl CapturedArchiveScope {
    fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.route.validate()?;
        valid_limits(self.limits)?;
        if self.transfer.cluster_incarnation != self.route.cluster_incarnation
            || self.transfer.scope_id != self.route.scope_id
            || self.root.scope_id != self.route.scope_id
            || self.root.count > self.transfer.prior_committed_sequence()?
            || [
                self.route_raw_sha256,
                self.root_raw_sha256,
                self.transfer_raw_sha256,
                self.budget_raw_sha256,
                self.policy_raw_sha256,
            ]
            .contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        self.transfer.require_current_route(&self.route)?;
        match self.mode {
            CapturedArchiveMode::Idle if self.transfer.active.is_idle() => {}
            CapturedArchiveMode::KnownReceiptCustody => {
                self.known_custody_objects()?;
            }
            _ => return Err(CodecError::Inconsistent),
        }
        if let Some(ref root) = self.root.index {
            self.transfer.namespace.require_index_ref(
                &self.route.cluster_incarnation,
                &self.route.scope_id,
                self.transfer.prior_committed_sequence()?,
                &root.object,
                self.limits.max_object_bytes,
            )?;
        }
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        p.push(match self.mode {
            CapturedArchiveMode::Idle => 1,
            CapturedArchiveMode::KnownReceiptCustody => 2,
        });
        p.extend(self.limits.max_object_bytes.to_be_bytes());
        for v in [
            self.limits.max_receipt_payload,
            self.limits.max_roster_anchors,
            self.limits.max_leaf_bytes,
        ] {
            p.extend(
                u32::try_from(v)
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
        }
        framed(&mut p, &self.root.encode(0, self.limits)?)?;
        framed(
            &mut p,
            &self.transfer.encode(0, self.limits.max_object_bytes)?,
        )?;
        match &self.coverage {
            None => p.push(0),
            Some(c) => {
                p.push(1);
                c.append(&mut p)?;
            }
        }
        for hash in [
            self.route_raw_sha256,
            self.root_raw_sha256,
            self.transfer_raw_sha256,
            self.budget_raw_sha256,
            self.policy_raw_sha256,
        ] {
            p.extend(hash)
        }
        if p.len() > MAX_CAPTURED_SCOPE_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    fn decode(raw: &[u8]) -> Result<Self, CodecError> {
        if raw.len() > MAX_CAPTURED_SCOPE_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(raw);
        let route = MetaScopeRoute::read(&mut r)?;
        let mode = match r.u8()? {
            1 => CapturedArchiveMode::Idle,
            2 => CapturedArchiveMode::KnownReceiptCustody,
            _ => return Err(CodecError::Kind),
        };
        let limits = ArchiveLimits {
            max_object_bytes: r.u64()?,
            max_receipt_payload: usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?,
            max_roster_anchors: usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?,
            max_leaf_bytes: usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?,
        };
        let (rr, root) =
            ArchiveRoot::decode(&read_frame(&mut r, MAX_CAPTURED_SCOPE_BYTES)?, limits)?;
        let (tr, transfer) = ArchiveTransferState::decode(
            &read_frame(&mut r, MAX_CAPTURED_SCOPE_BYTES)?,
            limits.max_object_bytes,
        )?;
        let coverage = match r.u8()? {
            0 => None,
            1 => Some(super::index::coverage::CompletedCoverage::read(&mut r)?),
            _ => return Err(CodecError::Kind),
        };
        let v = Self {
            route,
            root,
            transfer,
            limits,
            mode,
            coverage,
            route_raw_sha256: hash(&mut r)?,
            root_raw_sha256: hash(&mut r)?,
            transfer_raw_sha256: hash(&mut r)?,
            budget_raw_sha256: hash(&mut r)?,
            policy_raw_sha256: hash(&mut r)?,
        };
        r.finish()?;
        if rr != 0 || tr != 0 || v.encode()? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    /// Captured active custody is not an ordinary archive/index authority.
    /// Exact original START without a known ACK is deliberately unavailable.
    pub fn known_custody_objects(&self) -> Result<Vec<(SlotKind, ImmutableObjectRef)>, CodecError> {
        if self.mode != CapturedArchiveMode::KnownReceiptCustody
            || self.route.scope_id == ROOT_DIRECTORY_SCOPE
        {
            return Err(CodecError::Inconsistent);
        }
        let a = self
            .transfer
            .active
            .receipt()
            .ok_or(CodecError::Inconsistent)?;
        if a.sequence != self.transfer.highwater
            || a.root_commitment != self.root.commitment(self.limits)?
        {
            return Err(CodecError::Inconsistent);
        }
        let mut out = Vec::with_capacity(2);
        let mut slot = |kind: SlotKind, s: &TransferSlot| -> Result<(), CodecError> {
            match &s.phase {
                SlotPhase::Reserved => Ok(()),
                SlotPhase::Started(_) => Err(CodecError::Inconsistent),
                SlotPhase::Acknowledged(_, o) | SlotPhase::Verified(_, o, _) => {
                    s.target.require_matches(o, self.limits.max_object_bytes)?;
                    out.push((kind, o.clone()));
                    Ok(())
                }
            }
        };
        slot(SlotKind::Receipt, &a.receipt)?;
        if let Some(index) = &a.index {
            slot(SlotKind::Index, index)?;
        }
        self.transfer.encode(0, self.limits.max_object_bytes)?;
        Ok(out)
    }
    pub fn require_custody_target(
        &self,
        sequence: u64,
        kind: SlotKind,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
    ) -> Result<(), CodecError> {
        self.encode()?;
        let a = self
            .transfer
            .active
            .receipt()
            .ok_or(CodecError::Inconsistent)?;
        if a.sequence != sequence
            || !self
                .known_custody_objects()?
                .iter()
                .any(|(k, o)| *k == kind && o == object)
            || matches!(usage,OriginalReadUse::Range{offset,length} if offset!=0||length!=object.size_bytes as u64)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Actual provider must independently read the exact original entire known
    /// immutable revision and get current irreversible COMPLIANCE evidence.
    /// No target version fabricated from a Reserved slot; no new PUT.
    pub fn verify_custody_readback(
        &self,
        sequence: u64,
        kind: SlotKind,
        object: &ImmutableObjectRef,
        bytes: &[u8],
        retention: &super::safety::FixedRetentionEvidence,
        required: InstantValue,
        now: InstantValue,
    ) -> Result<InstantValue, CodecError> {
        self.require_custody_target(
            sequence,
            kind,
            object,
            OriginalReadUse::Range {
                offset: 0,
                length: object.size_bytes as u64,
            },
        )?;
        if bytes.len() as u64 != object.size_bytes as u64 || sha(bytes) != object.content_sha256 {
            return Err(CodecError::Checksum);
        }
        retention.require(object, required, now, self.limits.max_object_bytes)?;
        // A verified slot can only be re-observed with no lower previous actual
        // immutable fixed retention. Original starter, phase and version stay.
        let a = self
            .transfer
            .active
            .receipt()
            .ok_or(CodecError::Inconsistent)?;
        let slot = match kind {
            SlotKind::Receipt => &a.receipt,
            SlotKind::Index => a.index.as_ref().ok_or(CodecError::Inconsistent)?,
        };
        if let SlotPhase::Verified(_, _, old) = &slot.phase {
            if retention.retained_through < old.retained_through
                || retention.observed_at < old.observed_at
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(retention.retained_through)
    }
    pub fn require_original_read_source(
        &self,
        witness: &dyn WitnessProofSource,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        self.encode()?;
        OriginalReadWitness::require_source(
            witness,
            &self.root,
            &self.transfer,
            object,
            usage,
            self.limits,
            budget,
        )
    }
    pub fn require_original_read(
        &self,
        witness: &OriginalReadWitness,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        budget: PathReadLimits,
    ) -> Result<(), CodecError> {
        self.encode()?;
        witness.require_target(
            &self.root,
            &self.transfer,
            object,
            usage,
            self.limits,
            budget,
        )
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapturedArchiveRoster {
    pub captured: PersistedLogId,
    pub scopes: Vec<CapturedArchiveScope>,
}
impl CapturedArchiveRoster {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.captured.index == 0
            || self.scopes.is_empty()
            || self.scopes.len() > MAX_RECOVERY_SCOPES
            || self
                .scopes
                .windows(2)
                .any(|w| w[0].route.scope_id >= w[1].route.scope_id)
            || self
                .scopes
                .iter()
                .all(|s| s.route.scope_id != ROOT_DIRECTORY_SCOPE)
        {
            return Err(CodecError::Inconsistent);
        }
        let first = &self.scopes[0].route;
        self.captured.append_payload(p);
        p.extend(
            u16::try_from(self.scopes.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        for s in &self.scopes {
            if s.route.cluster_incarnation != first.cluster_incarnation
                || s.route.group_id != first.group_id
                || s.route.directory_revision > self.captured.index
            {
                return Err(CodecError::Inconsistent);
            }
            s.transfer
                .require_applied(self.captured.index, self.captured)?;
            framed(p, &s.encode()?)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let captured = PersistedLogId::read_payload(r)?;
        let count = usize::from(r.u16()?);
        if count == 0 || count > MAX_RECOVERY_SCOPES {
            return Err(CodecError::Bounds);
        }
        let mut scopes = Vec::with_capacity(count);
        for _ in 0..count {
            scopes.push(CapturedArchiveScope::decode(&read_frame(
                r,
                MAX_CAPTURED_SCOPE_BYTES,
            )?)?)
        }
        let v = Self { captured, scopes };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_capture(
        &self,
        captured: PersistedLogId,
        cluster: &[u8],
        group: &[u8],
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self.captured != captured
            || self
                .scopes
                .iter()
                .any(|r| r.route.cluster_incarnation != cluster || r.route.group_id != group)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_backup_purpose(
        &self,
        purpose: &super::backup::BackupPurpose,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if self
            .scopes
            .iter()
            .any(|s| s.mode == CapturedArchiveMode::KnownReceiptCustody)
            && !matches!(purpose, super::backup::BackupPurpose::FloorAdvance(_))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn scope(&self, scope: &[u8]) -> Result<&CapturedArchiveScope, CodecError> {
        self.scopes
            .binary_search_by(|s| s.route.scope_id.as_slice().cmp(scope))
            .ok()
            .map(|i| &self.scopes[i])
            .ok_or(CodecError::Inconsistent)
    }
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-CAPTURED-ARCHIVE-ROSTER-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }
}
#[cfg(test)]
pub(crate) fn fixture_roster(
    cluster: &[u8],
    group: &[u8],
    captured: PersistedLogId,
) -> CapturedArchiveRoster {
    let scope = ROOT_DIRECTORY_SCOPE.to_vec();
    CapturedArchiveRoster {
        captured,
        scopes: vec![CapturedArchiveScope {
            route: MetaScopeRoute {
                cluster_incarnation: cluster.to_vec(),
                group_id: group.to_vec(),
                scope_id: scope.clone(),
                owner_epoch: 1,
                directory_revision: 1,
                authority_epoch: 1,
            },
            root: ArchiveRoot::empty(scope.clone()).unwrap(),
            transfer: ArchiveTransferState {
                cluster_incarnation: cluster.to_vec(),
                scope_id: scope,
                namespace: super::transfer::ArchiveNamespace {
                    provider: crate::object::ObjectProvider::S3,
                    scope_sha256: [7; 32],
                    key_prefix: "fixture/archive".into(),
                },
                highwater: 0,
                active: super::transfer::ArchiveActiveTransfer::Idle,
            },
            limits: ArchiveLimits {
                max_object_bytes: 1024 * 1024,
                max_receipt_payload: 32768,
                max_roster_anchors: 8,
                max_leaf_bytes: 8192,
            },
            mode: CapturedArchiveMode::Idle,
            coverage: None,
            route_raw_sha256: [1; 32],
            root_raw_sha256: [2; 32],
            transfer_raw_sha256: [3; 32],
            budget_raw_sha256: [4; 32],
            policy_raw_sha256: [5; 32],
        }],
    }
}
