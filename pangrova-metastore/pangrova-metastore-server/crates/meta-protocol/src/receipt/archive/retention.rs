//! Deterministic S19 hot receipt admission/retirement contract. The selected
//! generation owns the one durable archive root, replay watermark, receipt
//! budget and hot receipt. No network or provider credentials in Apply.
use super::index::{verify_page_insert, OriginalPath};
use super::*;
use super::{safety::ArchiveSafetyBarrier, transfer::ArchiveAuthority};
use crate::state::ReceiptBudget;
/// First terminal-only issuer scans the complete committed hot roster.
/// Provisioning must never admit a scope too large for this operation.
pub const MAX_TERMINAL_HOT_RECEIPTS: u64 = 4096;
pub const MAX_TERMINAL_HOT_BYTES: u64 = 64 * 1024 * 1024;

/// Durable original scope retention policy. The watermark is an observation
/// from the original accountable retention/backup/hold actor, not caller
/// supplied authority. Advancing this record is a separate typed admin flow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveRetentionPolicy {
    pub scope_id: Vec<u8>,
    pub safe_through_revision: u64,
    pub safe_before: InstantValue,
    pub max_object_bytes: u64,
    pub max_leaf_bytes: u32,
    pub min_hot_replay_millis: u64,
    pub min_archive_protection_millis: u64,
}
impl ArchiveRetentionPolicy {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        opaque(&self.scope_id)?;
        self.safe_before.validate()?;
        if self.safe_before.nano % 1000 != 0
            || self.max_object_bytes == 0
            || self.max_object_bytes > 8 * 1024 * 1024
            || self.max_leaf_bytes == 0
            || self.max_leaf_bytes as usize > crate::index::MAX_LEAF_BYTES
            || self.min_hot_replay_millis == 0
            || self.min_archive_protection_millis == 0
        {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.scope_id)?;
        p.extend(self.safe_through_revision.to_be_bytes());
        self.safe_before.append(&mut p);
        p.extend(self.max_object_bytes.to_be_bytes());
        p.extend(self.max_leaf_bytes.to_be_bytes());
        p.extend(self.min_hot_replay_millis.to_be_bytes());
        p.extend(self.min_archive_protection_millis.to_be_bytes());
        Ok(p)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if self.safe_through_revision > revision {
            return Err(CodecError::Inconsistent);
        }
        storage::encode(
            Kind::ArchiveRetentionPolicy,
            revision,
            FEATURE_ARCHIVE,
            &self.payload()?,
            512,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) =
            storage::decode(Kind::ArchiveRetentionPolicy, bytes, FEATURE_ARCHIVE, 512)?;
        if features != FEATURE_ARCHIVE {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let policy = Self {
            scope_id: read_frame(&mut r, MAX_OP_ID)?,
            safe_through_revision: r.u64()?,
            safe_before: InstantValue::read(&mut r)?,
            max_object_bytes: r.u64()?,
            max_leaf_bytes: r.u32()?,
            min_hot_replay_millis: r.u64()?,
            min_archive_protection_millis: r.u64()?,
        };
        r.finish()?;
        if policy.payload()? != p || policy.safe_through_revision > revision {
            return Err(CodecError::Inconsistent);
        }
        Ok((revision, policy))
    }
    /// Stable committed authority configuration only. Mutable safety watermark
    /// and hot receipt occupancy are checked from current raw selected rows
    /// at every effect; advancing them must not silently change the role.
    pub fn authority_config_sha256(&self, budget: &ReceiptBudget) -> Result<[u8; 32], CodecError> {
        self.limits(budget)?;
        let mut p = b"PANGROVA-META-ARCHIVE-AUTHORITY-CONFIG-V1\0".to_vec();
        framed(&mut p, &self.scope_id)?;
        p.extend(self.max_object_bytes.to_be_bytes());
        p.extend(self.max_leaf_bytes.to_be_bytes());
        p.extend(self.min_hot_replay_millis.to_be_bytes());
        p.extend(self.min_archive_protection_millis.to_be_bytes());
        p.extend(budget.max_roster_anchors.to_be_bytes());
        p.extend(budget.max_receipt_payload.to_be_bytes());
        p.extend(budget.max_count.to_be_bytes());
        p.extend(budget.max_bytes.to_be_bytes());
        Ok(sha(&p))
    }
    pub fn required_archive_horizon(
        &self,
        clock: InstantValue,
    ) -> Result<InstantValue, CodecError> {
        self.payload()?;
        archive_protection_horizon(clock, self.min_archive_protection_millis)
    }
    pub fn limits(&self, budget: &ReceiptBudget) -> Result<ArchiveLimits, CodecError> {
        self.payload()?;
        budget.validate()?;
        if budget.max_count > MAX_TERMINAL_HOT_RECEIPTS || budget.max_bytes > MAX_TERMINAL_HOT_BYTES
        {
            return Err(CodecError::Bounds);
        }
        let limits = ArchiveLimits {
            max_object_bytes: self.max_object_bytes,
            max_receipt_payload: budget.max_receipt_payload as usize,
            max_roster_anchors: budget.max_roster_anchors as usize,
            max_leaf_bytes: self.max_leaf_bytes as usize,
        };
        valid_limits(limits)?;
        Ok(limits)
    }
}

/// The same exact policy horizon arithmetic is used at deterministic issuance
/// and fresh physical purge admission. No second clock/retention authority.
pub fn archive_protection_horizon(
    clock: InstantValue,
    millis: u64,
) -> Result<InstantValue, CodecError> {
    if millis == 0 {
        return Err(CodecError::Bounds);
    }
    clock.validate()?;
    let micros = i128::from(clock.epoch_second) * 1_000_000 + i128::from(clock.nano / 1000);
    let end = micros
        .checked_add(i128::from(millis) * 1000)
        .ok_or(CodecError::Bounds)?;
    let result = InstantValue {
        epoch_second: i64::try_from(end.div_euclid(1_000_000)).map_err(|_| CodecError::Bounds)?,
        nano: u32::try_from(end.rem_euclid(1_000_000) * 1000).map_err(|_| CodecError::Bounds)?,
    };
    result.validate()?;
    Ok(result)
}
/// Deterministic first terminal-only watermark. Actual caller must be the
/// authenticated current original archive actor. Current supported receipts
/// are single-Raft-apply terminal outcomes; no independent external operation
/// family may use this watermark. Immutable archived objects are never erased
/// by this deadline or by backup age.
fn retention_cutoff(
    committed_clock: InstantValue,
    min_hot_replay_millis: u64,
) -> Result<InstantValue, CodecError> {
    subtract_micros(committed_clock, i128::from(min_hot_replay_millis) * 1000)
}
/// The provider requires strictly positive remaining protection after a
/// new upload deadline. Never reinterpret a previously committed START.
pub fn latest_archive_upload_deadline(
    retained_through: InstantValue,
) -> Result<InstantValue, CodecError> {
    subtract_micros(retained_through, 1)
}
fn subtract_micros(
    committed_clock: InstantValue,
    interval: i128,
) -> Result<InstantValue, CodecError> {
    committed_clock.validate()?;
    if committed_clock.nano % 1000 != 0 || interval <= 0 {
        return Err(CodecError::Bounds);
    }
    let micros = i128::from(committed_clock.epoch_second) * 1_000_000
        + i128::from(committed_clock.nano / 1000);
    let cutoff = micros.checked_sub(interval).ok_or(CodecError::Bounds)?;
    let cutoff = InstantValue {
        epoch_second: i64::try_from(cutoff.div_euclid(1_000_000))
            .map_err(|_| CodecError::Bounds)?,
        nano: u32::try_from(cutoff.rem_euclid(1_000_000) * 1000).map_err(|_| CodecError::Bounds)?,
    };
    cutoff.validate()?;
    Ok(cutoff)
}
pub fn advance_terminal_watermark(
    current: &ArchiveRetentionPolicy,
    applied_revision: u64,
    committed_clock: InstantValue,
) -> Result<ArchiveRetentionPolicy, CodecError> {
    current.payload()?;
    committed_clock.validate()?;
    if current.safe_through_revision > applied_revision || committed_clock.nano % 1000 != 0 {
        return Err(CodecError::Inconsistent);
    }
    let cutoff = retention_cutoff(committed_clock, current.min_hot_replay_millis)?;
    if current.safe_before > cutoff {
        return Err(CodecError::Inconsistent);
    }
    let mut next = current.clone();
    next.safe_through_revision = applied_revision;
    next.safe_before = cutoff;
    next.payload()?;
    Ok(next)
}
/// Original scope provisioning contract; actual placement/authorization
/// owner installs these three records atomically with route, clock and budget.
/// This only constructs explicit empty genesis; cannot reset an existing scope.
#[derive(Clone, Debug)]
pub struct ArchiveGenesis {
    pub root: ArchiveRoot,
    pub retention: ArchiveRetentionPolicy,
    pub transfer: super::transfer::ArchiveTransferState,
    pub barrier: ArchiveSafetyBarrier,
}
impl ArchiveGenesis {
    pub fn new(
        cluster: Vec<u8>,
        scope: Vec<u8>,
        namespace: super::transfer::ArchiveNamespace,
        clock: InstantValue,
        min_hot_replay_millis: u64,
        min_archive_protection_millis: u64,
        max_object_bytes: u64,
        max_leaf_bytes: u32,
    ) -> Result<Self, CodecError> {
        let root = ArchiveRoot::empty(scope.clone())?;
        let retention = ArchiveRetentionPolicy {
            scope_id: scope.clone(),
            safe_through_revision: 0,
            safe_before: retention_cutoff(clock, min_hot_replay_millis)?,
            max_object_bytes,
            max_leaf_bytes,
            min_hot_replay_millis,
            min_archive_protection_millis,
        };
        retention.payload()?;
        let transfer = super::transfer::ArchiveTransferState {
            cluster_incarnation: cluster,
            scope_id: scope,
            namespace,
            highwater: 0,
            active: crate::receipt::archive::transfer::ArchiveActiveTransfer::Idle,
        };
        transfer.encode(0, max_object_bytes)?;
        let barrier = ArchiveSafetyBarrier {
            scope_id: root.scope_id.clone(),
            epoch: 0,
            coverage: Default::default(),
            verified: None,
        };
        barrier.encode(0, max_object_bytes)?;
        Ok(Self {
            root,
            retention,
            transfer,
            barrier,
        })
    }
    /// Canonical explicit empty-root proof for the actually selected genesis.
    /// Caller must first obtain exact committed root/current authorization.
    pub fn empty_evidence(
        &self,
        budget: &ReceiptBudget,
    ) -> Result<ArchiveAdmissionEvidence, CodecError> {
        self.root
            .empty_admission_evidence(self.retention.limits(budget)?)
    }
}
impl ArchiveRoot {
    /// Exact proof only for a caller's already selected, committed empty root.
    /// A nonempty root requires actual authenticated immutable provider proof;
    /// this helper never manufactures an empty root from missing state.
    pub fn empty_admission_evidence(
        &self,
        limits: ArchiveLimits,
    ) -> Result<ArchiveAdmissionEvidence, CodecError> {
        ArchiveAdmissionEvidence::from_proof(
            &ArchiveAdmissionProof {
                membership: self.empty_lookup_proof(limits)?,
                archived_receipt_bytes: None,
            },
            limits,
        )
    }

    pub(super) fn empty_lookup_proof(
        &self,
        limits: ArchiveLimits,
    ) -> Result<ArchiveLookupProof, CodecError> {
        if self.count != 0 || self.index.is_some() {
            return Err(CodecError::Inconsistent);
        }
        Ok(ArchiveLookupProof {
            expected_root: self.commitment(limits)?,
            path: Proof::for_empty_tree(DOMAIN),
            leaf: None,
        })
    }
}
#[derive(Clone, Debug)]
pub struct ArchiveAdmissionProof {
    pub membership: ArchiveLookupProof,
    pub archived_receipt_bytes: Option<Vec<u8>>,
}
impl ArchiveAdmissionProof {
    /// Exact fixed-depth proof plus optional complete canonical receipt bytes.
    /// The scope/operation/kind/digest belong to the surrounding typed command,
    /// never to a second opaque operation identity in this sidecar.
    pub fn encode(&self, limits: ArchiveLimits) -> Result<Vec<u8>, CodecError> {
        valid_limits(limits)?;
        let mut p = Vec::new();
        p.extend(self.membership.expected_root);
        p.extend(self.membership.path.encode());
        match &self.membership.leaf {
            None => {
                if self.archived_receipt_bytes.is_some() {
                    return Err(CodecError::NonCanonical);
                }
                p.push(0);
            }
            Some(leaf) => {
                p.push(1);
                let leaf = leaf.encode(limits)?;
                p.extend(
                    u32::try_from(leaf.len())
                        .map_err(|_| CodecError::Bounds)?
                        .to_be_bytes(),
                );
                p.extend(leaf);
            }
        }
        match &self.archived_receipt_bytes {
            None => p.push(0),
            Some(bytes) => {
                let leaf = self
                    .membership
                    .leaf
                    .as_ref()
                    .ok_or(CodecError::NonCanonical)?;
                leaf.verify_receipt_bytes(bytes, limits)?;
                p.push(1);
                p.extend(
                    u32::try_from(bytes.len())
                        .map_err(|_| CodecError::Bounds)?
                        .to_be_bytes(),
                );
                p.extend(bytes);
            }
        }
        Ok(p)
    }
    /// Local decode bound is additive; never allocate a claimed arbitrary
    /// payload before checking leaf and receipt lengths against admitted limits.
    pub fn decode(bytes: &[u8], limits: ArchiveLimits) -> Result<Self, CodecError> {
        valid_limits(limits)?;
        let receipt_bound = storage::max_encoded_envelope_bytes(limits.max_receipt_payload)?;
        let maximum = 32usize
            .checked_add(crate::index::PROOF_BYTES)
            .and_then(|n| n.checked_add(10))
            .and_then(|n| n.checked_add(limits.max_leaf_bytes))
            .and_then(|n| n.checked_add(receipt_bound))
            .ok_or(CodecError::Bounds)?;
        if bytes.len() > maximum {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let expected_root = hash(&mut r)?;
        let path = Proof::decode(r.take(crate::index::PROOF_BYTES)?)
            .map_err(|_| CodecError::NonCanonical)?;
        let leaf = match r.u8()? {
            0 => None,
            1 => {
                let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
                if n > limits.max_leaf_bytes {
                    return Err(CodecError::Bounds);
                }
                Some(ArchiveLeaf::decode(r.take(n)?, limits)?)
            }
            _ => return Err(CodecError::NonCanonical),
        };
        let archived_receipt_bytes = match r.u8()? {
            0 => None,
            1 => {
                let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
                if n > receipt_bound {
                    return Err(CodecError::Bounds);
                }
                Some(r.take(n)?.to_vec())
            }
            _ => return Err(CodecError::NonCanonical),
        };
        r.finish()?;
        let value = Self {
            membership: ArchiveLookupProof {
                expected_root,
                path,
                leaf,
            },
            archived_receipt_bytes,
        };
        if value.encode(limits)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(value)
    }
}

/// Actual durable barrier, not the mathematical clock, is the authoritative
/// safe watermark. Timing bounds only constrain already verified evidence.
pub fn advance_verified_watermark(
    current: &ArchiveRetentionPolicy,
    barrier: &ArchiveSafetyBarrier,
    actor: &ArchiveAuthority,
    root: &ArchiveRoot,
    budget: &ReceiptBudget,
    route_sha256: Hash,
    cluster: &[u8],
    group: &[u8],
    applied: crate::storage::PersistedLogId,
    clock: InstantValue,
) -> Result<ArchiveRetentionPolicy, CodecError> {
    let v = barrier.require_current(
        actor,
        root,
        current,
        route_sha256,
        cluster,
        group,
        applied,
        clock,
        current.limits(budget)?,
    )?;
    let mut next = current.clone();
    next.safe_through_revision = v.safe_through_revision;
    next.safe_before = v.safe_before;
    next.payload()?;
    Ok(next)
}
/// Mandatory current archive feature for every new normal command. The
/// proof may be absent only for an actual exact hot receipt in Apply.
pub const FEATURE_ARCHIVE: u64 = 8;
/// Canonical sidecar bytes, not part of stable business intent digest.
/// Serde/OpenRaft transport never substitutes for strict encode/decode.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ArchiveAdmissionEvidence(Vec<u8>);
impl ArchiveAdmissionEvidence {
    pub fn from_proof(
        proof: &ArchiveAdmissionProof,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        Ok(Self(proof.encode(limits)?))
    }
    pub fn decode_for_policy(
        &self,
        limits: ArchiveLimits,
    ) -> Result<ArchiveAdmissionProof, CodecError> {
        ArchiveAdmissionProof::decode(&self.0, limits)
    }
    fn hard_limits(max: usize) -> ArchiveLimits {
        ArchiveLimits {
            max_object_bytes: 8 * 1024 * 1024,
            max_receipt_payload: max,
            max_roster_anchors: max / 40 + 1,
            max_leaf_bytes: crate::index::MAX_LEAF_BYTES,
        }
    }
    pub(crate) fn append_optional(
        value: Option<&Self>,
        p: &mut Vec<u8>,
        max: usize,
    ) -> Result<(), CodecError> {
        match value {
            None => p.push(0),
            Some(v) => {
                if v.0.len() > max {
                    return Err(CodecError::Bounds);
                }
                v.decode_for_policy(Self::hard_limits(max))?;
                p.push(1);
                p.extend(
                    u32::try_from(v.0.len())
                        .map_err(|_| CodecError::Bounds)?
                        .to_be_bytes(),
                );
                p.extend(&v.0);
            }
        }
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn read_optional(
        r: &mut Cursor<'_>,
        max: usize,
    ) -> Result<Option<Self>, CodecError> {
        match r.u8()? {
            0 => Ok(None),
            1 => {
                let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
                if n > max {
                    return Err(CodecError::Bounds);
                }
                let v = Self(r.take(n)?.to_vec());
                v.decode_for_policy(Self::hard_limits(max))?;
                Ok(Some(v))
            }
            _ => Err(CodecError::NonCanonical),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdmissionDecision {
    ExactReplay(OperationReceipt),
    Conflict,
    NotAdmittedUnavailable,
    ProvenNewOperation,
}

/// The only hot/archived identity decision. A typed mutation MAY proceed
/// only with exact proven nonmembership under the currently selected root;
/// missing proof/old root or missing archived bytes never means new op.
/// This is not authorization; original route/auth/owner/deadline gates apply.
pub fn resolve_admission(
    root: &ArchiveRoot,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    intent_sha256: Hash,
    hot_receipt: Option<&[u8]>,
    archive: Option<&ArchiveAdmissionProof>,
    limits: ArchiveLimits,
) -> Result<AdmissionDecision, CodecError> {
    if root.scope_id != scope {
        return Err(CodecError::Inconsistent);
    }
    root.commitment(limits)?;
    kind.require_scope(scope)?;
    if let Some(bytes) = hot_receipt {
        let receipt =
            decode_operation_receipt(bytes, limits.max_receipt_payload, limits.max_roster_anchors)?;
        if receipt.operation_id()? != operation
            || receipt.encode(limits.max_receipt_payload)? != bytes
        {
            return Err(CodecError::Inconsistent);
        }
        ReceiptKind::of(&receipt).require_scope(scope)?;
        if receipt.intent_sha256()? != intent_sha256 {
            return Ok(AdmissionDecision::Conflict);
        }
        if ReceiptKind::of(&receipt) != kind {
            return Err(CodecError::Inconsistent);
        }
        return Ok(AdmissionDecision::ExactReplay(receipt));
    }
    let Some(archive) = archive else {
        return Ok(AdmissionDecision::NotAdmittedUnavailable);
    };
    match lookup(
        root,
        scope,
        operation,
        kind,
        intent_sha256,
        Some(&archive.membership),
        limits,
    )? {
        LookupDecision::Unavailable => Ok(AdmissionDecision::NotAdmittedUnavailable),
        LookupDecision::Conflict => Ok(AdmissionDecision::Conflict),
        LookupDecision::ProvenNonmembership => {
            if archive.archived_receipt_bytes.is_some() {
                return Err(CodecError::NonCanonical);
            }
            Ok(AdmissionDecision::ProvenNewOperation)
        }
        LookupDecision::Historical(leaf) => match &archive.archived_receipt_bytes {
            None => Ok(AdmissionDecision::NotAdmittedUnavailable),
            Some(bytes) => Ok(AdmissionDecision::ExactReplay(
                leaf.verify_receipt_bytes(bytes, limits)?,
            )),
        },
    }
}
/// Read-only exact historical receipt resolution by operation identity. The
/// proof must bind the selected root, operation, kind and complete canonical
/// receipt bytes; the leaf digest is verified internally by the canonical leaf
/// and receipt bytes. Missing proof or nonmembership is unavailable, never a
/// new operation or absence permission.
pub fn resolve_historical_admission(
    root: &ArchiveRoot,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    archive: Option<&ArchiveAdmissionProof>,
    limits: ArchiveLimits,
) -> Result<AdmissionDecision, CodecError> {
    if root.scope_id != scope {
        return Err(CodecError::Inconsistent);
    }
    root.commitment(limits)?;
    kind.require_scope(scope)?;
    let Some(archive) = archive else {
        return Ok(AdmissionDecision::NotAdmittedUnavailable);
    };
    match lookup_historical(
        root,
        scope,
        operation,
        kind,
        Some(&archive.membership),
        limits,
    )? {
        LookupDecision::Unavailable => Ok(AdmissionDecision::NotAdmittedUnavailable),
        LookupDecision::Conflict => Ok(AdmissionDecision::Conflict),
        LookupDecision::ProvenNonmembership => Ok(AdmissionDecision::NotAdmittedUnavailable),
        LookupDecision::Historical(leaf) => match &archive.archived_receipt_bytes {
            None => Ok(AdmissionDecision::NotAdmittedUnavailable),
            Some(bytes) => {
                let receipt = leaf.verify_receipt_bytes(bytes, limits)?;
                if receipt.operation_id()? != operation {
                    return Err(CodecError::Inconsistent);
                }
                Ok(AdmissionDecision::ExactReplay(receipt))
            }
        },
    }
}

pub struct RetirementInput<'a> {
    pub root: &'a ArchiveRoot,
    pub policy: &'a ArchiveRetentionPolicy,
    pub budget: &'a ReceiptBudget,
    pub barrier: &'a ArchiveSafetyBarrier,
    pub actor: &'a ArchiveAuthority,
    pub route_sha256: Hash,
    pub cluster: &'a [u8],
    pub group: &'a [u8],
    pub coverage: ArchiveInsertCoverage,
    pub current_applied: crate::storage::PersistedLogId,
    pub committed_clock: InstantValue,
    pub old_path: &'a OriginalPath,
    pub leaf: &'a ArchiveLeaf,
    pub exact_hot_receipt: &'a [u8],
    pub verified_receipt_chunk: &'a [u8],
    pub new_index_object: ImmutableObjectRef,
    pub verified_index_page: &'a [u8],
}
#[derive(Clone, Debug)]
pub struct RetirementPlan {
    pub root: ArchiveRootCandidate,
    pub next_budget: ReceiptBudget,
    pub applied_revision: u64,
}

/// Only the currently implemented terminal single-Raft-apply command
/// families have no independent unresolved storage/remote side effect.
/// Future receipt variants require explicit original domain retention proof;
/// there is no catch-all and no TTL erase. The physical transfer actor must
/// independently verify both artifacts and hold current authorization.
pub fn plan_terminal_retirement(
    input: RetirementInput<'_>,
    revision: u64,
) -> Result<RetirementPlan, CodecError> {
    let RetirementInput {
        root,
        policy,
        budget,
        barrier,
        actor,
        route_sha256,
        cluster,
        group,
        coverage,
        current_applied,
        committed_clock,
        old_path,
        leaf,
        exact_hot_receipt,
        verified_receipt_chunk,
        new_index_object,
        verified_index_page,
    } = input;
    let limits = policy.limits(budget)?;
    committed_clock.validate()?;
    let verified = barrier.require_current(
        actor,
        root,
        policy,
        route_sha256,
        cluster,
        group,
        current_applied,
        committed_clock,
        limits,
    )?;
    if coverage.required != verified.required_archive_through
        || coverage.observed_clock != committed_clock
        || policy.safe_through_revision > verified.safe_through_revision
        || policy.safe_before > verified.safe_before
    {
        return Err(CodecError::Inconsistent);
    }
    if root.scope_id != policy.scope_id
        || leaf.scope_id != policy.scope_id
        || current_applied.index.checked_add(1) != Some(revision)
        || policy.safe_through_revision > current_applied.index
        || policy.safe_before > committed_clock
        || leaf.applied_revision > policy.safe_through_revision
        || leaf.absolute_deadline >= policy.safe_before
    {
        return Err(CodecError::Inconsistent);
    }
    let actual = leaf.verify_receipt_bytes(exact_hot_receipt, limits)?;
    if super::safety::classify_terminal_receipt(&policy.scope_id, &actual)?
        != super::safety::TerminalReceiptClass::EligibleTerminal
    {
        return Err(CodecError::Inconsistent);
    }
    if !super::safety::within_terminal_watermark(
        &actual,
        policy.safe_through_revision,
        policy.safe_before,
    )? {
        return Err(CodecError::Inconsistent);
    }

    // Pure exact byte parity with the physically verified original chunk.
    // A leaf/range digest alone cannot prove the actual original provider body.
    let size = u64::try_from(verified_receipt_chunk.len()).map_err(|_| CodecError::Bounds)?;
    if size != leaf.object.size_bytes as u64
        || sha(verified_receipt_chunk) != leaf.object.content_sha256
    {
        return Err(CodecError::Checksum);
    }
    let start = usize::try_from(leaf.offset).map_err(|_| CodecError::Bounds)?;
    let end = start
        .checked_add(usize::try_from(leaf.length).map_err(|_| CodecError::Bounds)?)
        .ok_or(CodecError::Bounds)?;
    if verified_receipt_chunk.get(start..end) != Some(exact_hot_receipt) {
        return Err(CodecError::Checksum);
    }
    let root = verify_page_insert(
        root,
        old_path,
        leaf,
        exact_hot_receipt,
        new_index_object,
        verified_index_page,
        coverage,
        limits,
    )?;
    let mut next_budget = *budget;
    next_budget.used_count = next_budget
        .used_count
        .checked_sub(1)
        .ok_or(CodecError::Bounds)?;
    next_budget.used_bytes = next_budget
        .used_bytes
        .checked_sub(root.exact_hot_bytes)
        .ok_or(CodecError::Bounds)?;
    next_budget.validate()?;
    Ok(RetirementPlan {
        root,
        next_budget,
        applied_revision: revision,
    })
}

#[cfg(test)]
mod tests {
    use super::super::index::{prepare_page, read_path};
    use super::*;
    use crate::index::pages::{OriginalIndexReader, PathReadLimits, MAX_PAGE_BYTES};
    const SCOPE: &[u8] = crate::root::directory::EXECUTION_OWNER_SCOPE;
    const OP: &[u8] = b"operation";
    fn time(n: i64) -> InstantValue {
        InstantValue {
            epoch_second: n,
            nano: 0,
        }
    }
    fn object(key: &str, bytes: &[u8]) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: key.into(),
            version_id: "exact-v1".into(),
            size_bytes: bytes.len() as i64,
            content_sha256: sha(bytes),
        }
    }
    fn transfer(highwater: u64) -> super::super::transfer::ArchiveTransferState {
        super::super::transfer::ArchiveTransferState {
            cluster_incarnation: b"cluster".to_vec(),
            scope_id: SCOPE.to_vec(),
            namespace: super::super::transfer::ArchiveNamespace {
                provider: ObjectProvider::S3,
                scope_sha256: [1; 32],
                key_prefix: "archive".into(),
            },
            highwater,
            active: crate::receipt::archive::transfer::ArchiveActiveTransfer::Idle,
        }
    }
    struct NoProvider;
    impl OriginalIndexReader for NoProvider {
        fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            panic!("explicit empty archive should not access provider")
        }
    }
    struct OnePage(ImmutableObjectRef, Vec<u8>);
    impl OriginalIndexReader for OnePage {
        fn read_original(&mut self, object: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
            if object != &self.0 {
                return Err(CodecError::Inconsistent);
            }
            Ok(self.1.clone())
        }
    }
    struct Fixture {
        root: ArchiveRoot,
        policy: ArchiveRetentionPolicy,
        budget: ReceiptBudget,
        barrier: ArchiveSafetyBarrier,
        actor: ArchiveAuthority,
        leaf: ArchiveLeaf,
        raw: Vec<u8>,
        chunk: Vec<u8>,
        old_path: OriginalPath,
        page: Vec<u8>,
        index: ImmutableObjectRef,
    }
    impl Fixture {
        fn new() -> Self {
            let root = ArchiveRoot::empty(SCOPE.to_vec()).unwrap();
            let policy = ArchiveRetentionPolicy {
                scope_id: SCOPE.to_vec(),
                safe_through_revision: 8,
                safe_before: time(101),
                max_object_bytes: 1024 * 1024,
                max_leaf_bytes: 8192,
                min_hot_replay_millis: 1000,
                min_archive_protection_millis: 60000,
            };
            let receipt =
                crate::execution::owner::fixture_bulk_capacity(OP.to_vec(), [3; 32], 8, time(100));
            let raw = receipt.encode(32768).unwrap();
            let budget = ReceiptBudget {
                max_roster_anchors: 16,
                max_receipt_payload: 32768,
                max_count: 2,
                max_bytes: 1024 * 1024,
                used_count: 1,
                used_bytes: operation_receipt_storage_bytes(SCOPE, &receipt, 32768).unwrap(),
                reserved_count: 0,
                reserved_bytes: 0,
            };
            let mut chunk = b"prefix".to_vec();
            chunk.extend(&raw);
            chunk.extend(b"suffix");
            let leaf = ArchiveLeaf {
                scope_id: SCOPE.to_vec(),
                operation_id: OP.to_vec(),
                kind: ReceiptKind::ExecutionOwner,
                intent_sha256: [3; 32],
                absolute_deadline: time(100),
                applied_revision: 8,
                object: object(
                    &transfer(0)
                        .namespace
                        .key(
                            b"cluster",
                            SCOPE,
                            1,
                            super::super::transfer::SlotKind::Receipt,
                        )
                        .unwrap(),
                    &chunk,
                ),
                offset: 6,
                length: raw.len() as u64,
                receipt_sha256: sha(&raw),
            };
            let limits = policy.limits(&budget).unwrap();
            let old_path = read_path(
                &root,
                &transfer(0),
                SCOPE,
                OP,
                &mut NoProvider,
                limits,
                PathReadLimits {
                    max_page_reads: 1,
                    max_total_bytes: MAX_PAGE_BYTES as u64,
                },
            )
            .unwrap();
            let page = prepare_page(&root, &old_path, &leaf, limits).unwrap();
            let index = object(
                &transfer(0)
                    .namespace
                    .key(
                        b"cluster",
                        SCOPE,
                        1,
                        super::super::transfer::SlotKind::Index,
                    )
                    .unwrap(),
                &page,
            );
            let actor = ArchiveAuthority {
                actor: super::super::transfer::ArchiveActor {
                    execution_id: "archive".into(),
                    owner_id: "owner".into(),
                    owner_incarnation: "inc".into(),
                    fencing_token: 1,
                },
                credential_sha256: [7; 32],
                scoped_role_sha256: [8; 32],
            };
            let backup = super::super::backup::proof::fixture_backup(
                b"cluster",
                b"group",
                8,
                time(100),
                time(200),
            );
            let commitment = root.commitment(limits).unwrap();
            let barrier = ArchiveSafetyBarrier {
                scope_id: SCOPE.to_vec(),
                epoch: 1,
                coverage: Default::default(),
                verified: Some(super::super::safety::VerifiedRetentionBarrier {
                    actor: actor.clone(),
                    issued_at: crate::storage::PersistedLogId {
                        term: 1,
                        node_id: 1,
                        index: 8,
                    },
                    route_sha256: [8; 32],
                    hot_roster_count: 1,
                    hot_roster_bytes: budget.used_bytes,
                    terminal_roster_count: 1,
                    terminal_roster_bytes: budget.used_bytes,
                    original_verified_root: commitment,
                    current_covered_root: commitment,
                    safe_through_revision: 8,
                    safe_before: time(101),
                    required_archive_through: time(200),
                    backup,
                    hold_epoch: 1,
                    hold_root_sha256: [1; 32],
                    drain_frontier_sha256: [2; 32],
                    unknown_frontier_sha256: [3; 32],
                    recovery: None,
                }),
            };
            Self {
                root,
                policy,
                budget,
                barrier,
                actor,
                leaf,
                raw,
                chunk,
                old_path,
                page,
                index,
            }
        }
        fn input(&self) -> RetirementInput<'_> {
            let mut coverage = fixture_coverage(
                &self.leaf.object,
                &self.index,
                self.policy.limits(&self.budget).unwrap(),
            );
            coverage.observed_clock = time(102);
            RetirementInput {
                root: &self.root,
                policy: &self.policy,
                budget: &self.budget,
                barrier: &self.barrier,
                actor: &self.actor,
                route_sha256: [8; 32],
                cluster: b"cluster",
                group: b"group",
                coverage,
                current_applied: crate::storage::PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 9,
                },
                committed_clock: time(102),
                old_path: &self.old_path,
                leaf: &self.leaf,
                exact_hot_receipt: &self.raw,
                verified_receipt_chunk: &self.chunk,
                new_index_object: self.index.clone(),
                verified_index_page: &self.page,
            }
        }
    }
    #[test]
    fn exact_terminal_retire_decrements_only_hot_counter_and_original_archived_replay() {
        let f = Fixture::new();
        let plan = plan_terminal_retirement(f.input(), 10).unwrap();
        assert_eq!(plan.root.next.count, 1);
        assert_eq!(plan.next_budget.used_count, 0);
        assert_eq!(plan.next_budget.used_bytes, 0);
        assert_eq!(plan.next_budget.max_count, f.budget.max_count);
        assert_eq!(plan.root.next.min_retained_through, Some(time(300)));
        let carried = f
            .barrier
            .carry_after_verified_insert(
                &f.root,
                &plan.root.next,
                f.policy.limits(&f.budget).unwrap(),
            )
            .unwrap();
        assert_eq!(
            carried.verified.unwrap().original_verified_root,
            f.root
                .commitment(f.policy.limits(&f.budget).unwrap())
                .unwrap()
        );
        let limits = f.policy.limits(&f.budget).unwrap();
        let mut reader = OnePage(f.index.clone(), f.page.clone());
        let path = read_path(
            &plan.root.next,
            &transfer(1),
            SCOPE,
            OP,
            &mut reader,
            limits,
            PathReadLimits {
                max_page_reads: 1,
                max_total_bytes: MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        let receipt = decode_operation_receipt(&f.raw, 32768, 16).unwrap();
        let mut proof = ArchiveAdmissionProof {
            membership: path.proof().unwrap(),
            archived_receipt_bytes: Some(f.raw.clone()),
        };
        let canonical = proof.encode(limits).unwrap();
        let decoded = ArchiveAdmissionProof::decode(&canonical, limits).unwrap();
        assert_eq!(decoded.encode(limits).unwrap(), canonical);
        let mut trailing = canonical.clone();
        trailing.push(0);
        assert!(ArchiveAdmissionProof::decode(&trailing, limits).is_err());
        let mut tampered = canonical.clone();
        *tampered.last_mut().unwrap() ^= 1;
        assert!(ArchiveAdmissionProof::decode(&tampered, limits).is_err());
        assert_eq!(
            resolve_admission(
                &plan.root.next,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [3; 32],
                None,
                Some(&proof),
                limits
            )
            .unwrap(),
            AdmissionDecision::ExactReplay(receipt.clone())
        );
        assert_eq!(
            resolve_admission(
                &plan.root.next,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [4; 32],
                None,
                Some(&proof),
                limits
            )
            .unwrap(),
            AdmissionDecision::Conflict
        );
        proof.archived_receipt_bytes = None;
        assert_eq!(
            resolve_admission(
                &plan.root.next,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [3; 32],
                None,
                Some(&proof),
                limits
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        assert_eq!(
            resolve_admission(
                &plan.root.next,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [3; 32],
                None,
                None,
                limits
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        assert_eq!(
            resolve_admission(
                &plan.root.next,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [3; 32],
                Some(&f.raw),
                None,
                limits
            )
            .unwrap(),
            AdmissionDecision::ExactReplay(receipt)
        );
        let stale = ArchiveAdmissionProof {
            membership: f.old_path.proof().unwrap(),
            archived_receipt_bytes: None,
        };
        assert_eq!(
            resolve_admission(
                &plan.root.next,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [3; 32],
                None,
                Some(&stale),
                limits
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        assert_eq!(
            resolve_admission(
                &f.root,
                SCOPE,
                OP,
                ReceiptKind::ExecutionOwner,
                [3; 32],
                None,
                Some(&stale),
                limits
            )
            .unwrap(),
            AdmissionDecision::ProvenNewOperation
        );
    }
    #[test]
    fn no_terminal_retire_before_exact_watermark_bytes_and_counter() {
        let f = Fixture::new();
        let absent = ArchiveSafetyBarrier {
            scope_id: SCOPE.to_vec(),
            epoch: 0,
            coverage: Default::default(),
            verified: None,
        };
        let mut denied = f.input();
        denied.barrier = &absent;
        assert!(plan_terminal_retirement(denied, 10).is_err());
        let mut input = f.input();
        input.committed_clock = time(101);
        assert!(plan_terminal_retirement(input, 10).is_err());
        let mut policy = f.policy.clone();
        policy.safe_before = time(100);
        let mut input = f.input();
        input.policy = &policy;
        assert!(plan_terminal_retirement(input, 10).is_err());
        let mut policy = f.policy.clone();
        policy.safe_through_revision = 7;
        let mut input = f.input();
        input.policy = &policy;
        assert!(plan_terminal_retirement(input, 10).is_err());
        let mut bad = f.chunk.clone();
        bad[0] ^= 1;
        let mut input = f.input();
        input.verified_receipt_chunk = &bad;
        assert!(plan_terminal_retirement(input, 10).is_err());
        let mut input = f.input();
        input.exact_hot_receipt = &[];
        assert!(plan_terminal_retirement(input, 10).is_err());
        let mut bad = f.page.clone();
        bad[0] ^= 1;
        let mut input = f.input();
        input.verified_index_page = &bad;
        assert!(plan_terminal_retirement(input, 10).is_err());
        let mut budget = f.budget;
        budget.used_bytes -= 1;
        let mut input = f.input();
        input.budget = &budget;
        assert!(plan_terminal_retirement(input, 10).is_err());
        assert!(plan_terminal_retirement(f.input(), 11).is_err());
        assert_eq!(
            ArchiveRetentionPolicy::decode(&f.policy.encode(9).unwrap()).unwrap(),
            (9, f.policy.clone())
        );
        assert!(f.policy.encode(7).is_err());
        assert!(advance_terminal_watermark(&f.policy, 9, time(101)).is_err());
        let next = advance_terminal_watermark(&f.policy, 9, time(103)).unwrap();
        assert_eq!(next.safe_through_revision, 9);
        assert_eq!(next.safe_before, time(102));
    }
}

#[test]
fn new_archive_deadline_strictly_precedes_immutable_retention() {
    let t = |epoch_second, nano| InstantValue { epoch_second, nano };
    assert_eq!(
        latest_archive_upload_deadline(t(0, 0)),
        Ok(t(-1, 999_999_000))
    );
    assert_eq!(latest_archive_upload_deadline(t(0, 1_000)), Ok(t(0, 0)));
    assert!(latest_archive_upload_deadline(t(0, 1)).is_err());
    assert!(latest_archive_upload_deadline(t(-31_557_014_167_219_200, 0)).is_err());
}
