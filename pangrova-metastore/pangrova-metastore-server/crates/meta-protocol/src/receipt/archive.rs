//! S19 narrow canonical receipt archive model. One immutable external index
//! and one small current Meta root. No storage/network I/O, authority mint,
//! receipt deletion, or provider verification implemented in this model.
use crate::{
    command::{framed, opaque, read_frame, InstantValue},
    index::{Hash, IndexDomain, Proof},
    object::{
        ImmutableObjectRef, ImmutableRootRef, RootLimits, RootOwner, RootType, MAX_ROOT_REF_BYTES,
    },
    state::{decode_operation_receipt, operation_receipt_storage_bytes, OperationReceipt},
    storage::{self, CodecError, Cursor, Kind},
};
use meta_common::digest::sha256 as sha;
use sha2::{Digest, Sha256};

const DOMAIN: IndexDomain = IndexDomain::ReceiptArchive;
const ROOT_COMMITMENT: &[u8] = b"PANGROVA-META-RECEIPT-ARCHIVE-ROOT-V1\0";
const ROOT_MAX_PAYLOAD: usize = MAX_ROOT_REF_BYTES + 256;
const ARCHIVE_SOURCE_DOMAIN: &[u8] = b"PANGROVA-META-ARCHIVED-RECEIPT-SOURCE-V1\0";
fn root_limits(limits: ArchiveLimits) -> RootLimits {
    RootLimits {
        max_object_bytes: limits.max_object_bytes,
        max_member_count: i64::MAX as u64,
        activated_features: retention::FEATURE_ARCHIVE,
    }
}
const MAX_OP_ID: usize = 128;
fn hash(r: &mut Cursor<'_>) -> Result<Hash, CodecError> {
    r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}

#[cfg(test)]
use crate::object::ObjectProvider;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveLimits {
    pub max_object_bytes: u64,
    pub max_receipt_payload: usize,
    pub max_roster_anchors: usize,
    pub max_leaf_bytes: usize,
}

fn valid_limits(limits: ArchiveLimits) -> Result<(), CodecError> {
    if limits.max_object_bytes == 0
        || limits.max_receipt_payload == 0
        || limits.max_roster_anchors == 0
        || limits.max_leaf_bytes == 0
        || limits.max_leaf_bytes > crate::index::MAX_LEAF_BYTES
    {
        return Err(CodecError::Bounds);
    }
    storage::max_encoded_envelope_bytes(limits.max_receipt_payload)?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ReceiptKind {
    QueryJournal = 13,
    SourceAuthority = 4,
    RootEmergency = 9,
    RootGroup = 11,
    Worker = 2,
    RootActor = 3,
    RootScope = 6,
    CoordinatorMembership = 7,
    RootRecoveryAnchor = 8,
    ExecutionOwner = 10,
    TaskWindow = 14,
}
impl ReceiptKind {
    pub(crate) fn of(receipt: &OperationReceipt) -> Self {
        match receipt {
            OperationReceipt::QueryJournal(_) => Self::QueryJournal,
            OperationReceipt::SourceAuthority(_) => Self::SourceAuthority,
            OperationReceipt::RootEmergency(_) => Self::RootEmergency,
            OperationReceipt::RootGroup(_) => Self::RootGroup,
            OperationReceipt::Worker(_) => Self::Worker,
            OperationReceipt::RootActor(_) => Self::RootActor,
            OperationReceipt::RootScope(_) => Self::RootScope,
            OperationReceipt::CoordinatorMembership(_) => Self::CoordinatorMembership,
            OperationReceipt::RootRecoveryAnchor(_) => Self::RootRecoveryAnchor,
            OperationReceipt::ExecutionOwner(_) => Self::ExecutionOwner,
            OperationReceipt::TaskWindow(_) => Self::TaskWindow,
        }
    }
    pub(crate) fn require_scope(self, scope: &[u8]) -> Result<(), CodecError> {
        match self {
            Self::QueryJournal => crate::execution::owner::require_scope(scope),
            Self::SourceAuthority => {
                if scope == crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE {
                    Ok(())
                } else {
                    Err(CodecError::Inconsistent)
                }
            }
            Self::RootEmergency | Self::RootGroup => {
                if scope == crate::root::directory::ROOT_DIRECTORY_SCOPE {
                    Ok(())
                } else {
                    Err(CodecError::Inconsistent)
                }
            }
            Self::Worker => crate::worker::require_worker_registry_scope(scope),
            Self::ExecutionOwner => crate::execution::owner::require_scope(scope),
            Self::CoordinatorMembership
                if scope == crate::coordinator::COORDINATOR_REGISTRY_SCOPE =>
            {
                Ok(())
            }
            Self::RootActor | Self::RootScope | Self::RootRecoveryAnchor
                if scope == crate::root::directory::ROOT_DIRECTORY_SCOPE =>
            {
                Ok(())
            }
            Self::TaskWindow => crate::execution::owner::require_scope(scope),
            _ => Err(CodecError::Inconsistent),
        }
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            13 => Ok(Self::QueryJournal),
            4 => Ok(Self::SourceAuthority),
            9 => Ok(Self::RootEmergency),
            11 => Ok(Self::RootGroup),
            2 => Ok(Self::Worker),
            3 => Ok(Self::RootActor),
            6 => Ok(Self::RootScope),
            7 => Ok(Self::CoordinatorMembership),
            8 => Ok(Self::RootRecoveryAnchor),
            10 => Ok(Self::ExecutionOwner),
            14 => Ok(Self::TaskWindow),
            _ => Err(CodecError::Kind),
        }
    }
}

/// Exact immutable archive receipt leaf. Range digest is SHA of the entire
/// original canonical receipt bytes; full object digest comes from its own
/// original owner verification. Both are distinct required evidence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveLeaf {
    pub scope_id: Vec<u8>,
    pub operation_id: Vec<u8>,
    pub kind: ReceiptKind,
    pub intent_sha256: Hash,
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub object: ImmutableObjectRef,
    pub offset: u64,
    pub length: u64,
    pub receipt_sha256: Hash,
}
impl ArchiveLeaf {
    /// Construct a whole-object leaf only after the transfer has verified
    /// the original immutable receipt. The exact selected hot body and the
    /// acknowledged object must have the same digest and length.
    pub fn from_terminal_object(
        scope: &[u8],
        receipt: &OperationReceipt,
        bytes: &[u8],
        original: &ImmutableObjectRef,
        limits: ArchiveLimits,
    ) -> Result<Self, CodecError> {
        let length = u64::try_from(bytes.len()).map_err(|_| CodecError::Bounds)?;
        if u64::try_from(original.size_bytes).ok() != Some(length)
            || sha(bytes) != original.content_sha256
        {
            return Err(CodecError::Checksum);
        }
        let leaf = Self {
            scope_id: scope.to_vec(),
            operation_id: receipt.operation_id()?.to_vec(),
            kind: ReceiptKind::of(receipt),
            intent_sha256: receipt.intent_sha256()?,
            absolute_deadline: receipt.absolute_deadline()?,
            applied_revision: receipt.applied_revision()?,
            object: original.clone(),
            offset: 0,
            length,
            receipt_sha256: original.content_sha256,
        };
        leaf.verify_receipt_bytes(bytes, limits)?;
        Ok(leaf)
    }

    pub fn encode(&self, limits: ArchiveLimits) -> Result<Vec<u8>, CodecError> {
        valid_limits(limits)?;
        opaque(&self.scope_id)?;
        opaque(&self.operation_id)?;
        self.kind.require_scope(&self.scope_id)?;
        if !matches!(
            self.kind,
            ReceiptKind::Worker | ReceiptKind::ExecutionOwner | ReceiptKind::SourceAuthority
        ) || !safety::terminal_archive_scope(&self.scope_id)
        {
            return Err(CodecError::Inconsistent);
        }
        self.absolute_deadline.validate()?;
        self.object.validate(limits.max_object_bytes)?;
        if self.applied_revision == 0
            || self.length == 0
            || self.length
                > u64::try_from(storage::max_encoded_envelope_bytes(
                    limits.max_receipt_payload,
                )?)
                .map_err(|_| CodecError::Bounds)?
            || self
                .offset
                .checked_add(self.length)
                .is_none_or(|end| end > self.object.size_bytes as u64)
        {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.scope_id)?;
        framed(&mut p, &self.operation_id)?;
        p.push(self.kind as u8);
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        p.extend(self.applied_revision.to_be_bytes());
        self.object.append(&mut p, limits.max_object_bytes)?;
        p.extend(self.offset.to_be_bytes());
        p.extend(self.length.to_be_bytes());
        p.extend(self.receipt_sha256);
        if p.len() > limits.max_leaf_bytes {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(bytes: &[u8], limits: ArchiveLimits) -> Result<Self, CodecError> {
        valid_limits(limits)?;
        if bytes.len() > limits.max_leaf_bytes {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(bytes);
        let leaf = Self {
            scope_id: read_frame(&mut r, MAX_OP_ID)?,
            operation_id: read_frame(&mut r, MAX_OP_ID)?,
            kind: ReceiptKind::read(&mut r)?,
            intent_sha256: hash(&mut r)?,
            absolute_deadline: InstantValue::read(&mut r)?,
            applied_revision: r.u64()?,
            object: ImmutableObjectRef::read(&mut r, limits.max_object_bytes)?,
            offset: r.u64()?,
            length: r.u64()?,
            receipt_sha256: hash(&mut r)?,
        };
        r.finish()?;
        if leaf.encode(limits)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(leaf)
    }

    /// Checks actual complete canonical receipt bytes against exact leaf
    /// identity/body. Caller must obtain these bytes from the original
    /// immutable provider range, not a cache/attested digest alone. No grant.
    pub fn verify_receipt_bytes(
        &self,
        bytes: &[u8],
        limits: ArchiveLimits,
    ) -> Result<OperationReceipt, CodecError> {
        self.encode(limits)?;
        if u64::try_from(bytes.len()).map_err(|_| CodecError::Bounds)? != self.length
            || sha(bytes) != self.receipt_sha256
        {
            return Err(CodecError::Checksum);
        }
        let actual =
            decode_operation_receipt(bytes, limits.max_receipt_payload, limits.max_roster_anchors)?;
        if safety::classify_terminal_receipt(&self.scope_id, &actual)?
            != safety::TerminalReceiptClass::EligibleTerminal
        {
            return Err(CodecError::Inconsistent);
        }
        if actual.operation_id()? != self.operation_id
            || ReceiptKind::of(&actual) != self.kind
            || actual.intent_sha256()? != self.intent_sha256
            || actual.absolute_deadline()? != self.absolute_deadline
            || actual.applied_revision()? != self.applied_revision
            || actual.encode(limits.max_receipt_payload)? != bytes
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(actual)
    }
    fn index_leaf(&self, limits: ArchiveLimits) -> Result<crate::index::LeafHash, CodecError> {
        let key = operation_key(&self.scope_id, &self.operation_id)?;
        crate::index::leaf(key, &self.encode(limits)?).map_err(|_| CodecError::Bounds)
    }
}

fn operation_key(scope: &[u8], operation: &[u8]) -> Result<crate::index::IndexKey, CodecError> {
    opaque(scope)?;
    opaque(operation)?;
    let mut p = Vec::new();
    framed(&mut p, scope)?;
    framed(&mut p, operation)?;
    crate::index::key(DOMAIN, &p).map_err(|_| CodecError::Bounds)
}

/// Root belongs to the single current scope state. Archive version increments
/// for every newly inserted immutable op ID, even for a future bounded batch.
/// Local storage/replica generation and Raft leader term are NOT identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveRoot {
    pub scope_id: Vec<u8>,
    pub version: u64,
    pub count: u64,
    pub tree_sha256: Hash,
    pub index: Option<ImmutableRootRef>,
    pub min_retained_through: Option<InstantValue>,
}
impl ArchiveRoot {
    pub fn empty(scope_id: Vec<u8>) -> Result<Self, CodecError> {
        opaque(&scope_id)?;
        Ok(Self {
            scope_id,
            version: 0,
            count: 0,
            tree_sha256: crate::index::empty_root(DOMAIN),
            index: None,
            min_retained_through: None,
        })
    }
    fn payload(&self, limits: ArchiveLimits) -> Result<Vec<u8>, CodecError> {
        valid_limits(limits)?;
        opaque(&self.scope_id)?;
        if self.version != self.count {
            return Err(CodecError::Inconsistent);
        }
        let empty = crate::index::empty_root(DOMAIN);
        if (self.count == 0) != (self.tree_sha256 == empty)
            || (self.count == 0) != self.index.is_none()
            || (self.count == 0) != self.min_retained_through.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.scope_id)?;
        p.extend(self.version.to_be_bytes());
        p.extend(self.count.to_be_bytes());
        p.extend(self.tree_sha256);
        match &self.index {
            None => p.push(0),
            Some(index) => {
                if index.root_type != RootType::ReceiptArchiveIndex
                    || index.owner
                        != (RootOwner::ReceiptArchive {
                            scope_id: self.scope_id.clone(),
                        })
                    || index.semantic_root_sha256 != self.tree_sha256
                    || index.member_count != self.count
                    || index.required_features != retention::FEATURE_ARCHIVE
                    || index.ancestor_sha256.is_none()
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                let bytes = index.encode(root_limits(limits))?;
                framed(&mut p, &bytes)?;
            }
        }
        match self.min_retained_through {
            None => p.push(0),
            Some(t) => {
                t.validate()?;
                p.push(1);
                t.append(&mut p);
            }
        }
        Ok(p)
    }
    pub fn encode(
        &self,
        applied_revision: u64,
        limits: ArchiveLimits,
    ) -> Result<Vec<u8>, CodecError> {
        storage::encode(
            Kind::ArchiveRoot,
            applied_revision,
            retention::FEATURE_ARCHIVE,
            &self.payload(limits)?,
            ROOT_MAX_PAYLOAD,
        )
    }
    pub fn decode(bytes: &[u8], limits: ArchiveLimits) -> Result<(u64, Self), CodecError> {
        let (revision, features, payload) = storage::decode(
            Kind::ArchiveRoot,
            bytes,
            retention::FEATURE_ARCHIVE,
            ROOT_MAX_PAYLOAD,
        )?;
        if features != retention::FEATURE_ARCHIVE {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(payload);
        let value = Self {
            scope_id: read_frame(&mut r, MAX_OP_ID)?,
            version: r.u64()?,
            count: r.u64()?,
            tree_sha256: hash(&mut r)?,
            index: match r.u8()? {
                0 => None,
                1 => Some(ImmutableRootRef::decode(
                    read_frame(&mut r, MAX_ROOT_REF_BYTES)?.as_slice(),
                    root_limits(limits),
                )?),
                _ => return Err(CodecError::NonCanonical),
            },
            min_retained_through: match r.u8()? {
                0 => None,
                1 => Some(InstantValue::read(&mut r)?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        r.finish()?;
        if value.payload(limits)? != payload {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, value))
    }
    /// Binds exact scope/version/count/tree root AND original immutable index
    /// object representation; no proof can silently change artifact pointer.
    pub fn commitment(&self, limits: ArchiveLimits) -> Result<Hash, CodecError> {
        let mut h = Sha256::new();
        h.update(ROOT_COMMITMENT);
        h.update(self.payload(limits)?);
        Ok(h.finalize().into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveLookupProof {
    pub expected_root: Hash,
    pub path: Proof,
    pub leaf: Option<ArchiveLeaf>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LookupDecision {
    Unavailable,
    ProvenNonmembership,
    Historical(ArchiveLeaf),
    Conflict,
}

/// Pure exact archive lookup decision. This does not authenticate a caller,
/// grant authorization, retrieve a provider object, or permit a mutation.
/// No proof means unavailable, not absent. Changed root never reuses evidence.
fn lookup_bound(
    root: &ArchiveRoot,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    intent_sha256: Option<Hash>,
    proof: Option<&ArchiveLookupProof>,
    limits: ArchiveLimits,
) -> Result<LookupDecision, CodecError> {
    kind.require_scope(scope)?;
    let expected = root.commitment(limits)?;
    if root.scope_id != scope {
        return Err(CodecError::Inconsistent);
    }
    let key = operation_key(scope, operation)?;
    let Some(proof) = proof else {
        return Ok(LookupDecision::Unavailable);
    };
    if proof.expected_root != expected {
        return Ok(LookupDecision::Unavailable);
    }
    let leaf_hash = if let Some(leaf) = &proof.leaf {
        if leaf.scope_id != scope || leaf.operation_id != operation {
            return Err(CodecError::Inconsistent);
        }
        Some(leaf.index_leaf(limits)?)
    } else {
        None
    };
    proof
        .path
        .verify(key, leaf_hash, &root.tree_sha256)
        .map_err(|_| CodecError::Checksum)?;
    match &proof.leaf {
        None => Ok(LookupDecision::ProvenNonmembership),
        Some(leaf) if intent_sha256.is_some_and(|digest| leaf.intent_sha256 != digest) => {
            Ok(LookupDecision::Conflict)
        }
        Some(leaf) if leaf.kind != kind => Err(CodecError::Inconsistent),
        Some(leaf) => Ok(LookupDecision::Historical(leaf.clone())),
    }
}
/// Exact archive lookup for an admitted original operation intent. The
/// supplied intent digest is part of the leaf binding.
pub fn lookup(
    root: &ArchiveRoot,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    intent_sha256: Hash,
    proof: Option<&ArchiveLookupProof>,
    limits: ArchiveLimits,
) -> Result<LookupDecision, CodecError> {
    lookup_bound(
        root,
        scope,
        operation,
        kind,
        Some(intent_sha256),
        proof,
        limits,
    )
}
/// Exact operation-bound archive lookup for a historical read whose original
/// mutation intent digest is not available. Scope, operation, kind, root
/// commitment, Merkle path and exact leaf bytes remain mandatory.
pub fn lookup_historical(
    root: &ArchiveRoot,
    scope: &[u8],
    operation: &[u8],
    kind: ReceiptKind,
    proof: Option<&ArchiveLookupProof>,
    limits: ArchiveLimits,
) -> Result<LookupDecision, CodecError> {
    lookup_bound(root, scope, operation, kind, None, proof, limits)
}

/// Pure proof of a proposed insertion and the exact hot occupancy it references.
/// It is NOT an accepted archive transfer, provider receipt, authorization or
/// deletion plan. The original owner must separately verify immutable index
/// and receipt artifacts, retention/UNKNOWN/drain/holds, and commit the actual
/// old root + exact live receipt CAS + budget decrement in the same state batch.
#[derive(Clone, Debug)]
pub struct ArchiveRootCandidate {
    pub expected_old_root: Hash,
    pub next: ArchiveRoot,
    pub exact_hot_receipt_sha256: Hash,
    pub exact_hot_bytes: u64,
}
/// Evidence from the already verified original provider slots, plus current
/// authoritative required archive horizon. Aggregate min covers all old
/// reachable immutable objects inductively, never deletes by age.
pub struct ArchiveInsertCoverage {
    pub chunk: safety::FixedRetentionEvidence,
    pub index: safety::FixedRetentionEvidence,
    pub required: InstantValue,
    pub observed_clock: InstantValue,
}
impl ArchiveInsertCoverage {
    fn minimum(
        &self,
        root: &ArchiveRoot,
        chunk: &ImmutableObjectRef,
        index: &ImmutableObjectRef,
        limits: ArchiveLimits,
    ) -> Result<InstantValue, CodecError> {
        self.chunk.require(
            chunk,
            self.required,
            self.observed_clock,
            limits.max_object_bytes,
        )?;
        self.index.require(
            index,
            self.required,
            self.observed_clock,
            limits.max_object_bytes,
        )?;
        let mut min = self.chunk.retained_through.min(self.index.retained_through);
        if let Some(old) = root.min_retained_through {
            if old < self.required {
                return Err(CodecError::Inconsistent);
            }
            min = min.min(old);
        }
        if min < self.required {
            return Err(CodecError::Inconsistent);
        }
        Ok(min)
    }
}
pub fn candidate_insert(
    root: &ArchiveRoot,
    proof: &ArchiveLookupProof,
    leaf: &ArchiveLeaf,
    live_receipt_bytes: &[u8],
    new_index_object: ImmutableObjectRef,
    coverage: ArchiveInsertCoverage,
    limits: ArchiveLimits,
) -> Result<ArchiveRootCandidate, CodecError> {
    if root.scope_id != leaf.scope_id
        || proof.leaf.is_some()
        || proof.expected_root != root.commitment(limits)?
    {
        return Err(CodecError::Inconsistent);
    }
    let receipt = leaf.verify_receipt_bytes(live_receipt_bytes, limits)?;
    let key = operation_key(&leaf.scope_id, &leaf.operation_id)?;
    let tree_sha256 = proof
        .path
        .replace(key, None, Some(leaf.index_leaf(limits)?), &root.tree_sha256)
        .map_err(|_| CodecError::Checksum)?;
    if tree_sha256 == root.tree_sha256 {
        return Err(CodecError::Inconsistent);
    }
    let version = root.version.checked_add(1).ok_or(CodecError::Bounds)?;
    let count = root.count.checked_add(1).ok_or(CodecError::Bounds)?;
    if root
        .index
        .as_ref()
        .is_some_and(|old| old.object == new_index_object)
    {
        return Err(CodecError::Inconsistent);
    }
    let mut accepted = Sha256::new();
    accepted.update(ARCHIVE_SOURCE_DOMAIN);
    accepted.update(leaf.encode(limits)?);
    let index = ImmutableRootRef {
        root_type: RootType::ReceiptArchiveIndex,
        owner: RootOwner::ReceiptArchive {
            scope_id: root.scope_id.clone(),
        },
        writer_schema_version: 1,
        format_version: 1,
        semantic_root_sha256: tree_sha256,
        object: new_index_object,
        member_count: count,
        required_features: retention::FEATURE_ARCHIVE,
        accepted_source_sha256: accepted.finalize().into(),
        ancestor_sha256: Some(root.commitment(limits)?),
    };
    let minimum = coverage.minimum(root, &leaf.object, &index.object, limits)?;
    let next = ArchiveRoot {
        scope_id: root.scope_id.clone(),
        version,
        count,
        tree_sha256,
        index: Some(index),
        min_retained_through: Some(minimum),
    };
    next.payload(limits)?;
    Ok(ArchiveRootCandidate {
        expected_old_root: proof.expected_root,
        next,
        exact_hot_receipt_sha256: sha(live_receipt_bytes),
        exact_hot_bytes: operation_receipt_storage_bytes(
            &leaf.scope_id,
            &receipt,
            limits.max_receipt_payload,
        )?,
    })
}

#[cfg(test)]
pub(crate) fn fixture_coverage(
    chunk: &ImmutableObjectRef,
    index: &ImmutableObjectRef,
    limits: ArchiveLimits,
) -> ArchiveInsertCoverage {
    // Synthetic typed evidence only; actual provider qualification is separate.
    let observed = InstantValue {
        epoch_second: 100,
        nano: 0,
    };
    let required = InstantValue {
        epoch_second: 200,
        nano: 0,
    };
    let retained = InstantValue {
        epoch_second: 300,
        nano: 0,
    };
    ArchiveInsertCoverage {
        chunk: safety::FixedRetentionEvidence::from_provider_observation(
            chunk,
            observed,
            required,
            retained,
            limits.max_object_bytes,
        )
        .unwrap(),
        index: safety::FixedRetentionEvidence::from_provider_observation(
            index,
            observed,
            required,
            retained,
            limits.max_object_bytes,
        )
        .unwrap(),
        required,
        observed_clock: observed,
    }
}
#[cfg(test)]
mod tests;

pub mod index;

pub mod retention;

pub mod transfer;

pub mod control;

pub mod safety;

pub mod snapshot;

pub mod backup;

pub mod roster;
