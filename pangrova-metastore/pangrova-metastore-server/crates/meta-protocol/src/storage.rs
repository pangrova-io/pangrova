//! Isolated V17 S09 persisted model candidate. No network or OpenRaft dependency.
//! The physical storage still has four CFs; this is a typed codec, not a new authority.
pub mod entry;

use sha2::{Digest, Sha256};
use std::ops::{Bound, RangeBounds};

pub const STORAGE_FORMAT: &[u8] = b"pangrova-meta-storage-v1-advanced-leader";
pub const VOTE_KEY: &[u8] = b"\x01raft-vote";
pub const COMMITTED_KEY: &[u8] = b"\x01raft-committed";
pub const PURGED_KEY: &[u8] = b"\x01raft-last-purged";
pub const FIRST_KEY: &[u8] = b"\x01raft-first-present";
pub const LAST_KEY: &[u8] = b"\x01raft-last-present";
const CHECKSUM_DOMAIN: &[u8] = b"PANGROVA-META-STORAGE-V1\0";
const HEADER_LEN: usize = 2 + 2 + 8 + 8 + 4;
const CHECKSUM_LEN: usize = 32;
/// Maximum serialized envelope size including the typed header and checksum.
pub fn max_encoded_envelope_bytes(max_payload: usize) -> Result<usize, CodecError> {
    if max_payload > u32::MAX as usize {
        return Err(CodecError::Bounds);
    }
    HEADER_LEN
        .checked_add(max_payload)
        .and_then(|n| n.checked_add(CHECKSUM_LEN))
        .ok_or(CodecError::Bounds)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum Kind {
    ScopeRecoveryQualified = 64,
    GroupProvisionWitness = 66,
    RootGroupReceipt = 67,
    GroupBootstrapMarker = 68,
    RootEmergencyReceipt = 57,
    ExecutionExpiryIndex = 69,
    ExecutionQuerySlot = 79,
    ExecutionQualityChild = 83,
    LeadershipTerm = 81,
    QueryJournalAcceptance = 75,
    QueryJournalIdempotency = 76,
    QueryJournalReceipt = 77,
    QueryJournalProviderPolicy = 78,
    SourceScopePolicy = 65,
    SourceDomainBudget = 52,
    SourceCatalogDescriptor = 50,
    SourceSemantic = 80,
    SourceQuality = 82,
    SourceMaterialization = 84,
    SourceLineage = 86,
    SourceSqlQueryAdmission = 47,
    SourceSqlSession = 46,
    SourceSubjectAttestation = 45,
    SourceAuthorityReceipt = 41,
    SourcePublicationState = 40,
    SourceAcl = 39,
    LogId = 1,
    Vote = 2,
    StoredMembership = 3,
    Entry = 4,
    ActiveGeneration = 5,
    RouteState = 6,
    AnchorState = 7,
    OwnerIndex = 8,
    #[cfg(test)]
    RenewalReceipt = 9,
    ClockFloor = 10,
    SnapshotManifest = 11,
    GroupPlacementIdentity = 12,
    WorkerRegistration = 13,
    WorkerLease = 14,
    WorkerReceipt = 15,
    WorkerRetiredIdentity = 16,
    ReceiptBudget = 17,
    WorkerRegistryBudget = 18,
    ArchiveRoot = 19,
    ArchiveRetentionPolicy = 20,
    ArchiveTransferState = 21,
    ArchiveSafetyBarrier = 24,
    WatchEvent = 29,
    WatchWatermark = 30,
    CoordinatorMember = 25,
    CoordinatorReceipt = 26,
    CoordinatorRetiredIdentity = 27,
    CoordinatorRegistryBudget = 28,
    DirectoryGroup = 31,
    DirectoryScope = 32,
    DirectoryTransfer = 33,
    CoordinatorCredentialIndex = 34,
    DirectoryBudget = 35,
    SnapshotInstallGrant = 36,
    RootActorEnrollment = 37,
    SnapshotArchiveAdminRole = 38,
    RootActorReceipt = 42,
    RootActorProcess = 43,
    RootGenesisCommitment = 44,
    RootGenesisHistory = 51,
    RootScopeReceipt = 48,
    GroupScopeCapacity = 49,
    ScopeRecoveryPending = 53,
    RootRecoveryAnchorReceipt = 55,
    RootBackupTransfer = 54,
    GroupRecoveryFloor = 56,
    ExecutionTokenHighwater = 58,
    ExecutionOwnerBudget = 59,
    ExecutionOwnerReceipt = 60,
    ExecutionProtection = 61,
    ExecutionReadWindow = 62,
    ExecutionReadWindowIndex = 63,
    TaskWindowRoot = 70,
    TaskWindowSlot = 71,
    TaskWindowReceipt = 72,
    ShuffleCustody = 73,
}
pub use crate::codec::CodecError;
pub(crate) use crate::codec::Cursor;

/// Envelopes have one stable versioned type header and a domain-separated
/// checksum. They are not arbitrary Protobuf/serde encodings or intent hashes.
pub(crate) fn encode(
    kind: Kind,
    revision: u64,
    required_features: u64,
    payload: &[u8],
    max_payload: usize,
) -> Result<Vec<u8>, CodecError> {
    if payload.len() > max_payload {
        return Err(CodecError::Bounds);
    }
    let len = u32::try_from(payload.len()).map_err(|_| CodecError::Bounds)?;
    let size = HEADER_LEN
        .checked_add(payload.len())
        .and_then(|n| n.checked_add(CHECKSUM_LEN))
        .ok_or(CodecError::Bounds)?;
    let mut bytes = Vec::with_capacity(size);
    bytes.extend((kind as u16).to_be_bytes());
    bytes.extend(0u16.to_be_bytes()); // schema minor; major belongs to the exact storage identity.
    bytes.extend(required_features.to_be_bytes());
    bytes.extend(revision.to_be_bytes());
    bytes.extend(len.to_be_bytes());
    bytes.extend(payload);
    let mut digest = Sha256::new();
    digest.update(CHECKSUM_DOMAIN);
    digest.update(&bytes);
    bytes.extend(digest.finalize());
    Ok(bytes)
}

pub(crate) fn decode(
    kind: Kind,
    encoded: &[u8],
    supported_features: u64,
    max_payload: usize,
) -> Result<(u64, u64, &[u8]), CodecError> {
    if encoded.len() < HEADER_LEN + CHECKSUM_LEN {
        return Err(CodecError::Truncated);
    }
    let mut r = Cursor::new(encoded);
    if r.u16()? != kind as u16 {
        return Err(CodecError::Kind);
    }
    if r.u16()? != 0 {
        return Err(CodecError::Schema);
    }
    let required = r.u64()?;
    if required & !supported_features != 0 {
        return Err(CodecError::Feature);
    }
    let revision = r.u64()?;
    let len = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
    if len > max_payload {
        return Err(CodecError::Bounds);
    }
    let payload = r.take(len)?;
    let checksum = r.take(CHECKSUM_LEN)?;
    r.finish()?;
    let mut digest = Sha256::new();
    digest.update(CHECKSUM_DOMAIN);
    digest.update(&encoded[..encoded.len() - CHECKSUM_LEN]);
    if digest.finalize().as_slice() != checksum {
        return Err(CodecError::Checksum);
    }
    Ok((revision, required, payload))
}

/// The exact unsigned index is the only normal raft_log CF key.
pub fn log_key(index: u64) -> [u8; 8] {
    index.to_be_bytes()
}
pub fn decode_log_key(key: &[u8]) -> Result<u64, CodecError> {
    Ok(u64::from_be_bytes(
        key.try_into().map_err(|_| CodecError::NonCanonical)?,
    ))
}
/// Exclusive sentinel is lexicographically greater than the last valid 8-byte key.
/// It is a range boundary only, never a stored key.
pub fn log_end() -> Vec<u8> {
    let mut end = vec![u8::MAX; 8];
    end.push(0);
    end
}
/// Normalize real Rust RangeBounds without wrapping on inclusive MAX.
pub fn log_range<R: RangeBounds<u64>>(range: R) -> Option<(Vec<u8>, Vec<u8>)> {
    let low = match range.start_bound() {
        Bound::Unbounded => 0,
        Bound::Included(i) => *i,
        Bound::Excluded(i) => i.checked_add(1)?,
    };
    let hi = match range.end_bound() {
        Bound::Unbounded => None,
        Bound::Included(i) => i.checked_add(1),
        Bound::Excluded(i) => Some(*i),
    };
    if hi.is_some_and(|h| h <= low) {
        return None;
    }
    Some((
        log_key(low).to_vec(),
        hi.map_or_else(log_end, |h| log_key(h).to_vec()),
    ))
}

/// Actual advanced committed leader identity retains both term and node.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PersistedLogId {
    pub term: u64,
    pub node_id: u64,
    pub index: u64,
}
impl PersistedLogId {
    /// Exact advanced leader/node/index order with no same-index alias.
    /// An earlier durable boundary cannot belong to a future leadership ID.
    pub fn at_or_before(self, current: Self) -> bool {
        self.index <= current.index
            && (self.term, self.node_id, self.index)
                <= (current.term, current.node_id, current.index)
            && (self.index != current.index || self == current)
    }
    pub(crate) fn append_payload(self, bytes: &mut Vec<u8>) {
        bytes.extend(self.term.to_be_bytes());
        bytes.extend(self.node_id.to_be_bytes());
        bytes.extend(self.index.to_be_bytes());
    }
    pub(crate) fn read_payload(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            term: r.u64()?,
            node_id: r.u64()?,
            index: r.u64()?,
        })
    }
    pub fn encode(self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = Vec::with_capacity(24);
        self.append_payload(&mut bytes);
        encode(Kind::LogId, self.index, 0, &bytes, 24)
    }
    pub fn decode(value: &[u8]) -> Result<Self, CodecError> {
        let (revision, _, payload) = decode(Kind::LogId, value, 0, 24)?;
        let mut r = Cursor::new(payload);
        let id = Self::read_payload(&mut r)?;
        r.finish()?;
        if id.index != revision {
            return Err(CodecError::Inconsistent);
        }
        Ok(id)
    }
}

/// Vote is not an alias for a committed log pointer. Preserve the actual
/// proposed node and committed flag including legitimate initial zero values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PersistedVote {
    pub term: u64,
    pub node_id: u64,
    pub committed: bool,
}
impl PersistedVote {
    pub fn encode(self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = Vec::with_capacity(17);
        bytes.extend(self.term.to_be_bytes());
        bytes.extend(self.node_id.to_be_bytes());
        bytes.push(u8::from(self.committed));
        encode(Kind::Vote, self.term, 0, &bytes, 17)
    }
    pub fn decode(value: &[u8]) -> Result<Self, CodecError> {
        let (revision, _, payload) = decode(Kind::Vote, value, 0, 17)?;
        let mut r = Cursor::new(payload);
        let term = r.u64()?;
        let node_id = r.u64()?;
        let committed = match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(CodecError::NonCanonical),
        };
        r.finish()?;
        if revision != term {
            return Err(CodecError::Inconsistent);
        }
        Ok(Self {
            term,
            node_id,
            committed,
        })
    }
}

/// Candidate bounded physical membership payload. Joint set ordering is
/// retained; each set and node map has exact strictly increasing IDs. Empty
/// library initial membership is representable; activation legality belongs
/// to OpenRaft and the authenticated placement supervisor, not this codec.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistedMembership {
    pub configs: Vec<Vec<u64>>,
    pub nodes: Vec<(u64, String)>,
}
#[derive(Clone, Copy, Debug)]
pub struct MembershipLimits {
    pub max_configs: usize,
    pub max_voters_per_config: usize,
    pub max_nodes: usize,
    pub max_endpoint_bytes: usize,
    pub max_payload_bytes: usize,
}
impl PersistedMembership {
    fn validate(&self, limits: MembershipLimits) -> Result<(), CodecError> {
        if self.configs.len() > limits.max_configs || self.nodes.len() > limits.max_nodes {
            return Err(CodecError::Bounds);
        }
        if self.nodes.windows(2).any(|w| w[0].0 >= w[1].0) {
            return Err(CodecError::NonCanonical);
        }
        if self
            .nodes
            .iter()
            .any(|(_, endpoint)| endpoint.len() > limits.max_endpoint_bytes)
        {
            return Err(CodecError::Bounds);
        }
        for voters in &self.configs {
            if voters.len() > limits.max_voters_per_config {
                return Err(CodecError::Bounds);
            }
            if voters.windows(2).any(|w| w[0] >= w[1]) {
                return Err(CodecError::NonCanonical);
            }
            if voters
                .iter()
                .any(|id| self.nodes.binary_search_by_key(id, |n| n.0).is_err())
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    pub fn encode_payload(&self, limits: MembershipLimits) -> Result<Vec<u8>, CodecError> {
        self.validate(limits)?;
        // Checked size before allocation; no unbounded intermediate payload.
        let mut size = 4usize;
        for c in &self.configs {
            size = size
                .checked_add(4)
                .and_then(|x| x.checked_add(c.len().checked_mul(8)?))
                .ok_or(CodecError::Bounds)?;
        }
        size = size.checked_add(4).ok_or(CodecError::Bounds)?;
        for (_, endpoint) in &self.nodes {
            size = size
                .checked_add(12)
                .and_then(|x| x.checked_add(endpoint.len()))
                .ok_or(CodecError::Bounds)?;
        }
        if size > limits.max_payload_bytes {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::with_capacity(size);
        p.extend(
            u32::try_from(self.configs.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        for c in &self.configs {
            p.extend(
                u32::try_from(c.len())
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
            for id in c {
                p.extend(id.to_be_bytes());
            }
        }
        p.extend(
            u32::try_from(self.nodes.len())
                .map_err(|_| CodecError::Bounds)?
                .to_be_bytes(),
        );
        for (id, endpoint) in &self.nodes {
            p.extend(id.to_be_bytes());
            p.extend(
                u32::try_from(endpoint.len())
                    .map_err(|_| CodecError::Bounds)?
                    .to_be_bytes(),
            );
            p.extend(endpoint.as_bytes());
        }
        Ok(p)
    }
    pub fn decode_payload(payload: &[u8], limits: MembershipLimits) -> Result<Self, CodecError> {
        if payload.len() > limits.max_payload_bytes {
            return Err(CodecError::Bounds);
        }
        let mut r = Cursor::new(payload);
        let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        if n > limits.max_configs || n > r.rest.len() / 4 {
            return Err(CodecError::Bounds);
        }
        let mut configs = Vec::with_capacity(n);
        for _ in 0..n {
            let count = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
            if count > limits.max_voters_per_config || count > r.rest.len() / 8 {
                return Err(CodecError::Bounds);
            }
            let mut c = Vec::with_capacity(count);
            for _ in 0..count {
                c.push(r.u64()?);
            }
            configs.push(c);
        }
        let n = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
        if n > limits.max_nodes || n > r.rest.len() / 12 {
            return Err(CodecError::Bounds);
        }
        let mut nodes = Vec::with_capacity(n);
        for _ in 0..n {
            let id = r.u64()?;
            let nbytes = usize::try_from(r.u32()?).map_err(|_| CodecError::Bounds)?;
            if nbytes > limits.max_endpoint_bytes {
                return Err(CodecError::Bounds);
            }
            let endpoint = std::str::from_utf8(r.take(nbytes)?)
                .map_err(|_| CodecError::Utf8)?
                .to_owned();
            nodes.push((id, endpoint));
        }
        r.finish()?;
        let value = Self { configs, nodes };
        value.validate(limits)?;
        Ok(value)
    }
}

/// Snapshot/apply membership preserves the actual library StoredMembership
/// boundary, not merely a membership payload or a scalar index. None means
/// the library's initial absence; Some(0,0,0) is a distinct legitimate value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PersistedStoredMembership {
    pub log_id: Option<PersistedLogId>,
    pub membership: PersistedMembership,
}
impl PersistedStoredMembership {
    pub fn encode(&self, limits: MembershipLimits) -> Result<Vec<u8>, CodecError> {
        let mut payload = Vec::new();
        match self.log_id {
            None => payload.push(0),
            Some(id) => {
                payload.push(1);
                id.append_payload(&mut payload);
            }
        }
        let membership = self.membership.encode_payload(limits)?;
        let size = payload
            .len()
            .checked_add(membership.len())
            .ok_or(CodecError::Bounds)?;
        if size > limits.max_payload_bytes {
            return Err(CodecError::Bounds);
        }
        payload.extend(membership);
        encode(
            Kind::StoredMembership,
            self.log_id.map_or(0, |id| id.index),
            0,
            &payload,
            limits.max_payload_bytes,
        )
    }
    pub fn decode(bytes: &[u8], limits: MembershipLimits) -> Result<Self, CodecError> {
        let (revision, _, payload) =
            decode(Kind::StoredMembership, bytes, 0, limits.max_payload_bytes)?;
        let mut r = Cursor::new(payload);
        let log_id = match r.u8()? {
            0 => None,
            1 => Some(PersistedLogId::read_payload(&mut r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        if revision != log_id.map_or(0, |id| id.index) {
            return Err(CodecError::Inconsistent);
        }
        let membership = PersistedMembership::decode_payload(r.rest, limits)?;
        Ok(Self { log_id, membership })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_ordered_index_and_max_range() {
        let v = [0, 1, 255, 256, (1u64 << 63) - 1, 1u64 << 63, u64::MAX];
        for i in v {
            assert_eq!(decode_log_key(&log_key(i)), Ok(i));
        }
        for p in v.windows(2) {
            assert!(log_key(p[0]) < log_key(p[1]));
        }
        assert!(log_key(u64::MAX).as_slice() < log_end().as_slice());
        assert_eq!(decode_log_key(&log_end()), Err(CodecError::NonCanonical));
        assert_eq!(log_range(..), Some((log_key(0).to_vec(), log_end())));
        assert_eq!(
            log_range(u64::MAX..=u64::MAX),
            Some((log_key(u64::MAX).to_vec(), log_end()))
        );
        assert_eq!(
            log_range((Bound::Excluded(u64::MAX), Bound::Unbounded)),
            None
        );
        assert_eq!(log_range(5..5), None);
        assert_eq!(log_range((Bound::Included(8), Bound::Excluded(5))), None);
        assert_eq!(
            log_range(1..=2),
            Some((log_key(1).to_vec(), log_key(3).to_vec()))
        );
    }
    #[test]
    fn full_advanced_identity_and_initial_zero_roundtrip() {
        for id in [
            PersistedLogId {
                term: 0,
                node_id: 0,
                index: 0,
            },
            PersistedLogId {
                term: u64::MAX,
                node_id: 1u64 << 63,
                index: u64::MAX,
            },
            PersistedLogId {
                term: 4,
                node_id: 1,
                index: 7,
            },
            PersistedLogId {
                term: 4,
                node_id: 2,
                index: 7,
            },
        ] {
            assert_eq!(PersistedLogId::decode(&id.encode().unwrap()), Ok(id));
        }
        assert_ne!(
            PersistedLogId {
                term: 4,
                node_id: 1,
                index: 7
            }
            .encode()
            .unwrap(),
            PersistedLogId {
                term: 4,
                node_id: 2,
                index: 7
            }
            .encode()
            .unwrap()
        );
        for v in [
            PersistedVote {
                term: 0,
                node_id: 0,
                committed: false,
            },
            PersistedVote {
                term: u64::MAX,
                node_id: u64::MAX,
                committed: true,
            },
        ] {
            assert_eq!(PersistedVote::decode(&v.encode().unwrap()), Ok(v));
        }
        assert_ne!(
            PersistedVote {
                term: 2,
                node_id: 4,
                committed: false
            }
            .encode()
            .unwrap(),
            PersistedVote {
                term: 2,
                node_id: 4,
                committed: true
            }
            .encode()
            .unwrap()
        );
    }
    #[test]
    fn reject_corrupt_cross_kind_version_and_feature() {
        let v = PersistedVote {
            term: 3,
            node_id: 4,
            committed: true,
        };
        let b = v.encode().unwrap();
        assert_eq!(PersistedLogId::decode(&b), Err(CodecError::Kind));
        for n in 0..b.len() {
            assert!(PersistedVote::decode(&b[..n]).is_err());
        }
        let mut x = b.clone();
        x[0] = 0xff;
        assert!(PersistedVote::decode(&x).is_err());
        let mut x = b.clone();
        x[3] = 1;
        assert_eq!(PersistedVote::decode(&x), Err(CodecError::Schema));
        let mut x = b.clone();
        x[11] = 1;
        assert_eq!(PersistedVote::decode(&x), Err(CodecError::Feature));
        let mut x = b.clone();
        x[HEADER_LEN + 8] ^= 1;
        assert_eq!(PersistedVote::decode(&x), Err(CodecError::Checksum));
        let mut x = b.clone();
        x.push(0);
        assert_eq!(PersistedVote::decode(&x), Err(CodecError::NonCanonical));
        let malformed = encode(Kind::Vote, 3, 0, &[0; 17], 17).unwrap();
        assert_eq!(
            PersistedVote::decode(&malformed),
            Err(CodecError::Inconsistent)
        );
        let mut p = vec![0u8; 17];
        p[16] = 2;
        let invalid = encode(Kind::Vote, 0, 0, &p, 17).unwrap();
        assert_eq!(
            PersistedVote::decode(&invalid),
            Err(CodecError::NonCanonical)
        );
    }
    const LIMITS: MembershipLimits = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    #[test]
    fn exact_joint_membership_and_learner_roundtrip() {
        let m = PersistedMembership {
            configs: vec![vec![0, 1, 2], vec![1, 2, 3]],
            nodes: vec![
                (0, "".into()),
                (1, "node-1:1000".into()),
                (2, "node-2:1000".into()),
                (3, "node-3:1000".into()),
                (u64::MAX, "learner:1000".into()),
            ],
        };
        assert_eq!(
            PersistedMembership::decode_payload(&m.encode_payload(LIMITS).unwrap(), LIMITS),
            Ok(m.clone())
        );
        let empty = PersistedMembership {
            configs: vec![],
            nodes: vec![],
        };
        assert_eq!(
            PersistedMembership::decode_payload(&empty.encode_payload(LIMITS).unwrap(), LIMITS),
            Ok(empty)
        );
        let mut bad = m.clone();
        bad.configs[0].push(1);
        assert_eq!(bad.encode_payload(LIMITS), Err(CodecError::NonCanonical));
        let mut bad = m.clone();
        bad.nodes.remove(0);
        assert_eq!(bad.encode_payload(LIMITS), Err(CodecError::Inconsistent));
        let mut bad = m.clone();
        bad.nodes.swap(0, 1);
        assert_eq!(bad.encode_payload(LIMITS), Err(CodecError::NonCanonical));
        let mut bad = m;
        bad.nodes[0].1 = "x".repeat(257);
        assert_eq!(bad.encode_payload(LIMITS), Err(CodecError::Bounds));
    }
    #[test]
    fn exact_stored_membership_optional_advanced_log_id() {
        let m = PersistedMembership {
            configs: vec![vec![0, 1]],
            nodes: vec![(0, "".into()), (1, "member".into()), (2, "learner".into())],
        };
        let ids = [
            None,
            Some(PersistedLogId {
                term: 0,
                node_id: 0,
                index: 0,
            }),
            Some(PersistedLogId {
                term: 5,
                node_id: 1,
                index: 7,
            }),
            Some(PersistedLogId {
                term: 5,
                node_id: 2,
                index: 7,
            }),
        ];
        let values: Vec<_> = ids
            .into_iter()
            .map(|log_id| PersistedStoredMembership {
                log_id,
                membership: m.clone(),
            })
            .collect();
        let bytes: Vec<_> = values.iter().map(|v| v.encode(LIMITS).unwrap()).collect();
        for (v, b) in values.iter().zip(&bytes) {
            assert_eq!(&PersistedStoredMembership::decode(b, LIMITS).unwrap(), v);
        }
        assert_ne!(bytes[0], bytes[1]);
        assert_ne!(bytes[2], bytes[3]);
        let mut malformed = vec![2];
        malformed.extend(m.encode_payload(LIMITS).unwrap());
        let wire = encode(
            Kind::StoredMembership,
            0,
            0,
            &malformed,
            LIMITS.max_payload_bytes,
        )
        .unwrap();
        assert_eq!(
            PersistedStoredMembership::decode(&wire, LIMITS),
            Err(CodecError::NonCanonical)
        );
        let mut malformed = vec![1];
        PersistedLogId {
            term: 1,
            node_id: 2,
            index: 3,
        }
        .append_payload(&mut malformed);
        malformed.extend(m.encode_payload(LIMITS).unwrap());
        let wire = encode(
            Kind::StoredMembership,
            4,
            0,
            &malformed,
            LIMITS.max_payload_bytes,
        )
        .unwrap();
        assert_eq!(
            PersistedStoredMembership::decode(&wire, LIMITS),
            Err(CodecError::Inconsistent)
        );
    }
}
