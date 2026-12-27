//! Signed exact root genesis commitment and deterministic initial root values.
//! Signature verification belongs to the sole trusted fresh-node bootstrap.
//! Apply compares the same persisted immutable digest before any first grant.
use crate::{
    command::{framed, read_frame, InstantValue},
    object::ObjectProvider,
    receipt::archive::{
        retention::{ArchiveGenesis, FEATURE_ARCHIVE},
        transfer::ArchiveNamespace,
    },
    root::directory::{
        CoverageRange, DirectoryBudget, GroupDescriptor, RootActorEnrollment, RootActorRole,
        RouteState, ScopeRoute, FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE,
    },
    state::ReceiptBudget,
    storage::{decode, encode, CodecError, Cursor, Kind, PersistedLogId},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub const ROOT_GENESIS_KEY: &[u8] = b"\x01fsm-root-genesis";
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisCommitment {
    pub operator_signer_sha256: [u8; 32],
    pub signed_manifest_sha256: [u8; 32],
    pub root_genesis_sha256: [u8; 32],
    pub initial_membership_sha256: [u8; 32],
    pub unreleased_max_log_entries: u64,
    pub unreleased_max_log_bytes: u64,
    pub committed_at: Option<PersistedLogId>,
    pub ready: Option<RootGenesisReadyMark>,
    pub retention_released: Option<RootGenesisRetentionRelease>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisRetentionRelease {
    pub proof_sha256: [u8; 32],
    pub released_at: PersistedLogId,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisReadyMark {
    pub proof_sha256: [u8; 32],
    pub ready_at: PersistedLogId,
}
impl RootGenesisCommitment {
    fn check_positions(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        if self.committed_at.is_none_or(|v| !v.at_or_before(applied))
            || self
                .ready
                .as_ref()
                .is_some_and(|v| !v.ready_at.at_or_before(applied))
            || self
                .retention_released
                .as_ref()
                .is_some_and(|v| !v.released_at.at_or_before(applied))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        crate::storage::max_encoded_envelope_bytes(283)
    }
    pub fn require_initial_membership(
        &self,
        membership: &crate::storage::PersistedStoredMembership,
        limits: crate::storage::MembershipLimits,
    ) -> Result<(), CodecError> {
        if <[u8; 32]>::from(Sha256::digest(membership.encode(limits)?))
            != self.initial_membership_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        if self.operator_signer_sha256 == [0; 32]
            || self.signed_manifest_sha256 == [0; 32]
            || self.root_genesis_sha256 == [0; 32]
            || self.initial_membership_sha256 == [0; 32]
            || self.unreleased_max_log_entries == 0
            || self.unreleased_max_log_bytes == 0
            || self.committed_at.is_some_and(|v| v.index == 0)
            || self.ready.as_ref().is_some_and(|r| {
                r.proof_sha256 == [0; 32]
                    || self
                        .committed_at
                        .is_none_or(|g| g.index >= r.ready_at.index || !g.at_or_before(r.ready_at))
            })
            || self.retention_released.as_ref().is_some_and(|r| {
                r.proof_sha256 == [0; 32]
                    || self.ready.as_ref().is_none_or(|g| {
                        g.ready_at.index >= r.released_at.index
                            || !g.ready_at.at_or_before(r.released_at)
                    })
            })
        {
            return Err(CodecError::Bounds);
        }
        let mut p = self.operator_signer_sha256.to_vec();
        p.extend(self.signed_manifest_sha256);
        p.extend(self.root_genesis_sha256);
        p.extend(self.initial_membership_sha256);
        p.extend(self.unreleased_max_log_entries.to_be_bytes());
        p.extend(self.unreleased_max_log_bytes.to_be_bytes());
        match self.committed_at {
            None => p.push(0),
            Some(id) => {
                p.push(1);
                id.append_payload(&mut p);
            }
        }
        match &self.ready {
            None => p.push(0),
            Some(r) => {
                p.push(1);
                p.extend(r.proof_sha256);
                r.ready_at.append_payload(&mut p)
            }
        }
        match &self.retention_released {
            None => p.push(0),
            Some(r) => {
                p.push(1);
                p.extend(r.proof_sha256);
                r.released_at.append_payload(&mut p)
            }
        }
        encode(
            Kind::RootGenesisCommitment,
            self.retention_released.as_ref().map_or(
                self.ready
                    .as_ref()
                    .map_or(self.committed_at.map_or(0, |v| v.index), |v| {
                        v.ready_at.index
                    }),
                |v| v.released_at.index,
            ),
            FEATURE_ROOT_DIRECTORY,
            &p,
            283,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, features, p) = decode(
            Kind::RootGenesisCommitment,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            283,
        )?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operator_signer_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            signed_manifest_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            root_genesis_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            initial_membership_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            unreleased_max_log_entries: c.u64()?,
            unreleased_max_log_bytes: c.u64()?,
            committed_at: match c.u8()? {
                0 => None,
                1 => Some(PersistedLogId {
                    term: c.u64()?,
                    node_id: c.u64()?,
                    index: c.u64()?,
                }),
                _ => return Err(CodecError::NonCanonical),
            },
            ready: match c.u8()? {
                0 => None,
                1 => Some(RootGenesisReadyMark {
                    proof_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                    ready_at: PersistedLogId {
                        term: c.u64()?,
                        node_id: c.u64()?,
                        index: c.u64()?,
                    },
                }),
                _ => return Err(CodecError::NonCanonical),
            },
            retention_released: match c.u8()? {
                0 => None,
                1 => Some(RootGenesisRetentionRelease {
                    proof_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                    released_at: PersistedLogId {
                        term: c.u64()?,
                        node_id: c.u64()?,
                        index: c.u64()?,
                    },
                }),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        c.finish()?;
        if v.retention_released.as_ref().map_or(
            v.ready
                .as_ref()
                .map_or(v.committed_at.map_or(0, |x| x.index), |x| x.ready_at.index),
            |x| x.released_at.index,
        ) != rev
            || v.encode()? != bytes
        {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[derive(Clone, Debug)]
pub struct RootGenesisBody {
    pub operator_signer_sha256: [u8; 32],
    pub group: GroupDescriptor,
    pub admin: RootActorEnrollment,
    pub directory_budget: DirectoryBudget,
    pub receipt_budget: ReceiptBudget,
    pub max_group_records: u64,
    pub max_group_bytes: u64,
    pub unreleased_max_log_entries: u64,
    pub unreleased_max_log_bytes: u64,
    pub clock: InstantValue,
    pub archive_namespace: ArchiveNamespace,
    pub min_hot_replay_millis: u64,
    pub min_archive_protection_millis: u64,
    pub max_object_bytes: u64,
    pub max_leaf_bytes: u32,
}
fn frame32(p: &mut Vec<u8>, v: &[u8]) -> Result<(), CodecError> {
    p.extend(
        u32::try_from(v.len())
            .map_err(|_| CodecError::Bounds)?
            .to_be_bytes(),
    );
    p.extend(v);
    Ok(())
}
fn take32<'a>(c: &mut Cursor<'a>, max: usize) -> Result<&'a [u8], CodecError> {
    let n = usize::try_from(c.u32()?).map_err(|_| CodecError::Bounds)?;
    if n > max {
        return Err(CodecError::Bounds);
    }
    c.take(n)
}
impl RootGenesisBody {
    pub fn archive(&self) -> Result<ArchiveGenesis, CodecError> {
        ArchiveGenesis::new(
            self.group.cluster_incarnation.clone(),
            ROOT_DIRECTORY_SCOPE.to_vec(),
            self.archive_namespace.clone(),
            self.clock,
            self.min_hot_replay_millis,
            self.min_archive_protection_millis,
            self.max_object_bytes,
            self.max_leaf_bytes,
        )
    }
    pub fn route(&self, revision: u64) -> Result<ScopeRoute, CodecError> {
        let r = ScopeRoute {
            cluster_incarnation: self.group.cluster_incarnation.clone(),
            stable_scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            home_group_id: self.group.group_id.clone(),
            parent_id: None,
            coverage: CoverageRange::SingletonSystem,
            owner_epoch: 1,
            directory_revision: revision,
            authority_epoch: 1,
            state: RouteState::Active,
            transfer_id: None,
        };
        r.validate()?;
        Ok(r)
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.group.validate()?;
        self.clock.validate()?;
        self.directory_budget.validate()?;
        self.receipt_budget.validate()?;
        if self.operator_signer_sha256 == [0; 32]
            || self.group.membership_log_id.term != 0
            || self.group.membership_log_id.index != 0
            || self.group.voter_configs.len() != 1
            || self.group.replica_nodes.iter().any(|n| !n.voter)
            || !self.group.voter_configs[0].contains(&self.group.membership_log_id.node_id)
            || self.group.capability_set
                & (FEATURE_ROOT_DIRECTORY
                    | FEATURE_ARCHIVE
                    | 128
                    | crate::command::FEATURE_RENEW_OWNED)
                != (FEATURE_ROOT_DIRECTORY
                    | FEATURE_ARCHIVE
                    | 128
                    | crate::command::FEATURE_RENEW_OWNED)
            || self.admin.cluster_incarnation != self.group.cluster_incarnation
            || self.admin.role != RootActorRole::Administrator
            || !self.admin.active
            || self.admin.root_authority_epoch != 1
            || self.admin.registry_authority_epoch != 1
            || self.admin.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            || self.clock.nano % 1000 != 0
            || self.max_group_records == 0
            || self.max_group_bytes == 0
            || self.unreleased_max_log_entries == 0
            || self.unreleased_max_log_bytes == 0
            || self.directory_budget.max_actors < 3
            || self.directory_budget.max_bytes
                < crate::root::emergency::actor_reserve_bytes(&self.group.cluster_incarnation)?
            || self.receipt_budget.max_count < 2
            || self.receipt_budget.max_bytes < crate::root::emergency::receipt_reserve_bytes()?
            || self.directory_budget.groups != 0
            || self.directory_budget.scopes != 0
            || self.directory_budget.transfers != 0
            || self.directory_budget.actors != 0
            || self.directory_budget.bytes != 0
            || self.directory_budget.reserved_group_bytes != 0
            || self.receipt_budget.used_count != 0
            || self.receipt_budget.used_bytes != 0
            || self.receipt_budget.reserved_count != 0
            || self.receipt_budget.reserved_bytes != 0
            || self.receipt_budget.max_receipt_payload
                < (crate::root::scope::RootScopeReceipt::MAX_PAYLOAD_BYTES
                    .max(crate::root::anchor::RootRecoveryAnchorReceipt::MAX_PAYLOAD_BYTES)
                    .max(crate::root::emergency::RootEmergencyReceipt::MAX_PAYLOAD_BYTES)
                    as u32)
            || self.archive_namespace.scope_sha256 == [0; 32]
        {
            return Err(CodecError::Inconsistent);
        }
        self.archive()?.retention.limits(&self.receipt_budget)?;
        let mut p = b"PANGROVA-META-ROOT-GENESIS-V1\0".to_vec();
        p.extend(self.operator_signer_sha256);
        frame32(&mut p, &self.group.encode(1)?)?;
        frame32(&mut p, &self.admin.encode(1)?)?;
        frame32(&mut p, &self.directory_budget.encode(0)?)?;
        frame32(&mut p, &self.receipt_budget.encode(0)?)?;
        for n in [
            self.max_group_records,
            self.max_group_bytes,
            self.unreleased_max_log_entries,
            self.unreleased_max_log_bytes,
        ] {
            p.extend(n.to_be_bytes())
        }
        self.clock.append(&mut p);
        p.push(self.archive_namespace.provider as u8);
        p.extend(self.archive_namespace.scope_sha256);
        framed(&mut p, self.archive_namespace.key_prefix.as_bytes())?;
        p.extend(self.min_hot_replay_millis.to_be_bytes());
        p.extend(self.min_archive_protection_millis.to_be_bytes());
        p.extend(self.max_object_bytes.to_be_bytes());
        p.extend(self.max_leaf_bytes.to_be_bytes());
        Ok(p)
    }
    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        let mut c = Cursor::new(p);
        let domain = b"PANGROVA-META-ROOT-GENESIS-V1\0";
        if c.take(domain.len())? != domain {
            return Err(CodecError::Schema);
        }
        let operator_signer_sha256 = c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let (gr, group) = GroupDescriptor::decode(take32(&mut c, 320 * 1024)?)?;
        let (ar, admin) = RootActorEnrollment::decode(take32(&mut c, 20 * 1024)?)?;
        let (dr, directory_budget) = DirectoryBudget::decode(take32(&mut c, 256)?)?;
        let (rr, receipt_budget) = ReceiptBudget::decode(take32(&mut c, 256)?)?;
        if (gr, ar, dr, rr) != (1, 1, 0, 0) {
            return Err(CodecError::NonCanonical);
        }
        let max_group_records = c.u64()?;
        let max_group_bytes = c.u64()?;
        let unreleased_max_log_entries = c.u64()?;
        let unreleased_max_log_bytes = c.u64()?;
        let clock = InstantValue::read(&mut c)?;
        let archive_namespace = ArchiveNamespace {
            provider: ObjectProvider::read(&mut c)?,
            scope_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            key_prefix: String::from_utf8(read_frame(&mut c, 1024)?)
                .map_err(|_| CodecError::Utf8)?,
        };
        let v = Self {
            operator_signer_sha256,
            group,
            admin,
            directory_budget,
            receipt_budget,
            max_group_records,
            max_group_bytes,
            unreleased_max_log_entries,
            unreleased_max_log_bytes,
            clock,
            archive_namespace,
            min_hot_replay_millis: c.u64()?,
            min_archive_protection_millis: c.u64()?,
            max_object_bytes: c.u64()?,
            max_leaf_bytes: c.u32()?,
        };
        c.finish()?;
        if v.canonical_bytes()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
}
/// Canonical payload remains an exact signed value (not generic bytes).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootGenesisCommand {
    pub canonical_body: Vec<u8>,
}
impl RootGenesisCommand {
    pub const ACTIVATION_VERSION: u64 = 1;
    pub fn from_body(body: &RootGenesisBody) -> Result<Self, CodecError> {
        Ok(Self {
            canonical_body: body.canonical_bytes()?,
        })
    }
    pub fn body(&self) -> Result<RootGenesisBody, CodecError> {
        RootGenesisBody::decode(&self.canonical_body)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        self.body()?.digest()
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        if self.canonical_body.len() > max {
            return Err(CodecError::Bounds);
        }
        self.body()?;
        Ok(self.canonical_body.clone())
    }
    pub fn decode_payload(p: &[u8], activation: u64, max: usize) -> Result<Self, CodecError> {
        if activation != Self::ACTIVATION_VERSION || p.len() > max {
            return Err(CodecError::Bounds);
        }
        RootGenesisBody::decode(p)?;
        Ok(Self {
            canonical_body: p.to_vec(),
        })
    }
}

/// One actual authenticated initial-voter acknowledgement. The trusted peer
/// transport constructs this only from the exact pinned mTLS connection and
/// the responder's selected durable marker/applied state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisAppliedAck {
    pub node_id: u64,
    pub storage_generation: u64,
    pub process_incarnation: Vec<u8>,
    pub peer_certificate_sha256: [u8; 32],
    pub signed_manifest_sha256: [u8; 32],
    pub root_genesis_sha256: [u8; 32],
    pub initial_membership_sha256: [u8; 32],
    pub genesis_applied: PersistedLogId,
    pub local_applied: PersistedLogId,
}
impl RootGenesisAppliedAck {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        crate::command::opaque(&self.process_incarnation)?;
        if self.storage_generation == 0
            || self.peer_certificate_sha256 == [0; 32]
            || self.signed_manifest_sha256 == [0; 32]
            || self.root_genesis_sha256 == [0; 32]
            || self.initial_membership_sha256 == [0; 32]
            || self.genesis_applied.index == 0
            || !self.genesis_applied.at_or_before(self.local_applied)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.node_id.to_be_bytes());
        p.extend(self.storage_generation.to_be_bytes());
        framed(p, &self.process_incarnation)?;
        p.extend(self.peer_certificate_sha256);
        p.extend(self.signed_manifest_sha256);
        p.extend(self.root_genesis_sha256);
        p.extend(self.initial_membership_sha256);
        self.genesis_applied.append_payload(p);
        self.local_applied.append_payload(p);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = |r: &mut Cursor<'_>| -> Result<PersistedLogId, CodecError> {
            Ok(PersistedLogId {
                term: r.u64()?,
                node_id: r.u64()?,
                index: r.u64()?,
            })
        };
        let v = Self {
            node_id: c.u64()?,
            storage_generation: c.u64()?,
            process_incarnation: read_frame(c, 128)?,
            peer_certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            signed_manifest_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            root_genesis_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            initial_membership_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            genesis_applied: id(c)?,
            local_applied: id(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisReadyProof {
    pub acks: Vec<RootGenesisAppliedAck>,
}
impl RootGenesisReadyProof {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        if ![1, 3, 5].contains(&self.acks.len())
            || self.acks.windows(2).any(|w| w[0].node_id >= w[1].node_id)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-META-ROOT-GENESIS-ALL-APPLIED-V1\0".to_vec();
        p.push(self.acks.len() as u8);
        for a in &self.acks {
            a.append(&mut p)?;
        }
        Ok(p)
    }
    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        let domain = b"PANGROVA-META-ROOT-GENESIS-ALL-APPLIED-V1\0";
        let mut c = Cursor::new(p);
        if c.take(domain.len())? != domain {
            return Err(CodecError::Schema);
        }
        let count = c.u8()?;
        if ![1, 3, 5].contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut acks = Vec::with_capacity(count as usize);
        for _ in 0..count {
            acks.push(RootGenesisAppliedAck::read(&mut c)?);
        }
        c.finish()?;
        let v = Self { acks };
        if v.canonical_bytes()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
    pub fn require(
        &self,
        marker: &RootGenesisCommitment,
        initial: &GroupDescriptor,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.canonical_bytes()?;
        self.require_decoded(marker, initial, previous)
    }

    // Private for history, which just checked the canonical proof bytes.
    fn require_decoded(
        &self,
        marker: &RootGenesisCommitment,
        initial: &GroupDescriptor,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        initial.validate()?;
        if initial.voter_configs.len() != 1
            || initial.replica_nodes.len() != self.acks.len()
            || initial.replica_nodes.iter().any(|n| !n.voter)
        {
            return Err(CodecError::Inconsistent);
        }
        for (n, a) in initial.replica_nodes.iter().zip(self.acks.iter()) {
            if a.node_id != n.placement.node_id
                || a.storage_generation != n.placement.storage_generation
                || a.process_incarnation != n.process_incarnation
                || a.peer_certificate_sha256 != n.peer_certificate_sha256
                || a.signed_manifest_sha256 != marker.signed_manifest_sha256
                || a.root_genesis_sha256 != marker.root_genesis_sha256
                || a.initial_membership_sha256 != marker.initial_membership_sha256
                || Some(a.genesis_applied) != marker.committed_at
                || !a.local_applied.at_or_before(previous)
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootGenesisReadyCommand {
    pub canonical_proof: Vec<u8>,
}
impl RootGenesisReadyCommand {
    pub fn from_proof(proof: &RootGenesisReadyProof) -> Result<Self, CodecError> {
        Ok(Self {
            canonical_proof: proof.canonical_bytes()?,
        })
    }
    pub fn proof(&self) -> Result<RootGenesisReadyProof, CodecError> {
        RootGenesisReadyProof::decode(&self.canonical_proof)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        if self.canonical_proof.len() > max {
            return Err(CodecError::Bounds);
        }
        self.proof()?;
        Ok(self.canonical_proof.clone())
    }
    pub fn decode_payload(p: &[u8], activation: u64, max: usize) -> Result<Self, CodecError> {
        if activation != RootGenesisCommand::ACTIVATION_VERSION || p.len() > max {
            return Err(CodecError::Bounds);
        }
        RootGenesisReadyProof::decode(p)?;
        Ok(Self {
            canonical_proof: p.to_vec(),
        })
    }
}

/// Separate post-Ready authenticated applied recovery proof per current
/// voter. The same current co-located grant/role and immutable provider
/// snapshot proof must be verified by the actual retention release owner.
/// A bare value of this type cannot release the physical marker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisRecoveryAck {
    pub node_id: u64,
    pub storage_generation: u64,
    pub process_incarnation: Vec<u8>,
    pub peer_certificate_sha256: [u8; 32],
    pub ready_at: PersistedLogId,
    pub local_applied: PersistedLogId,
    pub grant_issued_at: PersistedLogId,
    pub grant_sha256: [u8; 32],
    pub role_sha256: [u8; 32],
    pub recoverable_snapshot_applied: PersistedLogId,
    pub snapshot_manifest_sha256: [u8; 32],
    pub immutable_archive_proof_sha256: [u8; 32],
    pub retained_through: InstantValue,
}
impl RootGenesisRecoveryAck {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque_recovery(&self.process_incarnation)?;
        if self.storage_generation == 0
            || [
                self.peer_certificate_sha256,
                self.grant_sha256,
                self.role_sha256,
                self.snapshot_manifest_sha256,
                self.immutable_archive_proof_sha256,
            ]
            .contains(&[0; 32])
            || self.ready_at.index >= self.grant_issued_at.index
            || !self.ready_at.at_or_before(self.grant_issued_at)
            || !self.grant_issued_at.at_or_before(self.local_applied)
            || !self
                .grant_issued_at
                .at_or_before(self.recoverable_snapshot_applied)
        {
            return Err(CodecError::Inconsistent);
        }
        self.retained_through.validate()?;
        if self.retained_through.nano % 1000 != 0 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.node_id.to_be_bytes());
        p.extend(self.storage_generation.to_be_bytes());
        framed(p, &self.process_incarnation)?;
        p.extend(self.peer_certificate_sha256);
        for id in [self.ready_at, self.local_applied, self.grant_issued_at] {
            id.append_payload(p)
        }
        p.extend(self.grant_sha256);
        p.extend(self.role_sha256);
        self.recoverable_snapshot_applied.append_payload(p);
        p.extend(self.snapshot_manifest_sha256);
        p.extend(self.immutable_archive_proof_sha256);
        self.retained_through.append(p);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let id = |r: &mut Cursor<'_>| -> Result<PersistedLogId, CodecError> {
            Ok(PersistedLogId {
                term: r.u64()?,
                node_id: r.u64()?,
                index: r.u64()?,
            })
        };
        let hash = |r: &mut Cursor<'_>| -> Result<[u8; 32], CodecError> {
            r.take(32)?.try_into().map_err(|_| CodecError::Truncated)
        };
        let v = Self {
            node_id: c.u64()?,
            storage_generation: c.u64()?,
            process_incarnation: read_frame(c, 128)?,
            peer_certificate_sha256: hash(c)?,
            ready_at: id(c)?,
            local_applied: id(c)?,
            grant_issued_at: id(c)?,
            grant_sha256: hash(c)?,
            role_sha256: hash(c)?,
            recoverable_snapshot_applied: id(c)?,
            snapshot_manifest_sha256: hash(c)?,
            immutable_archive_proof_sha256: hash(c)?,
            retained_through: InstantValue::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
fn opaque_recovery(b: &[u8]) -> Result<(), CodecError> {
    crate::command::opaque(b)
}
pub const MAX_ROOT_RETENTION_PROOF_BYTES: usize = 16 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisRetentionProof {
    pub completed_at: PersistedLogId,
    pub backup: crate::receipt::archive::backup::proof::VerifiedBackupCoverage,
    pub acks: Vec<RootGenesisRecoveryAck>,
}
impl RootGenesisRetentionProof {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        if ![1, 3, 5].contains(&self.acks.len())
            || self.acks.windows(2).any(|w| w[0].node_id >= w[1].node_id)
            || self.backup.applied().index >= self.completed_at.index
            || !self.backup.applied().at_or_before(self.completed_at)
        {
            return Err(CodecError::Inconsistent);
        }
        let proof_sha = self.backup.commitment()?;
        let manifest_sha = self.backup.original_refs().0.content_sha256;
        let mut p = b"PANGROVA-META-ROOT-RECOVERY-GRANT-ALL-APPLIED-V1\0".to_vec();
        self.completed_at.append_payload(&mut p);
        self.backup.append(&mut p)?;
        p.push(self.acks.len() as u8);
        for a in &self.acks {
            if a.role_sha256 != self.acks[0].role_sha256
                || a.recoverable_snapshot_applied != self.backup.applied()
                || a.snapshot_manifest_sha256 != manifest_sha
                || a.immutable_archive_proof_sha256 != proof_sha
                || !self.completed_at.at_or_before(a.local_applied)
                || a.retained_through < self.backup.required_horizon()
            {
                return Err(CodecError::Inconsistent);
            }
            a.append(&mut p)?;
        }
        if p.len() > MAX_ROOT_RETENTION_PROOF_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        if p.len() > MAX_ROOT_RETENTION_PROOF_BYTES {
            return Err(CodecError::Bounds);
        }
        let domain = b"PANGROVA-META-ROOT-RECOVERY-GRANT-ALL-APPLIED-V1\0";
        let mut c = Cursor::new(p);
        if c.take(domain.len())? != domain {
            return Err(CodecError::Schema);
        }
        let completed_at = PersistedLogId::read_payload(&mut c)?;
        let backup = crate::receipt::archive::backup::proof::VerifiedBackupCoverage::read(&mut c)?;
        let count = c.u8()?;
        if ![1, 3, 5].contains(&count) {
            return Err(CodecError::Bounds);
        }
        let mut acks = Vec::with_capacity(count as usize);
        for _ in 0..count {
            acks.push(RootGenesisRecoveryAck::read(&mut c)?);
        }
        c.finish()?;
        let v = Self {
            completed_at,
            backup,
            acks,
        };
        if v.canonical_bytes()? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
    pub fn require(
        &self,
        marker: &RootGenesisCommitment,
        group: &GroupDescriptor,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.canonical_bytes()?;
        self.require_decoded(marker, group, previous)
    }

    // Private for history, which just checked the canonical proof bytes.
    fn require_decoded(
        &self,
        marker: &RootGenesisCommitment,
        group: &GroupDescriptor,
        previous: PersistedLogId,
    ) -> Result<(), CodecError> {
        group.validate()?;
        let ready = marker.ready.as_ref().ok_or(CodecError::Inconsistent)?;
        if group.voter_configs.len() != 1
            || group.replica_nodes.len() != self.acks.len()
            || group.replica_nodes.iter().any(|n| !n.voter)
            || !self.completed_at.at_or_before(previous)
            || !ready.ready_at.at_or_before(self.backup.applied())
        {
            return Err(CodecError::Inconsistent);
        }
        let reads = self.backup.original_retention();
        let qualified_at = reads.0.observed_at.max(reads.1.observed_at);
        self.backup.require(
            &group.cluster_incarnation,
            &group.group_id,
            ready.ready_at.index,
            self.backup.required_horizon(),
            qualified_at,
        )?;
        for (n, a) in group.replica_nodes.iter().zip(&self.acks) {
            if a.node_id != n.placement.node_id
                || a.storage_generation != n.placement.storage_generation
                || a.process_incarnation != n.process_incarnation
                || a.peer_certificate_sha256 != n.peer_certificate_sha256
                || a.ready_at != ready.ready_at
                || !a.local_applied.at_or_before(previous)
                || !a.recoverable_snapshot_applied.at_or_before(previous)
            {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}
/// The trusted internal root supervisor proposes only authenticated exact
/// current-voter proof. This byte format alone is never a caller authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RootRetentionRejection {
    NotReady,
    StaleProof,
    PermissionDenied,
    ClockRegression,
    Capacity,
}
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RootGenesisRetentionCommand {
    pub canonical_proof: Vec<u8>,
    pub observed_at: InstantValue,
}
impl RootGenesisRetentionCommand {
    pub fn from_proof(
        proof: &RootGenesisRetentionProof,
        observed_at: InstantValue,
    ) -> Result<Self, CodecError> {
        let v = Self {
            canonical_proof: proof.canonical_bytes()?,
            observed_at,
        };
        v.proof()?;
        Ok(v)
    }
    pub fn proof(&self) -> Result<RootGenesisRetentionProof, CodecError> {
        self.observed_at.validate()?;
        if self.observed_at.nano % 1000 != 0 {
            return Err(CodecError::NonCanonical);
        }
        RootGenesisRetentionProof::decode(&self.canonical_proof)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.proof()?;
        let mut p = Vec::new();
        self.observed_at.append(&mut p);
        frame32(&mut p, &self.canonical_proof)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(p: &[u8], activation: u64, max: usize) -> Result<Self, CodecError> {
        if activation != RootGenesisCommand::ACTIVATION_VERSION || p.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let observed_at = InstantValue::read(&mut c)?;
        let canonical_proof = take32(&mut c, MAX_ROOT_RETENTION_PROOF_BYTES)?.to_vec();
        c.finish()?;
        let v = Self {
            canonical_proof,
            observed_at,
        };
        v.proof()?;
        Ok(v)
    }
}
/// Immutable signed Genesis body plus actual all-voter Ready proof; a
/// committed-but-unreleased original voter can recover the exact release
/// through independently authorized current root snapshot install. Pending
/// Genesis can never infer a committed root from an incoming snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGenesisHistory {
    pub marker: RootGenesisCommitment,
    pub canonical_genesis: Vec<u8>,
    pub canonical_ready: Option<Vec<u8>>,
    pub canonical_release: Option<Vec<u8>>,
}
/// A verifier retains one exact, canonical input and its authenticated marker.
/// Reuse never certifies a log position, membership, route or selected view.
#[derive(Default)]
pub struct RootHistoryVerifier {
    verified: Option<(Vec<u8>, RootGenesisCommitment)>,
}

impl RootHistoryVerifier {
    pub fn verify(
        &mut self,
        bytes: Vec<u8>,
        applied: PersistedLogId,
    ) -> Result<RootGenesisCommitment, CodecError> {
        if let Some((original, marker)) = &self.verified {
            if *original == bytes {
                marker.check_positions(applied)?;
                return Ok(marker.clone());
            }
        }
        let (history, _) = RootGenesisHistory::decode_applied(&bytes, applied)?;
        self.verified = Some((bytes, history.marker.clone()));
        Ok(history.marker)
    }
}

pub fn root_genesis_history_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([40, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    Ok(k)
}
impl RootGenesisHistory {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.validated_body().map(|_| ())
    }

    fn validated_body(&self) -> Result<RootGenesisBody, CodecError> {
        let b = RootGenesisBody::decode(&self.canonical_genesis)?;
        self.marker.encode()?;
        if self.marker.operator_signer_sha256 != b.operator_signer_sha256
            || self.marker.root_genesis_sha256
                != <[u8; 32]>::from(Sha256::digest(&self.canonical_genesis))
            || self.marker.unreleased_max_log_entries != b.unreleased_max_log_entries
            || self.marker.unreleased_max_log_bytes != b.unreleased_max_log_bytes
            || self.marker.committed_at.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        let m = &self.marker;
        match (&m.ready, &self.canonical_ready) {
            (None, None) => (),
            (Some(ready), Some(raw)) => {
                let proof = RootGenesisReadyProof::decode(raw)?;
                if <[u8; 32]>::from(Sha256::digest(raw)) != ready.proof_sha256
                    || proof
                        .acks
                        .iter()
                        .any(|a| a.local_applied.index >= ready.ready_at.index)
                {
                    return Err(CodecError::Inconsistent);
                }
                proof.require_decoded(m, &b.group, ready.ready_at)?;
            }
            _ => return Err(CodecError::Inconsistent),
        }
        match (&m.retention_released, &self.canonical_release) {
            (None, None) => Ok(()),
            (Some(released), Some(raw)) => {
                let proof = RootGenesisRetentionProof::decode(raw)?;
                if <[u8; 32]>::from(Sha256::digest(raw)) != released.proof_sha256
                    || proof
                        .acks
                        .iter()
                        .any(|a| a.local_applied.index >= released.released_at.index)
                {
                    return Err(CodecError::Inconsistent);
                }
                proof.require_decoded(m, &b.group, released.released_at)
            }
            _ => Err(CodecError::Inconsistent),
        }?;
        Ok(b)
    }
    pub fn revision(&self) -> Result<u64, CodecError> {
        self.validate()?;
        self.marker_revision()
    }

    fn marker_revision(&self) -> Result<u64, CodecError> {
        Ok(self.marker.retention_released.as_ref().map_or(
            self.marker.ready.as_ref().map_or(
                self.marker
                    .committed_at
                    .ok_or(CodecError::Inconsistent)?
                    .index,
                |r| r.ready_at.index,
            ),
            |r| r.released_at.index,
        ))
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.encode_at(self.revision()?)
    }

    fn encode_at(&self, rev: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        frame32(&mut p, &self.marker.encode()?)?;
        frame32(&mut p, &self.canonical_genesis)?;
        match &self.canonical_ready {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                frame32(&mut p, v)?
            }
        }
        match &self.canonical_release {
            None => p.push(0),
            Some(v) => {
                p.push(1);
                frame32(&mut p, v)?
            }
        }
        encode(
            Kind::RootGenesisHistory,
            rev,
            FEATURE_ROOT_DIRECTORY,
            &p,
            384 * 1024,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        Self::decode_with_body(bytes).map(|(history, _)| history)
    }

    /// Return the already validated body so selected readers do not repeat
    /// validation of the same signed history within one read or apply.
    pub fn decode_with_body(bytes: &[u8]) -> Result<(Self, RootGenesisBody), CodecError> {
        let (rev, features, p) = decode(
            Kind::RootGenesisHistory,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            384 * 1024,
        )?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            marker: RootGenesisCommitment::decode(take32(
                &mut c,
                RootGenesisCommitment::max_encoded_bytes()?,
            )?)?,
            canonical_genesis: take32(&mut c, 360 * 1024)?.to_vec(),
            canonical_ready: match c.u8()? {
                0 => None,
                1 => Some(take32(&mut c, 4096)?.to_vec()),
                _ => return Err(CodecError::NonCanonical),
            },
            canonical_release: match c.u8()? {
                0 => None,
                1 => Some(take32(&mut c, MAX_ROOT_RETENTION_PROOF_BYTES)?.to_vec()),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        c.finish()?;
        let body = v.validated_body()?;
        if v.marker_revision()? != rev || v.encode_at(rev)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((v, body))
    }

    /// Check the complete log identity against the same decoded history.
    pub fn decode_applied(
        bytes: &[u8],
        applied: PersistedLogId,
    ) -> Result<(Self, RootGenesisBody), CodecError> {
        let (history, body) = Self::decode_with_body(bytes)?;
        history.marker.check_positions(applied)?;
        Ok((history, body))
    }
    pub fn max_encoded_bytes(&self) -> Result<usize, CodecError> {
        // Exact fixed signed body plus maximum canonical marker and all-voter
        // proof (all 5 fixed bounded identities/IDs/digests).
        crate::storage::max_encoded_envelope_bytes(
            4usize
                .checked_add(RootGenesisCommitment::max_encoded_bytes()?)
                .and_then(|v| v.checked_add(4))
                .and_then(|v| v.checked_add(self.canonical_genesis.len()))
                .and_then(|v| {
                    v.checked_add((1 + 4 + 4096) + (1 + 4 + MAX_ROOT_RETENTION_PROOF_BYTES))
                })
                .ok_or(CodecError::Bounds)?,
        )
    }
    pub fn require_applied(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        self.validate()?;
        self.marker.check_positions(applied)
    }

    /// Only called by actual authenticated selected-generation switch. Local
    /// signed physical marker must already have committed the exact Genesis.
    pub fn recover_local_marker(
        &self,
        local: &RootGenesisCommitment,
        applied: PersistedLogId,
    ) -> Result<RootGenesisCommitment, CodecError> {
        self.require_applied(applied)?;
        if local.operator_signer_sha256 != self.marker.operator_signer_sha256
            || local.committed_at.is_none()
            || local.ready.is_none()
            || local.ready != self.marker.ready
            || local.committed_at != self.marker.committed_at
            || local.signed_manifest_sha256 != self.marker.signed_manifest_sha256
            || local.root_genesis_sha256 != self.marker.root_genesis_sha256
            || local.initial_membership_sha256 != self.marker.initial_membership_sha256
            || local.unreleased_max_log_entries != self.marker.unreleased_max_log_entries
            || local.unreleased_max_log_bytes != self.marker.unreleased_max_log_bytes
            || local
                .retention_released
                .as_ref()
                .is_some_and(|r| Some(r) != self.marker.retention_released.as_ref())
            || self.marker.retention_released.is_none()
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(self.marker.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::TypedCommand, root::directory::ReplicaNode, state::GroupPlacementIdentity,
    };
    fn body() -> RootGenesisBody {
        let cluster = b"new-cluster".to_vec();
        let group = b"root".to_vec();
        let descriptor = GroupDescriptor {
            cluster_incarnation: cluster.clone(),
            group_id: group.clone(),
            replica_nodes: vec![ReplicaNode {
                placement: GroupPlacementIdentity {
                    cluster_incarnation: cluster.clone(),
                    group_id: group,
                    node_id: 7,
                    storage_generation: 1,
                },
                voter: true,
                failure_domain: "zone".into(),
                peer_endpoint: "localhost:7443".into(),
                peer_certificate_sha256: [2; 32],
                process_incarnation: b"root-inc".to_vec(),
            }],
            voter_configs: vec![vec![7]],
            membership_log_id: PersistedLogId {
                term: 0,
                node_id: 7,
                index: 0,
            },
            minimum_distinct_voter_domains: 1,
            capability_set: FEATURE_ROOT_DIRECTORY
                | FEATURE_ARCHIVE
                | 128
                | crate::command::FEATURE_RENEW_OWNED,
        };
        let admin = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: cluster,
            certificate_sha256: [3; 32],
            role: RootActorRole::Administrator,
            logical_id: "administrator".into(),
            process_incarnation: "admin-inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        };
        RootGenesisBody {
            operator_signer_sha256: [37; 32],
            group: descriptor,
            admin,
            directory_budget: DirectoryBudget {
                max_groups: 8,
                max_scopes: 32,
                max_transfers: 8,
                max_actors: 32,
                max_bytes: 1024 * 1024,
                groups: 0,
                scopes: 0,
                transfers: 0,
                actors: 0,
                bytes: 0,
                reserved_group_bytes: 0,
            },
            receipt_budget: ReceiptBudget {
                max_roster_anchors: 8,
                max_receipt_payload: 4096,
                max_count: 8,
                max_bytes: 65536,
                used_count: 0,
                used_bytes: 0,
                reserved_count: 0,
                reserved_bytes: 0,
            },
            max_group_records: 1024,
            max_group_bytes: 16 * 1024 * 1024,
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 64 * 1024 * 1024,
            clock: InstantValue {
                epoch_second: 100,
                nano: 0,
            },
            archive_namespace: ArchiveNamespace {
                provider: ObjectProvider::S3,
                scope_sha256: [4; 32],
                key_prefix: "root/archive".into(),
            },
            min_hot_replay_millis: 1000,
            min_archive_protection_millis: 60000,
            max_object_bytes: 1024 * 1024,
            max_leaf_bytes: 8192,
        }
    }
    #[test]
    fn signed_root_body_and_pending_commitment_are_exact() {
        let b = body();
        let canonical = b.canonical_bytes().unwrap();
        assert_eq!(
            RootGenesisBody::decode(&canonical)
                .unwrap()
                .digest()
                .unwrap(),
            b.digest().unwrap()
        );
        let mut bad = b.clone();
        bad.admin.active = false;
        assert!(bad.canonical_bytes().is_err());
        bad = b.clone();
        bad.group.membership_log_id.node_id = 0;
        assert!(bad.canonical_bytes().is_err());
        bad = b.clone();
        bad.directory_budget.groups = 1;
        assert!(bad.canonical_bytes().is_err());
        let c = TypedCommand::RootGenesis(RootGenesisCommand::from_body(&b).unwrap());
        let p = c.encode_payload(512 * 1024).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&p, c.required_features(), 1, 512 * 1024).unwrap(),
            c
        );
        assert!(TypedCommand::decode_payload(&p, FEATURE_ROOT_DIRECTORY, 1, 512 * 1024).is_err());
        let pending = RootGenesisCommitment {
            operator_signer_sha256: [37; 32],
            signed_manifest_sha256: [5; 32],
            root_genesis_sha256: b.digest().unwrap(),
            initial_membership_sha256: [6; 32],
            unreleased_max_log_entries: b.unreleased_max_log_entries,
            unreleased_max_log_bytes: b.unreleased_max_log_bytes,
            committed_at: None,
            ready: None,
            retention_released: None,
        };
        assert_eq!(
            RootGenesisCommitment::decode(&pending.encode().unwrap()).unwrap(),
            pending
        );
        let limits = crate::storage::MembershipLimits {
            max_configs: 2,
            max_voters_per_config: 5,
            max_nodes: 8,
            max_endpoint_bytes: 256,
            max_payload_bytes: 4096,
        };
        let membership = crate::storage::PersistedStoredMembership {
            log_id: Some(b.group.membership_log_id),
            membership: crate::storage::PersistedMembership {
                configs: b.group.voter_configs.clone(),
                nodes: b
                    .group
                    .replica_nodes
                    .iter()
                    .map(|n| (n.placement.node_id, n.peer_endpoint.clone()))
                    .collect(),
            },
        };
        assert!(pending
            .require_initial_membership(&membership, limits)
            .is_err());
        let mut matching = pending.clone();
        matching.initial_membership_sha256 =
            Sha256::digest(membership.encode(limits).unwrap()).into();
        matching
            .require_initial_membership(&membership, limits)
            .unwrap();

        let mut committed = pending.clone();
        committed.committed_at = Some(PersistedLogId {
            term: 1,
            node_id: 7,
            index: 2,
        });
        assert_eq!(
            RootGenesisCommitment::decode(&committed.encode().unwrap()).unwrap(),
            committed
        );
        assert_ne!(pending.encode().unwrap(), committed.encode().unwrap());
        let ack = RootGenesisAppliedAck {
            node_id: 7,
            storage_generation: 1,
            process_incarnation: b"root-inc".to_vec(),
            peer_certificate_sha256: [2; 32],
            signed_manifest_sha256: committed.signed_manifest_sha256,
            root_genesis_sha256: committed.root_genesis_sha256,
            initial_membership_sha256: committed.initial_membership_sha256,
            genesis_applied: committed.committed_at.unwrap(),
            local_applied: PersistedLogId {
                term: 1,
                node_id: 7,
                index: 3,
            },
        };
        let applied = PersistedLogId {
            term: 1,
            node_id: 7,
            index: 4,
        };
        let proof = RootGenesisReadyProof {
            acks: vec![ack.clone()],
        };
        proof.require(&committed, &b.group, applied).unwrap();
        let canonical = proof.canonical_bytes().unwrap();
        assert_eq!(RootGenesisReadyProof::decode(&canonical).unwrap(), proof);
        let mut ready = committed.clone();
        ready.ready = Some(RootGenesisReadyMark {
            proof_sha256: proof.digest().unwrap(),
            ready_at: applied,
        });
        let history = RootGenesisHistory {
            marker: ready,
            canonical_genesis: b.canonical_bytes().unwrap(),
            canonical_ready: Some(canonical),
            canonical_release: None,
        };
        let raw = history.encode().unwrap();
        let (decoded, original) = RootGenesisHistory::decode_applied(&raw, applied).unwrap();
        assert_eq!(decoded, history);
        assert_eq!(
            original.canonical_bytes().unwrap(),
            history.canonical_genesis
        );
        assert!(RootGenesisHistory::decode_applied(&raw, ack.local_applied).is_err());
        let mut other = applied;
        other.node_id += 1;
        assert!(RootGenesisHistory::decode_applied(&raw, other).is_err());
        // An outer envelope with a valid checksum cannot authorize a
        // different inner revision or proof commitment.
        assert!(
            RootGenesisHistory::decode(&history.encode_at(applied.index + 1).unwrap()).is_err()
        );
        // Transport reads may reuse only an identical signed record. Even
        // with identical bytes, the caller's complete log id is authoritative.
        let mut verifier = RootHistoryVerifier::default();
        let first = raw.clone();
        let allocation = first.as_ptr();
        assert_eq!(verifier.verify(first, applied).unwrap(), history.marker);
        assert_eq!(
            verifier.verify(raw.clone(), applied).unwrap(),
            history.marker
        );
        assert_eq!(verifier.verified.as_ref().unwrap().0.as_ptr(), allocation);
        assert!(verifier.verify(raw.clone(), other).is_err());
        assert!(verifier.verify(raw.clone(), ack.local_applied).is_err());
        let mut altered = history.clone();
        altered.marker.ready.as_mut().unwrap().proof_sha256[0] ^= 1;
        assert!(RootGenesisHistory::decode(&altered.encode_at(applied.index).unwrap()).is_err());
        assert!(altered.encode().is_err());
        assert!(verifier
            .verify(altered.encode_at(applied.index).unwrap(), applied)
            .is_err());
        assert_eq!(verifier.verify(raw, applied).unwrap(), history.marker);
        let mut earlier = history;
        earlier.marker.ready = None;
        earlier.canonical_ready = None;
        assert_eq!(
            verifier
                .verify(earlier.encode().unwrap(), ack.local_applied)
                .unwrap(),
            earlier.marker
        );
        assert!(RootGenesisReadyProof { acks: vec![] }
            .require(&committed, &b.group, applied)
            .is_err());
        let mut wrong = ack.clone();
        wrong.process_incarnation.push(1);
        assert!(RootGenesisReadyProof { acks: vec![wrong] }
            .require(&committed, &b.group, applied)
            .is_err());
        let mut wrong = ack.clone();
        wrong.local_applied.index = 5;
        assert!(RootGenesisReadyProof { acks: vec![wrong] }
            .require(&committed, &b.group, applied)
            .is_err());
        let mut group = b.group.clone();
        group.replica_nodes.push(ReplicaNode {
            placement: GroupPlacementIdentity {
                node_id: 8,
                ..group.replica_nodes[0].placement.clone()
            },
            peer_certificate_sha256: [8; 32],
            process_incarnation: b"root8".to_vec(),
            peer_endpoint: "localhost:7444".into(),
            failure_domain: "zone8".into(),
            voter: true,
        });
        group.replica_nodes.push(ReplicaNode {
            placement: GroupPlacementIdentity {
                node_id: 9,
                ..group.replica_nodes[0].placement.clone()
            },
            peer_certificate_sha256: [9; 32],
            process_incarnation: b"root9".to_vec(),
            peer_endpoint: "localhost:7445".into(),
            failure_domain: "zone9".into(),
            voter: true,
        });
        group.voter_configs = vec![vec![7, 8, 9]];
        assert!(proof.require(&committed, &group, applied).is_err());
        let mut a8 = ack.clone();
        a8.node_id = 8;
        a8.peer_certificate_sha256 = [8; 32];
        a8.process_incarnation = b"root8".to_vec();
        let mut a9 = ack.clone();
        a9.node_id = 9;
        a9.peer_certificate_sha256 = [9; 32];
        a9.process_incarnation = b"root9".to_vec();
        let all = RootGenesisReadyProof {
            acks: vec![ack, a8, a9],
        };
        all.require(&committed, &group, applied).unwrap();
        let ready = RootGenesisCommitment {
            ready: Some(RootGenesisReadyMark {
                proof_sha256: all.digest().unwrap(),
                ready_at: applied,
            }),
            ..committed
        };
        assert_eq!(
            RootGenesisCommitment::decode(&ready.encode().unwrap()).unwrap(),
            ready
        );
        assert!(ready.retention_released.is_none());
    }
}
