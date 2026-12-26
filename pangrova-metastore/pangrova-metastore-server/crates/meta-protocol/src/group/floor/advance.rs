//! Original group recovery maintenance. The selected prior floor is not
//! replaced at Begin: an independently proven later complete backup and every
//! exact current voter are required before promotion of the pending roster.
use crate::{
    command::{framed, read_frame, InstantValue, MetaScopeRoute},
    group::floor::GroupRecoveryFloor,
    root::directory::FEATURE_ROOT_DIRECTORY,
    root::directory::{GroupDescriptor, ROOT_DIRECTORY_SCOPE},
    root::scope::ScopeRecoveryPending,
    snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
    storage::{decode, encode, CodecError, Cursor, Kind, PersistedLogId},
};
use meta_common::digest::sha256 as hash;

fn bad() -> CodecError {
    CodecError::Inconsistent
}
fn strict(a: PersistedLogId, b: PersistedLogId) -> bool {
    a.at_or_before(b) && a.index < b.index
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PriorRecoveryFloor {
    pub floor: PersistedLogId,
    pub recorded_at: PersistedLogId,
    pub proof_sha256: [u8; 32],
    pub state_sha256: [u8; 32],
}
impl PriorRecoveryFloor {
    pub fn from_selected(floor: &GroupRecoveryFloor, raw: &[u8]) -> Result<Self, CodecError> {
        if GroupRecoveryFloor::decode(raw)? != *floor {
            return Err(bad());
        }
        let result = Self {
            floor: floor.floor(),
            recorded_at: floor.recorded_at,
            proof_sha256: floor.proof_sha256,
            state_sha256: hash(raw),
        };
        result.append(&mut Vec::new())?;
        Ok(result)
    }
    pub fn require_selected(
        &self,
        floor: &GroupRecoveryFloor,
        raw: &[u8],
    ) -> Result<(), CodecError> {
        if Self::from_selected(floor, raw)? != *self {
            return Err(bad());
        }
        Ok(())
    }
    /// Validate current durable custody lineage only. A new invalidation after
    /// Begin is a legitimate held pending attempt; it must never qualify release.
    pub fn require_held_lineage(
        &self,
        floor: &GroupRecoveryFloor,
        raw: &[u8],
        created: PersistedLogId,
    ) -> Result<(), CodecError> {
        if self.require_selected(floor, raw).is_ok() {
            return Ok(());
        }
        let invalidated = floor.invalidated_at.ok_or_else(bad)?;
        if !strict(created, invalidated) || GroupRecoveryFloor::decode(raw)? != *floor {
            return Err(bad());
        }
        let mut before = floor.clone();
        before.invalidated_at = None;
        self.require_selected(&before, &before.encode()?)
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.floor.index == 0
            || !strict(self.floor, self.recorded_at)
            || [self.proof_sha256, self.state_sha256].contains(&[0; 32])
        {
            return Err(bad());
        }
        self.floor.append_payload(p);
        self.recorded_at.append_payload(p);
        p.extend(self.proof_sha256);
        p.extend(self.state_sha256);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            floor: PersistedLogId::read_payload(c)?,
            recorded_at: PersistedLogId::read_payload(c)?,
            proof_sha256: read_hash(c)?,
            state_sha256: read_hash(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
fn read_hash(c: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    c.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorAdvancePending {
    pub route: MetaScopeRoute,
    pub created: PersistedLogId,
    pub membership: PersistedLogId,
    pub group_descriptor_sha256: [u8; 32],
    pub scope_roster_sha256: [u8; 32],
    pub prior: PriorRecoveryFloor,
    pub issuer: crate::receipt::archive::transfer::ArchiveAuthority,
}
impl FloorAdvancePending {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.route.validate()?;
        self.prior.append(&mut Vec::new())?;
        if self.route.scope_id != ROOT_DIRECTORY_SCOPE
            || !strict(self.prior.recorded_at, self.created)
            || !self.membership.at_or_before(self.created)
            || [self.group_descriptor_sha256, self.scope_roster_sha256].contains(&[0; 32])
        {
            return Err(bad());
        }
        if self.issuer.actor.execution_id != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
            return Err(bad());
        }
        self.route.append(p)?;
        self.created.append_payload(p);
        self.membership.append_payload(p);
        p.extend(self.group_descriptor_sha256);
        p.extend(self.scope_roster_sha256);
        self.prior.append(p)?;
        self.issuer.append(p)
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            route: MetaScopeRoute::read(c)?,
            created: PersistedLogId::read_payload(c)?,
            membership: PersistedLogId::read_payload(c)?,
            group_descriptor_sha256: read_hash(c)?,
            scope_roster_sha256: read_hash(c)?,
            prior: PriorRecoveryFloor::read(c)?,
            issuer: crate::receipt::archive::transfer::ArchiveAuthority::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_selected(
        &self,
        route: &MetaScopeRoute,
        group: &GroupDescriptor,
        group_raw: &[u8],
        floor: &GroupRecoveryFloor,
        floor_raw: &[u8],
        scope_roster_sha256: [u8; 32],
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        self.prior.require_selected(floor, floor_raw)?;
        if self.route != *route
            || group.cluster_incarnation != route.cluster_incarnation
            || group.group_id != route.group_id
            || group.membership_log_id != self.membership
            || GroupDescriptor::decode(group_raw)?.1 != *group
            || hash(group_raw) != self.group_descriptor_sha256
            || scope_roster_sha256 != self.scope_roster_sha256
            || !self.created.at_or_before(applied)
        {
            return Err(bad());
        }
        Ok(())
    }
}
/// Sole original pending key Kind53/tag42. Both variants are explicit; no
/// ambiguous empty or legacy fallback. ScopeProvision preserves its existing
/// exact pending semantics; FloorAdvance does not claim a new route.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GroupRecoveryPending {
    ScopeProvision(ScopeRecoveryPending),
    FloorAdvance(FloorAdvancePending),
}
impl GroupRecoveryPending {
    pub const MAX_PAYLOAD_BYTES: usize = 4096;
    pub fn created(&self) -> PersistedLogId {
        match self {
            Self::ScopeProvision(v) => v.created,
            Self::FloorAdvance(v) => v.created,
        }
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match self {
            Self::ScopeProvision(v) => {
                p.push(1);
                framed(&mut p, &v.encode()?)?
            }
            Self::FloorAdvance(v) => {
                p.push(2);
                v.append(&mut p)?
            }
        }
        encode(
            Kind::ScopeRecoveryPending,
            self.created().index,
            FEATURE_ROOT_DIRECTORY | FEATURE_SNAPSHOT_INSTALL_GRANT,
            &p,
            Self::MAX_PAYLOAD_BYTES,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, f, p) = decode(
            Kind::ScopeRecoveryPending,
            bytes,
            FEATURE_ROOT_DIRECTORY | FEATURE_SNAPSHOT_INSTALL_GRANT,
            Self::MAX_PAYLOAD_BYTES,
        )?;
        if f != FEATURE_ROOT_DIRECTORY | FEATURE_SNAPSHOT_INSTALL_GRANT {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = match c.u8()? {
            1 => Self::ScopeProvision(ScopeRecoveryPending::decode(&read_frame(&mut c, 1024)?)?),
            2 => Self::FloorAdvance(FloorAdvancePending::read(&mut c)?),
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        if rev != v.created().index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        crate::storage::max_encoded_envelope_bytes(Self::MAX_PAYLOAD_BYTES)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorAdvancePurpose {
    pub created: PersistedLogId,
    pub prior: PriorRecoveryFloor,
    pub pending_sha256: [u8; 32],
    pub group_sha256: [u8; 32],
    pub roster_sha256: [u8; 32],
}
impl FloorAdvancePurpose {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !strict(self.prior.recorded_at, self.created)
            || [self.pending_sha256, self.group_sha256, self.roster_sha256].contains(&[0; 32])
        {
            return Err(bad());
        }
        self.created.append_payload(p);
        self.prior.append(p)?;
        p.extend(self.pending_sha256);
        p.extend(self.group_sha256);
        p.extend(self.roster_sha256);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            created: PersistedLogId::read_payload(c)?,
            prior: PriorRecoveryFloor::read(c)?,
            pending_sha256: read_hash(c)?,
            group_sha256: read_hash(c)?,
            roster_sha256: read_hash(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn require_capture(&self, captured: PersistedLogId) -> Result<(), CodecError> {
        self.append(&mut Vec::new())?;
        if !strict(self.created, captured) {
            return Err(bad());
        }
        Ok(())
    }
}
use crate::receipt::archive::backup::proof::VerifiedBackupCoverage;
use crate::scope::recovery::release::{ScopeRecoveryVoterAck, MAX_SCOPE_RECOVERY_PROOF_BYTES};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorAdvanceReleaseProof {
    pub pending: FloorAdvancePending,
    pub completed_at: PersistedLogId,
    pub backup: VerifiedBackupCoverage,
    pub acks: Vec<ScopeRecoveryVoterAck>,
}
impl FloorAdvanceReleaseProof {
    const DOMAIN: &'static [u8] = b"PANGROVA-META-GROUP-FLOOR-ADVANCE-V1\0";
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let captured = self.backup.applied();
        if !strict(self.pending.created, captured)
            || !strict(captured, self.completed_at)
            || ![1, 3, 5].contains(&self.acks.len())
            || self.acks.windows(2).any(|a| a[0].node_id >= a[1].node_id)
        {
            return Err(bad());
        }
        let mut p = Self::DOMAIN.to_vec();
        self.pending.append(&mut p)?;
        self.completed_at.append_payload(&mut p);
        self.backup.append(&mut p)?;
        p.push(self.acks.len() as u8);
        let digest = self.backup.commitment()?;
        let count = self
            .acks
            .first()
            .ok_or_else(bad)?
            .complete_grant_roster_count;
        for a in &self.acks {
            if a.immutable_backup_sha256 != digest
                || a.complete_grant_roster_count != count
                || a.retained_through < self.backup.required_horizon()
                || !self.completed_at.at_or_before(a.local_applied)
            {
                return Err(bad());
            }
            a.append(&mut p)?;
        }
        if p.len() > MAX_SCOPE_RECOVERY_PROOF_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        if bytes.len() > MAX_SCOPE_RECOVERY_PROOF_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(bytes);
        if c.take(Self::DOMAIN.len())? != Self::DOMAIN {
            return Err(CodecError::Schema);
        }
        let pending = FloorAdvancePending::read(&mut c)?;
        let completed_at = PersistedLogId::read_payload(&mut c)?;
        let backup = VerifiedBackupCoverage::read(&mut c)?;
        let n = c.u8()? as usize;
        if ![1, 3, 5].contains(&n) {
            return Err(CodecError::Bounds);
        }
        let mut acks = Vec::with_capacity(n);
        for _ in 0..n {
            acks.push(ScopeRecoveryVoterAck::read(&mut c)?)
        }
        c.finish()?;
        let v = Self {
            pending,
            completed_at,
            backup,
            acks,
        };
        if v.canonical_bytes()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(hash(&self.canonical_bytes()?))
    }
    pub fn retained_through(&self) -> Result<InstantValue, CodecError> {
        self.canonical_bytes()?;
        Ok(self.backup.minimum_retained_through().min(
            self.acks
                .iter()
                .map(|a| a.retained_through)
                .min()
                .ok_or_else(bad)?,
        ))
    }
    pub fn require(
        &self,
        group: &GroupDescriptor,
        previous: PersistedLogId,
        required: InstantValue,
        now: InstantValue,
        current_grants: &[(u64, u16, [u8; 32])],
    ) -> Result<(), CodecError> {
        self.canonical_bytes()?;
        group.validate()?;
        if group.cluster_incarnation != self.pending.route.cluster_incarnation
            || group.group_id != self.pending.route.group_id
            || group.membership_log_id != self.pending.membership
            || group.voter_configs.len() != 1
            || group.replica_nodes.len() != self.acks.len()
            || group.replica_nodes.iter().any(|n| !n.voter)
            || current_grants.len() != self.acks.len()
            || !self.completed_at.at_or_before(previous)
        {
            return Err(bad());
        }
        self.backup.require(
            &group.cluster_incarnation,
            &group.group_id,
            self.pending.created.index,
            required,
            now,
        )?;
        for ((node, ack), selected) in group
            .replica_nodes
            .iter()
            .zip(&self.acks)
            .zip(current_grants)
        {
            if node.placement.node_id != ack.node_id
                || node.placement.storage_generation != ack.storage_generation
                || node.process_incarnation != ack.process_incarnation
                || node.peer_certificate_sha256 != ack.peer_certificate_sha256
                || !ack.local_applied.at_or_before(previous)
                || ack.retained_through < required
                || *selected
                    != (
                        ack.node_id,
                        ack.complete_grant_roster_count,
                        ack.complete_grant_roster_sha256,
                    )
            {
                return Err(bad());
            }
        }
        Ok(())
    }
}
/// Exact compact pending slot identity, sufficient to join a slot to the
/// immutable selected group pending record. Never grants an ordinary role.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorAdvanceAttempt {
    pub created: PersistedLogId,
    pub pending_sha256: [u8; 32],
}
impl FloorAdvanceAttempt {
    pub fn from_pending(pending: &FloorAdvancePending) -> Result<Self, CodecError> {
        Ok(Self {
            created: pending.created,
            pending_sha256: hash(&GroupRecoveryPending::FloorAdvance(pending.clone()).encode()?),
        })
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.created.index == 0 || self.pending_sha256 == [0; 32] {
            return Err(bad());
        }
        self.created.append_payload(p);
        p.extend(self.pending_sha256);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            created: PersistedLogId::read_payload(c)?,
            pending_sha256: read_hash(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

use crate::receipt::archive::transfer::ArchiveAuthority;
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FloorAdvanceAction {
    Begin {
        expected_prior: PriorRecoveryFloor,
    },
    Release(FloorAdvanceReleaseProof),
    Cancel {
        attempt: FloorAdvanceAttempt,
        expected_current: PriorRecoveryFloor,
        backup_state_sha256: [u8; 32],
    },
}
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FloorAdvanceCommand {
    pub route: MetaScopeRoute,
    pub observed_at: InstantValue,
    pub activation_version: u64,
    authority: Vec<u8>,
    action: Vec<u8>,
}
impl FloorAdvanceCommand {
    pub const REQUIRED_FEATURES: u64 = FEATURE_ROOT_DIRECTORY
        | FEATURE_SNAPSHOT_INSTALL_GRANT
        | crate::receipt::archive::retention::FEATURE_ARCHIVE;
    pub fn new(
        route: MetaScopeRoute,
        observed_at: InstantValue,
        authority: &ArchiveAuthority,
        action: &FloorAdvanceAction,
    ) -> Result<Self, CodecError> {
        let mut a = Vec::new();
        authority.append(&mut a)?;
        let mut b = Vec::new();
        match action {
            FloorAdvanceAction::Begin { expected_prior } => {
                b.push(1);
                expected_prior.append(&mut b)?
            }
            FloorAdvanceAction::Release(p) => {
                b.push(2);
                framed(&mut b, &p.canonical_bytes()?)?
            }
            FloorAdvanceAction::Cancel {
                attempt,
                expected_current,
                backup_state_sha256,
            } => {
                if *backup_state_sha256 == [0; 32] {
                    return Err(bad());
                }
                b.push(3);
                attempt.append(&mut b)?;
                expected_current.append(&mut b)?;
                b.extend(backup_state_sha256)
            }
        }
        let v = Self {
            route,
            observed_at,
            activation_version: 1,
            authority: a,
            action: b,
        };
        v.details()?;
        Ok(v)
    }
    pub fn details(&self) -> Result<(ArchiveAuthority, FloorAdvanceAction), CodecError> {
        self.route.validate()?;
        self.observed_at.validate()?;
        if self.route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.observed_at.nano % 1000 != 0
            || self.activation_version != 1
        {
            return Err(bad());
        }
        let mut c = Cursor::new(&self.authority);
        let authority = ArchiveAuthority::read(&mut c)?;
        c.finish()?;
        if authority.actor.execution_id != crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID {
            return Err(bad());
        }
        let mut c = Cursor::new(&self.action);
        let action = match c.u8()? {
            1 => FloorAdvanceAction::Begin {
                expected_prior: PriorRecoveryFloor::read(&mut c)?,
            },
            2 => FloorAdvanceAction::Release(FloorAdvanceReleaseProof::decode(&read_frame(
                &mut c,
                MAX_SCOPE_RECOVERY_PROOF_BYTES,
            )?)?),
            3 => {
                let attempt = FloorAdvanceAttempt::read(&mut c)?;
                let expected_current = PriorRecoveryFloor::read(&mut c)?;
                let backup_state_sha256 = read_hash(&mut c)?;
                if backup_state_sha256 == [0; 32] {
                    return Err(bad());
                }
                FloorAdvanceAction::Cancel {
                    attempt,
                    expected_current,
                    backup_state_sha256,
                }
            }
            _ => return Err(CodecError::Kind),
        };
        c.finish()?;
        if let FloorAdvanceAction::Release(p) = &action {
            if p.pending.route != self.route {
                return Err(bad());
            }
        }
        Ok((authority, action))
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.details()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        self.observed_at.append(&mut p);
        framed(&mut p, &self.authority)?;
        framed(&mut p, &self.action)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        bytes: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if bytes.len() > max || activation_version != 1 {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(bytes);
        let v = Self {
            route: MetaScopeRoute::read(&mut c)?,
            observed_at: InstantValue::read(&mut c)?,
            activation_version,
            authority: read_frame(&mut c, 4096)?,
            action: read_frame(&mut c, MAX_SCOPE_RECOVERY_PROOF_BYTES + 3)?,
        };
        c.finish()?;
        if v.encode_payload(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
/// Current floor origin retains the exact prior physical proof and the
/// bounded maintenance pending identity used to issue every promoted slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorAdvanceOrigin {
    pub prior: PriorRecoveryFloor,
    pub attempt: FloorAdvanceAttempt,
}
impl FloorAdvanceOrigin {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !strict(self.prior.recorded_at, self.attempt.created) {
            return Err(bad());
        }
        self.prior.append(p)?;
        self.attempt.append(p)
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            prior: PriorRecoveryFloor::read(c)?,
            attempt: FloorAdvanceAttempt::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
