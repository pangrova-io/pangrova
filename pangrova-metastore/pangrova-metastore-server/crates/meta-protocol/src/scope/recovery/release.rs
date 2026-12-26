//! Exact all-current-voter recovery proof for one bounded pending scope.
//! The provider proof is the actual original immutable group backup; the
//! per-voter signed-in-transport roster hash is derived from selected
//! current complete scope grant records, never a requester-chosen grant.
use crate::{
    command::{framed, opaque, read_frame, InstantValue},
    receipt::archive::backup::proof::VerifiedBackupCoverage,
    root::directory::GroupDescriptor,
    root::scope::ScopeRecoveryPending,
    storage::{CodecError, Cursor, PersistedLogId},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
const DOMAIN: &[u8] = b"PANGROVA-META-GROUP-SCOPE-RECOVERY-RELEASE-V1\0";
pub const MAX_SCOPE_RECOVERY_PROOF_BYTES: usize = 16 * 1024;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopeRecoveryVoterAck {
    pub node_id: u64,
    pub storage_generation: u64,
    pub process_incarnation: Vec<u8>,
    pub peer_certificate_sha256: [u8; 32],
    pub local_applied: PersistedLogId,
    pub complete_grant_roster_sha256: [u8; 32],
    pub complete_grant_roster_count: u16,
    pub immutable_backup_sha256: [u8; 32],
    pub retained_through: InstantValue,
}
impl ScopeRecoveryVoterAck {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.process_incarnation)?;
        self.retained_through.validate()?;
        if self.storage_generation == 0
            || self.local_applied.index == 0
            || [
                self.peer_certificate_sha256,
                self.complete_grant_roster_sha256,
                self.immutable_backup_sha256,
            ]
            .contains(&[0; 32])
            || self.complete_grant_roster_count == 0
            || self.complete_grant_roster_count > 64
            || self.retained_through.nano % 1000 != 0
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.node_id.to_be_bytes());
        p.extend(self.storage_generation.to_be_bytes());
        framed(p, &self.process_incarnation)?;
        p.extend(self.peer_certificate_sha256);
        self.local_applied.append_payload(p);
        p.extend(self.complete_grant_roster_sha256);
        p.extend(self.complete_grant_roster_count.to_be_bytes());
        p.extend(self.immutable_backup_sha256);
        self.retained_through.append(p);
        Ok(())
    }
    pub(crate) fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            node_id: c.u64()?,
            storage_generation: c.u64()?,
            process_incarnation: read_frame(c, 128)?,
            peer_certificate_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            local_applied: PersistedLogId::read_payload(c)?,
            complete_grant_roster_sha256: c
                .take(32)?
                .try_into()
                .map_err(|_| CodecError::Truncated)?,
            complete_grant_roster_count: c.u16()?,
            immutable_backup_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            retained_through: InstantValue::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopeRecoveryReleaseProof {
    pub pending: ScopeRecoveryPending,
    pub completed_at: PersistedLogId,
    pub backup: VerifiedBackupCoverage,
    pub acks: Vec<ScopeRecoveryVoterAck>,
}
impl ScopeRecoveryReleaseProof {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.pending.validate()?;
        if !self.pending.created.at_or_before(self.backup.applied())
            || !self.backup.applied().at_or_before(self.completed_at)
            || self.backup.applied().index >= self.completed_at.index
            || ![1, 3, 5].contains(&self.acks.len())
            || self.acks.windows(2).any(|w| w[0].node_id >= w[1].node_id)
        {
            return Err(CodecError::Inconsistent);
        }
        let digest = self.backup.commitment()?;
        let retained = self.backup.required_horizon();
        let first = self
            .acks
            .first()
            .ok_or(CodecError::Inconsistent)?
            .complete_grant_roster_count;
        if first < 2 {
            return Err(CodecError::Inconsistent);
        }
        let mut p = DOMAIN.to_vec();
        framed(&mut p, &self.pending.encode()?)?;
        self.completed_at.append_payload(&mut p);
        self.backup.append(&mut p)?;
        p.push(self.acks.len() as u8);
        for a in &self.acks {
            if a.complete_grant_roster_count != first
                || a.immutable_backup_sha256 != digest
                || a.retained_through < retained
                || !self.completed_at.at_or_before(a.local_applied)
            {
                return Err(CodecError::Inconsistent);
            }
            a.append(&mut p)?
        }
        if p.len() > MAX_SCOPE_RECOVERY_PROOF_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        if p.len() > MAX_SCOPE_RECOVERY_PROOF_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        if c.take(DOMAIN.len())? != DOMAIN {
            return Err(CodecError::Schema);
        }
        let pending = ScopeRecoveryPending::decode(&read_frame(&mut c, 1024)?)?;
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
            return Err(CodecError::Inconsistent);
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
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScopeRecoveryReleaseCommand {
    pub canonical_proof: Vec<u8>,
    pub observed_at: InstantValue,
}
impl ScopeRecoveryReleaseCommand {
    pub fn from_proof(
        proof: &ScopeRecoveryReleaseProof,
        observed_at: InstantValue,
    ) -> Result<Self, CodecError> {
        let v = Self {
            canonical_proof: proof.canonical_bytes()?,
            observed_at,
        };
        v.proof()?;
        Ok(v)
    }
    pub fn proof(&self) -> Result<ScopeRecoveryReleaseProof, CodecError> {
        self.observed_at.validate()?;
        if self.observed_at.nano % 1000 != 0 {
            return Err(CodecError::Bounds);
        }
        ScopeRecoveryReleaseProof::decode(&self.canonical_proof)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.proof()?;
        let mut p = Vec::new();
        self.observed_at.append(&mut p);
        framed(&mut p, &self.canonical_proof)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(p: &[u8], activation: u64, max: usize) -> Result<Self, CodecError> {
        if p.len() > max || activation != 1 {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            observed_at: InstantValue::read(&mut c)?,
            canonical_proof: read_frame(&mut c, MAX_SCOPE_RECOVERY_PROOF_BYTES)?,
        };
        c.finish()?;
        if v.encode_payload(max)? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
/// Bounded one-row-per-provisioned-scope qualification. Not a route or a
/// second owner: ordinary authorization still resolves exact directory state.
/// It preserves the full creation/activation identity after the single group
/// pending barrier clears and its physical recovery floor later advances.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScopeRecoveryQualified {
    pub route: crate::command::MetaScopeRoute,
    pub created: PersistedLogId,
    pub activated: PersistedLogId,
    pub floor_applied: PersistedLogId,
    pub membership: PersistedLogId,
    pub stable_route_sha256: [u8; 32],
    pub proof_sha256: [u8; 32],
    pub retained_through: InstantValue,
    pub authorization_valid_through: InstantValue,
}
impl ScopeRecoveryQualified {
    pub const MAX_PAYLOAD_BYTES: usize = 3 * (2 + 128) + 24 + 24 * 4 + 64 + 24;
    pub fn stable_route_sha256(
        route: &crate::root::directory::ScopeRoute,
    ) -> Result<[u8; 32], CodecError> {
        use crate::root::directory::{CoverageRange, RouteState};
        route.validate()?;
        if !matches!(route.state, RouteState::Provisioning | RouteState::Active)
            || route.transfer_id.is_some()
            || route.parent_id.is_some()
            || route.coverage != CoverageRange::SingletonSystem
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = b"PANGROVA-META-SCOPE-RECOVERY-ROUTE-V1\0".to_vec();
        route.binding()?.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        self.retained_through.validate()?;
        self.authorization_valid_through.validate()?;
        if self.authorization_valid_through.nano % 1000 != 0
            || self.retained_through.nano % 1000 != 0
        {
            return Err(CodecError::Bounds);
        }
        if self.route.scope_id == crate::root::directory::ROOT_DIRECTORY_SCOPE
            || self.route.directory_revision != self.created.index
            || self.created.index == 0
            || self.created.index >= self.activated.index
            || !self.created.at_or_before(self.floor_applied)
            || !self.floor_applied.at_or_before(self.activated)
            || self.floor_applied.index >= self.activated.index
            || !self.membership.at_or_before(self.created)
            || [self.stable_route_sha256, self.proof_sha256].contains(&[0; 32])
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_route(
        &self,
        route: &crate::root::directory::ScopeRoute,
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.validate()?;
        if route.state != crate::root::directory::RouteState::Active
            || route.binding()? != self.route
            || Self::stable_route_sha256(route)? != self.stable_route_sha256
            || !self.activated.at_or_before(applied)
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        for id in [
            self.created,
            self.activated,
            self.floor_applied,
            self.membership,
        ] {
            id.append_payload(&mut p)
        }
        p.extend(self.stable_route_sha256);
        p.extend(self.proof_sha256);
        self.retained_through.append(&mut p);
        self.authorization_valid_through.append(&mut p);
        crate::storage::encode(
            crate::storage::Kind::ScopeRecoveryQualified,
            self.activated.index,
            crate::root::directory::FEATURE_ROOT_DIRECTORY,
            &p,
            Self::MAX_PAYLOAD_BYTES,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        use crate::storage::{decode, Kind};
        let (rev, features, p) = decode(
            Kind::ScopeRecoveryQualified,
            bytes,
            crate::root::directory::FEATURE_ROOT_DIRECTORY,
            Self::MAX_PAYLOAD_BYTES,
        )?;
        if features != crate::root::directory::FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            route: crate::command::MetaScopeRoute::read(&mut c)?,
            created: PersistedLogId::read_payload(&mut c)?,
            activated: PersistedLogId::read_payload(&mut c)?,
            floor_applied: PersistedLogId::read_payload(&mut c)?,
            membership: PersistedLogId::read_payload(&mut c)?,
            stable_route_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            proof_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            retained_through: InstantValue::read(&mut c)?,
            authorization_valid_through: InstantValue::read(&mut c)?,
        };
        c.finish()?;
        if rev != v.activated.index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        crate::storage::max_encoded_envelope_bytes(Self::MAX_PAYLOAD_BYTES)
    }
}
pub fn scope_recovery_qualified_key(generation: u64, scope: &[u8]) -> Result<Vec<u8>, CodecError> {
    opaque(scope)?;
    if scope == crate::root::directory::ROOT_DIRECTORY_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    let mut p = crate::state::generation_prefix(generation)?;
    p.extend([50, 1]);
    framed(&mut p, crate::root::directory::ROOT_DIRECTORY_SCOPE)?;
    framed(&mut p, scope)?;
    Ok(p)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{MetaScopeRoute, TypedCommand},
        receipt::archive::backup::proof::fixture_backup,
        root::directory::{
            CoverageRange, ReplicaNode, RouteState, ScopeRoute, FEATURE_ROOT_DIRECTORY,
        },
        state::GroupPlacementIdentity,
    };
    fn id(i: u64) -> PersistedLogId {
        PersistedLogId {
            term: 2,
            node_id: 1,
            index: i,
        }
    }
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn scope() -> ScopeRoute {
        ScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            stable_scope_id: b"scope".to_vec(),
            home_group_id: b"root".to_vec(),
            parent_id: None,
            coverage: CoverageRange::SingletonSystem,
            owner_epoch: 1,
            directory_revision: 3,
            authority_epoch: 1,
            state: RouteState::Provisioning,
            transfer_id: None,
        }
    }
    fn proof() -> (GroupDescriptor, ScopeRecoveryReleaseProof) {
        let group = GroupDescriptor {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            replica_nodes: vec![ReplicaNode {
                placement: GroupPlacementIdentity {
                    cluster_incarnation: b"cluster".to_vec(),
                    group_id: b"root".to_vec(),
                    node_id: 1,
                    storage_generation: 1,
                },
                voter: true,
                failure_domain: "a".into(),
                peer_endpoint: "https://root:7443".into(),
                peer_certificate_sha256: [8; 32],
                process_incarnation: b"proc".to_vec(),
            }],
            voter_configs: vec![vec![1]],
            membership_log_id: id(1),
            minimum_distinct_voter_domains: 1,
            capability_set: FEATURE_ROOT_DIRECTORY | 128 | 8,
        };
        let pending = ScopeRecoveryPending {
            route: scope().binding().unwrap(),
            created: id(3),
            membership: id(1),
            group_descriptor_sha256: Sha256::digest(group.encode(1).unwrap()).into(),
        };
        let backup = fixture_backup(
            &group.cluster_incarnation,
            &group.group_id,
            5,
            t(10),
            t(100),
        );
        let ack = ScopeRecoveryVoterAck {
            node_id: 1,
            storage_generation: 1,
            process_incarnation: b"proc".to_vec(),
            peer_certificate_sha256: [8; 32],
            local_applied: id(8),
            complete_grant_roster_sha256: [9; 32],
            complete_grant_roster_count: 2,
            immutable_backup_sha256: backup.commitment().unwrap(),
            retained_through: t(100),
        };
        // Fixture backup has term1/node1; use the exact producing term in this
        // controlled proof, not same-index different full log identities.
        let pending = ScopeRecoveryPending {
            created: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 3,
            },
            membership: PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            },
            ..pending
        };
        let group = GroupDescriptor {
            membership_log_id: pending.membership,
            ..group
        };
        let pending = ScopeRecoveryPending {
            group_descriptor_sha256: Sha256::digest(group.encode(1).unwrap()).into(),
            ..pending
        };
        (
            group,
            ScopeRecoveryReleaseProof {
                pending,
                completed_at: id(7),
                backup,
                acks: vec![ack],
            },
        )
    }
    #[test]
    fn full_scope_proof_and_actual_roster_identity() {
        let (g, p) = proof();
        let raw = p.canonical_bytes().unwrap();
        assert_eq!(ScopeRecoveryReleaseProof::decode(&raw).unwrap(), p);
        assert!(p
            .require(&g, id(8), t(100), t(11), &[(1, 2, [9; 32])])
            .is_ok());
        assert!(p
            .require(&g, id(8), t(100), t(11), &[(1, 2, [99; 32])])
            .is_err());
        assert!(p
            .require(&g, id(8), t(101), t(11), &[(1, 2, [9; 32])])
            .is_err());
        let mut bad = p.clone();
        bad.acks[0].local_applied = id(6);
        assert!(bad.canonical_bytes().is_err());
        let mut bad = p.clone();
        bad.acks[0].complete_grant_roster_count = 1;
        assert!(bad.canonical_bytes().is_err());
        let c = TypedCommand::ScopeRecoveryRelease(
            ScopeRecoveryReleaseCommand::from_proof(&p, t(11)).unwrap(),
        );
        let bytes = c.encode_payload(65536).unwrap();
        assert_eq!(&bytes[..2], &16u16.to_be_bytes());
        assert_eq!(
            TypedCommand::decode_payload(&bytes, c.required_features(), 1, 65536).unwrap(),
            c
        );
    }
    #[test]
    fn stable_scope_qualification_one_exact_identity() {
        let mut scope = scope();
        let route: MetaScopeRoute = scope.binding().unwrap();
        let stable = ScopeRecoveryQualified::stable_route_sha256(&scope).unwrap();
        let q = ScopeRecoveryQualified {
            route,
            created: id(3),
            activated: id(9),
            floor_applied: id(5),
            membership: id(1),
            stable_route_sha256: stable,
            proof_sha256: [4; 32],
            retained_through: t(100),
            authorization_valid_through: t(90),
        };
        assert!(q.require_route(&scope, id(9)).is_err());
        scope.state = RouteState::Active;
        assert_eq!(
            ScopeRecoveryQualified::stable_route_sha256(&scope).unwrap(),
            stable
        );
        assert!(q.require_route(&scope, id(9)).is_ok());
        assert!(q.require_route(&scope, id(8)).is_err());
        let raw = q.encode().unwrap();
        assert_eq!(ScopeRecoveryQualified::decode(&raw).unwrap(), q);
        let key = scope_recovery_qualified_key(1, &q.route.scope_id).unwrap();
        let r = crate::root::directory::validate_directory_relative_record(false, &key[9..], &raw)
            .unwrap();
        assert_eq!(r.revision, 9);
        let wrong = scope_recovery_qualified_key(1, b"other").unwrap();
        assert!(crate::root::directory::validate_directory_relative_record(
            false,
            &wrong[9..],
            &raw
        )
        .is_err());
        scope.owner_epoch = 2;
        assert!(q.require_route(&scope, id(10)).is_err());
    }
}
