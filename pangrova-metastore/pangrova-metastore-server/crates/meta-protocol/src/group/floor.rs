//! One monotonic physical-group original recoverable snapshot floor. The
//! original immutable backup is retained by reference even if a later backup
//! transfer begins. Ordinary local compaction may never outrun this proof.
pub mod advance;

use crate::{
    command::{framed, opaque, read_frame, InstantValue},
    receipt::archive::backup::proof::VerifiedBackupCoverage,
    root::directory::ROOT_DIRECTORY_SCOPE,
    snapshot::grant::FEATURE_SNAPSHOT_INSTALL_GRANT,
    storage::{decode, encode, CodecError, Cursor, Kind, PersistedLogId},
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupRecoveryFloor {
    pub cluster_incarnation: Vec<u8>,
    pub group_id: Vec<u8>,
    pub membership: PersistedLogId,
    pub recorded_at: PersistedLogId,
    pub qualification_scope: Option<Vec<u8>>,
    pub advanced_from: Option<crate::group::floor::advance::FloorAdvanceOrigin>,
    pub retained_through: InstantValue,
    pub max_archive_protection_millis: u64,
    pub authorization_valid_through: InstantValue,
    pub invalidated_at: Option<PersistedLogId>,
    pub proof_sha256: [u8; 32],
    pub captured_archive: crate::receipt::archive::roster::CapturedArchiveRoster,
    pub backup: VerifiedBackupCoverage,
}
impl GroupRecoveryFloor {
    pub fn require_qualification(
        &self,
        q: &crate::scope::recovery::release::ScopeRecoveryQualified,
    ) -> Result<(), CodecError> {
        self.validate()?;
        q.validate()?;
        if self.advanced_from.is_some()
            || self.qualification_scope.as_deref() != Some(q.route.scope_id.as_slice())
            || q.route.cluster_incarnation != self.cluster_incarnation
            || q.route.group_id != self.group_id
            || q.activated != self.recorded_at
            || q.floor_applied != self.floor()
            || q.membership != self.membership
            || q.proof_sha256 != self.proof_sha256
            || q.retained_through != self.retained_through
            || q.authorization_valid_through != self.authorization_valid_through
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub const MAX_PAYLOAD_BYTES: usize =
        16 * 1024 + crate::receipt::archive::roster::MAX_CAPTURED_ROSTER_BYTES;
    pub fn revision(&self) -> PersistedLogId {
        self.invalidated_at.unwrap_or(self.recorded_at)
    }
    pub fn effective_deadline(&self) -> InstantValue {
        self.retained_through.min(self.authorization_valid_through)
    }
    pub fn floor(&self) -> PersistedLogId {
        self.backup.applied()
    }
    pub fn minimum_retained_through(&self) -> InstantValue {
        self.retained_through
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.cluster_incarnation)?;
        opaque(&self.group_id)?;
        self.captured_archive.require_capture(
            self.floor(),
            &self.cluster_incarnation,
            &self.group_id,
        )?;
        if self.advanced_from.is_none()
            && self.captured_archive.scopes.iter().any(|v| {
                v.mode == crate::receipt::archive::roster::CapturedArchiveMode::KnownReceiptCustody
            })
        {
            return Err(CodecError::Inconsistent);
        }
        self.retained_through.validate()?;
        self.authorization_valid_through.validate()?;
        if self.authorization_valid_through.nano % 1000 != 0
            || self.invalidated_at.is_some_and(|id| {
                !self.recorded_at.at_or_before(id) || self.recorded_at.index >= id.index
            })
            || self.max_archive_protection_millis == 0
            || self.retained_through.nano % 1000 != 0
            || self.retained_through < self.backup.required_horizon()
            || self.retained_through > self.backup.minimum_retained_through()
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(scope) = &self.qualification_scope {
            opaque(scope)?;
            if scope == ROOT_DIRECTORY_SCOPE || self.advanced_from.is_some() {
                return Err(CodecError::Inconsistent);
            }
        }
        if let Some(old) = &self.advanced_from {
            old.append(&mut Vec::new())?;
            if !old.attempt.created.at_or_before(self.floor())
                || old.attempt.created.index >= self.floor().index
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.proof_sha256 == [0; 32]
            || self.floor().index == 0
            || !self.membership.at_or_before(self.floor())
            || !self.floor().at_or_before(self.recorded_at)
            || self.floor().index >= self.recorded_at.index
        {
            return Err(CodecError::Inconsistent);
        }
        let r = self.backup.original_retention();
        if self.authorization_valid_through <= r.0.observed_at.max(r.1.observed_at)
            || crate::receipt::archive::retention::archive_protection_horizon(
                r.0.observed_at.max(r.1.observed_at),
                self.max_archive_protection_millis,
            )? > self.retained_through
        {
            return Err(CodecError::Inconsistent);
        }
        self.backup.require(
            &self.cluster_incarnation,
            &self.group_id,
            self.floor().index,
            self.backup.required_horizon(),
            r.0.observed_at.max(r.1.observed_at),
        )?;
        Ok(())
    }
    pub fn require_applied(&self, applied: PersistedLogId) -> Result<(), CodecError> {
        self.validate()?;
        if !self.revision().at_or_before(applied) {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// No new ordinary effect at or after the selected physical recovery
    /// horizon, or under a different current physical membership/route.
    pub fn permits_new_effect(
        &self,
        route: &crate::command::MetaScopeRoute,
        prior: PersistedLogId,
        membership: Option<PersistedLogId>,
        now: InstantValue,
    ) -> Result<bool, CodecError> {
        self.require_applied(prior)?;
        route.validate()?;
        now.validate()?;
        let (r1, r2) = self.backup.original_retention();
        Ok(route.cluster_incarnation == self.cluster_incarnation
            && route.group_id == self.group_id
            && membership == Some(self.membership)
            && now.nano % 1000 == 0
            && now >= r1.observed_at.max(r2.observed_at)
            && now < self.effective_deadline()
            && self.invalidated_at.is_none())
    }
    /// New physical purge requires a fresh full signed protection window.
    /// Reopening an already-purged historical prefix is a separate custody check.
    pub fn covers_new_purge_at(&self, now: InstantValue) -> Result<bool, CodecError> {
        self.validate()?;
        now.validate()?;
        let (a, b) = self.backup.original_retention();
        Ok(self.invalidated_at.is_none()
            && now.nano % 1000 == 0
            && now >= a.observed_at.max(b.observed_at)
            && now < self.effective_deadline()
            && crate::receipt::archive::retention::archive_protection_horizon(
                now,
                self.max_archive_protection_millis,
            )? <= self.retained_through)
    }
    pub fn permits_purge(&self, target: PersistedLogId) -> Result<bool, CodecError> {
        self.validate()?;
        Ok(self.invalidated_at.is_none() && target.at_or_before(self.floor()))
    }
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        framed(&mut p, &self.cluster_incarnation)?;
        framed(&mut p, &self.group_id)?;
        self.membership.append_payload(&mut p);
        self.recorded_at.append_payload(&mut p);
        match (&self.qualification_scope, &self.advanced_from) {
            (None, None) => p.push(0),
            (Some(scope), None) => {
                p.push(1);
                framed(&mut p, scope)?
            }
            (None, Some(old)) => {
                p.push(2);
                old.append(&mut p)?
            }
            _ => return Err(CodecError::Inconsistent),
        }
        self.retained_through.append(&mut p);
        p.extend(self.max_archive_protection_millis.to_be_bytes());
        self.authorization_valid_through.append(&mut p);
        match self.invalidated_at {
            None => p.push(0),
            Some(id) => {
                p.push(1);
                id.append_payload(&mut p)
            }
        }
        p.extend(self.proof_sha256);
        self.captured_archive.append(&mut p)?;
        self.backup.append(&mut p)?;
        encode(
            Kind::GroupRecoveryFloor,
            self.revision().index,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            &p,
            Self::MAX_PAYLOAD_BYTES,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (rev, f, p) = decode(
            Kind::GroupRecoveryFloor,
            bytes,
            FEATURE_SNAPSHOT_INSTALL_GRANT,
            Self::MAX_PAYLOAD_BYTES,
        )?;
        if f != FEATURE_SNAPSHOT_INSTALL_GRANT {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let cluster_incarnation = read_frame(&mut c, 128)?;
        let group_id = read_frame(&mut c, 128)?;
        let membership = PersistedLogId::read_payload(&mut c)?;
        let recorded_at = PersistedLogId::read_payload(&mut c)?;
        let (qualification_scope, advanced_from) = match c.u8()? {
            0 => (None, None),
            1 => (Some(read_frame(&mut c, 128)?), None),
            2 => (
                None,
                Some(crate::group::floor::advance::FloorAdvanceOrigin::read(
                    &mut c,
                )?),
            ),
            _ => return Err(CodecError::NonCanonical),
        };
        let v = Self {
            cluster_incarnation,
            group_id,
            membership,
            recorded_at,
            qualification_scope,
            advanced_from,
            retained_through: InstantValue::read(&mut c)?,
            max_archive_protection_millis: c.u64()?,
            authorization_valid_through: InstantValue::read(&mut c)?,
            invalidated_at: match c.u8()? {
                0 => None,
                1 => Some(PersistedLogId::read_payload(&mut c)?),
                _ => return Err(CodecError::NonCanonical),
            },
            proof_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            captured_archive: crate::receipt::archive::roster::CapturedArchiveRoster::read(&mut c)?,
            backup: VerifiedBackupCoverage::read(&mut c)?,
        };
        c.finish()?;
        if rev != v.revision().index || v.encode()? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn max_encoded_bytes() -> Result<usize, CodecError> {
        crate::storage::max_encoded_envelope_bytes(Self::MAX_PAYLOAD_BYTES)
    }
}
pub fn group_recovery_floor_key(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut k = crate::state::generation_prefix(generation)?;
    k.extend([44, 1]);
    framed(&mut k, ROOT_DIRECTORY_SCOPE)?;
    Ok(k)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{InstantValue, TypedCommand},
        receipt::archive::{backup::proof::fixture_backup, retention::FEATURE_ARCHIVE},
        root::directory::{GroupDescriptor, ReplicaNode, FEATURE_ROOT_DIRECTORY},
        root::genesis::{
            RootGenesisCommitment, RootGenesisReadyMark, RootGenesisRecoveryAck,
            RootGenesisRetentionCommand, RootGenesisRetentionProof,
        },
        state::GroupPlacementIdentity,
    };
    fn id(index: u64) -> PersistedLogId {
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        }
    }
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn descriptor() -> GroupDescriptor {
        GroupDescriptor {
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
                process_incarnation: b"process".to_vec(),
            }],
            voter_configs: vec![vec![1]],
            membership_log_id: PersistedLogId {
                term: 0,
                node_id: 1,
                index: 0,
            },
            minimum_distinct_voter_domains: 1,
            capability_set: FEATURE_ROOT_DIRECTORY
                | FEATURE_ARCHIVE
                | FEATURE_SNAPSHOT_INSTALL_GRANT
                | crate::command::FEATURE_RENEW_OWNED,
        }
    }
    fn proof() -> (
        GroupDescriptor,
        RootGenesisCommitment,
        RootGenesisRetentionProof,
    ) {
        let group = descriptor();
        let marker = RootGenesisCommitment {
            operator_signer_sha256: [3; 32],
            signed_manifest_sha256: [1; 32],
            root_genesis_sha256: [2; 32],
            initial_membership_sha256: [3; 32],
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 64 * 1024 * 1024,
            committed_at: Some(id(1)),
            ready: Some(RootGenesisReadyMark {
                proof_sha256: [4; 32],
                ready_at: id(2),
            }),
            retention_released: None,
        };
        let backup = fixture_backup(
            &group.cluster_incarnation,
            &group.group_id,
            5,
            t(10),
            t(100),
        );
        let a = RootGenesisRecoveryAck {
            node_id: 1,
            storage_generation: 1,
            process_incarnation: b"process".to_vec(),
            peer_certificate_sha256: [8; 32],
            ready_at: id(2),
            local_applied: id(8),
            grant_issued_at: id(3),
            grant_sha256: [6; 32],
            role_sha256: [7; 32],
            recoverable_snapshot_applied: id(5),
            snapshot_manifest_sha256: backup.original_refs().0.content_sha256,
            immutable_archive_proof_sha256: backup.commitment().unwrap(),
            retained_through: t(100),
        };
        (
            group,
            marker,
            RootGenesisRetentionProof {
                completed_at: id(7),
                backup,
                acks: vec![a],
            },
        )
    }
    #[test]
    fn stage14_compact_proof_exact_completion_manifest_and_current_voter() {
        let (group, marker, p) = proof();
        assert!(p.require(&marker, &group, id(8)).is_ok());
        let raw = p.canonical_bytes().unwrap();
        assert_eq!(RootGenesisRetentionProof::decode(&raw).unwrap(), p);
        let c = TypedCommand::RootGenesisRetention(
            RootGenesisRetentionCommand::from_proof(&p, t(11)).unwrap(),
        );
        let wire = c.encode_payload(65536).unwrap();
        assert_eq!(&wire[..2], &14u16.to_be_bytes());
        assert_eq!(
            TypedCommand::decode_payload(&wire, c.required_features(), 1, 65536).unwrap(),
            c
        );
        assert!(TypedCommand::decode_payload(&wire, FEATURE_ROOT_DIRECTORY, 1, 65536).is_err());
        let mut bad = p.clone();
        bad.acks[0].local_applied = id(6);
        assert!(bad.canonical_bytes().is_err());
        let mut bad = p.clone();
        bad.acks[0].immutable_archive_proof_sha256 = [9; 32];
        assert!(bad.canonical_bytes().is_err());
        let mut bad = p.clone();
        bad.acks[0].snapshot_manifest_sha256 = [9; 32];
        assert!(bad.canonical_bytes().is_err());
        let mut bad = p.clone();
        bad.acks[0].storage_generation = 2;
        assert!(bad.require(&marker, &group, id(8)).is_err());
        let mut bad = p;
        bad.acks[0].retained_through = t(99);
        assert!(bad.canonical_bytes().is_err());
    }
    #[test]
    fn floor_advance_pending_exact_old_floor_and_full_identity() {
        use crate::{
            group::floor::advance::{
                FloorAdvanceAction, FloorAdvanceAttempt, FloorAdvanceCommand, FloorAdvancePending,
                GroupRecoveryPending, PriorRecoveryFloor,
            },
            receipt::archive::transfer::{ArchiveActor, ArchiveAuthority},
        };
        let (group, _, p) = proof();
        let floor = GroupRecoveryFloor {
            cluster_incarnation: group.cluster_incarnation.clone(),
            group_id: group.group_id.clone(),
            membership: group.membership_log_id,
            recorded_at: id(9),
            qualification_scope: None,
            advanced_from: None,
            retained_through: t(100),
            max_archive_protection_millis: 1000,
            authorization_valid_through: t(90),
            invalidated_at: None,
            proof_sha256: p.digest().unwrap(),
            captured_archive: crate::receipt::archive::roster::fixture_roster(
                &group.cluster_incarnation,
                &group.group_id,
                p.backup.applied(),
            ),
            backup: p.backup,
        };
        let raw = floor.encode().unwrap();
        let prior = PriorRecoveryFloor::from_selected(&floor, &raw).unwrap();
        let route = crate::command::MetaScopeRoute {
            cluster_incarnation: group.cluster_incarnation.clone(),
            group_id: group.group_id.clone(),
            scope_id: crate::root::directory::ROOT_DIRECTORY_SCOPE.to_vec(),
            directory_revision: 1,
            owner_epoch: 1,
            authority_epoch: 1,
        };
        let issuer = ArchiveAuthority {
            actor: ArchiveActor {
                execution_id: crate::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into(),
                owner_id: "admin".into(),
                owner_incarnation: "process".into(),
                fencing_token: 1,
            },
            credential_sha256: [5; 32],
            scoped_role_sha256: [6; 32],
        };
        let group_raw = group.encode(1).unwrap();
        let pending = FloorAdvancePending {
            route: route.clone(),
            created: id(10),
            membership: group.membership_log_id,
            group_descriptor_sha256: {
                use sha2::Digest;
                sha2::Sha256::digest(&group_raw).into()
            },
            scope_roster_sha256: [8; 32],
            prior: prior.clone(),
            issuer: issuer.clone(),
        };
        assert!(pending
            .require_selected(&route, &group, &group_raw, &floor, &raw, [8; 32], id(10))
            .is_ok());
        let cell = GroupRecoveryPending::FloorAdvance(pending.clone());
        assert_eq!(
            GroupRecoveryPending::decode(&cell.encode().unwrap()).unwrap(),
            cell
        );
        let attempt = FloorAdvanceAttempt::from_pending(&pending).unwrap();
        let mut changed = pending.clone();
        changed.created = PersistedLogId {
            node_id: 2,
            ..id(10)
        };
        assert_ne!(
            FloorAdvanceAttempt::from_pending(&changed).unwrap(),
            attempt
        );
        assert!(changed
            .require_selected(&route, &group, &group_raw, &floor, &raw, [8; 32], id(10))
            .is_err());
        let mut invalidated = floor.clone();
        invalidated.invalidated_at = Some(id(10));
        assert!(prior
            .require_selected(&invalidated, &invalidated.encode().unwrap())
            .is_err());
        assert!(prior
            .require_held_lineage(&invalidated, &invalidated.encode().unwrap(), id(10))
            .is_err());
        invalidated.invalidated_at = Some(id(11));
        assert!(prior
            .require_held_lineage(&invalidated, &invalidated.encode().unwrap(), id(10))
            .is_ok());
        let c = TypedCommand::FloorAdvance(
            FloorAdvanceCommand::new(
                route,
                t(20),
                &issuer,
                &FloorAdvanceAction::Begin {
                    expected_prior: prior,
                },
            )
            .unwrap(),
        );
        let wire = c.encode_payload(65536).unwrap();
        assert_eq!(&wire[..2], &35u16.to_be_bytes());
        assert_eq!(
            TypedCommand::decode_payload(&wire, c.required_features(), 1, 65536).unwrap(),
            c
        );
    }
    #[test]
    fn recovery_floor_never_purges_past_exact_captured_backup() {
        let (group, _, p) = proof();
        let floor = GroupRecoveryFloor {
            cluster_incarnation: group.cluster_incarnation.clone(),
            group_id: group.group_id.clone(),
            membership: group.membership_log_id,
            recorded_at: id(9),
            qualification_scope: None,
            advanced_from: None,
            retained_through: p
                .backup
                .minimum_retained_through()
                .min(p.acks.iter().map(|a| a.retained_through).min().unwrap()),
            max_archive_protection_millis: 1000,
            authorization_valid_through: t(90),
            invalidated_at: None,
            proof_sha256: p.digest().unwrap(),
            captured_archive: crate::receipt::archive::roster::fixture_roster(
                &group.cluster_incarnation,
                &group.group_id,
                p.backup.applied(),
            ),
            backup: p.backup,
        };
        assert_eq!(
            GroupRecoveryFloor::decode(&floor.encode().unwrap()).unwrap(),
            floor
        );
        assert_eq!(floor.floor(), id(5));
        assert!(floor.permits_purge(id(4)).unwrap());
        assert!(floor.permits_purge(id(5)).unwrap());
        let mut horizon = floor.clone();
        horizon.max_archive_protection_millis = 20_000;
        assert!(horizon.covers_new_purge_at(t(80)).unwrap());
        assert!(!horizon
            .covers_new_purge_at(InstantValue {
                epoch_second: 80,
                nano: 1000
            })
            .unwrap());
        assert!(!floor
            .permits_purge(PersistedLogId {
                term: 1,
                node_id: 2,
                index: 5
            })
            .unwrap());
        assert!(!floor.permits_purge(id(6)).unwrap());
        assert!(floor.require_applied(id(8)).is_err());
        assert!(floor.require_applied(id(9)).is_ok());
        let route = crate::command::MetaScopeRoute {
            cluster_incarnation: floor.cluster_incarnation.clone(),
            group_id: floor.group_id.clone(),
            scope_id: b"ordinary".to_vec(),
            directory_revision: 1,
            owner_epoch: 1,
            authority_epoch: 1,
        };
        assert!(floor
            .permits_new_effect(&route, id(9), Some(floor.membership), t(89))
            .unwrap());
        assert!(!floor
            .permits_new_effect(&route, id(9), Some(floor.membership), t(100))
            .unwrap());
        assert!(!floor
            .permits_new_effect(&route, id(9), Some(floor.membership), t(90))
            .unwrap());
        let mut revoked = floor.clone();
        revoked.invalidated_at = Some(id(10));
        assert_eq!(
            GroupRecoveryFloor::decode(&revoked.encode().unwrap()).unwrap(),
            revoked
        );
        assert!(!revoked
            .permits_new_effect(&route, id(10), Some(floor.membership), t(89))
            .unwrap());
        assert!(!revoked.permits_purge(id(4)).unwrap());
        assert!(!floor
            .permits_new_effect(&route, id(9), Some(floor.membership), t(9))
            .unwrap());
        assert!(!floor
            .permits_new_effect(
                &route,
                id(9),
                Some(floor.membership),
                InstantValue {
                    epoch_second: 99,
                    nano: 1
                }
            )
            .unwrap());
        assert!(!floor
            .permits_new_effect(
                &route,
                id(9),
                Some(PersistedLogId {
                    node_id: 2,
                    ..floor.membership
                }),
                t(99)
            )
            .unwrap());
        let mut invalid = floor;
        invalid.recorded_at = id(5);
        assert!(invalid.encode().is_err());
    }
}
