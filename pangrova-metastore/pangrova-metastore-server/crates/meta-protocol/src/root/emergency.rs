//! One explicit original root administrator recovery, authorized only by
//! the immutable bootstrap operator signer and actual current root quorum.
//! Signature body closes over the exact original preimages; no expiry-only
//! takeover, no old credential revival and no inferred provider outcome.
use crate::{
    command::{framed, opaque, read_frame, InstantValue, MetaScopeRoute},
    root::anchor::{MAX_ROOT_RECOVERY_LEASE_MILLIS, ROOT_RECOVERY_EXECUTION_ID},
    root::directory::{RootActorEnrollment, RootActorRole, ROOT_DIRECTORY_SCOPE},
    root::genesis::RootGenesisCommitment,
    state::{AnchorState, OwnerIndex},
    storage::{CodecError, Cursor},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub const MAX_EMERGENCY_BODY_BYTES: usize = 24 * 1024;
const DOMAIN: &[u8] = b"PANGROVA-META-ROOT-ADMIN-RECOVERY-V1\0";
const POST_RELEASE_DOMAIN: &[u8] = b"PANGROVA-META-ROOT-ADMIN-RECOVERY-V2\0";
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreviousRootAnchor {
    pub token: i64,
    pub version: i64,
    pub anchor_sha256: [u8; 32],
    pub owner_index_sha256: [u8; 32],
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostReleaseEmergencyAuthorityCut {
    pub prior_floor: crate::group::floor::advance::PriorRecoveryFloor,
    pub membership: crate::storage::PersistedLogId,
    pub group_sha256: [u8; 32],
    pub scoped_transfer_roster_sha256: [u8; 32],
    pub pending_sha256: Option<[u8; 32]>,
    pub maintenance_role_expires_at: InstantValue,
}
impl PostReleaseEmergencyAuthorityCut {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.prior_floor.append(p)?;
        self.membership.append_payload(p);
        nonzero(&[self.group_sha256, self.scoped_transfer_roster_sha256])?;
        p.extend(self.group_sha256);
        p.extend(self.scoped_transfer_roster_sha256);
        match self.pending_sha256 {
            None => p.push(0),
            Some(v) => {
                nonzero(&[v])?;
                p.push(1);
                p.extend(v)
            }
        }
        self.maintenance_role_expires_at.validate()?;
        if self.maintenance_role_expires_at.nano % 1000 != 0 {
            return Err(CodecError::Inconsistent);
        }
        self.maintenance_role_expires_at.append(p);
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            prior_floor: crate::group::floor::advance::PriorRecoveryFloor::read(c)?,
            membership: crate::storage::PersistedLogId::read_payload(c)?,
            group_sha256: hash(c)?,
            scoped_transfer_roster_sha256: hash(c)?,
            pending_sha256: match c.u8()? {
                0 => None,
                1 => Some(hash(c)?),
                _ => return Err(CodecError::NonCanonical),
            },
            maintenance_role_expires_at: InstantValue::read(c)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootEmergencyIntent {
    pub route: MetaScopeRoute,
    pub operation_id: Vec<u8>,
    pub root_genesis_sha256: [u8; 32],
    pub signed_manifest_sha256: [u8; 32],
    pub old_certificate: [u8; 32],
    pub old_enrollment_revision: u64,
    pub old_enrollment_sha256: [u8; 32],
    pub old_process_sha256: [u8; 32],
    pub old_anchor: Option<PreviousRootAnchor>,
    pub old_scope_role_sha256: Option<[u8; 32]>,
    pub transfer_sha256: [u8; 32],
    pub backup_transfer_sha256: [u8; 32],
    pub post_release: Option<PostReleaseEmergencyAuthorityCut>,
    pub new_administrator: RootActorEnrollment,
    pub not_before: InstantValue,
    pub absolute_deadline: InstantValue,
    pub lease_millis: i64,
}
fn hash(c: &mut Cursor<'_>) -> Result<[u8; 32], CodecError> {
    c.take(32)?.try_into().map_err(|_| CodecError::Truncated)
}
fn nonzero(values: &[[u8; 32]]) -> Result<(), CodecError> {
    if values.contains(&[0; 32]) {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}
impl RootEmergencyIntent {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        self.route.validate()?;
        opaque(&self.operation_id)?;
        self.not_before.validate()?;
        self.absolute_deadline.validate()?;
        nonzero(&[
            self.root_genesis_sha256,
            self.signed_manifest_sha256,
            self.old_certificate,
            self.old_enrollment_sha256,
            self.old_process_sha256,
            self.transfer_sha256,
            self.backup_transfer_sha256,
        ])?;
        let a = &self.new_administrator;
        if self.route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.old_enrollment_revision == 0
            || a.certificate_sha256 == self.old_certificate
            || a.role != RootActorRole::Administrator
            || !a.active
            || a.cluster_incarnation != self.route.cluster_incarnation
            || a.root_authority_epoch != self.route.authority_epoch
            || a.registry_authority_epoch != self.route.authority_epoch
            || a.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            || self.not_before >= self.absolute_deadline
            || self.not_before.nano % 1000 != 0
            || self.absolute_deadline.nano % 1000 != 0
            || !(1..=MAX_ROOT_RECOVERY_LEASE_MILLIS).contains(&self.lease_millis)
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = if self.post_release.is_some() {
            POST_RELEASE_DOMAIN.to_vec()
        } else {
            DOMAIN.to_vec()
        };
        self.route.append(&mut p)?;
        framed(&mut p, &self.operation_id)?;
        p.extend(self.root_genesis_sha256);
        p.extend(self.signed_manifest_sha256);
        p.extend(self.old_certificate);
        p.extend(self.old_enrollment_revision.to_be_bytes());
        p.extend(self.old_enrollment_sha256);
        p.extend(self.old_process_sha256);
        match &self.old_anchor {
            None => p.push(0),
            Some(v) => {
                if v.token <= 0 || v.version <= 0 {
                    return Err(CodecError::Bounds);
                }
                nonzero(&[v.anchor_sha256, v.owner_index_sha256])?;
                p.push(1);
                p.extend(v.token.to_be_bytes());
                p.extend(v.version.to_be_bytes());
                p.extend(v.anchor_sha256);
                p.extend(v.owner_index_sha256)
            }
        }
        match self.old_scope_role_sha256 {
            None => p.push(0),
            Some(v) => {
                nonzero(&[v])?;
                p.push(1);
                p.extend(v)
            }
        }
        p.extend(self.transfer_sha256);
        p.extend(self.backup_transfer_sha256);
        framed(&mut p, &a.encode(1)?)?;
        self.not_before.append(&mut p);
        self.absolute_deadline.append(&mut p);
        p.extend(self.lease_millis.to_be_bytes());
        if let Some(binding) = &self.post_release {
            if self.old_anchor.is_none()
                || self.old_scope_role_sha256.is_none()
                || binding.maintenance_role_expires_at <= self.not_before
            {
                return Err(CodecError::Inconsistent);
            }
            binding.append(&mut p)?;
        }
        if p.len() > MAX_EMERGENCY_BODY_BYTES {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode(p: &[u8]) -> Result<Self, CodecError> {
        if p.len() > MAX_EMERGENCY_BODY_BYTES {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let domain = c.take(DOMAIN.len())?;
        let post = if domain == DOMAIN {
            false
        } else if domain == POST_RELEASE_DOMAIN {
            true
        } else {
            return Err(CodecError::Schema);
        };
        let route = MetaScopeRoute::read(&mut c)?;
        let operation_id = read_frame(&mut c, 128)?;
        let root_genesis_sha256 = hash(&mut c)?;
        let signed_manifest_sha256 = hash(&mut c)?;
        let old_certificate = hash(&mut c)?;
        let old_enrollment_revision = c.u64()?;
        let old_enrollment_sha256 = hash(&mut c)?;
        let old_process_sha256 = hash(&mut c)?;
        let old_anchor = match c.u8()? {
            0 => None,
            1 => Some(PreviousRootAnchor {
                token: c.u64()? as i64,
                version: c.u64()? as i64,
                anchor_sha256: hash(&mut c)?,
                owner_index_sha256: hash(&mut c)?,
            }),
            _ => return Err(CodecError::NonCanonical),
        };
        let old_scope_role_sha256 = match c.u8()? {
            0 => None,
            1 => Some(hash(&mut c)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let transfer_sha256 = hash(&mut c)?;
        let backup_transfer_sha256 = hash(&mut c)?;
        let (revision, new_administrator) =
            RootActorEnrollment::decode(&read_frame(&mut c, 20 * 1024)?)?;
        if revision != 1 {
            return Err(CodecError::NonCanonical);
        }
        let not_before = InstantValue::read(&mut c)?;
        let absolute_deadline = InstantValue::read(&mut c)?;
        let lease_millis = c.u64()? as i64;
        let post_release = if post {
            Some(PostReleaseEmergencyAuthorityCut::read(&mut c)?)
        } else {
            None
        };
        let v = Self {
            route,
            operation_id,
            root_genesis_sha256,
            signed_manifest_sha256,
            old_certificate,
            old_enrollment_revision,
            old_enrollment_sha256,
            old_process_sha256,
            old_anchor,
            old_scope_role_sha256,
            transfer_sha256,
            backup_transfer_sha256,
            post_release,
            new_administrator,
            not_before,
            absolute_deadline,
            lease_millis,
        };
        c.finish()?;
        if v.canonical_bytes() != Ok(p.to_vec()) {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
    pub fn require_marker(
        &self,
        marker: &RootGenesisCommitment,
        observed: InstantValue,
    ) -> Result<(), CodecError> {
        self.canonical_bytes()?;
        observed.validate()?;
        if marker.ready.is_none()
            || marker.retention_released.is_some() != self.post_release.is_some()
            || marker.root_genesis_sha256 != self.root_genesis_sha256
            || marker.signed_manifest_sha256 != self.signed_manifest_sha256
            || observed.nano % 1000 != 0
            || observed < self.not_before
            || observed >= self.absolute_deadline
            || if let Some(v) = &self.post_release {
                v.maintenance_role_expires_at <= observed
                    || v.maintenance_role_expires_at
                        > crate::state::plus_millis(observed, self.lease_millis)?
            } else {
                false
            }
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
    /// The new root process has to present its enrolled TLS leaf. Actual Apply
    /// compares selected immutable preimages and authorized full Raft placement.
    pub fn require_old(
        &self,
        revision: u64,
        actor: &RootActorEnrollment,
        raw: &[u8],
        process_raw: &[u8],
    ) -> Result<(), CodecError> {
        if revision != self.old_enrollment_revision
            || (!actor.active && self.post_release.is_none())
            || actor.role != RootActorRole::Administrator
            || actor.certificate_sha256 != self.old_certificate
            || actor.cluster_incarnation != self.route.cluster_incarnation
            || actor.root_authority_epoch != self.route.authority_epoch
            || actor.registry_authority_epoch != self.route.authority_epoch
            || actor.allowed_scopes.as_slice() != [ROOT_DIRECTORY_SCOPE.to_vec()]
            || actor.process_incarnation == self.new_administrator.process_incarnation
            || <[u8; 32]>::from(Sha256::digest(raw)) != self.old_enrollment_sha256
            || <[u8; 32]>::from(Sha256::digest(process_raw)) != self.old_process_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn next_anchor(
        &self,
        old_admin: &RootActorEnrollment,
        current: Option<(&AnchorState, &[u8], OwnerIndex, &[u8])>,
        new_token: i64,
        observed: InstantValue,
    ) -> Result<AnchorState, CodecError> {
        let expires_at = crate::state::plus_millis(observed, self.lease_millis)?;
        let version = match (&self.old_anchor, current) {
            (None, None) => 1,
            (Some(expected), Some((a, raw, index, index_raw))) => {
                if a.anchor.execution_id != ROOT_RECOVERY_EXECUTION_ID
                    || a.anchor.owner_id != old_admin.logical_id
                    || a.anchor.owner_incarnation != old_admin.process_incarnation
                    || a.anchor.fencing_token != expected.token
                    || a.version != expected.version
                    || index.token != expected.token
                    || index.version != expected.version
                    || a.coordinator_work_token.is_some()
                    || a.quality_parent.is_some()
                    || a.recovery_drain_state != 0
                    || new_token <= expected.token
                    || <[u8; 32]>::from(Sha256::digest(raw)) != expected.anchor_sha256
                    || <[u8; 32]>::from(Sha256::digest(index_raw)) != expected.owner_index_sha256
                {
                    return Err(CodecError::Inconsistent);
                }
                a.version.checked_add(1).ok_or(CodecError::Bounds)?
            }
            _ => return Err(CodecError::Inconsistent),
        };
        let a = AnchorState {
            anchor: crate::command::AnchorReceipt {
                execution_id: ROOT_RECOVERY_EXECUTION_ID.into(),
                owner_id: self.new_administrator.logical_id.clone(),
                owner_incarnation: self.new_administrator.process_incarnation.clone(),
                fencing_token: new_token,
                acquired_at: observed,
                expires_at,
            },
            version,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: None,
            coordinator_work_token: None,
            coordinator_work_identity: None,
            coordinator_work_exited: false,
            quality_parent: None,
        };
        a.encode(1)?;
        Ok(a)
    }
}
/// Original exact signed bytes and detached signature. The sole trusted
/// committed operator pin is extracted from the selected physical marker.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootEmergencyCommand {
    pub canonical_body: Vec<u8>,
    pub operator_key: [u8; 32],
    pub signature: Vec<u8>,
    pub presented_certificate_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
}
impl RootEmergencyCommand {
    pub fn intent(&self) -> Result<RootEmergencyIntent, CodecError> {
        let intent = RootEmergencyIntent::decode(&self.canonical_body)?;
        self.observed_at.validate()?;
        if self.signature.len() != 64
            || self.operator_key == [0; 32]
            || self.presented_certificate_sha256 != intent.new_administrator.certificate_sha256
            || self.observed_at.nano % 1000 != 0
            || self.observed_at < intent.not_before
            || self.observed_at >= intent.absolute_deadline
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(intent)
    }
    #[cfg(feature = "bootstrap-signature")]
    pub fn verify(
        &self,
        marker: &RootGenesisCommitment,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<RootEmergencyIntent, CodecError> {
        let intent = self.intent()?;
        intent.require_marker(marker, self.observed_at)?;
        crate::root::bootstrap::verify_operator_signature(
            provider,
            &self.operator_key,
            marker.operator_signer_sha256,
            &self.canonical_body,
            &self.signature,
        )?;
        Ok(intent)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let mut p = Vec::new();
        framed(&mut p, &self.canonical_body)?;
        p.extend(self.operator_key);
        p.extend(&self.signature);
        p.extend(self.presented_certificate_sha256);
        self.observed_at.append(&mut p);
        crate::receipt::archive::retention::ArchiveAdmissionEvidence::append_optional(
            self.archive_evidence.as_ref(),
            &mut p,
            max,
        )?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(p: &[u8], activation: u64, max: usize) -> Result<Self, CodecError> {
        if activation != 1 || p.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            canonical_body: read_frame(&mut c, MAX_EMERGENCY_BODY_BYTES)?,
            operator_key: hash(&mut c)?,
            signature: c.take(64)?.to_vec(),
            presented_certificate_sha256: hash(&mut c)?,
            observed_at: InstantValue::read(&mut c)?,
            archive_evidence:
                crate::receipt::archive::retention::ArchiveAdmissionEvidence::read_optional(
                    &mut c, max,
                )?,
        };
        c.finish()?;
        if v.encode_payload(max)? != p {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::root::genesis::RootGenesisReadyMark;
    use crate::storage::PersistedLogId;
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn actor(c: u8, process: &str) -> RootActorEnrollment {
        RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: b"cluster".to_vec(),
            certificate_sha256: [c; 32],
            role: RootActorRole::Administrator,
            logical_id: "admin".into(),
            process_incarnation: process.into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        }
    }
    pub(crate) fn intent() -> RootEmergencyIntent {
        RootEmergencyIntent {
            route: MetaScopeRoute {
                cluster_incarnation: b"cluster".to_vec(),
                group_id: b"root".to_vec(),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: 1,
                authority_epoch: 1,
            },
            operation_id: b"recovery".to_vec(),
            root_genesis_sha256: [1; 32],
            signed_manifest_sha256: [2; 32],
            old_certificate: [3; 32],
            old_enrollment_revision: 1,
            old_enrollment_sha256: [4; 32],
            old_process_sha256: [5; 32],
            old_anchor: None,
            old_scope_role_sha256: None,
            transfer_sha256: [6; 32],
            backup_transfer_sha256: [7; 32],
            post_release: None,
            new_administrator: actor(8, "fresh"),
            not_before: t(100),
            absolute_deadline: t(105),
            lease_millis: 2000,
        }
    }
    pub(crate) fn marker() -> RootGenesisCommitment {
        RootGenesisCommitment {
            operator_signer_sha256: [9; 32],
            signed_manifest_sha256: [2; 32],
            root_genesis_sha256: [1; 32],
            initial_membership_sha256: [10; 32],
            unreleased_max_log_entries: 1024,
            unreleased_max_log_bytes: 1 << 24,
            committed_at: Some(PersistedLogId {
                term: 1,
                node_id: 1,
                index: 1,
            }),
            ready: Some(RootGenesisReadyMark {
                proof_sha256: [11; 32],
                ready_at: PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 2,
                },
            }),
            retention_released: None,
        }
    }
    #[test]
    fn signed_body_exact_identity_time_and_unknown_preimage() {
        let v = intent();
        let raw = v.canonical_bytes().unwrap();
        assert_eq!(RootEmergencyIntent::decode(&raw).unwrap(), v);
        let mut c = RootEmergencyCommand {
            canonical_body: raw.clone(),
            operator_key: [12; 32],
            signature: vec![13; 64],
            presented_certificate_sha256: v.new_administrator.certificate_sha256,
            observed_at: t(101),
            archive_evidence: None,
        };
        let p = c.encode_payload(65536).unwrap();
        assert_eq!(
            RootEmergencyCommand::decode_payload(&p, 1, 65536).unwrap(),
            c
        );
        assert!(RootEmergencyCommand::decode_payload(&p, 2, 65536).is_err());
        c.observed_at = t(105);
        assert!(c.encode_payload(65536).is_err());
        assert!(v.require_marker(&marker(), t(101)).is_ok());
        assert!(v.require_marker(&marker(), t(99)).is_err());
        let mut old = marker();
        old.root_genesis_sha256 = [99; 32];
        assert!(v.require_marker(&old, t(101)).is_err());
        let mut bad = v.clone();
        bad.new_administrator.certificate_sha256 = bad.old_certificate;
        assert!(bad.canonical_bytes().is_err());
        let mut changed = v.clone();
        changed.backup_transfer_sha256 = [99; 32];
        assert_ne!(changed.digest(), v.digest());
    }
    #[cfg(feature = "bootstrap-signature")]
    #[test]
    fn exact_signed_post_release_emergency_role_expiry_and_phase() {
        use crate::group::floor::advance::PriorRecoveryFloor;
        use aws_lc_rs::{
            rand::SystemRandom,
            signature::{Ed25519KeyPair, KeyPair},
        };
        let mut v = intent();
        let log = |index| PersistedLogId {
            term: 1,
            node_id: 1,
            index,
        };
        v.old_anchor = Some(PreviousRootAnchor {
            token: 1,
            version: 1,
            anchor_sha256: [9; 32],
            owner_index_sha256: [8; 32],
        });
        v.old_scope_role_sha256 = Some([7; 32]);
        v.post_release = Some(PostReleaseEmergencyAuthorityCut {
            prior_floor: PriorRecoveryFloor {
                floor: log(3),
                recorded_at: log(4),
                proof_sha256: [5; 32],
                state_sha256: [6; 32],
            },
            membership: log(1),
            group_sha256: [7; 32],
            scoped_transfer_roster_sha256: [8; 32],
            pending_sha256: Some([9; 32]),
            maintenance_role_expires_at: t(102),
        });
        let rng = SystemRandom::new();
        let key =
            Ed25519KeyPair::from_pkcs8(Ed25519KeyPair::generate_pkcs8(&rng).unwrap().as_ref())
                .unwrap();
        let operator_key: [u8; 32] = key.public_key().as_ref().try_into().unwrap();
        let mut marker = marker();
        marker.operator_signer_sha256 = Sha256::digest(operator_key).into();
        marker.retention_released = Some(crate::root::genesis::RootGenesisRetentionRelease {
            proof_sha256: [5; 32],
            released_at: log(4),
        });
        let raw = v.canonical_bytes().unwrap();
        let cmd = RootEmergencyCommand {
            canonical_body: raw.clone(),
            operator_key,
            signature: key.sign(&raw).as_ref().to_vec(),
            presented_certificate_sha256: v.new_administrator.certificate_sha256,
            observed_at: t(101),
            archive_evidence: None,
        };
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        assert_eq!(cmd.verify(&marker, &provider).unwrap(), v);
        let mut old = marker.clone();
        old.retention_released = None;
        assert!(cmd.verify(&old, &provider).is_err());
        let mut changed = cmd.clone();
        let mut wrong = v.clone();
        wrong
            .post_release
            .as_mut()
            .unwrap()
            .scoped_transfer_roster_sha256 = [1; 32];
        changed.canonical_body = wrong.canonical_bytes().unwrap();
        assert!(changed.verify(&marker, &provider).is_err());
        let mut wrong = v.clone();
        wrong
            .post_release
            .as_mut()
            .unwrap()
            .maintenance_role_expires_at = t(104);
        let raw = wrong.canonical_bytes().unwrap();
        changed.canonical_body = raw.clone();
        changed.signature = key.sign(&raw).as_ref().to_vec();
        assert!(changed.verify(&marker, &provider).is_err());
        let mut wrong = v.clone();
        wrong
            .post_release
            .as_mut()
            .unwrap()
            .maintenance_role_expires_at = t(100);
        assert!(wrong.canonical_bytes().is_err());
    }
    #[test]
    fn exact_original_anchor_preimage_and_global_new_fence() {
        let mut i = intent();
        let old = actor(3, "old");
        let initial = i.next_anchor(&old, None, 2, t(100)).unwrap();
        assert_eq!(initial.anchor.owner_incarnation, "fresh");
        assert_eq!(initial.anchor.fencing_token, 2);
        let mut previous = initial;
        previous.anchor.owner_incarnation = "old".into();
        previous.anchor.fencing_token = 7;
        previous.version = 5;
        let raw = previous.encode(10).unwrap();
        let index = OwnerIndex {
            token: 7,
            version: 5,
        };
        let index_raw = index.encode(10).unwrap();
        i.old_anchor = Some(PreviousRootAnchor {
            token: 7,
            version: 5,
            anchor_sha256: Sha256::digest(&raw).into(),
            owner_index_sha256: Sha256::digest(&index_raw).into(),
        });
        assert!(i.next_anchor(&old, None, 8, t(101)).is_err());
        assert!(i
            .next_anchor(&old, Some((&previous, &raw, index, &index_raw)), 7, t(101))
            .is_err());
        let next = i
            .next_anchor(&old, Some((&previous, &raw, index, &index_raw)), 12, t(101))
            .unwrap();
        assert_eq!(next.anchor.fencing_token, 12);
        assert_eq!(next.version, 6);
        assert_eq!(next.anchor.owner_incarnation, "fresh");
        assert!(i
            .next_anchor(
                &old,
                Some((&previous, b"wrong raw", index, &index_raw)),
                12,
                t(101)
            )
            .is_err());
    }
}
/// Durable exact shared receipt (not evidence of current lease or provider
/// state). Both old and new enrollment identities are closed by the signed
/// stable intent; unknown outcome resolution may not substitute either.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootEmergencyReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub previous_certificate: [u8; 32],
    pub new_certificate: [u8; 32],
    pub previous_enrollment_revision: u64,
    pub anchor: crate::command::AnchorReceipt,
    pub anchor_version: i64,
}
impl RootEmergencyReceipt {
    pub const MAX_PAYLOAD_BYTES: usize =
        crate::root::anchor::RootRecoveryAnchorReceipt::MAX_PAYLOAD_BYTES + 72;
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        nonzero(&[
            self.intent_sha256,
            self.previous_certificate,
            self.new_certificate,
        ])?;
        if self.previous_certificate == self.new_certificate
            || self.previous_enrollment_revision == 0
            || self.applied_revision <= self.previous_enrollment_revision
            || self.anchor.execution_id != ROOT_RECOVERY_EXECUTION_ID
            || self.anchor_version <= 0
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        p.extend(self.previous_certificate);
        p.extend(self.new_certificate);
        p.extend(self.previous_enrollment_revision.to_be_bytes());
        crate::state::append_anchor(&self.anchor, &mut p)?;
        p.extend(self.anchor_version.to_be_bytes());
        crate::storage::encode(
            crate::storage::Kind::RootEmergencyReceipt,
            self.applied_revision,
            crate::root::directory::FEATURE_ROOT_DIRECTORY,
            &p,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, features, p) = crate::storage::decode(
            crate::storage::Kind::RootEmergencyReceipt,
            bytes,
            crate::root::directory::FEATURE_ROOT_DIRECTORY,
            max,
        )?;
        if features != crate::root::directory::FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operation_id: read_frame(&mut c, 128)?,
            intent_sha256: hash(&mut c)?,
            absolute_deadline: InstantValue::read(&mut c)?,
            applied_revision: rev,
            previous_certificate: hash(&mut c)?,
            new_certificate: hash(&mut c)?,
            previous_enrollment_revision: c.u64()?,
            anchor: crate::state::read_anchor(&mut c)?,
            anchor_version: c.u64()? as i64,
        };
        c.finish()?;
        if v.encode(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
/// Exact committed reserve for one maximum legal root-only administrator
/// enrollment and permanent process index, including original physical keys.
pub fn actor_reserve_bytes(cluster: &[u8]) -> Result<u64, CodecError> {
    let actor = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: cluster.to_vec(),
        certificate_sha256: [1; 32],
        role: RootActorRole::Administrator,
        logical_id: "𐀀".repeat(128),
        process_incarnation: "𐀀".repeat(64),
        worker_admission_domain_id: None,
        root_authority_epoch: 1,
        registry_authority_epoch: 1,
        active: true,
        allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
    };
    let process = crate::root::directory::RootActorProcess::for_actor(&actor)?;
    let key = crate::root::directory::actor_enrollment_key(1, actor.certificate_sha256)?;
    let value = actor.encode(1)?;
    let process_key = process.key(1)?;
    let process_value = process.encode(1)?;
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .and_then(|v| v.checked_add(process_key.len()))
            .and_then(|v| v.checked_add(process_value.len()))
            .ok_or(CodecError::Bounds)?,
    )
    .map_err(|_| CodecError::Bounds)
}
pub fn receipt_reserve_bytes() -> Result<u64, CodecError> {
    let key = crate::state::receipt_key(1, ROOT_DIRECTORY_SCOPE, &[1; 128])?;
    let max = crate::storage::max_encoded_envelope_bytes(RootEmergencyReceipt::MAX_PAYLOAD_BYTES)?;
    u64::try_from(key.len().checked_add(max).ok_or(CodecError::Bounds)?)
        .map_err(|_| CodecError::Bounds)
}
pub fn preserves_emergency_directory(
    budget: &crate::root::directory::DirectoryBudget,
    cluster: &[u8],
) -> Result<bool, CodecError> {
    let reserve = actor_reserve_bytes(cluster)?;
    Ok(budget
        .actors
        .checked_add(1)
        .is_some_and(|v| v <= budget.max_actors)
        && budget
            .bytes
            .checked_add(budget.reserved_group_bytes)
            .and_then(|n| n.checked_add(reserve))
            .is_some_and(|v| v <= budget.max_bytes))
}
pub fn preserves_emergency_receipt(
    budget: &crate::state::ReceiptBudget,
) -> Result<bool, CodecError> {
    Ok(budget
        .used_count
        .checked_add(1)
        .is_some_and(|v| v <= budget.max_count)
        && budget
            .used_bytes
            .checked_add(receipt_reserve_bytes()?)
            .is_some_and(|v| v <= budget.max_bytes))
}
