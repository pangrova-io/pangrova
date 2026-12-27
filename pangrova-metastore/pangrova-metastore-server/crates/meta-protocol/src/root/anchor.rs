//! One bounded original ExecutionAnchor reserved for root recovery control.
//! No separate lease registry, no implicit expiry takeover, and no claim of
//! physical drain/UNKNOWN resolution from lease time alone.
use crate::{
    command::{framed, opaque, read_frame, AnchorReceipt, InstantValue, MetaScopeRoute},
    receipt::archive::retention::{ArchiveAdmissionEvidence, FEATURE_ARCHIVE},
    root::directory::{FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
    state::{self, AnchorState, OwnerIndex},
    storage::{decode, encode, CodecError, Cursor, Kind},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub const ROOT_RECOVERY_EXECUTION_ID: &str = "system/root-recovery/v1";
pub const MAX_ROOT_RECOVERY_LEASE_MILLIS: i64 = 300_000;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootRecoveryAnchorAction {
    Acquire,
    Renew { expected_token: i64 },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootRecoveryAnchorIntent {
    pub operation_id: Vec<u8>,
    pub administrator_certificate: [u8; 32],
    pub administrator_revision: u64,
    pub absolute_deadline: InstantValue,
    pub lease_millis: i64,
    pub action: RootRecoveryAnchorAction,
}
impl RootRecoveryAnchorIntent {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        if self.administrator_certificate == [0; 32]
            || self.administrator_revision == 0
            || !(1..=MAX_ROOT_RECOVERY_LEASE_MILLIS).contains(&self.lease_millis)
        {
            return Err(CodecError::Bounds);
        }
        framed(p, &self.operation_id)?;
        p.extend(self.administrator_certificate);
        p.extend(self.administrator_revision.to_be_bytes());
        self.absolute_deadline.append(p);
        p.extend(self.lease_millis.to_be_bytes());
        match self.action {
            RootRecoveryAnchorAction::Acquire => p.push(1),
            RootRecoveryAnchorAction::Renew { expected_token } => {
                if expected_token <= 0 {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                p.extend(expected_token.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read(c: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            operation_id: read_frame(c, 128)?,
            administrator_certificate: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            administrator_revision: c.u64()?,
            absolute_deadline: InstantValue::read(c)?,
            lease_millis: c.u64()? as i64,
            action: match c.u8()? {
                1 => RootRecoveryAnchorAction::Acquire,
                2 => RootRecoveryAnchorAction::Renew {
                    expected_token: c.u64()? as i64,
                },
                _ => return Err(CodecError::Kind),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-ROOT-RECOVERY-EXECUTION-ANCHOR-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootRecoveryAnchorCommand {
    pub route: MetaScopeRoute,
    pub canonical_intent: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl RootRecoveryAnchorCommand {
    pub const REQUIRED_FEATURES: u64 =
        FEATURE_ROOT_DIRECTORY | FEATURE_ARCHIVE | crate::command::FEATURE_RENEW_OWNED;
    pub fn from_intent(
        intent: &RootRecoveryAnchorIntent,
        route: MetaScopeRoute,
        observed_at: InstantValue,
        activation_version: u64,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
    ) -> Result<Self, CodecError> {
        let mut canonical_intent = Vec::new();
        intent.append(&mut canonical_intent)?;
        let c = Self {
            route,
            canonical_intent,
            intent_sha256: intent.digest()?,
            observed_at,
            activation_version,
            archive_evidence,
        };
        c.intent()?;
        Ok(c)
    }
    pub fn intent(&self) -> Result<RootRecoveryAnchorIntent, CodecError> {
        let mut c = Cursor::new(&self.canonical_intent);
        let v = RootRecoveryAnchorIntent::read(&mut c)?;
        c.finish()?;
        let mut exact = Vec::new();
        v.append(&mut exact)?;
        self.route.validate()?;
        self.observed_at.validate()?;
        if self.route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.observed_at >= v.absolute_deadline
            || exact != self.canonical_intent
            || v.digest()? != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.intent()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        framed(&mut p, &self.canonical_intent)?;
        p.extend(self.intent_sha256);
        self.observed_at.append(&mut p);
        ArchiveAdmissionEvidence::append_optional(self.archive_evidence.as_ref(), &mut p, max)?;
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        Ok(p)
    }
    pub fn decode_payload(
        p: &[u8],
        activation_version: u64,
        max: usize,
    ) -> Result<Self, CodecError> {
        if p.len() > max {
            return Err(CodecError::Bounds);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            route: MetaScopeRoute::read(&mut c)?,
            canonical_intent: read_frame(&mut c, 256)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            observed_at: InstantValue::read(&mut c)?,
            archive_evidence: ArchiveAdmissionEvidence::read_optional(&mut c, max)?,
            activation_version,
        };
        c.finish()?;
        v.intent()?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootRecoveryAnchorReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub anchor: AnchorReceipt,
    pub anchor_version: i64,
}
impl RootRecoveryAnchorReceipt {
    pub const MAX_PAYLOAD_BYTES: usize =
        2 + 128 + 32 + 12 + 2 + ROOT_RECOVERY_EXECUTION_ID.len() + 2 + 512 + 2 + 256 + 8 + 24 + 8;
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        if self.applied_revision == 0
            || self.intent_sha256 == [0; 32]
            || self.anchor.execution_id != ROOT_RECOVERY_EXECUTION_ID
            || self.anchor_version <= 0
        {
            return Err(CodecError::Inconsistent);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        state::append_anchor(&self.anchor, &mut p)?;
        p.extend(self.anchor_version.to_be_bytes());
        encode(
            Kind::RootRecoveryAnchorReceipt,
            self.applied_revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, f, p) = decode(
            Kind::RootRecoveryAnchorReceipt,
            bytes,
            FEATURE_ROOT_DIRECTORY,
            max,
        )?;
        if f != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operation_id: read_frame(&mut c, 128)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            absolute_deadline: InstantValue::read(&mut c)?,
            applied_revision: rev,
            anchor: state::read_anchor(&mut c)?,
            anchor_version: c.u64()? as i64,
        };
        c.finish()?;
        if v.encode(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
/// This is an original anchor lifecycle operation, not a separate anchor
/// format. Absence must have been proven at the selected storage key; a
/// previously acquired expired anchor is not an absent anchor.
pub fn plan(
    intent: &RootRecoveryAnchorIntent,
    owner: &str,
    incarnation: &str,
    observed: InstantValue,
    current: Option<&AnchorState>,
    index: Option<OwnerIndex>,
    allocated_token: Option<i64>,
) -> Result<Option<AnchorState>, CodecError> {
    intent.append(&mut Vec::new())?;
    let expiry = state::plus_millis(observed, intent.lease_millis)?;
    let next = match (intent.action, current, index) {
        (RootRecoveryAnchorAction::Acquire, None, None) => AnchorState {
            anchor: AnchorReceipt {
                execution_id: ROOT_RECOVERY_EXECUTION_ID.into(),
                owner_id: owner.into(),
                owner_incarnation: incarnation.into(),
                fencing_token: allocated_token
                    .filter(|v| *v > 0)
                    .ok_or(CodecError::Inconsistent)?,
                acquired_at: observed,
                expires_at: expiry,
            },
            version: 1,
            recovery_drain_state: 0,
            retired: false,
            query_tenant: None,
            coordinator_work_token: None,
            coordinator_work_identity: None,
            coordinator_work_exited: false,
            quality_parent: None,
        },
        (RootRecoveryAnchorAction::Renew { expected_token }, Some(old), Some(index)) => {
            if allocated_token.is_some() {
                return Err(CodecError::Inconsistent);
            }
            old.encode(1)?;
            if old.anchor.execution_id != ROOT_RECOVERY_EXECUTION_ID
                || old.anchor.owner_id != owner
                || old.anchor.owner_incarnation != incarnation
                || old.anchor.fencing_token != expected_token
                || index.token != expected_token
                || index.version != old.version
                || old.anchor.expires_at <= observed
                || old.anchor.acquired_at > observed
                || old.recovery_drain_state != 0
                || old.coordinator_work_token.is_some()
                || old.quality_parent.is_some()
            {
                return Ok(None);
            }
            let mut v = old.clone();
            v.anchor.expires_at = expiry;
            v.version = v.version.checked_add(1).ok_or(CodecError::Bounds)?;
            v
        }
        _ => return Ok(None),
    };
    next.encode(1)?;
    Ok(Some(next))
}
/// Signed group reserves exactly two worst-case original rows. No additional
/// execution ID can consume this reservation. Owner id/incarnation have the
/// original 128/64 Unicode scalar bounds (four UTF-8 bytes each).
pub fn root_anchor_capacity(generation: u64) -> Result<(u64, u64), CodecError> {
    let owner = "𐀀".repeat(128);
    let incarnation = "𐀀".repeat(64);
    let key = state::anchor_key(generation, ROOT_DIRECTORY_SCOPE, ROOT_RECOVERY_EXECUTION_ID)?;
    let index = state::owner_index_key(
        generation,
        ROOT_DIRECTORY_SCOPE,
        &owner,
        &incarnation,
        ROOT_RECOVERY_EXECUTION_ID,
    )?;
    let anchor = AnchorState {
        anchor: AnchorReceipt {
            execution_id: ROOT_RECOVERY_EXECUTION_ID.into(),
            owner_id: owner,
            owner_incarnation: incarnation,
            fencing_token: 1,
            acquired_at: InstantValue {
                epoch_second: 0,
                nano: 0,
            },
            expires_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
        },
        version: 1,
        recovery_drain_state: 0,
        retired: false,
        query_tenant: None,
        coordinator_work_token: None,
        coordinator_work_identity: None,
        coordinator_work_exited: false,
        quality_parent: None,
    };
    let bytes = key
        .len()
        .checked_add(index.len())
        .and_then(|v| v.checked_add(anchor.encode(1).ok()?.len()))
        .and_then(|v| {
            v.checked_add(
                OwnerIndex {
                    token: 1,
                    version: 1,
                }
                .encode(1)
                .ok()?
                .len(),
            )
        })
        .ok_or(CodecError::Bounds)?;
    Ok((2, u64::try_from(bytes).map_err(|_| CodecError::Bounds)?))
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::TypedCommand;
    fn t(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }
    fn route() -> MetaScopeRoute {
        MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 2,
            authority_epoch: 1,
        }
    }
    fn intent(action: RootRecoveryAnchorAction) -> RootRecoveryAnchorIntent {
        RootRecoveryAnchorIntent {
            operation_id: b"root-recovery".to_vec(),
            administrator_certificate: [2; 32],
            administrator_revision: 1,
            absolute_deadline: t(1000),
            lease_millis: 10000,
            action,
        }
    }
    #[test]
    fn original_root_anchor_one_exact_owner_never_expiry_takeover() {
        let i = intent(RootRecoveryAnchorAction::Acquire);
        let a = plan(&i, "admin", "inc", t(10), None, None, Some(1))
            .unwrap()
            .unwrap();
        assert_eq!(a.anchor.execution_id, ROOT_RECOVERY_EXECUTION_ID);
        assert_eq!(a.anchor.fencing_token, 1);
        let index = OwnerIndex {
            token: 1,
            version: 1,
        };
        assert_eq!(
            plan(&i, "admin", "inc", t(15), Some(&a), Some(index), Some(2)).unwrap(),
            None
        );
        assert_eq!(
            plan(&i, "new-admin", "new-inc", t(21), Some(&a), None, Some(2)).unwrap(),
            None
        );
        let renew = intent(RootRecoveryAnchorAction::Renew { expected_token: 1 });
        assert_eq!(
            plan(&renew, "admin", "inc", t(20), Some(&a), Some(index), None).unwrap(),
            None
        );
        assert_eq!(
            plan(&renew, "wrong", "inc", t(11), Some(&a), Some(index), None).unwrap(),
            None
        );
        assert_eq!(
            plan(
                &renew,
                "admin",
                "inc",
                t(11),
                Some(&a),
                Some(OwnerIndex {
                    token: 1,
                    version: 2
                }),
                None
            )
            .unwrap(),
            None
        );
        let b = plan(&renew, "admin", "inc", t(11), Some(&a), Some(index), None)
            .unwrap()
            .unwrap();
        assert_eq!(b.anchor.fencing_token, 1);
        assert_eq!(b.anchor.acquired_at, a.anchor.acquired_at);
        assert_eq!(b.anchor.expires_at, t(21));
        assert_eq!(b.version, 2);
    }
    #[test]
    fn root_recovery_anchor_shared_codec_and_reserved_capacity() {
        let i = intent(RootRecoveryAnchorAction::Acquire);
        let command = RootRecoveryAnchorCommand::from_intent(&i, route(), t(10), 1, None).unwrap();
        let outer = TypedCommand::RootRecoveryAnchor(command.clone());
        let bytes = outer.encode_payload(65536).unwrap();
        assert_eq!(&bytes[..2], &17u16.to_be_bytes());
        assert_eq!(
            TypedCommand::decode_payload(&bytes, outer.required_features(), 1, 65536).unwrap(),
            outer
        );
        assert!(TypedCommand::decode_payload(&bytes, FEATURE_ROOT_DIRECTORY, 1, 65536).is_err());
        let mut wrong = command;
        wrong.route.scope_id = b"foreign".to_vec();
        assert!(wrong.intent().is_err());
        let mut wrong = i.clone();
        wrong.lease_millis = MAX_ROOT_RECOVERY_LEASE_MILLIS + 1;
        assert!(wrong.digest().is_err());
        let a = plan(
            &i,
            &"𐀀".repeat(128),
            &"𐀀".repeat(64),
            t(10),
            None,
            None,
            Some(1),
        )
        .unwrap()
        .unwrap();
        let (count, bytes) = root_anchor_capacity(1).unwrap();
        assert_eq!(count, 2);
        let key = state::anchor_key(1, ROOT_DIRECTORY_SCOPE, ROOT_RECOVERY_EXECUTION_ID).unwrap();
        let k2 = state::owner_index_key(
            1,
            ROOT_DIRECTORY_SCOPE,
            &a.anchor.owner_id,
            &a.anchor.owner_incarnation,
            ROOT_RECOVERY_EXECUTION_ID,
        )
        .unwrap();
        assert_eq!(
            bytes,
            (key.len()
                + k2.len()
                + a.encode(1).unwrap().len()
                + OwnerIndex {
                    token: 1,
                    version: 1
                }
                .encode(1)
                .unwrap()
                .len()) as u64
        );
        let r = RootRecoveryAnchorReceipt {
            operation_id: vec![1; 128],
            intent_sha256: [3; 32],
            absolute_deadline: t(1000),
            applied_revision: 5,
            anchor: a.anchor,
            anchor_version: 1,
        };
        let value = r
            .encode(RootRecoveryAnchorReceipt::MAX_PAYLOAD_BYTES)
            .unwrap();
        assert_eq!(
            RootRecoveryAnchorReceipt::decode(&value, RootRecoveryAnchorReceipt::MAX_PAYLOAD_BYTES)
                .unwrap(),
            r
        );
        let shared = state::OperationReceipt::RootRecoveryAnchor(r);
        assert!(
            state::operation_receipt_storage_bytes(ROOT_DIRECTORY_SCOPE, &shared, 4096).is_ok()
        );
        assert!(state::operation_receipt_storage_bytes(b"foreign", &shared, 4096).is_err());
    }
    #[test]
    fn dedicated_backup_provider_enrollment_is_root_scope_only() {
        use crate::root::directory::{RootActorEnrollment, RootActorProcess, RootActorRole};
        let a = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: b"cluster".to_vec(),
            certificate_sha256: [8; 32],
            role: RootActorRole::BackupProvider,
            logical_id: "provider".into(),
            process_incarnation: "inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        };
        assert_eq!(
            RootActorEnrollment::decode(&a.encode(2).unwrap()).unwrap(),
            (2, a.clone())
        );
        let i = RootActorProcess::for_actor(&a).unwrap();
        assert_eq!(i.identity[0], 5);
        assert_eq!(
            RootActorProcess::decode(&i.encode(2).unwrap()).unwrap(),
            (2, i)
        );
        let mut wrong = a.clone();
        wrong.allowed_scopes.push(b"wrong".to_vec());
        assert!(wrong.encode(2).is_err());
        let mut wrong = a;
        wrong.registry_authority_epoch = 2;
        assert!(wrong.encode(2).is_err());
    }
}
