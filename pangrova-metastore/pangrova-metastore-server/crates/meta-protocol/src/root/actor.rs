//! Exact root actor issuance/revocation. Stable operation identity and
//! original accepted clock are separate; no wire role grants authority.
use crate::{
    command::{framed, opaque, read_frame, InstantValue, MetaScopeRoute},
    receipt::archive::retention::ArchiveAdmissionEvidence,
    root::directory::{RootActorEnrollment, FEATURE_ROOT_DIRECTORY, ROOT_DIRECTORY_SCOPE},
    storage::{decode, encode, CodecError, Cursor, Kind},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RootActorChange {
    Enroll(RootActorEnrollment),
    Revoke {
        certificate: [u8; 32],
        expected_revision: u64,
    },
}
impl RootActorChange {
    pub fn target(&self) -> [u8; 32] {
        match self {
            Self::Enroll(e) => e.certificate_sha256,
            Self::Revoke { certificate, .. } => *certificate,
        }
    }
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Enroll(e) => {
                if !e.active {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                framed(p, &e.encode(1)?)?
            }
            Self::Revoke {
                certificate,
                expected_revision,
            } => {
                if *certificate == [0; 32] || *expected_revision == 0 {
                    return Err(CodecError::Bounds);
                }
                p.push(2);
                p.extend(certificate);
                p.extend(expected_revision.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => {
                let (rev, e) = RootActorEnrollment::decode(&read_frame(r, 20 * 1024)?)?;
                if rev != 1 || !e.active {
                    return Err(CodecError::NonCanonical);
                }
                Ok(Self::Enroll(e))
            }
            2 => Ok(Self::Revoke {
                certificate: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
                expected_revision: r.u64()?,
            }),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootActorIntent {
    pub operation_id: Vec<u8>,
    pub administrator_certificate: [u8; 32],
    pub administrator_revision: u64,
    pub absolute_deadline: InstantValue,
    pub change: RootActorChange,
}
impl RootActorIntent {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        if self.administrator_certificate == [0; 32]
            || self.administrator_revision == 0
            || self.change.target() == self.administrator_certificate
        {
            return Err(CodecError::Inconsistent);
        }
        framed(p, &self.operation_id)?;
        p.extend(self.administrator_certificate);
        p.extend(self.administrator_revision.to_be_bytes());
        self.absolute_deadline.append(p);
        self.change.append(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            operation_id: read_frame(r, 128)?,
            administrator_certificate: r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            administrator_revision: r.u64()?,
            absolute_deadline: InstantValue::read(r)?,
            change: RootActorChange::read(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        let mut p = b"PANGROVA-META-ROOT-ACTOR-INTENT-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootActorCommand {
    pub route: MetaScopeRoute,
    pub intent: RootActorIntent,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
    pub archive_evidence: Option<ArchiveAdmissionEvidence>,
}
impl RootActorCommand {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        self.observed_at.validate()?;
        if self.route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.activation_version == 0
            || self.observed_at.nano % 1000 != 0
            || self.observed_at >= self.intent.absolute_deadline
            || self.intent.digest()? != self.intent_sha256
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn encode_payload(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        self.validate()?;
        let mut p = Vec::new();
        self.route.append(&mut p)?;
        self.intent.append(&mut p)?;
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
            intent: RootActorIntent::read(&mut c)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            observed_at: InstantValue::read(&mut c)?,
            archive_evidence: ArchiveAdmissionEvidence::read_optional(&mut c, max)?,
            activation_version,
        };
        c.finish()?;
        v.validate()?;
        Ok(v)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootActorReceipt {
    pub operation_id: Vec<u8>,
    pub intent_sha256: [u8; 32],
    pub absolute_deadline: InstantValue,
    pub applied_revision: u64,
    pub certificate: [u8; 32],
    pub active: bool,
}
impl RootActorReceipt {
    pub fn encode(&self, max: usize) -> Result<Vec<u8>, CodecError> {
        opaque(&self.operation_id)?;
        self.absolute_deadline.validate()?;
        if self.applied_revision == 0
            || self.intent_sha256 == [0; 32]
            || self.certificate == [0; 32]
        {
            return Err(CodecError::Bounds);
        }
        let mut p = Vec::new();
        framed(&mut p, &self.operation_id)?;
        p.extend(self.intent_sha256);
        self.absolute_deadline.append(&mut p);
        p.extend(self.certificate);
        p.push(u8::from(self.active));
        encode(
            Kind::RootActorReceipt,
            self.applied_revision,
            FEATURE_ROOT_DIRECTORY,
            &p,
            max,
        )
    }
    pub fn decode(bytes: &[u8], max: usize) -> Result<Self, CodecError> {
        let (rev, features, p) =
            decode(Kind::RootActorReceipt, bytes, FEATURE_ROOT_DIRECTORY, max)?;
        if features != FEATURE_ROOT_DIRECTORY {
            return Err(CodecError::Feature);
        }
        let mut c = Cursor::new(p);
        let v = Self {
            operation_id: read_frame(&mut c, 128)?,
            intent_sha256: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            absolute_deadline: InstantValue::read(&mut c)?,
            applied_revision: rev,
            certificate: c.take(32)?.try_into().map_err(|_| CodecError::Truncated)?,
            active: match c.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
        };
        c.finish()?;
        if v.encode(max)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok(v)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RootActorRejection {
    PermissionDenied,
    StaleRoute,
    ClockRegression,
    Conflict,
    Capacity,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::TypedCommand,
        root::directory::RootActorRole,
        state::{decode_operation_receipt, operation_receipt_storage_bytes, OperationReceipt},
    };
    #[test]
    fn root_actor_change_scope_digest_and_receipt_are_single_contract() {
        let route = MetaScopeRoute {
            cluster_incarnation: b"c".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 1,
            authority_epoch: 1,
        };
        let target = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: b"c".to_vec(),
            certificate_sha256: [2; 32],
            role: RootActorRole::Coordinator,
            logical_id: "coordinator".into(),
            process_incarnation: "inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![
                b"scope".to_vec(),
                crate::coordinator::COORDINATOR_REGISTRY_SCOPE.to_vec(),
            ],
        };
        let intent = RootActorIntent {
            operation_id: b"op".to_vec(),
            administrator_certificate: [3; 32],
            administrator_revision: 1,
            absolute_deadline: InstantValue {
                epoch_second: 200,
                nano: 0,
            },
            change: RootActorChange::Enroll(target),
        };
        let c = RootActorCommand {
            route,
            intent_sha256: intent.digest().unwrap(),
            intent,
            observed_at: InstantValue {
                epoch_second: 100,
                nano: 0,
            },
            activation_version: 1,
            archive_evidence: None,
        };
        let cmd = TypedCommand::RootActor(c.clone());
        let bytes = cmd.encode_payload(65536).unwrap();
        assert_eq!(
            TypedCommand::decode_payload(&bytes, cmd.required_features(), 1, 65536).unwrap(),
            cmd
        );
        let mut other = c.clone();
        other.intent.administrator_certificate = other.intent.change.target();
        assert!(other.intent.digest().is_err());
        other = c.clone();
        other.route.scope_id = b"other".to_vec();
        assert!(other.validate().is_err());
        let r = OperationReceipt::RootActor(RootActorReceipt {
            operation_id: c.intent.operation_id.clone(),
            intent_sha256: c.intent_sha256,
            absolute_deadline: c.intent.absolute_deadline,
            applied_revision: 2,
            certificate: c.intent.change.target(),
            active: true,
        });
        let bytes = r.encode(65536).unwrap();
        assert_eq!(decode_operation_receipt(&bytes, 65536, 8).unwrap(), r);
        assert!(operation_receipt_storage_bytes(b"other", &r, 65536).is_err());
        assert!(operation_receipt_storage_bytes(ROOT_DIRECTORY_SCOPE, &r, 65536).is_ok());
    }
}
