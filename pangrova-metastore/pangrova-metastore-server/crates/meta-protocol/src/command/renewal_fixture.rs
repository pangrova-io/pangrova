//! Standalone renewal commands shared by the state, snapshot and command tests.
//! Production renewals use ExecutionAction::RenewOwned in the execution owner protocol.

use super::{framed, opaque, text, InstantValue, MetaScopeRoute};
use crate::codec::CodecError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const INTENT_DOMAIN: &[u8] = b"PANGROVA-META-INTENT-V1\0RENEW_OWNED\0";

/// The fixture uses the whole-millisecond duration of ExecutionAnchorStore.renewOwned.
/// Owner spelling and the deadline are stable across route changes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RenewOwnedIntent {
    pub scope_id: Vec<u8>,
    pub operation_id: Vec<u8>,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub lease_millis: i64,
    pub absolute_deadline: InstantValue,
}
impl RenewOwnedIntent {
    pub(crate) fn validate(&self) -> Result<(), CodecError> {
        opaque(&self.scope_id)?;
        opaque(&self.operation_id)?;
        text(&self.owner_id)?;
        text(&self.owner_incarnation)?;
        self.absolute_deadline.validate()?;
        if self.lease_millis <= 0 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        framed(p, &self.scope_id)?;
        framed(p, &self.operation_id)?;
        framed(p, self.owner_id.as_bytes())?;
        framed(p, self.owner_incarnation.as_bytes())?;
        p.extend(self.lease_millis.to_be_bytes());
        self.absolute_deadline.append(p);
        Ok(())
    }
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        p.extend(INTENT_DOMAIN);
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn digest(&self) -> Result<[u8; 32], CodecError> {
        Ok(Sha256::digest(self.canonical_bytes()?).into())
    }
}

/// The accepted route and time are checked separately from the stable digest.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RenewOwnedCommand {
    pub archive_evidence: Option<crate::receipt::archive::retention::ArchiveAdmissionEvidence>,
    pub route: MetaScopeRoute,
    pub intent: RenewOwnedIntent,
    pub intent_sha256: [u8; 32],
    pub observed_at: InstantValue,
    pub activation_version: u64,
}
impl RenewOwnedCommand {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.route.validate()?;
        self.intent.validate()?;
        self.observed_at.validate()?;
        if self.route.scope_id != self.intent.scope_id
            || self.intent.digest()? != self.intent_sha256
            || self.activation_version == 0
            || self.observed_at >= self.intent.absolute_deadline
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RenewalRejection {
    StaleRoute,
    WrongOwner,
    ExpiredIntent,
    Capacity,
    Conflict,
}

pub(crate) fn fixture() -> RenewOwnedCommand {
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group-A".to_vec(),
        scope_id: b"original-atomic-owner-scope".to_vec(),
        owner_epoch: (1u64 << 63) + 1,
        directory_revision: 3,
        authority_epoch: 4,
    };
    let intent = RenewOwnedIntent {
        scope_id: route.scope_id.clone(),
        operation_id: b"op-a".to_vec(),
        owner_id: " coordinator-执行 ".into(),
        owner_incarnation: "inc-ß".into(),
        lease_millis: 30_000,
        absolute_deadline: InstantValue {
            epoch_second: 1798000000,
            nano: 500,
        },
    };
    RenewOwnedCommand {
        archive_evidence: None,
        intent_sha256: intent.digest().unwrap(),
        route,
        intent,
        observed_at: InstantValue {
            epoch_second: 1798000000,
            nano: 499,
        },
        activation_version: 1,
    }
}
