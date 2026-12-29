// SPDX-License-Identifier: Apache-2.0
//! Authenticated GRANT/REVOKE TENANT. The stable key names one original
//! execution, so even an opposite action under the same key is a conflict.
use super::{
    publication::DdlExecutionOwner,
    session::{hash, require_hash, SqlOwner},
};
use crate::{
    command::{framed, opaque, read_frame, text},
    index::Hash,
    root::directory::RootActorRole,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipAction {
    Grant,
    Revoke,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MembershipIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub principal: String,
    pub action: MembershipAction,
}

fn revision(value: u64) -> Result<(), CodecError> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    Ok(())
}

impl MembershipIntent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-TENANT-MEMBERSHIP-OP-V17\0".to_vec();
        let query = self.owner.execution_id.as_bytes();
        opaque(query)?;
        framed(&mut bytes, query)?;
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-TENANT-MEMBERSHIP-DDL-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    pub(crate) fn transport_subject(&self) -> (RootActorRole, Hash, Option<u64>) {
        (
            RootActorRole::Coordinator,
            self.owner.coordinator_certificate_sha256,
            Some(self.owner.coordinator_enrollment_revision),
        )
    }

    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        self.actor.append(p)?;
        revision(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        text(&self.principal)?;
        if self.principal.contains('\0')
            || self.principal.encode_utf16().count() > 255
            || self.actor.tenant.encode_utf16().count() > 255
        {
            return Err(CodecError::Bounds);
        }
        framed(p, self.principal.as_bytes())?;
        p.push(match self.action {
            MembershipAction::Grant => 1,
            MembershipAction::Revoke => 2,
        });
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            principal: String::from_utf8(read_frame(r, 765)?).map_err(|_| CodecError::Utf8)?,
            action: match r.u8()? {
                1 => MembershipAction::Grant,
                2 => MembershipAction::Revoke,
                _ => return Err(CodecError::Kind),
            },
        })
    }

    pub fn matches_outcome(&self, outcome: &MembershipOutcome) -> bool {
        self.authorization_revision
            .checked_add(u64::from(outcome.changed))
            == Some(outcome.authorization_revision)
            && revision(outcome.authorization_revision).is_ok()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MembershipOutcome {
    pub changed: bool,
    pub authorization_revision: u64,
}

impl MembershipOutcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        revision(self.authorization_revision)?;
        p.push(u8::from(self.changed));
        p.extend(self.authorization_revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            changed: match r.u8()? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::NonCanonical),
            },
            authorization_revision: r.u64()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        source::publication::{hex, SourceAuthorityCommand, SourceIntent},
    };

    #[test]
    fn tenant_membership_matches_java_original_statement_and_command() {
        let mut intent = MembershipIntent {
            owner: DdlExecutionOwner {
                execution_id: "membership".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fence: 3,
                coordinator_certificate_sha256: [0x19; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance_sha256: [0x21; 32],
            actor: SqlOwner {
                tenant: "tenant".into(),
                principal: "alice".into(),
            },
            authorization_revision: 7,
            principal: "bob".into(),
            action: MembershipAction::Grant,
        };
        for (action, statement, command) in [
            (
                MembershipAction::Grant,
                "2218272144ac29ce5b2885f5f6893c2974cb44f84abd5c26f174836c73969b9a",
                "5a36c45f4ae283104c14319d4013199681c59844633542504e0214f2db9bfdb6",
            ),
            (
                MembershipAction::Revoke,
                "0a62ba710b03935f7acf525994e9498cd3f4bd26a6b7d64520ea9b67e6be05d0",
                "0e9b953e4dc29a7211cbbf4f6ec9086b8faa206297ed938bc815d4c919620532",
            ),
        ] {
            intent.action = action;
            let op = intent.operation_id().unwrap();
            assert_eq!(
                hex(&op.as_slice().try_into().unwrap()),
                "205d204bfa7a8cc364f108b53493bfce14176ec77798a0095f4dea633d4999f4"
            );
            assert_eq!(hex(&intent.statement_sha256().unwrap()), statement);
            let source = SourceIntent::TenantMembership(Box::new(intent.clone()));
            let mut body = source.encode_body().unwrap();
            assert_eq!(SourceIntent::decode_body(49, &body).unwrap(), source);
            *body.last_mut().unwrap() = 3;
            assert!(SourceIntent::decode_body(49, &body).is_err());
            let digest = |key: &[u8]| {
                SourceAuthorityCommand::intent_digest(
                    SECURITY_SOURCE_PUBLICATION_SCOPE,
                    key,
                    InstantValue {
                        epoch_second: 100,
                        nano: 0,
                    },
                    &source,
                )
            };
            assert_eq!(hex(&digest(&op).unwrap()), command);
            assert!(digest(&[1; 32]).is_err());
        }
    }
}
