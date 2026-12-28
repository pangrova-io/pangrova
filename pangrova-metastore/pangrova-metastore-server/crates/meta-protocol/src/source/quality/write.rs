// SPDX-License-Identifier: Apache-2.0
//! A command binds the issuer's authenticated statement to one native table.
//! The operation key intentionally excludes the definition so a changed retry conflicts.
use super::{field, framed, positive, rule_name, string, QualityDefinition, QualityTarget};
use crate::{
    command::{opaque, InstantValue},
    index::Hash,
    root::directory::RootActorRole,
    source::{
        publication::DdlExecutionOwner,
        session::{hash, require_hash, SqlOwner},
    },
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QualityMutation {
    Create(QualityDefinition),
    Drop { name: String, rule_id: u64 },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub principal: String,
    pub authorization_revision: u64,
    pub target: QualityTarget,
    pub mutation: QualityMutation,
}

impl QualityIntent {
    pub fn subject(&self) -> SqlOwner {
        SqlOwner {
            tenant: self.target.tenant.clone(),
            principal: self.principal.clone(),
        }
    }

    pub fn number(&self) -> u8 {
        match self.mutation {
            QualityMutation::Create(_) => 1,
            QualityMutation::Drop { .. } => 2,
        }
    }

    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-QUALITY-RULE-OP-V17\0".to_vec();
        let query = self.owner.execution_id.as_bytes();
        opaque(query)?;
        framed(&mut bytes, query)?;
        bytes.push(self.number());
        Ok(Sha256::digest(bytes).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut bytes = b"PANGROVA-META-ORIGINAL-QUALITY-RULE-DDL-V17\0".to_vec();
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
        p.push(self.number());
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        p.extend(self.acceptance_sha256);
        field(&self.principal, 512)?;
        framed(p, self.principal.as_bytes())?;
        positive(self.authorization_revision)?;
        p.extend(self.authorization_revision.to_be_bytes());
        self.target.append(p)?;
        match &self.mutation {
            QualityMutation::Create(definition) => definition.append(p)?,
            QualityMutation::Drop { name, rule_id } => {
                rule_name(name)?;
                framed(p, name.as_bytes())?;
                positive(*rule_id)?;
                p.extend(rule_id.to_be_bytes());
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        let owner = DdlExecutionOwner::read(r)?;
        let acceptance_sha256 = hash(r)?;
        let principal = string(r, 1536)?;
        let authorization_revision = r.u64()?;
        let target = QualityTarget::read(r)?;
        let mutation = match action {
            1 => QualityMutation::Create(QualityDefinition::read(r)?),
            2 => QualityMutation::Drop {
                name: string(r, 1536)?,
                rule_id: r.u64()?,
            },
            _ => return Err(CodecError::Kind),
        };
        Ok(Self {
            owner,
            acceptance_sha256,
            principal,
            authorization_revision,
            target,
            mutation,
        })
    }

    pub(crate) fn matches_outcome(&self, outcome: &QualityOutcome) -> bool {
        outcome.action == self.number()
            && positive(outcome.rule_id).is_ok()
            && outcome.committed_at.validate_micros().is_ok()
            && match self.mutation {
                QualityMutation::Create(_) => true,
                QualityMutation::Drop { rule_id, .. } => rule_id == outcome.rule_id,
            }
    }
}

/// Creation consumes one source revision. A drop can only select an older rule.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityOutcome {
    pub action: u8,
    pub rule_id: u64,
    pub committed_at: InstantValue,
}

impl QualityOutcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>, applied: u64) -> Result<(), CodecError> {
        positive(applied)?;
        positive(self.rule_id)?;
        match self.action {
            1 if self.rule_id == applied => (),
            2 if self.rule_id < applied => (),
            _ => return Err(CodecError::Inconsistent),
        }
        self.committed_at.validate_micros()?;
        p.push(self.action);
        p.extend(self.rule_id.to_be_bytes());
        self.committed_at.append(p);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            action: r.u8()?,
            rule_id: r.u64()?,
            committed_at: InstantValue::read(r)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
        source::{
            publication::{
                hex, SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent, SourceOutcome,
            },
            quality::QualitySeverity,
        },
    };

    fn intent(mutation: QualityMutation) -> QualityIntent {
        QualityIntent {
            owner: DdlExecutionOwner {
                execution_id: "quality".into(),
                owner_id: "coord".into(),
                owner_incarnation: "inc".into(),
                fence: 3,
                coordinator_certificate_sha256: [0x19; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance_sha256: [0x21; 32],
            principal: "alice".into(),
            authorization_revision: 7,
            target: QualityTarget {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "inc-lake".into(),
                schema: "sales".into(),
                table: "orders".into(),
                table_uuid: 0x0123456789abcdef0123456789abcdefu128.to_be_bytes(),
            },
            mutation,
        }
    }

    #[test]
    fn issuer_and_source_match_java_original_quality_statements() {
        let deadline = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let create = QualityMutation::Create(QualityDefinition {
            name: "positive".into(),
            expression: "id > 0".into(),
            severity: QualitySeverity::Error,
            message: Some("positive id".into()),
            schedule: Some("0 0 1 * * ?".into()),
        });
        let drop = QualityMutation::Drop {
            name: "positive".into(),
            rule_id: 42,
        };
        for (mutation, op, statement, command) in [
            (
                create,
                "da54fefd1e11d7f8b15a21635dc28dbfce464f4b644da696c9c57116b06df102",
                "62d1213e7cb5eec66d7a83e90b7d029fa87ac4b40b75c806199e4b3d5a4510ce",
                "218de21a21a486be38eef0293ba230062f235d1d723e7bffaf516173db5a4087",
            ),
            (
                drop,
                "515dc275cad90e11351f6cb4470ff9576eccb614b92390b5eb0b11ed804debdc",
                "705568eeb8efb7a725160e6692169030c22bfc0d6367d5ae52900873dfbf7195",
                "db228543b1835ccd9b4993a765ea54acbc3589b4f0ad5c0fc10641fa8994f73f",
            ),
        ] {
            let original = intent(mutation);
            let operation = original.operation_id().unwrap();
            assert_eq!(hex(&operation.as_slice().try_into().unwrap()), op);
            assert_eq!(hex(&original.statement_sha256().unwrap()), statement);
            let mut stale = original.clone();
            stale.target.table_uuid[1] ^= 1;
            assert_eq!(operation, stale.operation_id().unwrap());
            assert_ne!(
                original.statement_sha256().unwrap(),
                stale.statement_sha256().unwrap()
            );
            let action = original.number();
            let source = SourceIntent::Quality(Box::new(original));
            let body = source.encode_body().unwrap();
            assert_eq!(SourceIntent::decode_body(44, &body).unwrap(), source);
            assert!(SourceIntent::decode_body(44, &body[..body.len() - 1]).is_err());
            let digest = |id: &[u8]| {
                SourceAuthorityCommand::intent_digest(
                    SECURITY_SOURCE_PUBLICATION_SCOPE,
                    id,
                    deadline,
                    &source,
                )
            };
            assert!(digest(&[1; 32]).is_err());
            let intent_sha256 = digest(&operation).unwrap();
            assert_eq!(hex(&intent_sha256), command);
            let mut receipt = SourceAuthorityReceipt {
                operation_id: operation,
                intent_sha256,
                absolute_deadline: deadline,
                applied_revision: if action == 1 { 42 } else { 43 },
                outcome: SourceOutcome::Quality(QualityOutcome {
                    action,
                    rule_id: 42,
                    committed_at: InstantValue {
                        epoch_second: 99,
                        nano: 0,
                    },
                }),
            };
            source.require_outcome(&receipt.outcome).unwrap();
            let raw = receipt.encode(4096).unwrap();
            assert_eq!(SourceAuthorityReceipt::decode(&raw, 4096).unwrap(), receipt);
            receipt.applied_revision -= 1;
            assert!(receipt.encode(4096).is_err());
        }
    }
}
