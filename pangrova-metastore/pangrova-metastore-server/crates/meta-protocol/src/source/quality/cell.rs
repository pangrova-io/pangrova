// SPDX-License-Identifier: Apache-2.0
//! Rule IDs are source log indexes. A DROP releases the name but leaves a compact,
//! non-executable ownership witness. Historical observations stay in Governance.
use super::{identifier, positive, rule_name, string, QualityDefinition, QualityTarget};
use crate::{
    command::{framed, InstantValue},
    index::Hash,
    managed::format::{ManagedFormat, ManagedFormatIdentity},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        acl::FEATURE_SOURCE_PUBLICATION,
        publication::SourceIdentity,
        session::{hash, id, require_hash},
    },
    state::generation_prefix,
    storage::{self, CodecError, Cursor, Kind},
};

const RULE: u8 = 1;
const NAME: u8 = 2;
const RETIRED: u8 = 3;
const OWNED: u8 = 4;
const TABLE: u8 = 5;
const RESULT: u8 = 6;
const EXECUTION: u8 = 7;
const LANCE_RULE: u8 = 8;
const LANCE_RETIRED: u8 = 9;
const PAIMON_RULE: u8 = 10;
const PAIMON_RETIRED: u8 = 11;
pub(super) const MAX_CELL: usize = 16 * 1024;
pub fn quality_result_key(generation: u64, event: &Hash) -> Result<Vec<u8>, CodecError> {
    require_hash(event)?;
    let mut key = prefix(generation, RESULT)?;
    key.extend(event);
    Ok(key)
}
pub fn quality_execution_key(generation: u64, execution_id: &str) -> Result<Vec<u8>, CodecError> {
    crate::command::opaque(execution_id.as_bytes())?;
    let mut key = prefix(generation, EXECUTION)?;
    framed(&mut key, execution_id.as_bytes())?;
    Ok(key)
}

fn prefix(generation: u64, kind: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = generation_prefix(generation)?;
    key.extend([65, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.push(kind);
    Ok(key)
}

pub fn quality_rules_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    prefix(generation, RULE)
}

fn by_id(generation: u64, kind: u8, rule_id: u64) -> Result<Vec<u8>, CodecError> {
    positive(rule_id)?;
    let mut key = prefix(generation, kind)?;
    key.extend(rule_id.to_be_bytes());
    Ok(key)
}

pub fn quality_rule_key(generation: u64, rule_id: u64) -> Result<Vec<u8>, CodecError> {
    by_id(generation, RULE, rule_id)
}

pub fn quality_retired_key(generation: u64, rule_id: u64) -> Result<Vec<u8>, CodecError> {
    by_id(generation, RETIRED, rule_id)
}

fn table_key(p: &mut Vec<u8>, tenant: &str, uuid: [u8; 16]) -> Result<(), CodecError> {
    identifier(tenant)?;
    if uuid == [0; 16] {
        return Err(CodecError::Bounds);
    }
    framed(p, tenant.as_bytes())?;
    p.extend(uuid);
    Ok(())
}

pub fn quality_table_prefix(
    generation: u64,
    tenant: &str,
    uuid: [u8; 16],
) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(generation, NAME)?;
    table_key(&mut key, tenant, uuid)?;
    Ok(key)
}

pub fn quality_name_key(
    generation: u64,
    tenant: &str,
    uuid: [u8; 16],
    name: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = quality_table_prefix(generation, tenant, uuid)?;
    rule_name(name)?;
    key.extend(name.as_bytes());
    Ok(key)
}

pub fn quality_owned_prefix(
    generation: u64,
    tenant: &str,
    uuid: [u8; 16],
    principal: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(generation, OWNED)?;
    table_key(&mut key, tenant, uuid)?;
    super::field(principal, 512)?;
    framed(&mut key, principal.as_bytes())?;
    Ok(key)
}

pub fn quality_table_key(
    generation: u64,
    tenant: &str,
    uuid: [u8; 16],
) -> Result<Vec<u8>, CodecError> {
    let mut key = prefix(generation, TABLE)?;
    table_key(&mut key, tenant, uuid)?;
    Ok(key)
}

/// The native UUID is globally unique in the managed namespace. A name may change.
/// The source catalog revision proves the original deployment even after retirement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityOwner {
    /// Lance uses an opaque native identity. Retain its original generation and root separately
    /// from the stable SQL UUID, including after a DROP has released the public rule name.
    pub lance: Option<Box<SourceIdentity>>,
    /// Original managed Paimon identity, independent of later native snapshot versions.
    pub paimon: Option<Box<ManagedFormatIdentity>>,
    pub rule_id: u64,
    pub tenant: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub table_uuid: [u8; 16],
    pub root_sha256: Hash,
}

impl QualityOwner {
    pub fn matches(&self, target: &QualityTarget) -> bool {
        self.tenant == target.tenant
            && self.catalog == target.catalog
            && self.catalog_incarnation == target.catalog_incarnation
            && self.table_uuid == target.table_uuid
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        positive(self.rule_id)?;
        p.extend(self.rule_id.to_be_bytes());
        table_key(p, &self.tenant, self.table_uuid)?;
        for name in [&self.catalog, &self.catalog_incarnation] {
            identifier(name)?;
            framed(p, name.as_bytes())?;
        }
        positive(self.catalog_revision)?;
        p.extend(self.catalog_revision.to_be_bytes());
        require_hash(&self.root_sha256)?;
        p.extend(self.root_sha256);
        if self.lance.is_some() && self.paimon.is_some() {
            return Err(CodecError::Inconsistent);
        }
        if let Some(source) = &self.lance {
            if source.table.tenant != self.tenant
                || source.table.catalog != self.catalog
                || source.deployment_incarnation != self.catalog_incarnation
                || source.deployment_revision != self.catalog_revision
                || source.table_uuid()? != self.table_uuid
                || source.table_root_sha256()? != self.root_sha256
            {
                return Err(CodecError::Inconsistent);
            }
            source.append(p)?;
        }
        if let Some(source) = &self.paimon {
            if source.table.tenant != self.tenant
                || source.table.catalog != self.catalog
                || source.deployment_incarnation != self.catalog_incarnation
                || source.deployment_revision != self.catalog_revision
                || source.table_uuid != self.table_uuid
                || source.stable_identity(ManagedFormat::Paimon)? != self.root_sha256
            {
                return Err(CodecError::Inconsistent);
            }
            source.append(p)?;
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>, lance: bool, paimon: bool) -> Result<Self, CodecError> {
        Ok(Self {
            rule_id: r.u64()?,
            tenant: string(r, 256)?,
            table_uuid: id(r)?,
            catalog: string(r, 256)?,
            catalog_incarnation: string(r, 256)?,
            catalog_revision: r.u64()?,
            root_sha256: hash(r)?,
            lance: if lance {
                Some(Box::new(SourceIdentity::read(r)?))
            } else {
                None
            },
            paimon: if paimon {
                Some(Box::new(ManagedFormatIdentity::read(r)?))
            } else {
                None
            },
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityRule {
    pub owner: QualityOwner,
    pub principal: String,
    pub definition: QualityDefinition,
    pub created_at: InstantValue,
}

impl QualityRule {
    pub fn indexes(&self) -> [QualityCell; 2] {
        [None, Some(self.principal.clone())].map(|principal| {
            QualityCell::Name(QualityName {
                rule_id: self.owner.rule_id,
                tenant: self.owner.tenant.clone(),
                table_uuid: self.owner.table_uuid,
                name: self.definition.name.clone(),
                principal,
            })
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityName {
    pub rule_id: u64,
    pub tenant: String,
    pub table_uuid: [u8; 16],
    pub name: String,
    /// None owns the unique tenant name. Some owns the caller listing entry.
    pub principal: Option<String>,
}

/// The latest committed CREATE or DROP on this table fences paginated readers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualityTableRevision {
    pub tenant: String,
    pub table_uuid: [u8; 16],
    pub rule_id: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QualityCell {
    Rule(Box<QualityRule>),
    Result(Box<super::QualityEvent>),
    Execution {
        execution_id: String,
        event_sha256: Hash,
    },
    Name(QualityName),
    Retired(QualityOwner),
    Table(QualityTableRevision),
}

impl QualityCell {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Result(v) => quality_result_key(generation, &v.request.event_sha256()?),
            Self::Execution { execution_id, .. } => quality_execution_key(generation, execution_id),
            Self::Rule(v) => quality_rule_key(generation, v.owner.rule_id),
            Self::Name(v) => {
                if let Some(principal) = &v.principal {
                    let mut key =
                        quality_owned_prefix(generation, &v.tenant, v.table_uuid, principal)?;
                    rule_name(&v.name)?;
                    key.extend(v.name.as_bytes());
                    Ok(key)
                } else {
                    quality_name_key(generation, &v.tenant, v.table_uuid, &v.name)
                }
            }
            Self::Table(v) => quality_table_key(generation, &v.tenant, v.table_uuid),
            Self::Retired(v) => quality_retired_key(generation, v.rule_id),
        }
    }

    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        positive(revision)?;
        let mut p = Vec::new();
        match self {
            Self::Result(v) => {
                p.push(RESULT);
                v.append(&mut p, revision)?;
            }
            Self::Execution {
                execution_id,
                event_sha256,
            } => {
                p.push(EXECUTION);
                crate::command::opaque(execution_id.as_bytes())?;
                framed(&mut p, execution_id.as_bytes())?;
                require_hash(event_sha256)?;
                p.extend(event_sha256);
            }
            Self::Rule(v) => {
                if revision != v.owner.rule_id {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if v.owner.lance.is_some() {
                    LANCE_RULE
                } else if v.owner.paimon.is_some() {
                    PAIMON_RULE
                } else {
                    RULE
                });
                v.owner.append(&mut p)?;
                super::field(&v.principal, 512)?;
                framed(&mut p, v.principal.as_bytes())?;
                v.definition.append(&mut p)?;
                v.created_at.validate_micros()?;
                v.created_at.append(&mut p);
            }
            Self::Name(v) => {
                if revision != v.rule_id {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if v.principal.is_some() { OWNED } else { NAME });
                table_key(&mut p, &v.tenant, v.table_uuid)?;
                rule_name(&v.name)?;
                framed(&mut p, v.name.as_bytes())?;
                if let Some(name) = &v.principal {
                    super::field(name, 512)?;
                    framed(&mut p, name.as_bytes())?;
                }
            }
            Self::Table(v) => {
                positive(v.rule_id)?;
                if v.rule_id > revision {
                    return Err(CodecError::Inconsistent);
                }
                p.push(TABLE);
                table_key(&mut p, &v.tenant, v.table_uuid)?;
                p.extend(v.rule_id.to_be_bytes());
            }
            Self::Retired(v) => {
                if revision <= v.rule_id {
                    return Err(CodecError::Inconsistent);
                }
                p.push(if v.lance.is_some() {
                    LANCE_RETIRED
                } else if v.paimon.is_some() {
                    PAIMON_RETIRED
                } else {
                    RETIRED
                });
                v.append(&mut p)?;
            }
        }
        storage::encode(
            Kind::SourceQuality,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &p,
            MAX_CELL,
        )
    }

    pub fn decode(raw: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, payload) = storage::decode(
            Kind::SourceQuality,
            raw,
            FEATURE_SOURCE_PUBLICATION,
            MAX_CELL,
        )?;
        if features != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(payload);
        let cell = match r.u8()? {
            RESULT => Self::Result(Box::new(super::QualityEvent::read(&mut r)?)),
            EXECUTION => Self::Execution {
                execution_id: string(&mut r, crate::command::MAX_ID_BYTES)?,
                event_sha256: hash(&mut r)?,
            },
            kind @ (RULE | LANCE_RULE | PAIMON_RULE) => Self::Rule(Box::new(QualityRule {
                owner: QualityOwner::read(&mut r, kind == LANCE_RULE, kind == PAIMON_RULE)?,
                principal: string(&mut r, 1536)?,
                definition: QualityDefinition::read(&mut r)?,
                created_at: InstantValue::read(&mut r)?,
            })),
            kind @ (NAME | OWNED) => Self::Name(QualityName {
                rule_id: revision,
                tenant: string(&mut r, 256)?,
                table_uuid: id(&mut r)?,
                name: string(&mut r, 1536)?,
                principal: if kind == OWNED {
                    Some(string(&mut r, 1536)?)
                } else {
                    None
                },
            }),
            TABLE => Self::Table(QualityTableRevision {
                tenant: string(&mut r, 256)?,
                table_uuid: id(&mut r)?,
                rule_id: r.u64()?,
            }),
            kind @ (RETIRED | LANCE_RETIRED | PAIMON_RETIRED) => {
                Self::Retired(QualityOwner::read(&mut r, kind == LANCE_RETIRED, kind == PAIMON_RETIRED)?)
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if cell.encode(revision)? != raw {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, cell))
    }
}

#[cfg(test)]
mod tests;
