// SPDX-License-Identifier: Apache-2.0
//! Immutable Feature versions, one CAS publication head per name and one export per generation.
use crate::{
    command::{framed, read_frame, InstantValue},
    index::Hash,
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        generation::Submission,
        session::{hash, require_hash},
    },
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};
pub const TAG: u8 = 107;
const MAX_DOCUMENT: usize = 48 * 1024;

fn text(out: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    if s.trim().is_empty() || s.len() > 1024 || s == "*" || s.chars().any(char::is_control) {
        return Err(CodecError::Bounds);
    }
    framed(out, s.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Key {
    pub tenant: String,
    pub catalog: String,
    pub schema: String,
    pub name: String,
    pub version: u64,
    pub export: Option<String>,
}
impl Key {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for field in [&self.tenant, &self.catalog, &self.schema, &self.name] {
            text(p, field)?
        }
        if self.version > i64::MAX as u64 || (self.version == 0 && self.export.is_some()) {
            return Err(CodecError::Bounds);
        }
        p.extend(self.version.to_be_bytes());
        p.push(u8::from(self.export.is_some()));
        if let Some(g) = &self.export {
            text(p, g)?;
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            tenant: string(r)?,
            catalog: string(r)?,
            schema: string(r)?,
            name: string(r)?,
            version: r.u64()?,
            export: match r.u8()? {
                0 => None,
                1 => Some(string(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        let mut p = generation_prefix(g)?;
        p.extend([TAG, 1]);
        framed(&mut p, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
        self.append(&mut p)?;
        Ok(p)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Value {
    Definition {
        source: String,
        document: Vec<u8>,
    },
    Head {
        active: u64,
        epoch: u64,
    },
    Export {
        job: String,
        artifact: String,
        dependency: Hash,
        submission: Hash,
    },
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Row {
    pub id: Key,
    pub principal: String,
    pub at: InstantValue,
    pub value: Value,
}
impl Row {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        self.id.key(g)
    }
    pub fn canonical(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        self.append(&mut p)?;
        Ok(p)
    }
    pub fn definition(&self) -> Key {
        Key {
            version: match &self.value {
                Value::Head { active, .. } => *active,
                _ => self.id.version,
            },
            export: None,
            ..self.id.clone()
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(1);
        self.id.append(p)?;
        text(p, &self.principal)?;
        self.at.validate()?;
        self.at.append(p);
        match (&self.value, self.id.version, self.id.export.is_some()) {
            (Value::Definition { source, document }, 1.., false) => {
                if source.split('.').count() != 3
                    || source.split('.').any(|s| s.trim().is_empty() || s == "*")
                    || document.is_empty()
                    || document.len() > MAX_DOCUMENT
                {
                    return Err(CodecError::Bounds);
                }
                text(p, source)?;
                framed(p, document)?;
            }
            (Value::Head { active, epoch }, 0, false) => {
                for n in [*active, *epoch] {
                    if n == 0 || n > i64::MAX as u64 {
                        return Err(CodecError::Bounds);
                    }
                    p.extend(n.to_be_bytes());
                }
            }
            (
                Value::Export {
                    job,
                    artifact,
                    dependency,
                    submission,
                },
                1..,
                true,
            ) => {
                text(p, job)?;
                text(p, artifact)?;
                require_hash(dependency)?;
                p.extend(dependency);
                require_hash(submission)?;
                p.extend(submission);
            }
            _ => return Err(CodecError::Inconsistent),
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        if r.u8()? != 1 {
            return Err(CodecError::Kind);
        }
        let id = Key::read(r)?;
        let principal = string(r)?;
        let at = InstantValue::read(r)?;
        let value = if id.version == 0 {
            Value::Head {
                active: r.u64()?,
                epoch: r.u64()?,
            }
        } else if id.export.is_some() {
            Value::Export {
                job: string(r)?,
                artifact: string(r)?,
                dependency: hash(r)?,
                submission: hash(r)?,
            }
        } else {
            Value::Definition {
                source: string(r)?,
                document: read_frame(r, MAX_DOCUMENT)?,
            }
        };
        let row = Self {
            id,
            principal,
            at,
            value,
        };
        row.canonical()?;
        Ok(row)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Command {
    pub certificate: Hash,
    pub enrollment: u64,
    pub coordinator: String,
    pub incarnation: String,
    pub row: Row,
    pub build: Option<Box<Submission>>,
}
impl Command {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = b"PANGROVA-META-FEATURE-CATALOG-V17\0".to_vec();
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).to_vec())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        require_hash(&self.certificate)?;
        if self.enrollment == 0 || self.enrollment > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.certificate);
        p.extend(self.enrollment.to_be_bytes());
        text(p, &self.coordinator)?;
        text(p, &self.incarnation)?;
        self.row.append(p)?;
        match (&self.row.value, &self.build) {
            (
                Value::Export {
                    job,
                    artifact,
                    dependency,
                    submission,
                },
                Some(b),
            ) if b.tenant == self.row.id.tenant
                && b.principal == self.row.principal
                && b.job == *job
                && b.artifact == *artifact
                && b.dependency == *dependency
                && Some(&b.generation) == self.row.id.export.as_ref()
                && b.artifact_type == "TABULAR_EXPORT"
                && b.execution_kind == "EXPORT" =>
            {
                let start = p.len();
                b.append(p)?;
                if meta_common::digest::sha256(&p[start..]) != *submission {
                    return Err(CodecError::Inconsistent);
                }
                Ok(())
            }
            (Value::Head { .. } | Value::Definition { .. }, None) => Ok(()),
            _ => Err(CodecError::Inconsistent),
        }
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let certificate = hash(r)?;
        let enrollment = r.u64()?;
        let coordinator = string(r)?;
        let incarnation = string(r)?;
        let row = Row::read(r)?;
        let build = if row.id.export.is_some() {
            Some(Box::new(Submission::read(r)?))
        } else {
            None
        };
        Ok(Self {
            certificate,
            enrollment,
            coordinator,
            incarnation,
            row,
            build,
        })
    }
}
