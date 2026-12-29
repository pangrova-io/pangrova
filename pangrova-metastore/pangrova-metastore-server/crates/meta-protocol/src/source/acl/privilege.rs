// SPDX-License-Identifier: Apache-2.0
//! SQL privilege changes use a signed foreground DDL and one original query key.
use super::*;
use crate::{
    command::opaque,
    index::Hash,
    root::directory::RootActorRole,
    source::{
        publication::DdlExecutionOwner,
        session::{hash, require_hash, SqlOwner},
    },
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    Grant { option: bool },
    Revoke { option_only: bool, cascade: bool },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivilegeChange {
    pub operation: Operation,
    pub object_type: String,
    pub catalog: String,
    pub schema: Option<String>,
    pub object: Option<String>,
    pub privileges: Vec<String>,
    pub roles: Vec<String>,
}

fn name(s: &str) -> Result<(), CodecError> {
    if s == "*" || s.encode_utf16().count() > 255 {
        return Err(CodecError::Bounds);
    }
    string(&mut Vec::new(), s)
}

fn legal(kind: &str, privilege: &str) -> bool {
    if !PRIVILEGES.contains(&privilege) || privilege == "OWNER" {
        return false;
    }
    if privilege == "ALL" {
        return true;
    }
    match kind {
        "TABLE" => matches!(
            privilege,
            "SELECT"
                | "INSERT"
                | "UPDATE"
                | "DELETE"
                | "TRUNCATE"
                | "DROP"
                | "ALTER"
                | "RENAME_TABLE"
                | "SHOW_COLUMNS"
        ),
        "VOLUME" => matches!(privilege, "READ_VOLUME" | "WRITE_VOLUME" | "MANAGE_VOLUME"),
        "STAGE" => matches!(privilege, "USAGE_STAGE" | "READ_STAGE" | "WRITE_STAGE"),
        "STORAGE_PROFILE" => matches!(
            privilege,
            "MANAGE_STORAGE_PROFILE" | "VIEW_STORAGE_PROFILE" | "READ_STORAGE_PROFILE"
        ),
        "MODEL" => matches!(privilege, "USAGE_MODEL" | "MANAGE_MODEL"),
        "CATALOG" | "SCHEMA" => match privilege {
            "MANAGE_STORAGE_PROFILE"
            | "VIEW_STORAGE_PROFILE"
            | "READ_STORAGE_PROFILE"
            | "EXECUTE_QUERY"
            | "KILL_QUERY"
            | "VIEW_QUERY"
            | "SET_SESSION" => false,
            "CREATE_CATALOG" | "DROP_CATALOG" | "ALTER_CATALOG" => kind == "CATALOG",
            _ => true,
        },
        _ => false,
    }
}

impl PrivilegeChange {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        let shape = match self.object_type.as_str() {
            "CATALOG" | "MODEL" | "STORAGE_PROFILE" => (false, false),
            "SCHEMA" => (true, false),
            "TABLE" | "VOLUME" | "STAGE" => (true, true),
            _ => return Err(CodecError::Kind),
        };
        if shape != (self.schema.is_some(), self.object.is_some())
            || !(1..=256).contains(&self.roles.len().saturating_mul(self.privileges.len()))
            || self.privileges.iter().any(|v| !legal(&self.object_type, v))
        {
            return Err(CodecError::Inconsistent);
        }
        name(&self.catalog)?;
        for field in self.schema.iter().chain(&self.object).chain(&self.roles) {
            name(field)?;
        }
        match self.operation {
            Operation::Grant { option } => p.extend([1, u8::from(option)]),
            Operation::Revoke {
                option_only,
                cascade,
            } => p.extend([2, u8::from(option_only), u8::from(cascade)]),
        }
        string(p, &self.object_type)?;
        string(p, &self.catalog)?;
        option_text(p, &self.schema)?;
        option_text(p, &self.object)?;
        texts(p, &self.privileges, 256)?;
        texts(p, &self.roles, 256)
    }

    fn read(r: &mut Cursor<'_>, tag: u8) -> Result<Self, CodecError> {
        Ok(Self {
            operation: match tag {
                1 => Operation::Grant {
                    option: boolean(r)?,
                },
                2 => Operation::Revoke {
                    option_only: boolean(r)?,
                    cascade: boolean(r)?,
                },
                _ => return Err(CodecError::Kind),
            },
            object_type: read_string(r)?,
            catalog: read_string(r)?,
            schema: read_option_text(r)?,
            object: read_option_text(r)?,
            privileges: read_texts(r, 256)?,
            roles: read_texts(r, 256)?,
        })
    }

    pub fn exact(&self, g: &OriginalGrant) -> bool {
        g.object_type == self.object_type
            && g.catalog.as_ref() == Some(&self.catalog)
            && g.schema == self.schema
            && g.table == self.object
            && g.column.is_none()
    }

    fn covered(&self, g: &OriginalGrant) -> bool {
        let allowed = match self.object_type.as_str() {
            "SCHEMA" => matches!(g.object_type.as_str(), "SCHEMA" | "CATALOG"),
            "TABLE" | "VOLUME" | "STAGE" => {
                matches!(g.object_type.as_str(), "CATALOG" | "SCHEMA")
                    || g.object_type == self.object_type
            }
            _ => g.object_type == self.object_type,
        };
        let contains = |parent: Option<&str>, child: Option<&str>| {
            parent.is_none() || parent == Some("*") || parent == child
        };
        allowed
            && g.column.is_none()
            && contains(g.catalog.as_deref(), Some(&self.catalog))
            && contains(g.schema.as_deref(), self.schema.as_deref())
            && contains(g.table.as_deref(), self.object.as_deref())
    }

    /// Every requested privilege needs its own current support. Prefer ownership,
    /// then the earliest issued grant, independently of the direct role order.
    pub fn support(&self, acl: &CurrentAcl<'_>, principal: &str, tenant: &str) -> Option<Vec<u64>> {
        acl.require_active(principal, tenant).ok()?;
        if !matches!(self.object_type.as_str(), "STORAGE_PROFILE" | "MODEL")
            && !scopes::allowed(acl.tenant, &self.catalog, self.schema.as_deref())
        {
            return None;
        }
        self.privileges
            .iter()
            .map(|p| {
                acl.role_grants
                    .iter()
                    .flat_map(|r| &r.grants)
                    .filter(|g| {
                        self.covered(g)
                            && g.implies(p)
                            && (g.privilege == "OWNER" || g.with_grant_option)
                    })
                    .min_by_key(|g| (g.privilege != "OWNER", g.granted_at, g.id))
                    .map(|g| g.id)
            })
            .collect()
    }

    pub fn owned(&self, acl: &CurrentAcl<'_>) -> bool {
        acl.role_grants
            .iter()
            .flat_map(|r| &r.grants)
            .any(|g| g.privilege == "OWNER" && self.covered(g))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PrivilegeAction {
    Change(PrivilegeChange),
    Inspect(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivilegeIntent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub actor: SqlOwner,
    pub authorization_revision: u64,
    pub action: PrivilegeAction,
}

impl PrivilegeIntent {
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-PRIVILEGE-OP-V17\0".to_vec();
        let query = self.owner.execution_id.as_bytes();
        opaque(query)?;
        framed(&mut p, query)?;
        Ok(Sha256::digest(p).to_vec())
    }

    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-ORIGINAL-PRIVILEGE-DDL-V17\0".to_vec();
        self.append(&mut p)?;
        Ok(Sha256::digest(p).into())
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
        if self.actor.principal.encode_utf16().count() > 255
            || !(1..=i64::MAX as u64).contains(&self.authorization_revision)
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.authorization_revision.to_be_bytes());
        match &self.action {
            PrivilegeAction::Change(change) => change.append(p),
            PrivilegeAction::Inspect(id) => {
                p.push(3);
                string(p, id)
            }
        }
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            actor: SqlOwner::read(r)?,
            authorization_revision: r.u64()?,
            action: match r.u8()? {
                3 => PrivilegeAction::Inspect(read_string(r)?),
                tag => PrivilegeAction::Change(PrivilegeChange::read(r, tag)?),
            },
        })
    }

    pub(crate) fn matches_outcome(&self, v: &PrivilegeOutcome) -> bool {
        match &self.action {
            PrivilegeAction::Inspect(_) => {
                v.0.as_ref()
                    .is_none_or(|o| o.authorization_revision <= self.authorization_revision)
            }
            PrivilegeAction::Change(_) => v.0.as_ref().is_some_and(|o| {
                o.authorization_revision
                    == self
                        .authorization_revision
                        .saturating_add(u64::from(o.changed > 0))
            }),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivilegeRecord {
    pub authorization_revision: u64,
    pub changed: u32,
    pub recorded_at: InstantValue,
}
impl PrivilegeRecord {
    pub(super) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if !(1..=i64::MAX as u64).contains(&self.authorization_revision)
            || self.changed > i32::MAX as u32
        {
            return Err(CodecError::Bounds);
        }
        self.recorded_at.validate_micros()?;
        p.extend(self.authorization_revision.to_be_bytes());
        p.extend(self.changed.to_be_bytes());
        self.recorded_at.append(p);
        Ok(())
    }
    pub(super) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            authorization_revision: r.u64()?,
            changed: r.u32()?,
            recorded_at: InstantValue::read(r)?,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrivilegeOutcome(pub Option<PrivilegeRecord>);
impl PrivilegeOutcome {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        p.push(u8::from(self.0.is_some()));
        if let Some(v) = &self.0 {
            v.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self(if boolean(r)? {
            Some(PrivilegeRecord::read(r)?)
        } else {
            None
        }))
    }
}
