//! Scoped original security cells for the first exact INSERT publication
//! and REVOKE TABLE INSERT tranche. No copied per-table ACL, generic KV,
//! detached authorization, protected service credentials or implicit grant.
//! All cells are owned by the one co-located security/publication scope.
use crate::{
    command::{framed, read_frame, text, InstantValue},
    storage::{self, CodecError, Cursor, Kind},
};
use std::collections::BTreeSet;

mod delegation;
pub use delegation::{Delegations, Override};
pub mod privilege;
mod read_members;
mod scopes;
pub(crate) mod table_read;
mod lance_protected;
pub use lance_protected::{BigintOperand, LanceProtectedPolicy};
mod ordinary_table;
pub use ordinary_table::{OrdinaryFirstWritePolicy, OrdinaryReadPolicy};
mod private_paimon;
pub use private_paimon::{PrivatePaimonCatalog, PrivatePaimonDatasetGrant, PrivatePaimonEnrollment};
pub use read_members::{IcebergReadMember, IcebergReadRole};
pub use scopes::ScopePrivileges;
pub use table_read::{GeneratedWritePolicy, IcebergReadPolicy, PaimonReadPolicy, PaimonRestrictedReadPolicy, ReadColumn};

pub const FEATURE_SOURCE_PUBLICATION: u64 = 256;
pub const MAX_ACL_CELL_BYTES: usize = 1024 * 1024;
const MAX_ROLE_ROSTER: usize = 4096;
const MAX_TEXT: usize = 1024;
const MAX_GRANT_CHILDREN: usize = 4096;
const MAX_CATALOGS: usize = 4096;

fn string(out: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.contains('\0') || s.len() > MAX_TEXT {
        return Err(CodecError::Bounds);
    }
    framed(out, s.as_bytes())
}
fn read_string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let s = String::from_utf8(read_frame(r, MAX_TEXT)?).map_err(|_| CodecError::Utf8)?;
    string(&mut Vec::new(), &s)?;
    Ok(s)
}
fn option_text(out: &mut Vec<u8>, s: &Option<String>) -> Result<(), CodecError> {
    match s {
        None => out.push(0),
        Some(s) => {
            out.push(1);
            string(out, s)?;
        }
    }
    Ok(())
}
fn read_option_text(r: &mut Cursor<'_>) -> Result<Option<String>, CodecError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(read_string(r)?)),
        _ => Err(CodecError::NonCanonical),
    }
}
fn texts(out: &mut Vec<u8>, values: &[String], max: usize) -> Result<(), CodecError> {
    if values.len() > max
        || values
            .windows(2)
            .any(|w| w[0].as_bytes() >= w[1].as_bytes())
    {
        return Err(CodecError::Bounds);
    }
    out.extend((values.len() as u16).to_be_bytes());
    for s in values {
        string(out, s)?;
    }
    Ok(())
}
fn read_texts(r: &mut Cursor<'_>, max: usize) -> Result<Vec<String>, CodecError> {
    let n = r.u16()? as usize;
    if n > max {
        return Err(CodecError::Bounds);
    }
    let mut values = Vec::with_capacity(n);
    for _ in 0..n {
        values.push(read_string(r)?);
    }
    texts(&mut Vec::new(), &values, max)?;
    Ok(values)
}
fn boolean(r: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::NonCanonical),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableIdentity {
    pub tenant: String,
    pub catalog: String,
    pub schema: String,
    pub table: String,
}
impl TableIdentity {
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        for v in [&self.tenant, &self.catalog, &self.schema, &self.table] {
            string(p, v)?;
            if v == "*" {
                return Err(CodecError::NonCanonical);
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            tenant: read_string(r)?,
            catalog: read_string(r)?,
            schema: read_string(r)?,
            table: read_string(r)?,
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
}

/// One signed admission policy. Each field is present even when zero, and
/// every value must fit its nonnegative Java int or long representation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TenantQueryLimits {
    pub max_concurrent_queries: u32,
    pub max_queued_queries: u32,
    pub max_daily_query_count: u64,
    pub max_daily_scan_bytes: u64,
}

impl TenantQueryLimits {
    fn validate(self) -> Result<(), CodecError> {
        if self.max_concurrent_queries > i32::MAX as u32
            || self.max_queued_queries > i32::MAX as u32
            || self.max_daily_query_count > i64::MAX as u64
            || self.max_daily_scan_bytes > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    fn append(self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        p.extend(self.max_concurrent_queries.to_be_bytes());
        p.extend(self.max_queued_queries.to_be_bytes());
        p.extend(self.max_daily_query_count.to_be_bytes());
        p.extend(self.max_daily_scan_bytes.to_be_bytes());
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let limits = Self {
            max_concurrent_queries: r.u32()?,
            max_queued_queries: r.u32()?,
            max_daily_query_count: r.u64()?,
            max_daily_scan_bytes: r.u64()?,
        };
        limits.validate()?;
        Ok(limits)
    }
}

/// Tenant namespace and membership are separate authoritative cells; neither
/// active tenant existence nor current membership alone implies a grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenantAuthority {
    pub tenant: String,
    pub active: bool,
    pub allowed_catalogs: Vec<String>,
    pub allowed_schemas: Vec<String>,
    pub query_limits: TenantQueryLimits,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenantMembership {
    pub tenant: String,
    pub principal: String,
    pub role: String,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectRoleAssignments {
    pub principal: String,
    pub roles: Vec<String>,
}

/// The original exact privilege/object-type names retained; no collapse of
/// another privilege into INSERT. Unrecognized future values fail closed.
const PRIVILEGES: &[&str] = &[
    "OWNER",
    "ALL",
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "DROP",
    "ALTER",
    "CREATE_TABLE",
    "CREATE_VIEW",
    "DROP_SCHEMA",
    "CREATE_SCHEMA",
    "ALTER_SCHEMA",
    "CREATE_CATALOG",
    "DROP_CATALOG",
    "ALTER_CATALOG",
    "MANAGE_STORAGE_PROFILE",
    "VIEW_STORAGE_PROFILE",
    "READ_STORAGE_PROFILE",
    "CREATE_VOLUME",
    "CREATE_EXTERNAL_VOLUME",
    "READ_VOLUME",
    "WRITE_VOLUME",
    "MANAGE_VOLUME",
    "CREATE_STAGE",
    "USAGE_STAGE",
    "READ_STAGE",
    "WRITE_STAGE",
    "USAGE_MODEL",
    "MANAGE_MODEL",
    "RENAME_TABLE",
    "SHOW_SCHEMAS",
    "SHOW_TABLES",
    "SHOW_COLUMNS",
    "EXECUTE_QUERY",
    "KILL_QUERY",
    "VIEW_QUERY",
    "SET_SESSION",
];
const OBJECT_TYPES: &[&str] = &[
    "CATALOG",
    "SCHEMA",
    "TABLE",
    "STORAGE_PROFILE",
    "MODEL",
    "VOLUME",
    "STAGE",
];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalGrant {
    pub id: u64,
    pub privilege: String,
    pub object_type: String,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub table: Option<String>,
    pub column: Option<String>,
    pub with_grant_option: bool,
    pub cascade_revoke: bool,
    pub granted_by: Option<String>,
    pub granted_at: InstantValue,
    pub parent_grant_id: Option<u64>,
}
impl OriginalGrant {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.id == 0
            || self.id > i64::MAX as u64
            || !PRIVILEGES.contains(&self.privilege.as_str())
            || !OBJECT_TYPES.contains(&self.object_type.as_str())
            || self.parent_grant_id.is_some_and(|n| n == 0 || n >= self.id)
        {
            return Err(CodecError::Inconsistent);
        }
        p.extend(self.id.to_be_bytes());
        string(p, &self.privilege)?;
        string(p, &self.object_type)?;
        for s in [&self.catalog, &self.schema, &self.table, &self.column] {
            option_text(p, s)?;
        }
        p.push(u8::from(self.with_grant_option));
        p.push(u8::from(self.cascade_revoke));
        option_text(p, &self.granted_by)?;
        self.granted_at.validate()?;
        self.granted_at.append(p);
        match self.parent_grant_id {
            None => p.push(0),
            Some(id) => {
                p.push(1);
                p.extend(id.to_be_bytes());
            }
        }
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            id: r.u64()?,
            privilege: read_string(r)?,
            object_type: read_string(r)?,
            catalog: read_option_text(r)?,
            schema: read_option_text(r)?,
            table: read_option_text(r)?,
            column: read_option_text(r)?,
            with_grant_option: boolean(r)?,
            cascade_revoke: boolean(r)?,
            granted_by: read_option_text(r)?,
            granted_at: InstantValue::read(r)?,
            parent_grant_id: match r.u8()? {
                0 => None,
                1 => Some(r.u64()?),
                _ => return Err(CodecError::NonCanonical),
            },
        };
        v.append(&mut Vec::new())?;
        Ok(v)
    }
    fn implies_insert(&self) -> bool {
        matches!(self.privilege.as_str(), "INSERT" | "ALL" | "OWNER")
    }
    fn implies(&self, required: &str) -> bool {
        PRIVILEGES.contains(&required)
            && (self.privilege == required
                || self.privilege == "OWNER"
                || (self.privilege == "ALL" && required != "OWNER"))
    }
    fn column_scoped(&self) -> bool {
        self.column.as_deref().is_some_and(|c| c != "*")
    }
    fn namespace_grant(&self) -> bool {
        !self.column_scoped() && matches!(self.object_type.as_str(), "CATALOG" | "SCHEMA" | "TABLE")
    }
    fn covers_scope(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
        table: Option<&str>,
    ) -> bool {
        // Original PrivilegeGrant.coversTable for known registered catalog,
        // schema or table object types; no storage profile, model, Volume or Stage coverage.
        self.namespace_grant()
            && matches_scope(&self.catalog, catalog)
            && matches_scope(&self.schema, schema)
            && matches_scope(&self.table, table)
    }
    fn covers_file_space(
        &self,
        object: FileAclObject,
        catalog: &str,
        schema: &str,
        name: Option<&str>,
    ) -> bool {
        if self.column_scoped() || self.object_type == "STORAGE_PROFILE" {
            return false;
        }
        let is_file_space = self.object_type == object.name();
        let is_namespace = matches!(self.object_type.as_str(), "CATALOG" | "SCHEMA");
        if !is_file_space && !is_namespace {
            return false;
        }
        matches_scope(&self.catalog, Some(catalog))
            && matches_scope(&self.schema, Some(schema))
            && matches_scope(&self.table, name)
    }
    fn covers_storage_profile(&self, name: &str) -> bool {
        self.object_type == "STORAGE_PROFILE"
            && !self.column_scoped()
            && self
                .catalog
                .as_deref()
                .is_some_and(|p| p == "*" || p == name)
            && self.schema.is_none()
            && self.table.is_none()
            && self.column.is_none()
    }
    fn covers_table(&self, t: &TableIdentity) -> bool {
        self.covers_scope(Some(&t.catalog), Some(&t.schema), Some(&t.table))
    }
    fn exact_revoke_target(&self, t: &TableIdentity) -> bool {
        self.privilege == "INSERT"
            && self.object_type == "TABLE"
            && self.catalog.as_deref() == Some(&t.catalog)
            && self.schema.as_deref() == Some(&t.schema)
            && self.table.as_deref() == Some(&t.table)
            && self.column.is_none()
    }
}
fn matches_wild(pattern: &Option<String>, value: &str) -> bool {
    pattern.as_deref().is_none_or(|p| p == "*" || p == value)
}
fn matches_scope(pattern: &Option<String>, value: Option<&str>) -> bool {
    match (pattern.as_deref(), value) {
        (None, _) | (Some("*"), _) => true,
        (Some(p), Some(v)) => p == v,
        (Some(_), None) => false,
    }
}
/// Canonical complete current original grant roster of this existing role.
/// Its empty roster is explicit; a missing role is not evidence of emptiness.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RoleGrants {
    pub role: String,
    pub grants: Vec<OriginalGrant>,
}
impl RoleGrants {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        string(p, &self.role)?;
        if self.grants.len() > MAX_ROLE_ROSTER || self.grants.windows(2).any(|w| w[0].id >= w[1].id)
        {
            return Err(CodecError::Bounds);
        }
        p.extend((self.grants.len() as u16).to_be_bytes());
        for g in &self.grants {
            g.append(p)?;
        }
        Ok(())
    }
}
/// Complete original direct child grant index. A missing record is UNKNOWN,
/// never evidence permitting a RESTRICT revoke.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GrantChildren {
    pub parent: u64,
    pub children: Vec<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AclCell {
    Tenant(TenantAuthority),
    Membership(TenantMembership),
    DirectRoles(DirectRoleAssignments),
    RoleGrants(RoleGrants),
    GrantChildren(GrantChildren),
    Delegations(Delegations),
    GrantLocation {
        id: u64,
        tenant: String,
        role: String,
    },
    PrivilegeRecord {
        tenant: String,
        principal: String,
        request: String,
        record: privilege::PrivilegeRecord,
    },
    AuthorizationRevision(u64),
    PaimonRead(Box<PaimonReadPolicy>),
    PaimonRestrictedRead(Box<PaimonRestrictedReadPolicy>),
    IcebergRead(Box<IcebergReadPolicy>),
    GeneratedWrite(Box<GeneratedWritePolicy>),
    LanceProtectedRead(Box<LanceProtectedPolicy>),
    OrdinaryFirstWrite(Box<OrdinaryFirstWritePolicy>),
    OrdinaryRead(Box<OrdinaryReadPolicy>),
    PrivatePaimon(Box<PrivatePaimonEnrollment>),
    PrivatePaimonCatalog(Box<PrivatePaimonCatalog>),
}
impl AclCell {
    fn payload(&self) -> Result<Vec<u8>, CodecError> {
        let mut p = Vec::new();
        match self {
            Self::Tenant(t) => {
                p.push(1);
                string(&mut p, &t.tenant)?;
                p.push(u8::from(t.active));
                texts(&mut p, &t.allowed_catalogs, MAX_CATALOGS)?;
                texts(&mut p, &t.allowed_schemas, MAX_CATALOGS)?;
                t.query_limits.append(&mut p)?;
            }
            Self::Membership(m) => {
                p.push(2);
                string(&mut p, &m.tenant)?;
                string(&mut p, &m.principal)?;
                string(&mut p, &m.role)?;
            }
            Self::DirectRoles(a) => {
                p.push(3);
                string(&mut p, &a.principal)?;
                texts(&mut p, &a.roles, MAX_ROLE_ROSTER)?;
            }
            Self::RoleGrants(g) => {
                p.push(4);
                g.append(&mut p)?;
            }
            Self::LanceProtectedRead(policy) => { p.push(16); policy.append(&mut p)?; }
            Self::PrivatePaimonCatalog(policy) => { p.push(15); policy.append(&mut p)?; }
            Self::PrivatePaimon(policy) => { p.push(14); policy.append(&mut p)?; }
            Self::OrdinaryFirstWrite(policy) => { p.push(13); policy.append(&mut p)?; }
            Self::OrdinaryRead(policy) => { p.push(18); policy.append(&mut p)?; }
            Self::GeneratedWrite(policy) => {
                p.push(11);
                policy.append(&mut p)?;
            }
            Self::PaimonRead(policy) => {
                p.push(12);
                policy.append(&mut p)?;
            }
            Self::PaimonRestrictedRead(policy) => {
                p.push(17);
                policy.append(&mut p)?;
            }
            Self::IcebergRead(policy) => {
                p.push(7);
                policy.append(&mut p)?;
            }
            Self::Delegations(row) => {
                p.push(8);
                row.append(&mut p)?;
            }
            Self::GrantLocation { id, tenant, role } => {
                if !(1..=i64::MAX as u64).contains(id) {
                    return Err(CodecError::Bounds);
                }
                p.push(9);
                p.extend(id.to_be_bytes());
                string(&mut p, tenant)?;
                string(&mut p, role)?;
            }
            Self::PrivilegeRecord {
                tenant,
                principal,
                request,
                record,
            } => {
                p.push(10);
                string(&mut p, tenant)?;
                string(&mut p, principal)?;
                string(&mut p, request)?;
                record.append(&mut p)?;
            }
            Self::AuthorizationRevision(rev) => {
                if *rev == 0 || *rev > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                p.push(6);
                p.extend(rev.to_be_bytes());
            }
            Self::GrantChildren(c) => {
                if c.parent == 0
                    || c.parent > i64::MAX as u64
                    || c.children.len() > MAX_GRANT_CHILDREN
                    || c.children
                        .iter()
                        .any(|n| *n <= c.parent || *n > i64::MAX as u64)
                    || c.children.windows(2).any(|w| w[0] >= w[1])
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(5);
                p.extend(c.parent.to_be_bytes());
                p.extend((c.children.len() as u16).to_be_bytes());
                for n in &c.children {
                    p.extend(n.to_be_bytes());
                }
            }
        }
        Ok(p)
    }
    pub fn encode(&self, revision: u64) -> Result<Vec<u8>, CodecError> {
        if revision == 0 {
            return Err(CodecError::Bounds);
        }
        storage::encode(
            Kind::SourceAcl,
            revision,
            FEATURE_SOURCE_PUBLICATION,
            &self.payload()?,
            MAX_ACL_CELL_BYTES,
        )
    }
    pub fn decode(bytes: &[u8]) -> Result<(u64, Self), CodecError> {
        let (revision, features, p) = storage::decode(
            Kind::SourceAcl,
            bytes,
            FEATURE_SOURCE_PUBLICATION,
            MAX_ACL_CELL_BYTES,
        )?;
        if features != FEATURE_SOURCE_PUBLICATION {
            return Err(CodecError::Feature);
        }
        let mut r = Cursor::new(p);
        let v = match r.u8()? {
            1 => Self::Tenant(TenantAuthority {
                tenant: read_string(&mut r)?,
                active: boolean(&mut r)?,
                allowed_catalogs: read_texts(&mut r, MAX_CATALOGS)?,
                allowed_schemas: read_texts(&mut r, MAX_CATALOGS)?,
                query_limits: TenantQueryLimits::read(&mut r)?,
            }),
            2 => Self::Membership(TenantMembership {
                tenant: read_string(&mut r)?,
                principal: read_string(&mut r)?,
                role: read_string(&mut r)?,
            }),
            3 => Self::DirectRoles(DirectRoleAssignments {
                principal: read_string(&mut r)?,
                roles: read_texts(&mut r, MAX_ROLE_ROSTER)?,
            }),
            4 => {
                let role = read_string(&mut r)?;
                let n = r.u16()? as usize;
                if n > MAX_ROLE_ROSTER {
                    return Err(CodecError::Bounds);
                }
                let mut grants = Vec::with_capacity(n);
                for _ in 0..n {
                    grants.push(OriginalGrant::read(&mut r)?);
                }
                Self::RoleGrants(RoleGrants { role, grants })
            }
            8 => Self::Delegations(Delegations::read(&mut r)?),
            9 => Self::GrantLocation {
                id: r.u64()?,
                tenant: read_string(&mut r)?,
                role: read_string(&mut r)?,
            },
            10 => Self::PrivilegeRecord {
                tenant: read_string(&mut r)?,
                principal: read_string(&mut r)?,
                request: read_string(&mut r)?,
                record: privilege::PrivilegeRecord::read(&mut r)?,
            },
            6 => Self::AuthorizationRevision(r.u64()?),
            16 => Self::LanceProtectedRead(Box::new(LanceProtectedPolicy::read(&mut r)?)),
            15 => Self::PrivatePaimonCatalog(Box::new(PrivatePaimonCatalog::read(&mut r)?)),
            14 => Self::PrivatePaimon(Box::new(PrivatePaimonEnrollment::read(&mut r)?)),
            13 => Self::OrdinaryFirstWrite(Box::new(OrdinaryFirstWritePolicy::read(&mut r)?)),
            18 => Self::OrdinaryRead(Box::new(OrdinaryReadPolicy::read(&mut r)?)),
            12 => Self::PaimonRead(Box::new(PaimonReadPolicy::read(&mut r)?)),
            17 => Self::PaimonRestrictedRead(Box::new(PaimonRestrictedReadPolicy::read(&mut r)?)),
            11 => Self::GeneratedWrite(Box::new(GeneratedWritePolicy::read(&mut r)?)),
            7 => Self::IcebergRead(Box::new(IcebergReadPolicy::read(&mut r)?)),
            5 => {
                let parent = r.u64()?;
                let n = r.u16()? as usize;
                if n > MAX_GRANT_CHILDREN {
                    return Err(CodecError::Bounds);
                }
                let mut children = Vec::with_capacity(n);
                for _ in 0..n {
                    children.push(r.u64()?);
                }
                Self::GrantChildren(GrantChildren { parent, children })
            }
            _ => return Err(CodecError::Kind),
        };
        r.finish()?;
        if v.encode(revision)? != bytes {
            return Err(CodecError::NonCanonical);
        }
        Ok((revision, v))
    }
    pub fn identity(&self) -> AclIdentity {
        match self {
            Self::Tenant(t) => AclIdentity::Tenant(t.tenant.clone()),
            Self::Membership(m) => AclIdentity::Membership(m.tenant.clone(), m.principal.clone()),
            Self::DirectRoles(a) => AclIdentity::DirectRoles(a.principal.clone()),
            Self::RoleGrants(g) => AclIdentity::RoleGrants(g.role.clone()),
            Self::GrantChildren(c) => AclIdentity::GrantChildren(c.parent),
            Self::Delegations(d) => AclIdentity::Delegations(d.tenant.clone(), d.role.clone()),
            Self::GrantLocation { id, .. } => AclIdentity::GrantLocation(*id),
            Self::PrivilegeRecord {
                tenant,
                principal,
                request,
                ..
            } => AclIdentity::PrivilegeRecord(tenant.clone(), principal.clone(), request.clone()),
            Self::AuthorizationRevision(_) => AclIdentity::AuthorizationRevision,
            Self::LanceProtectedRead(p) => p.identity(),
            Self::PrivatePaimonCatalog(p) => AclIdentity::PrivatePaimonCatalog(p.tenant.clone(),p.catalog.clone(),p.incarnation.clone()),
            Self::PrivatePaimon(policy) => AclIdentity::PrivatePaimon(policy.table.clone(), policy.incarnation.clone()),
            Self::OrdinaryFirstWrite(policy) => AclIdentity::OrdinaryFirstWrite(policy.table.clone(),policy.catalog_incarnation.clone()),
            Self::OrdinaryRead(policy) => AclIdentity::OrdinaryRead(policy.table.clone(),policy.catalog_incarnation.clone()),
            Self::GeneratedWrite(policy) => AclIdentity::GeneratedWrite(
                policy.table.clone(),
                policy.catalog_incarnation.clone(),
            ),
            Self::PaimonRead(policy) => AclIdentity::PaimonRead(
                policy.table.clone(),
                policy.catalog_incarnation.clone(),
            ),
            Self::PaimonRestrictedRead(policy) => AclIdentity::PaimonRestrictedRead(
                policy.table.clone(),
                policy.catalog_incarnation.clone(),
                policy.principal.clone(),
            ),
            Self::IcebergRead(policy) => AclIdentity::IcebergRead(
                policy.table.tenant.clone(),
                policy.table_uuid,
                policy.principal.clone(),
            ),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AclIdentity {
    Tenant(String),
    Membership(String, String),
    DirectRoles(String),
    RoleGrants(String),
    GrantChildren(u64),
    Delegations(String, String),
    GrantLocation(u64),
    PrivilegeRecord(String, String, String),
    AuthorizationRevision,
    PaimonRead(TableIdentity, String),
    PaimonRestrictedRead(TableIdentity, String, String),
    IcebergRead(String, [u8; 16], String),
    GeneratedWrite(TableIdentity, String),
    LanceProtectedRead(TableIdentity, String),
    OrdinaryFirstWrite(TableIdentity, String),
    OrdinaryRead(TableIdentity, String),
    PrivatePaimon(TableIdentity, String),
    PrivatePaimonCatalog(String, String, String),
}
/// Shared exact prefix for every ACL cell in the selected source generation.
/// No caller may scan another scope through this helper.
pub fn acl_cell_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    source_acl_prefix(generation)
}

fn source_acl_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    let mut p = crate::state::generation_prefix(generation)?;
    p.extend([30, 1]);
    framed(
        &mut p,
        crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    )?;
    Ok(p)
}
/// Physical membership rows share a complete, length-framed principal prefix.
/// Every other ACL key starts after the scope with a nonempty framed identity
/// (at least its tag). A zero frame followed by membership tag 2 therefore
/// cannot collide with any of those lengths, even if their limits increase.
/// The cell payload still encodes tenant, principal, role in that order.
pub fn source_membership_prefix(generation: u64, principal: &str) -> Result<Vec<u8>, CodecError> {
    let mut key = source_acl_prefix(generation)?;
    framed(&mut key, &[])?;
    key.push(2);
    string(&mut key, principal)?;
    Ok(key)
}

/// Original FILE/Stage/storage-profile target kinds. The names match the
/// original grant object types; no new object kind is introduced.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum FileAclObject {
    Volume = 1,
    Stage = 2,
    StorageProfile = 3,
}
impl FileAclObject {
    fn name(self) -> &'static str {
        match self {
            Self::Volume => "VOLUME",
            Self::Stage => "STAGE",
            Self::StorageProfile => "STORAGE_PROFILE",
        }
    }
}
/// Exact FILE/Stage/storage-profile ACL check. The original grant vocabulary
/// and scope shapes are enforced here; no wildcard target is admitted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileAclCheck {
    pub privilege: String,
    pub object: FileAclObject,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub name: Option<String>,
}
impl FileAclCheck {
    fn require_object_text(value: &str) -> Result<(), CodecError> {
        if value.is_empty() || value == "*" || value.contains('\0') || value.len() > MAX_TEXT {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
    pub fn validate(&self) -> Result<(), CodecError> {
        if !PRIVILEGES.contains(&self.privilege.as_str()) {
            return Err(CodecError::Kind);
        }
        match self.object {
            FileAclObject::Volume => {
                if !matches!(
                    self.privilege.as_str(),
                    "CREATE_VOLUME"
                        | "CREATE_EXTERNAL_VOLUME"
                        | "READ_VOLUME"
                        | "WRITE_VOLUME"
                        | "MANAGE_VOLUME"
                ) {
                    return Err(CodecError::Kind);
                }
                let catalog = self.catalog.as_deref().ok_or(CodecError::Inconsistent)?;
                let schema = self.schema.as_deref().ok_or(CodecError::Inconsistent)?;
                Self::require_object_text(catalog)?;
                Self::require_object_text(schema)?;
                let create = matches!(
                    self.privilege.as_str(),
                    "CREATE_VOLUME" | "CREATE_EXTERNAL_VOLUME"
                );
                match (create, &self.name) {
                    (true, None) => {}
                    (false, Some(name)) => Self::require_object_text(name)?,
                    _ => return Err(CodecError::Inconsistent),
                }
            }
            FileAclObject::Stage => {
                if !matches!(
                    self.privilege.as_str(),
                    "CREATE_STAGE" | "USAGE_STAGE" | "READ_STAGE" | "WRITE_STAGE" | "OWNER"
                ) {
                    return Err(CodecError::Kind);
                }
                let catalog = self.catalog.as_deref().ok_or(CodecError::Inconsistent)?;
                let schema = self.schema.as_deref().ok_or(CodecError::Inconsistent)?;
                Self::require_object_text(catalog)?;
                Self::require_object_text(schema)?;
                match (self.privilege == "CREATE_STAGE", &self.name) {
                    (true, None) => {}
                    (false, Some(name)) => Self::require_object_text(name)?,
                    _ => return Err(CodecError::Inconsistent),
                }
            }
            FileAclObject::StorageProfile => {
                if !matches!(
                    self.privilege.as_str(),
                    "MANAGE_STORAGE_PROFILE" | "VIEW_STORAGE_PROFILE" | "READ_STORAGE_PROFILE"
                ) {
                    return Err(CodecError::Kind);
                }
                if self.catalog.is_some() || self.schema.is_some() {
                    return Err(CodecError::Inconsistent);
                }
                let name = self.name.as_deref().ok_or(CodecError::Inconsistent)?;
                Self::require_object_text(name)?;
            }
        }
        Ok(())
    }
}
impl AclIdentity {
    pub fn key(&self, generation: u64) -> Result<Vec<u8>, CodecError> {
        let mut identity = Vec::new();
        match self {
            Self::Membership(tenant, principal) => {
                let mut key = source_membership_prefix(generation, principal)?;
                string(&mut key, tenant)?;
                return Ok(key);
            }
            Self::Tenant(tenant) => {
                identity.push(1);
                string(&mut identity, tenant)?;
            }
            Self::DirectRoles(principal) => {
                identity.push(3);
                string(&mut identity, principal)?;
            }
            Self::RoleGrants(role) => {
                identity.push(4);
                string(&mut identity, role)?;
            }
            Self::GrantChildren(id) => {
                if *id == 0 || *id > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                identity.push(5);
                identity.extend(id.to_be_bytes());
            }
            Self::Delegations(tenant, role) => {
                identity.push(8);
                string(&mut identity, tenant)?;
                string(&mut identity, role)?;
            }
            Self::GrantLocation(id) => {
                identity.push(9);
                identity.extend(id.to_be_bytes());
            }
            Self::PrivilegeRecord(tenant, principal, request) => {
                identity.push(10);
                for x in [tenant, principal, request] {
                    string(&mut identity, x)?;
                }
            }
            Self::AuthorizationRevision => identity.push(6),
            Self::PrivatePaimonCatalog(tenant,name,inc) => {
                identity.push(15); for s in [tenant,name,inc] { string(&mut identity,s)?; }
            }
            Self::PrivatePaimon(table, incarnation) => {
                identity.push(14); table.append(&mut identity)?; string(&mut identity, incarnation)?;
            }
            Self::LanceProtectedRead(table,incarnation) => {
                identity.push(16); table.append(&mut identity)?; string(&mut identity,incarnation)?;
            }
            Self::OrdinaryFirstWrite(table,incarnation) => {
                identity.push(13);table.append(&mut identity)?;string(&mut identity,incarnation)?;
            }
            Self::OrdinaryRead(table, incarnation) => {
                identity.push(18);
                table.append(&mut identity)?;
                string(&mut identity, incarnation)?;
            }
            Self::GeneratedWrite(table, incarnation) => {
                identity.push(11);
                table.append(&mut identity)?;
                string(&mut identity, incarnation)?;
            }
            Self::PaimonRead(table, incarnation) => {
                identity.push(12);
                table.append(&mut identity)?;
                string(&mut identity, incarnation)?;
            }
            Self::PaimonRestrictedRead(table, incarnation, principal) => {
                identity.push(17);
                table.append(&mut identity)?;
                string(&mut identity, incarnation)?;
                string(&mut identity, principal)?;
            }
            Self::IcebergRead(tenant, uuid, principal) => {
                if *uuid == [0; 16] || tenant == "*" || principal == "*" {
                    return Err(CodecError::Inconsistent);
                }
                identity.push(7);
                string(&mut identity, tenant)?;
                identity.extend(uuid);
                string(&mut identity, principal)?;
            }
        }
        let mut key = source_acl_prefix(generation)?;
        framed(&mut key, &identity)?;
        Ok(key)
    }
}

/// Pinned exact original cells read in the *same* apply snapshot. No caller
/// can construct an authority by supplying a subset of direct role grants.
pub struct RevokeAclPlan {
    pub role: RoleGrants,
    pub removed_grants: Vec<u64>,
    pub parent_updates: Vec<GrantChildren>,
}
pub struct CurrentAcl<'a> {
    pub tenant: &'a TenantAuthority,
    pub membership: &'a TenantMembership,
    pub direct_roles: &'a DirectRoleAssignments,
    pub role_grants: &'a [&'a RoleGrants],
}
fn object_text(s: &str) -> Result<(), CodecError> {
    string(&mut Vec::new(), s)?;
    if s.is_empty() || s == "*" {
        return Err(CodecError::Bounds);
    }
    Ok(())
}
impl CurrentAcl<'_> {
    /// Validates one active tenant/principal membership and its complete direct
    /// role roster in the same pinned selected view. No implicit role, wildcard
    /// tenant or missing role-grants row is admitted.
    pub fn require_active(&self, principal: &str, tenant: &str) -> Result<(), CodecError> {
        AclCell::Tenant(self.tenant.clone()).payload()?;
        AclCell::Membership(self.membership.clone()).payload()?;
        AclCell::DirectRoles(self.direct_roles.clone()).payload()?;
        if !self.tenant.active
            || self.tenant.tenant != tenant
            || self.membership.tenant != tenant
            || self.membership.principal != principal
            || self.direct_roles.principal != principal
            || self.direct_roles.roles.is_empty()
            || self.role_grants.len() != self.direct_roles.roles.len()
        {
            return Err(CodecError::Inconsistent);
        }
        let mut ids = BTreeSet::new();
        for (role, grants) in self.direct_roles.roles.iter().zip(self.role_grants) {
            if role != &grants.role {
                return Err(CodecError::Inconsistent);
            }
            grants.append(&mut Vec::new())?;
            if grants.grants.iter().any(|g| !ids.insert(g.id)) {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
    fn require_roles(&self, principal: &str, t: &TableIdentity) -> Result<(), CodecError> {
        t.append(&mut Vec::new())?;
        self.require_active(principal, &t.tenant)?;
        if (!self.tenant.allowed_catalogs.is_empty()
            && !self.tenant.allowed_catalogs.contains(&t.catalog))
            || (!self.tenant.allowed_schemas.is_empty()
                && !self.tenant.allowed_schemas.contains(&t.schema))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Effective catalog/schema/table visibility decision for SQL metadata queries.
    /// Uses exactly the original privilege hierarchy and wildcard coverage rules,
    /// with the tenant catalog/schema allowlists applied to the selected target.
    pub fn require_metadata(
        &self,
        principal: &str,
        tenant: &str,
        catalog: &str,
        schema: Option<&str>,
        table: Option<&str>,
        privilege: &str,
    ) -> Result<(), CodecError> {
        if !matches!(
            privilege,
            "SELECT" | "SHOW_SCHEMAS" | "SHOW_TABLES" | "SHOW_COLUMNS"
        ) {
            return Err(CodecError::Kind);
        }
        object_text(catalog)?;
        if let Some(s) = schema {
            object_text(s)?;
        }
        if let Some(t) = table {
            object_text(t)?;
        }
        if table.is_some() && schema.is_none() {
            return Err(CodecError::Inconsistent);
        }
        let shape_ok = match privilege {
            "SHOW_SCHEMAS" => schema.is_none() && table.is_none(),
            "SHOW_TABLES" => schema.is_some() && table.is_none(),
            "SHOW_COLUMNS" => schema.is_some() && table.is_some(),
            _ => true,
        };
        if !shape_ok {
            return Err(CodecError::Kind);
        }
        self.require_active(principal, tenant)?;
        if !self.tenant.allowed_catalogs.is_empty()
            && !self.tenant.allowed_catalogs.contains(&catalog.to_owned())
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(schema) = schema {
            if !self.tenant.allowed_schemas.is_empty()
                && !self.tenant.allowed_schemas.contains(&schema.to_owned())
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if !self
            .role_grants
            .iter()
            .flat_map(|r| &r.grants)
            .any(|g| g.implies(privilege) && g.covers_scope(Some(catalog), schema, table))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// First catalog DDL tranche: actual original catalog-level grant
    /// (not TABLE/SCHEMA or a coordinator service role). Catalog CREATE
    /// may intentionally name a new catalog outside existing tenant schema
    /// restrictions; original current tenant membership is still mandatory.
    pub fn require_catalog(
        &self,
        principal: &str,
        tenant: &str,
        name: &str,
        privilege: &str,
    ) -> Result<(), CodecError> {
        if !matches!(
            privilege,
            "CREATE_CATALOG" | "ALTER_CATALOG" | "DROP_CATALOG"
        ) {
            return Err(CodecError::Kind);
        }
        let table = TableIdentity {
            tenant: tenant.into(),
            catalog: name.into(),
            schema: "catalog".into(),
            table: "catalog".into(),
        };
        // Use the exact same role/membership validation without imposing
        // user-table schema visibility on account/catalog administration.
        let mut tenant_view = self.tenant.clone();
        tenant_view.allowed_catalogs.clear();
        tenant_view.allowed_schemas.clear();
        let selected = CurrentAcl {
            tenant: &tenant_view,
            membership: self.membership,
            direct_roles: self.direct_roles,
            role_grants: self.role_grants,
        };
        selected.require_roles(principal, &table)?;
        if !self.role_grants.iter().flat_map(|r| &r.grants).any(|g| {
            g.object_type == "CATALOG"
                && !g.column_scoped()
                && matches_wild(&g.catalog, name)
                && g.schema.as_deref().is_none_or(|x| x == "*")
                && g.table.as_deref().is_none_or(|x| x == "*")
                && (matches!(g.privilege.as_str(), "OWNER" | "ALL") || g.privilege == privilege)
        }) {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Exact original FILE/Stage/storage-profile authorization. Uses the same
    /// tenant membership/namespace allowlists and privilege hierarchy as the
    /// original Java FILE plane. No grant on another space kind, storage
    /// profile or column scope may satisfy the target check.
    pub fn require_file_acl(
        &self,
        principal: &str,
        tenant: &str,
        check: &FileAclCheck,
    ) -> Result<(), CodecError> {
        check.validate()?;
        self.require_active(principal, tenant)?;
        match check.object {
            FileAclObject::Volume | FileAclObject::Stage => {
                let catalog = check.catalog.as_deref().ok_or(CodecError::Inconsistent)?;
                let schema = check.schema.as_deref().ok_or(CodecError::Inconsistent)?;
                if (!self.tenant.allowed_catalogs.is_empty()
                    && !self.tenant.allowed_catalogs.iter().any(|v| v == catalog))
                    || (!self.tenant.allowed_schemas.is_empty()
                        && !self.tenant.allowed_schemas.iter().any(|v| v == schema))
                {
                    return Err(CodecError::Inconsistent);
                }
                if !self.role_grants.iter().flat_map(|r| &r.grants).any(|g| {
                    g.implies(&check.privilege)
                        && g.covers_file_space(check.object, catalog, schema, check.name.as_deref())
                }) {
                    return Err(CodecError::Inconsistent);
                }
            }
            FileAclObject::StorageProfile => {
                let name = check.name.as_deref().ok_or(CodecError::Inconsistent)?;
                if !self.role_grants.iter().flat_map(|r| &r.grants).any(|g| {
                    g.covers_storage_profile(name)
                        && (g.implies(&check.privilege)
                            || check.privilege == "VIEW_STORAGE_PROFILE"
                                && g.privilege == "MANAGE_STORAGE_PROFILE")
                }) {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(())
    }
    /// Only MODEL grants can cover a model, independently of a namespace
    /// with the same spelling. Call once after validating the complete roster.
    pub fn covers_model(&self, name: &str, manage: bool) -> bool {
        let required = if manage {
            "MANAGE_MODEL"
        } else {
            "USAGE_MODEL"
        };
        self.role_grants.iter().flat_map(|r| &r.grants).any(|g| {
            g.implies(required)
                && g.object_type == "MODEL"
                && g.catalog.as_deref().is_some_and(|p| p == "*" || p == name)
                && g.schema.is_none()
                && g.table.is_none()
                && g.column.is_none()
        })
    }
    /// Scoped catalog/schema/table DDL or read privilege using the original
    /// privilege hierarchy, tenant allowlists and wildcard scope coverage.
    pub fn require_scope_privilege(
        &self,
        principal: &str,
        tenant: &str,
        catalog: &str,
        schema: Option<&str>,
        table: Option<&str>,
        privilege: &str,
    ) -> Result<(), CodecError> {
        scopes::privilege_bit(privilege)?;
        scopes::target(catalog, schema, table)?;
        self.require_active(principal, tenant)?;
        if !scopes::allowed(self.tenant, catalog, schema) {
            return Err(CodecError::Inconsistent);
        }
        if !self
            .role_grants
            .iter()
            .flat_map(|r| &r.grants)
            .any(|g| g.implies(privilege) && g.covers_scope(Some(catalog), schema, table))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    pub fn require_insert(&self, principal: &str, t: &TableIdentity) -> Result<(), CodecError> {
        self.require_roles(principal, t)?;
        if !self
            .role_grants
            .iter()
            .flat_map(|r| &r.grants)
            .any(|g| g.implies_insert() && g.covers_table(t))
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
    /// Original RESTRICT exact TABLE INSERT revocation. Other operation kinds,
    /// groups, broader scope or cascade are explicitly not implemented in this
    /// tranche. No grant option or owner authority can be fabricated.
    pub fn selected_revoke_insert(
        &self,
        principal: &str,
        t: &TableIdentity,
        target: &RoleGrants,
    ) -> Result<Vec<u64>, CodecError> {
        self.require_roles(principal, t)?;
        target.append(&mut Vec::new())?;
        let grants = self
            .role_grants
            .iter()
            .flat_map(|r| &r.grants)
            .filter(|g| g.covers_table(t));
        let supports = grants
            .clone()
            .any(|g| g.implies_insert() && (g.privilege == "OWNER" || g.with_grant_option));
        let owns = grants.clone().any(|g| g.privilege == "OWNER");
        if !supports {
            return Err(CodecError::Inconsistent);
        }
        Ok(target
            .grants
            .iter()
            .filter(|g| {
                g.exact_revoke_target(t) && (owns || g.granted_by.as_deref() == Some(principal))
            })
            .map(|g| g.id)
            .collect())
    }
    pub fn plan_revoke_insert(
        &self,
        principal: &str,
        t: &TableIdentity,
        target: &RoleGrants,
        children: &[GrantChildren],
        parents: &[GrantChildren],
    ) -> Result<RevokeAclPlan, CodecError> {
        let selected = self.selected_revoke_insert(principal, t, target)?;
        if children.len() != selected.len() {
            return Err(CodecError::Inconsistent);
        }
        for (id, c) in selected.iter().zip(children) {
            AclCell::GrantChildren(c.clone()).payload()?;
            if id != &c.parent || !c.children.is_empty() {
                return Err(CodecError::Inconsistent);
            }
        }
        // The original validation produces canonical ascending target and selected rosters.
        let mut selected_ids = selected.iter().copied().peekable();
        let mut by_parent = std::collections::BTreeMap::<u64, Vec<u64>>::new();
        let mut remaining = Vec::with_capacity(target.grants.len() - selected.len());
        for grant in &target.grants {
            if selected_ids.next_if_eq(&grant.id).is_some() {
                if let Some(parent) = grant.parent_grant_id {
                    by_parent.entry(parent).or_default().push(grant.id);
                }
            } else {
                remaining.push(grant.clone());
            }
        }
        if selected_ids.next().is_some() || parents.len() != by_parent.len() {
            return Err(CodecError::Inconsistent);
        }
        let mut parent_updates = Vec::with_capacity(parents.len());
        for ((id, children_to_remove), parent) in by_parent.into_iter().zip(parents) {
            AclCell::GrantChildren(parent.clone()).payload()?;
            if id != parent.parent {
                return Err(CodecError::Inconsistent);
            }
            // Scan the persisted parent once. A missing selected edge is not an empty edge.
            let capacity = parent
                .children
                .len()
                .checked_sub(children_to_remove.len())
                .ok_or(CodecError::Inconsistent)?;
            let mut retained = Vec::with_capacity(capacity);
            let mut selected_children = children_to_remove.into_iter().peekable();
            retained.extend(
                parent
                    .children
                    .iter()
                    .copied()
                    .filter(|child| selected_children.next_if_eq(child).is_none()),
            );
            if selected_children.next().is_some() {
                return Err(CodecError::Inconsistent);
            }
            parent_updates.push(GrantChildren {
                parent: id,
                children: retained,
            });
        }
        Ok(RevokeAclPlan {
            role: RoleGrants {
                role: target.role.clone(),
                grants: remaining,
            },
            removed_grants: selected,
            parent_updates,
        })
    }
}

#[cfg(test)]
mod tests;
