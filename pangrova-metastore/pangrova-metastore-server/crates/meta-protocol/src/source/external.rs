// SPDX-License-Identifier: Apache-2.0
//! External registrations retain the exact bounded metadata inventory.
//! A signed chain of immutable pages is private until the last page and the
//! unique name binding commit together. No page authorizes native mutation.
use crate::{
    command::{framed, read_frame, text},
    index::Hash,
    managed::format::{canonical_root, ManagedNativeAuthority},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    source::{
        acl::TableIdentity,
        catalog::{CatalogDescriptor, CatalogState, CatalogType, DeploymentUse, RoutePolicy},
        file::declaration::ExternalSnapshot,
        publication::{source_head_identity_key, DdlExecutionOwner},
        session::{hash, require_hash},
    },
    state::generation_prefix,
    storage::{CodecError, Cursor},
};
use sha2::{Digest, Sha256};

pub(crate) const TAG: u8 = 77;
pub const PAGE_BYTES: usize = 32768;
const LIMIT: usize = 8 * 1024 * 1024;
pub type Id = [u8; 16];

/// Snapshot location is part of the immutable original. Its grammar is
/// disjoint for each SDK and never overrides a selected catalog's owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistrationFormat {
    Lance,
    Iceberg,
    Paimon,
}

impl RegistrationFormat {
    pub fn catalog(c: &CatalogDescriptor) -> Result<Self, CodecError> {
        match (c.provider.as_str(), &c.native_format_owner) {
            ("lance", None) => Ok(Self::Lance),
            ("iceberg", Some(ManagedNativeAuthority::ExternalProvider)) => Ok(Self::Iceberg),
            ("paimon", Some(ManagedNativeAuthority::ExternalProvider)) => Ok(Self::Paimon),
            _ => Err(CodecError::Inconsistent),
        }
    }

    fn domain(self, kind: &str) -> Vec<u8> {
        let format = match self {
            Self::Lance => "LANCE",
            Self::Iceberg => "ICEBERG",
            Self::Paimon => "PAIMON",
        };
        format!("PANGROVA-EXTERNAL-{format}-{kind}-V17\0").into_bytes()
    }
}

/// A Worker approval binds the full header, including the authenticated page chain.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct TaskSelection {
    pub id: Id,
    pub authorization_revision: u64,
    pub original_sha256: Hash,
}

fn field(p: &mut Vec<u8>, s: &str) -> Result<(), CodecError> {
    text(s)?;
    if s.len() > 1024 || s.trim() != s || s.contains('\0') {
        return Err(CodecError::Bounds);
    }
    framed(p, s.as_bytes())
}
fn string(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    String::from_utf8(read_frame(r, 1024)?).map_err(|_| CodecError::Utf8)
}
fn read_id(r: &mut Cursor<'_>) -> Result<Id, CodecError> {
    r.take(16)?.try_into().map_err(|_| CodecError::Truncated)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Target {
    pub table: TableIdentity,
    pub incarnation: String,
    pub revision: u64,
}
impl Target {
    pub fn matches(&self, c: &CatalogDescriptor) -> bool {
        c.name == self.table.catalog
            && c.incarnation == self.incarnation
            && c.revision == self.revision
            && c.catalog_type == CatalogType::Connector
            && c.state == CatalogState::Active
            && c.deployment_use == DeploymentUse::Serving
            && c.storage.as_ref().is_some_and(|s| s.provider == c.provider)
            && (c.allowed_tenants.is_empty() || c.allowed_tenants.contains(&self.table.tenant))
    }

    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.table.append(p)?;
        field(p, &self.incarnation)?;
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.revision.to_be_bytes());
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            table: TableIdentity::read(r)?,
            incarnation: string(r)?,
            revision: r.u64()?,
        })
    }
    pub fn binding(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        source_head_identity_key(g, &self.table, &self.incarnation)
    }
}

/// Registration ID is independent of the current name and cannot be reused.
pub fn record_key(g: u64, id: &Id, page: Option<u16>) -> Result<Vec<u8>, CodecError> {
    if *id == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    let mut key = generation_prefix(g)?;
    key.extend([TAG, 1]);
    framed(&mut key, SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.extend(id);
    if let Some(n) = page {
        key.extend(n.to_be_bytes());
    }
    Ok(key)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Original {
    pub target: Target,
    pub id: Id,
    pub snapshot: ExternalSnapshot,
    pub size: u32,
    pub first: Hash,
}
impl Original {
    pub fn format(&self) -> Result<RegistrationFormat, CodecError> {
        let s = &self.snapshot;
        if s.manifest_path == format!("_versions/{}.manifest", s.version)
            || s.manifest_path == format!("_versions/{:020}.manifest", !s.version)
        {
            return Ok(RegistrationFormat::Lance);
        }
        let (_, _, root) = canonical_root(&s.dataset_uri)?;
        crate::object::require_object_key(&format!("{root}/{}", s.manifest_path))?;
        if s.manifest_path == format!("snapshot/snapshot-{}", s.version) {
            return Ok(RegistrationFormat::Paimon);
        }
        if s.manifest_path
            .strip_prefix("metadata/")
            .and_then(|name| name.strip_suffix(".metadata.json"))
            .is_some_and(|stem| !stem.is_empty() && !stem.contains('/'))
        {
            return Ok(RegistrationFormat::Iceberg);
        }
        Err(CodecError::Inconsistent)
    }

    /// Active resolution and recovery both validate the original catalog revision.
    pub fn require_catalog(&self, c: &CatalogDescriptor) -> Result<(), CodecError> {
        let t = &self.target;
        let format = self.format()?;
        if RegistrationFormat::catalog(c)? != format {
            return Err(CodecError::Inconsistent);
        }
        if format == RegistrationFormat::Lance {
            return c.require_lance_source(
                &t.table,
                &t.incarnation,
                t.revision,
                &self.snapshot.dataset_uri,
            );
        }
        c.commitment()?;
        let storage = c.storage.as_ref().ok_or(CodecError::Inconsistent)?;
        let route = if self.snapshot.dataset_uri.starts_with("s3://") {
            storage.s3
        } else {
            storage.oss
        };
        if !t.matches(c) || route != RoutePolicy::RequireStandardBinding {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<Hash, CodecError> {
        Ok(Sha256::digest(self.encode()?).into())
    }

    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let s = &self.snapshot;
        if !(1..=LIMIT).contains(&(self.size as usize))
            || s.tenant != self.target.table.tenant
            || !["s3://", "oss://"]
                .iter()
                .any(|v| s.dataset_uri.starts_with(v))
            || s.dataset_uri.ends_with('/')
        {
            return Err(CodecError::Inconsistent);
        }
        self.format()?;
        record_key(1, &self.id, None)?;
        for digest in [&s.manifest_sha256, &s.schema_sha256, &self.first] {
            require_hash(digest)?;
        }
        let mut p = Vec::new();
        self.target.append(&mut p)?;
        p.extend(self.id);
        s.append(&mut p)?;
        p.extend(self.size.to_be_bytes());
        p.extend(self.first);
        Ok(p)
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            target: Target::read(r)?,
            id: read_id(r)?,
            snapshot: ExternalSnapshot::read(r)?,
            size: r.u32()?,
            first: hash(r)?,
        })
    }
    pub fn count(&self) -> u16 {
        (self.size as usize).div_ceil(PAGE_BYTES) as u16
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub id: Id,
    pub ordinal: u16,
    pub bytes: Vec<u8>,
    pub next: Hash,
}
impl Page {
    fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        record_key(1, &self.id, Some(self.ordinal))?;
        if self.ordinal as usize >= LIMIT / PAGE_BYTES
            || !(1..=PAGE_BYTES).contains(&self.bytes.len())
        {
            return Err(CodecError::Bounds);
        }
        p.extend(self.id);
        p.extend(self.ordinal.to_be_bytes());
        framed(p, &self.bytes)?;
        p.extend(self.next);
        Ok(())
    }
    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            id: read_id(r)?,
            ordinal: r.u16()?,
            bytes: read_frame(r, PAGE_BYTES)?,
            next: hash(r)?,
        })
    }
    pub fn digest(&self, format: RegistrationFormat) -> Result<Hash, CodecError> {
        let mut b = format.domain("PAGE");
        self.append(&mut b)?;
        Ok(Sha256::digest(b).into())
    }
    pub fn require(&self, original: &Original, expected: Hash) -> Result<(), CodecError> {
        let offset = self.ordinal as usize * PAGE_BYTES;
        if self.id != original.id
            || self.digest(original.format()?)? != expected
            || self.bytes.len()
                != (original.size as usize)
                    .saturating_sub(offset)
                    .min(PAGE_BYTES)
            || (self.next == [0; 32]) != (self.ordinal + 1 == original.count())
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Intent {
    pub owner: DdlExecutionOwner,
    pub acceptance_sha256: Hash,
    pub authorization_revision: u64,
    pub principal: String,
    pub original: Original,
    /// None removes this exact registration, never any native object.
    pub page: Option<Page>,
}
impl Intent {
    fn subject(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.owner.append(p)?;
        require_hash(&self.acceptance_sha256)?;
        if self.authorization_revision == 0 || self.authorization_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        p.extend(self.acceptance_sha256);
        p.extend(self.authorization_revision.to_be_bytes());
        field(p, &self.principal)?;
        p.extend(self.original.encode()?);
        p.push(u8::from(self.page.is_some()));
        Ok(())
    }
    pub fn statement_sha256(&self) -> Result<Hash, CodecError> {
        let mut b = self.original.format()?.domain("DDL");
        self.subject(&mut b)?;
        Ok(Sha256::digest(b).into())
    }
    pub fn operation_id(&self) -> Result<Vec<u8>, CodecError> {
        let mut b = self.original.format()?.domain("OP");
        b.extend(self.statement_sha256()?);
        if let Some(page) = &self.page {
            b.extend(page.ordinal.to_be_bytes());
        }
        Ok(Sha256::digest(b).to_vec())
    }
    pub fn outcome(&self) -> Result<Hash, CodecError> {
        let mut b = self.original.format()?.domain("COMMIT");
        self.append(&mut b)?;
        Ok(Sha256::digest(b).into())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        self.subject(p)?;
        if let Some(page) = &self.page {
            let expected = if page.ordinal == 0 {
                self.original.first
            } else {
                page.digest(self.original.format()?)?
            };
            page.require(&self.original, expected)?;
            page.append(p)?;
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            owner: DdlExecutionOwner::read(r)?,
            acceptance_sha256: hash(r)?,
            authorization_revision: r.u64()?,
            principal: string(r)?,
            original: Original::read(r)?,
            page: match r.u8()? {
                0 => None,
                1 => Some(Page::read(r)?),
                _ => return Err(CodecError::Kind),
            },
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Header {
    pub original: Original,
    pub registration_statement: Hash,
    pub pages: u16,
    pub next: Hash,
    pub retired_by: Option<Hash>,
}
impl Header {
    pub fn active(&self) -> bool {
        self.next == [0; 32] && self.retired_by.is_none()
    }
    pub fn advance(before: Option<&Self>, intent: &Intent) -> Result<Self, CodecError> {
        let statement = intent.statement_sha256()?;
        let mut row = match before {
            Some(prior) if prior.original == intent.original && prior.retired_by.is_none() => {
                prior.clone()
            }
            None => Self {
                original: intent.original.clone(),
                registration_statement: statement,
                pages: 0,
                next: intent.original.first,
                retired_by: None,
            },
            _ => return Err(CodecError::Inconsistent),
        };
        if let Some(page) = &intent.page {
            if row.registration_statement != statement || row.pages != page.ordinal {
                return Err(CodecError::Inconsistent);
            }
            page.require(&row.original, row.next)?;
            row.pages += 1;
            row.next = page.next;
        } else {
            if !row.active() {
                return Err(CodecError::Inconsistent);
            }
            row.retired_by = Some(statement);
        }
        Ok(row)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cell {
    Header(Header),
    Binding(Target, Id),
    Page(Page),
}
impl Cell {
    pub fn key(&self, g: u64) -> Result<Vec<u8>, CodecError> {
        match self {
            Self::Header(h) => record_key(g, &h.original.id, None),
            Self::Binding(t, _) => t.binding(g),
            Self::Page(p) => record_key(g, &p.id, Some(p.ordinal)),
        }
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        match self {
            Self::Header(h) => {
                if h.pages == 0
                    || h.pages > h.original.count()
                    || (h.next == [0; 32]) != (h.pages == h.original.count())
                    || h.retired_by.is_some() && h.next != [0; 32]
                {
                    return Err(CodecError::Inconsistent);
                }
                p.push(1);
                p.extend(h.original.encode()?);
                require_hash(&h.registration_statement)?;
                p.extend(h.registration_statement);
                p.extend(h.pages.to_be_bytes());
                p.extend(h.next);
                p.push(u8::from(h.retired_by.is_some()));
                if let Some(v) = h.retired_by {
                    require_hash(&v)?;
                    p.extend(v);
                }
            }
            Self::Binding(t, id) => {
                p.push(2);
                t.append(p)?;
                record_key(1, id, None)?;
                p.extend(id);
            }
            Self::Page(v) => {
                p.push(3);
                v.append(p)?;
            }
        }
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        match r.u8()? {
            1 => Ok(Self::Header(Header {
                original: Original::read(r)?,
                registration_statement: hash(r)?,
                pages: r.u16()?,
                next: hash(r)?,
                retired_by: match r.u8()? {
                    0 => None,
                    1 => Some(hash(r)?),
                    _ => return Err(CodecError::Kind),
                },
            })),
            2 => Ok(Self::Binding(Target::read(r)?, read_id(r)?)),
            3 => Ok(Self::Page(Page::read(r)?)),
            _ => Err(CodecError::Kind),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Purpose {
    Select,
    Register,
    Unregister,
}
impl Purpose {
    pub fn privilege(&self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Register => "CREATE_TABLE",
            Self::Unregister => "ALTER",
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Query {
    pub target: Target,
    pub purpose: Purpose,
    pub authorization_revision: u64,
    pub principal: String,
    pub id: Option<Id>,
    pub page: u16,
}
impl Query {
    pub fn validate(&self) -> Result<(), CodecError> {
        self.target.append(&mut Vec::new())?;
        field(&mut Vec::new(), &self.principal)?;
        if self.authorization_revision == 0
            || self.authorization_revision > i64::MAX as u64
            || self.page as usize >= LIMIT / PAGE_BYTES
            || self.page > 0 && self.id.is_none()
            || self.id == Some([0; 16])
        {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Observation {
    pub original: Vec<u8>,
    pub revision: u64,
    pub page: Page,
}
