//! Managed Iceberg catalog authority: bounded namespace bindings and one
//! current/previous metadata-location pointer per table. Native Iceberg
//! metadata JSON, manifests, snapshots, statistics and data files stay in the
//! format/SDK owner. This model stores no manifest, snapshot or file body.
use crate::{
    command_model::{framed, read_frame, text},
    source_acl_model::TableIdentity,
    storage_model::{CodecError, Cursor},
};

pub const FEATURE_MANAGED_ICEBERG_CATALOG: u64 = 4096;
pub const MAX_IDENTIFIER_BYTES: usize = 256;
pub const MAX_LOCATION_BYTES: usize = 4096;
pub const MAX_PROPERTIES: usize = 128;
pub const MAX_PROPERTY_BYTES: usize = 1024;
pub const MAX_PROPERTY_TOTAL_BYTES: usize = 16 * 1024;
pub const MAX_LIST_RECORDS: usize = 1024;
pub const MAX_MANAGED_ICEBERG_COMMAND_BYTES: usize = 32 * 1024;
pub const MAX_MANAGED_ICEBERG_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MANAGED_ICEBERG_INTENT_TAG: u16 = 40;
pub const MANAGED_ICEBERG_OUTCOME_TAG: u8 = 19;

fn bounded_text(out: &mut Vec<u8>, value: &str, max: usize) -> Result<(), CodecError> {
    text(value)?;
    if value.is_empty()
        || value == "*"
        || value.len() > max
        || value.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err(CodecError::Bounds);
    }
    framed(out, value.as_bytes())
}

fn read_bounded_text(r: &mut Cursor<'_>, max: usize) -> Result<String, CodecError> {
    let value = String::from_utf8(read_frame(r, max)?).map_err(|_| CodecError::Utf8)?;
    bounded_text(&mut Vec::new(), &value, max)?;
    Ok(value)
}

fn location(out: &mut Vec<u8>, value: &str) -> Result<(), CodecError> {
    text(value)?;
    if value.is_empty()
        || value.len() > MAX_LOCATION_BYTES
        || value.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err(CodecError::Bounds);
    }
    framed(out, value.as_bytes())
}

fn read_location(r: &mut Cursor<'_>) -> Result<String, CodecError> {
    let value = String::from_utf8(read_frame(r, MAX_LOCATION_BYTES)?).map_err(|_| CodecError::Utf8)?;
    location(&mut Vec::new(), &value)?;
    Ok(value)
}

fn properties(out: &mut Vec<u8>, entries: &[(String, String)]) -> Result<(), CodecError> {
    if entries.len() > MAX_PROPERTIES {
        return Err(CodecError::Bounds);
    }
    let mut total = 0usize;
    for (index, (key, value)) in entries.iter().enumerate() {
        if index > 0 && entries[index - 1].0.as_bytes() >= key.as_bytes() {
            return Err(CodecError::NonCanonical);
        }
        if key.is_empty() || value.len() > MAX_PROPERTY_BYTES || key.len() > MAX_PROPERTY_BYTES {
            return Err(CodecError::Bounds);
        }
        text(key)?;
        text(value)?;
        total = total.checked_add(key.len()).and_then(|n| n.checked_add(value.len())).ok_or(CodecError::Bounds)?;
    }
    if total > MAX_PROPERTY_TOTAL_BYTES {
        return Err(CodecError::Bounds);
    }
    out.extend(u16::try_from(entries.len()).map_err(|_| CodecError::Bounds)?.to_be_bytes());
    for (key, value) in entries {
        framed(out, key.as_bytes())?;
        framed(out, value.as_bytes())?;
    }
    Ok(())
}

fn read_properties(r: &mut Cursor<'_>) -> Result<Vec<(String, String)>, CodecError> {
    let count = usize::from(r.u16()?);
    if count > MAX_PROPERTIES {
        return Err(CodecError::Bounds);
    }
    let mut entries = Vec::with_capacity(count);
    let mut total = 0usize;
    for _ in 0..count {
        let key = String::from_utf8(read_frame(r, MAX_PROPERTY_BYTES)?).map_err(|_| CodecError::Utf8)?;
        let value = String::from_utf8(read_frame(r, MAX_PROPERTY_BYTES)?).map_err(|_| CodecError::Utf8)?;
        text(&key)?;
        text(&value)?;
        if key.is_empty() {
            return Err(CodecError::Bounds);
        }
        total = total.checked_add(key.len()).and_then(|n| n.checked_add(value.len())).ok_or(CodecError::Bounds)?;
        entries.push((key, value));
    }
    if total > MAX_PROPERTY_TOTAL_BYTES || entries.windows(2).any(|w| w[0].0.as_bytes() >= w[1].0.as_bytes()) {
        return Err(CodecError::Inconsistent);
    }
    Ok(entries)
}

fn uuid_bytes(uuid: [u8; 16]) -> Result<[u8; 16], CodecError> {
    if uuid == [0; 16] {
        return Err(CodecError::Inconsistent);
    }
    Ok(uuid)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergNamespace {
    pub tenant: String,
    pub catalog: String,
    pub namespace: String,
    pub properties: Vec<(String, String)>,
    pub revision: u64,
}

impl ManagedIcebergNamespace {
    fn validate(&self) -> Result<(), CodecError> {
        bounded_text(&mut Vec::new(), &self.tenant, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.namespace, MAX_IDENTIFIER_BYTES)?;
        properties(&mut Vec::new(), &self.properties)?;
        if self.revision == 0 || self.revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        bounded_text(out, &self.tenant, MAX_IDENTIFIER_BYTES)?;
        bounded_text(out, &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(out, &self.namespace, MAX_IDENTIFIER_BYTES)?;
        properties(out, &self.properties)?;
        out.extend(self.revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let value = Self {
            tenant: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
            catalog: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
            namespace: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
            properties: read_properties(r)?,
            revision: r.u64()?,
        };
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergTable {
    pub tenant: String,
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub table_uuid: [u8; 16],
    pub location: String,
    pub metadata_location: String,
    pub previous_metadata_location: Option<String>,
    pub format_version: u8,
    pub head_revision: u64,
}

impl ManagedIcebergTable {
    fn validate(&self) -> Result<(), CodecError> {
        bounded_text(&mut Vec::new(), &self.tenant, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.namespace, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.table, MAX_IDENTIFIER_BYTES)?;
        uuid_bytes(self.table_uuid)?;
        location(&mut Vec::new(), &self.location)?;
        location(&mut Vec::new(), &self.metadata_location)?;
        if let Some(previous) = &self.previous_metadata_location {
            location(&mut Vec::new(), previous)?;
            if previous == &self.metadata_location {
                return Err(CodecError::Inconsistent);
            }
        }
        if !(1..=3).contains(&self.format_version) || self.head_revision == 0 || self.head_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        Ok(())
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        for value in [&self.tenant, &self.catalog, &self.namespace, &self.table] {
            bounded_text(out, value, MAX_IDENTIFIER_BYTES)?;
        }
        out.extend(self.table_uuid);
        location(out, &self.location)?;
        location(out, &self.metadata_location)?;
        match &self.previous_metadata_location {
            None => out.push(0),
            Some(previous) => {
                out.push(1);
                location(out, previous)?;
            }
        }
        out.push(self.format_version);
        out.extend(self.head_revision.to_be_bytes());
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let tenant = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let catalog = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let namespace = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let table = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let table_uuid: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let location = read_location(r)?;
        let metadata_location = read_location(r)?;
        let previous_metadata_location = match r.u8()? {
            0 => None,
            1 => Some(read_location(r)?),
            _ => return Err(CodecError::NonCanonical),
        };
        let format_version = r.u8()?;
        let head_revision = r.u64()?;
        let value = Self {
            tenant, catalog, namespace, table, table_uuid, location,
            metadata_location, previous_metadata_location, format_version, head_revision,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn table_identity(&self) -> TableIdentity {
        TableIdentity {
            tenant: self.tenant.clone(),
            catalog: self.catalog.clone(),
            schema: self.namespace.clone(),
            table: self.table.clone(),
        }
    }
}

/// Raw user-visible catalog action. The server validates target state and
/// authorization; this value alone is never an authority grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedIcebergCatalogAction {
    CreateNamespace { namespace: String, properties: Vec<(String, String)> },
    AlterNamespace { namespace: String, expected_revision: u64, updates: Vec<(String, String)>, removals: Vec<String> },
    DropNamespace { namespace: String, expected_revision: u64 },
    CreateTable {
        namespace: String, table: String, table_uuid: [u8; 16], location: String,
        metadata_location: String, format_version: u8,
    },
    CommitTable {
        namespace: String, table: String, table_uuid: [u8; 16], expected_head_revision: u64,
        expected_metadata_location: String, format_version: u8,
        next_metadata_location: String,
    },
    RenameTable {
        namespace: String, table: String, expected_head_revision: u64, expected_metadata_location: String,
        new_namespace: String, new_table: String,
    },
    DropTable {
        namespace: String, table: String, expected_head_revision: u64, expected_metadata_location: String,
    },
}

fn sorted_properties(mut entries: Vec<(String, String)>) -> Result<Vec<(String, String)>, CodecError> {
    entries.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
    if entries.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(CodecError::Inconsistent);
    }
    properties(&mut Vec::new(), &entries)?;
    Ok(entries)
}

fn sorted_removals(mut entries: Vec<String>) -> Result<Vec<String>, CodecError> {
    entries.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    if entries.windows(2).any(|w| w[0] == w[1]) {
        return Err(CodecError::Inconsistent);
    }
    for entry in &entries {
        bounded_text(&mut Vec::new(), entry, MAX_IDENTIFIER_BYTES)?;
    }
    Ok(entries)
}

impl ManagedIcebergCatalogAction {
    pub fn tag(&self) -> u8 {
        match self {
            Self::CreateNamespace { .. } => 1,
            Self::AlterNamespace { .. } => 2,
            Self::DropNamespace { .. } => 3,
            Self::CreateTable { .. } => 4,
            Self::CommitTable { .. } => 5,
            Self::RenameTable { .. } => 6,
            Self::DropTable { .. } => 7,
        }
    }

    fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.push(self.tag());
        match self {
            Self::CreateNamespace { namespace, properties: entries } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                properties(out, &sorted_properties(entries.clone())?)?;
            }
            Self::AlterNamespace { namespace, expected_revision, updates, removals } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                if *expected_revision == 0 || *expected_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                out.extend(expected_revision.to_be_bytes());
                properties(out, &sorted_properties(updates.clone())?)?;
                let removals = sorted_removals(removals.clone())?;
                out.extend(u16::try_from(removals.len()).map_err(|_| CodecError::Bounds)?.to_be_bytes());
                for value in removals {
                    bounded_text(out, &value, MAX_IDENTIFIER_BYTES)?;
                }
            }
            Self::DropNamespace { namespace, expected_revision } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                if *expected_revision == 0 || *expected_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                out.extend(expected_revision.to_be_bytes());
            }
            Self::CreateTable { namespace, table, table_uuid, location: root, metadata_location, format_version } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                bounded_text(out, table, MAX_IDENTIFIER_BYTES)?;
                out.extend(uuid_bytes(*table_uuid)?);
                location(out, root)?;
                location(out, metadata_location)?;
                if !(1..=3).contains(format_version) {
                    return Err(CodecError::Bounds);
                }
                out.push(*format_version);
            }
            Self::CommitTable {
                namespace, table, table_uuid, expected_head_revision, expected_metadata_location,
                format_version, next_metadata_location,
            } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                bounded_text(out, table, MAX_IDENTIFIER_BYTES)?;
                out.extend(uuid_bytes(*table_uuid)?);
                if *expected_head_revision == 0 || *expected_head_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                out.extend(expected_head_revision.to_be_bytes());
                location(out, expected_metadata_location)?;
                if !(1..=3).contains(format_version) {
                    return Err(CodecError::Bounds);
                }
                out.push(*format_version);
                location(out, next_metadata_location)?;
                if next_metadata_location == expected_metadata_location {
                    return Err(CodecError::Inconsistent);
                }
            }
            Self::RenameTable {
                namespace, table, expected_head_revision, expected_metadata_location,
                new_namespace, new_table,
            } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                bounded_text(out, table, MAX_IDENTIFIER_BYTES)?;
                if *expected_head_revision == 0 || *expected_head_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                out.extend(expected_head_revision.to_be_bytes());
                location(out, expected_metadata_location)?;
                bounded_text(out, new_namespace, MAX_IDENTIFIER_BYTES)?;
                bounded_text(out, new_table, MAX_IDENTIFIER_BYTES)?;
                if new_namespace == namespace && new_table == table {
                    return Err(CodecError::Inconsistent);
                }
            }
            Self::DropTable { namespace, table, expected_head_revision, expected_metadata_location } => {
                bounded_text(out, namespace, MAX_IDENTIFIER_BYTES)?;
                bounded_text(out, table, MAX_IDENTIFIER_BYTES)?;
                if *expected_head_revision == 0 || *expected_head_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                out.extend(expected_head_revision.to_be_bytes());
                location(out, expected_metadata_location)?;
            }
        }
        Ok(())
    }

    fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = match r.u8()? {
            1 => Self::CreateNamespace {
                namespace: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                properties: read_properties(r)?,
            },
            2 => {
                let namespace = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
                let expected_revision = r.u64()?;
                let updates = read_properties(r)?;
                let count = usize::from(r.u16()?);
                if count > MAX_PROPERTIES {
                    return Err(CodecError::Bounds);
                }
                let mut removals = Vec::with_capacity(count);
                for _ in 0..count {
                    removals.push(read_bounded_text(r, MAX_IDENTIFIER_BYTES)?);
                }
                Self::AlterNamespace { namespace, expected_revision, updates, removals }
            }
            3 => Self::DropNamespace {
                namespace: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                expected_revision: r.u64()?,
            },
            4 => {
                let namespace = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
                let table = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
                let table_uuid: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                let root = read_location(r)?;
                let metadata_location = read_location(r)?;
                let format_version = r.u8()?;
                Self::CreateTable { namespace, table, table_uuid, location: root, metadata_location, format_version }
            }
            5 => {
                let namespace = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
                let table = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
                let table_uuid: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
                let expected_head_revision = r.u64()?;
                let expected_metadata_location = read_location(r)?;
                let format_version = r.u8()?;
                let next_metadata_location = read_location(r)?;
                Self::CommitTable {
                    namespace, table, table_uuid, expected_head_revision,
                    expected_metadata_location, format_version, next_metadata_location,
                }
            }
            6 => Self::RenameTable {
                namespace: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                table: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                expected_head_revision: r.u64()?,
                expected_metadata_location: read_location(r)?,
                new_namespace: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                new_table: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
            },
            7 => Self::DropTable {
                namespace: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                table: read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
                expected_head_revision: r.u64()?,
                expected_metadata_location: read_location(r)?,
            },
            _ => return Err(CodecError::Kind),
        };
        // Round-trip canonicalizes sorted property/removal sets and checks bounds.
        action.append(&mut Vec::new())?;
        Ok(action)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergCatalogIntent {
    pub coordinator_certificate_sha256: [u8; 32],
    pub tenant: String,
    pub principal: String,
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub action: ManagedIcebergCatalogAction,
}

impl ManagedIcebergCatalogIntent {
    fn validate(&self) -> Result<(), CodecError> {
        if self.coordinator_certificate_sha256 == [0; 32]
            || self.catalog_revision == 0 || self.catalog_revision > i64::MAX as u64
        {
            return Err(CodecError::Bounds);
        }
        bounded_text(&mut Vec::new(), &self.tenant, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.principal, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.catalog_incarnation, MAX_IDENTIFIER_BYTES)?;
        self.action.append(&mut Vec::new())?;
        Ok(())
    }

    pub fn table_identity(&self, namespace: &str, table: &str) -> TableIdentity {
        TableIdentity {
            tenant: self.tenant.clone(),
            catalog: self.catalog.clone(),
            schema: namespace.into(),
            table: table.into(),
        }
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        out.extend(self.coordinator_certificate_sha256);
        for value in [&self.tenant, &self.principal, &self.catalog, &self.catalog_incarnation] {
            bounded_text(out, value, MAX_IDENTIFIER_BYTES)?;
        }
        out.extend(self.catalog_revision.to_be_bytes());
        self.action.append(out)?;
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let certificate: [u8; 32] = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let tenant = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let principal = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let catalog = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let incarnation = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let revision = r.u64()?;
        let action = ManagedIcebergCatalogAction::read(r)?;
        let value = Self {
            coordinator_certificate_sha256: certificate,
            tenant, principal, catalog, catalog_incarnation: incarnation, catalog_revision: revision, action,
        };
        value.validate()?;
        Ok(value)
    }
}


impl ManagedIcebergCatalogIntent {
    /// True only when a committed receipt describes exactly this typed action target.
    pub fn matches_outcome(&self, outcome: &ManagedIcebergCatalogOutcome) -> bool {
        if outcome.action != self.action.tag() || outcome.catalog != self.catalog {
            return false;
        }
        match &self.action {
            ManagedIcebergCatalogAction::CreateNamespace { namespace, .. }
            | ManagedIcebergCatalogAction::AlterNamespace { namespace, .. }
            | ManagedIcebergCatalogAction::DropNamespace { namespace, .. } => {
                outcome.namespace == *namespace
                    && outcome.table.is_empty()
                    && outcome.table_uuid == [0; 16]
                    && outcome.head_revision == 0
                    && outcome.metadata_location.is_empty()
            }
            ManagedIcebergCatalogAction::CreateTable { namespace, table, table_uuid, metadata_location, .. } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && outcome.metadata_location == *metadata_location
            }
            ManagedIcebergCatalogAction::CommitTable {
                namespace, table, table_uuid, next_metadata_location, ..
            } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && outcome.metadata_location == *next_metadata_location
            }
            ManagedIcebergCatalogAction::RenameTable {
                namespace, table, new_namespace, new_table, expected_metadata_location, ..
            } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid != [0; 16]
                    && outcome.metadata_location == *expected_metadata_location
                    && !new_namespace.is_empty()
                    && !new_table.is_empty()
            }
            ManagedIcebergCatalogAction::DropTable { namespace, table, expected_metadata_location, .. } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid != [0; 16]
                    && outcome.metadata_location.is_empty()
                    && outcome.head_revision > 0
                    && !expected_metadata_location.is_empty()
            }
        }
    }
}

/// One bounded read purpose over the selected managed catalog. The server
/// validates the active Coordinator actor and current tenant/principal grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedIcebergCatalogQuery {
    ListNamespaces,
    Namespace { namespace: String },
    ListTables { namespace: String },
    Table { namespace: String, table: String },
}

/// Complete bounded observation for one read purpose; no cross-cut cache.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergCatalogRead {
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub present: bool,
    pub namespaces: Vec<ManagedIcebergNamespace>,
    pub tables: Vec<ManagedIcebergTable>,
}

impl ManagedIcebergCatalogRead {
    pub fn require_bounds(&self) -> Result<(), CodecError> {
        bounded_text(&mut Vec::new(), &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.catalog_incarnation, MAX_IDENTIFIER_BYTES)?;
        if self.catalog_revision == 0 || self.namespaces.len() > MAX_LIST_RECORDS || self.tables.len() > MAX_LIST_RECORDS {
            return Err(CodecError::Bounds);
        }
        for namespace in &self.namespaces {
            namespace.validate()?;
            if namespace.catalog != self.catalog || namespace.tenant.is_empty() {
                return Err(CodecError::Inconsistent);
            }
        }
        for table in &self.tables {
            table.validate()?;
            if table.catalog != self.catalog || table.tenant.is_empty() {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.namespaces.windows(2).any(|w| w[0].namespace.as_bytes() >= w[1].namespace.as_bytes()) {
            return Err(CodecError::NonCanonical);
        }
        if self.tables.windows(2).any(|w| {
            (w[0].namespace.as_bytes(), w[0].table.as_bytes()) >= (w[1].namespace.as_bytes(), w[1].table.as_bytes())
        }) {
            return Err(CodecError::NonCanonical);
        }
        Ok(())
    }
}

/// Bounded outcome of one managed catalog action. Only the small binding and
/// current/previous pointer are recorded; no native metadata bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergCatalogOutcome {
    pub action: u8,
    pub catalog: String,
    pub namespace: String,
    pub table: String,
    pub table_uuid: [u8; 16],
    pub namespace_revision: u64,
    pub head_revision: u64,
    pub metadata_location: String,
}

impl ManagedIcebergCatalogOutcome {
    fn validate(&self) -> Result<(), CodecError> {
        bounded_text(&mut Vec::new(), &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(&mut Vec::new(), &self.namespace, MAX_IDENTIFIER_BYTES)?;
        if self.namespace_revision == 0 || self.namespace_revision > i64::MAX as u64 {
            return Err(CodecError::Bounds);
        }
        match self.action {
            1..=3 => {
                if !self.table.is_empty() || self.table_uuid != [0; 16] || self.head_revision != 0
                    || !self.metadata_location.is_empty()
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            4..=6 => {
                bounded_text(&mut Vec::new(), &self.table, MAX_IDENTIFIER_BYTES)?;
                uuid_bytes(self.table_uuid)?;
                if self.head_revision == 0 || self.head_revision > i64::MAX as u64 {
                    return Err(CodecError::Bounds);
                }
                location(&mut Vec::new(), &self.metadata_location)?;
            }
            7 => {
                bounded_text(&mut Vec::new(), &self.table, MAX_IDENTIFIER_BYTES)?;
                uuid_bytes(self.table_uuid)?;
                if self.head_revision == 0 || self.head_revision > i64::MAX as u64
                    || !self.metadata_location.is_empty()
                {
                    return Err(CodecError::Bounds);
                }
            }
            _ => return Err(CodecError::Kind),
        }
        Ok(())
    }

    pub(crate) fn append(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        self.validate()?;
        out.push(self.action);
        bounded_text(out, &self.catalog, MAX_IDENTIFIER_BYTES)?;
        bounded_text(out, &self.namespace, MAX_IDENTIFIER_BYTES)?;
        if self.table.is_empty() {
            out.push(0);
        } else {
            out.push(1);
            bounded_text(out, &self.table, MAX_IDENTIFIER_BYTES)?;
        }
        out.extend(self.table_uuid);
        out.extend(self.namespace_revision.to_be_bytes());
        out.extend(self.head_revision.to_be_bytes());
        match self.metadata_location.is_empty() {
            true => out.push(0),
            false => {
                out.push(1);
                location(out, &self.metadata_location)?;
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        let catalog = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let namespace = read_bounded_text(r, MAX_IDENTIFIER_BYTES)?;
        let table = match r.u8()? {
            0 => String::new(),
            1 => read_bounded_text(r, MAX_IDENTIFIER_BYTES)?,
            _ => return Err(CodecError::NonCanonical),
        };
        let table_uuid: [u8; 16] = r.take(16)?.try_into().map_err(|_| CodecError::Truncated)?;
        let namespace_revision = r.u64()?;
        let head_revision = r.u64()?;
        let metadata_location = match r.u8()? {
            0 => String::new(),
            1 => read_location(r)?,
            _ => return Err(CodecError::NonCanonical),
        };
        let value = Self {
            action, catalog, namespace, table, table_uuid,
            namespace_revision, head_revision, metadata_location,
        };
        value.validate()?;
        Ok(value)
    }
}

/// Exact canonical managed catalog state key components. Keys are bounded and
/// ordered by exact UTF-8 bytes so listings are deterministic and paged reads
/// never depend on a hash map.
pub fn namespace_key(
    generation: u64, tenant: &str, catalog: &str, namespace: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = namespace_prefix(generation, tenant, catalog)?;
    bounded_text(&mut key, namespace, MAX_IDENTIFIER_BYTES)?;
    Ok(key)
}

pub fn namespace_prefix(generation: u64, tenant: &str, catalog: &str) -> Result<Vec<u8>, CodecError> {
    let mut key = source_prefix(generation, 1)?;
    bounded_text(&mut key, tenant, MAX_IDENTIFIER_BYTES)?;
    bounded_text(&mut key, catalog, MAX_IDENTIFIER_BYTES)?;
    Ok(key)
}

pub fn table_key(
    generation: u64, tenant: &str, catalog: &str, namespace: &str, table: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = table_prefix(generation, tenant, catalog, namespace)?;
    bounded_text(&mut key, table, MAX_IDENTIFIER_BYTES)?;
    Ok(key)
}

pub fn table_prefix(
    generation: u64, tenant: &str, catalog: &str, namespace: &str,
) -> Result<Vec<u8>, CodecError> {
    let mut key = source_prefix(generation, 2)?;
    bounded_text(&mut key, tenant, MAX_IDENTIFIER_BYTES)?;
    bounded_text(&mut key, catalog, MAX_IDENTIFIER_BYTES)?;
    bounded_text(&mut key, namespace, MAX_IDENTIFIER_BYTES)?;
    Ok(key)
}

pub fn managed_iceberg_prefix(generation: u64) -> Result<Vec<u8>, CodecError> {
    source_prefix(generation, 0)
}

fn source_prefix(generation: u64, kind: u8) -> Result<Vec<u8>, CodecError> {
    let mut key = crate::state_model::generation_prefix(generation)?;
    key.extend([32, 1]);
    framed(&mut key, crate::root_directory_model::SECURITY_SOURCE_PUBLICATION_SCOPE)?;
    key.push(kind);
    Ok(key)
}

pub fn upper_bound(mut prefix: Vec<u8>) -> Result<Vec<u8>, CodecError> {
    while let Some(last) = prefix.pop() {
        if last != u8::MAX {
            prefix.push(last + 1);
            return Ok(prefix);
        }
    }
    Err(CodecError::Bounds)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn properties() -> Vec<(String, String)> {
        vec![("owner".into(), "data".into())]
    }

    #[test]
    fn managed_iceberg_table_roundtrip_keeps_only_small_pointer_fields() {
        let table = ManagedIcebergTable {
            tenant: "tenant-a".into(),
            catalog: "lake".into(),
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            location: "file:///warehouse/lake/raw/events".into(),
            metadata_location: "file:///warehouse/lake/raw/events/metadata/00001.json".into(),
            previous_metadata_location: Some("file:///warehouse/lake/raw/events/metadata/00000.json".into()),
            format_version: 2,
            head_revision: 3,
        };
        let mut out = Vec::new();
        table.append(&mut out).unwrap();
        let mut r = Cursor::new(&out);
        assert_eq!(ManagedIcebergTable::read(&mut r).unwrap(), table);
        r.finish().unwrap();
        assert!(out.len() < 4096);
        assert_eq!(table.table_identity().catalog, "lake");
    }

    #[test]
    fn managed_iceberg_cancel_requires_new_location_and_nonzero_uuid() {
        let mut table = ManagedIcebergTable {
            tenant: "tenant-a".into(),
            catalog: "lake".into(),
            namespace: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
            location: "/warehouse/events".into(),
            metadata_location: "/warehouse/events/metadata/a.json".into(),
            previous_metadata_location: None,
            format_version: 2,
            head_revision: 1,
        };
        assert!(table.append(&mut Vec::new()).is_ok());
        table.metadata_location = "/warehouse/events/metadata/a.json".into();
        table.previous_metadata_location = Some(table.metadata_location.clone());
        assert!(table.append(&mut Vec::new()).is_err());
        table.previous_metadata_location = None;
        table.table_uuid = [0; 16];
        assert!(table.append(&mut Vec::new()).is_err());
        let action = ManagedIcebergCatalogAction::CommitTable {
            namespace: "raw".into(), table: "events".into(), table_uuid: [7; 16],
            expected_head_revision: 1,
            expected_metadata_location: "/warehouse/events/metadata/a.json".into(),
            format_version: 2,
            next_metadata_location: "/warehouse/events/metadata/a.json".into(),
        };
        assert!(action.append(&mut Vec::new()).is_err());
    }

    #[test]
    fn managed_iceberg_source_intent_and_receipt_roundtrip() {
        use crate::command_model::InstantValue;
        use crate::source_publication_model::{
            SourceAuthorityReceipt, SourceIntent, SourceOutcome,
        };
        let intent = ManagedIcebergCatalogIntent {
            coordinator_certificate_sha256: [3; 32],
            tenant: "tenant-a".into(),
            principal: "alice".into(),
            catalog: "lake".into(),
            catalog_incarnation: "inc".into(),
            catalog_revision: 2,
            action: ManagedIcebergCatalogAction::CreateNamespace {
                namespace: "raw".into(),
                properties: properties(),
            },
        };
        let source_intent = SourceIntent::ManagedIcebergCatalog(intent);
        let body = source_intent.encode_body().unwrap();
        assert_eq!(
            SourceIntent::decode_body(MANAGED_ICEBERG_INTENT_TAG, &body).unwrap(),
            source_intent
        );
        let outcome = ManagedIcebergCatalogOutcome {
            action: 1,
            catalog: "lake".into(),
            namespace: "raw".into(),
            table: String::new(),
            table_uuid: [0; 16],
            namespace_revision: 1,
            head_revision: 0,
            metadata_location: String::new(),
        };
        let receipt = SourceAuthorityReceipt {
            operation_id: vec![1],
            intent_sha256: [2; 32],
            applied_revision: 1,
            absolute_deadline: InstantValue { epoch_second: 10, nano: 0 },
            outcome: SourceOutcome::ManagedIcebergCatalog(outcome),
        };
        let raw = receipt.encode(1024).unwrap();
        assert_eq!(SourceAuthorityReceipt::decode(&raw, 1024).unwrap(), receipt);
    }

    #[test]
    fn managed_iceberg_intent_and_outcome_roundtrip() {
        let intent = ManagedIcebergCatalogIntent {
            coordinator_certificate_sha256: [3; 32],
            tenant: "tenant-a".into(),
            principal: "alice".into(),
            catalog: "lake".into(),
            catalog_incarnation: "inc".into(),
            catalog_revision: 2,
            action: ManagedIcebergCatalogAction::CreateNamespace {
                namespace: "raw".into(), properties: properties(),
            },
        };
        let mut raw = Vec::new();
        intent.append(&mut raw).unwrap();
        let mut r = Cursor::new(&raw);
        assert_eq!(ManagedIcebergCatalogIntent::read(&mut r).unwrap(), intent);
        r.finish().unwrap();
        assert!(raw.len() <= MAX_MANAGED_ICEBERG_COMMAND_BYTES);
        let outcome = ManagedIcebergCatalogOutcome {
            action: 1,
            catalog: "lake".into(),
            namespace: "raw".into(),
            table: String::new(),
            table_uuid: [0; 16],
            namespace_revision: 1,
            head_revision: 0,
            metadata_location: String::new(),
        };
        let mut raw = Vec::new();
        outcome.append(&mut raw).unwrap();
        let mut r = Cursor::new(&raw);
        assert_eq!(ManagedIcebergCatalogOutcome::read(&mut r).unwrap(), outcome);
        r.finish().unwrap();
    }

    #[test]
    fn managed_iceberg_keys_order_namespaces_and_tables_by_exact_bytes() {
        let a = namespace_key(1, "tenant-a", "lake", "raw").unwrap();
        let b = namespace_key(1, "tenant-a", "lake", "raw2").unwrap();
        assert!(a < b);
        let t = table_key(1, "tenant-a", "lake", "raw", "events").unwrap();
        assert!(t.starts_with(&table_prefix(1, "tenant-a", "lake", "raw").unwrap()));
        assert_ne!(namespace_prefix(1, "tenant-a", "lake").unwrap(), namespace_key(1, "tenant-a", "lake", "raw").unwrap());
        assert!(namespace_key(1, "tenant-a", "lake", "*").is_err());
        assert!(upper_bound(vec![1, 2, 255]).unwrap() == vec![1, 3]);
    }
}
