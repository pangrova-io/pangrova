//! Managed Iceberg catalog authority: bounded namespace bindings and one
//! current/previous metadata-location pointer per table. Native Iceberg
//! metadata JSON, manifests, snapshots, statistics and data files stay in the
//! format/SDK owner. This model stores no manifest, snapshot or file body.

mod action;
mod catalog;
mod generation;
pub use generation::{GeneratedColumns, ModelReference, PinnedModelRevision, MODEL_REFERENCE_TAG};
mod identity;
mod input;
pub use input::*;
mod namespace;
mod ordinary;
mod retained_original;
pub use retained_original::{RetainedOriginal,RetainedOriginalQuery,RetainedNativeOriginal};
pub use ordinary::{OrdinaryPositiveHistory,require_positive_owner,OrdinaryFirstHistory, OrdinaryFirstCommit, OrdinaryAppendPreparation, OrdinaryAppendPage, OrdinaryAppendObservation, OrdinaryAppendObject, OrdinaryAppendOwner, OrdinaryAppendSlot, OrdinaryAppendTransfer, OrdinaryCreateSeed, OrdinaryInitial, OrdinarySeedClaim, OrdinarySeedIntent, OrdinarySeedSlot};
mod permit;
pub use permit::{GeneratedAppend, IcebergDdlPermit, IcebergWritePermit};
mod table;
mod work;
pub use work::{GeneratedWork, GENERATED_WORK_TAG};
mod tags;
pub use tags::{ColumnTagChange, ColumnTags};
mod target;
pub use target::ManagedTableTarget;
mod task;
pub use task::{IcebergTaskSelection, QualityTaskApproval};
#[cfg(test)]
mod tests;

pub use action::ManagedIcebergCatalogAction;
pub use catalog::{
    managed_iceberg_prefix, namespace_key, namespace_prefix, next_revision, table_key,
    table_prefix, MAX_IDENTIFIER_BYTES,
};
pub use identity::{table_root_key, table_uuid_key, IcebergIdentity, IcebergTableAddress};
pub use namespace::{
    require_property_budget, ManagedIcebergNamespace, MAX_PROPERTIES, MAX_PROPERTY_BYTES,
    MAX_PROPERTY_TOTAL_BYTES,
};
pub use table::{ManagedIcebergTable, MAX_LOCATION_BYTES};

use crate::{
    command::framed,
    source::acl::TableIdentity,
    storage::{CodecError, Cursor},
};
pub(crate) use catalog::require_name;
use catalog::{read_name, revision};
use table::{read_location, require_location, uuid_bytes};

pub const FEATURE_MANAGED_ICEBERG_CATALOG: u64 = 4096;
pub const MAX_LIST_RECORDS: usize = 1024;
pub const MAX_MANAGED_ICEBERG_COMMAND_BYTES: usize = 32 * 1024;
pub const MAX_MANAGED_ICEBERG_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MANAGED_ICEBERG_INTENT_TAG: u16 = 40;
pub const MANAGED_ICEBERG_OUTCOME_TAG: u8 = 19;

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
    pub fn ddl_permit(&self) -> Option<&IcebergDdlPermit> {
        use ManagedIcebergCatalogAction::*;
        match &self.action {
            CreateNamespace { permit, .. }
            | CreateTable { permit, .. }
            | RenameTable { permit, .. }
            | DropTable { permit, .. } => permit.as_deref(),
            _ => None,
        }
    }

    pub fn ddl_statement_sha256(&self) -> Result<[u8; 32], CodecError> {
        use sha2::{Digest, Sha256};
        let permit=self.ddl_permit().ok_or(CodecError::Kind)?;
        if permit.ordinary.is_some() {
            // The admitted seed and its CAS are one statement. Only the actual
            // verified reservation below can supply the post-PUT immutable version.
            self.append(&mut Vec::new())?;
            return OrdinaryCreateSeed::from_create(self)?.statement_sha256();
        }
        let mut bytes = if matches!(
            &self.action,
            ManagedIcebergCatalogAction::CreateTable { .. }
        ) {
            b"PANGROVA-META-ORIGINAL-ICEBERG-CREATE-DDL-V17\0".to_vec()
        } else {
            b"PANGROVA-META-ORIGINAL-ICEBERG-LIFECYCLE-DDL-V17\0".to_vec()
        };
        self.append(&mut bytes)?;
        Ok(Sha256::digest(bytes).into())
    }

    fn validate_catalog(&self) -> Result<(), CodecError> {
        if let Some(p) = self.ddl_permit() {
            if p.owner.coordinator_certificate_sha256 != self.coordinator_certificate_sha256 {
                return Err(CodecError::Inconsistent);
            }
        }
        revision(self.catalog_revision)?;
        if self.coordinator_certificate_sha256 == [0; 32] {
            return Err(CodecError::Bounds);
        }
        require_name(&self.tenant)?;
        require_name(&self.principal)?;
        require_name(&self.catalog)?;
        require_name(&self.catalog_incarnation)?;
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
        self.validate_catalog()?;
        let mut action = Vec::new();
        self.action.append(&mut action)?;
        out.extend(self.coordinator_certificate_sha256);
        for value in [
            &self.tenant,
            &self.principal,
            &self.catalog,
            &self.catalog_incarnation,
        ] {
            framed(out, value.as_bytes())?;
        }
        out.extend(self.catalog_revision.to_be_bytes());
        out.extend_from_slice(&action);
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let certificate: [u8; 32] = r.take(32)?.try_into().map_err(|_| CodecError::Truncated)?;
        let tenant = read_name(r)?;
        let principal = read_name(r)?;
        let catalog = read_name(r)?;
        let incarnation = read_name(r)?;
        let revision = r.u64()?;
        let action = ManagedIcebergCatalogAction::read(r)?;
        let value = Self {
            coordinator_certificate_sha256: certificate,
            tenant,
            principal,
            catalog,
            catalog_incarnation: incarnation,
            catalog_revision: revision,
            action,
        };
        value.validate_catalog()?;
        Ok(value)
    }

    /// Compare the original receipt with the immutable request. A subsequent
    /// rename or commit may already have moved the current binding.
    pub fn matches_outcome(&self, outcome: &ManagedIcebergCatalogOutcome) -> bool {
        use ManagedIcebergCatalogAction::*;
        if outcome.action != self.action.tag()
            || outcome.catalog != self.catalog
            || outcome.validate().is_err()
        {
            return false;
        }
        match &self.action {
            IndexReference{namespace,table,proof} => outcome.namespace==*namespace && outcome.table==*table
                && outcome.table_uuid==proof.table && next_revision(proof.before)==Ok(Some(outcome.head_revision))
                && outcome.metadata_location==proof.next_uri,
            CreateNamespace { namespace, .. } => {
                outcome.namespace == *namespace && outcome.namespace_revision == 1
            }
            AlterNamespace {
                namespace,
                expected_revision,
                ..
            } => {
                outcome.namespace == *namespace
                    && next_revision(*expected_revision) == Ok(Some(outcome.namespace_revision))
            }
            DropNamespace {
                namespace,
                expected_revision,
            } => {
                outcome.namespace == *namespace && outcome.namespace_revision == *expected_revision
            }
            CreateTable {
                namespace,
                table,
                table_uuid,
                metadata_location,
                ..
            } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && outcome.head_revision == 1
                    && outcome.metadata_location == *metadata_location
            }
            CommitTable {
                namespace,
                table,
                table_uuid,
                expected_head_revision,
                next_metadata_location,
                ..
            } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && next_revision(*expected_head_revision) == Ok(Some(outcome.head_revision))
                    && outcome.metadata_location == *next_metadata_location
            }
            ColumnTag {
                namespace,
                table,
                table_uuid,
                expected_head_revision,
                expected_metadata_location,
                ..
            } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && outcome.head_revision == *expected_head_revision
                    && outcome.metadata_location == *expected_metadata_location
            }
            RenameTable {
                permit: _,
                table_uuid,
                namespace,
                table,
                new_namespace,
                new_table,
                expected_head_revision,
                expected_metadata_location,
            } => {
                // The receipt names the source. The original intent digest
                // binds both destination components, including cross-namespace moves.
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && next_revision(*expected_head_revision) == Ok(Some(outcome.head_revision))
                    && outcome.metadata_location == *expected_metadata_location
                    && !new_namespace.is_empty()
                    && !new_table.is_empty()
            }
            DropTable {
                permit: _,
                table_uuid,
                namespace,
                table,
                expected_head_revision,
                expected_metadata_location,
            } => {
                outcome.namespace == *namespace
                    && outcome.table == *table
                    && outcome.table_uuid == *table_uuid
                    && outcome.head_revision == *expected_head_revision
                    && !expected_metadata_location.is_empty()
            }
        }
    }
}

/// A schema observation cannot stand in for a publication admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PaimonSchemaPurpose {
    Publication {
        table_uuid: [u8; 16],
        authorization_revision: u64,
        ordinal: u32,
        reference: [u8; 16],
        retained: Option<u64>,
    },
    Describe,
    Read,
    Dataset(u64),
    Alter,
    Append,
}

/// One bounded read purpose over the selected managed catalog. The server
/// validates the active Coordinator actor and current tenant/principal grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManagedIcebergCatalogQuery {
    RetainedOriginal(RetainedOriginalQuery),
    ListNamespaces,
    VisibleNamespaces {
        authorization_revision: u64,
    },
    VisibleTables {
        namespace: String,
        authorization_revision: u64,
    },
    Namespace {
        namespace: String,
    },
    ListTables {
        namespace: String,
    },
    Table {
        namespace: String,
        table: String,
    },
    TableById {
        table_uuid: [u8; 16],
    },
    PaimonPrivateWriter { namespace: String, table: String, query_id: String, purpose: PaimonSchemaPurpose },
    PaimonPrivateDatasetCreate { namespace:String, table:String, snapshot:u64, owner:String, query_id:String },
    PaimonPrivateDataset {
        namespace: String,
        table: String,
        owner: String,
        purpose: PaimonSchemaPurpose,
    },
    PaimonReader {
        request: Box<crate::source::paimon::reader::ReaderIntent>,
        revision: u64,
        pin: [u8; 32],
        purpose: PaimonSchemaPurpose,
    },
    PaimonQualityReader {
        request: Box<crate::source::paimon::quality_reader::Intent>,
        revision: u64,
        pin: [u8; 32],
        purpose: PaimonSchemaPurpose,
    },
    PaimonDrop {
        include_published: bool,
        rename_table: bool,
        namespace: String,
        table: String,
        authorization_revision: u64,
    },
    PaimonSchema {
        namespace: String,
        table: String,
        purpose: PaimonSchemaPurpose,
    },
}

/// A SQL projection contains only schema or table names authorized at this exact revision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VisibleNames {
    /// Present only for a table projection in a single selected namespace.
    pub namespace: Option<String>,
    pub authorization_revision: u64,
    pub names: Vec<String>,
}

impl VisibleNames {
    pub const RESERVED: &'static str = "__pangrova_materializations";

    pub fn reserved_table(name: &str) -> bool {
        ["__pangrova_mat_", "__pg_dt_"].iter().any(|prefix| {
            name.get(..prefix.len())
                .is_some_and(|p| p.eq_ignore_ascii_case(prefix))
        })
    }

    fn validate(&self) -> Result<(), CodecError> {
        revision(self.authorization_revision)?;
        if let Some(namespace) = &self.namespace {
            require_name(namespace)?;
            if namespace == Self::RESERVED {
                return Err(CodecError::Inconsistent);
            }
        }
        if self.names.len() > MAX_LIST_RECORDS {
            return Err(CodecError::Bounds);
        }
        if self.names.windows(2).any(|w| w[0] >= w[1]) {
            return Err(CodecError::NonCanonical);
        }
        for name in &self.names {
            require_name(name)?;
            if match &self.namespace {
                Some(_) => Self::reserved_table(name),
                None => name == Self::RESERVED,
            } {
                return Err(CodecError::Inconsistent);
            }
        }
        Ok(())
    }
}

/// Validated Meta Paimon restricted read policy carried with one schema cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedPaimonReadPolicy {
    pub row_filter: Option<String>,
    pub columns: Vec<crate::source::acl::ReadColumn>,
}

impl ManagedPaimonReadPolicy {
    fn validate(&self) -> Result<(), CodecError> {
        crate::source::acl::table_read::validate_paimon_read_policy(&self.row_filter, &self.columns)
    }
}

/// Original declaration, latest schema and optional summary. Only a publication read
/// may include an immutable SDK request page. It does not grant external I/O.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedPaimonSchemaRead {
    pub current_name: crate::source::acl::TableIdentity,
    pub binding_revision: Option<u64>,
    /// DDL-only compare target. No read permit, credentials or immutable object keys.
    pub drop_head: Option<crate::source::paimon::retirement::PublishedHead>,
    pub raw_read: bool,
    pub read_policy: Option<ManagedPaimonReadPolicy>,
    pub publication: Option<crate::source::paimon::publication::Page>,
    pub schema_revision: u64,
    pub reference_revision: crate::managed::format::PaimonReferenceRevision,
    pub declaration: Box<crate::source::paimon::PaimonDeclaration>,
    pub declaration_sha256: [u8; 32],
    pub schema_id: u64,
    pub fingerprint: [u8; 32],
    pub schema_sha256: [u8; 32],
    pub schema_json: Vec<u8>,
    pub authorization_revision: u64,
}

impl ManagedPaimonSchemaRead {
    /// Never let an A→B→A rebind satisfy a DDL proposal observed before the first rename.
    pub fn ddl_digest(&self) -> Result<[u8; 32], CodecError> {
        use sha2::{Digest, Sha256};
        let Some(at) = self.binding_revision else { return Ok(self.declaration_sha256); };
        revision(at)?;
        let mut p = b"PANGROVA-META-PAIMON-NAME-CAS-V17\0".to_vec();
        p.extend(self.declaration_sha256);
        p.extend(at.to_be_bytes());
        self.current_name.append(&mut p)?;
        Ok(Sha256::digest(p).into())
    }

    pub fn head_revision(&self) -> u64 {
        self.publication
            .as_ref()
            .map_or(self.schema_revision, |p| p.applied)
    }
    pub fn current_reference(&self) -> crate::managed::format::PaimonReferenceRevision {
        self.publication
            .as_ref()
            .map_or(self.reference_revision, |p| p.reference)
    }
    pub fn parent_snapshot(&self) -> u64 {
        self.publication.as_ref().map_or(0, |p| p.snapshot)
    }
    fn validate(&self, read: &ManagedIcebergCatalogRead) -> Result<(), CodecError> {
        use sha2::{Digest, Sha256};
        revision(self.authorization_revision)?;
        revision(self.schema_revision)?;
        let original = &self.declaration;
        require_name(&self.current_name.schema)?;
        require_name(&self.current_name.table)?;
        if self.current_name.catalog != original.table.catalog
            || self.current_name.tenant != original.table.tenant
            || self.binding_revision.is_none() && self.current_name != original.table
            || VisibleNames::reserved_table(&self.current_name.table)
            || self.current_name.schema == VisibleNames::RESERVED {
            return Err(CodecError::Inconsistent);
        }
        self.ddl_digest()?;
        require_name(&original.table.schema)?;
        require_name(&original.table.table)?;
        if self.reference_revision.sequence()?.is_none()
            || original.table.catalog != read.catalog
            || original.incarnation != read.catalog_incarnation
            || original.catalog_revision != read.catalog_revision
            || original.table.schema == VisibleNames::RESERVED
            || VisibleNames::reserved_table(&original.table.table)
            || original.commitment()? != self.declaration_sha256
            || self.schema_id > 1
            || self.schema_id == 0
                && (self.fingerprint != original.fingerprint
                    || self.schema_sha256 != original.schema_sha256)
            || self.fingerprint == [0; 32]
            || self.schema_json.is_empty()
            || self.schema_json.len() > crate::source::paimon::MAX_INITIAL_SCHEMA
            || std::str::from_utf8(&self.schema_json).is_err()
            || <[u8; 32]>::from(Sha256::digest(&self.schema_json)) != self.schema_sha256
            || self.read_policy.is_some() && !self.raw_read
        {
            return Err(CodecError::Inconsistent);
        }
        if let Some(head) = &self.drop_head {
            if self.raw_read || self.read_policy.is_some() || self.publication.is_some() {
                return Err(CodecError::Inconsistent);
            }
            head.validate(self.schema_revision)?;
        }
        if let Some(policy) = &self.read_policy {
            policy.validate()?;
        }
        Ok(())
    }
}

/// Complete bounded observation for one read purpose; no cross-cut cache.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedIcebergCatalogRead {
    pub catalog: String,
    pub catalog_incarnation: String,
    pub catalog_revision: u64,
    pub present: bool,
    pub visible_names: Option<VisibleNames>,
    pub paimon_schema: Option<ManagedPaimonSchemaRead>,
    pub retained_original: Option<Box<RetainedOriginal>>,
    pub namespaces: Vec<ManagedIcebergNamespace>,
    pub tables: Vec<ManagedIcebergTable>,
}

impl ManagedIcebergCatalogRead {
    pub fn require_bounds(&self) -> Result<(), CodecError> {
        self.validate_projection(None)
    }

    /// Only an exact foreground schema query can observe a proven empty Paimon table.
    /// Retained versions, Dataset inputs and pinned readers always require a publication.
    pub fn require_query_bounds(
        &self,
        tenant: &str,
        query: &ManagedIcebergCatalogQuery,
    ) -> Result<(), CodecError> {
        self.validate_projection(Some((tenant, query)))
    }

    fn validate_projection(
        &self,
        selected: Option<(&str, &ManagedIcebergCatalogQuery)>,
    ) -> Result<(), CodecError> {
        require_name(&self.catalog)?;
        require_name(&self.catalog_incarnation)?;
        revision(self.catalog_revision)?;
        if let Some(origin) = &self.retained_original {
            if !self.present
                || self.visible_names.is_some()
                || self.paimon_schema.is_some()
                || !self.namespaces.is_empty()
                || !self.tables.is_empty()
                || origin.table.catalog != self.catalog
                || origin.query.catalog_incarnation != self.catalog_incarnation
                || origin.query.catalog_revision != self.catalog_revision
            {
                return Err(CodecError::Inconsistent);
            }
            return origin.validate();
        }
        if let Some(schema) = &self.paimon_schema {
            if !self.present
                || self.visible_names.is_some()
                || !self.namespaces.is_empty()
                || !self.tables.is_empty()
            {
                return Err(CodecError::Inconsistent);
            }
            if schema.drop_head.is_some() {
                let name = &schema.current_name;
                if !matches!(selected, Some((tenant, ManagedIcebergCatalogQuery::PaimonDrop {
                    namespace, table, authorization_revision, include_published: true, ..
                })) if tenant == name.tenant && namespace == &name.schema && table == &name.table
                    && *authorization_revision == schema.authorization_revision)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            if schema.raw_read && schema.publication.is_none() {
                let name = &schema.current_name;
                if !matches!(selected, Some((tenant, ManagedIcebergCatalogQuery::PaimonSchema {
                    namespace, table, purpose: PaimonSchemaPurpose::Read,
                })) if tenant == name.tenant && namespace == &name.schema && table == &name.table)
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            return schema.validate(self);
        }
        if let Some(projection) = &self.visible_names {
            if !self.present || !self.namespaces.is_empty() || !self.tables.is_empty() {
                return Err(CodecError::Inconsistent);
            }
            return projection.validate();
        }
        if self.namespaces.len() > MAX_LIST_RECORDS || self.tables.len() > MAX_LIST_RECORDS {
            return Err(CodecError::Bounds);
        }
        for namespace in &self.namespaces {
            namespace.validate()?;
            if namespace.catalog != self.catalog
                || namespace.tenant.is_empty()
                || namespace.catalog_incarnation != self.catalog_incarnation
                || namespace.catalog_revision > self.catalog_revision
            {
                return Err(CodecError::Inconsistent);
            }
        }
        for table in &self.tables {
            table.validate()?;
            if table.catalog != self.catalog
                || table.tenant.is_empty()
                || table.catalog_incarnation != self.catalog_incarnation
                || table.catalog_revision > self.catalog_revision
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if self
            .namespaces
            .windows(2)
            .any(|w| w[0].namespace.as_bytes() >= w[1].namespace.as_bytes())
        {
            return Err(CodecError::NonCanonical);
        }
        if self.tables.windows(2).any(|w| {
            (w[0].namespace.as_bytes(), w[0].table.as_bytes())
                >= (w[1].namespace.as_bytes(), w[1].table.as_bytes())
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
        require_name(&self.catalog)?;
        require_name(&self.namespace)?;
        revision(self.namespace_revision)?;
        match self.action {
            1..=3 => {
                if !self.table.is_empty()
                    || self.table_uuid != [0; 16]
                    || self.head_revision != 0
                    || !self.metadata_location.is_empty()
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            4..=6 | 9 => {
                require_name(&self.table)?;
                uuid_bytes(self.table_uuid)?;
                revision(self.head_revision)?;
                require_location(&self.metadata_location)?;
            }
            7 => {
                require_name(&self.table)?;
                uuid_bytes(self.table_uuid)?;
                revision(self.head_revision)?;
                if !self.metadata_location.is_empty() {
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
        framed(out, self.catalog.as_bytes())?;
        framed(out, self.namespace.as_bytes())?;
        if self.table.is_empty() {
            out.push(0);
        } else {
            out.push(1);
            framed(out, self.table.as_bytes())?;
        }
        out.extend(self.table_uuid);
        out.extend(self.namespace_revision.to_be_bytes());
        out.extend(self.head_revision.to_be_bytes());
        match self.metadata_location.is_empty() {
            true => out.push(0),
            false => {
                out.push(1);
                framed(out, self.metadata_location.as_bytes())?;
            }
        }
        Ok(())
    }

    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let action = r.u8()?;
        let catalog = read_name(r)?;
        let namespace = read_name(r)?;
        let table = match r.u8()? {
            0 => String::new(),
            1 => read_name(r)?,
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
            action,
            catalog,
            namespace,
            table,
            table_uuid,
            namespace_revision,
            head_revision,
            metadata_location,
        };
        value.validate()?;
        Ok(value)
    }
}
