//! Exact top-level ordinary schema operations on a retained Lance snapshot.
//! The official version-specific drop planner and SDK Project build own
//! metadata semantics; provider writes/publication remain outside this module.
use super::*;
use lance::{dataset::builder::DatasetBuilder, session::Session};
use lance_file::reader::FileReaderOptions;
use crate::modern_snapshot_change::{prepare_field_project, prepare_nullable_field, PreparedSnapshotChange};

pub(super) fn simple_user_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 1024
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

impl SnapshotReadSession {
    pub(crate) async fn prepare_nullable_schema_field(
        &self, field: &arrow_schema::Field, allocated_field_id: i32,
        intent_id: &str, transaction_id: uuid::Uuid, timestamp_nanos: u128,
    ) -> Result<PreparedSnapshotChange> {
        self.require_complete_mutation_scope()?;
        self.manifest_object.verify().await?;
        if !simple_user_name(field.name()) {
            return Err(invalid("Ordinary schema addition requires one simple top-level user field"));
        }
        prepare_nullable_field(&self.manifest, self.manifest_sha256, field, allocated_field_id,
            intent_id, transaction_id, timestamp_nanos, self.metadata_budget)
    }

    pub(crate) async fn prepare_schema_field_change(
        &self, field_id: i32, source_name: &str, target: Option<&str>,
        intent_id: &str, transaction_id: uuid::Uuid, timestamp_nanos: u128,
    ) -> Result<PreparedSnapshotChange> {
        self.require_complete_mutation_scope()?;
        self.manifest_object.verify().await?;
        if !simple_user_name(source_name)
            || target.is_some_and(|name| !simple_user_name(name) || name == source_name)
        {
            return Err(invalid("Ordinary schema mutation requires one simple top-level user field"));
        }
        let field = self.manifest.schema.fields.iter()
            .find(|field| field.id == field_id && field.name == source_name)
            .ok_or_else(|| invalid("Schema mutation differs from its original field identity"))?;
        // Nested fields and table clustering/primary-key metadata require
        // their own qualified schema and physical carrier semantics.
        if !field.children.is_empty() || !field.metadata.is_empty()
            || field.unenforced_primary_key_position.is_some()
            || field.unenforced_clustering_key_position.is_some() {
            return Err(invalid("Schema mutation requires an ordinary scalar field"));
        }
        let schema = if let Some(name) = target {
            if self.manifest.schema.fields.iter().any(|field| field.name.eq_ignore_ascii_case(name)) {
                return Err(invalid("Schema mutation target is already present"));
            }
            let mut schema = self.manifest.schema.clone();
            schema.fields.iter_mut().find(|field| field.id == field_id)
                .ok_or_else(|| invalid("Original field identity disappeared"))?.name = name.to_owned();
            schema
        } else {
            let mut objects = self.objects.receipts.values().map(|object|
                (object.location().clone(), object.clone())).collect::<HashMap<_, _>>();
            objects.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
            let base = self.objects.root(None)?.clone();
            let resolver = Arc::new(crate::modern_managed_read::CatalogReadResolver::new(
                base.clone(), ManifestLocation {
                    version: self.manifest.version, path: self.manifest_object.location().clone(),
                    size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V1,
                    e_tag: None, identity: Some(self.membership.id().to_owned()), last_modified: None,
                }));
            let exact = Arc::new(ExactReadOnlyStore::with_inventory(objects, self.metadata_budget)?);
            let dataset = DatasetBuilder::load_by_uri(
                Arc::new(Session::new(0, self.metadata_budget as usize, Default::default())),
                Some(self.manifest.clone()), Some(FileReaderOptions::default()),
                "pangrova-exact://selected/".to_owned(), Some(self.manifest.version),
                Arc::new(crate::storage_sdk::scoped_lance_store(exact)), base, resolver, None, None,
            ).await?;
            if dataset.version_id() != self.manifest.version || dataset.manifest().tag != self.manifest.tag {
                return Err(invalid("SDK schema planning differs from the accepted snapshot"));
            }
            let schema = dataset.plan_drop_columns(&[source_name])?;
            let expected = self.manifest.schema.fields.iter()
                .filter(|field| field.id != field_id);
            if !schema.fields.iter().eq(expected) || schema.metadata != self.manifest.schema.metadata {
                return Err(invalid("SDK drop changed unrelated field identities or metadata"));
            }
            schema
        };
        prepare_field_project(&self.manifest, self.manifest_sha256, schema,
            intent_id, transaction_id, timestamp_nanos, self.metadata_budget)
    }
}
