//! Ordinary candidate manifest preparation on the pinned official Lance SDK.
//! It produces a candidate and exact transaction bytes, not a publication.
//! The original accepted closure still owns every input object and the
//! governing catalog must admit the new manifest and transaction separately.
use lance_core::{Error, Result};
use lance_table::{
    format::{is_detached_version, pb, Manifest, ManifestBuildConfig},
    transaction::{validate_operation, Operation, Transaction, TransactionBuilder},
};
use prost::Message;
use uuid::Uuid;

pub(crate) struct PreparedSnapshotChange {
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) transaction: Transaction,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) manifest: Manifest,
    // Only the qualification staging path carries file receipts here.
    // Production mutation candidates do not own staged payloads.
    #[cfg(feature = "qualification")]
    pub(crate) files: Vec<crate::modern_staged_writer::VerifiedStagedFile>,
}

/// Candidate metadata owned by the original mutation intent, not a published
/// manifest or provider write receipt. The governing catalog must retain
/// these exact bytes and settle its existing publication/CAS authority.
#[cfg(feature = "staged-writer")]
pub(crate) struct FrozenSnapshotCandidate {
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) candidate_manifest_sha256: [u8; 32],
    pub(crate) transaction_sha256: [u8; 32],
    pub(crate) version: u64,
    pub(crate) publication_intent_id: String,
    pub(crate) transaction_uuid: String,
    pub(crate) transaction_file: String,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) manifest_bytes: Vec<u8>,
}

#[cfg(feature = "staged-writer")]
impl PreparedSnapshotChange {
    /// Serialize the official SDK candidate on a private local file stage.
    /// This path remains available for independent SDK qualification.
    #[cfg(feature = "qualification")]
    pub(crate) async fn freeze_candidate(
        self,
        parent: &std::path::Path,
        metadata_budget: u64,
    ) -> Result<FrozenSnapshotCandidate> {
        use object_store::local::LocalFileSystem;
        use std::sync::Arc;

        let manifest_budget = self.manifest_budget(metadata_budget)?;
        let stage = crate::physical_stage::FileStage::new(parent, manifest_budget)
            .map_err(Error::invalid_input)?;
        let storage = Arc::new(stage.bounded_store(Arc::new(LocalFileSystem::new())));
        self.freeze_into(storage, stage.object(), manifest_budget).await
    }

    /// Native command owns the bounded metadata memory grant until completion.
    /// No guessed temporary filesystem path or provider write permission.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn freeze_in_memory(
        self, metadata_budget: u64,
    ) -> Result<FrozenSnapshotCandidate> {
        let budget = self.manifest_budget(metadata_budget)?;
        let object = object_store::path::Path::from("mutation-candidate.manifest");
        let storage = std::sync::Arc::new(
            crate::physical_stage::BoundedStore::private_metadata(object.clone(), budget));
        self.freeze_into(storage, &object, budget).await
    }

    fn manifest_budget(&self, metadata_budget: u64) -> Result<u64> {
        if self.transaction_bytes.is_empty() || metadata_budget > crate::physical_file::METADATA_BUDGET {
            return Err(invalid("Invalid bounded mutation metadata candidate"));
        }
        metadata_budget.checked_sub(self.transaction_bytes.len() as u64)
            .filter(|remaining| *remaining > 0)
            .ok_or_else(|| invalid("Mutation metadata exceeds its original byte grant"))
    }

    async fn freeze_into(
        mut self,
        storage: std::sync::Arc<dyn object_store::ObjectStore>,
        object: &object_store::path::Path,
        manifest_budget: u64,
    ) -> Result<FrozenSnapshotCandidate> {
        use lance_table::io::{commit::write_manifest_file_to_path, manifest::read_manifest};
        use object_store::ObjectStoreExt;
        use sha2::{Digest, Sha256};

        let intent = self.manifest.tag.clone()
            .ok_or_else(|| invalid("Mutation candidate lacks its original intent"))?;
        let transaction_file = self.manifest.transaction_file.clone()
            .ok_or_else(|| invalid("Mutation candidate lacks its original transaction path"))?;
        let transaction_uuid = self.transaction.uuid.clone();
        let sdk = crate::storage_sdk::scoped_lance_store(storage.clone());
        let transaction = lance_table::format::Transaction::try_from(&self.transaction)?;
        let written = write_manifest_file_to_path(
            &sdk, &mut self.manifest, None, object, Some(transaction),
        ).await?;
        let size = storage.head(object).await?.size;
        if size == 0 || size > manifest_budget || size != written.size as u64 {
            return Err(invalid("Closed mutation manifest differs from its official write receipt"));
        }
        let reopened = read_manifest(&sdk, object, Some(size)).await?;
        if reopened.version != self.manifest.version
            || reopened.tag.as_ref() != Some(&intent)
            || reopened.transaction_file.as_ref() != Some(&transaction_file)
            || reopened.timestamp_nanos != self.manifest.timestamp_nanos
            || reopened.schema.fields != self.manifest.schema.fields
            || reopened.schema.metadata != self.manifest.schema.metadata
            || reopened.fragments != self.manifest.fragments
            || reopened.base_paths != self.manifest.base_paths
            || reopened.next_row_id != self.manifest.next_row_id
            || reopened.max_fragment_id != self.manifest.max_fragment_id
            || reopened.max_allocated_field_id != self.manifest.max_allocated_field_id
            || reopened.reader_feature_flags != self.manifest.reader_feature_flags
            || reopened.writer_feature_flags != self.manifest.writer_feature_flags
            || reopened.index_section.is_some()
        {
            return Err(invalid("Official mutation manifest serialization changed the prepared candidate"));
        }
        let size = usize::try_from(size).map_err(|_| invalid("Mutation manifest exceeds memory bounds"))?;
        let mut manifest_bytes = Vec::new();
        manifest_bytes.try_reserve_exact(size)
            .map_err(|_| invalid("Mutation manifest cannot fit its admitted output allocation"))?;
        use futures::TryStreamExt;
        let mut stream = storage.get(object).await?.into_stream();
        while let Some(chunk) = stream.try_next().await? {
            if manifest_bytes.len().checked_add(chunk.len()).is_none_or(|bytes| bytes > size) {
                return Err(invalid("Closed mutation manifest exceeds its original write receipt"));
            }
            manifest_bytes.extend_from_slice(&chunk);
        }
        if manifest_bytes.len() != size {
            return Err(invalid("Closed mutation manifest differs from its original write receipt"));
        }
        let candidate_manifest_sha256 = Sha256::digest(&manifest_bytes).into();
        let transaction_sha256 = Sha256::digest(&self.transaction_bytes).into();
        Ok(FrozenSnapshotCandidate {
            source_manifest_sha256: self.source_manifest_sha256,
            candidate_manifest_sha256,
            transaction_sha256,
            version: reopened.version,
            publication_intent_id: intent,
            transaction_uuid,
            transaction_file,
            transaction_bytes: self.transaction_bytes,
            manifest_bytes,
        })
    }
}

fn invalid(message: &'static str) -> Error {
    Error::invalid_input(message)
}

/// Prepare the first ordinary stable schema operation using the exact
/// parent's persistent IDs, including nested identities and metadata.
/// No field addition, drop, re-type, rename, storage rewrite or index
/// publication is inferred from an Arrow schema supplied by the caller.
#[cfg(all(feature = "schema-project", feature = "qualification"))]
pub(crate) fn prepare_reorder(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    order: &[i32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    use crate::schema_projection::select_schema;
    use std::collections::HashMap;

    if order.len() != original.schema.fields.len() || order.is_empty() || order.len() > 256 {
        return Err(invalid("Unqualified ordinary schema reorder candidate"));
    }
    // A complete permutation of top-level field IDs. Reuse precisely the
    // normal projection policy for all selected field trees and metadata.
    let mut names: HashMap<i32, &str> = original
        .schema
        .fields
        .iter()
        .map(|field| (field.id, field.name.as_str()))
        .collect();
    let columns = order
        .iter()
        .map(|id| {
            names
                .remove(id)
                .ok_or_else(|| invalid("Schema project order differs from the original field IDs"))
        })
        .collect::<Result<Vec<_>>>()?;
    if !names.is_empty() {
        return Err(invalid("Schema project is not a full field permutation"));
    }
    let schema = select_schema(original, &columns)?;
    let operation = Operation::Project {
        schema: schema.clone(),
        preserves_nullability: true,
    };
    let candidate = build_ordinary_change(
        original,
        source_manifest_sha256,
        operation,
        intent_id,
        transaction_id,
        timestamp_nanos,
        metadata_budget,
    )?;
    let manifest = &candidate.manifest;

    // The SDK may perform format migrations or remove obsolete carriers while
    // building a Project. Neither effect belongs to this ordinary cohort.
    if manifest.schema.fields != schema.fields
        || manifest.schema.metadata != schema.metadata
        || manifest.fragments != original.fragments
        || manifest.next_row_id != original.next_row_id
        || manifest.max_fragment_id != original.max_fragment_id
    {
        return Err(invalid(
            "SDK schema project changed unrelated snapshot facts",
        ));
    }
    Ok(candidate)
}

/// Metadata-only field rename or removal. The official Dataset drop planner
/// resolves version-specific schema semantics; the rename mirrors its
/// metadata Project operation while preserving the original persistent ID.
#[cfg(feature = "official-candidate")]
pub(crate) fn prepare_field_project(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    schema: lance_core::datatypes::Schema,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    schema.validate()?;
    let candidate = build_ordinary_change(original, source_manifest_sha256,
        Operation::Project { schema: schema.clone(), preserves_nullability: true },
        intent_id, transaction_id, timestamp_nanos, metadata_budget)?;
    if candidate.manifest.schema.fields != schema.fields
        || candidate.manifest.schema.metadata != schema.metadata
        || candidate.manifest.fragments != original.fragments
        || candidate.manifest.next_row_id != original.next_row_id
        || candidate.manifest.max_fragment_id != original.max_fragment_id
    {
        return Err(invalid("SDK field project changed unrelated ordinary carriers or row allocation"));
    }
    Ok(candidate)
}

/// Derive the official nullable-field schema with its exact next persistent
/// identity. Preparation and observation share only this deterministic
/// schema planning rule, never candidate construction or publication.
#[cfg(feature = "schema-project")]
#[cfg_attr(not(any(feature = "qualification", feature = "official-candidate")), allow(dead_code))]
pub(crate) fn plan_nullable_field(
    original: &Manifest,
    field: &arrow_schema::Field,
    allocated_field_id: i32,
) -> Result<lance_core::datatypes::Schema> {
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;

    let expected_id = original.max_field_id().checked_add(1)
        .ok_or_else(|| invalid("Nullable-field allocation exhausted persistent field identities"))?;
    if !original.uses_non_reusable_field_ids()
        || original.max_allocated_field_id.is_none()
        || original.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_2
        || original.has_managed_blobs()
        || !original.base_paths.is_empty()
        || original.fragments.iter().any(|fragment| !fragment.overlays.is_empty())
        || allocated_field_id != expected_id
        || !field.is_nullable()
        || field.name().is_empty()
        || field.name().len() > 1024
        || !field.metadata().is_empty()
        || original.schema.fields.iter().any(|item| item.name.eq_ignore_ascii_case(field.name()))
    {
        return Err(invalid("Nullable-field addition requires its original non-reusable SDK schema and allocation"));
    }
    let arrow = arrow_schema::Schema::new(vec![field.clone()]);
    let incoming = Schema::try_from(&arrow)?;
    incoming.validate_writable()?;
    let added = incoming.fields.first()
        .ok_or_else(|| invalid("Nullable-field addition lacks its scalar schema"))?;
    if !added.children.is_empty() || added.dictionary.is_some()
        || added.is_blob() || added.is_packed_struct()
    {
        return Err(invalid("Nullable-field addition requires one ordinary top-level scalar"));
    }

    // Use the official schema merge and allocation rule of NewColumnTransform::AllNulls.
    let mut schema = original.schema.merge(&arrow)?;
    schema.try_set_field_id(Some(original.max_field_id()))?;
    schema.validate_writable()?;
    if schema.fields.len() != original.schema.fields.len() + 1
        || schema.fields[..original.schema.fields.len()] != original.schema.fields[..]
        || schema.metadata != original.schema.metadata
        || schema.fields.last().is_none_or(|item| {
            item.id != allocated_field_id || item.name.as_str() != field.name().as_str() || !item.nullable
        })
    {
        return Err(invalid("SDK nullable-field merge differs from its admitted allocation"));
    }

    Ok(schema)
}

/// Prepare one newly allocated nullable scalar on an already accepted V2.2
/// stable snapshot. Lance 15's metadata-only AllNulls path is a schema merge
/// over the unchanged fragments, not a Project or a data-file rewrite.
/// The caller must still separately own the durable field allocation and CAS
/// publication. This private core does not expose another Native ABI.
#[cfg(feature = "schema-project")]
#[cfg_attr(not(any(feature = "qualification", feature = "official-candidate")), allow(dead_code))]
pub(crate) fn prepare_nullable_field(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    field: &arrow_schema::Field,
    allocated_field_id: i32,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    let schema = plan_nullable_field(original, field, allocated_field_id)?;
    let candidate = build_ordinary_change_with_mark(original, source_manifest_sha256,
        Operation::Merge {
            fragments: original.fragments.as_ref().clone(),
            schema: schema.clone(),
            preserves_nullability: true,
        }, Some(allocated_field_id), intent_id, transaction_id, timestamp_nanos, metadata_budget, false)?;
    if candidate.manifest.schema.fields != schema.fields
        || candidate.manifest.schema.metadata != schema.metadata
        || candidate.manifest.fragments != original.fragments
        || candidate.manifest.next_row_id != original.next_row_id
        || candidate.manifest.max_fragment_id != original.max_fragment_id
    {
        return Err(invalid("SDK nullable-field addition changed unrelated ordinary carriers or row identity"));
    }
    Ok(candidate)
}

/// Build one ordinary stable-row candidate with the same inherited authority
/// semantics for metadata projects and append. The original manifest is
/// exact and already admitted by the caller. This function performs no CAS,
/// storage publication, index rewrite or sidecar regeneration on retry.
pub(crate) fn build_ordinary_change(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    operation: Operation,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    build_ordinary_change_with_mark(
        original, source_manifest_sha256, operation, original.max_allocated_field_id,
        intent_id, transaction_id, timestamp_nanos, metadata_budget, false,
    )
}

/// Replacement alone advances the existing field-identity high water mark.
/// Append/project/delete still prove that it did not change.
#[cfg(all(feature = "ordinary-create", feature = "qualification"))]
pub(crate) fn build_ordinary_replacement(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    operation: Operation,
    expected_field_mark: i32,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    if !matches!(&operation, Operation::Overwrite { .. })
        || !original.uses_non_reusable_field_ids()
        || expected_field_mark <= original.max_field_id()
    {
        return Err(invalid("Replacement must allocate fresh durable field IDs"));
    }
    build_ordinary_change_with_mark(
        original, source_manifest_sha256, operation, Some(expected_field_mark),
        intent_id, transaction_id, timestamp_nanos, metadata_budget, false,
    )
}

/// Only the original ordinary compaction owner calls this after verifying
/// the complete selected SDK rewrite cohort and its exact output receipts.
#[cfg(feature = "official-candidate")]
pub(crate) fn build_ordinary_rewrite(
    original: &Manifest, source_manifest_sha256: [u8; 32],
    groups: Vec<lance_table::transaction::RewriteGroup>, intent_id: &str,
    transaction_id: Uuid, timestamp_nanos: u128, metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    if groups.is_empty() { return Err(invalid("Ordinary rewrite has no original staged group")); }
    build_ordinary_change_with_mark(
        original, source_manifest_sha256, Operation::Rewrite {
            groups, rewritten_indices: vec![], frag_reuse_index: None,
        }, original.max_allocated_field_id, intent_id, transaction_id, timestamp_nanos,
        metadata_budget, true,
    )
}

fn build_ordinary_change_with_mark(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    operation: Operation,
    expected_field_mark: Option<i32>,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
    ordinary_rewrite: bool,
) -> Result<PreparedSnapshotChange> {
    let next_version = original
        .version
        .checked_add(1)
        .filter(|version| !is_detached_version(*version))
        .ok_or_else(|| invalid("Candidate version is outside the ordinary lineage"))?;
    if original.version == 0
        || original.branch.is_some()
        || original.index_section.is_some()
        || !original.uses_stable_row_ids()
        || timestamp_nanos <= original.timestamp_nanos
        || transaction_id.is_nil()
        || intent_id.len() != 64
        || !intent_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid("Unqualified ordinary stable snapshot change"));
    }
    // Delete and the dedicated ordinary rewrite owner can materialize
    // inline visibility. Verify the SDK's derived bits against the actual
    // candidate fragments rather than admitting arbitrary feature drift.
    use lance_table::feature_flags::{FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS};
    if matches!(&operation, Operation::Rewrite { .. }) && !ordinary_rewrite {
        return Err(invalid("Rewrite requires its dedicated original compaction owner"));
    }
    let visibility_bits = if matches!(&operation, Operation::Delete { .. }) || ordinary_rewrite {
        FLAG_DELETION_FILES | FLAG_INLINE_DELETIONS
    } else { 0 };
    validate_operation(Some(original), &operation)?;
    let uuid = transaction_id.hyphenated().to_string();
    let transaction = TransactionBuilder::new(original.version, operation)
        .uuid(uuid.clone())
        .tag(Some(intent_id.to_owned()))
        .build();
    let transaction_file = format!("{}-{uuid}.txn", original.version);
    let config = ManifestBuildConfig::new()
        .with_timestamp_nanos(timestamp_nanos)
        .with_use_stable_row_ids(true)
        .with_disable_transaction_file(false);
    let (manifest, indices) =
        transaction.build_manifest(Some(original), vec![], &transaction_file, &config)?;

    if !indices.is_empty()
        || manifest.version != next_version
        || manifest.max_allocated_field_id != expected_field_mark
        || (manifest.reader_feature_flags ^ original.reader_feature_flags) & !visibility_bits != 0
        || (manifest.writer_feature_flags ^ original.writer_feature_flags) & !visibility_bits != 0
        || manifest.branch != original.branch
        || manifest.base_paths != original.base_paths
        || manifest.config != original.config
        || manifest.table_metadata != original.table_metadata
        || manifest.data_storage_format != original.data_storage_format
        || manifest.clustering != original.clustering
        || manifest.max_clustering_id != original.max_clustering_id
        || manifest.timestamp_nanos != timestamp_nanos
        || manifest.tag.as_deref() != Some(intent_id)
        || manifest.transaction_file.as_deref() != Some(transaction_file.as_str())
    {
        return Err(invalid("SDK transaction changed unrelated snapshot facts"));
    }
    if visibility_bits != 0 {
        let mut expected = 0;
        for deletion in manifest.fragments.iter().filter_map(|fragment| fragment.deletion_file.as_ref()) {
            expected |= FLAG_DELETION_FILES;
            if deletion.is_inline() { expected |= FLAG_INLINE_DELETIONS; }
        }
        if manifest.reader_feature_flags & visibility_bits != expected
            || manifest.writer_feature_flags & visibility_bits != expected
        {
            return Err(invalid("SDK deletion feature flags disagree with the candidate visibility"));
        }
    }
    let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
    if transaction_bytes.is_empty() || transaction_bytes.len() as u64 > metadata_budget {
        return Err(invalid("Candidate transaction exceeds its metadata budget"));
    }
    // Preserve these original bytes, not a later re-encoding of map fields.
    Ok(PreparedSnapshotChange {
        source_manifest_sha256,
        transaction,
        transaction_bytes,
        manifest,
        #[cfg(feature = "qualification")]
        files: Vec::new(),
    })
}

/// Ordinary allocated files of the exact accepted format, on an unindexed
/// stable dataset. Each closed file came from the caller's original exact
/// receipt. Only native SDK fragment metadata is aggregated here.
#[cfg(all(feature = "ordinary-append", feature = "qualification"))]
pub(crate) fn prepare_append_many(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    files: &[crate::modern_staged_writer::VerifiedStagedFile],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    use lance_file::version::ConcreteFileVersion;
    use std::collections::HashSet;
    use crate::modern_staged_writer::MAX_ORDINARY_STAGED_FILES;
    let format = original.data_storage_format.lance_file_format();
    if !matches!(format, ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_2)
        || !original.base_paths.is_empty()
        || original.fragments.is_empty()
        || files.is_empty() || files.len() > MAX_ORDINARY_STAGED_FILES
    {
        return Err(invalid("Unqualified ordinary append base or data files"));
    }
    let mut names = HashSet::with_capacity(files.len());
    let mut fragments = Vec::with_capacity(files.len());
    let mut rows = 0u64;
    for file in files {
        let fragment = file.fragment();
        let path = &fragment.files[0].path;
        if !names.insert(path.as_str()) {
            return Err(invalid("Ordinary append data file allocations repeat"));
        }
        let count = fragment.physical_rows
            .ok_or_else(|| invalid("Closed append stage lacks a physical row count"))?;
        rows = rows.checked_add(count as u64)
            .ok_or_else(|| invalid("Ordinary append row count overflow"))?;
        fragments.push(fragment.clone());
    }
    if original.fragments.iter().any(|fragment| {
        fragment.deletion_file.is_some()
            || !fragment.overlays.is_empty()
            || fragment.files.iter().any(|file| names.contains(file.path.as_str()))
    }) {
        return Err(invalid("Unqualified ordinary append base or overlapping data files"));
    }
    let previous_fragment_id = original.max_fragment_id
        .ok_or_else(|| invalid("Ordinary append requires an existing fragment ID"))?;
    let next_fragment_id = previous_fragment_id.checked_add(files.len() as u32)
        .ok_or_else(|| invalid("Ordinary append exhausted fragment IDs"))?;
    let next_row_id = original.next_row_id.checked_add(rows)
        .ok_or_else(|| invalid("Ordinary append exhausted the stable row-ID range"))?;
    let expected_fragments = original.fragments.len().checked_add(fragments.len())
        .ok_or_else(|| invalid("Ordinary append fragment count overflow"))?;
    let mut candidate = build_ordinary_change(
        original,
        source_manifest_sha256,
        Operation::Append { fragments: fragments.clone() },
        intent_id,
        transaction_id,
        timestamp_nanos,
        metadata_budget,
    )?;
    let manifest = &candidate.manifest;
    if manifest.schema.fields != original.schema.fields
        || manifest.schema.metadata != original.schema.metadata
        || manifest.fragments.len() != expected_fragments
        || manifest.fragments[..original.fragments.len()] != original.fragments[..]
        || manifest.max_fragment_id != Some(next_fragment_id)
        || manifest.next_row_id != next_row_id
        || !manifest.fragments[original.fragments.len()..].iter().zip(&fragments).enumerate()
            .all(|(index, (actual, staged))| {
                actual.id == u64::from(previous_fragment_id) + 1 + index as u64
                    && actual.physical_rows == staged.physical_rows
                    && actual.files == staged.files
                    && actual.row_id_meta.is_some()
                    && actual.created_at_version_meta.is_some()
                    && actual.last_updated_at_version_meta.is_some()
                    && actual.deletion_file.is_none()
            })
    {
        return Err(invalid("Official append candidate changed inherited objects or row identity"));
    }
    candidate.files = files.to_vec();
    Ok(candidate)
}
