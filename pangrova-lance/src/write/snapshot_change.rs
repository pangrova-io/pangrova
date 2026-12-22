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

#[cfg(feature = "official-candidate")]
#[path = "row_update.rs"]
pub(crate) mod ordinary_row_update;

/// Assemble one official initial transaction and manifest from independently
/// verified SDK file descriptors in the original elected order. This function
/// has no storage, catalog, publication, or provider-side operations.
pub(crate) fn build_initial_snapshot(
    schema: lance_core::datatypes::Schema,
    fragments: Vec<lance_table::format::Fragment>,
    rows: u64,
    format: lance_file::version::ConcreteFileVersion,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<(Transaction, Vec<u8>, Manifest)> {
    use lance_table::format::DataStorageFormat;
    if transaction_id.is_nil() || timestamp_nanos == 0
        || intent_id.len() != 64
        || !intent_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || metadata_budget == 0 || metadata_budget > crate::read::physical_file::METADATA_BUDGET
    {
        return Err(invalid("Initial Dataset requires its durable intent and metadata bound"));
    }
    let operation = Operation::Overwrite {
        fragments: fragments.clone(),
        schema: schema.clone(),
        config_upsert_values: None,
        initial_bases: None,
    };
    validate_operation(None, &operation)?;
    let uuid = transaction_id.hyphenated().to_string();
    let transaction = TransactionBuilder::new(0, operation)
        .uuid(uuid.clone()).tag(Some(intent_id.to_owned())).build();
    let transaction_file = format!("0-{uuid}.txn");
    let config = ManifestBuildConfig::new()
        .with_timestamp_nanos(timestamp_nanos)
        .with_use_stable_row_ids(true)
        .with_activate_non_reusable_field_ids(true)
        .with_storage_format(DataStorageFormat::new(format))
        .with_disable_transaction_file(false);
    let (manifest, indices) = transaction.build_manifest(None, vec![], &transaction_file, &config)?;
    if !indices.is_empty()
        || manifest.version != 1
        || !manifest.uses_stable_row_ids()
        || !manifest.uses_non_reusable_field_ids()
        || manifest.next_row_id != rows
        || manifest.schema.fields != schema.fields
        || manifest.schema.metadata != schema.metadata
        || manifest.data_storage_format.lance_file_format() != format
        || manifest.timestamp_nanos != timestamp_nanos
        || manifest.tag.as_deref() != Some(intent_id)
        || manifest.transaction_file.as_deref() != Some(transaction_file.as_str())
        || manifest.fragments.len() != fragments.len()
        || !manifest.fragments.iter().zip(&fragments).enumerate().all(|(index, (actual, staged))| {
            actual.id == index as u64 && actual.files == staged.files
                && actual.physical_rows == staged.physical_rows
                && actual.row_id_meta.is_some()
                && actual.created_at_version_meta.is_some()
                && actual.last_updated_at_version_meta.is_some()
                && actual.deletion_file.is_none()
        })
    {
        return Err(Error::invalid_input("SDK initial candidate differs from the completed stage"));
    }
    let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
    if transaction_bytes.is_empty() || transaction_bytes.len() as u64 > metadata_budget {
        return Err(Error::invalid_input("Initial transaction exceeds its metadata budget"));
    }
    Ok((transaction, transaction_bytes, manifest))
}

/// Decode the official immutable accepted manifest after the host's version-pinned S3 or OSS
/// read. Only the stable ordinary V2.0 append cohort is admitted.
#[cfg(all(test, feature = "official-candidate"))]
pub(crate) async fn read_original_ordinary_base(
    bytes: &[u8],
    reference: &crate::canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef,
) -> Result<Manifest> {
    Ok(read_ordinary_write_base(bytes, reference, false).await?.0)
}

/// A stable mutation may consume the DATA side of one exact observed BTree.
/// Ordinary APPEND and OVERWRITE cannot retire it through this path.
#[cfg(feature = "official-candidate")]
pub(crate) async fn read_ordinary_write_base(
    bytes: &[u8],
    reference: &crate::canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef,
    mutation: bool,
) -> Result<(Manifest, Option<ordinary_row_update::InvalidatedBtree>)> {
    use lance_file::version::ConcreteFileVersion;
    use object_store::{memory::InMemory, path::Path, ObjectStoreExt};
    use sha2::{Digest, Sha256};
    use std::sync::Arc;
    let expected = crate::table::managed_reference::exact_digest32(reference.manifest_sha256.as_ref())
        .map_err(Error::invalid_input)?;
    let schema_fence = crate::table::managed_reference::exact_digest32(reference.physical_schema_sha256.as_ref())
        .map_err(Error::invalid_input)?;
    crate::table::managed_reference::ordinary_provider(&reference.dataset_uri).map_err(Error::invalid_input)?;
    if bytes.is_empty() || bytes.len() > 8 * 1024 * 1024 || bytes.len() as u64 != reference.size_bytes
        || <[u8; 32]>::from(Sha256::digest(bytes)) != expected || reference.version == 0
        || reference.exact_revision_scope_sha256.len() != 32
        || reference.naming_scheme != "V2" || reference.membership_id.len() != 64 {
        return Err(invalid("Original APPEND manifest differs from its exact accepted bytes"));
    }
    let path = Path::from("accepted.manifest");
    let storage = Arc::new(InMemory::new());
    storage.put(&path, bytes.to_vec().into()).await?;
    let sdk = crate::storage::sdk::scoped_lance_store(storage);
    let mut original = lance_table::io::manifest::read_manifest(&sdk, &path, Some(reference.size_bytes)).await?;
    let arrow = arrow_schema::Schema::from(&original.schema);
    if original.version != reference.version || original.tag.as_ref() != Some(&reference.membership_id)
        || crate::read::physical_file::legacy_digest(&arrow)? != schema_fence
        || original.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_0
        || !original.uses_stable_row_ids() || !original.uses_non_reusable_field_ids()
        || original.branch.is_some() || !original.base_paths.is_empty()
        || original.fragments.iter().any(|fragment| {
            !fragment.overlays.is_empty()
                || fragment.physical_rows.is_none() || fragment.row_id_meta.is_none()
                || fragment.files.len() != 1
        }) {
        return Err(invalid("Original APPEND requires its unchanged ordinary V2.0 lineage"));
    }
    let retirement = if original.index_section.is_some() {
        if !mutation || !reference.dataset_uri.starts_with("s3://") {
            return Err(invalid("Indexed ordinary source requires its S3 stable mutation"));
        }
        use lance_table::io::commit::{ManifestLocation, ManifestNamingScheme};
        let location = ManifestLocation {
            version: reference.version, path, size: Some(reference.size_bytes),
            naming_scheme: ManifestNamingScheme::V2, e_tag: None,
            identity: Some(reference.membership_id.clone()), last_modified: None,
        };
        let indices = lance_table::io::manifest::read_manifest_indexes(&sdk, &location, &original).await?;
        use ordinary_row_update::InvalidatedBtree;
        if matches!(indices.as_slice(), [segment] if segment.dataset_version.checked_add(2) == Some(original.version)) {
            let position = original.transaction_section.filter(|position| *position < bytes.len())
                .ok_or_else(|| invalid("Remapped BTree requires its embedded SDK transaction"))?;
            let reader = sdk.open_with_size(&location.path, bytes.len()).await?;
            let embedded: pb::Transaction = lance_io::utils::read_message(reader.as_ref(), position).await?;
            Some(InvalidatedBtree::from_remap(&mut original, &indices, &Transaction::try_from(embedded)?)?)
        } else {
            Some(InvalidatedBtree::from_original(&mut original, &indices)?)
        }
    } else { None };
    ordinary_append_rows(&original)?;
    Ok((original, retirement))
}

/// Initial and append-only fragments have disjoint ascending ID ranges.
/// A RewriteRows commit can move an old ID to a new physical address.
/// Validate the complete live population in that case, including tombstones.
#[cfg(feature = "official-candidate")]
fn ordinary_append_rows(base: &Manifest) -> Result<u64> {
    use lance_table::{format::RowIdMeta, rowids::{read_row_ids, RowIdSequence}};
    let facts = crate::write::preparation::managed_manifest_facts(base).map_err(Error::invalid_input)?;
    let mut frontier = 0;
    for fragment in base.fragments.iter() {
        let Some(RowIdMeta::Inline(bytes)) = fragment.row_id_meta.as_ref() else {
            return Err(invalid("Ordinary APPEND requires inline stable row IDs"));
        };
        let ids = read_row_ids(bytes)?;
        let start = ids.iter().next().ok_or_else(|| invalid("Empty ordinary APPEND fragment"))?;
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Missing ordinary APPEND row count"))?;
        let end = start.checked_add(rows as u64).ok_or_else(|| invalid("Ordinary APPEND ID overflow"))?;
        if start < frontier || end > base.next_row_id || ids != RowIdSequence::from(start..end) {
            ordinary_row_update::require_unique_live_ids(base, facts.visible_rows)?;
            break;
        }
        frontier = end;
    }
    Ok(facts.visible_rows)
}

/// The original, independently selected DATA and TRANSACTION objects. The
/// caller supplies the exact immutable handles from its joined storage owner,
/// not a latest lookup. This is only SDK input metadata, not an authority.
#[cfg(feature = "official-candidate")]
pub(crate) struct OriginalInitialWinner {
    // Original consecutive DATA receipts in task ordinal order; empty has none.
    pub(crate) data: Vec<(crate::storage::exact_object::ExactObject, [u8; 32])>,
    pub(crate) transaction: crate::storage::exact_object::ExactObject,
    pub(crate) transaction_sha256: [u8; 32],
    pub(crate) expected_uuid: Uuid,
    pub(crate) rows: u64,
}

#[cfg(feature = "official-candidate")]
async fn read_original_transaction(winner: &OriginalInitialWinner, max_bytes: u64, read_version: u64)
        -> Result<Transaction> {
    use futures::TryStreamExt;
    use sha2::{Digest, Sha256};
    let size = winner.transaction.size();
    if size == 0 || size > max_bytes || size > 1024 * 1024 {
        return Err(invalid("Original initial transaction exceeds its issued extent"));
    }
    let mut bytes = Vec::with_capacity(size as usize);
    let mut digest = Sha256::new();
    let mut stream = winner.transaction.stream_range(0..size, 64 * 1024).await?;
    while let Some(chunk) = stream.try_next().await? {
        digest.update(&chunk);
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 != size || <[u8; 32]>::from(digest.finalize()) != winner.transaction_sha256 {
        return Err(invalid("Original initial transaction bytes differ from the retained receipt"));
    }
    let message = pb::Transaction::decode(bytes.as_slice())
        .map_err(|error| Error::invalid_input(error.to_string()))?;
    let transaction = Transaction::try_from(message)?;
    if transaction.read_version != read_version || winner.expected_uuid.is_nil()
        || transaction.uuid != winner.expected_uuid.hyphenated().to_string() || transaction.tag.is_some()
    {
        return Err(invalid("Original initial transaction identity differs from its elected attempt"));
    }
    Ok(transaction)
}

#[cfg(feature = "official-candidate")]
async fn require_original_initial_data(
    root: &object_store::path::Path,
    original: &(crate::storage::exact_object::ExactObject, [u8; 32]),
    schema: &lance_core::datatypes::Schema,
    fragment: &lance_table::format::Fragment,
    rows: u64,
    schema_fence: [u8; 32],
    metadata_budget: u64,
    frozen_rows: Option<&mut crate::write::frozen_stage_rows::FrozenStageRowExpectation<'_>>,
) -> Result<()> {
    use futures::TryStreamExt;
    use lance_file::{version::ConcreteFileVersion, versions};
    use lance_table::format::{DataFile, Fragment};
    use sha2::{Digest, Sha256};
    let (data, data_sha256) = original;
    let size = data.size();
    if size == 0 || size > 64 * 1024 * 1024 || rows == 0 || fragment.files.len() != 1 {
        return Err(invalid("Original initial DATA extent is missing or exceeds its grant"));
    }
    let name = object_store::path::Path::parse(&fragment.files[0].path)?;
    if name.parts().count() != 1 || name.as_ref() != fragment.files[0].path
        || !name.as_ref().ends_with(".lance")
        || data.location() != &root.clone().join("data").join(name.as_ref())
    {
        return Err(invalid("Original initial transaction does not reference its elected DATA object"));
    }
    let reader = crate::read::physical_file::open_exact_file(data.clone(), ConcreteFileVersion::V2_0,
        rows, Some(schema_fence), metadata_budget).await?;
    if reader.schema().fields != schema.fields || reader.schema().metadata != schema.metadata {
        return Err(invalid("Original initial schema differs from the exact SDK DATA"));
    }
    let rows = usize::try_from(rows)
        .map_err(|_| invalid("Original initial row count exceeds the SDK domain"))?;
    let bytes = std::num::NonZeroU64::new(size).ok_or_else(|| invalid("Missing initial DATA size"))?;
    let (fields, columns) = versions::data_file_columns(ConcreteFileVersion::V2_0, schema);
    let mut expected = Fragment::new(0).with_physical_rows(rows);
    expected.files.push(DataFile::new(name.as_ref(), fields, columns, ConcreteFileVersion::V2_0,
        Some(bytes), None));
    if &expected != fragment {
        return Err(invalid("Original initial fragment differs from the official file descriptor"));
    }
    // Receipts are re-observed independently, one bounded window at a time.
    // The SDK metadata comparison alone is not proof of the actual bytes.
    let mut digest = Sha256::new();
    let mut stream = data.stream_range(0..size, 64 * 1024).await?;
    while let Some(chunk) = stream.try_next().await? {
        digest.update(&chunk);
    }
    if <[u8; 32]>::from(digest.finalize()) != *data_sha256 {
        return Err(invalid("Original initial DATA differs from its retained content digest"));
    }
    if let Some(projection) = frozen_rows {
        projection.observe(&reader).await?;
    }
    Ok(())
}

#[cfg(feature = "official-candidate")]
async fn require_original_winner_data(root: &object_store::path::Path, winner: &OriginalInitialWinner,
        schema: &lance_core::datatypes::Schema, fragments: &[lance_table::format::Fragment],
        schema_fence: [u8; 32], metadata_budget: u64,
        mut frozen_rows: Option<&mut crate::write::frozen_stage_rows::FrozenStageRowExpectation<'_>>) -> Result<()> {
    if fragments.len() != winner.data.len() || winner.data.len() > 256
        || fragments.is_empty() != (winner.rows == 0) {
        return Err(invalid("Original transaction files differ from their ordered durable DATA receipts"));
    }
    let mut total = 0u64;
    for (data, fragment) in winner.data.iter().zip(fragments) {
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Original DATA has no SDK row extent"))? as u64;
        require_original_initial_data(root, data, schema, fragment, rows, schema_fence, metadata_budget,
            frozen_rows.as_deref_mut()).await?;
        total = total.checked_add(rows).ok_or_else(|| invalid("Original file row total overflow"))?;
    }
    if total != winner.rows { return Err(invalid("Original DATA row total differs from its elected task")); }
    Ok(())
}

/// Official initial candidate construction from existing independently reopened
/// winning file+transaction pairs; no new provider object is written here.
#[cfg(all(test, feature = "official-candidate"))]
pub(crate) async fn prepare_initial_from_original_winners(
    root: &object_store::path::Path,
    winners: &[OriginalInitialWinner],
    schema_fence: [u8; 32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    prepare_initial_with_frozen_stage_rows(root, winners, schema_fence, intent_id, transaction_id,
        timestamp_nanos, metadata_budget, None).await
}

#[cfg(feature = "official-candidate")]
pub(crate) async fn prepare_initial_with_frozen_stage_rows(
    root: &object_store::path::Path,
    winners: &[OriginalInitialWinner],
    schema_fence: [u8; 32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
    mut frozen_rows: Option<&mut crate::write::frozen_stage_rows::FrozenStageRowExpectation<'_>>,
) -> Result<PreparedSnapshotChange> {
    use lance_file::version::ConcreteFileVersion;
    use std::collections::HashSet;
    if winners.is_empty() || winners.len() > 256 || metadata_budget == 0 || metadata_budget > 8 * 1024 * 1024 {
        return Err(invalid("Original initial cohort exceeds its bounded metadata grant"));
    }
    let mut schema = None;
    let mut fragments = Vec::with_capacity(winners.len());
    let mut names = HashSet::new();
    let mut rows = 0u64;
    let mut retained_transaction_bytes = 0u64;
    for winner in winners {
        retained_transaction_bytes = retained_transaction_bytes.checked_add(winner.transaction.size())
            .ok_or_else(|| invalid("Original initial metadata size overflow"))?;
        if retained_transaction_bytes > metadata_budget {
            return Err(invalid("Original initial transactions exceed the original metadata budget"));
        }
        let original = read_original_transaction(winner, metadata_budget, 0).await?;
        validate_operation(None, &original.operation)?;
        let Operation::Overwrite { fragments: original_files, schema: original_schema,
            config_upsert_values: None, initial_bases: None } = original.operation
        else { return Err(invalid("Original initial winner is not its official one-file CREATE")); };
        if winner.rows == 0 {
            let arrow = arrow_schema::Schema::from(&original_schema);
            if crate::read::physical_file::legacy_digest(&arrow)? != schema_fence {
                return Err(invalid("Original empty winner schema fence differs"));
            }
        }
        require_original_winner_data(root, winner, &original_schema, &original_files,
            schema_fence, metadata_budget, frozen_rows.as_deref_mut()).await?;
        if original_files.len() > 256 - fragments.len() || original_files.iter().any(|fragment| {
            !names.insert(fragment.files[0].path.clone())
        }) {
            return Err(invalid("Original initial winners exceed their bounded data files"));
        }
        if let Some(first) = &schema {
            let first: &lance_core::datatypes::Schema = first;
            if first.fields != original_schema.fields || first.metadata != original_schema.metadata {
                return Err(invalid("Original initial winners differ in their official field identity"));
            }
        } else {
            schema = Some(original_schema);
        }
        rows = rows.checked_add(winner.rows).ok_or_else(|| invalid("Original initial row count overflow"))?;
        fragments.extend(original_files);
    }
    let (transaction, transaction_bytes, manifest) = build_initial_snapshot(
        schema.ok_or_else(|| invalid("Original initial schema is unavailable"))?, fragments, rows,
        ConcreteFileVersion::V2_0, intent_id, transaction_id, timestamp_nanos, metadata_budget,
    )?;
    Ok(PreparedSnapshotChange {
        // Initial CREATE has no accepted parent. This private candidate
        // explicitly carries no source manifest identity.
        source_manifest_sha256: [0; 32],
        transaction,
        transaction_bytes,
        manifest,
        #[cfg(feature = "qualification")]
        files: Vec::new(),
    })
}

/// Official APPEND and OVERWRITE aggregation of the actual independently reopened elected
/// DATA+TRANSACTION versions. The base supplies every existing field/row ID.
#[cfg(all(test, feature = "official-candidate"))]
pub(crate) async fn prepare_existing_from_original_winners(
    operation: crate::canonical::pangrova::protocol::v2::LanceWriteOperation,
    root: &object_store::path::Path,
    base: &Manifest,
    source_manifest_sha256: [u8; 32],
    base_manifest_bytes: u64,
    winners: &[OriginalInitialWinner],
    schema_fence: [u8; 32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<(PreparedSnapshotChange, u64)> {
    prepare_existing_with_frozen_stage_rows(operation, root, base, source_manifest_sha256, base_manifest_bytes,
        winners, schema_fence, intent_id, transaction_id, timestamp_nanos, metadata_budget, None).await
}

#[cfg(feature = "official-candidate")]
pub(crate) async fn prepare_existing_with_frozen_stage_rows(
    operation: crate::canonical::pangrova::protocol::v2::LanceWriteOperation,
    root: &object_store::path::Path,
    base: &Manifest,
    source_manifest_sha256: [u8; 32],
    base_manifest_bytes: u64,
    winners: &[OriginalInitialWinner],
    schema_fence: [u8; 32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
    frozen_rows: Option<&mut crate::write::frozen_stage_rows::FrozenStageRowExpectation<'_>>,
) -> Result<(PreparedSnapshotChange, u64)> {
    use crate::canonical::pangrova::protocol::v2::LanceWriteOperation;
    let (schema, fragments, rows) = reopen_winners(
        operation, root, base, base_manifest_bytes, winners, schema_fence, metadata_budget, frozen_rows,
    ).await?;
    if operation == LanceWriteOperation::Overwrite {
        let candidate = prepare_replacement_fragments(base, source_manifest_sha256, schema, fragments,
            rows, intent_id, transaction_id, timestamp_nanos, metadata_budget)?;
        return Ok((candidate, rows));
    }
    let base_rows = ordinary_append_rows(base)?;
    let candidate = prepare_append_fragments(base, source_manifest_sha256, fragments, rows,
        intent_id, transaction_id, timestamp_nanos, metadata_budget)?;
    let total = base_rows.checked_add(rows).ok_or_else(|| invalid("Original APPEND total row count overflow"))?;
    if ordinary_append_rows(&candidate.manifest)? != total {
        return Err(invalid("SDK APPEND differs from its expected live row count"));
    }
    Ok((candidate, total))
}

/// Authenticate each selected transaction and DATA descriptor before any
/// logical operation attaches row identity to those physical rows.
#[cfg(feature = "official-candidate")]
async fn reopen_winners(
    operation: crate::canonical::pangrova::protocol::v2::LanceWriteOperation,
    root: &object_store::path::Path,
    base: &Manifest,
    base_manifest_bytes: u64,
    winners: &[OriginalInitialWinner],
    schema_fence: [u8; 32],
    metadata_budget: u64,
    mut frozen_rows: Option<&mut crate::write::frozen_stage_rows::FrozenStageRowExpectation<'_>>,
) -> Result<(lance_core::datatypes::Schema, Vec<lance_table::format::Fragment>, u64)> {
    if winners.is_empty() || winners.len() > 256 || metadata_budget == 0 || metadata_budget > 8 * 1024 * 1024 {
        return Err(invalid("Original APPEND exceeds its bounded metadata grant"));
    }
    use crate::canonical::pangrova::protocol::v2::LanceWriteOperation;
    let schema = match operation {
        LanceWriteOperation::Append => base.schema.clone(),
        LanceWriteOperation::Overwrite => replacement_schema(base)?,
        _ => return Err(invalid("Existing ordinary Dataset requires APPEND or OVERWRITE")),
    };
    let mut fragments = Vec::with_capacity(winners.len());
    let mut retained = base_manifest_bytes;
    let mut rows = 0u64;
    for winner in winners {
        retained = retained.checked_add(winner.transaction.size())
            .ok_or_else(|| invalid("Original APPEND metadata extent overflow"))?;
        if retained > metadata_budget {
            return Err(invalid("Original APPEND metadata exceeds its admitted extent"));
        }
        let transaction = read_original_transaction(winner, metadata_budget, base.version).await?;
        validate_operation(Some(base), &transaction.operation)?;
        let original_files = match (operation, transaction.operation) {
            (LanceWriteOperation::Append, Operation::Append { fragments }) => fragments,
            (LanceWriteOperation::Overwrite, Operation::Overwrite {
                fragments, schema: staged, config_upsert_values: None, initial_bases: None,
            }) if staged.fields == schema.fields && staged.metadata == schema.metadata => fragments,
            _ => return Err(invalid("Ordinary winner differs from the original operation or field allocation")),
        };
        require_original_winner_data(root, winner, &schema, &original_files, schema_fence, metadata_budget,
            frozen_rows.as_deref_mut()).await?;
        if original_files.len() > 256 - fragments.len() {
            return Err(invalid("Original APPEND exceeds its bounded DATA file cohort"));
        }
        rows = rows.checked_add(winner.rows).ok_or_else(|| invalid("Original APPEND row count overflow"))?;
        fragments.extend(original_files);
    }
    Ok((schema, fragments, rows))
}

#[cfg(all(test, feature = "official-candidate"))]
pub(crate) mod initial_ordinary_tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::LanceWriteOperation;
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
    use sha2::{Digest, Sha256};
    use std::sync::Arc;

    // The test stores only the SDK's actual transaction bytes. No DATA object
    // or receipt is invented for an empty stage.
    async fn empty_winner(store: &Arc<dyn ObjectStore>, root: &Path, name: &str,
            schema: &lance_core::datatypes::Schema, version: u64, overwrite: bool) -> OriginalInitialWinner {
        let operation = if overwrite {
            Operation::Overwrite { fragments: Vec::new(), schema: schema.clone(),
                config_upsert_values: None, initial_bases: None }
        } else { Operation::Append { fragments: Vec::new() } };
        let expected_uuid = Uuid::new_v4();
        let transaction = TransactionBuilder::new(version, operation)
            .uuid(expected_uuid.hyphenated().to_string()).build();
        let bytes = pb::Transaction::try_from(&transaction).unwrap().encode_to_vec();
        let transaction_sha256: [u8; 32] = Sha256::digest(&bytes).into();
        let path = root.clone().join(name);
        store.put(&path, bytes.into()).await.unwrap();
        let transaction = crate::storage::exact_object::ExactObject::new(store.clone(),
            crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap(),
            64 * 1024).unwrap();
        OriginalInitialWinner { data: Vec::new(), transaction, transaction_sha256, expected_uuid, rows: 0 }
    }

    pub(crate) fn accepted_ref(uri: &str, version: u64, member: &str, schema: [u8; 32],
            candidate: &FrozenSnapshotCandidate)
            -> crate::canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef {
        use crate::canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, Checksum, checksum};
        AcceptedSourceSnapshotRef {
            dataset_uri: uri.into(), version, membership_id: member.into(), naming_scheme: "V2".into(),
            manifest_sha256: Some(Checksum { algorithm: checksum::Algorithm::Sha256 as i32,
                digest: candidate.candidate_manifest_sha256.to_vec() }),
            physical_schema_sha256: Some(Checksum { algorithm: checksum::Algorithm::Sha256 as i32,
                digest: schema.to_vec() }), size_bytes: candidate.manifest_bytes.len() as u64,
            exact_revision_scope_sha256: vec![7; 32], ..Default::default()
        }
    }

    pub(crate) async fn require_official_stage_candidate_file_projection() {
        use arrow_array::{TimestampMicrosecondArray, TimestampNanosecondArray};
        require_official_file_timestamp(Arc::new(TimestampMicrosecondArray::from(vec![-1, -1]))).await;
        require_official_file_timestamp(Arc::new(TimestampNanosecondArray::from(vec![-1_000, -1_000]))).await;
    }

    async fn require_official_file_timestamp(physical_created_at: arrow_array::ArrayRef) {
        use crate::write::frozen_stage_rows::{FrozenStageRowExpectation, FrozenStageRows};
        use crate::write::staged_writer::ModernStagedWriter;
        use arrow_array::StructArray;
        use arrow_schema::Fields;
        use lance_file::version::ConcreteFileVersion;

        let fields: Fields = vec![
            Field::new("uri", DataType::Utf8, false),
            Field::new("mime_type", DataType::Utf8, false),
            Field::new("size", DataType::Int64, false),
            Field::new("checksum", DataType::Utf8, false),
            Field::new("created_at", physical_created_at.data_type().clone(), false),
        ].into();
        let arrow = Arc::new(ArrowSchema::new(vec![
            Field::new("file_value", DataType::Struct(fields.clone()), false),
        ]));
        let uri = format!(
            "pangrova-blob://exact/{}/00000000-0000-0000-0000-000000000011/00000000-0000-0000-0000-000000000022/{}/{}",
            "b".repeat(64), "c".repeat(64), "a".repeat(64),
        );
        let checksum = "a".repeat(64);
        let files = StructArray::try_new(fields, vec![
            Arc::new(StringArray::from(vec![uri.as_str(); 2])),
            Arc::new(StringArray::from(vec!["application/octet-stream"; 2])),
            Arc::new(Int64Array::from(vec![15, 15])),
            Arc::new(StringArray::from(vec![checksum.as_str(); 2])),
            physical_created_at,
        ], None).unwrap();
        let batch = RecordBatch::try_new(arrow.clone(), vec![Arc::new(files)]).unwrap();
        let schema = ModernStagedWriter::initial_dataset_schema(arrow.as_ref()).unwrap();
        let schema_fence = crate::read::physical_file::legacy_digest(arrow.as_ref()).unwrap();
        let mut writer = ModernStagedWriter::open_for_accepted_schema(&std::env::temp_dir(),
            1024 * 1024, 64 * 1024, ConcreteFileVersion::V2_0, &schema).unwrap();
        writer.write(&batch).await.unwrap();
        writer.finish().await.unwrap().unwrap();
        let (stage, facts) = writer.into_completed_local_file()
            .unwrap_or_else(|_| panic!("Official Stage FILE writer did not close"));
        let mut bytes = Vec::new();
        stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
        let digest = Sha256::digest(&bytes).into();
        let filename = "frozen-stage.lance";
        let fragment = facts.fragment_after_readback(&schema, ConcreteFileVersion::V2_0, filename, digest)
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = Path::from("stage-file");
        let data_path = root.clone().join("data").join(filename);
        store.put(&data_path, bytes.into()).await.unwrap();
        let data = crate::storage::exact_object::ExactObject::new(store.clone(),
            crate::table::control_metadata::observe(store.as_ref(), &data_path, None).await.unwrap(),
            64 * 1024).unwrap();
        stage.close().unwrap();

        let attempt = Uuid::new_v4();
        let transaction = TransactionBuilder::new(0, Operation::Overwrite {
            fragments: vec![fragment], schema, config_upsert_values: None, initial_bases: None,
        }).uuid(attempt.hyphenated().to_string()).build();
        let bytes = pb::Transaction::try_from(&transaction).unwrap().encode_to_vec();
        let transaction_sha256 = Sha256::digest(&bytes).into();
        let transaction_path = root.clone().join("original-stage.pb");
        store.put(&transaction_path, bytes.into()).await.unwrap();
        let transaction = crate::storage::exact_object::ExactObject::new(store.clone(),
            crate::table::control_metadata::observe(store.as_ref(), &transaction_path, None).await.unwrap(),
            64 * 1024).unwrap();
        let winners = [OriginalInitialWinner { data: vec![(data, digest)], transaction,
            transaction_sha256, expected_uuid: attempt, rows: 2 }];

        let mut expected = [0u8; 32];
        let hex = "1fb0a2cab952effa01b54ed195941c09f7d97cc75a090ed8f948459049a9f123";
        for (index, item) in expected.iter_mut().enumerate() {
            *item = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).unwrap();
        }
        for (column, rows, projection, matches) in [
            ("file_value", 2, expected, true),
            ("file_value", 2, [0; 32], false),
            ("file_value", 1, expected, false),
            ("not_in_original_schema", 2, expected, false),
        ] {
            let mut frozen = FrozenStageRowExpectation {
                column, expected_sha256: projection, rows: FrozenStageRows::new(rows).unwrap(),
            };
            let candidate = prepare_initial_with_frozen_stage_rows(&root, &winners, schema_fence,
                &"a".repeat(64), Uuid::new_v4(), 1_765_000_000_000_000_000, 8 * 1024 * 1024,
                Some(&mut frozen)).await;
            let result = candidate.and_then(|prepared| {
                assert_eq!(prepared.manifest.next_row_id, 2);
                frozen.require_match()
            });
            if matches {
                assert_eq!(result.unwrap(), expected);
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[test]
    fn official_v20_initial_candidate_reopens_original_two_file_transaction_cohort() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async {
            require_official_stage_candidate_file_projection().await;
            use crate::write::staged_writer::ModernStagedWriter;
            use lance_file::version::ConcreteFileVersion;
            let arrow = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
            ]));
            let schema = ModernStagedWriter::initial_dataset_schema(arrow.as_ref()).unwrap();
            let schema_fence = crate::read::physical_file::legacy_digest(arrow.as_ref()).unwrap();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let root = Path::from("original");
            let mut winners = Vec::new();
            let mut data_files = Vec::new();
            let mut fragments = Vec::new();
            for ordinal in 0..2 {
                let mut writer = ModernStagedWriter::open_for_accepted_schema(&std::env::temp_dir(),
                    1024 * 1024, 64 * 1024, ConcreteFileVersion::V2_0, &schema).unwrap();
                let batch = RecordBatch::try_new(arrow.clone(), vec![
                    Arc::new(Int64Array::from(vec![ordinal * 3 + 1, ordinal * 3 + 2, ordinal * 3 + 3])),
                    Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
                ]).unwrap();
                writer.write(&batch).await.unwrap();
                let summary = writer.finish().await.unwrap().unwrap();
                let (stage, staged_facts) = writer.into_completed_local_file()
                    .unwrap_or_else(|_| panic!("Official completed owner cannot be transferred"));
                let mut bytes = Vec::new();
                stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
                let data_sha256: [u8; 32] = Sha256::digest(&bytes).into();
                assert_eq!(summary.num_rows, staged_facts.summary.num_rows);
                assert_eq!(summary.size_bytes, bytes.len() as u64);
                assert_eq!(staged_facts.content_sha256, data_sha256);
                {
                    use std::io::Read;
                    let mut retained_input = stage.open_completed_input().unwrap();
                    let mut window = [0; 257];
                    let mut digest = Sha256::new();
                    loop {
                        let count = retained_input.read(&mut window).unwrap();
                        if count == 0 { break; }
                        digest.update(&window[..count]);
                    }
                    assert_eq!(<[u8; 32]>::from(digest.finalize()), data_sha256);
                }
                let name = format!("attempt-{ordinal}.lance");
                let data_path = root.clone().join("data").join(name.as_str());
                let fragment = staged_facts.fragment_after_readback(&schema, ConcreteFileVersion::V2_0, &name, data_sha256).unwrap();
                store.put(&data_path, bytes.into()).await.unwrap();
                let data = crate::storage::exact_object::ExactObject::new(store.clone(),
                    crate::table::control_metadata::observe(store.as_ref(), &data_path, None).await.unwrap(),
                    64 * 1024).unwrap();

                stage.close().unwrap();
                stage.close().unwrap(); // Same terminal owner can retry successful local cleanup.
                data_files.push((data, data_sha256));
                fragments.push(fragment);
            }
            let expected_uuid = Uuid::new_v4();
            let transaction = TransactionBuilder::new(0, Operation::Overwrite {
                fragments, schema: schema.clone(), config_upsert_values: None, initial_bases: None,
            }).uuid(expected_uuid.hyphenated().to_string()).build();
            let bytes = pb::Transaction::try_from(&transaction).unwrap().encode_to_vec();
            let transaction_sha256: [u8; 32] = Sha256::digest(&bytes).into();
            let transaction_path = root.clone().join("original-multi.pb");
            store.put(&transaction_path, bytes.into()).await.unwrap();
            let transaction = crate::storage::exact_object::ExactObject::new(store.clone(),
                crate::table::control_metadata::observe(store.as_ref(), &transaction_path, None).await.unwrap(),
                64 * 1024).unwrap();
            winners.push(OriginalInitialWinner { data: data_files, transaction, transaction_sha256,
                expected_uuid, rows: 6 });
            winners.push(empty_winner(&store, &root, "original-empty.pb", &schema, 0, true).await);
            let final_id = Uuid::new_v4();
            let prepared = prepare_initial_from_original_winners(&root, &winners, schema_fence,
                &"a".repeat(64), final_id, 1_765_000_000_000_000_000, 8 * 1024 * 1024).await.unwrap();
            assert_eq!(prepared.manifest.version, 1);
            assert_eq!(prepared.manifest.next_row_id, 6);
            assert_eq!(prepared.manifest.fragments.len(), 2);
            assert!(prepared.manifest.uses_stable_row_ids());
            assert!(prepared.manifest.uses_non_reusable_field_ids());
            assert_eq!(prepared.transaction.read_version, 0);
            let frozen = prepared.freeze_in_memory(8 * 1024 * 1024).await.unwrap();
            assert_eq!(frozen.transaction_uuid, final_id.hyphenated().to_string());
            assert_eq!(frozen.transaction_file, format!("0-{final_id}.txn"));
            assert_eq!(frozen.source_manifest_sha256, [0; 32]);
            assert!(!frozen.manifest_bytes.is_empty());
            assert!(!frozen.transaction_bytes.is_empty());
            // Reopen the actual immutable SDK output as the next accepted base.
            // This is SDK-only lineage qualification; the Catalog CAS has its own integration test.
            use crate::canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, Checksum, checksum};
            let exact = AcceptedSourceSnapshotRef {
                dataset_uri: "oss://bucket/original".into(), version: 1,
                membership_id: "a".repeat(64), naming_scheme: "V2".into(),
                manifest_sha256: Some(Checksum { algorithm: checksum::Algorithm::Sha256 as i32,
                    digest: frozen.candidate_manifest_sha256.to_vec() }),
                physical_schema_sha256: Some(Checksum { algorithm: checksum::Algorithm::Sha256 as i32,
                    digest: schema_fence.to_vec() }),
                size_bytes: frozen.manifest_bytes.len() as u64, exact_revision_scope_sha256: vec![7; 32],
                ..Default::default()
            };
            let base = read_original_ordinary_base(&frozen.manifest_bytes, &exact).await.unwrap();
            let mut retained = base.clone();
            let mut fragments = retained.fragments.as_ref().clone();
            assert_eq!(fragments.len(), 2);
            let first = fragments.remove(0);
            let second = fragments[0].clone();
            retained.fragments = Arc::new(fragments);
            assert_eq!(ordinary_append_rows(&retained).unwrap(), second.physical_rows.unwrap() as u64);
            retained.fragments = Arc::new(vec![second.clone(), second.clone()]);
            assert!(ordinary_append_rows(&retained).is_err());
            retained.fragments = Arc::new(vec![second, first]);
            assert!(ordinary_append_rows(&retained).is_err());
            retained.fragments = Arc::new(Vec::new());
            assert!(retained.next_row_id > 0);
            assert_eq!(ordinary_append_rows(&retained).unwrap(), 0);
            retained = base.clone();
            retained.next_row_id -= 1;
            assert!(ordinary_append_rows(&retained).is_err());
            let replacement = replacement_schema(&base).unwrap();
            assert!(replacement.fields_pre_order().all(|field| field.id > base.max_field_id()));
            let empty = empty_winner(&store, &root, "replace.pb", &replacement, 1, true).await;
            let replaced = prepare_existing_from_original_winners(LanceWriteOperation::Overwrite, &root,
                &base, frozen.candidate_manifest_sha256, frozen.manifest_bytes.len() as u64, &[empty],
                schema_fence, &"b".repeat(64), Uuid::new_v4(), base.timestamp_nanos + 1, 8 << 20).await.unwrap();
            assert_eq!(replaced.1, 0);
            assert_eq!(replaced.0.manifest.next_row_id, base.next_row_id);
            assert!(replaced.0.manifest.fragments.is_empty());
            assert_eq!(replaced.0.manifest.schema.fields, replacement.fields);
            for (name, replace) in [("wrong-operation.pb", false), ("reused-ids.pb", true)] {
                let invalid = empty_winner(&store, &root, name, &base.schema, 1, replace).await;
                assert!(prepare_existing_from_original_winners(LanceWriteOperation::Overwrite, &root,
                    &base, frozen.candidate_manifest_sha256, frozen.manifest_bytes.len() as u64, &[invalid],
                    schema_fence, &"b".repeat(64), Uuid::new_v4(), base.timestamp_nanos + 1, 8 << 20).await.is_err());
            }
            // A SQL table has V2.0 carriers. Dropping its highest visible field
            // must not make the ID available to the next nullable addition.
            let mut projected = base.schema.clone();
            let removed = projected.fields.pop().unwrap();
            let dropped = prepare_field_project(&base, frozen.candidate_manifest_sha256,
                projected, &"b".repeat(64), Uuid::new_v4(), base.timestamp_nanos + 1, 8 << 20).unwrap();
            let dropped_manifest = dropped.manifest.clone();
            let dropped_sha = dropped.freeze_in_memory(8 << 20).await.unwrap().candidate_manifest_sha256;
            let quality = Field::new("quality", DataType::Int64, true);
            let allocate = |id| prepare_nullable_field(&dropped_manifest, dropped_sha, &quality, id,
                &"c".repeat(64), Uuid::new_v4(), base.timestamp_nanos + 2, 8 << 20);
            assert!(allocate(removed.id).is_err());
            let added = allocate(removed.id + 1).unwrap();
            assert_eq!(added.manifest.fragments, base.fragments);
            assert_eq!(added.manifest.max_allocated_field_id, Some(removed.id + 1));
            assert_eq!(added.manifest.data_storage_format.lance_file_format(), ConcreteFileVersion::V2_0);
            assert_eq!(added.freeze_in_memory(8 << 20).await.unwrap().version, base.version + 2);
            let mut s3 = exact.clone();
            s3.dataset_uri = "s3://bucket/original".into();
            assert_eq!(read_original_ordinary_base(&frozen.manifest_bytes, &s3).await.unwrap().version, base.version);
            s3.manifest_sha256.as_mut().unwrap().digest[0] ^= 1;
            assert!(read_original_ordinary_base(&frozen.manifest_bytes, &s3).await.is_err());
            let local = AcceptedSourceSnapshotRef { dataset_uri: "file:///original".into(), ..exact.clone() };
            assert!(read_original_ordinary_base(&frozen.manifest_bytes, &local).await.is_err());
            let mut writer = ModernStagedWriter::open_for_accepted_schema(&std::env::temp_dir(),
                1024 * 1024, 64 * 1024, ConcreteFileVersion::V2_0, &base.schema).unwrap();
            let batch = RecordBatch::try_new(arrow.clone(), vec![
                Arc::new(Int64Array::from(vec![7, 8, 9])),
                Arc::new(StringArray::from(vec![Some("delta"), Some("epsilon"), None])),
            ]).unwrap();
            writer.write(&batch).await.unwrap();
            writer.finish().await.unwrap().unwrap();
            let mut bytes = Vec::new();
            writer.closed_stage().unwrap().transfer_into(&mut bytes, &mut [0; 257]).unwrap();
            let data_sha256: [u8; 32] = Sha256::digest(&bytes).into();
            let name = "append-attempt.lance";
            let data_path = root.clone().join("data").join(name);
            let fragment = writer.closed_facts().unwrap().fragment_after_readback(&base.schema,
                ConcreteFileVersion::V2_0, name, data_sha256).unwrap();
            store.put(&data_path, bytes.into()).await.unwrap();
            let data = crate::storage::exact_object::ExactObject::new(store.clone(),
                crate::table::control_metadata::observe(store.as_ref(), &data_path, None).await.unwrap(),
                64 * 1024).unwrap();
            let expected_uuid = Uuid::new_v4();
            let transaction = TransactionBuilder::new(1, Operation::Append { fragments: vec![fragment] })
                .uuid(expected_uuid.hyphenated().to_string()).build();
            let bytes = pb::Transaction::try_from(&transaction).unwrap().encode_to_vec();
            let transaction_sha256: [u8; 32] = Sha256::digest(&bytes).into();
            let transaction_path = root.clone().join("append-attempt.pb");
            store.put(&transaction_path, bytes.into()).await.unwrap();
            let transaction = crate::storage::exact_object::ExactObject::new(store.clone(),
                crate::table::control_metadata::observe(store.as_ref(), &transaction_path, None).await.unwrap(),
                64 * 1024).unwrap();
            writer.close_completed_stage().unwrap();
            let appended = OriginalInitialWinner { data: vec![(data, data_sha256)], transaction, transaction_sha256,
                expected_uuid, rows: 3 };
            let next_id = Uuid::new_v4();
            let (next, total) = prepare_existing_from_original_winners(LanceWriteOperation::Append, &root, &base,
                frozen.candidate_manifest_sha256, frozen.manifest_bytes.len() as u64, &[appended], schema_fence,
                &"b".repeat(64), next_id, 1_765_000_000_001_000_000, 8 * 1024 * 1024).await.unwrap();
            assert_eq!(total, 9);
            assert_eq!(next.manifest.version, 2);
            assert_eq!(next.manifest.next_row_id, 9);
            assert_eq!(next.transaction.read_version, 1);
            assert_eq!(next.manifest.fragments[..2], base.fragments[..]);
            assert_eq!(next.manifest.fragments.len(), 3);
            let actual = next.freeze_in_memory(8 * 1024 * 1024).await.unwrap();
            assert_eq!(actual.transaction_file, format!("1-{next_id}.txn"));
            assert_eq!(actual.source_manifest_sha256, frozen.candidate_manifest_sha256);

            // A zero-row APPEND still contributes its one real sidecar, but
            // the official aggregate retains the exact previous fragments/IDs.
            let exact = accepted_ref("oss://bucket/original", 2, &"b".repeat(64), schema_fence, &actual);
            let parent = read_original_ordinary_base(&actual.manifest_bytes, &exact).await.unwrap();
            let empty = empty_winner(&store, &root, "empty-on-data.pb", &parent.schema, 2, false).await;
            let (no_rows, total) = prepare_existing_from_original_winners(LanceWriteOperation::Append, &root, &parent,
                actual.candidate_manifest_sha256, actual.manifest_bytes.len() as u64, &[empty], schema_fence,
                &"c".repeat(64), Uuid::new_v4(), 1_765_000_000_002_000_000, 8 * 1024 * 1024).await.unwrap();
            assert_eq!(total, 9);
            assert_eq!(no_rows.manifest.fragments, parent.fragments);
            assert_eq!(no_rows.manifest.next_row_id, parent.next_row_id);
            assert_eq!(no_rows.manifest.max_fragment_id, parent.max_fragment_id);
            assert_eq!(no_rows.manifest.version, 3);
            no_rows.freeze_in_memory(8 * 1024 * 1024).await.unwrap();

            // Entirely empty CREATE and APPEND must keep the original field
            // and row allocation, then an actual first data file starts at
            // the official stable row-ID origin.
            let empty_root = Path::from("original-empty");
            let empty = empty_winner(&store, &empty_root, "create.pb", &schema, 0, true).await;
            let candidate = prepare_initial_from_original_winners(&empty_root, &[empty], schema_fence,
                &"d".repeat(64), Uuid::new_v4(), 1_765_000_000_003_000_000, 8 * 1024 * 1024).await.unwrap();
            assert!(candidate.manifest.fragments.is_empty());
            assert_eq!(candidate.manifest.next_row_id, 0);
            let frozen_empty = candidate.freeze_in_memory(8 * 1024 * 1024).await.unwrap();
            let exact = accepted_ref("oss://bucket/original-empty", 1, &"d".repeat(64), schema_fence, &frozen_empty);
            let initial = read_original_ordinary_base(&frozen_empty.manifest_bytes, &exact).await.unwrap();
            let empty = empty_winner(&store, &empty_root, "append-empty.pb", &initial.schema, 1, false).await;
            let (candidate, total) = prepare_existing_from_original_winners(LanceWriteOperation::Append, &empty_root, &initial,
                frozen_empty.candidate_manifest_sha256, frozen_empty.manifest_bytes.len() as u64, &[empty], schema_fence,
                &"e".repeat(64), Uuid::new_v4(), 1_765_000_000_004_000_000, 8 * 1024 * 1024).await.unwrap();
            assert_eq!(total, 0);
            assert!(candidate.manifest.fragments.is_empty());
            assert_eq!(candidate.manifest.max_fragment_id, initial.max_fragment_id);
            let frozen_empty = candidate.freeze_in_memory(8 * 1024 * 1024).await.unwrap();
            let exact = accepted_ref("oss://bucket/original-empty", 2, &"e".repeat(64), schema_fence, &frozen_empty);
            let initial = read_original_ordinary_base(&frozen_empty.manifest_bytes, &exact).await.unwrap();
            let mut writer = ModernStagedWriter::open_for_accepted_schema(&std::env::temp_dir(),
                1024 * 1024, 64 * 1024, ConcreteFileVersion::V2_0, &initial.schema).unwrap();
            let batch = RecordBatch::try_new(arrow.clone(), vec![
                Arc::new(Int64Array::from(vec![19, 23, 29])),
                Arc::new(StringArray::from(vec![Some("first"), None, Some("third")])),
            ]).unwrap();
            writer.write(&batch).await.unwrap();
            writer.finish().await.unwrap().unwrap();
            let mut bytes = Vec::new();
            writer.closed_stage().unwrap().transfer_into(&mut bytes, &mut [0; 257]).unwrap();
            let data_sha256: [u8; 32] = Sha256::digest(&bytes).into();
            let name = "first.lance";
            let path = empty_root.clone().join("data").join(name);
            let fragment = writer.closed_facts().unwrap().fragment_after_readback(&initial.schema,
                ConcreteFileVersion::V2_0, name, data_sha256).unwrap();
            store.put(&path, bytes.into()).await.unwrap();
            let data = crate::storage::exact_object::ExactObject::new(store.clone(),
                crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap(),
                64 * 1024).unwrap();
            let expected_uuid = Uuid::new_v4();
            let transaction = TransactionBuilder::new(2, Operation::Append { fragments: vec![fragment] })
                .uuid(expected_uuid.hyphenated().to_string()).build();
            let bytes = pb::Transaction::try_from(&transaction).unwrap().encode_to_vec();
            let transaction_sha256: [u8; 32] = Sha256::digest(&bytes).into();
            let path = empty_root.clone().join("append-first.pb");
            store.put(&path, bytes.into()).await.unwrap();
            let transaction = crate::storage::exact_object::ExactObject::new(store.clone(),
                crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap(),
                64 * 1024).unwrap();
            writer.close_completed_stage().unwrap();
            let positive = OriginalInitialWinner { data: vec![(data, data_sha256)], transaction,
                transaction_sha256, expected_uuid, rows: 3 };
            let empty = empty_winner(&store, &empty_root, "mixed-empty.pb", &initial.schema, 2, false).await;
            let (first_data, total) = prepare_existing_from_original_winners(LanceWriteOperation::Append, &empty_root, &initial,
                frozen_empty.candidate_manifest_sha256, frozen_empty.manifest_bytes.len() as u64,
                &[empty, positive], schema_fence, &"f".repeat(64), Uuid::new_v4(),
                1_765_000_000_005_000_000, 8 * 1024 * 1024).await.unwrap();
            assert_eq!(total, 3);
            assert_eq!(first_data.manifest.next_row_id, 3);
            assert_eq!(first_data.manifest.fragments.len(), 1);
            assert_eq!(first_data.manifest.fragments[0].id,
                initial.max_fragment_id.map_or(0, |id| u64::from(id) + 1));
            assert_eq!(first_data.manifest.version, 3);
            first_data.freeze_in_memory(8 * 1024 * 1024).await.unwrap();
        });
    }
}

pub(crate) struct PreparedSnapshotChange {
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) transaction: Transaction,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) manifest: Manifest,
    // Only the qualification staging path carries file receipts here.
    // Production mutation candidates do not own staged payloads.
    #[cfg(feature = "qualification")]
    pub(crate) files: Vec<crate::write::staged_writer::VerifiedStagedFile>,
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
        let stage = crate::write::physical_stage::FileStage::new(parent, manifest_budget)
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
            crate::write::physical_stage::BoundedStore::private_metadata(object.clone(), budget));
        self.freeze_into(storage, &object, budget).await
    }

    fn manifest_budget(&self, metadata_budget: u64) -> Result<u64> {
        if self.transaction_bytes.is_empty() || metadata_budget > crate::read::physical_file::METADATA_BUDGET {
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
        let sdk = crate::storage::sdk::scoped_lance_store(storage.clone());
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
    use crate::read::schema_projection::select_schema;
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
        // Lance 15 supports metadata-only nulls on V2. The ordinary production
        // writer emits V2.0 and the independent modern writer emits V2.2.
        || !matches!(original.data_storage_format.lance_file_format(),
            ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_2)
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

/// Prepare one newly allocated nullable scalar on an already accepted V2.0 or V2.2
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

/// Assign the next field range before encoding any replacement file.
#[cfg(feature = "official-candidate")]
pub(crate) fn replacement_schema(base: &Manifest) -> Result<lance_core::datatypes::Schema> {
    let mut schema = base.schema.clone();
    schema.try_reassign_field_ids(Some(base.max_field_id()))?;
    schema.validate()?;
    schema.verify_primary_key()?;
    Ok(schema)
}

/// Both private stages and distributed SQL winners must satisfy the same
/// official commit-time field, fragment and row identity checks.
#[cfg(feature = "ordinary-create")]
pub(crate) fn prepare_replacement_fragments(
    original: &Manifest, source_manifest_sha256: [u8; 32],
    staged_schema: lance_core::datatypes::Schema, staged_fragments: Vec<lance_table::format::Fragment>,
    rows: u64, intent_id: &str, transaction_id: Uuid, timestamp_nanos: u128, metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    use std::collections::HashSet;
    use lance_table::transaction::canonicalize_non_reusable_field_ids;
    let mark = staged_schema.max_field_id()
        .ok_or_else(|| Error::invalid_input("Replacement Dataset has no field IDs"))?;
    if staged_schema.fields_pre_order().any(|field| field.id <= original.max_field_id()) {
        return Err(Error::invalid_input("Replacement Dataset field IDs are not fresh"));
    }
    if staged_fragments.iter().any(|fragment| fragment.files.len() != 1) {
        return Err(invalid("Replacement requires one file per fragment"));
    }
    let names = staged_fragments.iter().map(|fragment| fragment.files[0].path.as_str())
        .collect::<HashSet<_>>();
    if names.len() != staged_fragments.len() || original.fragments.iter().any(|fragment|
        fragment.files.iter().any(|file| names.contains(file.path.as_str())))
    {
        return Err(Error::invalid_input("Replacement Dataset reuses an inherited data file"));
    }

    let first_fragment_id = original.max_fragment_id.map_or(0, |id| u64::from(id) + 1);
    let last_fragment_id = if staged_fragments.is_empty() {
        original.max_fragment_id
    } else {
        Some(u32::try_from(first_fragment_id + staged_fragments.len() as u64 - 1)
            .map_err(|_| Error::invalid_input("Replacement Dataset exhausted fragment IDs"))?)
    };
    let next_row_id = original.next_row_id.checked_add(rows)
        .ok_or_else(|| Error::invalid_input("Replacement Dataset exhausted stable row IDs"))?;
    let mut operation = Operation::Overwrite {
        fragments: staged_fragments.clone(),
        schema: staged_schema.clone(),
        config_upsert_values: None,
        initial_bases: None,
    };
    // Run the official commit-time field allocation against the same
    // exact parent. It must not change the already encoded field mapping.
    canonicalize_non_reusable_field_ids(Some(original), &mut operation, Some(&original.schema))?;
    let Operation::Overwrite { fragments, schema, .. } = &operation else {
        return Err(Error::invalid_input("SDK changed the replacement operation"));
    };
    if *fragments != staged_fragments
        || schema.fields != staged_schema.fields || schema.metadata != staged_schema.metadata
    {
        return Err(Error::invalid_input("SDK replacement allocation differs from the staged field IDs"));
    }
    let prepared = build_ordinary_replacement(
        original, source_manifest_sha256, operation, mark, intent_id, transaction_id,
        timestamp_nanos, metadata_budget,
    )?;
    let manifest = &prepared.manifest;
    if manifest.schema.fields != staged_schema.fields
        || manifest.schema.metadata != staged_schema.metadata
        || manifest.next_row_id != next_row_id
        || manifest.max_fragment_id != last_fragment_id
        || manifest.fragments.len() != staged_fragments.len()
        || !manifest.fragments.iter().zip(&staged_fragments).enumerate().all(|(index, (actual, staged))| {
            actual.id == first_fragment_id + index as u64
                && actual.files == staged.files
                && actual.physical_rows == staged.physical_rows
                && actual.row_id_meta.is_some()
                && actual.created_at_version_meta.is_some()
                && actual.last_updated_at_version_meta.is_some()
                && actual.deletion_file.is_none()
        })
    {
        return Err(Error::invalid_input("SDK replacement candidate differs from the completed stage"));
    }
    Ok(prepared)
}

/// Replacement alone advances the existing field-identity high water mark.
/// Append/project/delete still prove that it did not change.
#[cfg(feature = "ordinary-create")]
fn build_ordinary_replacement(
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

pub(crate) fn build_ordinary_change_with_mark(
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
    let visibility_bits = if matches!(&operation,
        Operation::Delete { .. } | Operation::Overwrite { .. } | Operation::Update { .. }) || ordinary_rewrite {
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
    files: &[crate::write::staged_writer::VerifiedStagedFile],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    use lance_file::version::ConcreteFileVersion;
    use crate::write::staged_writer::MAX_ORDINARY_STAGED_FILES;
    let format = original.data_storage_format.lance_file_format();
    if !matches!(format, ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_2)
        || !original.base_paths.is_empty()
        || original.fragments.is_empty()
        || files.is_empty() || files.len() > MAX_ORDINARY_STAGED_FILES
    {
        return Err(invalid("Unqualified ordinary append base or data files"));
    }
    let mut fragments = Vec::with_capacity(files.len());
    let mut rows = 0u64;
    for file in files {
        let fragment = file.fragment();
        let count = fragment.physical_rows
            .ok_or_else(|| invalid("Closed append stage lacks a physical row count"))?;
        rows = rows.checked_add(count as u64)
            .ok_or_else(|| invalid("Ordinary append row count overflow"))?;
        fragments.push(fragment.clone());
    }
    let mut candidate = prepare_append_fragments(original, source_manifest_sha256, fragments, rows,
        intent_id, transaction_id, timestamp_nanos, metadata_budget)?;
    candidate.files = files.to_vec();
    Ok(candidate)
}

/// Shared official append lineage invariant, independent of how the host
/// reopened the verified physical files.
#[cfg(any(feature = "official-candidate", all(feature = "ordinary-append", feature = "qualification")))]
fn prepare_append_fragments(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    fragments: Vec<lance_table::format::Fragment>,
    rows: u64,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    use std::collections::HashSet;
    let mut names = HashSet::with_capacity(fragments.len());
    if fragments.is_empty() != (rows == 0) || fragments.iter().any(|fragment| {
        fragment.files.len() != 1 || !names.insert(fragment.files[0].path.as_str())
    }) {
        return Err(invalid("Ordinary append data file allocations repeat"));
    }
    if original.fragments.iter().any(|fragment| {
        fragment.deletion_file.as_ref().is_some_and(|deletion| !deletion.is_inline() || deletion.base_id.is_some())
            || !fragment.overlays.is_empty()
            || fragment.files.iter().any(|file| names.contains(file.path.as_str()))
    }) {
        return Err(invalid("Unqualified ordinary append base or overlapping data files"));
    }
    let first_fragment_id = original.max_fragment_id.map_or(0, |id| u64::from(id) + 1);
    let last_fragment_id = if fragments.is_empty() {
        original.max_fragment_id
    } else {
        Some(u32::try_from(first_fragment_id + fragments.len() as u64 - 1)
            .map_err(|_| invalid("Ordinary append exhausted fragment IDs"))?)
    };
    let next_row_id = original.next_row_id.checked_add(rows)
        .ok_or_else(|| invalid("Ordinary append exhausted the stable row-ID range"))?;
    let expected_fragments = original.fragments.len().checked_add(fragments.len())
        .ok_or_else(|| invalid("Ordinary append fragment count overflow"))?;
    let candidate = build_ordinary_change(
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
        || manifest.max_fragment_id != last_fragment_id
        || manifest.next_row_id != next_row_id
        || !manifest.fragments[original.fragments.len()..].iter().zip(&fragments).enumerate()
            .all(|(index, (actual, staged))| {
                actual.id == first_fragment_id + index as u64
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
    Ok(candidate)
}
