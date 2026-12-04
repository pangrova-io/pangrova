//! Ordinary candidate manifest preparation on the pinned official Lance SDK.
//! It produces a candidate and exact transaction bytes, not a publication.
//! The original accepted closure still owns every input object and the
//! governing catalog must admit the new manifest and transaction separately.
use std::collections::HashMap;

use lance_core::{Error, Result};
use lance_table::{
    format::{is_detached_version, pb, Manifest, ManifestBuildConfig},
    transaction::{validate_operation, Operation, Transaction, TransactionBuilder},
};
use prost::Message;
use uuid::Uuid;

use crate::schema_projection::select_schema;

pub(crate) struct PreparedSnapshotChange {
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) transaction: Transaction,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) manifest: Manifest,
    #[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
    pub(crate) files: Vec<crate::modern_staged_writer::VerifiedStagedFile>,
}

fn invalid(message: &'static str) -> Error {
    Error::invalid_input(message)
}

/// Prepare the first ordinary stable schema operation using the exact
/// parent's persistent IDs, including nested identities and metadata.
/// No field addition, drop, re-type, rename, storage rewrite or index
/// publication is inferred from an Arrow schema supplied by the caller.
pub(crate) fn prepare_reorder(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    order: &[i32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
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
        intent_id, transaction_id, timestamp_nanos, metadata_budget,
    )
}

/// Replacement alone advances the existing field-identity high water mark.
/// Append/project/delete still prove that it did not change.
#[cfg(feature = "ordinary-create")]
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
        intent_id, transaction_id, timestamp_nanos, metadata_budget,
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
    // The official Delete builder alone adds or removes visibility bits
    // as the first/last deletion vectors appear. Verify them against the
    // candidate's fragments rather than admitting arbitrary feature drift.
    use lance_table::feature_flags::{FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS};
    let visibility_bits = if matches!(&operation, Operation::Delete { .. }) {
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
        #[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
        files: Vec::new(),
    })
}

/// Ordinary allocated files of the exact accepted format, on an unindexed
/// stable dataset. Each closed file came from the caller's original exact
/// receipt. Only native SDK fragment metadata is aggregated here.
#[cfg(feature = "ordinary-append")]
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
