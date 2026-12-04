//! Ordinary candidate manifest preparation on the pinned official Lance SDK.
//! It produces a candidate and exact transaction bytes, not a publication.
//! The original accepted closure still owns every input object and the
//! governing catalog must admit the new manifest and transaction separately.
use std::collections::HashMap;
#[cfg(feature = "ordinary-append")]
use std::num::NonZeroU64;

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
        || manifest.max_allocated_field_id != original.max_allocated_field_id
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
    })
}

/// Only one ordinary allocated data file of the exact accepted format, on an unindexed stable
/// dataset. The caller has verified that the exact original provider object
/// contains precisely the successful staged output. No current-object
/// lookup or physical commit is made here.
#[cfg(feature = "ordinary-append")]
pub(crate) fn prepare_append(
    original: &Manifest,
    source_manifest_sha256: [u8; 32],
    allocated_name: &str,
    facts: &crate::modern_staged_writer::StagedFileFacts,
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<PreparedSnapshotChange> {
    use lance_file::{version::ConcreteFileVersion, versions};
    use lance_table::format::{DataFile, Fragment};
    let format = original.data_storage_format.lance_file_format();
    if !matches!(format, ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_2)
        || facts.format != format
        || !facts.semantic_schema.matches(&arrow_schema::Schema::from(&original.schema))
        || !original.base_paths.is_empty()
        || original.fragments.is_empty()
        || original.fragments.iter().any(|fragment| {
            fragment.deletion_file.is_some()
                || !fragment.overlays.is_empty()
                || fragment
                    .files
                    .iter()
                    .any(|file| file.path == allocated_name)
        })
    {
        return Err(invalid("Unqualified ordinary append base or data file"));
    }
    let (fields, columns) = versions::data_file_columns(format, &original.schema);
    if fields != facts.field_ids || columns != facts.column_indices {
        return Err(invalid(
            "Closed append stage differs from original durable schema",
        ));
    }
    let rows = usize::try_from(facts.summary.num_rows)
        .map_err(|_| invalid("Closed append row count exceeds SDK domain"))?;
    if rows == 0 {
        return Err(invalid("Ordinary append requires nonempty closed data"));
    }
    let next_fragment_id = original
        .max_fragment_id
        .and_then(|id| id.checked_add(1))
        .ok_or_else(|| invalid("Ordinary append requires an available fragment ID"))?;
    let next_row_id = original
        .next_row_id
        .checked_add(facts.summary.num_rows)
        .ok_or_else(|| invalid("Ordinary append exhausted the stable row-ID range"))?;
    let bytes = NonZeroU64::new(facts.summary.size_bytes)
        .ok_or_else(|| invalid("Closed append has no physical bytes"))?;
    let file = DataFile::new(
        allocated_name,
        fields,
        columns,
        format,
        Some(bytes),
        None,
    );
    let mut fragment = Fragment::new(0).with_physical_rows(rows);
    fragment.files.push(file.clone());
    let candidate = build_ordinary_change(
        original,
        source_manifest_sha256,
        Operation::Append {
            fragments: vec![fragment],
        },
        intent_id,
        transaction_id,
        timestamp_nanos,
        metadata_budget,
    )?;
    let manifest = &candidate.manifest;
    let added = manifest.fragments.last();
    if manifest.schema.fields != original.schema.fields
        || manifest.schema.metadata != original.schema.metadata
        || manifest.fragments.len() != original.fragments.len() + 1
        || manifest.fragments[..original.fragments.len()] != original.fragments[..]
        || manifest.max_fragment_id != Some(next_fragment_id)
        || manifest.next_row_id != next_row_id
        || !added.is_some_and(|fragment| {
            fragment.id == u64::from(next_fragment_id)
                && fragment.physical_rows == Some(rows)
                && fragment.files.as_slice() == std::slice::from_ref(&file)
                && fragment.row_id_meta.is_some()
                && fragment.created_at_version_meta.is_some()
                && fragment.last_updated_at_version_meta.is_some()
                && fragment.deletion_file.is_none()
        })
    {
        return Err(invalid(
            "Official append candidate changed inherited objects or row identity",
        ));
    }
    Ok(candidate)
}
