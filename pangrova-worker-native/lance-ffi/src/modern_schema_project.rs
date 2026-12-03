//! Ordinary metadata-only schema reorder on the pinned official Lance SDK.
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

pub(crate) struct PreparedSchemaProject {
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
) -> Result<PreparedSchemaProject> {
    let next_version = original
        .version
        .checked_add(1)
        .filter(|version| !is_detached_version(*version))
        .ok_or_else(|| invalid("Schema project version is outside the ordinary lineage"))?;
    if original.version == 0
        || original.branch.is_some()
        || original.index_section.is_some()
        || !original.uses_stable_row_ids()
        || timestamp_nanos <= original.timestamp_nanos
        || order.len() != original.schema.fields.len()
        || order.is_empty()
        || order.len() > 256
        || transaction_id.is_nil()
        || intent_id.len() != 64
        || !intent_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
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
    validate_operation(Some(original), &operation)?;
    // Reuse a caller-owned transaction identity across retry; this function
    // does not choose the new manifest path or grant commit authority.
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

    // The SDK may perform format migrations or remove obsolete carriers while
    // building a Project. Neither effect belongs to this ordinary cohort.
    if !indices.is_empty()
        || manifest.version != next_version
        || manifest.schema.fields != schema.fields
        || manifest.schema.metadata != schema.metadata
        || manifest.fragments != original.fragments
        || manifest.next_row_id != original.next_row_id
        || manifest.max_fragment_id != original.max_fragment_id
        || manifest.max_allocated_field_id != original.max_allocated_field_id
        || manifest.reader_feature_flags != original.reader_feature_flags
        || manifest.writer_feature_flags != original.writer_feature_flags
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
        return Err(invalid(
            "SDK schema project changed unrelated snapshot facts",
        ));
    }
    let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
    if transaction_bytes.is_empty() || transaction_bytes.len() as u64 > metadata_budget {
        return Err(invalid(
            "Schema project transaction exceeds its metadata budget",
        ));
    }
    // Preserve these original bytes; re-encoding map fields during retry is
    // not a substitute for the transaction object's eventual exact receipt.
    Ok(PreparedSchemaProject {
        source_manifest_sha256,
        transaction,
        transaction_bytes,
        manifest,
    })
}
