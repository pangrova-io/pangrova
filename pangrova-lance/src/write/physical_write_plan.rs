//! Original ordinary physical task and immutable-file allocation contract.
//! The SDK only encodes data. Connector-owned task identity, schema and
//! storage admission are evaluated here before either implementation stages it.
use std::{io::Cursor, path::Path};
use arrow_ipc::reader::StreamReader;
use arrow_schema::SchemaRef;
use prost::Message;
use sha2::{Digest, Sha256};

use crate::canonical::pangrova::protocol::v2::{
    checksum::Algorithm as ChecksumAlgorithm, Checksum, FileFormat, PhysicalFileWriteBinding,
    PhysicalColumnStatistics, PhysicalFileReceipt, PhysicalFileWriteFragment, TaskAttemptId,
};
use crate::storage::execution_context::{AtomicCommitStore, StorageContext};
use crate::write::physical_write_metrics::WriteMetrics;
use crate::write::write_identity::hex_digest;

pub(crate) struct StageConfig<'a> {
    pub(crate) directory: &'a Path,
    pub(crate) spill_bytes: u64,
    pub(crate) object_write_bytes: u64,
}

pub(crate) struct PhysicalWritePlan {
    pub(crate) binding: PhysicalFileWriteBinding,
    pub(crate) attempt: TaskAttemptId,
    pub(crate) schema: SchemaRef,
    pub(crate) cache_bytes: u64,
    pub(crate) stage_capacity: u64,
}

impl PhysicalWritePlan {
    pub(crate) fn decode(
        storage: &StorageContext,
        bytes: &[u8],
        attempt: TaskAttemptId,
        tenant: &str,
        spill_bytes: u64,
        object_write_bytes: u64,
    ) -> Result<Self, String> {
        let binding = PhysicalFileWriteBinding::decode(bytes).map_err(|error| error.to_string())?;
        validate_binding(&binding, &attempt)?;
        storage.require_binding(
            binding.catalog.as_ref().ok_or("Physical catalog is missing")?,
            tenant,
        )?;
        storage.require_uri(&binding.files[0].opaque_location, Some(tenant))?;
        AtomicCommitStore::for_uri(&binding.files[0].opaque_location)?;
        let cache_bytes = binding.policy.as_ref().ok_or("Physical policy is missing")?
            .writer_buffer_hint_bytes;
        if cache_bytes == 0 || cache_bytes > i64::MAX as u64 || object_write_bytes == 0 {
            return Err(
                "Physical writer requires an explicit cache configuration and object-write grant"
                    .into(),
            );
        }
        let reader = StreamReader::try_new(Cursor::new(&binding.physical_schema), None)
            .map_err(|error| format!("Physical schema metadata is invalid: {error}"))?;
        let schema = reader.schema();
        crate::blob::contract::require_physical_file_schema(schema.as_ref())?;
        validate_schema(&binding, &schema)?;
        Ok(Self { binding, attempt, schema, cache_bytes, stage_capacity: spill_bytes.min(object_write_bytes) })
    }
}

pub(crate) fn checksum(bytes: &[u8]) -> Checksum {
    Checksum {
        algorithm: ChecksumAlgorithm::Sha256 as i32,
        digest: bytes.to_vec(),
    }
}

fn require_checksum(value: Option<&Checksum>, bytes: &[u8]) -> Result<(), String> {
    if value != Some(&checksum(&Sha256::digest(bytes))) {
        return Err("Physical metadata checksum differs".into());
    }
    Ok(())
}

fn validate_binding(
    binding: &PhysicalFileWriteBinding,
    attempt: &TaskAttemptId,
) -> Result<(), String> {
    crate::write::write_identity::validate_task_attempt(attempt)?;
    if binding.file_format != FileFormat::Lance as i32
        || binding.write_id.trim().is_empty()
        || binding.generation.trim().is_empty()
        || binding.schema_id > i64::MAX as u64
        || binding.base_snapshot_id < -1
        || binding.files.len() != 1
        || binding.physical_schema.is_empty()
        || binding.physical_schema.len() > 16 * 1024 * 1024
    {
        return Err("Physical writer requires a bounded exact append allocation".into());
    }
    require_checksum(
        binding.physical_schema_checksum.as_ref(),
        &binding.physical_schema,
    )?;
    let policy = binding
        .policy
        .as_ref()
        .ok_or("Physical policy is missing")?;
    if policy.write_mode != "INSERT"
        || policy.bucket_count != 1
        || !policy.partition_field_ids.is_empty()
        || !policy.primary_key_field_ids.is_empty()
        || policy.options.get("file.format").map(String::as_str) != Some("lance")
    {
        return Err(
            "Physical writer requires the allocated unpartitioned one-bucket append policy".into(),
        );
    }
    let mut declared = policy.clone();
    declared.declaration_checksum = None;
    require_checksum(
        policy.declaration_checksum.as_ref(),
        &declared.encode_to_vec(),
    )?;
    let file = &binding.files[0];
    let mut allocation = file.clone();
    allocation.allocation_checksum = None;
    require_checksum(
        file.allocation_checksum.as_ref(),
        &allocation.encode_to_vec(),
    )?;
    let suffix = format!(
        "attempt-{}",
        hex_digest(&Sha256::digest(attempt.encode_to_vec()))
    );
    if file.task_attempt.as_ref() != Some(attempt)
        || file.bucket_id != 0
        || file.file_ordinal != 0
        || !file.partition.is_empty()
        || file.restored_max_sequence < -1
        || file.file_source != "APPEND"
        || binding.attempt_prefix != format!("{}/{}", binding.allocation_prefix, suffix)
        || !file.file_name.ends_with(&format!(".{suffix}.lance"))
        || file.file_name.contains(['/', '\\'])
        || file.opaque_location != format!("{}/{}", binding.allocation_prefix, file.file_name)
    {
        return Err(
            "Physical file path/provenance differs from its complete fenced task attempt".into(),
        );
    }
    Ok(())
}

fn validate_schema(binding: &PhysicalFileWriteBinding, schema: &SchemaRef) -> Result<(), String> {
    if schema.fields().is_empty()
        || schema.fields().len() != binding.columns.len()
        || schema.fields().len() > 4096
    {
        return Err("Physical schema has no matching bounded ordered columns".into());
    }
    for (field, column) in schema.fields().iter().zip(&binding.columns) {
        if field.name() != &column.name
            || field.is_nullable() != column.nullable
            || column.logical_type.is_none()
            || field.metadata().get("PARQUET:field_id") != Some(&column.field_id.to_string())
        {
            return Err(
                "Physical schema field identity/nullability differs from its canonical column"
                    .into(),
            );
        }
    }
    Ok(())
}

/// Construct the exact ordinary physical-file facts before the provider call.
/// The caller must never return them as a write receipt until that conditional
/// create completes successfully.
pub(crate) fn file_receipt(
    binding: &PhysicalFileWriteBinding, metrics: &WriteMetrics, size: u64,
    major: u16, minor: u16, digest: &[u8; 32],
) -> Result<PhysicalFileReceipt, String> {
    if metrics.rows == 0 || metrics.null_counts.len() != binding.columns.len() {
        return Err("Physical receipt requires nonempty rows and complete column observations".into());
    }
    let minimum = binding.files[0]
        .restored_max_sequence
        .checked_add(1)
        .ok_or("Sequence overflow")?;
    let maximum = minimum
        .checked_add(i64::try_from(metrics.rows - 1).map_err(|_| "Sequence overflow")?)
        .ok_or("Sequence overflow")?;
    let columns = binding
        .columns
        .iter()
        .zip(&metrics.null_counts)
        .map(|(column, count)| PhysicalColumnStatistics {
            field_id: column.field_id,
            column_name: column.name.clone(),
            null_count: Some(*count),
            collection_policy: "SDK_DISABLED".into(),
            ..Default::default()
        })
        .collect();
    let receipt = PhysicalFileReceipt {
        allocation: Some(binding.files[0].clone()),
        size_bytes: size,
        physical_rows: metrics.rows,
        schema_id: binding.schema_id,
        file_format: binding.file_format,
        encoding_major: major as u32,
        encoding_minor: minor as u32,
        object_checksum: Some(checksum(digest)),
        min_sequence: minimum,
        max_sequence: maximum,
        columns,
        ..Default::default()
    };
    Ok(receipt)
}

pub(crate) fn fragment(binding: &PhysicalFileWriteBinding, attempt: &TaskAttemptId, metrics: &WriteMetrics, files: Vec<PhysicalFileReceipt>) -> PhysicalFileWriteFragment {
    PhysicalFileWriteFragment {
        contract_version: 1,
        write_id: binding.write_id.clone(),
        generation: binding.generation.clone(),
        task_attempt: Some(attempt.clone()),
        physical_schema_checksum: binding.physical_schema_checksum.clone(),
        files,
        input_rows: metrics.rows,
        input_bytes: metrics.input_bytes,
    }
}
