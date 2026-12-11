//! A bounded private ordinary CREATE/APPEND encoder of the original dataset file.
//! No provider I/O or catalog publication. The original task/custody owner
//! supplies the immutable allocation and grants before opening this child.
use std::{
    ffi::c_char,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
    ptr,
    sync::Arc,
};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use lance_file::version::ConcreteFileVersion;
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

use crate::{
    canonical::pangrova::protocol::v2::{checksum, exact_object_revision_ref::Provider,
        ExactObjectRevisionRef, LanceWriteBinding, LanceWriteOperation},
    modern_read_ffi::{ffi, runtime},
    modern_staged_writer::ModernStagedWriter,
    modern_storage_ffi::{into_c_buffer, LanceCBuffer},
    physical_schema::{import_native_rows, take_native_array},
    write_identity::{parse_required_string, parse_task_attempt},
};

type Result<T> = std::result::Result<T, String>;
const MAXIMUM_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAXIMUM_TRANSACTION_BYTES: u64 = 1024 * 1024;
const READ_WINDOW: usize = 64 * 1024;

/// Existing task grants are supplied by the actual Worker owner, not inferred
/// from the original allocation or a default. This stage creates only spill.
#[repr(C)]
pub(crate) struct LanceCOrdinaryFileOptions {
    pub(crate) binding: *const u8,
    pub(crate) binding_len: usize,
    pub(crate) task_attempt: *const u8,
    pub(crate) task_attempt_len: usize,
    pub(crate) spill_directory: *const c_char,
    pub(crate) spill_bytes: u64,
    pub(crate) native_memory_bytes: u64,
    pub(crate) object_read_bytes: u64,
    pub(crate) object_write_bytes: u64,
    pub(crate) deadline_epoch_ms: u64,
    pub(crate) base_manifest: *const u8,
    pub(crate) base_manifest_len: usize,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct LanceCOrdinaryFileFacts {
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) sha256: [u8; 32],
    pub(crate) columnar_conversion_copied_bytes: u64,
}

pub(crate) struct LanceCOrdinaryFileStage {
    runtime: Arc<Runtime>,
    writer: ModernStagedWriter,
    binding: LanceWriteBinding,
    schema: lance_core::datatypes::Schema,
    base: Option<lance_table::format::Manifest>,
    reader: Option<File>,
    facts: Option<LanceCOrdinaryFileFacts>,
    deadline: u64,
    failed: bool,
}

impl LanceCOrdinaryFileStage {
    fn active(&self) -> Result<()> {
        crate::managed_reference::remaining_commit_time(self.deadline).map(|_| ())
    }

    fn permitted(&self) -> Result<()> {
        self.active()?;
        if self.failed {
            return Err("Original ordinary file stage is poisoned".into());
        }
        Ok(())
    }
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_open(
    options: *const LanceCOrdinaryFileOptions,
    schema: *const FFI_ArrowSchema,
) -> *mut LanceCOrdinaryFileStage {
    ffi(ptr::null_mut(), || {
        let options = unsafe { options.as_ref() }.ok_or("Missing original ordinary file options")?;
        let schema = unsafe { schema.as_ref() }.ok_or("Missing original ordinary Arrow schema")?;
        crate::managed_reference::remaining_commit_time(options.deadline_epoch_ms)?;
        if options.binding.is_null() || options.binding_len == 0
            || options.binding_len > 64 * 1024 * 1024
        {
            return Err("Invalid original ordinary file allocation bytes".into());
        }
        let binding = LanceWriteBinding::decode(unsafe {
            std::slice::from_raw_parts(options.binding, options.binding_len)
        }).map_err(|error| error.to_string())?;
        let attempt = parse_task_attempt(options.task_attempt, options.task_attempt_len)?;
        let file = binding.ordinary_file.as_ref().ok_or("Missing original ordinary file allocation")?;
        let create = binding.operation == LanceWriteOperation::Create as i32;
        let append = binding.operation == LanceWriteOperation::Append as i32;
        if !(create && binding.expected_read_version == 0 && binding.base_snapshot.is_none()
                && file.base_manifest.is_none() && options.base_manifest_len == 0
            || append && binding.expected_read_version > 0 && binding.base_snapshot.is_some()
                && file.base_manifest.is_some() && !options.base_manifest.is_null()
                && options.base_manifest_len > 0 && options.base_manifest_len <= 8 * 1024 * 1024)
            || binding.original_input_allocation.is_some() || binding.original_input_task.is_some()
            || binding.catalog.is_none() || binding.write_id.is_empty() || binding.generation.is_empty()
            || file.task_attempt.as_ref() != Some(&attempt)
            || !binding.dataset_uri.starts_with("oss://")
        {
            return Err("Only original ordinary CREATE/APPEND Dataset staging is admitted here".into());
        }
        let name = format!("attempt-{}", crate::write_identity::hex_digest(&Sha256::digest(attempt.encode_to_vec())));
        if binding.allocation_staging_prefix.is_empty()
            || binding.transaction_staging_prefix != format!("{}/{name}", binding.allocation_staging_prefix)
            || file.data_uri != format!("{}/data/{name}.lance", binding.dataset_uri)
            || file.maximum_file_bytes == 0 || file.maximum_file_bytes > MAXIMUM_FILE_BYTES
            || file.maximum_transaction_bytes == 0 || file.maximum_transaction_bytes > MAXIMUM_TRANSACTION_BYTES
            || file.writer_cache_bytes == 0 || file.writer_cache_bytes > file.maximum_file_bytes
        {
            return Err("Invalid original bounded ordinary file extent".into());
        }
        let total = file.maximum_file_bytes.checked_add(file.maximum_transaction_bytes)
            .ok_or("Ordinary file resource overflow")?;
        let read = total.checked_add(options.base_manifest_len as u64).ok_or("Ordinary file read overflow")?;
        let memory = (options.base_manifest_len as u64).checked_mul(2)
            .and_then(|base_bytes| file.writer_cache_bytes.checked_add(base_bytes))
            .ok_or("Ordinary file local decode memory overflow")?;
        if file.maximum_file_bytes > options.spill_bytes || memory > options.native_memory_bytes
            || read > options.object_read_bytes || total > options.object_write_bytes
        {
            return Err("Original ordinary file exceeds its actual task grant".into());
        }
        let arrow = arrow_schema::Schema::try_from(schema).map_err(|error| error.to_string())?;
        let digest = crate::physical_schema_identity::try_fingerprint(&arrow).map_err(|error| error.to_string())?;
        let fence = binding.schema_fence_sha256.as_ref().ok_or("Missing original physical schema fence")?;
        if fence.algorithm != checksum::Algorithm::Sha256 as i32 || fence.digest.as_slice() != digest.as_slice()
            || !arrow.fields().iter().map(|field| field.name()).eq(binding.write_column_names.iter())
        {
            return Err("Ordinary initial schema differs from its original allocation".into());
        }
        let runtime = runtime()?;
        let base = if append {
            let reference = binding.base_snapshot.as_ref().ok_or("Missing original APPEND snapshot")?;
            let receipt = file.base_manifest.as_ref().ok_or("Missing original APPEND receipt")?;
            if reference.version != binding.expected_read_version || reference.catalog != binding.catalog
                || reference.dataset_uri != binding.dataset_uri || reference.physical_schema_sha256.as_ref() != Some(fence)
                || receipt.relative_path != reference.manifest_relative_path
                || receipt.content_sha256 != reference.manifest_sha256 {
                return Err("Original APPEND differs from its accepted allocation".into());
            }
            let bytes = unsafe { std::slice::from_raw_parts(options.base_manifest, options.base_manifest_len) };
            Some(runtime.block_on(crate::modern_snapshot_change::read_original_ordinary_base(bytes, reference))
                .map_err(|error| error.to_string())?)
        } else { None };
        // APPEND retains the official accepted field IDs, CREATE allocates them once.
        let lance = match &base {
            Some(value) => value.schema.clone(),
            None => ModernStagedWriter::initial_dataset_schema(&arrow).map_err(|error| error.to_string())?,
        };
        let spill = parse_required_string(options.spill_directory, "spill_directory", 8192)?;
        let writer = ModernStagedWriter::open_for_accepted_schema(Path::new(&spill),
            file.maximum_file_bytes, file.writer_cache_bytes, ConcreteFileVersion::V2_0, &lance)
            .map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(LanceCOrdinaryFileStage {
            runtime, writer, binding, schema: lance, base, reader: None, facts: None,
            deadline: options.deadline_epoch_ms, failed: false,
        })))
    })
}

/// Every supplied Arrow array is consumed exactly once, even if stage or
/// schema validation fails. The caller retains its borrowed schema.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_write(
    stage: *mut LanceCOrdinaryFileStage,
    array: *mut FFI_ArrowArray,
    schema: *const FFI_ArrowSchema,
) -> i32 {
    ffi(-1, || {
        let array = unsafe { array.as_mut() }.ok_or("Missing owned ordinary Arrow array")?;
        let owned = take_native_array(array);
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary file stage")?;
        stage.permitted()?;
        if stage.facts.is_some() {
            return Err("Ordinary file stage is already sealed".into());
        }
        stage.failed = true;
        let schema = unsafe { schema.as_ref() }.ok_or("Missing borrowed ordinary Arrow schema")?;
        let batch = unsafe { import_native_rows(owned, schema) }?;
        stage.runtime.block_on(stage.writer.write_native_rows(&batch)).map_err(|error| error.to_string())?;
        stage.active()?;
        stage.failed = false;
        Ok(0)
    })
}

/// The successful local encoder is the sole source of stage facts. A genuine
/// empty result has zero bytes/rows and no provider object to reserve.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_finish(
    stage: *mut LanceCOrdinaryFileStage,
    output: *mut LanceCOrdinaryFileFacts,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary file stage")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing ordinary file facts output")?;
        stage.permitted()?;
        if let Some(facts) = stage.facts { *output = facts; return Ok(0); }
        stage.failed = true;
        let summary = stage.runtime.block_on(stage.writer.finish()).map_err(|error| error.to_string())?;
        let facts = if let Some(summary) = summary {
            let facts = stage.writer.closed_facts().map_err(|error| error.to_string())?;
            stage.reader = Some(stage.writer.closed_stage().map_err(|error| error.to_string())?
                .open_completed_input()?);
            LanceCOrdinaryFileFacts {
                rows: summary.num_rows, bytes: summary.size_bytes, sha256: facts.content_sha256,
                columnar_conversion_copied_bytes: stage.writer.conversion_copied_bytes(),
            }
        } else {
            if stage.writer.metrics().rows != 0 { return Err("Ordinary empty encoder has observed rows".into()); }
            LanceCOrdinaryFileFacts {
                columnar_conversion_copied_bytes: stage.writer.conversion_copied_bytes(),
                ..LanceCOrdinaryFileFacts::default()
            }
        };
        stage.active()?;
        stage.facts = Some(facts);
        stage.failed = false;
        *output = facts;
        Ok(0)
    })
}

/// Prepare the official uncommitted transaction. For a nonempty completed
/// stage the original Worker must already have verified its exact DATA
/// version. A completed empty stage owns no DATA and requires no receipt.
/// This ABI never submits or publishes the sidecar.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_prepare_transaction(
    stage: *mut LanceCOrdinaryFileStage,
    exact_revision: *const u8,
    revision_len: usize,
    observed_sha256: *const u8,
    out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if out.is_null() { return Err("Missing ordinary transaction output".into()); }
        unsafe { ptr::write(out, LanceCBuffer::empty()); }
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary stage")?;
        stage.permitted()?;
        let facts = stage.facts.ok_or("Original ordinary file has not completed")?;
        let file = stage.binding.ordinary_file.as_ref().ok_or("Missing original ordinary extent")?;
        if (facts.rows == 0) != (facts.bytes == 0) {
            return Err("Original ordinary completed rows differ from its extent".into());
        }
        let fragments = if facts.rows == 0 {
            if !exact_revision.is_null() || revision_len != 0 || !observed_sha256.is_null() {
                return Err("An empty ordinary stage has no original DATA receipt".into());
            }
            Vec::new()
        } else {
            if exact_revision.is_null() || revision_len == 0 || revision_len > 16 * 1024
                || observed_sha256.is_null() {
                return Err("Missing bounded independent ordinary file evidence".into());
            }
            let revision = ExactObjectRevisionRef::decode(unsafe {
                std::slice::from_raw_parts(exact_revision, revision_len)
            }).map_err(|_| "Invalid original ordinary file receipt")?;
            let uri = url::Url::parse(&file.data_uri).map_err(|_| "Invalid original ordinary data URI")?;
            if revision.provider != Provider::Oss as i32 || revision.scope_sha256.len() != 32
                || revision.object_key != uri.path().trim_start_matches('/')
                || revision.size_bytes != Some(facts.bytes) || facts.rows == 0 || facts.bytes == 0
                || !crate::source_version_ffi::valid_version(&revision.version_id) {
                return Err("Original ordinary provider receipt differs from the closed SDK extent".into());
            }
            let observed: [u8; 32] = unsafe { std::slice::from_raw_parts(observed_sha256, 32) }
                .try_into().map_err(|_| "Expected original independent SHA-256")?;
            let name = file.data_uri.rsplit('/').next().ok_or("Missing original allocated filename")?;
            let fragment = stage.writer.closed_facts().map_err(|error| error.to_string())?
                .fragment_after_readback(&stage.schema, ConcreteFileVersion::V2_0, name, observed)
                .map_err(|error| error.to_string())?;
            vec![fragment]
        };

        // The pinned SDK allocates the ordinary initial operation metadata, not a
        // reconstructed Arrow field map. The unchanged original attempt selects
        // one deterministic transaction id so recovery cannot reserve another key.
        use lance_table::transaction::{Operation, TransactionBuilder, validate_operation};
        let operation = if stage.base.is_some() {
            Operation::Append { fragments }
        } else {
            Operation::Overwrite {
                fragments, schema: stage.schema.clone(),
                config_upsert_values: None, initial_bases: None,
            }
        };
        validate_operation(stage.base.as_ref(), &operation).map_err(|error| error.to_string())?;
        let attempt = file.task_attempt.as_ref().ok_or("Missing original ordinary attempt")?;
        let hash = Sha256::digest(attempt.encode_to_vec());
        let mut uuid_bytes: [u8; 16] = hash[..16].try_into().map_err(|_| "Missing attempt identity")?;
        uuid_bytes[6] = (uuid_bytes[6] & 0x0f) | 0x40;
        uuid_bytes[8] = (uuid_bytes[8] & 0x3f) | 0x80;
        let transaction = TransactionBuilder::new(stage.binding.expected_read_version, operation)
            .uuid(uuid::Uuid::from_bytes(uuid_bytes).hyphenated().to_string()).build();
        let bytes = lance_table::format::pb::Transaction::try_from(&transaction)
            .map_err(|error| error.to_string())?.encode_to_vec();
        if bytes.is_empty() || bytes.len() as u64 > file.maximum_transaction_bytes {
            return Err("Official ordinary transaction exceeds its original extent".into());
        }
        stage.active()?;
        unsafe { ptr::write(out, into_c_buffer(bytes)); }
        Ok(0)
    })
}

/// Repeated bounded windows read the same opened private stage, not its path
/// by name. The actual original provider owner must verify the complete
/// SHA-256 before and during its write; these bytes are not a provider receipt.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_read(
    stage: *mut LanceCOrdinaryFileStage,
    offset: u64,
    output: *mut u8,
    count: usize,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary file stage")?;
        stage.permitted()?;
        let facts = stage.facts.ok_or("Unsealed ordinary file stage")?;
        if output.is_null() || count == 0 || count > READ_WINDOW
            || offset.checked_add(count as u64).is_none_or(|end| end > facts.bytes)
        {
            return Err("Invalid bounded ordinary file range".into());
        }
        let reader = stage.reader.as_mut().ok_or("Missing original completed file reader")?;
        let destination = unsafe { std::slice::from_raw_parts_mut(output, count) };
        if reader.metadata().map_err(|error| error.to_string())?.len() != facts.bytes
            || reader.seek(SeekFrom::Start(offset)).and_then(|_| reader.read_exact(destination)).is_err()
        {
            destination.fill(0);
            stage.failed = true;
            return Err("Ordinary completed file range differs".into());
        }
        if let Err(error) = stage.active() {
            destination.fill(0);
            stage.failed = true;
            return Err(error);
        }
        Ok(0)
    })
}

/// No publication acknowledgement is generated. On any cleanup failure,
/// retain the exact original stage pointer for the caller's retirement retry.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_close(stage: *mut LanceCOrdinaryFileStage) -> i32 {
    ffi(-1, || {
        let owner = unsafe { stage.as_mut() }.ok_or("Missing original ordinary file stage")?;
        owner.reader = None;
        if owner.failed {
            owner.writer.abort_failed_stage().map_err(|error| error.to_string())?;
        } else {
            if let Err(error) = owner.runtime.block_on(owner.writer.finish()) {
                owner.failed = true;
                return Err(error.to_string());
            }
            owner.writer.close_completed_stage().map_err(|error| error.to_string())?;
        }
        drop(unsafe { Box::from_raw(stage) });
        Ok(0)
    })
}
