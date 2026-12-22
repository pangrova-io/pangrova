//! A bounded private ordinary CREATE/APPEND/OVERWRITE encoder of the original dataset file.
//! No provider I/O or catalog publication. The original task/custody owner
//! supplies the immutable allocation and grants before opening this child.
use std::{
    ffi::c_char,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    ptr,
    sync::Arc,
};
use arrow_array::{ffi::FFI_ArrowArray, RecordBatch};
use arrow_schema::ffi::FFI_ArrowSchema;
use lance_file::version::ConcreteFileVersion;
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

use crate::{
    canonical::pangrova::protocol::v2::{checksum, exact_object_revision_ref::Provider,
        ExactObjectRevisionRef, LanceWriteBinding, LanceWriteOperation},
    table::managed_reference::{ordinary_provider, ordinary_replacement_profile},
    ffi::reader::{ffi, runtime},
    write::staged_writer::{ModernStagedWriter, StagedFileFacts},
    write::physical_stage::FileStage,
    ffi::storage::{into_c_buffer, LanceCBuffer},
    write::physical_schema::{import_native_rows, take_native_array},
    write::write_identity::{parse_required_string, parse_task_attempt},
};

type Result<T> = std::result::Result<T, String>;
const MAXIMUM_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAXIMUM_TRANSACTION_BYTES: u64 = 1024 * 1024;
const READ_WINDOW: usize = 64 * 1024;
const MAX_FILES: usize = 256;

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

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(crate) struct LanceCOrdinaryStageFacts {
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) file_count: u32,
    pub(crate) columnar_conversion_copied_bytes: u64,
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryVerifiedData {
    pub(crate) exact_revision: *const u8,
    pub(crate) revision_len: usize,
    pub(crate) observed_sha256: *const u8,
}

struct ClosedOrdinaryFile {
    stage: FileStage,
    staged_facts: StagedFileFacts,
    reader: Option<File>,
    facts: LanceCOrdinaryFileFacts,
}

pub(crate) struct LanceCOrdinaryFileStage {
    runtime: Arc<Runtime>,
    writer: Option<ModernStagedWriter>,
    closed: Vec<ClosedOrdinaryFile>,
    binding: LanceWriteBinding,
    schema: lance_core::datatypes::Schema,
    base: Option<lance_table::format::Manifest>,
    data_uris: Vec<String>,
    spill: PathBuf,
    spill_bytes: u64,
    write_bytes: u64,
    file_bytes: u64,
    cache_bytes: u64,
    active_input_bytes: u64,
    facts: Option<LanceCOrdinaryStageFacts>,
    deadline: u64,
    failed: bool,
}

impl LanceCOrdinaryFileStage {
    fn active(&self) -> Result<()> {
        crate::table::managed_reference::remaining_commit_time(self.deadline).map(|_| ())
    }

    fn permitted(&self) -> Result<()> {
        self.active()?;
        if self.failed { return Err("Original ordinary file stage is poisoned".into()); }
        Ok(())
    }

    fn open_next(&mut self) -> Result<()> {
        if self.writer.is_some() { return Ok(()); }
        if self.closed.len() >= self.data_uris.len() {
            return Err("Original ordinary output roster is exhausted".into());
        }
        self.writer = Some(ModernStagedWriter::open_for_accepted_schema(&self.spill,
            self.file_bytes, self.cache_bytes, ConcreteFileVersion::V2_0, &self.schema)
            .map_err(|error| error.to_string())?);
        self.active_input_bytes = 0;
        Ok(())
    }

    // At most one actual SDK encoder is open. Previously sealed files retain
    // only their exact local owner and observed metadata until finalization.
    fn seal_active(&mut self) -> Result<()> {
        let Some(writer) = self.writer.as_mut() else { return Ok(()); };
        let summary = self.runtime.block_on(writer.finish()).map_err(|error| error.to_string())?;
        if let Some(summary) = summary {
            let facts = writer.closed_facts().map_err(|error| error.to_string())?;
            let reader = writer.closed_stage().map_err(|error| error.to_string())?.open_completed_input()?;
            let current_total = self.closed.iter().try_fold(summary.size_bytes, |sum, file| {
                sum.checked_add(file.facts.bytes).ok_or("Ordinary aggregate spill extent overflow")
            })?;
            if self.closed.len() >= self.data_uris.len() || summary.size_bytes > self.file_bytes
                || current_total > self.spill_bytes || current_total > self.write_bytes {
                return Err("Ordinary closed files exceed the original task grant".into());
            }
            let facts = LanceCOrdinaryFileFacts {
                rows: summary.num_rows, bytes: summary.size_bytes, sha256: facts.content_sha256,
                columnar_conversion_copied_bytes: writer.conversion_copied_bytes(),
            };
            let writer = self.writer.take().ok_or("Missing original closed file owner")?;
            let (stage, staged_facts) = match writer.into_completed_local_file() {
                Ok(closed) => closed,
                Err(owner) => {
                    self.writer = Some(*owner);
                    return Err("Ordinary closed stage lost its terminal owner".into());
                }
            };
            self.closed.push(ClosedOrdinaryFile { stage, staged_facts, reader: Some(reader), facts });
        } else {
            if writer.metrics().rows != 0 { return Err("Ordinary empty encoder has observed rows".into()); }
            writer.close_completed_stage().map_err(|error| error.to_string())?;
            self.writer.take();
        }
        self.active_input_bytes = 0;
        Ok(())
    }

    // A rollover target is a scheduling hint, not permission to exceed the
    // hard 64MiB official file quota. Both observed encoder bytes and input
    // row windows trigger rollover; a single unrepresentable row fails closed
    // before any provider START. Slices borrow the already owned Arrow batch.
    fn write_rows(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 { return Ok(()); }
        let rows = batch.num_rows();
        let input = u64::try_from(batch.get_array_memory_size()).map_err(|_| "Ordinary Arrow extent overflow")?;
        let row_bytes = input.div_ceil(rows as u64).max(1);
        let target = (self.file_bytes / 2).max(1);
        let mut offset = 0usize;
        while offset < rows {
            self.active()?;
            self.open_next()?;
            // The last admitted slot retains the original full hard quota;
            // a soft rollover must never manufacture an extra allocation.
            let may_roll = self.closed.len() + 1 < self.data_uris.len();
            if !may_roll {
                let writer = self.writer.as_mut().ok_or("Missing original final encoder")?;
                self.runtime.block_on(writer.write_native_rows(&batch.slice(offset, rows - offset)))
                    .map_err(|error| error.to_string())?;
                break;
            }
            let writer = self.writer.as_ref().ok_or("Missing original active encoder")?;
            let observed = writer.reserved_stage_bytes();
            let used = observed.max(self.active_input_bytes);
            let remaining = target.saturating_sub(used);
            if writer.metrics().rows > 0 && (remaining < row_bytes || used >= target) {
                self.seal_active()?;
                continue;
            }
            // A large batch is divided without copying or assuming its
            // average row extent is an encoded-size proof. The actual SDK
            // stage remains protected by the original write-before quota.
            let capacity = usize::try_from((remaining / row_bytes).max(1)).unwrap_or(usize::MAX);
            let count = (rows - offset).min(capacity);
            let window = batch.slice(offset, count);
            let writer = self.writer.as_mut().ok_or("Missing original active encoder")?;
            self.runtime.block_on(writer.write_native_rows(&window)).map_err(|error| error.to_string())?;
            self.active_input_bytes = self.active_input_bytes.checked_add(row_bytes.checked_mul(count as u64)
                .ok_or("Ordinary input rollover extent overflow")?).ok_or("Ordinary input rollover extent overflow")?;
            offset += count;
            if writer.reserved_stage_bytes().max(self.active_input_bytes) >= target {
                self.seal_active()?;
            }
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
        crate::table::managed_reference::remaining_commit_time(options.deadline_epoch_ms)?;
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
        let provider = ordinary_provider(&binding.dataset_uri)?;
        let create = binding.operation == LanceWriteOperation::Create as i32;
        let mutation = matches!(binding.operation(), LanceWriteOperation::Update | LanceWriteOperation::Merge)
            && ordinary_replacement_profile(provider, binding.schema_profile);
        let append = binding.operation == LanceWriteOperation::Append as i32 || mutation;
        let replace = binding.operation == LanceWriteOperation::Overwrite as i32
            && ordinary_replacement_profile(provider, binding.schema_profile);
        if !(create && binding.expected_read_version == 0 && binding.base_snapshot.is_none()
                && file.base_manifest.is_none() && options.base_manifest_len == 0
            || (append || replace) && binding.expected_read_version > 0 && binding.base_snapshot.is_some()
                && file.base_manifest.is_some() && !options.base_manifest.is_null()
                && options.base_manifest_len > 0 && options.base_manifest_len <= 8 * 1024 * 1024)
            || binding.original_input_allocation.is_some() || binding.original_input_task.is_some()
            || binding.catalog.is_none() || binding.write_id.is_empty() || binding.generation.is_empty()
            || file.task_attempt.as_ref() != Some(&attempt)
        {
            return Err("Only original ordinary CREATE/APPEND/OVERWRITE Dataset staging is admitted here".into());
        }
        let name = format!("attempt-{}", crate::write::write_identity::hex_digest(&Sha256::digest(attempt.encode_to_vec())));
        if binding.allocation_staging_prefix.is_empty()
            || binding.transaction_staging_prefix != format!("{}/{name}", binding.allocation_staging_prefix)
            || file.data_uri != format!("{}/data/{name}.lance", binding.dataset_uri)
            || file.maximum_file_bytes == 0 || file.maximum_file_bytes > MAXIMUM_FILE_BYTES
            || file.maximum_transaction_bytes == 0 || file.maximum_transaction_bytes > MAXIMUM_TRANSACTION_BYTES
            || file.writer_cache_bytes == 0 || file.writer_cache_bytes > file.maximum_file_bytes
        {
            return Err("Invalid original bounded ordinary file extent".into());
        }
        let maximum_files = if file.maximum_files == 0 { 1 } else { file.maximum_files as usize };
        let data_uris = if file.data_uris.is_empty() {
            vec![file.data_uri.clone()]
        } else {
            if file.data_uris.len() < 2 || file.data_uris.first() != Some(&file.data_uri) {
                return Err("Original ordinary multi-file roster is incomplete".into());
            }
            file.data_uris.clone()
        };
        if maximum_files > MAX_FILES || data_uris.len() > maximum_files
            || data_uris.iter().enumerate().any(|(ordinal, uri)| {
                let suffix = if ordinal == 0 { String::new() } else { format!("-{ordinal:03}") };
                *uri != format!("{}/data/{name}{suffix}.lance", binding.dataset_uri)
            }) {
            return Err("Invalid original ordinary output roster".into());
        }
        let stage_bytes = file.maximum_file_bytes.checked_mul(data_uris.len() as u64)
            .ok_or("Ordinary task staging resource overflow")?;
        let total = stage_bytes.checked_add(file.maximum_transaction_bytes)
            .ok_or("Ordinary file resource overflow")?;
        let read = total.checked_add(options.base_manifest_len as u64).ok_or("Ordinary file read overflow")?;
        let memory = (options.base_manifest_len as u64).checked_mul(2)
            .and_then(|base_bytes| file.writer_cache_bytes.checked_add(base_bytes))
            .ok_or("Ordinary file local decode memory overflow")?;
        let delivery_memory = if provider == Provider::S3 {
            file.maximum_file_bytes.checked_add(2 * file.maximum_transaction_bytes + 64 * 1024)
                .ok_or("Ordinary S3 delivery memory extent overflow")?
        } else { 0 };
        if stage_bytes > options.spill_bytes || memory.max(delivery_memory) > options.native_memory_bytes
            || read > options.object_read_bytes || total > options.object_write_bytes
        {
            return Err("Original ordinary file exceeds its actual task grant".into());
        }
        let arrow = arrow_schema::Schema::try_from(schema).map_err(|error| error.to_string())?;
        let digest = crate::schema::physical_schema_identity::try_fingerprint(&arrow).map_err(|error| error.to_string())?;
        let fence = binding.schema_fence_sha256.as_ref().ok_or("Missing original physical schema fence")?;
        if fence.algorithm != checksum::Algorithm::Sha256 as i32 || fence.digest.as_slice() != digest.as_slice()
            || !arrow.fields().iter().map(|field| field.name()).eq(binding.write_column_names.iter())
        {
            return Err("Ordinary initial schema differs from its original allocation".into());
        }
        let runtime = runtime()?;
        let base = if append || replace {
            let reference = binding.base_snapshot.as_ref().ok_or("Missing original APPEND snapshot")?;
            let receipt = file.base_manifest.as_ref().ok_or("Missing original APPEND receipt")?;
            if reference.version != binding.expected_read_version || reference.catalog != binding.catalog
                || reference.dataset_uri != binding.dataset_uri || reference.physical_schema_sha256.as_ref() != Some(fence)
                || receipt.relative_path != reference.manifest_relative_path
                || receipt.content_sha256 != reference.manifest_sha256 {
                return Err("Original APPEND differs from its accepted allocation".into());
            }
            let bytes = unsafe { std::slice::from_raw_parts(options.base_manifest, options.base_manifest_len) };
            let (base, _) = runtime.block_on(crate::write::snapshot_change::read_ordinary_write_base(
                bytes, reference, mutation)).map_err(|error| error.to_string())?;
            Some(base)
        } else { None };
        // APPEND retains the official accepted field IDs, CREATE allocates them once.
        let lance = match &base {
            Some(value) if replace => crate::write::snapshot_change::replacement_schema(value)
                .map_err(|error| error.to_string())?,
            Some(value) => value.schema.clone(),
            None => ModernStagedWriter::initial_dataset_schema(&arrow).map_err(|error| error.to_string())?,
        };
        let spill = parse_required_string(options.spill_directory, "spill_directory", 8192)?;
        let writer = ModernStagedWriter::open_for_accepted_schema(Path::new(&spill),
            file.maximum_file_bytes, file.writer_cache_bytes, ConcreteFileVersion::V2_0, &lance)
            .map_err(|error| error.to_string())?;
        let file_bytes = file.maximum_file_bytes;
        let cache_bytes = file.writer_cache_bytes;
        Ok(Box::into_raw(Box::new(LanceCOrdinaryFileStage {
            runtime, writer: Some(writer), closed: Vec::with_capacity(data_uris.len()),
            binding, schema: lance, base, data_uris, spill: PathBuf::from(spill),
            spill_bytes: options.spill_bytes, write_bytes: options.object_write_bytes,
            file_bytes, cache_bytes, active_input_bytes: 0, facts: None,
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
        stage.write_rows(&batch)?;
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
    output: *mut LanceCOrdinaryStageFacts,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary file stage")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing ordinary stage facts output")?;
        stage.permitted()?;
        if let Some(facts) = stage.facts { *output = facts; return Ok(0); }
        stage.failed = true;
        stage.seal_active()?;
        let mut facts = LanceCOrdinaryStageFacts::default();
        facts.file_count = stage.closed.len() as u32;
        for file in &stage.closed {
            facts.rows = facts.rows.checked_add(file.facts.rows).ok_or("Ordinary row total overflow")?;
            facts.bytes = facts.bytes.checked_add(file.facts.bytes).ok_or("Ordinary physical total overflow")?;
            facts.columnar_conversion_copied_bytes = facts.columnar_conversion_copied_bytes
                .checked_add(file.facts.columnar_conversion_copied_bytes).ok_or("Ordinary conversion total overflow")?;
        }
        stage.active()?;
        stage.facts = Some(facts);
        stage.failed = false;
        *output = facts;
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_file_facts(
    stage: *mut LanceCOrdinaryFileStage, ordinal: u32, out: *mut LanceCOrdinaryFileFacts,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_ref() }.ok_or("Missing original ordinary file stage")?;
        let output = unsafe { out.as_mut() }.ok_or("Missing original ordinal facts output")?;
        stage.permitted()?;
        if stage.facts.is_none() { return Err("Unsealed original ordinary stage".into()); }
        *output = stage.closed.get(ordinal as usize).ok_or("Unknown original file ordinal")?.facts;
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
    receipts: *const LanceCOrdinaryVerifiedData,
    receipt_count: usize,
    out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if out.is_null() { return Err("Missing ordinary transaction output".into()); }
        unsafe { ptr::write(out, LanceCBuffer::empty()); }
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary stage")?;
        stage.permitted()?;
        let facts = stage.facts.ok_or("Original ordinary stage has not completed")?;
        let file = stage.binding.ordinary_file.as_ref().ok_or("Missing original ordinary extent")?;
        if receipt_count != facts.file_count as usize || receipt_count != stage.closed.len()
            || (facts.rows == 0) != (receipt_count == 0) || (receipt_count == 0) != receipts.is_null() {
            return Err("Original ordinary transaction differs from its exact completed data roster".into());
        }
        let receipts = if receipt_count == 0 { &[] } else {
            unsafe { std::slice::from_raw_parts(receipts, receipt_count) }
        };
        let mut fragments = Vec::with_capacity(receipt_count);
        let mut receipt_bytes = 0u64;
        for (ordinal, (sealed, receipt)) in stage.closed.iter().zip(receipts).enumerate() {
            if receipt.exact_revision.is_null() || receipt.revision_len == 0 || receipt.revision_len > 16 * 1024
                || receipt.observed_sha256.is_null() {
                return Err("Missing original independently verified ordinal data receipt".into());
            }
            receipt_bytes = receipt_bytes.checked_add(receipt.revision_len as u64 + 32)
                .ok_or("Original DATA receipt extent overflow")?;
            if receipt_bytes > file.maximum_transaction_bytes {
                return Err("Original ordered DATA receipt metadata exceeds its grant".into());
            }
            let revision = ExactObjectRevisionRef::decode(unsafe {
                std::slice::from_raw_parts(receipt.exact_revision, receipt.revision_len)
            }).map_err(|_| "Invalid original ordinary file receipt")?;
            let actual_uri = stage.data_uris.get(ordinal).ok_or("Unknown original data ordinal")?;
            let uri = url::Url::parse(actual_uri).map_err(|_| "Invalid original ordinary data URI")?;
            if revision.provider != ordinary_provider(&stage.binding.dataset_uri)? as i32
                || ordinary_provider(actual_uri)? != ordinary_provider(&stage.binding.dataset_uri)?
                || revision.scope_sha256.len() != 32
                || revision.object_key != uri.path().trim_start_matches('/')
                || revision.size_bytes != Some(sealed.facts.bytes) || sealed.facts.rows == 0 || sealed.facts.bytes == 0
                || !crate::ffi::source_version::valid_version(&revision.version_id) {
                return Err("Original ordinal provider receipt differs from the closed SDK extent".into());
            }
            let observed: [u8; 32] = unsafe { std::slice::from_raw_parts(receipt.observed_sha256, 32) }
                .try_into().map_err(|_| "Expected original independent SHA-256")?;
            let name = actual_uri.rsplit('/').next().ok_or("Missing original allocated filename")?;
            let fragment = sealed.staged_facts.fragment_after_readback(&stage.schema, ConcreteFileVersion::V2_0, name, observed)
                .map_err(|error| error.to_string())?;
            fragments.push(fragment);
        }

        // The pinned SDK allocates the ordinary initial operation metadata, not a
        // reconstructed Arrow field map. The unchanged original attempt selects
        // one deterministic transaction id so recovery cannot reserve another key.
        use lance_table::transaction::{Operation, TransactionBuilder, validate_operation};
        // The private transaction seals only the newly written data. The original
        // publisher independently binds updated row IDs and builds the SDK Update.
        let operation = if matches!(stage.binding.operation(),
            LanceWriteOperation::Append | LanceWriteOperation::Update | LanceWriteOperation::Merge) {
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
    ordinal: u32,
    offset: u64,
    output: *mut u8,
    count: usize,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing original ordinary file stage")?;
        stage.permitted()?;
        if stage.facts.is_none() { return Err("Unsealed ordinary file stage".into()); }
        let file = stage.closed.get_mut(ordinal as usize).ok_or("Unknown original file ordinal")?;
        let facts = file.facts;
        if output.is_null() || count == 0 || count > READ_WINDOW
            || offset.checked_add(count as u64).is_none_or(|end| end > facts.bytes)
        {
            return Err("Invalid bounded ordinary file range".into());
        }
        let reader = file.reader.as_mut().ok_or("Missing original completed file reader")?;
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
        if let Some(writer) = owner.writer.as_mut() {
            if owner.failed {
                writer.abort_failed_stage().map_err(|error| error.to_string())?;
            } else {
                if let Err(error) = owner.runtime.block_on(writer.finish()) {
                    owner.failed = true;
                    return Err(error.to_string());
                }
                writer.close_completed_stage().map_err(|error| error.to_string())?;
            }
            owner.writer.take();
        }
        // Retry is idempotent if a previous local removal failed part way.
        // Never drop an outstanding owner merely because one file closed.
        for file in &mut owner.closed {
            file.reader = None;
            file.stage.close()?;
        }
        drop(unsafe { Box::from_raw(stage) });
        Ok(0)
    })
}
