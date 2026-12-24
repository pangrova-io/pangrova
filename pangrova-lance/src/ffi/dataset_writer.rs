//! Dataset write lifecycle on the one modern SDK graph.
//!
//! The uncommitted fragment producer, the transaction sidecar and the
//! control-plane fragment keep the production contract exactly; only the SDK
//! seam moves. finish() still never publishes a manifest: the connector owns
//! the single aggregate commit through its own prepared-write command.
use std::{
    ffi::c_char,
    ptr, slice,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{sync_channel, Receiver, SyncSender},
        Arc,
    },
    thread::JoinHandle,
};

use arrow_array::{
    ffi::FFI_ArrowArray, RecordBatch, RecordBatchIterator, RecordBatchReader, StructArray,
};
use arrow_schema::{ffi::FFI_ArrowSchema, ArrowError, DataType, Schema, SchemaRef};
use lance::dataset::{transaction::Transaction, InsertBuilder, WriteMode, WriteParams};
use lance_file::version::LanceFileVersion;
use object_store::{path::Path, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    blob::contract,
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm as ChecksumAlgorithm, AcceptedSourceSnapshotRef,
        Checksum as CanonicalChecksum, LanceTransactionReference, LanceWriteFragment,
        LanceWriteOperation, TaskAttemptId as CanonicalTaskAttemptId,
    },
    table::managed_reference,
    ffi::reader::ffi,
    ffi::storage::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage},
    schema::physical_schema_identity,
    storage::execution_context::{AtomicCommitStore, StorageContext},
    write::write_drain::LanceCWriteDrainEvidence,
    write::write_identity::{hex_digest, parse_required_string, parse_task_attempt},
};

const LANCE_WRITE_FRAGMENT_VERSION: u32 = 2;
const SHA256_DIGEST_SIZE: usize = 32;
const MAX_TRANSACTION_SIDECAR_BYTES: usize = 64 * 1024 * 1024;
const MAX_INLINE_FRAGMENT_BYTES: usize = 64 * 1024;
const MAX_ACCEPTED_BASE_BYTES: usize = 64 * 1024;

pub(crate) fn ordinary_write_operation(value: i32) -> Result<LanceWriteOperation, String> {
    let operation = LanceWriteOperation::try_from(value)
        .map_err(|_| "Lance write operation is outside the canonical enum".to_owned())?;
    if matches!(operation, LanceWriteOperation::Unspecified | LanceWriteOperation::Update | LanceWriteOperation::Merge) {
        return Err("Expected an ordinary non-mutation dataset writer".to_owned());
    }
    Ok(operation)
}

fn write_mode(operation: LanceWriteOperation) -> WriteMode {
    match operation {
        LanceWriteOperation::Create => WriteMode::Create,
        LanceWriteOperation::Append => WriteMode::Append,
        LanceWriteOperation::Overwrite => WriteMode::Overwrite,
        LanceWriteOperation::Unspecified | LanceWriteOperation::Update
        | LanceWriteOperation::Merge => unreachable!("validated before use"),
    }
}

/// Opaque handle to a Lance dataset writer.
pub struct LanceCWriter {
    runtime: Arc<tokio::runtime::Runtime>,
    uri: String,
    schema: SchemaRef,
    operation: LanceWriteOperation,
    expected_read_version: u64,
    accepted_base_snapshot: Option<AcceptedSourceSnapshotRef>,
    schema_fence_sha256: [u8; SHA256_DIGEST_SIZE],
    write_id: String,
    tenant_id: String,
    generation: String,
    transaction_staging_prefix: String,
    task_attempt: CanonicalTaskAttemptId,
    batch_sender: Option<SyncSender<RecordBatch>>,
    writer_thread: Option<JoinHandle<Result<Transaction, String>>>,
    cancelled: Arc<AtomicBool>,
    finished: bool,
    rows_written: u64,
    input_bytes: u64,
    storage: StorageContext,
    drained: bool,
    drain_failure: Option<String>,
}

struct ChannelBatchReader {
    receiver: Receiver<RecordBatch>,
    schema: SchemaRef,
    cancelled: Arc<AtomicBool>,
    cancellation_reported: bool,
}

impl Iterator for ChannelBatchReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let cancellation = |reported: &mut bool| {
            if *reported {
                None
            } else {
                *reported = true;
                Some(Err(ArrowError::InvalidArgumentError(
                    "Lance FFI writer cancelled before finish".to_owned(),
                )))
            }
        };
        if self.cancelled.load(Ordering::Acquire) {
            return cancellation(&mut self.cancellation_reported);
        }
        match self.receiver.recv() {
            Ok(_) if self.cancelled.load(Ordering::Acquire) => {
                cancellation(&mut self.cancellation_reported)
            }
            Ok(batch) => Some(Ok(batch)),
            Err(_) if self.cancelled.load(Ordering::Acquire) => {
                cancellation(&mut self.cancellation_reported)
            }
            Err(_) => None,
        }
    }
}

impl RecordBatchReader for ChannelBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

pub(crate) fn validate_relative_object_key(value: &str, field: &str) -> Result<(), String> {
    if value.is_empty()
        || value.len() > 2048
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains("//")
        || value.contains('\\')
        || value.contains("://")
        || !value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.' | b'=')
        })
        || value
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(format!(
            "{field} must be a normalized dataset-relative object key"
        ));
    }
    Ok(())
}

pub(crate) fn transaction_object_key(prefix: &str, transaction_sha256: &[u8]) -> Result<String, String> {
    validate_relative_object_key(prefix, "transaction_staging_prefix")?;
    Ok(format!(
        "{prefix}/transaction-{}.pb",
        hex_digest(transaction_sha256)
    ))
}

pub(crate) fn object_path(base: &Path, relative_key: &str) -> Result<Path, String> {
    validate_relative_object_key(relative_key, "relative_object_key")?;
    Ok(relative_key
        .split('/')
        .fold(base.clone(), |path, segment| path.join(segment)))
}

async fn write_transaction_sidecar(
    storage: &StorageContext,
    dataset_uri: &str,
    relative_key: &str,
    transaction: &[u8],
) -> Result<String, String> {
    // The scoped Worker-local store stays the only object authority; no ambient
    // provider client is created for the sidecar.
    let (store, base) = storage.ordinary_object_store(dataset_uri).await?;
    let path = object_path(&base, relative_key)?;
    let result = store
        .put(&path, bytes::Bytes::copy_from_slice(transaction).into())
        .await
        .map_err(|error| format!("failed to write Lance transaction sidecar: {error}"))?;
    let version = result
        .version
        .filter(|value| !value.is_empty() && value != "null")
        .unwrap_or_default();
    validate_sidecar_version(dataset_uri, &version)?;
    Ok(version)
}

pub(crate) fn validate_sidecar_version(uri: &str, version: &str) -> Result<(), String> {
    if !version.is_empty() && (!uri.starts_with("s3://") || version == "null" || version.len() > 1024)
    {
        return Err("Invalid write-time S3 sidecar version".into());
    }
    Ok(())
}

fn parse_sha256(
    value: *const u8,
    len: usize,
    name: &str,
) -> Result<[u8; SHA256_DIGEST_SIZE], String> {
    if value.is_null() || len != SHA256_DIGEST_SIZE {
        return Err(format!(
            "{name} must contain exactly {SHA256_DIGEST_SIZE} bytes"
        ));
    }
    let mut digest = [0_u8; SHA256_DIGEST_SIZE];
    digest.copy_from_slice(unsafe { slice::from_raw_parts(value, len) });
    Ok(digest)
}

pub(crate) fn sha256(value: &[u8]) -> Vec<u8> {
    Sha256::digest(value).to_vec()
}

fn transaction_bytes(transaction: &Transaction) -> Result<Vec<u8>, String> {
    Ok(lance_table::format::pb::Transaction::try_from(transaction)
        .map_err(|error| format!("invalid Lance transaction protobuf: {error}"))?
        .encode_to_vec())
}

fn start_writer(writer: &mut LanceCWriter) -> Result<(), String> {
    if writer.finished || writer.drained || writer.cancelled.load(Ordering::Acquire) {
        return Err("Dataset writer cannot start IO after finish or drain".into());
    }
    if writer.batch_sender.is_some() {
        return Ok(());
    }

    // Two in-flight batches provide producer/consumer overlap while bounding
    // memory independently of dataset size.
    let (sender, receiver) = sync_channel(2);
    let runtime = writer.runtime.clone();
    let uri = writer.uri.clone();
    let reader_schema = writer.schema.clone();
    let cancelled = writer.cancelled.clone();
    let operation = writer.operation;
    let expected_read_version = writer.expected_read_version;
    let expected_schema_fence = writer.schema_fence_sha256;
    let accepted_base = writer.accepted_base_snapshot.clone();
    let storage = writer.storage.clone();
    let thread = std::thread::Builder::new()
        .name("lance-ffi-writer".to_owned())
        .spawn(move || {
            // The SDK consumes an owned stream source; the channel reader keeps
            // the single-shot cancellation error of the production contract.
            let source = RecordBatchIterator::new(
                ChannelBatchReader {
                    receiver,
                    schema: reader_schema.clone(),
                    cancelled,
                    cancellation_reported: false,
                },
                reader_schema,
            );
            AtomicCommitStore::for_uri(&uri)?;
            runtime.block_on(async move {
                // An uncommitted write never publishes a version, so it carries no
                // commit handler; the connector's prepared write owns that commit.
                // The Worker-owned immutable storage settings remain the only
                // provider authority; no ambient client is created.
                let params = WriteParams {
                    mode: write_mode(operation),
                    store_params: Some(storage.static_params()),
                    // The ordinary cohort admits only the V1/V2_0/V2_1 file grammar, so the
                    // production writer must not fall back to the SDK's V2_2 default.
                    data_storage_version: Some(LanceFileVersion::V2_0),
                    ..Default::default()
                };
                let transaction = match operation {
                    LanceWriteOperation::Create => {
                        if expected_read_version != 0 {
                            return Err(format!(
                                "CREATE requires expected_read_version=0, got {expected_read_version}"
                            ));
                        }
                        InsertBuilder::new(uri.as_str())
                            .with_params(&params)
                            .execute_uncommitted_stream(source)
                            .await
                            .map_err(|error| format!("uncommitted CREATE error: {error}"))
                    }
                    LanceWriteOperation::Append | LanceWriteOperation::Overwrite => {
                        if expected_read_version == 0 {
                            return Err(format!(
                                "{:?} requires a non-zero expected_read_version",
                                operation
                            ));
                        }
                        let fenced_dataset = crate::write::managed::open_for_uncommitted_write(
                            &storage,
                            accepted_base
                                .as_ref()
                                .ok_or("Positive Dataset write lacks its accepted base")?,
                        )
                        .await?;
                        if operation == LanceWriteOperation::Append {
                            let existing: Schema = fenced_dataset.schema().into();
                            let actual = physical_schema_identity::try_fingerprint(&existing)
                                .map_err(|error| error.to_string())?;
                            if actual != expected_schema_fence {
                                return Err(
                                    "APPEND output schema fence does not match the expected Lance snapshot"
                                        .to_owned(),
                                );
                            }
                        }
                        InsertBuilder::new(Arc::new(fenced_dataset))
                            .with_params(&params)
                            .execute_uncommitted_stream(source)
                            .await
                            .map_err(|error| {
                                format!("uncommitted {:?} error: {error}", operation)
                            })
                    }
                    LanceWriteOperation::Unspecified | LanceWriteOperation::Update | LanceWriteOperation::Merge => unreachable!("validated before use"),
                }?;

                if transaction.read_version != expected_read_version {
                    return Err(format!(
                        "Lance returned read_version={} for expected_read_version={expected_read_version}",
                        transaction.read_version
                    ));
                }
                Ok(transaction)
            })
        })
        .map_err(|error| format!("failed to start Lance writer thread: {error}"))?;

    writer.batch_sender = Some(sender);
    writer.writer_thread = Some(thread);
    Ok(())
}

fn join_writer(writer: &mut LanceCWriter) -> Result<Option<Transaction>, String> {
    writer.batch_sender.take();
    match writer.writer_thread.take() {
        Some(thread) => match thread.join() {
            Ok(result) => {
                // Only a successful close proves that SDK encoders and multipart uploads joined.
                // An error path drops the unfinished writer, and its Drop only schedules the
                // multipart abort asynchronously, so that path stays drain-unconfirmed.
                if result.is_ok() {
                    writer.drained = true;
                } else if let Err(error) = &result {
                    writer.drain_failure = Some(error.clone());
                }
                result.map(Some)
            }
            Err(_) => {
                let error =
                    "Lance writer thread panicked before SDK drain could be verified".to_owned();
                writer.drain_failure = Some(error.clone());
                Err(error)
            }
        },
        None => {
            if let Some(error) = &writer.drain_failure {
                return Err(error.clone());
            }
            writer.drained = true;
            Ok(None)
        }
    }
}

/// Open a task-attempt-private Dataset writer. The schema is borrowed: the
/// caller keeps ownership and releases it.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_writer_open(
    storage: *const LanceCStorage,
    uri: *const c_char,
    schema_ptr: *const FFI_ArrowSchema,
    operation: i32,
    expected_read_version: u64,
    accepted_base_snapshot: *const u8,
    accepted_base_snapshot_len: usize,
    schema_fence_sha256: *const u8,
    schema_fence_len: usize,
    write_id: *const c_char,
    tenant_id: *const c_char,
    generation: *const c_char,
    transaction_staging_prefix: *const c_char,
    task_attempt: *const u8,
    task_attempt_len: usize,
) -> *mut LanceCWriter {
    ffi(ptr::null_mut(), || {
        if uri.is_null() || schema_ptr.is_null() {
            return Err("uri and schema_ptr must not be NULL".to_owned());
        }
        let uri_str = parse_required_string(uri, "uri", 8192)?;
        AtomicCommitStore::for_uri(&uri_str)?;
        let operation = ordinary_write_operation(operation)?;
        if (operation == LanceWriteOperation::Create && expected_read_version != 0)
            || (operation != LanceWriteOperation::Create && expected_read_version == 0)
        {
            return Err(
                "CREATE requires version 0; APPEND/OVERWRITE require a non-zero version".to_owned(),
            );
        }
        let schema_fence_sha256 =
            parse_sha256(schema_fence_sha256, schema_fence_len, "schema_fence_sha256")?;
        let write_id = parse_required_string(write_id, "write_id", 512)?;
        let tenant_id = parse_required_string(tenant_id, "tenant_id", 512)?;
        let generation = parse_required_string(generation, "generation", 512)?;
        let transaction_staging_prefix =
            parse_required_string(transaction_staging_prefix, "transaction_staging_prefix", 2048)?;
        validate_relative_object_key(&transaction_staging_prefix, "transaction_staging_prefix")?;
        let task_attempt = parse_task_attempt(task_attempt, task_attempt_len)?;

        let schema: SchemaRef = Arc::new(
            Schema::try_from(unsafe { &*schema_ptr })
                .map_err(|error| format!("failed to import schema: {error}"))?,
        );
        contract::require_managed_dataset_schema(schema.as_ref())?;
        let actual_schema_fence = physical_schema_identity::try_fingerprint(schema.as_ref())
            .map_err(|error| error.to_string())?;
        if actual_schema_fence != schema_fence_sha256 {
            return Err("output Arrow schema does not match schema_fence_sha256".to_owned());
        }

        let base = if expected_read_version == 0 {
            if accepted_base_snapshot_len != 0 {
                return Err("CREATE Dataset write must not carry an accepted base".to_owned());
            }
            None
        } else {
            if accepted_base_snapshot.is_null()
                || accepted_base_snapshot_len == 0
                || accepted_base_snapshot_len > MAX_ACCEPTED_BASE_BYTES
            {
                return Err(
                    "Positive Dataset write requires bounded accepted base metadata".to_owned(),
                );
            }
            let bytes = unsafe {
                slice::from_raw_parts(accepted_base_snapshot, accepted_base_snapshot_len)
            };
            let reference = AcceptedSourceSnapshotRef::decode(bytes)
                .map_err(|error| error.to_string())?;
            if reference.encode_to_vec() != bytes
                || reference.tenant_id != tenant_id
                || reference
                    .physical_schema_sha256
                    .as_ref()
                    .is_none_or(|digest| digest.digest != schema_fence_sha256)
            {
                return Err(
                    "Dataset accepted base tenant/schema or canonical encoding differs".to_owned(),
                );
            }
            managed_reference::validate(&reference, &uri_str, expected_read_version)?;
            Some(reference)
        };
        let context = scoped_storage(storage, &uri_str, Some(&tenant_id))?;
        if let Some(reference) = &base {
            context.require_binding(reference.catalog.as_ref().unwrap(), &tenant_id)?;
        }
        Ok(Box::into_raw(Box::new(LanceCWriter {
            runtime: crate::ffi::reader::runtime()?,
            storage: context,
            uri: uri_str,
            schema,
            operation,
            expected_read_version,
            accepted_base_snapshot: base,
            schema_fence_sha256,
            write_id,
            tenant_id,
            generation,
            transaction_staging_prefix,
            task_attempt,
            batch_sender: None,
            writer_thread: None,
            cancelled: Arc::new(AtomicBool::new(false)),
            finished: false,
            drained: false,
            drain_failure: None,
            rows_written: 0,
            input_bytes: 0,
        })))
    })
}

/// Write a batch to the Lance dataset via Arrow C Data Interface. The array is
/// consumed even on error and reset to an empty ArrowArray; the schema is
/// borrowed and stays owned by the caller.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_writer_write_batch(
    writer: *mut LanceCWriter,
    array_ptr: *mut FFI_ArrowArray,
    schema_ptr: *mut FFI_ArrowSchema,
) -> i32 {
    ffi(-1, || {
        if array_ptr.is_null() {
            return Err("array_ptr must not be NULL".to_owned());
        }
        // Consume and clear the caller slot even when a later guard fails.
        let ffi_array = unsafe { std::mem::replace(&mut *array_ptr, FFI_ArrowArray::empty()) };
        if writer.is_null() || schema_ptr.is_null() {
            return Err("writer, array_ptr, and schema_ptr must not be NULL".to_owned());
        }
        let writer = unsafe { &mut *writer };
        if writer.finished || writer.drained || writer.cancelled.load(Ordering::Acquire) {
            return Err("Dataset writer refuses a batch after finish or drain".to_owned());
        }
        let ffi_schema = unsafe { &*schema_ptr };
        let data = unsafe { arrow_array::ffi::from_ffi(ffi_array, ffi_schema) }
            .map_err(|error| format!("failed to import Arrow batch: {error}"))?;
        if !matches!(data.data_type(), DataType::Struct(_)) {
            return Err("Dataset write input must be a complete Arrow struct".to_owned());
        }
        let batch = RecordBatch::from(StructArray::from(data));
        if batch.schema().as_ref() != writer.schema.as_ref() {
            return Err("batch schema differs from writer schema".to_owned());
        }
        start_writer(writer)?;
        let Some(sender) = writer.batch_sender.as_ref() else {
            return Err("Lance writer channel was not initialized".to_owned());
        };
        let rows = u64::try_from(batch.num_rows())
            .map_err(|_| "Dataset batch row count exceeds u64".to_owned())?;
        let input_bytes = u64::try_from(batch.get_array_memory_size())
            .map_err(|_| "Dataset batch byte count exceeds u64".to_owned())?;
        sender
            .send(batch)
            .map_err(|_| "Lance writer stopped before accepting the batch".to_owned())?;
        writer.rows_written = writer
            .rows_written
            .checked_add(rows)
            .ok_or("Dataset writer row count overflow")?;
        writer.input_bytes = writer
            .input_bytes
            .checked_add(input_bytes)
            .ok_or("Dataset writer byte count overflow")?;
        Ok(0)
    })
}

/// Flush all buffered batches without publishing a dataset manifest.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_writer_finish(
    writer: *mut LanceCWriter,
    out_fragment: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if writer.is_null() || out_fragment.is_null() {
            return Err("writer and out_fragment must not be NULL".to_owned());
        }
        unsafe {
            ptr::write(
                out_fragment,
                LanceCBuffer {
                    data: ptr::null_mut(),
                    len: 0,
                    capacity: 0,
                },
            );
        }
        let writer = unsafe { &mut *writer };
        if writer.finished || writer.drained || writer.cancelled.load(Ordering::Acquire) {
            return Err("Dataset writer refuses finish after finish or drain".to_owned());
        }
        // Start the consumer even when no batches were submitted so a successful
        // finish publishes a valid zero-row dataset with the declared schema.
        start_writer(writer)?;
        let Some(transaction) = join_writer(writer)? else {
            return Err("writer thread did not produce a transaction".to_owned());
        };
        let lance_transaction = transaction_bytes(&transaction)?;
        if lance_transaction.is_empty() || lance_transaction.len() > MAX_TRANSACTION_SIDECAR_BYTES {
            return Err("Lance transaction sidecar violates the 64 MiB hard limit".to_owned());
        }
        let transaction_digest = sha256(&lance_transaction);
        let relative_object_key =
            transaction_object_key(&writer.transaction_staging_prefix, &transaction_digest)?;
        let mut fragment = LanceWriteFragment {
            contract_version: LANCE_WRITE_FRAGMENT_VERSION,
            dataset_uri: writer.uri.clone(),
            write_id: writer.write_id.clone(),
            task_attempt: Some(writer.task_attempt.clone()),
            operation: writer.operation as i32,
            read_version: transaction.read_version,
            schema_fence_sha256: writer.schema_fence_sha256.to_vec(),
            transaction: Some(LanceTransactionReference {
                relative_object_key: relative_object_key.clone(),
                s3_version_id: String::new(),
                exact_revision: None,
                generation: writer.generation.clone(),
                size_bytes: lance_transaction.len() as u64,
                sha256: Some(CanonicalChecksum {
                    algorithm: ChecksumAlgorithm::Sha256 as i32,
                    digest: transaction_digest.clone(),
                }),
                tenant_id: writer.tenant_id.clone(),
                write_id: writer.write_id.clone(),
                task_attempt: Some(writer.task_attempt.clone()),
            }),
            rows_written: writer.rows_written,
            input_bytes: writer.input_bytes,
            updated_row_ids: Vec::new(),
        };
        if fragment.encoded_len() > MAX_INLINE_FRAGMENT_BYTES {
            return Err("Lance write fragment exceeds the 64 KiB control-plane limit".to_owned());
        }
        let version = writer.runtime.block_on(write_transaction_sidecar(
            &writer.storage,
            &writer.uri,
            &relative_object_key,
            &lance_transaction,
        ))?;
        if let Some(reference) = &mut fragment.transaction {
            reference.s3_version_id = version;
        }
        let encoded = fragment.encode_to_vec();
        if encoded.len() > MAX_INLINE_FRAGMENT_BYTES {
            return Err("Versioned Lance fragment exceeds the 64 KiB control-plane limit".to_owned());
        }
        unsafe { ptr::write(out_fragment, into_c_buffer(encoded)) };
        writer.finished = true;
        Ok(0)
    })
}

/// Cooperative cancellation retains the writer until its actual SDK work joins.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_writer_drain(
    writer: *mut LanceCWriter,
    evidence: *mut LanceCWriteDrainEvidence,
) -> i32 {
    ffi(-1, || {
        if writer.is_null() || evidence.is_null() {
            return Err("Dataset drain requires its live handle and evidence output".to_owned());
        }
        unsafe {
            *evidence = LanceCWriteDrainEvidence::default();
        }
        let writer = unsafe { &mut *writer };
        if !writer.finished {
            writer.cancelled.store(true, Ordering::Release);
        }
        let result = join_writer(writer);
        unsafe {
            *evidence = LanceCWriteDrainEvidence {
                encoders_and_uploads_joined: u32::from(writer.drained),
                // Dataset writes have no private local FileStage directory.
                // Their SDK objects remain fenced by the durable journal.
                private_stage_cleaned: u32::from(writer.drained),
                staging_publication: 0,
            };
        }
        result.map(|_| 0)
    })
}

/// Releases the local handle after the host thread joins (or never starts).
/// This does not establish SDK abort completion or permit object cleanup.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_writer_destroy(writer: *mut LanceCWriter) -> i32 {
    ffi(-1, || {
        if writer.is_null() {
            return Err("Dataset destroy requires its live handle".to_owned());
        }
        let owner = unsafe { &*writer };
        if owner.batch_sender.is_some() || owner.writer_thread.is_some() {
            return Err("Dataset destroy requires its writer thread to have joined".to_owned());
        }
        drop(unsafe { Box::from_raw(writer) });
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Float64Array};

    #[test]
    fn rejected_dataset_append_consumes_the_caller_arrow_owner() {
        let values = Float64Array::from(vec![1.0000000001]);
        let row = StructArray::new(
            vec![Arc::new(arrow_schema::Field::new(
                "value",
                DataType::Float64,
                false,
            ))]
            .into(),
            vec![Arc::new(values)],
            None,
        );
        let (mut array, mut schema) = arrow_array::ffi::to_ffi(&row.to_data()).unwrap();
        drop(row);
        assert_eq!(
            unsafe { lance_ffi_writer_write_batch(ptr::null_mut(), &mut array, &mut schema) },
            -1
        );
        assert!(array.is_released());
    }

    #[test]
    fn dataset_drain_and_destroy_refuse_missing_owner_without_fabricating_evidence() {
        let mut evidence = LanceCWriteDrainEvidence::default();
        assert_eq!(
            unsafe { lance_ffi_writer_drain(ptr::null_mut(), &mut evidence) },
            -1
        );
        assert_eq!(evidence.encoders_and_uploads_joined, 0);
        assert_eq!(evidence.private_stage_cleaned, 0);
        assert_eq!(unsafe { lance_ffi_writer_destroy(ptr::null_mut()) }, -1);
        assert_eq!(crate::ffi::reader::lance_ffi_abi_version(), 48);
    }

    #[test]
    fn dataset_destroy_releases_joined_local_owner_without_remote_drain_proof() {
        let uri = temporary_dataset_uri();
        let storage = StorageContext::test_local(&uri);
        let writer = Box::into_raw(Box::new(LanceCWriter {
            runtime: crate::ffi::reader::runtime().expect("modern runtime"),
            uri: uri.clone(),
            schema: Arc::new(arrow_schema::Schema::empty()),
            operation: LanceWriteOperation::Create,
            expected_read_version: 0,
            accepted_base_snapshot: None,
            schema_fence_sha256: [0; SHA256_DIGEST_SIZE],
            write_id: "local-release".to_owned(),
            tenant_id: "fixture".to_owned(),
            generation: "isolated".to_owned(),
            transaction_staging_prefix: "not-published".to_owned(),
            task_attempt: CanonicalTaskAttemptId::default(),
            batch_sender: None,
            writer_thread: Some(std::thread::spawn(|| Err("SDK abort remains unproved".to_owned()))),
            cancelled: Arc::new(AtomicBool::new(false)),
            finished: false,
            rows_written: 0,
            input_bytes: 0,
            storage,
            drained: false,
            drain_failure: None,
        }));
        // A finished task still owns a JoinHandle until Drain consumes it.
        assert_eq!(unsafe { lance_ffi_writer_destroy(writer) }, -1);
        let mut evidence = LanceCWriteDrainEvidence::default();
        for _ in 0..2 {
            assert_eq!(unsafe { lance_ffi_writer_drain(writer, &mut evidence) }, -1);
            assert_eq!(evidence.encoders_and_uploads_joined, 0);
            assert_eq!(evidence.private_stage_cleaned, 0);
        }
        let release = unsafe { lance_ffi_writer_destroy(writer) };
        if release != 0 {
            // Let the intentionally failing regression release its fixture.
            drop(unsafe { Box::from_raw(writer) });
        }
        std::fs::remove_dir_all(std::path::Path::new(&uri).parent().unwrap())
            .expect("remove test directory");
        assert_eq!(release, 0);
    }

    #[test]
    fn write_operation_rejects_unspecified_and_foreign_values() {
        assert!(ordinary_write_operation(0).is_err());
        assert!(ordinary_write_operation(99).is_err());
        assert!(ordinary_write_operation(1).is_ok());
    }

    fn temporary_dataset_uri() -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let mut path = std::env::temp_dir();
        path.push(format!("pangrova-m2-write-{}-{}", std::process::id(), nanos));
        std::fs::create_dir_all(&path).expect("temporary dataset root");
        path.push("table.lance");
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn transaction_sidecar_is_written_through_the_scoped_store() {
        let uri = temporary_dataset_uri();
        let storage = StorageContext::test_local(&uri);
        let relative = "attempt-1/transaction-sidecar.pb";
        let payload = b"canonical-transaction-bytes";
        let runtime = crate::ffi::reader::runtime().expect("modern runtime");
        let version = runtime
            .block_on(write_transaction_sidecar(&storage, &uri, relative, payload))
            .expect("sidecar write");
        assert!(version.is_empty(), "a local object store reports no provider version");
        let written = std::path::Path::new(&uri).join(relative);
        assert_eq!(std::fs::read(&written).expect("sidecar bytes"), payload);
    }

    #[test]
    fn relative_object_keys_reject_traversal_and_unnormalized_forms() {
        for rejected in [
            "", "/leading", "trailing/", "a//b", "a\\b", "s3://x", "a/../b", "a/./b", "sp ace",
        ] {
            assert!(
                validate_relative_object_key(rejected, "field").is_err(),
                "{rejected} must be rejected"
            );
        }
        assert!(validate_relative_object_key("attempt-1/transaction-abc.pb", "field").is_ok());
    }

    #[test]
    fn transaction_object_key_binds_the_digest_under_the_staging_prefix() {
        let digest = [0xab_u8; SHA256_DIGEST_SIZE];
        assert_eq!(
            transaction_object_key("attempt-1", &digest).expect("derived key"),
            format!("attempt-1/transaction-{}.pb", "ab".repeat(SHA256_DIGEST_SIZE))
        );
        assert!(transaction_object_key("bad prefix", &digest).is_err());
    }
}
