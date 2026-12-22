//! Positive local SDK/Native ABI evidence. The real versioned OSS/Worker
//! custody fixture is separate; these bytes are locally observed, not a
//! remote provider proof.
use std::{ffi::{CStr, CString}, path::Path as FsPath, ptr, sync::Arc, time::{SystemTime, UNIX_EPOCH}};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::TryStreamExt;
use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;
use uuid::Uuid;

use crate::{
    canonical::pangrova::protocol::v2::{checksum::Algorithm, exact_object_revision_ref::Provider,
        AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum, ExactObjectRevisionRef,
        ExecutionOwnerIdentity, LanceReadObjectReceipt, LanceWriteBinding, LanceWriteOperation,
        OrdinaryDatasetFileIssuance, TaskAttemptId},
    storage::exact_object::ExactObject,
    ffi::ordinary_file::*,
    ffi::reader::{lance_ffi_last_error, runtime},
    write::snapshot_change::{OriginalInitialWinner, prepare_initial_from_original_winners,
        prepare_existing_from_original_winners, read_original_ordinary_base},
    ffi::storage::{LanceCBuffer, lance_ffi_buffer_free},
    write::write_identity::hex_digest,
};

const FILE_BYTES: u64 = 1024 * 1024; // Smaller admitted bound, not an increased production cap.
const TXN_BYTES: u64 = 1024 * 1024;
const ROSTER: usize = 8;
const METADATA_BYTES: u64 = 8 * 1024 * 1024;
const SCOPE: [u8; 32] = [7; 32];
const ROOT_URI: &str = "oss://bucket/variable-ordinary";
type Row = (i64, Option<String>);

fn sha(bytes: &[u8]) -> [u8; 32] { Sha256::digest(bytes).into() }
fn checksum(bytes: &[u8; 32]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: bytes.to_vec() }
}
fn error() -> String {
    let ptr = lance_ffi_last_error();
    if ptr.is_null() { "No ABI diagnostic".into() }
    else { unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned() }
}
fn ok(status: i32) { assert_eq!(status, 0, "{}", error()); }

struct Stage(*mut LanceCOrdinaryFileStage);
impl Stage {
    fn close(&mut self) {
        ok(unsafe { lance_ffi_ordinary_file_close(self.0) });
        self.0 = ptr::null_mut();
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        if !self.0.is_null() { let _ = unsafe { lance_ffi_ordinary_file_close(self.0) }; }
    }
}

// Different ordinary row widths, including NULL and empty, across groups.
// Lance 15 WriteParams' group-checked size limit is soft; verify actual
// closed extents rather than the estimated target. All values are bounded.
fn rows(first: i64) -> Vec<Row> {
    (0..384i64).map(|offset| {
        let id = first + offset;
        if offset % 13 == 0 { return (id, None); }
        if offset % 17 == 0 { return (id, Some(String::new())); }
        let len = match (offset / 96 + offset) % 7 {
            0 => 16_000, 1 => 8_192, 2 => 1_024, 3 => 127, 4 => 31, 5 => 7, _ => 2_048,
        };
        let mut state = (id as u32).wrapping_add(7919);
        let text: String = (0..len).map(|_| {
            state ^= state << 13; state ^= state >> 17; state ^= state << 5;
            char::from(b'a' + (state % 26) as u8)
        }).collect();
        (id, Some(text))
    }).collect()
}

fn member_path(root: &Path, relative: &str) -> Path {
    let relative = Path::parse(relative).unwrap();
    Path::from_iter(root.parts().chain(relative.parts()))
}

fn put_observed(rt: &Runtime, store: &Arc<dyn ObjectStore>, path: &Path, bytes: Vec<u8>) -> ExactObject {
    rt.block_on(async {
        store.put(path, bytes.into()).await.unwrap();
        let observed = crate::table::control_metadata::observe(store.as_ref(), path, None).await.unwrap();
        ExactObject::new(store.clone(), observed, 64 * 1024).unwrap()
    })
}
fn revision(object: &ExactObject) -> ExactObjectRevisionRef {
    let observed = object.original_metadata();
    // The actual local immutable observation is a fixture carrier only. Do
    // not infer that a production OSS ETag is a version ID.
    let token = observed.version.clone().or_else(|| observed.e_tag.clone()).unwrap();
    ExactObjectRevisionRef { provider: Provider::Oss as i32, scope_sha256: SCOPE.to_vec(),
        object_key: observed.location.as_ref().into(), version_id: token, size_bytes: Some(observed.size),
        ..Default::default() }
}
fn read_exact(rt: &Runtime, object: &ExactObject) -> Vec<u8> {
    rt.block_on(async {
        let mut result = Vec::new();
        let mut stream = object.stream_range(0..object.size(), 64 * 1024).await.unwrap();
        while let Some(part) = stream.try_next().await.unwrap() { result.extend_from_slice(&part); }
        result
    })
}

struct Base<'a> {
    reference: &'a AcceptedSourceSnapshotRef,
    receipt: &'a LanceReadObjectReceipt,
    bytes: &'a [u8],
}

fn write_original(rt: &Runtime, store: &Arc<dyn ObjectStore>, spill: &FsPath, root: &Path,
        schema: &SchemaRef, catalog: &CatalogExecutionBinding, values: &[Row],
        name: &str, base: Option<Base<'_>>) -> OriginalInitialWinner {
    let attempt = TaskAttemptId { query_or_job_id: format!("variable-{name}"), task_id: name.into(),
        stage_id: 1, plan_epoch: 1, fencing_token: 1, control_epoch: 1,
        execution_owner: Some(ExecutionOwnerIdentity { owner_id: "fixture-owner".into(),
            owner_incarnation: "fixture-incarnation".into(), fencing_token: 1, }),
        ..Default::default() };
    let attempt_wire = attempt.encode_to_vec();
    let attempt_digest = sha(&attempt_wire);
    let task = format!("attempt-{}", hex_digest(&attempt_digest));
    let names: Vec<_> = (0..ROSTER).map(|ordinal| {
        let suffix = if ordinal == 0 { String::new() } else { format!("-{ordinal:03}") };
        format!("{task}{suffix}.lance")
    }).collect();
    let uris: Vec<_> = names.iter().map(|file| format!("{ROOT_URI}/data/{file}")).collect();
    let base_bytes = base.as_ref().map_or(&[][..], |base| base.bytes);
    let fence = crate::schema::physical_schema_identity::try_fingerprint(schema.as_ref()).unwrap();
    let prefix = format!("_pangrova/write-staging/{name}");
    let version = base.as_ref().map_or(0, |base| base.reference.version);
    let binding = LanceWriteBinding {
        dataset_uri: ROOT_URI.into(), write_id: name.into(), generation: format!("{name}-generation"),
        operation: if version == 0 { LanceWriteOperation::Create as i32 } else { LanceWriteOperation::Append as i32 },
        expected_read_version: version, catalog: Some(catalog.clone()),
        allocation_staging_prefix: prefix.clone(), transaction_staging_prefix: format!("{prefix}/{task}"),
        write_column_names: vec!["id".into(), "label".into()], schema_fence_sha256: Some(checksum(&fence)),
        base_snapshot: base.as_ref().map(|base| (*base.reference).clone()),
        ordinary_file: Some(OrdinaryDatasetFileIssuance { maximum_file_bytes: FILE_BYTES,
            maximum_transaction_bytes: TXN_BYTES, writer_cache_bytes: 128 * 1024,
            maximum_files: ROSTER as u32, data_uri: uris[0].clone(), data_uris: uris,
            task_attempt: Some(attempt), base_manifest: base.as_ref().map(|base| (*base.receipt).clone()),
        }), ..Default::default()
    };
    let wire = binding.encode_to_vec();
    let spill = CString::new(spill.to_str().unwrap()).unwrap();
    let total = FILE_BYTES * ROSTER as u64;
    let deadline_epoch_ms = (SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64) + 120_000;
    let options = LanceCOrdinaryFileOptions { binding: wire.as_ptr(), binding_len: wire.len(),
        task_attempt: attempt_wire.as_ptr(), task_attempt_len: attempt_wire.len(),
        spill_directory: spill.as_ptr(), spill_bytes: total, native_memory_bytes: METADATA_BYTES,
        object_read_bytes: total + TXN_BYTES + base_bytes.len() as u64,
        object_write_bytes: total + TXN_BYTES, deadline_epoch_ms,
        base_manifest: if base_bytes.is_empty() { ptr::null() } else { base_bytes.as_ptr() },
        base_manifest_len: base_bytes.len() };
    let native_schema = arrow_schema::ffi::FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
    let mut stage = Stage(unsafe { lance_ffi_ordinary_file_open(&options, &native_schema) });
    assert!(!stage.0.is_null(), "{}", error());
    for chunk in values.chunks(96) {
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from(chunk.iter().map(|row| row.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(chunk.iter().map(|row| row.1.as_deref()).collect::<Vec<_>>())),
        ]).unwrap();
        let (mut array, exported) = arrow_array::ffi::to_ffi(&StructArray::from(batch).to_data()).unwrap();
        ok(unsafe { lance_ffi_ordinary_file_write(stage.0, &mut array, &exported) });
        assert!(array.is_released());
    }
    let mut summary = LanceCOrdinaryStageFacts::default();
    ok(unsafe { lance_ffi_ordinary_file_finish(stage.0, &mut summary) });
    assert_eq!(summary.rows, values.len() as u64);
    assert!((2..=ROSTER).contains(&(summary.file_count as usize)));
    assert!(summary.bytes <= total);
    let mut data = Vec::new();
    let mut revisions = Vec::new();
    let (mut rows, mut size) = (0, 0);
    for (ordinal, file_name) in names.iter().take(summary.file_count as usize).enumerate() {
        let mut facts = LanceCOrdinaryFileFacts::default();
        ok(unsafe { lance_ffi_ordinary_file_facts(stage.0, ordinal as u32, &mut facts) });
        assert!(facts.rows > 0 && facts.bytes > 0 && facts.bytes <= FILE_BYTES);
        let mut bytes = vec![0; facts.bytes as usize];
        for (index, window) in bytes.chunks_mut(64 * 1024).enumerate() {
            ok(unsafe { lance_ffi_ordinary_file_read(stage.0, ordinal as u32,
                (index * 64 * 1024) as u64, window.as_mut_ptr(), window.len()) });
        }
        assert_eq!(sha(&bytes), facts.sha256);
        let path = root.clone().join("data").join(file_name.as_str());
        let observed = put_observed(rt, store, &path, bytes);
        assert_eq!(observed.size(), facts.bytes);
        assert_eq!(sha(&read_exact(rt, &observed)), facts.sha256);
        revisions.push(revision(&observed).encode_to_vec());
        data.push((observed, facts.sha256));
        rows += facts.rows;
        size += facts.bytes;
    }
    assert_eq!((rows, size), (summary.rows, summary.bytes));
    let verified: Vec<_> = revisions.iter().zip(data.iter()).map(|(wire, (_, observed))| {
        LanceCOrdinaryVerifiedData { exact_revision: wire.as_ptr(), revision_len: wire.len(),
            observed_sha256: observed.as_ptr() }
    }).collect();
    let mut output = LanceCBuffer::empty();
    ok(unsafe { lance_ffi_ordinary_file_prepare_transaction(stage.0, verified.as_ptr(), verified.len(), &mut output) });
    assert!(!output.data.is_null() && output.len > 0 && output.len as u64 <= TXN_BYTES);
    let transaction_bytes = unsafe { std::slice::from_raw_parts(output.data, output.len) }.to_vec();
    unsafe { lance_ffi_buffer_free(output); }
    let digest = sha(&transaction_bytes);
    let relative = format!("{prefix}/{task}/transaction-{}.pb", hex_digest(&digest));
    let transaction = put_observed(rt, store, &member_path(root, &relative), transaction_bytes);
    assert_eq!(sha(&read_exact(rt, &transaction)), digest);
    stage.close();
    let mut uuid: [u8; 16] = attempt_digest[..16].try_into().unwrap();
    uuid[6] = (uuid[6] & 0x0f) | 0x40;
    uuid[8] = (uuid[8] & 0x3f) | 0x80;
    OriginalInitialWinner { data, transaction, transaction_sha256: digest, expected_uuid: Uuid::from_bytes(uuid), rows }
}

fn manifest_rows(rt: &Runtime, manifest: &lance_table::format::Manifest, root: &Path,
        winners: &[&OriginalInitialWinner], fence: [u8; 32]) -> Vec<Row> {
    rt.block_on(async {
        let mut values = Vec::new();
        for fragment in manifest.fragments.iter() {
            let path = root.clone().join("data").join(fragment.files[0].path.as_str());
            let (receipt, _) = winners.iter().flat_map(|winner| &winner.data)
                .find(|(receipt, _)| receipt.location() == &path).unwrap();
            let count = fragment.physical_rows.unwrap() as u64;
            let reader = crate::read::physical_file::open_exact_file(receipt.clone(),
                lance_file::version::ConcreteFileVersion::V2_0, count, Some(fence), METADATA_BYTES).await.unwrap();
            let mut batches = crate::read::physical_file::read_projected(&reader, &["id", "label"], 0..count, 32).await.unwrap();
            while let Some(batch) = batches.try_next().await.unwrap() {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let labels = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                for row in 0..batch.num_rows() {
                    values.push((ids.value(row), (!labels.is_null(row)).then(|| labels.value(row).to_owned())));
                }
            }
        }
        values
    })
}

fn accept_local(rt: &Runtime, store: &Arc<dyn ObjectStore>, root: &Path, catalog: &CatalogExecutionBinding,
        version: u64, fingerprint: &str, fence: [u8; 32], bytes: Vec<u8>)
        -> (ExactObject, AcceptedSourceSnapshotRef, LanceReadObjectReceipt) {
    let digest = sha(&bytes);
    let relative = format!("_pangrova/prepared/{fingerprint}.manifest");
    let observed = put_observed(rt, store, &member_path(root, &relative), bytes);
    let receipt = LanceReadObjectReceipt { relative_path: relative.clone(),
        revision: Some(revision(&observed)), content_sha256: Some(checksum(&digest)), ..Default::default() };
    let reference = AcceptedSourceSnapshotRef { catalog: Some(catalog.clone()), dataset_uri: ROOT_URI.into(),
        version, manifest_relative_path: relative, manifest_sha256: Some(checksum(&digest)),
        physical_schema_sha256: Some(checksum(&fence)), size_bytes: observed.size(),
        naming_scheme: "V2".into(), membership_id: fingerprint.into(), exact_revision_scope_sha256: SCOPE.to_vec(),
        ..Default::default() };
    (observed, reference, receipt)
}

#[test]
fn official_skewed_variable_native_ordinals_preserve_values_and_history() {
    let rt = runtime().unwrap();
    let spill = std::env::temp_dir().canonicalize().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true)]));
    let catalog = CatalogExecutionBinding { catalog_name: "fixture-lake".into(), ..Default::default() };
    let fence = crate::schema::physical_schema_identity::try_fingerprint(schema.as_ref()).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let root = Path::from("variable-ordinary");
    let first_values = rows(1);
    let first = write_original(&rt, &store, &spill, &root, &schema, &catalog, &first_values, "initial", None);
    let intent = "a".repeat(64);
    let initial = rt.block_on(prepare_initial_from_original_winners(&root, std::slice::from_ref(&first),
        fence, &intent, Uuid::new_v4(), 1_765_000_000_000_000_000, METADATA_BYTES)).unwrap();
    assert_eq!(initial.manifest.next_row_id, first.rows);
    assert_eq!(initial.manifest.fragments.len(), first.data.len());
    let frozen = rt.block_on(initial.freeze_in_memory(METADATA_BYTES)).unwrap();
    let (original_manifest, original, original_receipt) = accept_local(&rt, &store, &root, &catalog,
        1, &intent, fence, frozen.manifest_bytes);
    let original_bytes = read_exact(&rt, &original_manifest);
    let base = rt.block_on(read_original_ordinary_base(&original_bytes, &original)).unwrap();
    assert_eq!(manifest_rows(&rt, &base, &root, &[&first], fence), first_values);

    let appended_values = rows(5_001);
    let second = write_original(&rt, &store, &spill, &root, &schema, &catalog, &appended_values, "append",
        Some(Base { reference: &original, receipt: &original_receipt, bytes: &original_bytes }));
    let intent = "b".repeat(64);
    let (next, count) = rt.block_on(prepare_existing_from_original_winners(LanceWriteOperation::Append, &root, &base,
        sha(&original_bytes), original_bytes.len() as u64, std::slice::from_ref(&second), fence,
        &intent, Uuid::new_v4(), 1_765_000_000_001_000_000, METADATA_BYTES)).unwrap();
    assert_eq!(count, first.rows + second.rows);
    assert_eq!(next.manifest.version, 2);
    assert_eq!(next.manifest.next_row_id, count);
    assert_eq!(next.manifest.fragments[..first.data.len()], base.fragments[..]);
    assert_eq!(next.manifest.fragments.len(), first.data.len() + second.data.len());
    let frozen = rt.block_on(next.freeze_in_memory(METADATA_BYTES)).unwrap();
    let (new_manifest, new_reference, _) = accept_local(&rt, &store, &root, &catalog,
        2, &intent, fence, frozen.manifest_bytes);
    let reopened = rt.block_on(read_original_ordinary_base(&read_exact(&rt, &new_manifest), &new_reference)).unwrap();
    let expected: Vec<Row> = first_values.iter().chain(&appended_values).cloned().collect();
    assert_eq!(manifest_rows(&rt, &reopened, &root, &[&first, &second], fence), expected);
    let historical_bytes = read_exact(&rt, &original_manifest);
    assert_eq!(historical_bytes, original_bytes);
    let historical = rt.block_on(read_original_ordinary_base(&historical_bytes, &original)).unwrap();
    assert_eq!(manifest_rows(&rt, &historical, &root, &[&first], fence), first_values);
}
