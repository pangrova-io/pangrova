//! Positive ordinary stable-schema qualification against an isolated real
//! versioned object store. Preparation and observation are the canonical C
//! ABI; the selected historical data is read through the exact SDK session.
use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider,
        observe_schema_mutation_result::Change as ObservedChange,
        AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum, ExactObjectRevisionRef,
        ExecutionOwnerIdentity, LanceAddNullableField, LanceDropField, LanceMutationIntent, LanceMutationSource,
        LancePartitionReadReceipts, LanceReadObjectReceipt, LanceRenameField,
        ObjectStoreExecutionBinding, ObserveSchemaMutationRequest, ObserveSchemaMutationResult, ScanPartitionDetail,
        S3ExecutionSettings, SecurityContext,
    },
    table::control_metadata::observe,
    storage::exact_object::ExactObject,
    qualification::dataset_stage::DatasetOverwriteStage,
    storage::joined_owner::native_owner::{LanceCJoinedReadOwner, LanceCObjectStat},
    ffi::s3_read::{lance_ffi_version_reader_close, lance_ffi_version_reader_read_with_timeout,
        lance_ffi_version_reader_stat, LanceCVersionReader},
    ffi::selected_reader::{lance_ffi_selected_read_task_open, lance_ffi_selected_read_task_close,
        lance_ffi_selected_partition_open, lance_ffi_selected_partition_close,
        lance_ffi_selected_partition_next, LanceCSelectedReadTask, LanceCSelectedPartition},
    ffi::source_version::lance_ffi_managed_source_version_reader_open,
    ffi::reader::lance_ffi_last_error,
    ffi::storage::{lance_ffi_buffer_free, lance_ffi_storage_close, lance_ffi_storage_open},
    read::physical_file::legacy_digest,
    read::reader_output::ROW_POSITION,
    storage::execution_context::StorageContext,
};
use arrow_array::{ffi, Array, Int32Array, Int64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use lance_io::object_store::ObjectStore as LanceStore;
use object_store::{path::Path, GetOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use sha2::{Digest, Sha256};
use std::{ffi::CStr, path::PathBuf, sync::Arc, time::{SystemTime, UNIX_EPOCH}};
use uuid::Uuid;
#[cfg(not(feature = "native-owner-fixtures"))]
use std::ffi::c_void;

const BUCKET: &str = "pangrova-schema-evolution-fixture";
const REGION: &str = "us-east-1";
const INITIAL_TIME: u64 = 1_765_000_000_000_000_000;
const BUDGET: u64 = 8 * 1024 * 1024;
const ROWS: u64 = 3;

struct NativeStorage(*mut LanceCStorage);
impl NativeStorage {
    fn open(bytes: &[u8]) -> Self {
        let storage = unsafe { lance_ffi_storage_open(bytes.as_ptr(), bytes.len()) };
        assert!(!storage.is_null(), "{}", diagnostic());
        Self(storage)
    }
}
impl Drop for NativeStorage {
    fn drop(&mut self) { unsafe { lance_ffi_storage_close(self.0); } }
}

struct Temporary(PathBuf);
impl Drop for Temporary {
    fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
}

fn diagnostic() -> String {
    let error = lance_ffi_last_error();
    if error.is_null() { "No Native diagnostic".into() }
    else { unsafe { CStr::from_ptr(error) }.to_string_lossy().into_owned() }
}

fn checksum(bytes: &[u8]) -> Checksum {
    digest(Sha256::digest(bytes).into())
}
fn digest(bytes: [u8; 32]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: bytes.to_vec() }
}
fn field(hash: &mut Sha256, value: &str) {
    hash.update(u32::try_from(value.len()).unwrap().to_be_bytes());
    hash.update(value.as_bytes());
}

// Same literal route and seal encoding as the shared filesystem and catalog;
// these test receipts themselves are created by actual provider PUT/readback.
fn scope_for(prefix: &str, endpoint: &str) -> [u8; 32] {
    let mut hash = Sha256::new();
    for value in ["pangrova-object-route-v1", "managed-source-v2", "S3", BUCKET,
        prefix, endpoint, REGION, prefix, "true", "", ""] {
        field(&mut hash, value);
    }
    hash.finalize().into()
}

fn membership(root: &str, scope: &[u8; 32], member: &LanceReadObjectReceipt) -> Checksum {
    let mut hash = Sha256::new();
    let scope = scope.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    for value in ["pangrova-catalog-object-members-v1", &scope, root] {
        field(&mut hash, value);
    }
    let revision = member.revision.as_ref().unwrap();
    field(&mut hash, &format!("{root}/{}", member.relative_path));
    field(&mut hash, &revision.version_id);
    hash.update(revision.size_bytes.unwrap().to_be_bytes());
    hash.update(&member.content_sha256.as_ref().unwrap().digest);
    digest(hash.finalize().into())
}

async fn upload(store: &Arc<dyn ObjectStore>, root: &Path, scope: &[u8; 32],
        relative: &str, bytes: Vec<u8>) -> (LanceReadObjectReceipt, ExactObject) {
    let relative_path = Path::parse(relative).unwrap();
    let path = Path::from_iter(root.parts().chain(relative_path.parts()));
    let sha = checksum(&bytes);
    let size = bytes.len() as u64;
    let result = store.put_opts(&path, bytes.clone().into(), PutOptions::from(PutMode::Create)).await.unwrap();
    let version = result.version.filter(|value| !value.is_empty() && value != "null")
        .expect("Actual fixture bucket must have versioning enabled");
    let observed = observe(store.as_ref(), &path, Some(&version)).await.unwrap();
    assert_eq!(observed.version.as_deref(), Some(version.as_str()));
    assert_eq!(observed.size, size);
    let readback = store.get_opts(&path, GetOptions {
        version: Some(version.clone()), ..Default::default()
    }).await.unwrap().bytes().await.unwrap();
    assert_eq!(readback.as_ref(), bytes.as_slice());
    let receipt = LanceReadObjectReceipt {
        relative_path: relative.into(),
        revision: Some(ExactObjectRevisionRef {
            provider: Provider::S3 as i32, scope_sha256: scope.to_vec(),
            object_key: path.as_ref().into(), version_id: version, size_bytes: Some(size),
        }),
        content_sha256: Some(sha),
    };
    (receipt, ExactObject::new(store.clone(), observed, BUDGET as usize).unwrap())
}

fn schema(name: Option<&str>) -> Arc<ArrowSchema> {
    let mut fields = vec![Field::new("id", DataType::Int32, false)];
    if let Some(name) = name { fields.push(Field::new(name, DataType::Int32, true)); }
    Arc::new(ArrowSchema::new(fields))
}

async fn initial(store: &Arc<dyn ObjectStore>, root: &Path, scope: &[u8; 32], tag: &str)
        -> (LanceReadObjectReceipt, LanceReadObjectReceipt, Checksum, i32) {
    let spill = Temporary(std::env::temp_dir().join(format!("pangrova-schema-evolution-{}", Uuid::new_v4())));
    std::fs::create_dir(&spill.0).unwrap();
    let schema = schema(Some("value"));
    let mut stage = DatasetOverwriteStage::open_initial(root.clone(), &spill.0, BUDGET, 65_536, schema.clone()).unwrap();
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        Arc::new(Int32Array::from(vec![Some(100), None, Some(300)])),
    ]).unwrap();
    stage.write(&batch).await.unwrap();
    let summary = stage.finish().await.unwrap().unwrap();
    let mut bytes = Vec::new();
    stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
    assert_eq!(bytes.len() as u64, summary.size_bytes);
    let (member, output) = upload(store, root, scope, "data/ordinary.lance", bytes).await;
    let completed = stage.complete_file(Some(("ordinary.lance", &output))).await.unwrap();
    let mut prepared = DatasetOverwriteStage::prepare_initial_many(
        &[completed], tag, Uuid::new_v4(), u128::from(INITIAL_TIME), BUDGET,
    ).unwrap();
    assert_eq!(prepared.manifest.next_row_id, ROWS);
    assert!(prepared.manifest.uses_stable_row_ids());
    assert!(prepared.manifest.uses_non_reusable_field_ids());
    let field = prepared.manifest.schema.fields.iter().find(|field| field.name == "value").unwrap().id;
    assert_eq!(prepared.manifest.max_allocated_field_id, Some(field));
    let schema_hash = digest(legacy_digest(&ArrowSchema::from(&prepared.manifest.schema)).unwrap());
    let transaction_relative = format!("_transactions/{}", prepared.manifest.transaction_file.as_ref().unwrap());
    upload(store, root, scope, &transaction_relative, prepared.transaction_bytes).await;
    let sdk = LanceStore::memory();
    let path = Path::from("initial.manifest");
    let transaction = lance_table::format::Transaction::try_from(&prepared.transaction).unwrap();
    lance_table::io::commit::write_manifest_file_to_path(
        &sdk, &mut prepared.manifest, None, &path, Some(transaction),
    ).await.unwrap();
    let bytes = sdk.inner.get(&path).await.unwrap().bytes().await.unwrap();
    let (manifest, _) = upload(store, root, scope, &format!("_pangrova/prepared/{tag}.manifest"),
        bytes.to_vec()).await;
    (manifest, member, schema_hash, field)
}

fn deadline() -> u64 {
    u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap() + 180_000
}

fn invoke(storage: &[u8], request: &[u8],
        command: unsafe extern "C" fn(*const LanceCStorage, *const u8, usize, *mut LanceCBuffer) -> i32) -> Vec<u8> {
    let storage = NativeStorage::open(storage);
    let mut out = LanceCBuffer::empty();
    assert_eq!(unsafe { command(storage.0, request.as_ptr(), request.len(), &mut out) }, 0, "{}", diagnostic());
    assert!(!out.data.is_null() && out.len > 0);
    let bytes = unsafe { std::slice::from_raw_parts(out.data, out.len) }.to_vec();
    unsafe { lance_ffi_buffer_free(out); }
    bytes
}

#[derive(Clone)]
struct Retained {
    reference: AcceptedSourceSnapshotRef,
    receipts: LancePartitionReadReceipts,
}
impl Retained {
    fn source(&self, intent: LanceMutationIntent) -> LanceMutationSource {
        LanceMutationSource {
            accepted_snapshot: Some(self.reference.clone()), exact_receipts: Some(self.receipts.clone()),
            metadata_budget_bytes: BUDGET, physical_row_budget: ROWS, decoded_byte_budget: BUDGET,
            intent: Some(intent),
        }
    }

    async fn read(&self, storage: &StorageContext, security: &SecurityContext, columns: &[&str])
            -> Vec<Vec<Option<i32>>> {
        let source = self.source(intent(INITIAL_TIME + 3));
        let accepted = open_mutation_source(storage, &source, self.reference.catalog.as_ref().unwrap(),
            security, &self.reference.dataset_uri, self.reference.version,
            digest32(self.reference.manifest_sha256.as_ref()).unwrap()).await.unwrap();
        let session = accepted.session;
        let page = session.partition_page(None, 1).unwrap();
        assert_eq!(page.total_partitions, 1);
        assert!(page.next_partition_id.is_none());
        let partition = &page.partitions[0];
        assert_eq!(partition.physical_rows, ROWS);
        let mut reader = session.partition(partition.partition_id, ROWS,
            digest32(self.reference.manifest_sha256.as_ref()).unwrap(),
            digest32(self.reference.physical_schema_sha256.as_ref()).unwrap()).unwrap();
        let mut projection = columns.to_vec();
        projection.push(ROW_POSITION);
        reader.set_projection(&projection).unwrap();
        let mut rows = Vec::new();
        while let Some((array, schema)) = reader.next(1).await.unwrap() {
            let batch = RecordBatch::from(StructArray::from(unsafe { ffi::from_ffi(array, &schema) }.unwrap()));
            assert_eq!(batch.num_rows(), 1);
            let declared = batch.schema();
            assert_eq!(declared.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), projection);
            let positions = batch.column(columns.len()).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(positions.value(0), rows.len() as i64);
            rows.push((0..columns.len()).map(|index| {
                let values = batch.column(index).as_any().downcast_ref::<Int32Array>().unwrap();
                (!values.is_null(0)).then(|| values.value(0))
            }).collect());
        }
        rows
    }
}

// Actual local versioned-S3 fixture transport through the official ABI.
// The test owns this callback table. The real Worker uses the existing
// StorageReadLease/C++ finite grant and requests cancellation itself.
struct RetainedMember(*mut LanceCVersionReader);
impl RetainedMember {
    fn open(storage: &NativeStorage, accepted: &AcceptedSourceSnapshotRef, original: &LanceReadObjectReceipt) -> Self {
        let reference = accepted.encode_to_vec();
        let receipt = original.encode_to_vec();
        let reader = unsafe { lance_ffi_managed_source_version_reader_open(storage.0,
            reference.as_ptr(), reference.len(), receipt.as_ptr(), receipt.len()) };
        assert!(!reader.is_null(), "{}", diagnostic());
        Self(reader)
    }
    fn read_original(&self, receipt: &LanceReadObjectReceipt) -> Vec<u8> {
        let revision = receipt.revision.as_ref().unwrap();
        let mut actual = LanceCObjectStat::default();
        assert_eq!(unsafe { lance_ffi_version_reader_stat(self.0, 30_000, &mut actual) }, 0, "{}", diagnostic());
        assert_eq!(actual.size, revision.size_bytes.unwrap());
        assert_eq!(&actual.version[..actual.version_len as usize], revision.version_id.as_bytes());
        assert!(actual.size <= BUDGET);
        let mut bytes = vec![0u8; actual.size as usize];
        for (page, destination) in bytes.chunks_mut(257).enumerate() {
            assert_eq!(unsafe { lance_ffi_version_reader_read_with_timeout(self.0, (page * 257) as u64,
                destination.as_mut_ptr(), destination.len(), 30_000) }, 0, "{}", diagnostic());
        }
        assert_eq!(&checksum(&bytes), receipt.content_sha256.as_ref().unwrap());
        bytes
    }
}
impl Drop for RetainedMember {
    fn drop(&mut self) { unsafe { lance_ffi_version_reader_close(self.0) }; }
}

#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn selected_stat(owner: *mut c_void, out: *mut LanceCObjectStat) -> i32 {
    let Some(owner) = (unsafe { owner.cast::<RetainedMember>().as_ref() }) else { return -1; };
    unsafe { lance_ffi_version_reader_stat(owner.0, 30_000, out) }
}
#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn selected_read(owner: *mut c_void, offset: u64, dst: *mut u8, size: usize) -> i32 {
    let Some(owner) = (unsafe { owner.cast::<RetainedMember>().as_ref() }) else { return -1; };
    unsafe { lance_ffi_version_reader_read_with_timeout(owner.0, offset, dst, size, 30_000) }
}
#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn selected_cancel(_: *mut c_void) {}
#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn selected_close(owner: *mut c_void) {
    if !owner.is_null() { drop(unsafe { Box::from_raw(owner.cast::<RetainedMember>()) }); }
}
struct RetainedSlots(Vec<LanceCJoinedReadOwner>);
impl RetainedSlots {
    #[cfg(not(feature = "native-owner-fixtures"))]
    fn new(storage: &NativeStorage, retained: &Retained) -> Self {
        let mut owners = Self(Vec::new());
        for original in std::iter::once(retained.receipts.manifest.as_ref().unwrap()).chain(&retained.receipts.objects) {
            let reader = Box::new(RetainedMember::open(storage, &retained.reference, original));
            owners.0.push(LanceCJoinedReadOwner { owner: Box::into_raw(reader).cast(),
                stat: Some(selected_stat), read: Some(selected_read), cancel: Some(selected_cancel),
                close: Some(selected_close) });
        }
        owners
    }
}
impl Drop for RetainedSlots {
    fn drop(&mut self) {
        for owner in &mut self.0 {
            if !owner.owner.is_null() {
                if let Some(close) = owner.close { unsafe { close(owner.owner) }; }
                owner.owner = std::ptr::null_mut();
            }
        }
    }
}
struct SelectedSdkTask(*mut LanceCSelectedReadTask);
impl SelectedSdkTask {
    fn open(epoch: u64) -> Self {
        let task = lance_ffi_selected_read_task_open(epoch, ROWS, BUDGET, BUDGET);
        assert!(!task.is_null(), "{}", diagnostic());
        Self(task)
    }
    fn finish(&mut self) {
        let task = std::mem::replace(&mut self.0, std::ptr::null_mut());
        assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0, "{}", diagnostic());
    }
}
impl Drop for SelectedSdkTask {
    fn drop(&mut self) {
        if !self.0.is_null() { let _ = unsafe { lance_ffi_selected_read_task_close(self.0) }; }
    }
}
struct SelectedSdkCursor(*mut LanceCSelectedPartition);
impl Drop for SelectedSdkCursor {
    fn drop(&mut self) { unsafe { lance_ffi_selected_partition_close(self.0) }; }
}

fn read_selected(fixture: &Fixture, retained: &Retained, columns: &[&str]) -> Vec<Vec<Option<i32>>> {
    // Derive the actual partition ID and exact physical count from the
    // original official SDK manifest, not a newly synthesized selection.
    let partition_id = fixture.runtime.block_on(async {
        let source = retained.source(intent(INITIAL_TIME + 4));
        let accepted = open_mutation_source(&fixture.storage, &source,
            retained.reference.catalog.as_ref().unwrap(), &fixture.security,
            &retained.reference.dataset_uri, retained.reference.version,
            digest32(retained.reference.manifest_sha256.as_ref()).unwrap()).await.unwrap();
        let page = accepted.session.partition_page(None, 1).unwrap();
        assert_eq!(page.total_partitions, 1);
        assert_eq!(page.partitions[0].physical_rows, ROWS);
        page.partitions[0].partition_id
    });
    let mut receipts = retained.receipts.clone();
    receipts.physical_projection = columns.iter().copied().chain(std::iter::once(ROW_POSITION))
        .map(str::to_owned).collect();
    let partition = ScanPartitionDetail { ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(), external_lance: None, partition_id, physical_rows: ROWS,
        manifest_sha256: retained.reference.manifest_sha256.clone(),
        physical_schema_sha256: retained.reference.physical_schema_sha256.clone(),
        accepted_snapshot: Some(retained.reference.clone()), exact_read_receipts: Some(receipts),
        visible_rows: Some(ROWS),
    }.encode_to_vec();
    let epoch = deadline();
    let mut task = SelectedSdkTask::open(epoch);
    #[cfg(not(feature = "native-owner-fixtures"))]
    let storage = NativeStorage::open(&fixture.binding);
    #[cfg(not(feature = "native-owner-fixtures"))]
    let mut slots = RetainedSlots::new(&storage, retained);
    #[cfg(feature = "native-owner-fixtures")]
    let mut native = crate::ffi::selected_reader::tests::native_host::Task::create_s3(
        &partition, &fixture.binding, epoch, retained.receipts.objects.len() + 1);
    #[cfg(feature = "native-owner-fixtures")]
    let mut slots = RetainedSlots(native.callbacks());
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    let cursor = SelectedSdkCursor(unsafe { lance_ffi_selected_partition_open(task.0,
        partition.as_ptr(), partition.len(), slots.0.as_mut_ptr(), slots.0.len()) });
    assert!(!cursor.0.is_null(), "{}", diagnostic());
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    assert!(slots.0.iter().all(|slot| slot.owner.is_null() && slot.close.is_none()));
    let mut values = Vec::new();
    loop {
        let mut array = ffi::FFI_ArrowArray::empty();
        let mut schema = arrow_schema::ffi::FFI_ArrowSchema::empty();
        #[cfg(feature = "native-owner-fixtures")]
        native.require_active();
        let status = unsafe { lance_ffi_selected_partition_next(cursor.0, 1, &mut array, &mut schema) };
        #[cfg(feature = "native-owner-fixtures")]
        native.require_active();
        match status {
            0 => break,
            1 => {
                let batch = RecordBatch::from(StructArray::from(unsafe { ffi::from_ffi(array, &schema) }.unwrap()));
                assert_eq!(batch.num_rows(), 1);
                let position = batch.column(columns.len()).as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(position.value(0), values.len() as i64);
                values.push((0..columns.len()).map(|i| {
                    let actual = batch.column(i).as_any().downcast_ref::<Int32Array>().unwrap();
                    (!actual.is_null(0)).then(|| actual.value(0))
                }).collect());
            }
            _ => panic!("Official selected retained S3 read: {}", diagnostic()),
        }
    }
    drop(cursor);
    task.finish();
    #[cfg(feature = "native-owner-fixtures")]
    {
        let facts = native.facts();
        assert_eq!(facts.closed, (retained.receipts.objects.len() + 1) as u64);
        assert_eq!(facts.active, 0);
        assert_eq!(facts.stopped, 0);
        assert!(facts.payload_calls > 0 && facts.metadata_calls > 0);
        assert!(facts.requested_bytes > 0);
        assert_eq!(facts.requested_bytes, facts.returned_bytes);
        native.finish();
    }
    values
}

fn verify_original_members(fixture: &Fixture, retained: &Retained) {
    let storage = NativeStorage::open(&fixture.binding);
    let receipts = std::iter::once(retained.receipts.manifest.as_ref().unwrap())
        .chain(&retained.receipts.objects).collect::<Vec<_>>();
    let export = std::env::var_os("PANGROVA_LANCE_SCHEMA_ABI_FIXTURE_ROOT").map(PathBuf::from);
    if let Some(dir) = &export {
        std::fs::write(dir.join("retained-accepted.pb"), retained.reference.encode_to_vec()).unwrap();
        std::fs::write(dir.join("retained-count.txt"), format!("{}\n", receipts.len())).unwrap();
    }
    for (index, original) in receipts.into_iter().enumerate() {
        let reader = RetainedMember::open(&storage, &retained.reference, original);
        let bytes = reader.read_original(original);
        if let Some(dir) = &export {
            std::fs::write(dir.join(format!("retained-{index}-receipt.pb")), original.encode_to_vec()).unwrap();
            std::fs::write(dir.join(format!("retained-{index}-bytes.bin")), bytes).unwrap();
            std::fs::write(dir.join(format!("retained-{index}-version.txt")),
                &original.revision.as_ref().unwrap().version_id).unwrap();
        }
    }
}

fn field_ipc(field: Field) -> Vec<u8> {
    use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message};
    let options = IpcWriteOptions::default();
    let data = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        &ArrowSchema::new(vec![field]), &mut DictionaryTracker::new(false), &options);
    let mut bytes = Vec::new();
    write_message(&mut bytes, data, &options).unwrap();
    bytes
}

fn intent(timestamp: u64) -> LanceMutationIntent {
    LanceMutationIntent {
        publication_intent_id: format!("{:x}", Sha256::digest(Uuid::new_v4().as_bytes())),
        transaction_uuid: Uuid::new_v4().hyphenated().to_string(), timestamp_epoch_nanos: timestamp,
    }
}

struct Fixture {
    binding: Vec<u8>,
    storage: StorageContext,
    runtime: tokio::runtime::Runtime,
    store: Arc<dyn ObjectStore>,
    root: Path,
    scope: [u8; 32],
    security: SecurityContext,
    owner: ExecutionOwnerIdentity,
}
impl Fixture {
    fn mutate(&self, retained: &Retained, requested: Change, timestamp: u64, target: Arc<ArrowSchema>)
            -> Retained {
        let mutation = intent(timestamp);
        let (operation, names) = match &requested {
            Change::RenameField(change) => (SchemaEvolutionOperation::RenameColumn,
                vec![change.source_name.clone(), change.target_name.clone()]),
            Change::DropField(change) => (SchemaEvolutionOperation::DropColumn, vec![change.source_name.clone()]),
            Change::AddNullableField(_) => (SchemaEvolutionOperation::AddNullColumn,
                vec![target.fields().last().unwrap().name().clone()]),
            // This V2.2 fixture preserves every DATA member. Widening is
            // qualified separately on a V2.0 ordinary writer and replaces DATA.
            Change::ChangeColumnType(_) => panic!("Metadata-only fixture cannot rewrite DATA"),
        };
        let request = PrepareSchemaEvolutionRequest {
            catalog: retained.reference.catalog.clone(), security: Some(self.security.clone()),
            dataset_uri: retained.reference.dataset_uri.clone(), version: retained.reference.version,
            manifest_sha256: retained.reference.manifest_sha256.clone(), operation: operation as i32,
            column_names: names, new_field_schema: Vec::new(),
            execution_id: format!("schema-{}", retained.reference.version), execution_owner: Some(self.owner.clone()),
            control_epoch: 1, deadline_epoch_ms: deadline(), source: Some(retained.source(mutation.clone())),
            change: Some(requested.clone()),
        };
        let prepared_bytes = invoke(&self.binding, &request.encode_to_vec(), lance_ffi_prepare_schema_evolution);
        let prepared = PrepareSchemaEvolutionResult::decode(prepared_bytes.as_slice()).unwrap();
        assert!(prepared.sdk_joined);
        assert_eq!(prepared.new_version, retained.reference.version + 1);
        let candidate = prepared.candidate.unwrap();
        assert_eq!(candidate.source_manifest_sha256, retained.reference.manifest_sha256);
        assert_eq!(candidate.intent, Some(mutation.clone()));
        let (transaction, _) = self.runtime.block_on(upload(&self.store, &self.root, &self.scope,
            &candidate.transaction_relative_path, prepared.transaction_bytes));
        let (manifest, _) = self.runtime.block_on(upload(&self.store, &self.root, &self.scope,
            &format!("_pangrova/prepared/{}.manifest", mutation.publication_intent_id),
            candidate.candidate_manifest_bytes));
        assert_eq!(transaction.content_sha256, candidate.transaction_sha256);
        assert_eq!(manifest.content_sha256, candidate.candidate_manifest_sha256);
        // The original preparation handle is closed. Independent observation
        // sees only the two provider-acknowledged historical outputs.
        let observation = ObserveSchemaMutationRequest {
            candidate_data: None,
            preparation: Some(request), joined_response_sha256: Some(checksum(&prepared_bytes)),
            candidate_manifest: Some(manifest.clone()), candidate_transaction: Some(transaction.clone()),
            candidate_version: prepared.new_version, execution_owner: Some(self.owner.clone()),
            control_epoch: 1, deadline_epoch_ms: deadline(),
        };
        let observation_bytes = observation.encode_to_vec();
        let bytes = invoke(&self.binding, &observation_bytes, lance_ffi_observe_schema_mutation);
        let observed = ObserveSchemaMutationResult::decode(bytes.as_slice()).unwrap();
        assert!(observed.sdk_joined);
        assert_eq!(observed.joined_response_sha256, Some(checksum(&prepared_bytes)));
        assert_eq!(observed.transaction, Some(transaction));
        let before = observed.base.unwrap();
        let after = observed.candidate.unwrap();
        assert_eq!(before.manifest, retained.receipts.manifest);
        assert_eq!(after.manifest, Some(manifest.clone()));
        assert_eq!((before.version, after.version), (retained.reference.version, prepared.new_version));
        assert_eq!((before.rows, after.rows), (ROWS, ROWS));
        assert_eq!(before.members, after.members);
        assert_eq!(before.members.len(), 1);
        assert_eq!(before.members[0].relative_path, retained.receipts.objects[0].relative_path);
        assert_eq!(before.field_codec_sha256, after.field_codec_sha256);
        let mut fields = before.fields;
        match requested {
            Change::RenameField(change) => {
                fields.iter_mut().find(|field| field.field_id == change.field_id).unwrap().name = change.target_name.clone();
                assert_eq!(observed.change, Some(ObservedChange::RenameField(change)));
            }
            Change::DropField(change) => {
                fields.retain(|field| field.field_id != change.field_id);
                assert_eq!(observed.change, Some(ObservedChange::DropField(change)));
            }
            Change::AddNullableField(change) => {
                assert_eq!(observed.change, Some(ObservedChange::AddNullableField(change.clone())));
                let added = after.fields.last().unwrap();
                assert_eq!(added.field_id, change.allocated_field_id);
                assert_eq!(added.parent_field_id, -1);
                assert_eq!(added.name, target.fields().last().unwrap().name().as_str());
                assert!(added.semantic_sha256.is_some());
                fields.push(added.clone());
            }
            Change::ChangeColumnType(_) => unreachable!("Rejected before the metadata-only request"),
        }
        assert_eq!(after.fields, fields);
        let target_hash = digest(legacy_digest(target.as_ref()).unwrap());
        assert_eq!(after.schema_sha256, Some(target_hash.clone()));
        let mut next = retained.clone();
        next.reference.version = prepared.new_version;
        next.reference.membership_id = mutation.publication_intent_id;
        next.reference.manifest_relative_path = manifest.relative_path.clone();
        next.reference.manifest_sha256 = manifest.content_sha256.clone();
        next.reference.physical_schema_sha256 = Some(target_hash);
        next.reference.size_bytes = manifest.revision.as_ref().unwrap().size_bytes.unwrap();
        next.receipts.manifest = Some(manifest);
        if let Some(directory) = std::env::var_os("PANGROVA_LANCE_SCHEMA_ABI_FIXTURE_ROOT") {
            let directory = PathBuf::from(directory);
            let version = next.reference.version;
            std::fs::write(directory.join(format!("observe-{version}-request.pb")), observation_bytes).unwrap();
            std::fs::write(directory.join(format!("observe-{version}-result.pb")), bytes).unwrap();
        }
        next
    }
}

#[test]
#[ignore = "requires the isolated actual versioned S3 fixture"]
fn official_schema_rename_drop_and_historical_reads_via_c_abi() {
    let endpoint = std::env::var("PANGROVA_LANCE_SCHEMA_S3_ENDPOINT").expect("Local fixture endpoint");
    let origin = url::Url::parse(&endpoint).unwrap();
    assert_eq!(origin.scheme(), "http");
    assert_eq!(origin.host_str(), Some("127.0.0.1"));
    assert_eq!(origin.path(), "/");
    let prefix = format!("warehouse/{}", Uuid::new_v4());
    let uri = format!("s3://{BUCKET}/{prefix}");
    let tag = format!("{:x}", Sha256::digest(prefix.as_bytes()));
    let scope = scope_for(&prefix, &endpoint);
    let catalog = CatalogExecutionBinding {
        catalog_name: "lake".into(), connector_provider: "lance".into(),
        catalog_incarnation_id: "fixture".into(), catalog_revision: 1,
        configuration_fingerprint: Some(checksum(endpoint.as_bytes())),
    };
    let binding = ObjectStoreExecutionBinding {
        catalog: Some(catalog.clone()), tenant_id: "fixture".into(),
        warehouse_uri: format!("s3://{BUCKET}/warehouse"),
        s3: Some(S3ExecutionSettings {
            endpoint, region: REGION.into(), path_style_access: true, tls_enabled: false,
            access_key: "fixture-access".into(), secret_key: "fixture-secret".into(),
            security_token: String::new(),
        }),
        ..Default::default()
    }.encode_to_vec();
    let storage = StorageContext::decode(&binding).unwrap();
    storage.require_source_revision_scope(&uri, &scope).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let (store, root) = runtime.block_on(storage.ordinary_object_store(&uri)).unwrap();
    let (manifest, member, source_hash, field_id) = runtime.block_on(initial(&store, &root, &scope, &tag));
    let selected = membership(&uri, &scope, &member);
    let original = Retained {
        reference: AcceptedSourceSnapshotRef {
            closure_profile: 0,
            catalog: Some(catalog), table_id: "schema-fixture".into(), table_generation: 1,
            dataset_uri: uri, version: 1, manifest_relative_path: manifest.relative_path.clone(),
            manifest_sha256: manifest.content_sha256.clone(), physical_schema_sha256: Some(source_hash),
            size_bytes: manifest.revision.as_ref().unwrap().size_bytes.unwrap(), naming_scheme: "V2".into(),
            membership_id: tag, tenant_id: "fixture".into(), accepted_origin_catalog_revision: 1,
            exact_revision_scope_sha256: scope.to_vec(),
        },
        receipts: LancePartitionReadReceipts {
            closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],
            manifest: Some(manifest), complete_data_objects: 1, objects: vec![member],
            complete_membership_sha256: Some(selected.clone()), selected_membership_sha256: Some(selected),
            physical_projection: Vec::new(),
        },
    };
    let fixture = Fixture {
        binding, storage, runtime, store, root, scope,
        security: SecurityContext { tenant_id: "fixture".into(), principal: "fixture-writer".into(), ..Default::default() },
        owner: ExecutionOwnerIdentity { owner_id: "fixture-coordinator".into(), owner_incarnation: "original".into(),
            fencing_token: 1 },
    };
    if let Some(directory) = std::env::var_os("PANGROVA_LANCE_SCHEMA_ABI_FIXTURE_ROOT") {
        let directory = PathBuf::from(directory);
        std::fs::create_dir(&directory).unwrap();
        std::fs::write(directory.join("binding.pb"), &fixture.binding).unwrap();
    }
    let renamed = fixture.mutate(&original, Change::RenameField(LanceRenameField {
        field_id, source_name: "value".into(), target_name: "category".into(),
    }), INITIAL_TIME + 1, schema(Some("category")));
    let dropped = fixture.mutate(&renamed, Change::DropField(LanceDropField {
        field_id, source_name: "category".into(),
    }), INITIAL_TIME + 2, schema(None));
    let allocated = field_id.checked_add(1).unwrap();
    let added = fixture.mutate(&dropped, Change::AddNullableField(LanceAddNullableField {
        arrow_field_schema: field_ipc(Field::new("category", DataType::Int32, true)),
        allocated_field_id: allocated,
        field_allocation_id: format!("{:x}", Sha256::digest(b"nullable-field-fixture-original-allocation")),
    }), INITIAL_TIME + 3, schema(Some("category")));
    let expected = vec![vec![Some(10), Some(100)], vec![Some(20), None], vec![Some(30), Some(300)]];
    assert_eq!(fixture.runtime.block_on(original.read(&fixture.storage, &fixture.security, &["id", "value"])), expected);
    assert_eq!(fixture.runtime.block_on(renamed.read(&fixture.storage, &fixture.security, &["id", "category"])), expected);
    assert_eq!(fixture.runtime.block_on(dropped.read(&fixture.storage, &fixture.security, &["id"])),
        vec![vec![Some(10)], vec![Some(20)], vec![Some(30)]]);
    assert_eq!(fixture.runtime.block_on(added.read(&fixture.storage, &fixture.security, &["id", "category"])),
        vec![vec![Some(10), None], vec![Some(20), None], vec![Some(30), None]]);
    assert_eq!(original.receipts.objects, renamed.receipts.objects);
    assert_eq!(renamed.receipts.objects, dropped.receipts.objects);
    assert_eq!(dropped.receipts.objects, added.receipts.objects);
    // Independently exercise the actual official ABI36 exact member opener
    // and selected partition cursor on original and evolved historical S3
    // snapshots, without changing ordinary reader/task admission.
    assert_eq!(crate::ffi::reader::lance_ffi_abi_version(), 49);
    verify_original_members(&fixture, &original);
    assert_eq!(read_selected(&fixture, &original, &["id", "value"]), expected);
    assert_eq!(read_selected(&fixture, &renamed, &["id", "category"]), expected);
    assert_eq!(read_selected(&fixture, &dropped, &["id"]),
        vec![vec![Some(10)], vec![Some(20)], vec![Some(30)]]);
    assert_eq!(read_selected(&fixture, &added, &["id", "category"]),
        vec![vec![Some(10), None], vec![Some(20), None], vec![Some(30), None]]);
    assert_eq!((original.reference.version, renamed.reference.version, dropped.reference.version, added.reference.version),
        (1, 2, 3, 4));
}
