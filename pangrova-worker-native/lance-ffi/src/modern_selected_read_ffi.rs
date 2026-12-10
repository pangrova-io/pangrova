//! Private selected partition consumer for the existing joined host read owner.
//! The governing Native task still owns credential/deadline/provider-byte
//! grants. This ABI neither admits a network task nor widens the ordinary reader.
use std::{collections::{HashMap, HashSet}, ptr, sync::Arc};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use object_store::{path::Path, ObjectStoreScheme};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;
use url::Url;

use crate::{
    canonical::pangrova::protocol::v2::{
        exact_object_revision_ref::Provider, LanceReadObjectReceipt, ScanPartitionDetail,
    },
    exact_object::ExactObject,
    joined_owner::{native_owner::{take_joined_source, LanceCJoinedReadOwner},
        JoinedReadTask, JOINED_RANGE_BYTES},
    managed_reference::{remaining_commit_time, validate},
    modern_read::{JoinedPartitionReader, ReadMembership, SnapshotReadInput,
        SnapshotReadSession, MAX_DECODED_BYTES, MAX_FIELDS, MAX_PARTITION_REQUIREMENTS},
    modern_read_ffi::{ffi, runtime},
    modern_retained_source::digest32,
    physical_file::METADATA_BUDGET,
    row_lineage::MAX_PARTITION_ROWS,
};

type Result<T> = std::result::Result<T, String>;
const MAX_PARTITION_WIRE_BYTES: usize = 2 * 1024 * 1024;
const MAX_PATH_BYTES: usize = 512 * 1024;
const MAX_RELATIVE_PATH: usize = 2048;
const MAX_COLUMN_BYTES: usize = 8192;
// Same original selected-read receipt contract as NativeDatasetReadReceiptPort
// and SourceExactClosureAck; do not substitute the independent stable-ID cap.
const MAX_SELECTED_PARTITION_ROWS: u64 = 1_048_576;
const MAX_COMPLETE_OBJECTS: u64 = 4096 * 512;

pub struct LanceCSelectedReadTask {
    task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
    deadline: u64,
    row_bound: u64,
    metadata_bytes: u64,
    decoded_bytes: usize,
}

pub struct LanceCSelectedPartition {
    reader: JoinedPartitionReader,
    task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
    deadline: u64,
}

struct OriginalObject {
    path: Path,
    version: String,
    bytes: u64,
    sha256: [u8; 32],
}
struct Selection {
    root: Path,
    membership: String,
    version: u64,
    physical_rows: u64,
    partition_id: u64,
    manifest: OriginalObject,
    schema_sha256: [u8; 32],
    objects: Vec<OriginalObject>,
    projection: Vec<String>,
}

#[no_mangle]
pub extern "C" fn lance_ffi_selected_read_abi_version() -> u32 { 1 }

#[no_mangle]
pub extern "C" fn lance_ffi_selected_read_task_open(
    deadline: u64, row_bound: u64, metadata_bytes: u64, decoded_bytes: u64,
) -> *mut LanceCSelectedReadTask {
    ffi(ptr::null_mut(), || {
        remaining_commit_time(deadline)?;
        if row_bound == 0 || row_bound > MAX_PARTITION_ROWS.min(MAX_SELECTED_PARTITION_ROWS)
            || metadata_bytes == 0 || metadata_bytes > METADATA_BUDGET
            || decoded_bytes == 0 || decoded_bytes > MAX_DECODED_BYTES as u64
        {
            return Err("Invalid original Native selected read bounds".into());
        }
        Ok(Box::into_raw(Box::new(LanceCSelectedReadTask {
            task: Arc::new(JoinedReadTask::default()), runtime: runtime()?,
            deadline, row_bound, metadata_bytes, decoded_bytes: decoded_bytes as usize,
        })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_selected_read_task_close(
    task: *mut LanceCSelectedReadTask,
) -> i32 {
    ffi(-1, || {
        if task.is_null() { return Err("Missing original selected read task".into()); }
        let task = unsafe { Box::from_raw(task) };
        task.runtime.block_on(task.task.close()).map_err(|error| error.to_string())?;
        Ok(0)
    })
}

fn relative_path(value: &str) -> Result<Path> {
    if value.is_empty() || value.len() > MAX_RELATIVE_PATH
        || value.split('/').any(|part| part.is_empty() || part == "." || part == "..")
        || !value.bytes().all(|byte| byte.is_ascii_alphanumeric()
            || matches!(byte, b'/' | b'-' | b'_' | b'.' | b'='))
    {
        return Err("Selected receipt requires a canonical relative object key".into());
    }
    Path::parse(value).map_err(|error| error.to_string())
}

fn original_object(root: &Path, scope: &[u8], receipt: &LanceReadObjectReceipt) -> Result<OriginalObject> {
    let relative = relative_path(&receipt.relative_path)?;
    let path = Path::from_iter(root.parts().chain(relative.parts()));
    let revision = receipt.revision.as_ref().ok_or("Selected receipt lacks its original provider version")?;
    if revision.provider != Provider::S3 as i32
        || revision.scope_sha256.as_slice() != scope || revision.object_key != path.as_ref()
        || !crate::source_version_ffi::valid_version(&revision.version_id)
        || revision.version_id.contains(' ')
    {
        return Err("Selected receipt differs from its original exact managed namespace".into());
    }
    let bytes = revision.size_bytes.ok_or("Selected receipt lacks its immutable byte extent")?;
    if bytes > i64::MAX as u64 {
        return Err("Selected receipt has an invalid byte extent".into());
    }
    Ok(OriginalObject { path, version: revision.version_id.clone(), bytes,
        sha256: digest32(receipt.content_sha256.as_ref())? })
}

fn framed(digest: &mut Sha256, value: &[u8]) {
    // The caller bounds every field to well below the original u32 framing limit.
    digest.update((value.len() as u32).to_be_bytes());
    digest.update(value);
}

// Same bounded, unsigned ASCII/UTF-8 ordered receipt framing as the original
// catalog object membership commitment. This recomputes only the selected set,
// never substitutes it for the original complete publication seal.
fn membership_digest(root_uri: &str, scope: &[u8], objects: &[LanceReadObjectReceipt]) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    framed(&mut digest, b"pangrova-catalog-object-members-v1");
    let namespace = scope.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    framed(&mut digest, namespace.as_bytes());
    framed(&mut digest, root_uri.as_bytes());
    for receipt in objects {
        let revision = receipt.revision.as_ref().ok_or("Selected object lacks its original revision")?;
        let uri = format!("{root_uri}/{}", receipt.relative_path);
        framed(&mut digest, uri.as_bytes());
        framed(&mut digest, revision.version_id.as_bytes());
        digest.update(revision.size_bytes.ok_or("Selected object lacks its original extent")?.to_be_bytes());
        digest.update(digest32(receipt.content_sha256.as_ref())?);
    }
    Ok(digest.finalize().into())
}

fn require_projection(projection: &[String]) -> Result<()> {
    let mut names = HashSet::new();
    let mut bytes = 0usize;
    if projection.is_empty() || projection.len() > MAX_FIELDS {
        return Err("Selected partition requires its exact bounded physical projection".into());
    }
    for column in projection {
        if column.is_empty() || column.len() > MAX_COLUMN_BYTES || !names.insert(column.as_str()) {
            return Err("Selected physical projection repeats or exceeds its bound".into());
        }
        bytes = bytes.checked_add(column.len()).filter(|size| *size <= MAX_PATH_BYTES)
            .ok_or("Selected projection exceeds its byte bound")?;
    }
    Ok(())
}

fn decode_selection(task: &LanceCSelectedReadTask, bytes: &[u8]) -> Result<Selection> {
    let partition = ScanPartitionDetail::decode(bytes).map_err(|_| "Malformed original selected partition")?;
    if partition.encode_to_vec().as_slice() != bytes {
        return Err("Selected partition bytes are not canonical".into());
    }
    let accepted = partition.accepted_snapshot.as_ref().ok_or("Missing original accepted snapshot")?;
    validate(accepted, &accepted.dataset_uri, accepted.version)?;
    let receipts = partition.exact_read_receipts.as_ref().ok_or("Missing original selected receipts")?;
    let scope = accepted.exact_revision_scope_sha256.as_slice();
    if scope.len() != 32 || accepted.size_bytes > task.metadata_bytes
        || partition.partition_id >= u64::from(u32::MAX)
        || partition.physical_rows > task.row_bound
        || partition.manifest_sha256 != accepted.manifest_sha256
        || partition.physical_schema_sha256 != accepted.physical_schema_sha256
        || receipts.objects.len() > MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects < receipts.objects.len() as u64
        || receipts.complete_data_objects > MAX_COMPLETE_OBJECTS
    {
        return Err("Selected partition differs from its original managed snapshot or bound".into());
    }
    require_projection(&receipts.physical_projection)?;
    let url = Url::parse(&accepted.dataset_uri).map_err(|error| error.to_string())?;
    if url.scheme() != "s3" || url.host_str().is_none() || url.port().is_some()
        || !url.username().is_empty() || url.password().is_some() || url.query().is_some()
        || url.fragment().is_some() || accepted.dataset_uri.ends_with('/')
    {
        return Err("Selected partition requires its original root-local S3 namespace".into());
    }
    let (_, root) = ObjectStoreScheme::parse(&url).map_err(|error| error.to_string())?;
    if root.as_ref().is_empty() {
        return Err("Selected partition lacks its original dataset root".into());
    }
    let original_manifest = receipts.manifest.as_ref().ok_or("Missing original manifest receipt")?;
    let manifest = original_object(&root, scope, original_manifest)?;
    if original_manifest.relative_path != accepted.manifest_relative_path
        || manifest.bytes != accepted.size_bytes
        || manifest.sha256 != digest32(accepted.manifest_sha256.as_ref())?
    {
        return Err("Selected manifest differs from its original accepted receipt".into());
    }
    let mut objects = Vec::with_capacity(receipts.objects.len());
    let mut previous: Option<&str> = None;
    let mut path_bytes = 0usize;
    for receipt in &receipts.objects {
        path_bytes = path_bytes.checked_add(receipt.relative_path.len())
            .filter(|size| *size <= MAX_PATH_BYTES).ok_or("Selected path metadata exceeds its bound")?;
        if previous.is_some_and(|value| value >= receipt.relative_path.as_str()) {
            return Err("Selected receipt keys must be unique and originally ordered".into());
        }
        let object = original_object(&root, scope, receipt)?;
        if object.path == manifest.path {
            return Err("Selected data receipt repeats its accepted manifest".into());
        }
        previous = Some(&receipt.relative_path);
        objects.push(object);
    }
    let selected_digest = digest32(receipts.selected_membership_sha256.as_ref())?;
    let complete_digest = digest32(receipts.complete_membership_sha256.as_ref())?;
    if membership_digest(&accepted.dataset_uri, scope, &receipts.objects)? != selected_digest
        || (receipts.complete_data_objects == objects.len() as u64 && complete_digest != selected_digest)
    {
        return Err("Selected membership differs from its original immutable object set".into());
    }
    Ok(Selection { root, membership: accepted.membership_id.clone(), version: accepted.version,
        physical_rows: partition.physical_rows, partition_id: partition.partition_id, manifest,
        schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?, objects,
        projection: receipts.physical_projection.clone() })
}

async fn open_owned(task: &LanceCSelectedReadTask, original: OriginalObject,
    owner_slot: &mut LanceCJoinedReadOwner) -> Result<ExactObject> {
    let source = unsafe { take_joined_source(task.task.clone(), owner_slot.take_slot(),
        original.path, original.version, original.bytes) }.map_err(|error| error.to_string())?;
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

async fn open_partition(task: &LanceCSelectedReadTask, selected: Selection,
    owners: &mut [LanceCJoinedReadOwner]) -> Result<JoinedPartitionReader> {
    let Selection { root, membership, version, physical_rows, partition_id, manifest,
        schema_sha256, objects, projection } = selected;
    let manifest_sha256 = manifest.sha256;
    let manifest = open_owned(task, manifest, &mut owners[0]).await?;
    let session = SnapshotReadSession::open_joined(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 { id: membership, schema_sha256 },
        version, manifest_sha256, manifest, dataset_root: root, bases: HashMap::new(),
        objects: HashMap::new(),
    }, &task.task, task.row_bound, task.metadata_bytes, task.decoded_bytes)
        .await.map_err(|error| error.to_string())?;
    let mut reader = session.partition(partition_id, physical_rows, manifest_sha256, schema_sha256)
        .map_err(|error| error.to_string())?;
    drop(session);
    let columns = projection.iter().map(String::as_str).collect::<Vec<_>>();
    reader.set_projection(&columns).map_err(|error| error.to_string())?;
    let required = reader.required_objects().map_err(|error| error.to_string())?;
    // Check the actual SDK-selected physical dependencies before any data
    // callback is opened. Do not borrow another partition's receipts.
    if required.len() != objects.len() || required.iter().any(|needed| needed.base.is_some()
        || !objects.iter().any(|object| object.path == needed.path
            && needed.expected_bytes.is_none_or(|bytes| bytes == object.bytes)))
    {
        return Err("Selected physical dependencies differ from their original accepted receipts".into());
    }
    let mut exact = HashMap::with_capacity(objects.len());
    for (original, slot) in objects.into_iter().zip(&mut owners[1..]) {
        let object = open_owned(task, original, slot).await?;
        exact.insert((None, object.location().clone()), object);
    }
    let reader = reader.hydrate_exact_selection(exact).map_err(|error| error.to_string())?;
    reader.with_joined_task(&task.task).map_err(|error| error.to_string())
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_selected_partition_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    ffi(ptr::null_mut(), || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original Native selected task")?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES || owners.is_null()
            || owner_count == 0 || owner_count > MAX_PARTITION_REQUIREMENTS + 1
        {
            return Err("Missing bounded original partition/callback selection".into());
        }
        let selected = decode_selection(task, unsafe { std::slice::from_raw_parts(bytes, len) })?;
        if owner_count != selected.objects.len() + 1 {
            return Err("Selected callback cohort differs from its original receipt count".into());
        }
        let owners = unsafe { std::slice::from_raw_parts_mut(owners, owner_count) };
        let mut unique_contexts = HashSet::new();
        if owners.iter().any(|slot| slot.owner.is_null() || !unique_contexts.insert(slot.owner)
            || slot.stat.is_none()
            || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none())
        {
            return Err("Selected callback cohort requires distinct complete object owners".into());
        }
        let reader = task.runtime.block_on(open_partition(task, selected, owners))?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(LanceCSelectedPartition { reader, task: task.task.clone(),
            runtime: task.runtime.clone(), deadline: task.deadline })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_selected_partition_schema(
    reader: *const LanceCSelectedPartition, out: *mut FFI_ArrowSchema,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_ref() }.ok_or("Missing selected partition cursor")?;
        remaining_commit_time(reader.deadline)?;
        reader.task.require_active().map_err(|error| error.to_string())?;
        if out.is_null() { return Err("Missing selected partition schema output".into()); }
        let schema = reader.reader.export_schema().map_err(|error| error.to_string())?;
        unsafe { ptr::write(out, schema) };
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_selected_partition_next(
    reader: *mut LanceCSelectedPartition, max_rows: u64,
    out_array: *mut FFI_ArrowArray, out_schema: *mut FFI_ArrowSchema,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_mut() }.ok_or("Missing selected partition cursor")?;
        if out_array.is_null() || out_schema.is_null() {
            return Err("Missing selected partition Arrow C Data outputs".into());
        }
        remaining_commit_time(reader.deadline)?;
        reader.task.require_active().map_err(|error| error.to_string())?;
        let pair = reader.runtime.block_on(reader.reader.next(max_rows)).map_err(|error| error.to_string())?;
        remaining_commit_time(reader.deadline)?;
        reader.task.require_active().map_err(|error| error.to_string())?;
        match pair {
            Some((array, schema)) => { unsafe {
                ptr::write(out_array, array);
                ptr::write(out_schema, schema);
            } Ok(1) }
            None => Ok(0),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_selected_partition_close(reader: *mut LanceCSelectedPartition) {
    ffi((), || {
        if !reader.is_null() { drop(unsafe { Box::from_raw(reader) }); }
        Ok(())
    })
}

#[cfg(all(test, feature = "schema-fixtures"))]
#[path = "../sdk-tests/modern-catalog/src/selected_partition_ffi_tests.rs"]
pub(crate) mod tests;
