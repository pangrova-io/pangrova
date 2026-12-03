//! Actual C boundary of the standalone official Lance15 selected reader.
//! The old product graph does not link this ABI. The Native task remains
//! responsible for canonical receipt/route admission, credentials and grants.
use std::{
    cell::RefCell,
    collections::HashMap,
    ffi::{c_char, CString},
    panic::{catch_unwind, AssertUnwindSafe},
    ptr,
    slice,
    sync::{Arc, Mutex},
};

use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use object_store::path::Path;
use tokio::runtime::Runtime;

use crate::{
    exact_object::ExactObject,
    joined_owner::{
        native_owner::{take_joined_source, LanceCJoinedReadOwner},
        JoinedReadSource, JoinedReadTask, JOINED_RANGE_BYTES,
    },
    modern_read::{
        JoinedPartitionReader, ReadMembership, SnapshotReadInput, SnapshotReadSession,
        MAX_DECODED_BYTES, MAX_FIELDS, MAX_PARTITION_REQUIREMENTS,
        MAX_PARTITION_REQUIREMENT_BYTES,
    },
    physical_file::METADATA_BUDGET,
    row_lineage::MAX_PARTITION_ROWS,
};

const MAX_PATH_BYTES: usize = 8192;
const MAX_VERSION_BYTES: usize = 1024;

type Result<T> = std::result::Result<T, String>;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::default());
}

// Same one-runtime-per-active-Native-lifecycle contract as the existing
// product. Open handles retain their actual runtime, so dropping the global
// reference never detaches or invalidates an active operation. This module
// belongs only to the single official modern SDK graph.
static RUNTIME: Mutex<Option<Arc<Runtime>>> = Mutex::new(None);

pub(crate) fn runtime() -> Result<Arc<Runtime>> {
    let mut active = RUNTIME.lock().unwrap_or_else(|failure| failure.into_inner());
    if let Some(runtime) = active.as_ref() {
        return Ok(runtime.clone());
    }
    let created = Arc::new(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("lance-ffi-rt")
        .enable_all().build().map_err(|error| error.to_string())?);
    *active = Some(created.clone());
    Ok(created)
}

#[no_mangle]
pub extern "C" fn lance_ffi_runtime_init() -> i32 {
    ffi(-1, || runtime().map(|_| 0))
}

#[no_mangle]
pub extern "C" fn lance_ffi_runtime_shutdown() {
    ffi((), || {
        let active = RUNTIME.lock().unwrap_or_else(|failure| failure.into_inner()).take();
        // Runtime drop can join; never hold the global mutex while waiting.
        drop(active);
        Ok(())
    })
}

pub(crate) fn set_error(error: String) {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(error.replace('\0', " ")).unwrap_or_default();
    });
}

// No panic crosses a C boundary, and no failed call reports successful IO.
pub(crate) fn ffi<T>(fallback: T, operation: impl FnOnce() -> Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => { set_error(error); fallback }
        Err(_) => { set_error("Modern Lance read operation failed".into()); fallback }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct LanceCModernText {
    pub(crate) data: *const u8,
    pub(crate) len: usize,
}

impl LanceCModernText {
    pub(crate) unsafe fn copy(self, bound: usize) -> Result<String> {
        if self.data.is_null() || self.len == 0 || self.len > bound {
            return Err("Invalid bounded modern Lance text view".into());
        }
        let bytes = unsafe { slice::from_raw_parts(self.data, self.len) };
        std::str::from_utf8(bytes).map(str::to_owned).map_err(|error| error.to_string())
    }

    pub(crate) fn view(value: &str) -> Self {
        Self { data: value.as_ptr(), len: value.len() }
    }
}

#[repr(C)]
pub struct LanceCModernReadObject {
    path: LanceCModernText,
    version: LanceCModernText,
    size: u64,
    owner: LanceCJoinedReadOwner,
}

#[repr(C)]
pub struct LanceCModernReadUnit {
    dataset_root: LanceCModernText,
    membership_id: LanceCModernText,
    version: u64,
    partition_id: u64,
    physical_rows: u64,
    manifest_sha256: [u8; 32],
    schema_sha256: [u8; 32],
    projection: *const LanceCModernText,
    projection_count: usize,
    row_budget: u64,
    metadata_bytes: u64,
    decoded_bytes: u64,
}

#[repr(C)]
pub struct LanceCModernObjectRequirement {
    path: LanceCModernText,
    has_expected_size: u32,
    expected_size: u64,
}

struct ReadUnit {
    dataset_root: Path,
    membership_id: String,
    version: u64,
    partition_id: u64,
    physical_rows: u64,
    manifest_sha256: [u8; 32],
    schema_sha256: [u8; 32],
    projection: Vec<String>,
    row_budget: u64,
    metadata_bytes: u64,
    decoded_bytes: usize,
}

fn canonical_path(value: String) -> Result<Path> {
    let path = Path::parse(&value).map_err(|error| error.to_string())?;
    if path.as_ref().is_empty() || path.as_ref() != value {
        return Err("Modern read requires the original canonical object path".into());
    }
    Ok(path)
}

impl ReadUnit {
    unsafe fn decode(unit: &LanceCModernReadUnit) -> Result<Self> {
        if unit.projection.is_null() || unit.projection_count == 0
            || unit.projection_count > MAX_FIELDS
        {
            return Err("Missing bounded modern partition projection".into());
        }
        let decoded_bytes = usize::try_from(unit.decoded_bytes)
            .map_err(|_| "Modern decoded byte budget overflow")?;
        if unit.version == 0 || unit.row_budget == 0 || unit.row_budget > MAX_PARTITION_ROWS
            || unit.physical_rows > unit.row_budget || unit.metadata_bytes == 0
            || unit.metadata_bytes > METADATA_BUDGET || decoded_bytes == 0
            || decoded_bytes > MAX_DECODED_BYTES
        {
            return Err("Invalid bounded modern read unit".into());
        }
        let mut projection = Vec::with_capacity(unit.projection_count);
        let mut bytes = 0usize;
        for value in unsafe { slice::from_raw_parts(unit.projection, unit.projection_count) } {
            let column = unsafe { value.copy(MAX_PATH_BYTES)? };
            bytes = bytes.checked_add(column.len()).ok_or("Projection size overflow")?;
            if bytes > MAX_PARTITION_REQUIREMENT_BYTES {
                return Err("Modern partition projection exceeds its bound".into());
            }
            projection.push(column);
        }
        Ok(Self {
            dataset_root: canonical_path(unsafe { unit.dataset_root.copy(MAX_PATH_BYTES)? })?,
            membership_id: unsafe { unit.membership_id.copy(64)? },
            version: unit.version,
            partition_id: unit.partition_id,
            physical_rows: unit.physical_rows,
            manifest_sha256: unit.manifest_sha256,
            schema_sha256: unit.schema_sha256,
            projection,
            row_budget: unit.row_budget,
            metadata_bytes: unit.metadata_bytes,
            decoded_bytes,
        })
    }

    fn membership(&self) -> ReadMembership {
        ReadMembership::CatalogV1 {
            id: self.membership_id.clone(),
            schema_sha256: self.schema_sha256,
        }
    }

    fn require_manifest(&self, source: &JoinedReadSource) -> Result<()> {
        if source.size() == 0 || source.size() > self.metadata_bytes {
            return Err("Original manifest exceeds its admitted metadata budget".into());
        }
        self.membership().require_path(&self.dataset_root, source.location())
            .map_err(|error| error.to_string())
    }

    async fn open(
        &self,
        task: &Arc<JoinedReadTask>,
        manifest: ExactObject,
        objects: HashMap<(Option<u32>, Path), ExactObject>,
    ) -> Result<crate::modern_read::PartitionReader> {
        // Root-local V1 is the finite first real managed cohort. Other bases
        // and semantic schema identities require an explicit authority.
        let session = SnapshotReadSession::open_joined(SnapshotReadInput {
            membership: self.membership(),
            version: self.version,
            manifest_sha256: self.manifest_sha256,
            manifest,
            dataset_root: self.dataset_root.clone(),
            bases: HashMap::new(),
            objects,
        }, task, self.row_budget, self.metadata_bytes, self.decoded_bytes)
            .await.map_err(|error| error.to_string())?;
        let mut reader = session.partition(self.partition_id, self.physical_rows,
            self.manifest_sha256, self.schema_sha256).map_err(|error| error.to_string())?;
        let names = self.projection.iter().map(String::as_str).collect::<Vec<_>>();
        reader.set_projection(&names).map_err(|error| error.to_string())?;
        Ok(reader)
    }
}

unsafe fn take_object(
    task: &Arc<JoinedReadTask>,
    object: &mut LanceCModernReadObject,
) -> Result<JoinedReadSource> {
    // Every borrowed view is copied before moving its callback context.
    let path = canonical_path(unsafe { object.path.copy(MAX_PATH_BYTES)? })?;
    let version = unsafe { object.version.copy(MAX_VERSION_BYTES)? };
    let size = object.size;
    let table = object.owner.take_slot();
    unsafe { take_joined_source(task.clone(), table, path, version, size) }
        .map_err(|error| error.to_string())
}

async fn observe(source: JoinedReadSource) -> Result<ExactObject> {
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

pub struct LanceCModernReadTask {
    task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
}

pub struct LanceCModernPartitionPlan {
    requirements: Vec<(String, Option<u64>)>,
}

pub struct LanceCModernPartitionReader {
    reader: JoinedPartitionReader,
    runtime: Arc<Runtime>,
}

#[no_mangle]
pub extern "C" fn lance_modern_read_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| slot.borrow().as_ptr())
}

// Historical callers retrieve the same per-thread error on this graph.
#[no_mangle]
pub extern "C" fn lance_ffi_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| {
        let error = slot.borrow();
        if error.as_bytes().is_empty() { ptr::null() } else { error.as_ptr() }
    })
}

/// Preserve the established public V1 physical schema fence. The modern
/// semantic V3 authority is distinct: it must never replace this digest.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_schema_fingerprint(
    schema: *const FFI_ArrowSchema, out_sha256: *mut u8, out_len: usize,
) -> i32 {
    ffi(-1, || {
        if schema.is_null() || out_sha256.is_null() || out_len != 32 {
            return Err("Schema and 32-byte fingerprint output are required".into());
        }
        // Both imports borrow the exact Arrow C schema, never its array
        // buffers or its release callback. The original ordinary managed
        // schema policy remains in force; no V3 or Blob admission here.
        let current = arrow_schema::Schema::try_from(unsafe { &*schema })
            .map_err(|error| error.to_string())?;
        crate::blob_contract::require_managed_dataset_schema(&current)?;
        let historical = unsafe { pangrova_lance_schema_fence::import_c_schema(schema.cast()) }
            .map_err(|error| error.to_string())?;
        let fingerprint = pangrova_lance_schema_fence::try_fingerprint(&historical)
            .map_err(|error| error.to_string())?;
        unsafe { ptr::copy_nonoverlapping(fingerprint.as_ptr(), out_sha256, fingerprint.len()); }
        Ok(0)
    })
}

#[no_mangle]
pub extern "C" fn lance_modern_read_task_open() -> *mut LanceCModernReadTask {
    ffi(ptr::null_mut(), || {
        let runtime = runtime()?;
        Ok(Box::into_raw(Box::new(LanceCModernReadTask {
            task: Arc::new(JoinedReadTask::default()),
            runtime,
        })))
    })
}

/// C caller serializes the governing task lifecycle with open/read calls.
#[no_mangle]
pub unsafe extern "C" fn lance_modern_read_task_close(slot: *mut *mut LanceCModernReadTask) -> i32 {
    ffi(-1, || {
        let slot = unsafe { slot.as_mut() }.ok_or("Missing modern task handle slot")?;
        let Some(task) = (unsafe { (*slot).as_ref() }) else { return Ok(0); };
        // Only actual joined completion consumes the task handle.
        task.runtime.block_on(task.task.close()).map_err(|error| error.to_string())?;
        drop(unsafe { Box::from_raw(*slot) });
        *slot = ptr::null_mut();
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_plan(
    task: *const LanceCModernReadTask,
    unit: *const LanceCModernReadUnit,
    manifest: *mut LanceCModernReadObject,
) -> *mut LanceCModernPartitionPlan {
    ffi(ptr::null_mut(), || {
        let task = unsafe { task.as_ref() }.ok_or("Missing modern read task")?;
        let unit = unsafe { ReadUnit::decode(unit.as_ref().ok_or("Missing read unit")?)? };
        let manifest = unsafe { take_object(&task.task, manifest.as_mut().ok_or("Missing manifest owner")?)? };
        unit.require_manifest(&manifest)?;
        task.runtime.block_on(async {
            let reader = unit.open(&task.task, observe(manifest).await?, HashMap::new()).await?;
            let required = reader.required_objects().map_err(|error| error.to_string())?;
            let requirements = required.into_iter().map(|object| {
                if object.base.is_some() {
                    return Err("Modern root-local plan has another object base".into());
                }
                Ok((object.path.as_ref().to_owned(), object.expected_bytes))
            }).collect::<Result<Vec<_>>>()?;
            Ok(Box::into_raw(Box::new(LanceCModernPartitionPlan { requirements })))
        })
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_plan_count(plan: *const LanceCModernPartitionPlan) -> usize {
    ffi(0, || Ok(unsafe { plan.as_ref() }.ok_or("Missing modern partition plan")?.requirements.len()))
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_plan_requirement(
    plan: *const LanceCModernPartitionPlan,
    index: usize,
    out: *mut LanceCModernObjectRequirement,
) -> i32 {
    ffi(-1, || {
        if out.is_null() { return Err("Missing requirement output".into()); }
        let plan = unsafe { plan.as_ref() }.ok_or("Missing modern partition plan")?;
        let (path, size) = plan.requirements.get(index).ok_or("Missing partition object requirement")?;
        unsafe { ptr::write(out, LanceCModernObjectRequirement {
            path: LanceCModernText::view(path),
            has_expected_size: if size.is_some() { 1 } else { 0 },
            expected_size: size.unwrap_or(0),
        }); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_plan_close(slot: *mut *mut LanceCModernPartitionPlan) {
    ffi((), || {
        let slot = unsafe { slot.as_mut() }.ok_or("Missing modern plan handle slot")?;
        if !slot.is_null() {
            drop(unsafe { Box::from_raw(*slot) });
            *slot = ptr::null_mut();
        }
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_reader_open(
    task: *const LanceCModernReadTask,
    unit: *const LanceCModernReadUnit,
    manifest: *mut LanceCModernReadObject,
    objects: *mut LanceCModernReadObject,
    object_count: usize,
) -> *mut LanceCModernPartitionReader {
    ffi(ptr::null_mut(), || {
        if object_count > MAX_PARTITION_REQUIREMENTS || (object_count != 0 && objects.is_null()) {
            return Err("Invalid bounded modern selected object inventory".into());
        }
        let task = unsafe { task.as_ref() }.ok_or("Missing modern read task")?;
        let unit = unsafe { ReadUnit::decode(unit.as_ref().ok_or("Missing read unit")?)? };
        let manifest = unsafe { take_object(&task.task, manifest.as_mut().ok_or("Missing manifest owner")?)? };
        unit.require_manifest(&manifest)?;
        let mut sources = Vec::with_capacity(object_count);
        if object_count != 0 {
            for object in unsafe { slice::from_raw_parts_mut(objects, object_count) } {
                sources.push(unsafe { take_object(&task.task, object)? });
            }
        }
        task.runtime.block_on(async {
            let manifest = observe(manifest).await?;
            // Open only the original manifest first. Derive actual physical
            // requirements before any data-carrier HEAD or payload IO.
            let reader = unit.open(&task.task, manifest, HashMap::new()).await?;
            let required = reader.required_objects().map_err(|error| error.to_string())?;
            if required.len() != sources.len() {
                return Err("Original selected inventory differs from the partition plan".into());
            }
            let mut requirements = HashMap::with_capacity(required.len());
            for object in required {
                if object.base.is_some() {
                    return Err("Modern root-local plan has another object base".into());
                }
                requirements.insert(object.path, object.expected_bytes);
            }
            for source in &sources {
                let expected = requirements.remove(source.location())
                    .ok_or("Original selected path differs from the partition plan")?;
                if expected.is_some_and(|size| size != source.size()) {
                    return Err("Original selected size differs from the partition plan".into());
                }
            }
            let mut receipts = HashMap::with_capacity(sources.len());
            for source in sources {
                let object = observe(source).await?;
                receipts.insert((None, object.location().clone()), object);
            }
            // The same exclusive metadata reader receives its original
            // receipt inventory once; it never reopens the large manifest.
            let reader = reader.hydrate_exact_selection(receipts)
                .map_err(|error| error.to_string())?
                .with_joined_task(&task.task).map_err(|error| error.to_string())?;
            Ok(Box::into_raw(Box::new(LanceCModernPartitionReader {
                reader, runtime: task.runtime.clone(),
            })))
        })
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_reader_schema(
    reader: *const LanceCModernPartitionReader,
    out: *mut FFI_ArrowSchema,
) -> i32 {
    ffi(-1, || {
        if out.is_null() { return Err("Missing Arrow schema output".into()); }
        let reader = unsafe { reader.as_ref() }.ok_or("Missing modern partition reader")?;
        let schema = reader.reader.export_schema().map_err(|error| error.to_string())?;
        unsafe { ptr::write(out, schema); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_reader_next(
    reader: *mut LanceCModernPartitionReader,
    array: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
    max_rows: u64,
) -> i32 {
    ffi(-1, || {
        if array.is_null() || schema.is_null() { return Err("Missing Arrow batch output".into()); }
        let reader = unsafe { reader.as_mut() }.ok_or("Missing modern partition reader")?;
        let next = reader.runtime.block_on(reader.reader.next(max_rows)).map_err(|error| error.to_string())?;
        if let Some((data, declared)) = next {
            unsafe { ptr::write(array, data); ptr::write(schema, declared); }
            Ok(1)
        } else {
            Ok(0)
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_partition_reader_close(slot: *mut *mut LanceCModernPartitionReader) {
    ffi((), || {
        let slot = unsafe { slot.as_mut() }.ok_or("Missing modern reader handle slot")?;
        if !slot.is_null() {
            drop(unsafe { Box::from_raw(*slot) });
            *slot = ptr::null_mut();
        }
        Ok(())
    })
}


#[cfg(all(test, feature = "schema-fixtures"))]
#[path = "../sdk-tests/modern-catalog/src/modern_read_ffi_tests.rs"]
mod tests;
