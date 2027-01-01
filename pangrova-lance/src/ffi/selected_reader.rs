//! Official selected partition consumer for the existing joined host read owner.
//! The governing Native task still owns credential/deadline/provider-byte
//! grants. This ABI neither admits a network task nor widens the ordinary reader.
use std::{collections::{HashMap, HashSet}, ptr, sync::Arc};
use arrow_array::{ffi::FFI_ArrowArray, RecordBatch};
use arrow_schema::{ffi::FFI_ArrowSchema, SchemaRef};
use object_store::path::Path;
use prost::Message;
#[cfg(test)]
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

use crate::{
    canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, LancePartitionObjectRequirement,
        LancePartitionReadReceipts, LanceScalarIndexReadPlanRequest, LanceScalarIndexReadPlanResult,
        LanceOfficialIndexReadPlanRequest, LanceOfficialIndexReadPlanResult,
        LanceOfficialIndexReadSelection,
        exact_object_revision_ref::Provider, lance_official_index_query::Operation,
        LanceScalarIndexReadSelection, ScanPartitionDetail},
    storage::exact_object::ExactObject,
    storage::joined_owner::{native_owner::{take_joined_source, LanceCJoinedReadOwner},
        JoinedReadTask, JOINED_RANGE_BYTES},
    table::managed_reference::{exact_digest32 as digest32, exact_managed_root, exact_managed_oss_root,
        original_managed_object as original_object, original_managed_object_for, ordinary_provider,
        require_original_manifest, OriginalManagedObject as OriginalObject, remaining_commit_time,
        lance_object_membership_digest as membership_digest},
    table::snapshot::scalar_index_control::official::decode_spec,
    table::snapshot::{index_query::{IndexedRowAddresses, OfficialSearchQuery}, JoinedPartitionReader, ReadMembership, SnapshotReadInput,
        SnapshotReadSession, MAX_DECODED_BYTES, MAX_FIELDS, MAX_PARTITION_REQUIREMENTS},
    ffi::reader::{ffi, runtime},
    read::physical_file::METADATA_BUDGET,
    read::row_lineage::MAX_PARTITION_ROWS,
    ffi::storage::{LanceCBuffer, into_c_buffer},
    read::reader_output::{ExportedBatch, ReadProgress},
};

type Result<T> = std::result::Result<T, String>;
const MAX_PARTITION_WIRE_BYTES: usize = 2 * 1024 * 1024;
const MAX_PATH_BYTES: usize = 512 * 1024;
const MAX_COLUMN_BYTES: usize = 8192;
// Same original selected-read receipt contract as NativeDatasetReadReceiptPort
// and SourceExactClosureAck; do not substitute the independent stable-ID cap.
const MAX_SELECTED_PARTITION_ROWS: u64 = 1_048_576;
const MAX_COMPLETE_OBJECTS: u64 = 4096 * 512;
const MAX_INDEX_ROWS: u64 = 4096;
// Native proof for the new private format only; installed Java/C++ control
// still admits the signed singleton cohort until its independent successor.
const MAX_SCALAR_CONTRIBUTORS: usize = 64;

// This profile is chosen by a dedicated Native entrypoint and never inferred
// from bytes supplied by a SQL caller. The host still owns signed admission.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScalarReadLane {
    Single,
    ExactTwo,
    ExactThree,
    ExactResidual,
}

impl ScalarReadLane {
    // Native already selected the joined owner. The ABI receives no credentials
    // and can only check the original receipts against that exact remote root.
    fn provider(self, uri: &str) -> Result<Provider> {
        let provider = ordinary_provider(uri)?;
        if provider == Provider::Oss && self != Self::Single {
            return Err("OSS scalar reads require one complete index segment".into());
        }
        Ok(provider)
    }

    fn contributor_limit(self) -> Option<usize> {
        match self {
            Self::Single => None,
            Self::ExactTwo | Self::ExactResidual => Some(2),
            Self::ExactThree => Some(3),
        }
    }

    async fn plan(self, session: &SnapshotReadSession, manifest: [u8; 32], field: i32)
        -> std::result::Result<crate::table::snapshot::index_query::ScalarIndexPlan, lance_core::Error> {
        let plan = match self {
            Self::Single => session.plan_indexed_i64(manifest, field).await,
            Self::ExactTwo => session.plan_scalar_contributors(manifest, field, 2).await,
            Self::ExactThree => session.plan_scalar_contributors(manifest, field, 3).await,
            Self::ExactResidual => session.plan_scalar_exact_residual(manifest, field).await,
        }?;
        if self.contributor_limit().is_some_and(|count| plan.scalar_contributor_uuids().count() != count) {
            return Err(lance_core::Error::invalid_input(
                "The original scalar contributor count differs from its qualified read lane"));
        }
        Ok(plan)
    }
}

fn scalar_roster_limit(single: &[u8], roster: &[Vec<u8>], qualification: bool) -> Result<Option<usize>> {
    if roster.is_empty() && single.len() == 16 {
        return Ok(None);
    }
    if qualification && single.is_empty()
        && (2..=MAX_SCALAR_CONTRIBUTORS).contains(&roster.len())
        && roster.iter().all(|uuid| uuid.len() == 16)
        && roster.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Ok(Some(roster.len()));
    }
    Err("Scalar selection must name one original contributor form".into())
}

fn requested_scalar_limit(limit: Option<u32>, qualification: bool) -> Result<Option<usize>> {
    match limit {
        None => Ok(None),
        Some(count) if qualification
            && (2..=MAX_SCALAR_CONTRIBUTORS).contains(&(count as usize)) => Ok(Some(count as usize)),
        Some(_) => Err("Scalar planning does not own a bounded multi-contributor lease".into()),
    }
}

#[cfg(test)]
mod scalar_roster_tests {
    use super::*;

    #[test]
    fn oss_scalar_members_are_exclusive_to_the_single_segment_reader() {
        let uri = "oss://bucket/warehouse/table.lance";
        assert_eq!(ScalarReadLane::Single.provider(uri).unwrap(), Provider::Oss);
        for lane in [ScalarReadLane::ExactTwo, ScalarReadLane::ExactThree, ScalarReadLane::ExactResidual] {
            assert!(lane.provider(uri).is_err());
            assert_eq!(lane.provider("s3://bucket/warehouse/table.lance").unwrap(), Provider::S3);
        }
    }

    #[test]
    fn selected_read_has_only_one_canonical_contributor_form() {
        let one = vec![1; 16];
        let two = vec![2; 16];
        assert_eq!(scalar_roster_limit(&one, &[], cfg!(feature = "qualification")).unwrap(), None);
        assert_eq!(requested_scalar_limit(None, cfg!(feature = "qualification")).unwrap(), None);
        if cfg!(feature = "qualification") {
            assert_eq!(scalar_roster_limit(&[], &[one.clone(), two.clone()], cfg!(feature = "qualification")).unwrap(), Some(2));
            assert_eq!(requested_scalar_limit(Some(2), cfg!(feature = "qualification")).unwrap(), Some(2));
        } else {
            assert!(scalar_roster_limit(&[], &[one.clone(), two.clone()], cfg!(feature = "qualification")).is_err());
            assert!(requested_scalar_limit(Some(2), cfg!(feature = "qualification")).is_err());
        }
        assert!(scalar_roster_limit(&one, &[one.clone(), two.clone()], cfg!(feature = "qualification")).is_err());
        assert!(scalar_roster_limit(&[], &[one.clone(), one.clone()], cfg!(feature = "qualification")).is_err());
        assert!(scalar_roster_limit(&[], &[two, one], cfg!(feature = "qualification")).is_err());
        assert!(requested_scalar_limit(Some(1), cfg!(feature = "qualification")).is_err());
        assert!(requested_scalar_limit(Some((MAX_SCALAR_CONTRIBUTORS + 1) as u32), cfg!(feature = "qualification")).is_err());
    }
}

const MAX_INDEX_PAGE_ROWS: usize = 256;

pub(crate) struct LanceCSelectedReadTask {
    task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
    deadline: u64,
    row_bound: u64,
    metadata_bytes: u64,
    decoded_bytes: usize,
}

pub(crate) struct LanceCSelectedPartition {
    reader: SelectedReader,
    task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
    deadline: u64,
}

enum SelectedReader {
    Partition(JoinedPartitionReader),
    Scalar(ScalarCursor),
    Official(OfficialCursor),
    RealtimeHistory(realtime_history_read::HistoryCursor),
}

impl SelectedReader {
    fn export_schema(&self) -> Result<FFI_ArrowSchema> {
        match self {
            Self::Partition(reader) => reader.export_schema().map_err(|error| error.to_string()),
            Self::Scalar(cursor) => FFI_ArrowSchema::try_from(cursor.schema.as_ref())
                .map_err(|error| error.to_string()),
            Self::Official(cursor) => FFI_ArrowSchema::try_from(cursor.batch.schema().as_ref())
                .map_err(|error| error.to_string()),
            Self::RealtimeHistory(cursor) => FFI_ArrowSchema::try_from(cursor.schema().as_ref())
                .map_err(|error| error.to_string()),
        }
    }

    async fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        match self {
            Self::Partition(reader) => reader.next(max_rows).await.map_err(|error| error.to_string()),
            Self::Scalar(cursor) => cursor.next(max_rows).await,
            Self::Official(cursor) => cursor.next(max_rows),
            Self::RealtimeHistory(cursor) => cursor.next(max_rows).await,
        }
    }
}

struct ScalarCursor {
    selected: IndexedRowAddresses,
    projection: Vec<String>,
    schema: SchemaRef,
    offset: Option<usize>,
    progress: ReadProgress,
}

impl ScalarCursor {
    async fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        let Some(limit) = self.progress.begin(max_rows, MAX_INDEX_PAGE_ROWS)? else { return Ok(None); };
        let Some(offset) = self.offset else { self.progress.exhausted(); return Ok(None); };
        let columns = self.projection.iter().map(String::as_str).collect::<Vec<_>>();
        let page = self.selected.read_page(self.selected.manifest_sha256, offset, limit, &columns)
            .await.map_err(|error| error.to_string())?;
        if page.batch.num_rows() == 0 {
            if page.total_matches != 0 || page.next_offset.is_some() {
                return Err("Exact scalar cursor returned an unexpected empty page".into());
            }
            self.offset = None;
            self.progress.exhausted();
            return Ok(None);
        }
        // The official physical address column is verification evidence, not
        // a user projection. Only the original logical columns enter Velox.
        let batch = RecordBatch::try_new(self.schema.clone(),
            page.batch.columns()[..columns.len()].to_vec()).map_err(|error| error.to_string())?;
        let exported = self.progress.emit(batch)?;
        self.offset = page.next_offset;
        Ok(Some(exported))
    }
}

struct OfficialCursor {
    batch: RecordBatch,
    offset: usize,
    progress: ReadProgress,
}

impl OfficialCursor {
    fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        let Some(limit) = self.progress.begin(max_rows, MAX_INDEX_PAGE_ROWS)? else { return Ok(None); };
        let count = (self.batch.num_rows() - self.offset).min(limit);
        if count == 0 { self.progress.exhausted(); return Ok(None); }
        let page = self.batch.slice(self.offset, count);
        let result = self.progress.emit(page)?;
        self.offset += count;
        Ok(Some(result))
    }
}

struct Selection {
    root: Path,
    membership: ReadMembership,
    version: u64,
    physical_rows: u64,
    partition_id: u64,
    manifest: OriginalObject,
    objects: Vec<OriginalObject>,
    projection: Vec<String>,
    typed_extent: bool,
    protected_fields: Option<Vec<(String,i32)>>,
    primitive_scalar: bool,
}

#[no_mangle]
pub(crate) extern "C" fn lance_ffi_selected_read_task_open(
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
pub(crate) unsafe extern "C" fn lance_ffi_selected_read_task_close(
    task: *mut LanceCSelectedReadTask,
) -> i32 {
    ffi(-1, || {
        if task.is_null() { return Err("Missing original selected read task".into()); }
        let task = unsafe { Box::from_raw(task) };
        task.runtime.block_on(task.task.close()).map_err(|error| error.to_string())?;
        Ok(0)
    })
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

#[path="selected_reader/protected_scalar.rs"]
mod protected_scalar;
#[path="selected_reader/ordinary_scalar.rs"]
mod ordinary_scalar;

fn decode_selection(task: &LanceCSelectedReadTask, bytes: &[u8], provider: Provider) -> Result<Selection> {
    let partition = ScanPartitionDetail::decode(bytes).map_err(|_| "Malformed original selected partition")?;
    if partition.encode_to_vec().as_slice() != bytes {
        return Err("Selected partition bytes are not canonical".into());
    }
    let ordinary = partition.ordinary_lance_scalar_read.is_some() || !partition.ordinary_lance_scalar_pin.is_empty();
    let protected = partition.protected_lance_scalar_read.is_some() || !partition.protected_lance_sql_pin.is_empty();
    let quality = partition.lance_quality_read.is_some() || !partition.lance_quality_pin.is_empty();
    if u8::from(ordinary) + u8::from(protected) + u8::from(quality) > 1 {
        return Err("Mixed SQL read purposes".into());
    }
    if quality {
        return ordinary_scalar::quality_selection(task, &partition, provider);
    }
    if ordinary {
        return ordinary_scalar::selection(task,&partition,provider);
    }
    if protected {
        return protected_scalar::selection(task,&partition,provider);
    }
    if let Some(external) = &partition.external_lance {
        let root = crate::table::managed_reference::exact_oss_root(&external.dataset_uri)?;
        let scope = external.exact_revision_scope_sha256.as_slice();
        let receipts = partition.exact_read_receipts.as_ref().ok_or("Missing observed exact receipts")?;
        crate::table::managed_reference::require_legacy_receipts(receipts)?;
        let selected = digest32(receipts.selected_membership_sha256.as_ref())?;
        if provider != Provider::Oss || partition.accepted_snapshot.is_some()
            || external.tenant_id.is_empty() || external.registration_id.is_empty() || external.version == 0
            || external.catalog.is_none() || external.registration_sha256.len() != 32
            || external.evidence_sha256.len() != 32 || external.closure_sha256.len() != 32
            || !external.dataset_uri.starts_with(&format!("{}/", external.external_root))
            || partition.physical_rows == 0 || partition.physical_rows > task.row_bound
            || partition.visible_rows != Some(partition.physical_rows)
            || partition.partition_id >= u64::from(u32::MAX) || receipts.objects.len() != 1
            || receipts.complete_data_objects != 1 || !receipts.objects[0].relative_path.starts_with("data/")
            || digest32(receipts.complete_membership_sha256.as_ref())? != selected
            || membership_digest(&external.dataset_uri, scope, &receipts.objects)? != selected
            || receipts.physical_projection.iter().any(|s| s.starts_with('$')) {
            return Err("External projection differs from its original single-file admission".into());
        }
        require_projection(&receipts.physical_projection)?;
        let manifest = original_managed_object_for(&root, scope,
            receipts.manifest.as_ref().ok_or("Missing observed manifest")?, provider)?;
        if manifest.bytes == 0 || manifest.bytes > task.metadata_bytes
            || manifest.sha256 != digest32(partition.manifest_sha256.as_ref())? {
            return Err("Original external manifest digest or size differs".into());
        }
        let object = original_managed_object_for(&root, scope, &receipts.objects[0], provider)?;
        return Ok(Selection { root, version: external.version, manifest,
            membership: ReadMembership::Observed { id: external.registration_id.clone(),
                version: external.version, schema_sha256: digest32(partition.physical_schema_sha256.as_ref())? },
            physical_rows: partition.physical_rows, partition_id: partition.partition_id,
            objects: vec![object], projection: receipts.physical_projection.clone(), protected_fields:None, primitive_scalar:false, typed_extent:false });
    }
    let accepted = partition.accepted_snapshot.as_ref().ok_or("Missing original accepted snapshot")?;
    let receipts = partition.exact_read_receipts.as_ref().ok_or("Missing original selected receipts")?;
    let typed_extent=accepted.closure_profile==2;
    let root=if typed_extent{
        crate::ffi::partition_plan::require_extent_partition_receipts(accepted,receipts,provider,true)?
    }else{
        crate::table::managed_reference::require_legacy_receipts(receipts)?;
        match provider{
            Provider::S3=>exact_managed_root(accepted)?,
            Provider::Oss=>exact_managed_oss_root(accepted)?,
            _=>return Err("Selected partition requires an explicitly qualified provider".into()),
        }
    };
    let scope = accepted.exact_revision_scope_sha256.as_slice();
    if scope.len() != 32 || accepted.size_bytes > task.metadata_bytes
        || partition.partition_id >= u64::from(u32::MAX)
        || partition.physical_rows > task.row_bound
        || partition.manifest_sha256 != accepted.manifest_sha256
        || partition.physical_schema_sha256 != accepted.physical_schema_sha256
        || receipts.objects.len() > MAX_PARTITION_REQUIREMENTS
        || (!typed_extent && (receipts.complete_data_objects < receipts.objects.len() as u64
            || receipts.complete_data_objects > MAX_COMPLETE_OBJECTS))
    {
        return Err("Selected partition differs from its original managed snapshot or bound".into());
    }
    require_projection(&receipts.physical_projection)?;
    let original_manifest = receipts.manifest.as_ref().ok_or("Missing original manifest receipt")?;
    let manifest = original_managed_object_for(&root, scope, original_manifest, provider)?;
    require_original_manifest(accepted, original_manifest, &manifest)?;
    let mut objects = Vec::with_capacity(receipts.objects.len());
    let mut previous: Option<&str> = None;
    let mut path_bytes = 0usize;
    for receipt in &receipts.objects {
        path_bytes = path_bytes.checked_add(receipt.relative_path.len())
            .filter(|size| *size <= MAX_PATH_BYTES).ok_or("Selected path metadata exceeds its bound")?;
        if previous.is_some_and(|value| value >= receipt.relative_path.as_str()) {
            return Err("Selected receipt keys must be unique and originally ordered".into());
        }
        let object = original_managed_object_for(&root, scope, receipt, provider)?;
        if object.path == manifest.path {
            return Err("Selected data receipt repeats its accepted manifest".into());
        }
        previous = Some(&receipt.relative_path);
        objects.push(object);
    }
    let selected_digest = digest32(receipts.selected_membership_sha256.as_ref())?;
    let complete_digest=if typed_extent{None}else{Some(digest32(receipts.complete_membership_sha256.as_ref())?)};
    if membership_digest(&accepted.dataset_uri, scope, &receipts.objects)? != selected_digest
        || (!typed_extent && receipts.complete_data_objects == objects.len() as u64
            && complete_digest!=Some(selected_digest))
    {
        return Err("Selected membership differs from its original immutable object set".into());
    }
    Ok(Selection { root, membership: ReadMembership::CatalogV1 { id: accepted.membership_id.clone(),
            schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())? }, version: accepted.version,
        physical_rows: partition.physical_rows, partition_id: partition.partition_id, manifest,
        objects,
        projection: receipts.physical_projection.clone(),protected_fields:None,primitive_scalar:false,typed_extent })
}

async fn open_owned(task: &LanceCSelectedReadTask, original: OriginalObject,
    owner_slot: &mut LanceCJoinedReadOwner) -> Result<ExactObject> {
    let source = unsafe { take_joined_source(task.task.clone(), owner_slot.take_slot(),
        original.path, original.version, original.bytes) }.map_err(|error| error.to_string())?;
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

async fn open_partition(task: &LanceCSelectedReadTask, selected: Selection, provider: Provider,
    owners: &mut [LanceCJoinedReadOwner]) -> Result<JoinedPartitionReader> {
    let Selection { root, membership, version, physical_rows, partition_id, manifest,
        objects, projection,typed_extent,protected_fields,primitive_scalar } = selected;
    let manifest_sha256 = manifest.sha256;
    let manifest = open_owned(task, manifest, &mut owners[0]).await?;
    let mut reader = SnapshotReadSession::open_projection(SnapshotReadInput {
        membership,
        version, manifest_sha256, manifest, dataset_root: root, bases: HashMap::new(),
        objects: HashMap::new(),
    }, Some(&task.task), provider == Provider::S3, task.row_bound, task.metadata_bytes,
        task.decoded_bytes, partition_id, physical_rows).await.map_err(|error| error.to_string())?;
    let columns = projection.iter().map(String::as_str).collect::<Vec<_>>();
    let private_sql=primitive_scalar || protected_fields.is_some();
    if primitive_scalar { reader.require_ordinary_scalar_fields(&columns, typed_extent).map_err(|e|e.to_string())?; }
    if let Some(fields)=protected_fields.as_deref(){
        reader.require_protected_original_fields(fields,typed_extent).map_err(|e|e.to_string())?;
    }
    if typed_extent{crate::ffi::partition_plan::require_extent_scalar_projection(&reader,&columns)?;}
    reader.set_projection(&columns).map_err(|error| error.to_string())?;
    let required = reader.required_objects().map_err(|error| error.to_string())?;
    // Check the actual SDK-selected physical dependencies before any data
    // callback is opened. Do not borrow another partition's receipts.
    if (!private_sql && required.len() != objects.len()) || required.iter().any(|needed| needed.base.is_some()
        || !objects.iter().any(|object| object.path == needed.path
            && needed.expected_bytes.is_none_or(|bytes| bytes == object.bytes)))
    {
        return Err("Selected physical dependencies differ from their original accepted receipts".into());
    }
    let mut exact = HashMap::with_capacity(objects.len());
    for (original, slot) in objects.into_iter().zip(&mut owners[1..]) {
        // The authorized original history can include older files no longer selected in this immutable fragment.
        // Never open their callbacks. The SDK—not the caller—selects the exact physical dependencies.
        if private_sql && !required.iter().any(|needed|needed.path==original.path){continue;}
        let expected=original.sha256;
        let object = open_owned(task, original, slot).await?;
        if private_sql{protected_scalar::verify(&object,expected).await?;}
        exact.insert((None, object.location().clone()), object);
    }
    let reader = reader.hydrate_exact_selection(exact).map_err(|error| error.to_string())?;
    reader.with_joined_task(&task.task).map_err(|error| error.to_string())
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_partition_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    unsafe { open_original_selected_partition(task, bytes, len, owners, owner_count, Provider::S3) }
}

/// Separate entry point reachable only through the original qualified Native OSS Dataset owner.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_oss_partition_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    unsafe { open_original_selected_partition(task, bytes, len, owners, owner_count, Provider::Oss) }
}

unsafe fn open_original_selected_partition(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize, provider: Provider,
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
        let selected = decode_selection(task, unsafe { std::slice::from_raw_parts(bytes, len) }, provider)?;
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
        let reader = task.runtime.block_on(open_partition(task, selected, provider, owners))?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(LanceCSelectedPartition { reader: SelectedReader::Partition(reader), task: task.task.clone(),
            runtime: task.runtime.clone(), deadline: task.deadline })))
    })
}

struct IndexedSelection {
    accepted: AcceptedSourceSnapshotRef,
    root: Path,
    manifest: OriginalObject,
    objects: Vec<OriginalObject>,
    schema_sha256: [u8; 32],
    field: i32,
    projection: Vec<String>,
}

fn decode_index_members(task: &LanceCSelectedReadTask, accepted: &AcceptedSourceSnapshotRef,
    receipts: &LancePartitionReadReceipts, field: Option<i32>, projection: &[String],
    manifest_only: bool, provider: Provider) -> Result<IndexedSelection> {
    crate::table::managed_reference::require_legacy_receipts(receipts)?;
    let root = match provider {
        Provider::S3 => exact_managed_root(accepted)?,
        Provider::Oss => exact_managed_oss_root(accepted)?,
        _ => return Err("Indexed query requires its original exact provider".into()),
    };
    let scope = accepted.exact_revision_scope_sha256.as_slice();
    let field = field.filter(|field| *field >= 0).ok_or("Indexed query requires its original field ID")?;
    require_projection(projection)?;
    if scope.len() != 32 || accepted.size_bytes > task.metadata_bytes
        || receipts.objects.len() >= MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects < receipts.objects.len() as u64
        || receipts.complete_data_objects > MAX_COMPLETE_OBJECTS
        || (manifest_only && (!receipts.objects.is_empty() || !receipts.physical_projection.is_empty()))
        || (!manifest_only && (receipts.objects.is_empty() || receipts.physical_projection.as_slice() != projection))
    {
        return Err("Indexed query requires its original bounded exact membership".into());
    }
    let manifest_receipt = receipts.manifest.as_ref().ok_or("Indexed query lacks its original manifest receipt")?;
    let manifest = original_managed_object_for(&root, scope, manifest_receipt, provider)?;
    require_original_manifest(accepted, manifest_receipt, &manifest)?;
    let mut objects = Vec::with_capacity(receipts.objects.len());
    let mut previous: Option<&str> = None;
    let mut path_bytes = 0usize;
    for receipt in &receipts.objects {
        path_bytes = path_bytes.checked_add(receipt.relative_path.len()).filter(|size| *size <= MAX_PATH_BYTES)
            .ok_or("Indexed receipt paths exceed their admitted bound")?;
        if previous.is_some_and(|value| value >= receipt.relative_path.as_str()) {
            return Err("Indexed receipt keys must be original unique ordered members".into());
        }
        let object = original_managed_object_for(&root, scope, receipt, provider)?;
        if object.path == manifest.path { return Err("Indexed data repeats the original manifest".into()); }
        previous = Some(&receipt.relative_path);
        objects.push(object);
    }
    let selected_digest = digest32(receipts.selected_membership_sha256.as_ref())?;
    let complete_digest = digest32(receipts.complete_membership_sha256.as_ref())?;
    if membership_digest(&accepted.dataset_uri, scope, &receipts.objects)? != selected_digest
        || (receipts.complete_data_objects == objects.len() as u64 && complete_digest != selected_digest)
    {
        return Err("Indexed receipt subset differs from the original complete membership".into());
    }
    Ok(IndexedSelection { accepted: accepted.clone(), root, manifest, objects,
        schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?, field,
        projection: projection.to_vec() })
}

fn require_index_owners(owners: &[LanceCJoinedReadOwner], expected: usize) -> Result<()> {
    if owners.len() != expected { return Err("Indexed callback cohort differs from its original receipts".into()); }
    let mut unique = HashSet::new();
    if owners.iter().any(|slot| slot.owner.is_null() || !unique.insert(slot.owner)
        || slot.stat.is_none() || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none())
    { return Err("Indexed callback cohort requires distinct complete original owners".into()); }
    Ok(())
}

async fn open_index_manifest(task: &LanceCSelectedReadTask, selection: &IndexedSelection,
    manifest_slot: &mut LanceCJoinedReadOwner, objects: HashMap<(Option<u32>, Path), ExactObject>)
    -> Result<Arc<SnapshotReadSession>> {
    let original = OriginalObject { path: selection.manifest.path.clone(),
        version: selection.manifest.version.clone(), bytes: selection.manifest.bytes,
        sha256: selection.manifest.sha256 };
    let manifest = open_owned(task, original, manifest_slot).await?;
    SnapshotReadSession::open_joined(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 { id: selection.accepted.membership_id.clone(),
            schema_sha256: selection.schema_sha256 },
        version: selection.accepted.version, manifest_sha256: selection.manifest.sha256,
        manifest, dataset_root: selection.root.clone(), bases: HashMap::new(), objects,
    }, &task.task, task.row_bound.min(MAX_INDEX_ROWS), task.metadata_bytes, task.decoded_bytes)
        .await.map_err(|error| error.to_string())
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_scalar_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    selected_scalar_open(task, bytes, len, owners, owner_count, ScalarReadLane::Single)
}

// Called only from Native after validating the exact Worker-local selected task.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_exact_two_scalar_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    selected_scalar_open(task, bytes, len, owners, owner_count, ScalarReadLane::ExactTwo)
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_exact_three_scalar_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    selected_scalar_open(task, bytes, len, owners, owner_count, ScalarReadLane::ExactThree)
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_exact_residual_scalar_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    selected_scalar_open(task, bytes, len, owners, owner_count, ScalarReadLane::ExactResidual)
}

fn selected_scalar_open(task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize, lane: ScalarReadLane,
) -> *mut LanceCSelectedPartition {
    ffi(ptr::null_mut(), || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original scalar SDK task")?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES || owners.is_null()
            || owner_count == 0 || owner_count > MAX_PARTITION_REQUIREMENTS
        { return Err("Missing bounded original scalar selection".into()); }
        let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
        let request = LanceScalarIndexReadSelection::decode(bytes)
            .map_err(|_| "Malformed canonical scalar selection")?;
        if request.encode_to_vec().as_slice() != bytes || request.physical_rows == 0
            || request.physical_rows > task.row_bound.min(MAX_INDEX_ROWS)
        { return Err("Invalid original scalar selection identity or row bound".into()); }
        let contributor_limit = scalar_roster_limit(&request.segment_uuid, &request.contributor_uuids,
            lane != ScalarReadLane::Single)?;
        let residual_len = if lane == ScalarReadLane::ExactResidual { 32 } else { 0 };
        if contributor_limit != lane.contributor_limit() || request.residual_coverage_sha256.len() != residual_len {
            return Err("Scalar selection differs from the original locally qualified read profile".into());
        }
        let value = request.equals_i64.ok_or("Scalar query lacks its typed equality value")?;
        let accepted = request.accepted_snapshot.as_ref().ok_or("Missing original scalar accepted snapshot")?;
        let receipts = request.exact_read_receipts.as_ref().ok_or("Missing original scalar receipts")?;
        let selection = decode_index_members(task, accepted, receipts, request.field_id,
            &receipts.physical_projection, false, lane.provider(&accepted.dataset_uri)?)?;
        let owners = unsafe { std::slice::from_raw_parts_mut(owners, owner_count) };
        require_index_owners(owners, selection.objects.len() + 1)?;
        let reader = task.runtime.block_on(async {
            // Derive the exact official dependencies before entering any
            // data or index callback, just as the ordinary partition reader.
            let session = open_index_manifest(task, &selection, &mut owners[0], HashMap::new()).await?;
            let columns = selection.projection.iter().map(String::as_str).collect::<Vec<_>>();
            session.require_scalar_projection(&columns).map_err(|error| error.to_string())?;
            let plan = lane.plan(&session, selection.manifest.sha256, selection.field).await
                .map_err(|error| error.to_string())?;
            let same_contributors = match contributor_limit {
                None => plan.segment_uuid.as_bytes().as_slice() == request.segment_uuid.as_slice(),
                Some(_) => plan.scalar_contributor_uuids().map(|uuid| uuid.as_slice())
                    .eq(request.contributor_uuids.iter().map(Vec::as_slice)),
            };
            if plan.rows != request.physical_rows || plan.field_name != request.field_name
                || plan.residual_coverage_sha256().as_ref().map(|sha| sha.as_slice()).unwrap_or(&[])
                    != request.residual_coverage_sha256.as_slice()
                || !same_contributors || plan.objects.len() != selection.objects.len()
                || plan.objects.iter().zip(&selection.objects).any(|(need, original)| need.base.is_some()
                    || need.path != original.path || need.expected_bytes.is_some_and(|size| size != original.bytes))
            { return Err("Scalar selection differs from the original selected SDK requirements".into()); }
            let mut exact = HashMap::with_capacity(selection.objects.len());
            for (original, slot) in selection.objects.iter().zip(&mut owners[1..]) {
                let original = OriginalObject { path: original.path.clone(), version: original.version.clone(),
                    bytes: original.bytes, sha256: original.sha256 };
                let opened = open_owned(task, original, slot).await?;
                exact.insert((None, opened.location().clone()), opened);
            }
            let hydrated = session.hydrate_scalar_exact(&task.task, plan, exact)
                .map_err(|error| error.to_string())?;
            let selected = hydrated.indexed_i64_addresses(value).await.map_err(|error| error.to_string())?;
            let schema = selected.logical_projection_schema(&columns).map_err(|error| error.to_string())?;
            Ok::<_, String>(ScalarCursor { selected, schema, projection: selection.projection,
                offset: Some(0), progress: ReadProgress::default() })
        })?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(LanceCSelectedPartition { reader: SelectedReader::Scalar(reader),
            task: task.task.clone(), runtime: task.runtime.clone(), deadline: task.deadline })))
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_official_index_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
) -> *mut LanceCSelectedPartition {
    ffi(ptr::null_mut(), || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original official SDK task")?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES || owners.is_null()
            || owner_count == 0 || owner_count > MAX_PARTITION_REQUIREMENTS
        { return Err("Missing bounded original official selection".into()); }
        let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
        let request = LanceOfficialIndexReadSelection::decode(bytes)
            .map_err(|_| "Malformed canonical official selection")?;
        if request.encode_to_vec().as_slice() != bytes || request.physical_rows == 0
            || request.physical_rows > task.row_bound.min(MAX_INDEX_ROWS)
            || request.segment_uuid.len() != 16 || request.index_details_sha256.len() != 32
        { return Err("Invalid original official selection identity or row bound".into()); }
        let kind = decode_spec(request.spec.as_ref())?;
        let query = match request.query.and_then(|query| query.operation) {
            Some(Operation::Vector(vector)) => OfficialSearchQuery::VectorL2 {
                values: vector.values, k: vector.k as usize },
            Some(Operation::Text(text)) => OfficialSearchQuery::Bm25Match {
                text: text.text, limit: text.limit as usize },
            _ => return Err("Missing original typed official search operation".into()),
        };
        let accepted = request.accepted_snapshot.as_ref().ok_or("Missing original accepted official snapshot")?;
        let receipts = request.exact_read_receipts.as_ref().ok_or("Missing original official receipts")?;
        let selection = decode_index_members(task, accepted, receipts, request.field_id,
            &receipts.physical_projection, false, Provider::S3)?;
        let owners = unsafe { std::slice::from_raw_parts_mut(owners, owner_count) };
        require_index_owners(owners, selection.objects.len() + 1)?;
        let batch = task.runtime.block_on(async {
            let session = open_index_manifest(task, &selection, &mut owners[0], HashMap::new()).await?;
            let columns = selection.projection.iter().map(String::as_str).collect::<Vec<_>>();
            let plan = session.plan_official_search(selection.manifest.sha256, selection.field, kind)
                .await.map_err(|error| error.to_string())?;
            session.require_official_projection(&plan.field_name, &columns).map_err(|error| error.to_string())?;
            if plan.rows != request.physical_rows || plan.field_name != request.field_name
                || plan.segment_uuid.as_bytes().as_slice() != request.segment_uuid.as_slice()
                || plan.index_details_sha256.as_ref().map(|hash| hash.as_slice())
                    != Some(request.index_details_sha256.as_slice())
                || plan.objects.len() != selection.objects.len()
                || plan.objects.iter().zip(&selection.objects).any(|(need, original)| need.base.is_some()
                    || need.path != original.path || need.expected_bytes.is_some_and(|size| size != original.bytes))
            { return Err("Official selection differs from the original selected SDK requirements".into()); }
            let mut exact = HashMap::with_capacity(selection.objects.len());
            for (original, slot) in selection.objects.iter().zip(&mut owners[1..]) {
                let original = OriginalObject { path: original.path.clone(), version: original.version.clone(),
                    bytes: original.bytes, sha256: original.sha256 };
                let opened = open_owned(task, original, slot).await?;
                exact.insert((None, opened.location().clone()), opened);
            }
            let session = session.hydrate_index_exact(&task.task, &plan, exact)
                .map_err(|error| error.to_string())?;
            let result = session.query_official_search_projected(selection.manifest.sha256, selection.field,
                plan.segment_uuid, kind, &query, Some(&columns)).await.map_err(|error| error.to_string())?;
            Ok::<_, String>(result.batch)
        })?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(LanceCSelectedPartition {
            reader: SelectedReader::Official(OfficialCursor { batch, offset: 0, progress: ReadProgress::default() }),
            task: task.task.clone(), runtime: task.runtime.clone(), deadline: task.deadline,
        })))
    })
}

/// One manifest-only metadata command owns and joins its callback before
/// handing the original catalog the required member keys, never provider receipts.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_plan_scalar_index_read(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    plan_scalar_index_read(bytes, len, owner, out, ScalarReadLane::Single)
}

// Called only by the Native host after validating the Worker-local planning evidence.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_plan_exact_two_scalar_index_read(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    plan_scalar_index_read(bytes, len, owner, out, ScalarReadLane::ExactTwo)
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_plan_exact_three_scalar_index_read(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    plan_scalar_index_read(bytes, len, owner, out, ScalarReadLane::ExactThree)
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_plan_exact_residual_scalar_index_read(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    plan_scalar_index_read(bytes, len, owner, out, ScalarReadLane::ExactResidual)
}

fn plan_scalar_index_read(bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner,
    out: *mut LanceCBuffer, lane: ScalarReadLane,
) -> i32 {
    ffi(-1, || {
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES || owner.is_null() || out.is_null() {
            return Err("Missing bounded original scalar metadata request".into());
        }
        let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
        let request = LanceScalarIndexReadPlanRequest::decode(bytes).map_err(|_| "Malformed scalar metadata plan")?;
        if request.encode_to_vec().as_slice() != bytes || request.metadata_budget_bytes == 0
            || request.metadata_budget_bytes > METADATA_BUDGET
        { return Err("Invalid original scalar metadata plan bound".into()); }
        let contributor_limit = requested_scalar_limit(request.max_index_contributors, lane != ScalarReadLane::Single)?;
        if contributor_limit != lane.contributor_limit()
            || request.exact_residual != (lane == ScalarReadLane::ExactResidual)
        {
            return Err("Scalar plan differs from the original locally qualified read profile".into());
        }
        remaining_commit_time(request.deadline_epoch_ms)?;
        let task = LanceCSelectedReadTask { task: Arc::new(JoinedReadTask::default()), runtime: runtime()?,
            deadline: request.deadline_epoch_ms, row_bound: MAX_INDEX_ROWS,
            metadata_bytes: request.metadata_budget_bytes, decoded_bytes: MAX_DECODED_BYTES };
        let accepted = request.accepted_snapshot.as_ref().ok_or("Missing original scalar accepted snapshot")?;
        let receipts = request.manifest_only.as_ref().ok_or("Missing original manifest-only scalar receipts")?;
        let selection = decode_index_members(&task, accepted, receipts, request.field_id,
            &request.physical_projection, true, lane.provider(&accepted.dataset_uri)?)?;
        let owner = unsafe { &mut *owner };
        require_index_owners(std::slice::from_ref(owner), 1)?;
        let planned = task.runtime.block_on(async {
            let session = open_index_manifest(&task, &selection, owner, HashMap::new()).await?;
            let projection = selection.projection.iter().map(String::as_str).collect::<Vec<_>>();
            session.require_scalar_projection(&projection).map_err(|error| error.to_string())?;
            let plan = lane.plan(&session, selection.manifest.sha256, selection.field).await
                .map_err(|error| error.to_string())?;
            let (segment_uuid, contributor_uuids) = match contributor_limit {
                None => (plan.segment_uuid.as_bytes().to_vec(), Vec::new()),
                Some(_) => (Vec::new(), plan.scalar_contributor_uuids().map(|uuid| uuid.to_vec()).collect()),
            };
            let residual_coverage_sha256 = plan.residual_coverage_sha256()
                .map(|sha| sha.to_vec()).unwrap_or_default();
            let mut objects = Vec::with_capacity(plan.objects.len());
            for need in plan.objects {
                let path = need.path.as_ref().strip_prefix(selection.root.as_ref())
                    .and_then(|suffix| suffix.strip_prefix('/')).filter(|path| !path.is_empty())
                    .ok_or("Scalar required object leaves its original root")?;
                if need.base.is_some() || path == selection.accepted.manifest_relative_path {
                    return Err("Scalar plan object differs from its root-local selection".into());
                }
                objects.push(LancePartitionObjectRequirement { relative_path: path.to_owned(),
                    expected_size_bytes: need.expected_bytes });
            }
            Ok::<_, String>(LanceScalarIndexReadPlanResult { accepted_snapshot: Some(selection.accepted),
                field_id: Some(selection.field), segment_uuid, contributor_uuids,
                physical_rows: plan.rows, physical_projection: selection.projection, objects, sdk_joined: false,
                field_name: plan.field_name, residual_coverage_sha256 })
        });
        let joined = task.runtime.block_on(task.task.close()).map_err(|error| error.to_string());
        joined?;
        let mut planned = planned?;
        remaining_commit_time(task.deadline)?;
        planned.sdk_joined = true;
        let encoded = planned.encode_to_vec();
        if encoded.len() > MAX_PARTITION_WIRE_BYTES { return Err("Scalar metadata result exceeds its bound".into()); }
        unsafe { ptr::write(out, into_c_buffer(encoded)) };
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_plan_official_index_read(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES || owner.is_null() || out.is_null() {
            return Err("Missing bounded original official metadata request".into());
        }
        let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
        let request = LanceOfficialIndexReadPlanRequest::decode(bytes).map_err(|_| "Malformed official metadata plan")?;
        if request.encode_to_vec().as_slice() != bytes || request.metadata_budget_bytes == 0
            || request.metadata_budget_bytes > METADATA_BUDGET
        { return Err("Invalid original official metadata plan bound".into()); }
        let kind = decode_spec(request.spec.as_ref())?;
        remaining_commit_time(request.deadline_epoch_ms)?;
        let task = LanceCSelectedReadTask { task: Arc::new(JoinedReadTask::default()), runtime: runtime()?,
            deadline: request.deadline_epoch_ms, row_bound: MAX_INDEX_ROWS,
            metadata_bytes: request.metadata_budget_bytes, decoded_bytes: MAX_DECODED_BYTES };
        let accepted = request.accepted_snapshot.as_ref().ok_or("Missing original official accepted snapshot")?;
        let receipts = request.manifest_only.as_ref().ok_or("Missing original manifest-only official receipts")?;
        let selection = decode_index_members(&task, accepted, receipts, request.field_id,
            &request.physical_projection, true, Provider::S3)?;
        let owner = unsafe { &mut *owner };
        require_index_owners(std::slice::from_ref(owner), 1)?;
        let planned = task.runtime.block_on(async {
            let session = open_index_manifest(&task, &selection, owner, HashMap::new()).await?;
            let projection = selection.projection.iter().map(String::as_str).collect::<Vec<_>>();
            let plan = session.plan_official_search(selection.manifest.sha256, selection.field, kind)
                .await.map_err(|error| error.to_string())?;
            session.require_official_projection(&plan.field_name, &projection).map_err(|error| error.to_string())?;
            let mut objects = Vec::with_capacity(plan.objects.len());
            for need in plan.objects {
                let path = need.path.as_ref().strip_prefix(selection.root.as_ref())
                    .and_then(|suffix| suffix.strip_prefix('/')).filter(|path| !path.is_empty())
                    .ok_or("Official required object leaves its original root")?;
                if need.base.is_some() || path == selection.accepted.manifest_relative_path {
                    return Err("Official plan object differs from its root-local selection".into());
                }
                objects.push(LancePartitionObjectRequirement { relative_path: path.to_owned(),
                    expected_size_bytes: need.expected_bytes });
            }
            Ok::<_, String>(LanceOfficialIndexReadPlanResult { accepted_snapshot: Some(selection.accepted),
                field_id: Some(selection.field), segment_uuid: plan.segment_uuid.as_bytes().to_vec(),
                physical_rows: plan.rows, physical_projection: selection.projection, objects, sdk_joined: false,
                field_name: plan.field_name, spec: request.spec.clone(),
                index_details_sha256: plan.index_details_sha256.ok_or("Official index details missing")?.to_vec() })
        });
        let joined = task.runtime.block_on(task.task.close()).map_err(|error| error.to_string());
        joined?;
        let mut planned = planned?;
        remaining_commit_time(task.deadline)?;
        planned.sdk_joined = true;
        let encoded = planned.encode_to_vec();
        if encoded.len() > MAX_PARTITION_WIRE_BYTES { return Err("Official metadata result exceeds its bound".into()); }
        unsafe { ptr::write(out, into_c_buffer(encoded)) };
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_partition_schema(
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
pub(crate) unsafe extern "C" fn lance_ffi_selected_partition_project_struct_children(
    reader: *mut LanceCSelectedPartition, pairs: *const [u32; 2], count: usize,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_mut() }.ok_or("Missing selected partition cursor")?;
        remaining_commit_time(reader.deadline)?;
        reader.task.require_active().map_err(|error| error.to_string())?;
        let SelectedReader::Partition(partition) = &mut reader.reader else {
            return Err("STRUCT pruning requires an ordinary selected partition".into());
        };
        if pairs.is_null() || count == 0 || count > MAX_FIELDS {
            return Err("Missing or oversized STRUCT projection".into());
        }
        partition.project_struct_children(unsafe { std::slice::from_raw_parts(pairs, count) })
            .map_err(|error| error.to_string())?;
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_partition_next(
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
pub(crate) unsafe extern "C" fn lance_ffi_selected_partition_close(reader: *mut LanceCSelectedPartition) {
    ffi((), || {
        if !reader.is_null() { drop(unsafe { Box::from_raw(reader) }); }
        Ok(())
    })
}

#[cfg(all(test, feature = "schema-fixtures"))]
#[path = "../../sdk-tests/modern-catalog/src/selected_partition_ffi_tests.rs"]
pub(crate) mod tests;

#[path = "realtime/history.rs"]
mod realtime_history_read;
#[cfg(test)]
pub(crate) use realtime_history_read::realtime_merge::fixture_ffi;

#[cfg(all(test, feature = "official-candidate"))]
#[path = "../../sdk-tests/modern-catalog/src/selected_struct_children.rs"]
mod selected_struct_children;
