//! The existing joined selected-read task lends its physical contexts to the
//! exact immutable MemWAL history planner/reader. No StorageContext, writer,
//! provider discovery, or arbitrary Arrow output bytes cross this ABI.
use super::*;
use std::io::Cursor;
use arrow_array::{Array, Int32Array, StringArray};
use arrow_ipc::reader::StreamReader;
use futures::TryStreamExt;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, Checksum, LanceReadObjectReceipt, LanceRealtimeHistoryObserveRequest,
        LanceRealtimeHistoryObserveResult, LanceRealtimeHistoryPhysicalMember,
        LanceRealtimeHistoryReadSelection, LanceRealtimeHistoryRequirement,
        LanceRealtimeHistoryStageSelection,
    },
    modern_read::realtime_event_history::{RetainedEventObject, RetainedEventReadGrant},
    realtime_event_memwal::{OriginalFragmentExtent, RetainedEventCursor},
};

#[path = "realtime_merge_ffi.rs"]
pub(super) mod realtime_merge;

const MAX_STAGE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_EVENT_ROWS: u64 = 10_000;

struct OriginalHistory {
    root: Path,
    accepted: AcceptedSourceSnapshotRef,
    manifest: OriginalObject,
    fragment: OriginalObject,
    members: Vec<(OriginalObject, bool)>,
    grant: RetainedEventReadGrant,
    original: LanceRealtimeHistoryStageSelection,
}

fn require_named(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 1024
}

fn decode_history(task: &LanceCSelectedReadTask, stage: &LanceRealtimeHistoryStageSelection,
    manifest: &LanceReadObjectReceipt, members: &[LanceRealtimeHistoryPhysicalMember],
    bytes: u64) -> Result<OriginalHistory> {
    let accepted = stage.accepted_base.as_ref().ok_or("Missing original retained event base")?;
    let root = exact_managed_root(accepted)?;
    if !accepted.dataset_uri.starts_with("s3://") || !matches!(accepted.version, 2 | 3)
        || stage.commit_fingerprint.len() != 32 || stage.stage_sha256.len() != 32
        || stage.shard_id.len() != 16 || stage.shard_version == 0 || stage.writer_epoch == 0
        || !require_named(&stage.event_store_incarnation) || !require_named(&stage.source_provider)
        || !require_named(&stage.source_incarnation) || !require_named(&stage.topic)
        || stage.partition < 0 || stage.first_offset < 0
        || stage.last_offset_exclusive <= stage.first_offset || stage.rows == 0
        || stage.rows > task.row_bound.min(MAX_EVENT_ROWS) || members.len() + 2 > MAX_PARTITION_REQUIREMENTS
        || accepted.size_bytes > task.metadata_bytes || bytes == 0 {
        return Err("Retained event stage differs from its original bounded read task".into());
    }
    let scope = accepted.exact_revision_scope_sha256.as_slice();
    let base = original_object(&root, scope, manifest)?;
    require_original_manifest(accepted, manifest, &base)?;
    let original = stage.staged_fragment.as_ref().ok_or("Missing original staged event receipt")?;
    let fragment = original_object(&root, scope, original)?;
    let sha = fragment.sha256.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    if !original.relative_path.starts_with("_pangrova/realtime-staging/")
        || !original.relative_path.ends_with(&format!("/fragment-{sha}.arrow"))
        || fragment.bytes == 0 || fragment.bytes > MAX_STAGE_BYTES
        || fragment.bytes > task.decoded_bytes as u64 || fragment.bytes > bytes
        || fragment.path == base.path {
        return Err("Retained event original staged fragment differs from its receipt".into());
    }
    let mut previous: Option<&str> = None;
    let mut path_bytes = 0usize;
    let mut objects = Vec::with_capacity(members.len());
    for member in members {
        let receipt = member.receipt.as_ref().ok_or("Missing retained physical member")?;
        path_bytes = path_bytes.checked_add(receipt.relative_path.len())
            .filter(|size| *size <= MAX_PATH_BYTES).ok_or("Retained event path metadata exceeds its bound")?;
        if previous.is_some_and(|path| path >= receipt.relative_path.as_str()) {
            return Err("Retained event physical cohort must be unique and canonically ordered".into());
        }
        let object = original_object(&root, scope, receipt)?;
        if object.path == base.path || object.path == fragment.path || object.bytes == 0 {
            return Err("Retained event physical cohort repeats its original metadata or stage".into());
        }
        previous = Some(&receipt.relative_path);
        objects.push((object, member.format_metadata));
    }
    let grant = RetainedEventReadGrant {
        directory: stage.event_store_incarnation.clone(),
        shard: Uuid::from_slice(&stage.shard_id).map_err(|error| error.to_string())?,
        shard_version: stage.shard_version, writer_epoch: stage.writer_epoch,
        extent: OriginalFragmentExtent {
            rows: stage.rows as usize, first_offset: stage.first_offset,
            last_offset_exclusive: stage.last_offset_exclusive,
        },
        read_bytes: bytes, decoded_bytes: task.decoded_bytes,
    };
    Ok(OriginalHistory { root, accepted: accepted.clone(), manifest: base,
        fragment, members: objects, grant, original: stage.clone() })
}

fn cohort_digest(accepted: &AcceptedSourceSnapshotRef, members: &[LanceRealtimeHistoryPhysicalMember])
    -> Result<[u8; 32]> {
    let objects = members.iter().map(|member| member.receipt.clone()
        .ok_or("Missing retained physical member")).collect::<std::result::Result<Vec<_>, _>>()?;
    membership_digest(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256, &objects)
}

fn checksum(digest: [u8; 32]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() }
}

struct OpenHistory {
    session: Arc<SnapshotReadSession>,
    fragment: ExactObject,
    fragment_sha256: [u8; 32],
    physical: HashMap<Path, RetainedEventObject>,
    original: LanceRealtimeHistoryStageSelection,
    grant: RetainedEventReadGrant,
    root: Path,
}

async fn open_history(task: &LanceCSelectedReadTask, selection: OriginalHistory,
    owners: &mut [LanceCJoinedReadOwner]) -> Result<OpenHistory> {
    let OriginalHistory { root, accepted, manifest, fragment, members, grant, original } = selection;
    let manifest_sha256 = manifest.sha256;
    let manifest = open_owned(task, manifest, &mut owners[0]).await?;
    let session = SnapshotReadSession::open_joined(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 {
            id: accepted.membership_id, schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
        },
        version: accepted.version, manifest_sha256, manifest, dataset_root: root.clone(),
        bases: HashMap::new(), objects: HashMap::new(),
    }, &task.task, task.row_bound, task.metadata_bytes, task.decoded_bytes)
        .await.map_err(|error| error.to_string())?;
    let fragment_sha256 = fragment.sha256;
    let fragment = open_owned(task, fragment, &mut owners[1]).await?;
    let mut physical = HashMap::with_capacity(members.len());
    for ((original, metadata), slot) in members.into_iter().zip(&mut owners[2..]) {
        let content_sha256 = original.sha256;
        let object = open_owned(task, original, slot).await?;
        physical.insert(object.location().clone(), RetainedEventObject { object, content_sha256, metadata });
    }
    Ok(OpenHistory { session, fragment, fragment_sha256, physical, original, grant, root })
}

fn require_source_positions(batch: &RecordBatch, stage: &LanceRealtimeHistoryStageSelection) -> Result<()> {
    for (name, expected) in [("source_provider", stage.source_provider.as_str()),
        ("source_incarnation", stage.source_incarnation.as_str()), ("topic", stage.topic.as_str())] {
        let values = batch.column_by_name(name).and_then(|value| value.as_any().downcast_ref::<StringArray>())
            .ok_or("Retained event stage lacks its typed source identity")?;
        if values.iter().any(|value| value != Some(expected)) {
            return Err("Retained event stage does not match its original source selection".into());
        }
    }
    let values = batch.column_by_name("partition")
        .and_then(|value| value.as_any().downcast_ref::<Int32Array>())
        .ok_or("Retained event stage lacks its original partition")?;
    if values.iter().any(|value| value != Some(stage.partition)) {
        return Err("Retained event stage partition differs from its original selection".into());
    }
    Ok(())
}

async fn read_stage(history: &OpenHistory) -> Result<RecordBatch> {
    let size = usize::try_from(history.fragment.size()).map_err(|error| error.to_string())?;
    if size == 0 || size > history.grant.decoded_bytes {
        return Err("Retained event stage exceeds its original read memory grant".into());
    }
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(size).map_err(|error| error.to_string())?;
    let mut digest = Sha256::new();
    let mut stream = history.fragment.stream_range(0..size as u64, JOINED_RANGE_BYTES)
        .await.map_err(|error| error.to_string())?;
    while let Some(chunk) = stream.try_next().await.map_err(|error| error.to_string())? {
        if bytes.len().checked_add(chunk.len()).is_none_or(|count| count > size) {
            return Err("Retained event staged payload exceeds its exact receipt".into());
        }
        digest.update(&chunk);
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != size || <[u8; 32]>::from(digest.finalize()) != history.fragment_sha256 {
        return Err("Retained event staged payload differs from its original byte digest".into());
    }
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|error| error.to_string())?;
    let batch = reader.next().transpose().map_err(|error| error.to_string())?
        .ok_or("Retained staged event proof is empty")?;
    if batch.num_rows() != history.grant.extent.rows || reader.next().is_some()
        || batch.get_array_memory_size().checked_add(size).is_none_or(|bytes| bytes > history.grant.decoded_bytes) {
        return Err("Retained original stage is not one complete bounded Arrow batch".into());
    }
    require_source_positions(&batch, &history.original)?;
    Ok(batch)
}

fn relative(root: &Path, path: &Path) -> Result<String> {
    path.as_ref().strip_prefix(root.as_ref()).and_then(|suffix| suffix.strip_prefix('/'))
        .filter(|value| !value.is_empty()).map(str::to_owned)
        .ok_or("Official retained event dependency lies outside its original root".into())
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_realtime_history_observe(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original retained read task")?;
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES || output.is_null()
            || owners.is_null() || owner_count < 2 || owner_count > MAX_PARTITION_REQUIREMENTS {
            return Err("Missing bounded retained history observation envelope".into());
        }
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        unsafe { output.write(LanceCBuffer::empty()); }
        let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
        let request = LanceRealtimeHistoryObserveRequest::decode(bytes)
            .map_err(|_| "Malformed retained history observation")?;
        if request.encode_to_vec().as_slice() != bytes || request.deadline_epoch_ms != task.deadline
            || request.retention_until_epoch_ms < task.deadline
            || request.metadata_bytes != task.metadata_bytes
            || request.native_memory_bytes != task.decoded_bytes as u64 {
            return Err("Retained history observation differs from its original task bounds".into());
        }
        let stage = request.stage.as_ref().ok_or("Missing original stage selection")?;
        let manifest = request.manifest.as_ref().ok_or("Missing original accepted metadata receipt")?;
        let selected = decode_history(task, stage, manifest, &request.observed_members, request.physical_read_bytes)?;
        let owners = unsafe { std::slice::from_raw_parts_mut(owners, owner_count) };
        require_index_owners(owners, selected.members.len() + 2)?;
        let result = task.runtime.block_on(async {
            let history = open_history(task, selected, owners).await?;
            let requirements = history.session.plan_realtime_event_history(&task.task, history.physical.clone(),
                &history.grant).await.map_err(|error| error.to_string())?;
            let mut result = LanceRealtimeHistoryObserveResult {
                request_sha256: Sha256::digest(bytes).to_vec(), ..Default::default()
            };
            for need in requirements {
                result.requirements.push(LanceRealtimeHistoryRequirement {
                    relative_path: relative(&history.root, &need.path)?,
                    alternate_relative_path: need.alternate.as_ref().map(|path| relative(&history.root, path)).transpose()?,
                    expected_bytes: need.expected_bytes, format_metadata: need.metadata,
                });
            }
            if result.requirements.is_empty() {
                // Do not freeze a provider vector based only on locator metadata.
                // Independently compare its actual official SDK rows against the complete stage.
                let expected = read_stage(&history).await?;
                let mut matched = 0usize;
                let mut sink = |batch: &RecordBatch| {
                    matched += batch.num_rows();
                    Ok(())
                };
                let proof = history.session.stream_realtime_event_history(&task.task,
                    history.physical, &history.grant, expected, &mut sink)
                    .await.map_err(|error| error.to_string())?;
                if proof.matched_rows != history.grant.extent.rows || matched != proof.matched_rows
                    || proof.shard_version != history.grant.shard_version
                    || proof.writer_epoch != history.grant.writer_epoch {
                    return Err("Retained history lacks its complete independent typed row proof".into());
                }
                result.complete = true;
                result.members = request.observed_members.clone();
                let accepted = stage.accepted_base.as_ref().ok_or("Missing original base")?;
                result.physical_cohort_sha256 = Some(checksum(cohort_digest(accepted, &result.members)?));
            }
            Ok::<_, String>(result)
        })?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        unsafe { output.write(into_c_buffer(result.encode_to_vec())); }
        Ok(0)
    })
}

pub(super) struct HistoryCursor {
    original: RetainedEventCursor,
    columns: Vec<usize>,
    schema: SchemaRef,
    progress: ReadProgress,
}

impl HistoryCursor {
    pub(super) fn schema(&self) -> SchemaRef { self.schema.clone() }

    pub(super) async fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        let Some(limit) = self.progress.begin(max_rows, 128)? else { return Ok(None); };
        let Some(actual) = self.original.next(limit).await.map_err(|error| error.to_string())?
            else { self.progress.exhausted(); return Ok(None); };
        let batch = actual.project(&self.columns).map_err(|error| error.to_string())?;
        Ok(Some(self.progress.emit(batch)?))
    }
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_selected_realtime_history_open(
    task: *mut LanceCSelectedReadTask, bytes: *const u8, len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize, read_bytes: u64)
    -> *mut LanceCSelectedPartition {
    ffi(ptr::null_mut(), || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original retained read task")?;
        if bytes.is_null() || len == 0 || len > MAX_PARTITION_WIRE_BYTES
            || owners.is_null() || owner_count < 2 || owner_count > MAX_PARTITION_REQUIREMENTS {
            return Err("Missing bounded retained history read envelope".into());
        }
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        let bytes = unsafe { std::slice::from_raw_parts(bytes, len) };
        let request = LanceRealtimeHistoryReadSelection::decode(bytes)
            .map_err(|_| "Malformed original retained history selection")?;
        if request.encode_to_vec().as_slice() != bytes
            || request.immutable_retention_until_epoch_ms < task.deadline {
            return Err("Retained history selection lacks canonical original retention evidence".into());
        }
        require_projection(&request.physical_projection)?;
        let stage = request.stage.as_ref().ok_or("Missing original stage selection")?;
        let manifest = request.manifest.as_ref().ok_or("Missing original accepted metadata receipt")?;
        let selected = decode_history(task, stage, manifest, &request.members, read_bytes)?;
        if cohort_digest(&selected.accepted, &request.members)? != digest32(request.physical_cohort_sha256.as_ref())? {
            return Err("Retained event selection differs from its exact physical cohort".into());
        }
        let owners = unsafe { std::slice::from_raw_parts_mut(owners, owner_count) };
        require_index_owners(owners, selected.members.len() + 2)?;
        let cursor = task.runtime.block_on(async {
            let history = open_history(task, selected, owners).await?;
            let expected = read_stage(&history).await?;
            let original = history.session.open_realtime_event_history_cursor(&task.task,
                history.physical, &history.grant, expected).await.map_err(|error| error.to_string())?;
            let full = original.schema();
            let columns = request.physical_projection.iter().map(|name| full.index_of(name))
                .collect::<std::result::Result<Vec<_>, _>>().map_err(|error| error.to_string())?;
            let schema = Arc::new(full.project(&columns).map_err(|error| error.to_string())?);
            Ok::<_, String>(HistoryCursor { original, columns, schema, progress: ReadProgress::default() })
        })?;
        remaining_commit_time(task.deadline)?;
        task.task.require_active().map_err(|error| error.to_string())?;
        Ok(Box::into_raw(Box::new(LanceCSelectedPartition {
            reader: SelectedReader::RealtimeHistory(cursor), task: task.task.clone(),
            runtime: task.runtime.clone(), deadline: task.deadline,
        })))
    })
}
