//! Private original whole-source ordinary maintenance role of the single
//! official SDK cohort. Source owners and resource/attempt authority remain
//! with the governing Worker. No provider publication or task drain receipt.
use std::{collections::{HashMap, HashSet}, ffi::{c_char, CStr}, ptr, sync::Arc};
use futures::TryStreamExt;
use lance::dataset::optimize::{CompactionMode, CompactionOptions, CompactionScope, SourceBudgetMode};
use lance_file::version::LanceFileVersion;
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;
use crate::{
    canonical::pangrova::protocol::v2::{exact_object_revision_ref::Provider,
        AcceptedSourceSnapshotRef, LanceReadObjectReceipt},
    storage::exact_object::{ExactObject, MetadataReadBudget},
    storage::joined_owner::{native_owner::{take_joined_source, LanceCJoinedReadOwner}, JoinedReadTask, JOINED_RANGE_BYTES},
    table::managed_reference::{exact_digest32, exact_managed_oss_root, exact_managed_root, original_managed_object_for,
        require_original_manifest,
        remaining_commit_time, lance_object_membership_digest, OriginalManagedObject},
    table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES, MAX_PARTITION_REQUIREMENTS,
        indexed_compaction::PrivateBTreeRemapStage,
        ordinary_compaction::{ObservedOrdinaryCompaction, OrdinaryCompactionPlan, OrdinaryRewriteReceipt,
            OrdinaryRewriteStage,
            ReopenedOrdinaryRewriteStage, ordinary_rewrite_result_relative}},
    ffi::reader::{ffi, runtime},
    write::snapshot_change::FrozenSnapshotCandidate,
    read::physical_file::METADATA_BUDGET,
    read::row_lineage::MAX_PARTITION_ROWS,
};

type Result<T> = std::result::Result<T, String>;
const MAX_SOURCE_WIRE: usize = 2 * 1024 * 1024;
const MAX_PATH: usize = 2048;
const OUTPUT_CHUNK: usize = 64 * 1024;
// V306 bounds each object independently and the combined pair by the original grant.
const FINAL_METADATA_OBJECT_BYTES: u64 = 8 * 1024 * 1024;
const FINAL_METADATA_BYTES: u64 = 2 * FINAL_METADATA_OBJECT_BYTES;

#[repr(C)]
pub(crate) struct LanceCRewriteBytes { pub(crate) data: *const u8, pub(crate) len: usize }

/// Protocol profile is frozen by original maintenance planning and issued
/// unchanged to the Worker. Fixed properties are pinned to SDK15 ordinary V2.0.
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct LanceCOrdinaryRewriteProfile {
    pub(crate) target_rows: u64,
    pub(crate) rows_per_group: u64,
    pub(crate) max_file_bytes: u64,
    pub(crate) min_file_bytes: u64,
    pub(crate) batch_rows: u64,
    pub(crate) io_buffer_bytes: u64,
    pub(crate) data_cache_bytes: u64,
    pub(crate) max_source_fragments: u64,
    pub(crate) max_source_rows: u64,
    pub(crate) max_source_bytes: u64,
    pub(crate) deletion_threshold_bits: u32,
}
impl LanceCOrdinaryRewriteProfile {
    fn sdk(self) -> Result<CompactionOptions> {
        let size = |value| usize::try_from(value).map_err(|_| "Original rewrite profile exceeds platform extent");
        let threshold = f32::from_bits(self.deletion_threshold_bits);
        if !threshold.is_finite() || self.min_file_bytes > self.max_file_bytes {
            return Err("Invalid original ordinary rewrite options profile".into());
        }
        Ok(CompactionOptions {
            scope: CompactionScope::RewriteFragments, compaction_mode: Some(CompactionMode::Reencode),
            target_rows_per_fragment: size(self.target_rows)?, max_rows_per_group: size(self.rows_per_group)?,
            max_bytes_per_file: Some(size(self.max_file_bytes)?),
            min_bytes_per_file: if self.min_file_bytes == 0 { None } else { Some(size(self.min_file_bytes)?) },
            materialize_deletions: true, materialize_deletions_threshold: threshold, num_threads: Some(1),
            batch_size: Some(size(self.batch_rows)?), io_buffer_size: Some(self.io_buffer_bytes),
            data_cache_bytes: Some(self.data_cache_bytes), max_source_fragments: Some(size(self.max_source_fragments)?),
            max_source_rows: Some(size(self.max_source_rows)?), max_source_bytes: Some(self.max_source_bytes),
            source_budget_mode: SourceBudgetMode::Hard, data_storage_version: Some(LanceFileVersion::V2_0),
            ..Default::default()
        })
    }
}

/// Evidence bound by the governing recorded planning command, not an execution or publication grant.
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct LanceCRecordedBTreeSource {
    pub(crate) roster_version: u8,
    pub(crate) roster_count: u8,
    pub(crate) contributor_uuid: [u8; 16],
    pub(crate) field_id: i32,
    pub(crate) membership_sha256: [u8; 32],
}

impl LanceCRecordedBTreeSource {
    fn require_membership(&self, accepted: &AcceptedSourceSnapshotRef,
            source_members: &[LanceReadObjectReceipt]) -> Result<uuid::Uuid> {
        let contributor = uuid::Uuid::from_bytes(self.contributor_uuid);
        if self.roster_version != 1 || self.roster_count != 1 || contributor.is_nil() || self.field_id < 0 {
            return Err("A recorded BTree planner requires its original contributor and stable field".into());
        }
        // One logical BTree may have three independently retained physical segments.
        // The anchor is the lexicographically first UUID; the digest binds every path and version.
        let mut segments = std::collections::BTreeSet::new();
        let mut index_members = Vec::new();
        let mut bytes = 0u64;
        for member in source_members {
            if !member.relative_path.starts_with("_indices/") { continue; }
            let (id, name) = member.relative_path["_indices/".len()..].split_once('/')
                .ok_or("Recorded BTree source lacks an SDK segment path")?;
            let segment = uuid::Uuid::parse_str(id).map_err(|_| "Invalid BTree segment UUID")?;
            if segment.is_nil() || segment.hyphenated().to_string() != id
                || name.contains('/') || !name.ends_with(".lance")
            {
                return Err("Recorded BTree source contains an unsupported member".into());
            }
            segments.insert(segment);
            let revision = member.revision.as_ref().ok_or("Missing original BTree version")?;
            let extent = revision.size_bytes.ok_or("Missing original BTree version extent")?;
            bytes = bytes.checked_add(extent).ok_or("Recorded BTree source extent overflow")?;
            if extent == 0 || bytes > 64 * 1024 * 1024 || index_members.len() == 64 {
                return Err("Recorded BTree source exceeds its index grant".into());
            }
            index_members.push(member.clone());
        }
        if !matches!(segments.len(), 1 | 3) || segments.first() != Some(&contributor)
            || lance_object_membership_digest(
                &accepted.dataset_uri, &accepted.exact_revision_scope_sha256, &index_members)? != self.membership_sha256 {
            return Err("Recorded BTree source differs from its original versioned member roster".into());
        }
        Ok(contributor)
    }
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryRewriteSummary {
    pub(crate) plan_sha256: [u8; 32],
    pub(crate) groups: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LanceCOrdinaryRewriteGroup {
    pub(crate) plan_sha256: [u8; 32], pub(crate) sdk_task_sha256: [u8; 32],
    pub(crate) input_inventory_sha256: [u8; 32], pub(crate) ordinal: u64,
    pub(crate) input_files: u64, pub(crate) input_bytes: u64, pub(crate) physical_rows: u64,
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryRewriteOutput {
    pub(crate) path_len: usize, pub(crate) path: [u8; MAX_PATH],
    pub(crate) bytes: u64, pub(crate) sha256: [u8; 32],
}

struct ClosedStage { stage: OrdinaryRewriteStage, result: Option<(Vec<u8>, [u8; 32])> }

struct FinalReadback {
    stages: Vec<ReopenedOrdinaryRewriteStage>,
    attempts: HashSet<uuid::Uuid>,
    metadata: MetadataReadBudget,
    failed: bool,
    indexed: bool,
    remap: Option<PrivateBTreeRemapStage>,
    candidate: Option<FrozenSnapshotCandidate>,
    observation: Option<ObservedOrdinaryCompaction>,
}

struct OriginalReadRoute {
    root: object_store::path::Path,
    scope: Vec<u8>,
    provider: Provider,
}

pub(crate) struct LanceCOrdinaryRewriteTask {
    source: Arc<SnapshotReadSession>, plan: OrdinaryCompactionPlan,
    joined: Arc<JoinedReadTask>, runtime: Arc<Runtime>, deadline: u64,
    metadata_bytes: u64, stage: Option<ClosedStage>,
    route: OriginalReadRoute, readback: Option<FinalReadback>,
}
impl LanceCOrdinaryRewriteTask {
    fn active(&self) -> Result<()> {
        remaining_commit_time(self.deadline)?;
        self.joined.require_active().map_err(|error| error.to_string())
    }
    fn group(&self, ordinal: usize) -> Result<LanceCOrdinaryRewriteGroup> {
        let descriptor = self.plan.descriptor();
        let group = descriptor.groups.get(ordinal).ok_or("Absent original ordinary group")?;
        Ok(LanceCOrdinaryRewriteGroup { plan_sha256: descriptor.plan_sha256,
            sdk_task_sha256: group.sdk_task_sha256, input_inventory_sha256: group.input_inventory_sha256,
            ordinal: group.ordinal, input_files: group.input_files, input_bytes: group.input_bytes,
            physical_rows: group.physical_rows })
    }
}

unsafe fn decode<T: Message + Default>(bytes: &LanceCRewriteBytes) -> Result<T> {
    if bytes.data.is_null() || bytes.len == 0 || bytes.len > MAX_SOURCE_WIRE {
        return Err("Missing bounded original rewrite source descriptor".into());
    }
    let wire = unsafe { std::slice::from_raw_parts(bytes.data, bytes.len) };
    let value = T::decode(wire).map_err(|error| error.to_string())?;
    if value.encode_to_vec().as_slice() != wire { return Err("Noncanonical original rewrite source descriptor".into()); }
    Ok(value)
}
async fn open_object(joined: &Arc<JoinedReadTask>, original: OriginalManagedObject,
        owner: &mut LanceCJoinedReadOwner) -> Result<ExactObject> {
    let source = unsafe { take_joined_source(joined.clone(), owner.take_slot(), original.path,
        original.version, original.bytes) }.map_err(|error| error.to_string())?;
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_open(
    accepted: *const LanceCRewriteBytes, receipts: *const LanceCRewriteBytes, count: usize,
    complete_digest: *const u8, owners: *mut LanceCJoinedReadOwner,
    profile: *const LanceCOrdinaryRewriteProfile, deadline: u64, row_bound: u64,
    metadata_bytes: u64, decoded_bytes: u64,
) -> *mut LanceCOrdinaryRewriteTask {
    unsafe { open_ordinary_rewrite(Provider::S3, accepted, receipts, count, complete_digest, owners,
        profile, deadline, row_bound, metadata_bytes, decoded_bytes, None) }
}

/// Only the qualified original S3 BTree planner can consume this recorded evidence.
/// The returned handle exposes the same plan facts and close, not ordinary staging or finalization.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_recorded_btree_plan_open(
    accepted: *const LanceCRewriteBytes, receipts: *const LanceCRewriteBytes, count: usize,
    complete_digest: *const u8, owners: *mut LanceCJoinedReadOwner,
    profile: *const LanceCOrdinaryRewriteProfile, deadline: u64, row_bound: u64,
    metadata_bytes: u64, decoded_bytes: u64, original: *const LanceCRecordedBTreeSource,
) -> *mut LanceCOrdinaryRewriteTask {
    let Some(original) = (unsafe { original.as_ref() }).copied() else {
        return ffi(ptr::null_mut(), || Err("Missing original recorded BTree planning evidence".into()));
    };
    unsafe { open_ordinary_rewrite(Provider::S3, accepted, receipts, count, complete_digest, owners,
        profile, deadline, row_bound, metadata_bytes, decoded_bytes, Some(original)) }
}

/// A separate original OSS source ABI. The Worker still owns planning/attempt admission and every
/// joined callback; this neither installs a role nor writes or publishes provider objects.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_oss_rewrite_open(
    accepted: *const LanceCRewriteBytes, receipts: *const LanceCRewriteBytes, count: usize,
    complete_digest: *const u8, owners: *mut LanceCJoinedReadOwner,
    profile: *const LanceCOrdinaryRewriteProfile, deadline: u64, row_bound: u64,
    metadata_bytes: u64, decoded_bytes: u64,
) -> *mut LanceCOrdinaryRewriteTask {
    unsafe { open_ordinary_rewrite(Provider::Oss, accepted, receipts, count, complete_digest, owners,
        profile, deadline, row_bound, metadata_bytes, decoded_bytes, None) }
}

unsafe fn open_ordinary_rewrite(
    provider: Provider, accepted: *const LanceCRewriteBytes, receipts: *const LanceCRewriteBytes, count: usize,
    complete_digest: *const u8, owners: *mut LanceCJoinedReadOwner,
    profile: *const LanceCOrdinaryRewriteProfile, deadline: u64, row_bound: u64,
    metadata_bytes: u64, decoded_bytes: u64, btree: Option<LanceCRecordedBTreeSource>,
) -> *mut LanceCOrdinaryRewriteTask {
    ffi(ptr::null_mut(), || {
        remaining_commit_time(deadline)?;
        if receipts.is_null() || owners.is_null() || complete_digest.is_null() || count < 2
            || count > MAX_PARTITION_REQUIREMENTS + 1 || row_bound == 0 || row_bound > MAX_PARTITION_ROWS
            || metadata_bytes == 0 || metadata_bytes > METADATA_BUDGET || decoded_bytes == 0
            || decoded_bytes > MAX_DECODED_BYTES as u64 {
            return Err("Invalid original bounded ordinary rewrite cohort".into());
        }
        let profile = *unsafe { profile.as_ref() }.ok_or("Missing original rewrite profile")?;
        let options = profile.sdk()?;
        let accepted: AcceptedSourceSnapshotRef = unsafe { decode(accepted.as_ref().ok_or("Missing original accepted source")?) }?;
        let wire = unsafe { std::slice::from_raw_parts(receipts, count) };
        let total = wire.iter().try_fold(0usize, |sum, item| sum.checked_add(item.len)).ok_or("Source descriptor length overflow")?;
        if total > MAX_SOURCE_WIRE || total as u64 > metadata_bytes { return Err("Original source descriptors exceed their bound".into()); }
        let receipts = wire.iter().map(|item| unsafe { decode::<LanceReadObjectReceipt>(item) }).collect::<Result<Vec<_>>>()?;
        let root = match provider {
            Provider::S3 => exact_managed_root(&accepted)?,
            Provider::Oss => {
                if accepted.naming_scheme != "V2" || !accepted.catalog.as_ref().is_some_and(|catalog|
                    catalog.catalog_revision == accepted.accepted_origin_catalog_revision) {
                    return Err("Original OSS rewrite requires its original catalog revision and V2 manifest".into());
                }
                exact_managed_oss_root(&accepted)?
            },
            _ => return Err("Original rewrite requires an admitted immutable remote provider".into()),
        };
        let scope = &accepted.exact_revision_scope_sha256;
        let route = OriginalReadRoute { root: root.clone(), scope: scope.clone(), provider };
        let manifest = original_managed_object_for(&root, scope, &receipts[0], provider)?;
        require_original_manifest(&accepted, &receipts[0], &manifest)?;
        let expected = unsafe { std::slice::from_raw_parts(complete_digest, 32) };
        if accepted.size_bytes > metadata_bytes || receipts[1..].windows(2).any(|pair| pair[0].relative_path >= pair[1].relative_path)
            || lance_object_membership_digest(&accepted.dataset_uri, scope, &receipts[1..])?.as_slice() != expected {
            return Err("Ordinary rewrite requires the complete original ordered source receipt inventory".into());
        }
        let indexed = btree.map(|proof| -> Result<_> {
            if provider != Provider::S3 { return Err("Recorded BTree requires the original S3 cohort".into()); }
            Ok((proof.require_membership(&accepted, &receipts[1..])?, proof.field_id))
        }).transpose()?;
        let owned = receipts[1..].iter().map(|receipt|
            original_managed_object_for(&root, scope, receipt, provider)).collect::<Result<Vec<_>>>()?;
        if owned.iter().any(|object| object.path == manifest.path) { return Err("Original data repeats accepted manifest".into()); }
        let slots = unsafe { std::slice::from_raw_parts_mut(owners, count) };
        let mut contexts = HashSet::new();
        if slots.iter().any(|slot| slot.owner.is_null() || !contexts.insert(slot.owner) || slot.stat.is_none()
            || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
            return Err("Original ordinary rewrite requires complete distinct joined owners".into());
        }
        let runtime = runtime()?;
        let joined = Arc::new(JoinedReadTask::default());
        let result: Result<(Arc<SnapshotReadSession>, OrdinaryCompactionPlan)> = runtime.block_on(async {
            let manifest = open_object(&joined, manifest, &mut slots[0]).await?;
            let mut objects = HashMap::new();
            for (original, slot) in owned.into_iter().zip(slots[1..].iter_mut()) {
                let object = open_object(&joined, original, slot).await?;
                objects.insert((None, object.location().clone()), object);
            }
            let source = SnapshotReadSession::open_joined(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: accepted.membership_id,
                    schema_sha256: exact_digest32(accepted.physical_schema_sha256.as_ref())? },
                version: accepted.version, manifest_sha256: exact_digest32(accepted.manifest_sha256.as_ref())?,
                manifest, dataset_root: root, bases: HashMap::new(), objects,
            }, &joined, row_bound, metadata_bytes, decoded_bytes as usize).await.map_err(|error| error.to_string())?;
            let plan = match indexed {
                Some((contributor, field)) => source.plan_recorded_btree_compaction(&options, contributor, field).await,
                None => source.plan_ordinary_compaction(&options).await,
            }.map_err(|error| error.to_string())?;
            remaining_commit_time(deadline)?;
            Ok((source, plan))
        });
        let (source, plan) = match result {
            Ok(result) => result,
            Err(error) => { runtime.block_on(joined.close()).map_err(|error| error.to_string())?; return Err(error); }
        };
        Ok(Box::into_raw(Box::new(LanceCOrdinaryRewriteTask { source, plan, joined, runtime, deadline,
            metadata_bytes, stage: None, route, readback: None })))
    })
}

/// Actual pinned SDK plan digest is available even when no group needs a rewrite.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_summary(task: *const LanceCOrdinaryRewriteTask,
        output: *mut LanceCOrdinaryRewriteSummary) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing original rewrite summary output")?;
        task.active()?;
        let groups = u64::try_from(task.plan.task_count()).map_err(|_| "Original group count exceeds range")?;
        *output = LanceCOrdinaryRewriteSummary { plan_sha256: task.plan.descriptor().plan_sha256, groups };
        Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_group_count(task: *const LanceCOrdinaryRewriteTask,
        output: *mut usize) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing rewrite group count output")?;
        task.active()?; *output = task.plan.task_count(); Ok(0)
    })
}
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_group(task: *const LanceCOrdinaryRewriteTask,
        ordinal: usize, output: *mut LanceCOrdinaryRewriteGroup) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing rewrite group output")?;
        task.active()?; *output = task.group(ordinal)?; Ok(0)
    })
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_stage(task: *mut LanceCOrdinaryRewriteTask,
        group: *const LanceCOrdinaryRewriteGroup, attempt: *const u8, spill: *const c_char,
        output_files: usize, output_bytes: u64) -> i32 {
    unsafe { stage_original_rewrite(task, group, attempt, spill, output_files, output_bytes, false) }
}

/// Execute DATA rewrite only for the exact recorded single BTree plan; no remap or publication here.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_indexed_btree_rewrite_stage(task: *mut LanceCOrdinaryRewriteTask,
        group: *const LanceCOrdinaryRewriteGroup, attempt: *const u8, spill: *const c_char,
        output_files: usize, output_bytes: u64) -> i32 {
    unsafe { stage_original_rewrite(task, group, attempt, spill, output_files, output_bytes, true) }
}

unsafe fn stage_original_rewrite(task: *mut LanceCOrdinaryRewriteTask,
        group: *const LanceCOrdinaryRewriteGroup, attempt: *const u8, spill: *const c_char,
        output_files: usize, output_bytes: u64, indexed: bool) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_mut() }.ok_or("Missing original rewrite owner")?;
        let group = unsafe { group.as_ref() }.ok_or("Missing frozen original rewrite group")?;
        task.active()?;
        if indexed != task.plan.descriptor().indexed_contributor.is_some()
            || (indexed && (task.plan.task_count() != 1 || task.route.provider != Provider::S3)) {
            return Err("Original DATA rewrite differs from its recorded SDK plan mode".into());
        }
        let ordinal = usize::try_from(group.ordinal).map_err(|_| "Original group ordinal exceeds platform extent")?;
        if task.stage.is_some() || task.readback.is_some() || task.group(ordinal)? != *group
            || attempt.is_null() || spill.is_null() {
            return Err("Rewrite stage differs from its frozen original group".into());
        }
        let attempt = uuid::Uuid::from_slice(unsafe { std::slice::from_raw_parts(attempt, 16) }).map_err(|error| error.to_string())?;
        let spill = std::path::Path::new(unsafe { CStr::from_ptr(spill) }.to_str().map_err(|error| error.to_string())?);
        if !spill.is_absolute() || !spill.is_dir() { return Err("Missing original local stage directory".into()); }
        let stage = task.runtime.block_on(task.source.stage_ordinary_compaction(&task.plan,
            ordinal, attempt, spill, output_files, output_bytes)).map_err(|error| error.to_string())?;
        // Retain the real stage even if freezing its metadata fails, so close
        // must still prove its actual local retirement.
        task.stage = Some(ClosedStage { stage, result: None });
        let owner = task.stage.as_mut().expect("original stage retained");
        let result = owner.stage.freeze_result(task.metadata_bytes).map_err(|error| error.to_string())?;
        let result_digest = Sha256::digest(&result).into();
        owner.result = Some((result, result_digest));
        task.active()?; Ok(0)
    })
}
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_output_count(task: *const LanceCOrdinaryRewriteTask,
        output: *mut usize) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing rewrite output count")?;
        task.active()?;
        let stage = task.stage.as_ref().filter(|stage| stage.result.is_some()).ok_or("Missing completed original stage")?;
        *output = stage.stage.outputs().len() + 1; Ok(0)
    })
}
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_output(task: *const LanceCOrdinaryRewriteTask,
        index: usize, output: *mut LanceCOrdinaryRewriteOutput) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing rewrite output descriptor")?;
        task.active()?;
        let stage = task.stage.as_ref().ok_or("Missing completed original stage")?;
        let (result, result_digest) = stage.result.as_ref().ok_or("Missing completed original result")?;
        let result_path = ordinary_rewrite_result_relative(stage.stage.attempt());
        let (relative, bytes, sha256) = if index == 0 { (result_path.as_str(), result.len() as u64, *result_digest) }
            else { let file = stage.stage.outputs().get(index - 1).ok_or("Absent rewrite output")?;
                (file.relative(), file.size(), file.sha256()) };
        if relative.len() > MAX_PATH { return Err("Original rewrite output path exceeds its bound".into()); }
        let mut path = [0; MAX_PATH]; path[..relative.len()].copy_from_slice(relative.as_bytes());
        *output = LanceCOrdinaryRewriteOutput { path_len: relative.len(), path, bytes, sha256 }; Ok(0)
    })
}
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_read(task: *const LanceCOrdinaryRewriteTask,
        index: usize, offset: u64, destination: *mut u8, count: usize) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        task.active()?;
        if destination.is_null() || count == 0 || count > OUTPUT_CHUNK { return Err("Invalid bounded rewrite output range".into()); }
        let stage = task.stage.as_ref().ok_or("Missing completed original stage")?;
        let (result, _) = stage.result.as_ref().ok_or("Missing completed original result")?;
        let end = offset.checked_add(count as u64).ok_or("Rewrite range overflow")?;
        let output = unsafe { std::slice::from_raw_parts_mut(destination, count) };
        if index == 0 {
            let start = usize::try_from(offset).map_err(|_| "Rewrite offset overflow")?;
            let end = usize::try_from(end).map_err(|_| "Rewrite range overflow")?;
            output.copy_from_slice(result.get(start..end).ok_or("Rewrite range exceeds result")?);
        } else {
            let file = stage.stage.outputs().get(index - 1).ok_or("Absent rewrite output")?;
            let bytes = task.runtime.block_on(async {
                let mut chunks = file.range_chunks(offset..end).await.map_err(|error| error.to_string())?;
                let bytes = chunks.try_next().await.map_err(|error| error.to_string())?.ok_or("Absent rewrite output bytes")?;
                if bytes.len() != count || chunks.try_next().await.map_err(|error| error.to_string())?.is_some() {
                    return Err("Original rewrite returned different range extent".to_owned());
                }
                Ok(bytes)
            })?;
            output.copy_from_slice(&bytes);
        }
        task.active()?; Ok(0)
    })
}

/// Select only the private readback branch of the original SDK plan, never a local rewrite stage.
/// Every later callback must be provided by the original independently verified settled-object owner.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_begin_readback(
    task: *mut LanceCOrdinaryRewriteTask, plan_sha256: *const u8,
) -> i32 {
    unsafe { begin_final_readback(task, plan_sha256, false) }
}

/// Enter the distinct indexed final scope, never the ordinary metadata path.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_indexed_btree_begin_readback(
    task: *mut LanceCOrdinaryRewriteTask, plan_sha256: *const u8,
) -> i32 {
    unsafe { begin_final_readback(task, plan_sha256, true) }
}

unsafe fn begin_final_readback(task: *mut LanceCOrdinaryRewriteTask, plan_sha256: *const u8, indexed: bool) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_mut() }.ok_or("Missing original rewrite owner")?;
        task.active()?;
        if indexed != task.plan.descriptor().indexed_contributor.is_some()
            || (indexed && task.plan.task_count() != 1) {
            return Err("Original final scope differs from its recorded rewrite role".into());
        }
        if plan_sha256.is_null() || task.stage.is_some() || task.readback.is_some()
            || task.plan.task_count() == 0
            || unsafe { std::slice::from_raw_parts(plan_sha256, 32) } != task.plan.descriptor().plan_sha256 {
            return Err("Readback requires the exact nonempty original SDK plan".into());
        }
        task.readback = Some(FinalReadback { stages: Vec::new(), attempts: HashSet::new(),
            metadata: MetadataReadBudget::new(task.metadata_bytes), failed: false, indexed,
            remap: None, candidate: None, observation: None });
        Ok(0)
    })
}

/// The caller already proved the exact issued, settled and drained attempt. Independent SDK
/// validation reads the result and data from their retained versions, never the Worker's local spool.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_reopen_stage(
    task: *mut LanceCOrdinaryRewriteTask, group: *const LanceCOrdinaryRewriteGroup, attempt: *const u8,
    receipts: *const LanceCRewriteBytes, owners: *mut LanceCJoinedReadOwner, count: usize,
    output_files: usize, output_bytes: u64,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_mut() }.ok_or("Missing original rewrite owner")?;
        let group = unsafe { group.as_ref() }.ok_or("Missing original settled group")?;
        task.active()?;
        if attempt.is_null() || receipts.is_null() || owners.is_null() || count < 2 || count > output_files
            || output_files > MAX_PARTITION_REQUIREMENTS || output_bytes == 0 {
            return Err("Original settled rewrite requires bounded result and data receipts".into());
        }
        let ordinal = usize::try_from(group.ordinal).map_err(|_| "Original group ordinal exceeds platform extent")?;
        if task.group(ordinal)? != *group { return Err("Readback differs from the original SDK group".into()); }
        let attempt = uuid::Uuid::from_slice(unsafe { std::slice::from_raw_parts(attempt, 16) })
            .map_err(|error| error.to_string())?;
        let readback = task.readback.as_mut().ok_or("Original readback owner is absent")?;
        if readback.indexed != task.plan.descriptor().indexed_contributor.is_some()
            || readback.failed || readback.candidate.is_some() || readback.observation.is_some()
            || ordinal != readback.stages.len()
            || attempt.is_nil() || readback.attempts.contains(&attempt) {
            return Err("Readback requires the next exact settled group and attempt".into());
        }
        let wire = unsafe { std::slice::from_raw_parts(receipts, count) };
        let wire_size = wire.iter().try_fold(0usize, |n, item| n.checked_add(item.len))
            .filter(|n| *n <= MAX_SOURCE_WIRE).ok_or("Original settled receipt wire bound exceeded")?;
        let slots = unsafe { std::slice::from_raw_parts_mut(owners, count) };
        let mut contexts = HashSet::new();
        if slots.iter().any(|slot| slot.owner.is_null() || !contexts.insert(slot.owner)
            || slot.stat.is_none() || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
            return Err("Original settled receipts require distinct complete joined read owners".into());
        }
        let owned = wire.iter().map(|item| {
            let value: LanceReadObjectReceipt = unsafe { decode(item) }?;
            original_managed_object_for(&task.route.root, &task.route.scope, &value, task.route.provider)
        }).collect::<Result<Vec<_>>>()?;
        let expected_result = ordinary_rewrite_result_relative(attempt);
        let expected_path = format!("{}/{}", task.route.root.as_ref(), expected_result);
        let mut paths = HashSet::new();
        let total = owned.iter().try_fold(0u64, |bytes, object| bytes.checked_add(object.bytes))
            .filter(|bytes| *bytes <= output_bytes).ok_or("Readback exceeds the original staged byte grant")?;
        if total == 0 || owned[0].path.as_ref() != expected_path || owned.iter().any(|object|
                object.bytes == 0 || !paths.insert(object.path.clone())) {
            return Err("Original settled rewrite object inventory differs".into());
        }
        // Charge before taking ownership. A failed read may have consumed the original I/O
        // grant; this handle must retire rather than retry or admit the next group.
        readback.metadata.charge(wire_size as u64).map_err(|error| error.to_string())?;
        readback.failed = true;
        let mut objects = owned.into_iter().zip(slots.iter_mut());
        let (original_result, result_slot) = objects.next().ok_or("Missing settled result receipt")?;
        let result_sha256 = original_result.sha256;
        let opened = task.runtime.block_on(async {
            let result = open_object(&task.joined, original_result, result_slot).await?;
            let mut data = Vec::with_capacity(count - 1);
            for (object, slot) in objects {
                let sha256 = object.sha256;
                data.push((open_object(&task.joined, object, slot).await?, sha256));
            }
            task.source.reopen_ordinary_compaction_stage(&task.plan, OrdinaryRewriteReceipt {
                ordinal, attempt, result, result_sha256, data, output_files, output_bytes,
            }, &readback.metadata).await.map_err(|error| error.to_string())
        })?;
        remaining_commit_time(task.deadline)?;
        task.joined.require_active().map_err(|error| error.to_string())?;
        readback.stages.push(opened);
        readback.attempts.insert(attempt);
        readback.failed = false;
        Ok(0)
    })
}

/// Freeze the official SDK candidate only after the complete ordered settlement was read back.
/// Keeping the bytes on this handle does not write storage, change the catalog or report a terminal.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_prepare_final(
    task: *mut LanceCOrdinaryRewriteTask, intent_sha256: *const u8, transaction_uuid: *const u8,
    timestamp_nanos: u64,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_mut() }.ok_or("Missing original rewrite owner")?;
        task.active()?;
        if task.plan.descriptor().indexed_contributor.is_some() {
            return Err("A recorded BTree planning handle cannot perform ordinary maintenance".into());
        }
        if intent_sha256.is_null() || transaction_uuid.is_null() || timestamp_nanos == 0 {
            return Err("Missing exact original final rewrite identity".into());
        }
        let intent_digest: [u8; 32] = unsafe { std::slice::from_raw_parts(intent_sha256, 32) }
            .try_into().map_err(|_| "Missing exact original final rewrite identity")?;
        let intent = crate::write::write_identity::hex_digest(&intent_digest);
        let transaction = uuid::Uuid::from_slice(unsafe { std::slice::from_raw_parts(transaction_uuid, 16) })
            .map_err(|error| error.to_string())?;
        let readback = task.readback.as_mut().ok_or("Original readback owner is absent")?;
        if transaction.is_nil() || readback.failed || readback.candidate.is_some()
            || readback.observation.is_some() || task.plan.task_count() == 0 || readback.stages.len() != task.plan.task_count() {
            return Err("Final rewrite requires the complete original settled group sequence".into());
        }
        let candidate_budget = readback.metadata.remaining().min(FINAL_METADATA_BYTES);
        readback.failed = true;
        let prepared = task.source.prepare_ordinary_compaction(&task.plan, &readback.stages,
            &intent, transaction, u128::from(timestamp_nanos)).map_err(|error| error.to_string())?;
        let candidate = task.runtime.block_on(prepared.freeze_in_memory(candidate_budget))
            .map_err(|error| error.to_string())?;
        if candidate.manifest_bytes.len() as u64 > FINAL_METADATA_OBJECT_BYTES
            || candidate.transaction_bytes.len() as u64 > FINAL_METADATA_OBJECT_BYTES {
            return Err("One original final metadata object exceeds its extent".into());
        }
        remaining_commit_time(task.deadline)?;
        task.joined.require_active().map_err(|error| error.to_string())?;
        readback.candidate = Some(candidate);
        readback.failed = false;
        Ok(0)
    })
}

/// Freeze official remap output for a new indexed proposal. The host must choose this only when
/// the original publication ledger has no roster; a reserved successor cannot be regenerated.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_indexed_btree_prepare_final(
    task: *mut LanceCOrdinaryRewriteTask, intent_sha256: *const u8, transaction_uuid: *const u8,
    timestamp_nanos: u64, spill_directory: *const c_char, output_objects: usize, output_bytes: u64,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_mut() }.ok_or("Missing indexed rewrite owner")?;
        task.active()?;
        if intent_sha256.is_null() || transaction_uuid.is_null() || timestamp_nanos == 0
            || spill_directory.is_null() || task.plan.descriptor().indexed_contributor.is_none()
            || task.route.provider != Provider::S3 || output_objects == 0 || output_objects > 64 {
            return Err("Missing original S3 indexed final rewrite grant".into());
        }
        let spill = unsafe { CStr::from_ptr(spill_directory) }.to_str().map_err(|error| error.to_string())?;
        if spill.len() > 8192 || !std::path::Path::new(spill).is_absolute() {
            return Err("Missing original indexed spill directory".into());
        }
        let intent = crate::write::write_identity::hex_digest(unsafe { std::slice::from_raw_parts(intent_sha256, 32) });
        let transaction = uuid::Uuid::from_slice(unsafe { std::slice::from_raw_parts(transaction_uuid, 16) })
            .map_err(|error| error.to_string())?;
        let readback = task.readback.as_mut().ok_or("Original indexed readback owner is absent")?;
        if !readback.indexed || transaction.is_nil() || readback.failed || readback.candidate.is_some()
            || readback.remap.is_some() || readback.observation.is_some() || readback.stages.len() != 1 {
            return Err("Indexed rewrite requires its exact settled group".into());
        }
        let metadata_bytes = readback.metadata.remaining().min(FINAL_METADATA_BYTES);
        readback.failed = true;
        let (candidate, remap) = task.runtime.block_on(task.source.freeze_recorded_btree_rewrite(&task.plan,
            &readback.stages[0], std::path::Path::new(spill), output_bytes, output_objects, metadata_bytes,
            &intent, transaction, u128::from(timestamp_nanos))).map_err(|error| error.to_string())?;
        readback.remap = Some(remap);
        if candidate.manifest_bytes.len() as u64 > FINAL_METADATA_OBJECT_BYTES
            || candidate.transaction_bytes.len() as u64 > FINAL_METADATA_OBJECT_BYTES {
            return Err("One indexed final metadata object exceeds its original extent".into());
        }
        remaining_commit_time(task.deadline)?;
        task.joined.require_active().map_err(|error| error.to_string())?;
        readback.candidate = Some(candidate);
        readback.failed = false;
        Ok(0)
    })
}


fn final_object(task: &LanceCOrdinaryRewriteTask, index: usize) -> Result<(String, &[u8], [u8; 32])> {
    task.active()?;
    let candidate = task.readback.as_ref().filter(|state| !state.failed)
        .and_then(|state| state.candidate.as_ref()).ok_or("Missing original frozen rewrite candidate")?;
    match index {
        0 => Ok((format!("_pangrova/prepared/{}.manifest", candidate.publication_intent_id),
            &candidate.manifest_bytes, candidate.candidate_manifest_sha256)),
        1 => Ok((format!("_transactions/{}", candidate.transaction_file),
            &candidate.transaction_bytes, candidate.transaction_sha256)),
        _ => Err("Absent original final metadata object".into()),
    }
}

#[repr(C)]
pub(crate) struct LanceCIndexedBTreeFinalInventory {
    pub(crate) successor: [u8; 16],
    pub(crate) field_id: i32,
    pub(crate) index_files: usize,
}

fn final_remap(task: &LanceCOrdinaryRewriteTask) -> Result<&PrivateBTreeRemapStage> {
    task.active()?;
    task.readback.as_ref().filter(|state| state.indexed && !state.failed && state.candidate.is_some())
        .and_then(|state| state.remap.as_ref()).ok_or_else(|| "Missing exact frozen BTree remap".into())
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_indexed_btree_final_inventory(
    task: *const LanceCOrdinaryRewriteTask, output: *mut LanceCIndexedBTreeFinalInventory,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original indexed rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing original indexed rewrite inventory")?;
        let remap = final_remap(task)?;
        *output = LanceCIndexedBTreeFinalInventory { successor: *remap.index.new_id.as_bytes(),
            field_id: remap.field_id, index_files: remap.outputs.len() };
        Ok(0)
    })
}

/// Manifest and transaction occupy 0 and 1; indexed members are the SDK's sealed path order.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_final_output(
    task: *const LanceCOrdinaryRewriteTask, index: usize, output: *mut LanceCOrdinaryRewriteOutput,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing final metadata descriptor")?;
        let (relative, bytes, sha256) = if let Some(member) = index.checked_sub(2) {
            let output = final_remap(task)?.outputs.get(member).ok_or("Absent original frozen BTree member")?;
            (output.relative.clone(), output.size(), output.sha256)
        } else {
            let (relative, bytes, sha256) = final_object(task, index)?;
            (relative, bytes.len() as u64, sha256)
        };
        if relative.len() > MAX_PATH { return Err("Original final object path exceeds its bound".into()); }
        let mut path = [0; MAX_PATH];
        path[..relative.len()].copy_from_slice(relative.as_bytes());
        *output = LanceCOrdinaryRewriteOutput { path_len: relative.len(), path, bytes, sha256 };
        Ok(0)
    })
}

/// Transfer only a bounded slice from the original frozen owner. The host retains object receipts.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_final_read(
    task: *const LanceCOrdinaryRewriteTask, index: usize, offset: u64, destination: *mut u8, count: usize,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite owner")?;
        if destination.is_null() || count == 0 || count > OUTPUT_CHUNK {
            return Err("Invalid bounded final metadata range".into());
        }
        if let Some(member) = index.checked_sub(2) {
            let output = final_remap(task)?.outputs.get(member).ok_or("Absent original frozen BTree member")?;
            let end = offset.checked_add(count as u64).filter(|end| *end <= output.size())
                .ok_or("Final BTree range exceeds its original extent")?;
            let bytes = task.runtime.block_on(async {
                let mut ranges = output.object.stream_range(offset..end, count).await?;
                let bytes = ranges.try_next().await?.ok_or_else(|| object_store::Error::Generic {
                    store: "indexed-finalization", source: Box::new(std::io::Error::other("Empty BTree range")),
                })?;
                if bytes.len() != count || ranges.try_next().await?.is_some() {
                    return Err(object_store::Error::Generic { store: "indexed-finalization",
                        source: Box::new(std::io::Error::other("Wrong original BTree range length")) });
                }
                Ok::<_, object_store::Error>(bytes)
            }).map_err(|error| error.to_string())?;
            task.active()?;
            unsafe { std::slice::from_raw_parts_mut(destination, count) }.copy_from_slice(&bytes);
            return Ok(0);
        }
        let (_, bytes, _) = final_object(task, index)?;
        let start = usize::try_from(offset).map_err(|_| "Final metadata offset overflow")?;
        let end = start.checked_add(count).ok_or("Final metadata range overflow")?;
        unsafe { std::slice::from_raw_parts_mut(destination, count) }
            .copy_from_slice(bytes.get(start..end).ok_or("Final metadata range exceeds original bytes")?);
        task.active()?;
        Ok(0)
    })
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryRewriteObservation {
    pub(crate) version: u64,
    pub(crate) rows: u64,
    pub(crate) retained: usize,
    pub(crate) generated: usize,
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) schema_sha256: [u8; 32],
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) transaction_sha256: [u8; 32],
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryRewriteMember {
    pub(crate) path_len: usize,
    pub(crate) path: [u8; MAX_PATH],
    pub(crate) bytes: u64,
}

/// An independent SDK reader proves the exact already written final versions. This handle must
/// not have prepared any candidate. It reads original immutable receipts and cannot publish.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_observe_final(
    task: *mut LanceCOrdinaryRewriteTask, intent_sha256: *const u8, transaction_uuid: *const u8,
    timestamp_nanos: u64, receipts: *const LanceCRewriteBytes, owners: *mut LanceCJoinedReadOwner, count: usize,
    output: *mut LanceCOrdinaryRewriteObservation,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_mut() }.ok_or("Missing original rewrite observer")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing final observation output")?;
        task.active()?;
        let indexed = task.plan.descriptor().indexed_contributor.is_some();
        if intent_sha256.is_null() || transaction_uuid.is_null() || timestamp_nanos == 0
            || receipts.is_null() || owners.is_null()
            || (indexed && (task.route.provider != Provider::S3 || !(3..=66).contains(&count)))
            || (!indexed && count != 2) {
            return Err("Missing exact original final observation inventory".into());
        }
        let intent = crate::write::write_identity::hex_digest(unsafe { std::slice::from_raw_parts(intent_sha256, 32) });
        let transaction = uuid::Uuid::from_slice(unsafe { std::slice::from_raw_parts(transaction_uuid, 16) })
            .map_err(|error| error.to_string())?;
        let readback = task.readback.as_mut().ok_or("Original observer has no readback owner")?;
        if transaction.is_nil() || readback.failed || readback.indexed != indexed
            || readback.candidate.is_some() || readback.observation.is_some()
            || task.plan.task_count() == 0 || readback.stages.len() != task.plan.task_count() {
            return Err("Final rewrite observation requires a fresh owner and complete original settlement".into());
        }
        let wire = unsafe { std::slice::from_raw_parts(receipts, count) };
        let slots = unsafe { std::slice::from_raw_parts_mut(owners, count) };
        let mut distinct = HashSet::new();
        if slots.iter().any(|slot| slot.owner.is_null() || !distinct.insert(slot.owner)
            || slot.stat.is_none() || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
            return Err("Final exact metadata requires distinct complete joined owners".into());
        }
        let decode_object = |index: usize| {
            let value: LanceReadObjectReceipt = unsafe { decode(&wire[index]) }?;
            original_managed_object_for(&task.route.root, &task.route.scope, &value, task.route.provider)
        };
        let manifest = decode_object(0)?;
        let txn = decode_object(1)?;
        let root = task.route.root.as_ref();
        let transaction_path = format!("{root}/_transactions/{}-{}.txn",
            task.plan.descriptor().source_version, transaction.hyphenated());
        if manifest.path.as_ref() != format!("{root}/_pangrova/prepared/{intent}.manifest")
            || txn.path.as_ref() != transaction_path || manifest.bytes == 0 || txn.bytes == 0
            || manifest.bytes > FINAL_METADATA_OBJECT_BYTES || txn.bytes > FINAL_METADATA_OBJECT_BYTES {
            return Err("Final observation paths differ from their original reservation".into());
        }
        let bytes = manifest.bytes.checked_add(txn.bytes).filter(|bytes| *bytes <= FINAL_METADATA_BYTES)
            .ok_or("Final observed metadata exceeds its original extent")?;
        let total = wire.iter().try_fold(bytes, |sum, entry| sum.checked_add(entry.len as u64))
            .ok_or("Final metadata extent overflow")?;
        let mut index_objects = Vec::with_capacity(count - 2);
        let mut index_bytes = 0u64;
        let index_prefix = format!("{root}/_indices/");
        for ordinal in 2..count {
            let object = decode_object(ordinal)?;
            if !object.path.as_ref().starts_with(&index_prefix) || object.bytes == 0 {
                return Err("Indexed observer requires exact original index objects".into());
            }
            index_bytes = index_bytes.checked_add(object.bytes).filter(|total| *total <= 64 * 1024 * 1024)
                .ok_or("Indexed observation exceeds its bounded exact object extent")?;
            index_objects.push(object);
        }
        let base_prefix = format!("{root}/");
        // This checks descriptor and artifact extents. The joined provider owner separately
        // meters every real physical range, including any independent SDK rereads.
        readback.metadata.charge(total).map_err(|error| error.to_string())?;
        readback.failed = true;
        let manifest_hash = manifest.sha256;
        let txn_hash = txn.sha256;
        let actual = task.runtime.block_on(async {
            let manifest = open_object(&task.joined, manifest, &mut slots[0]).await?;
            let txn = open_object(&task.joined, txn, &mut slots[1]).await?;
            if indexed {
                let mut objects = Vec::with_capacity(index_objects.len());
                for (descriptor, slot) in index_objects.into_iter().zip(&mut slots[2..]) {
                    let relative = descriptor.path.as_ref().strip_prefix(&base_prefix)
                        .ok_or("Indexed observer object is outside the original root")?.to_owned();
                    let sha256 = descriptor.sha256;
                    let object = open_object(&task.joined, descriptor, slot).await?;
                    objects.push((relative, object, sha256));
                }
                task.source.observe_indexed_compaction(&task.plan, &readback.stages, &intent, transaction,
                    u128::from(timestamp_nanos), manifest, manifest_hash, txn, txn_hash, objects)
                    .await.map_err(|error| error.to_string())
            } else {
                task.source.observe_ordinary_compaction(&task.plan, &readback.stages, &intent, transaction,
                    u128::from(timestamp_nanos), manifest, manifest_hash, txn, txn_hash)
                    .await.map_err(|error| error.to_string())
            }
        })?;
        remaining_commit_time(task.deadline)?;
        task.joined.require_active().map_err(|error| error.to_string())?;
        *output = LanceCOrdinaryRewriteObservation { version: actual.version, rows: actual.rows,
            retained: actual.retained.len(), generated: actual.generated.len(),
            source_manifest_sha256: actual.source_manifest_sha256, schema_sha256: actual.schema_sha256,
            manifest_sha256: actual.manifest_sha256, transaction_sha256: actual.transaction_sha256 };
        readback.observation = Some(actual);
        readback.failed = false;
        Ok(0)
    })
}

/// Official manifest membership carries locations and sizes; the original host owns exact provider receipts.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_observed_member(
    task: *const LanceCOrdinaryRewriteTask, generated: u32, index: usize,
    output: *mut LanceCOrdinaryRewriteMember,
) -> i32 {
    ffi(-1, || {
        let task = unsafe { task.as_ref() }.ok_or("Missing original rewrite observer")?;
        let output = unsafe { output.as_mut() }.ok_or("Missing observed member output")?;
        task.active()?;
        let observation = task.readback.as_ref().filter(|state| !state.failed)
            .and_then(|state| state.observation.as_ref()).ok_or("Original final observation is absent")?;
        let members = match generated {
            0 => &observation.retained,
            1 => &observation.generated,
            _ => return Err("Unknown original observed member class".into()),
        };
        let member = members.get(index).ok_or("Absent original observed member")?;
        let relative = member.relative_path.as_bytes();
        if relative.is_empty() || relative.len() > MAX_PATH {
            return Err("Original final observation has an unbounded member path".into());
        }
        let mut path = [0; MAX_PATH];
        path[..relative.len()].copy_from_slice(relative);
        *output = LanceCOrdinaryRewriteMember { path_len: relative.len(), path, bytes: member.bytes };
        Ok(0)
    })
}

// All calls serialized by the original host. Failed retirement retains the
// original pointer for retry; successful close is SDK join only, not V249 drain.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_rewrite_close(task: *mut LanceCOrdinaryRewriteTask) -> i32 {
    ffi(-1, || {
        let owner = unsafe { task.as_mut() }.ok_or("Missing original rewrite owner")?;
        if let Some(stage) = owner.stage.as_mut() { stage.stage.retire().map_err(|error| error.to_string())?; }
        owner.stage = None;
        if let Some(readback) = owner.readback.as_mut() {
            if let Some(remap) = readback.remap.as_mut() { remap.retire().map_err(|error| error.to_string())?; }
            readback.remap = None;
        }
        owner.runtime.block_on(owner.joined.close()).map_err(|error| error.to_string())?;
        drop(unsafe { Box::from_raw(task) }); Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{checksum::Algorithm, Checksum, ExactObjectRevisionRef};

    #[test]
    fn recorded_btree_source_rejects_other_versions() {
        let contributor = uuid::Uuid::from_bytes([1; 16]);
        let accepted = AcceptedSourceSnapshotRef {
            dataset_uri: "s3://fixture/table.lance".into(),
            exact_revision_scope_sha256: vec![9; 32],
            ..Default::default()
        };
        let path = format!("_indices/{contributor}/pages.lance");
        let mut member = LanceReadObjectReceipt {
            relative_path: path.clone(),
            revision: Some(ExactObjectRevisionRef {
                provider: Provider::S3 as i32,
                scope_sha256: vec![9; 32],
                object_key: format!("table.lance/{path}"),
                version_id: "original".into(),
                size_bytes: Some(12),
            }),
            content_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: vec![7; 32] }),
        };
        let membership_sha256 = lance_object_membership_digest(
            &accepted.dataset_uri, &accepted.exact_revision_scope_sha256, std::slice::from_ref(&member)).unwrap();
        let proof = LanceCRecordedBTreeSource { roster_version: 1, roster_count: 1,
            contributor_uuid: *contributor.as_bytes(), field_id: 17,
            membership_sha256 };
        assert_eq!(proof.require_membership(&accepted, std::slice::from_ref(&member)).unwrap(), contributor);
        let unknown = LanceCRecordedBTreeSource { roster_version: 2, ..proof };
        let two = LanceCRecordedBTreeSource { roster_count: 2, ..proof };
        assert!(unknown.require_membership(&accepted, std::slice::from_ref(&member)).is_err());
        assert!(two.require_membership(&accepted, std::slice::from_ref(&member)).is_err());
        let mut three = (1..=3).map(|id| {
            let mut file = member.clone();
            file.relative_path = format!("_indices/{}/pages.lance", uuid::Uuid::from_bytes([id; 16]));
            file.revision.as_mut().unwrap().object_key = format!("table.lance/{}", file.relative_path);
            file
        }).collect::<Vec<_>>();
        let bind = |entries: &[LanceReadObjectReceipt]| LanceCRecordedBTreeSource {
            membership_sha256: lance_object_membership_digest(
                &accepted.dataset_uri, &accepted.exact_revision_scope_sha256, entries).unwrap(), ..proof
        };
        let complete = bind(&three);
        assert_eq!(complete.require_membership(&accepted, &three).unwrap(), contributor);
        assert!(bind(&three[..2]).require_membership(&accepted, &three[..2]).is_err());
        assert!(complete.require_membership(&accepted, &three[..1]).is_err());
        let wrong = LanceCRecordedBTreeSource { contributor_uuid: [2; 16], ..complete };
        assert!(wrong.require_membership(&accepted, &three).is_err());
        three[2].revision.as_mut().unwrap().version_id = "other".into();
        assert!(complete.require_membership(&accepted, &three).is_err());
        member.revision.as_mut().unwrap().version_id = "replacement".into();
        assert!(proof.require_membership(&accepted, std::slice::from_ref(&member)).is_err());
        member.relative_path = format!("_indices/{}/pages.lance", uuid::Uuid::from_bytes([2; 16]));
        assert!(proof.require_membership(&accepted, &[member]).is_err());
        assert!(proof.require_membership(&accepted, &[]).is_err());
    }
}
