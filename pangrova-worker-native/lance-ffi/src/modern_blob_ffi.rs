//! Private canonical Blob v2 plan/read control commands. The common exact
//! filesystem reader owns every provider range under the same joined task;
//! Lance selects only its official retained descriptor and payload slice.
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, atomic::{AtomicU64, Ordering}},
    time::{Duration, Instant},
};
use async_trait::async_trait;
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

use crate::{
    blob_descriptor::BlobPlacement,
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider,
        AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum, LanceBlobDescriptor, LanceBlobPlanRequest,
        LanceBlobPlanResult, LanceBlobPlacement, LanceBlobReadRequest, LanceBlobReadResult,
        LanceBlobSelection, LanceReadObjectReceipt, SecurityContext,
    },
    exact_object::ExactObject,
    exact_version_range::ExactVersionReader,
    joined_owner::{complete_command, JoinedExactOwner, JoinedObjectStat, JoinedReadSource, JoinedReadTask, JOINED_RANGE_BYTES},
    managed_reference::{remaining_commit_time, validate},
    modern_read::{PartitionObjectRequirement, PreparedBlob, ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES},
    modern_read_ffi::{ffi, runtime},
    modern_storage_ffi::{into_c_buffer, LanceCBuffer, LanceCStorage},
    physical_file::METADATA_BUDGET,
    row_lineage::MAX_PARTITION_ROWS,
    semantic_schema_v3::SemanticSchemaIdentityV3,
    storage::StorageContext,
};

const MAX_BACKEND_BYTES: u64 = 128 * 1024 * 1024;
const MAX_BACKEND_CALLS: u64 = 8192;
const MAX_PAGE: u32 = 4 * 1024 * 1024;
const MAX_REQUEST: usize = 16 * 1024 * 1024;

fn error(message: &'static str) -> object_store::Error {
    object_store::Error::Generic { store: "joined Blob source", source: std::io::Error::other(message).into() }
}
fn digest32(value: Option<&Checksum>) -> Result<[u8; 32], String> {
    let value = value.ok_or("Blob selection lacks its original digest")?;
    if value.algorithm != Algorithm::Sha256 as i32 {
        return Err("Blob selection requires SHA-256".into());
    }
    value.digest.as_slice().try_into().map_err(|_| "Blob selection digest length differs".into())
}
fn checksum(bytes: &[u8]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: Sha256::digest(bytes).to_vec() }
}

struct ReadGrant {
    remaining: AtomicU64,
    calls: AtomicU64,
    deadline: Instant,
}
impl ReadGrant {
    fn enter(&self, bytes: u64) -> object_store::Result<Duration> {
        self.calls.fetch_update(Ordering::AcqRel, Ordering::Acquire,
            |calls| calls.checked_sub(1)).map_err(|_| error("Blob backend call budget exhausted"))?;
        self.remaining.fetch_update(Ordering::AcqRel, Ordering::Acquire,
            |remaining| remaining.checked_sub(bytes)).map_err(|_| error("Blob backend read budget exhausted"))?;
        self.deadline.checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .map(|remaining| remaining.min(Duration::from_secs(30)))
            .ok_or_else(|| error("Blob command deadline expired"))
    }
}

/// Reuse the shared filesystem's actual exact-version HTTP implementation,
/// while retaining the existing joined Native SDK blocking-call latch.
struct ScopedBlobOwner {
    reader: Arc<ExactVersionReader>,
    runtime: Arc<Runtime>,
    task: Arc<JoinedReadTask>,
    grant: Arc<ReadGrant>,
}
impl std::fmt::Debug for ScopedBlobOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScopedBlobOwner")
    }
}
#[async_trait]
impl JoinedExactOwner for ScopedBlobOwner {
    async fn stat(&self) -> object_store::Result<JoinedObjectStat> {
        let (reader, runtime, grant) = (self.reader.clone(), self.runtime.clone(), self.grant.clone());
        self.task.blocking_call(move || {
            let timeout = grant.enter(0)?;
            let actual = runtime.block_on(reader.stat(timeout))
                .map_err(|_| error("Exact Blob provider HEAD failed"))?;
            Ok(JoinedObjectStat {
                version: actual.version, size: actual.size,
                last_modified_epoch_seconds: actual.last_modified_seconds, etag: actual.etag,
            })
        }).await
    }

    async fn read_at(&self, offset: u64, mut destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        let (reader, runtime, grant) = (self.reader.clone(), self.runtime.clone(), self.grant.clone());
        self.task.blocking_call(move || {
            let timeout = grant.enter(destination.len() as u64)?;
            runtime.block_on(async {
                tokio::time::timeout(timeout, reader.read(offset, &mut destination)).await
                    .map_err(|_| error("Exact Blob provider range deadline"))?
                    .map_err(|_| error("Exact Blob provider range failed"))
            })?;
            Ok(destination)
        }).await
    }
}

struct BlobSource<'a> {
    storage: &'a StorageContext,
    root: Path,
    root_uri: &'a str,
    scope: &'a [u8],
    task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
    grant: Arc<ReadGrant>,
}
impl BlobSource<'_> {
    /// Actual scope/key/version/length facts are original receipts, never
    /// current object lookup. The shared transport independently verifies
    /// each historical HEAD and bounded range response.
    async fn open(&self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject, String> {
        digest32(receipt.content_sha256.as_ref())?;
        let revision = receipt.revision.as_ref().ok_or("Blob receipt lacks its original provider version")?;
        let relative = Path::parse(&receipt.relative_path).map_err(|error| error.to_string())?;
        if relative.as_ref().is_empty() || relative.as_ref() != receipt.relative_path
            || revision.scope_sha256.as_slice() != self.scope
            || revision.provider != Provider::S3 as i32
            || !crate::source_version_ffi::valid_version(&revision.version_id)
        {
            return Err("Blob receipt differs from its original root-local S3 scope".into());
        }
        let path = Path::from_iter(self.root.parts().chain(relative.parts()));
        if revision.object_key != path.as_ref() {
            return Err("Blob receipt key differs from its original selected object".into());
        }
        let size = revision.size_bytes.ok_or("Blob receipt lacks its original byte length")?;
        let uri = format!("{}/{}", self.root_uri, receipt.relative_path);
        let owner = Arc::new(ScopedBlobOwner {
            reader: Arc::new(self.storage.open_exact_version_reader(&uri, &revision.version_id, size).await?),
            runtime: self.runtime.clone(), task: self.task.clone(), grant: self.grant.clone(),
        });
        let source = JoinedReadSource::new(self.task.clone(), owner, path, revision.version_id.clone(), size)
            .map_err(|error| error.to_string())?;
        ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
    }

    fn relative(&self, path: &Path) -> Result<String, String> {
        path.as_ref().strip_prefix(self.root.as_ref()).and_then(|suffix| suffix.strip_prefix('/'))
            .filter(|suffix| !suffix.is_empty()).map(str::to_owned)
            .ok_or("Blob selected object is outside its accepted root".into())
    }
}

fn admitted_source<'a>(
    storage: &'a StorageContext, selection: &'a LanceBlobSelection,
    catalog: &CatalogExecutionBinding, security: &SecurityContext, deadline: u64,
    task: Arc<JoinedReadTask>,
) -> Result<BlobSource<'a>, String> {
    let accepted = selection.accepted_snapshot.as_ref().ok_or("Blob requires accepted source membership")?;
    validate(accepted, &accepted.dataset_uri, accepted.version)?;
    if accepted.catalog.as_ref() != Some(catalog)
        || accepted.tenant_id != security.tenant_id || security.principal.is_empty()
        || accepted.exact_revision_scope_sha256.len() != 32
        || !accepted.dataset_uri.starts_with("s3://")
        || selection.field_id < 0
        || selection.metadata_budget_bytes == 0 || selection.metadata_budget_bytes > METADATA_BUDGET
        || selection.decoded_byte_budget == 0 || selection.decoded_byte_budget > MAX_DECODED_BYTES as u64
        || selection.object_read_budget_bytes == 0 || selection.object_read_budget_bytes > MAX_BACKEND_BYTES
        || selection.descriptor_objects.is_empty() || selection.descriptor_objects.len() > 3
        || selection.complete_data_objects < selection.descriptor_objects.len() as u64
    {
        return Err("Blob requires its bounded exact retained root-local selection".into());
    }
    digest32(selection.semantic_schema_sha256.as_ref())?;
    digest32(selection.selected_membership_sha256.as_ref())?;
    digest32(selection.complete_membership_sha256.as_ref())?;
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_source_revision_scope(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256)?;
    joined_source(storage, accepted, deadline, selection.object_read_budget_bytes, task)
}

// Exact manifest planning and subsequent descriptor/data access share the same
// storage authority, historical version/length validation and drain semantics.
fn joined_source<'a>(
    storage: &'a StorageContext, accepted: &'a AcceptedSourceSnapshotRef, deadline: u64,
    backend_bytes: u64, task: Arc<JoinedReadTask>,
) -> Result<BlobSource<'a>, String> {
    let url = url::Url::parse(&accepted.dataset_uri).map_err(|error| error.to_string())?;
    let (_, root) = object_store::ObjectStoreScheme::parse(&url).map_err(|error| error.to_string())?;
    let remaining = remaining_commit_time(deadline)?;
    Ok(BlobSource {
        storage, root, root_uri: &accepted.dataset_uri, scope: &accepted.exact_revision_scope_sha256,
        task, runtime: runtime()?, grant: Arc::new(ReadGrant {
            remaining: AtomicU64::new(backend_bytes),
            calls: AtomicU64::new(MAX_BACKEND_CALLS),
            deadline: Instant::now().checked_add(remaining).ok_or("Blob deadline outside monotonic range")?,
        }),
    })
}

pub(crate) async fn manifest_requirements(
    storage: &StorageContext, accepted: &AcceptedSourceSnapshotRef, receipt: &LanceReadObjectReceipt,
    partition_id: u64, physical_rows: u64, field_id: i32, metadata_budget: u64, deadline: u64,
) -> Result<(Path, Vec<PartitionObjectRequirement>, SemanticSchemaIdentityV3), String> {
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        if accepted.exact_revision_scope_sha256.len() != 32 || !accepted.dataset_uri.starts_with("s3://")
            || receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(accepted.size_bytes)
            || receipt.relative_path != accepted.manifest_relative_path
            || digest32(receipt.content_sha256.as_ref())? != digest32(accepted.manifest_sha256.as_ref())?
        {
            return Err("Blob manifest observation requires its original exact root-local S3 receipt".into());
        }
        let source = joined_source(storage, accepted, deadline, metadata_budget, task.clone())?;
        let manifest = source.open(receipt).await?;
        let (schema, required) = SnapshotReadSession::observe_blob_manifest(
            SnapshotReadInput {
                membership: ReadMembership::CatalogV1 {
                    id: accepted.membership_id.clone(),
                    schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
                },
                version: accepted.version, manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
                manifest, dataset_root: source.root.clone(), bases: HashMap::new(), objects: HashMap::new(),
            }, partition_id, physical_rows, field_id, metadata_budget,
        ).await.map_err(|error| error.to_string())?;
        Ok((source.root, required, schema))
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(deadline)?;
    result
}

async fn plan(
    source: &BlobSource<'_>, selection: &LanceBlobSelection,
) -> Result<(LanceBlobPlanResult, Option<PreparedBlob>), String> {
    let accepted = selection.accepted_snapshot.as_ref().ok_or("Missing accepted Blob snapshot")?;
    let manifest_receipt = selection.manifest.as_ref().ok_or("Missing original Blob manifest receipt")?;
    let manifest_sha = digest32(accepted.manifest_sha256.as_ref())?;
    if manifest_receipt.relative_path != accepted.manifest_relative_path
        || digest32(manifest_receipt.content_sha256.as_ref())? != manifest_sha
        || manifest_receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(accepted.size_bytes)
    {
        return Err("Blob manifest differs from original accepted metadata receipt".into());
    }
    let mut session = SnapshotReadSession::open_joined(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV3 {
                id: accepted.membership_id.clone(),
                schema_identity: SemanticSchemaIdentityV3::from_digest(digest32(selection.semantic_schema_sha256.as_ref())?),
            },
            version: accepted.version, manifest_sha256: manifest_sha,
            manifest: source.open(manifest_receipt).await?, dataset_root: source.root.clone(),
            bases: HashMap::new(), objects: HashMap::new(),
        },
        &source.task, MAX_PARTITION_ROWS, selection.metadata_budget_bytes, selection.decoded_byte_budget as usize,
    ).await.map_err(|error| error.to_string())?;
    let required = session.blob_descriptor_requirements(manifest_sha, selection.partition_id, selection.field_id)
        .map_err(|error| error.to_string())?;
    if required.len() != selection.descriptor_objects.len() || required.iter().any(|needed| needed.base.is_some()) {
        return Err("Blob original receipt selection does not match the root-local descriptor dependencies".into());
    }
    let mut paths = HashSet::new();
    let mut objects = HashMap::new();
    for receipt in &selection.descriptor_objects {
        let needed = required.iter().find(|needed|
            source.relative(&needed.path).is_ok_and(|path| path == receipt.relative_path))
            .ok_or("Blob descriptor receipt is not selected by the original manifest")?;
        if !paths.insert(receipt.relative_path.as_str())
            || needed.expected_bytes.is_some_and(|bytes|
                receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(bytes))
        {
            return Err("Blob descriptor receipt repeats or differs from its selected length".into());
        }
        let object = source.open(receipt).await?;
        objects.insert((None, object.location().clone()), object);
    }
    session.hydrate_blob_descriptor_receipts(&source.task, manifest_sha,
        selection.partition_id, selection.field_id, objects).map_err(|error| error.to_string())?;
    let prepared = session.prepare_blob_at(manifest_sha, selection.partition_id,
        selection.physical_offset, selection.stable_row_id, selection.field_id).await
        .map_err(|error| error.to_string())?;
    let descriptor = prepared.as_ref().map(|prepared| {
        let requirement = prepared.requirement();
        if requirement.base_id.is_some() {
            return Err("Blob explicit base requires separate original base authority".to_owned());
        }
        let placement = match requirement.placement {
            BlobPlacement::Inline => LanceBlobPlacement::Inline,
            BlobPlacement::Packed => LanceBlobPlacement::Packed,
            BlobPlacement::Dedicated => LanceBlobPlacement::Dedicated,
            BlobPlacement::Managed => LanceBlobPlacement::Managed,
            BlobPlacement::ManagedWithBase => return Err("Blob explicit base is not qualified".into()),
        };
        Ok(LanceBlobDescriptor {
            placement: placement as i32, base_id: None,
            relative_path: source.relative(&requirement.object_path)?,
            object_offset: requirement.offset, length: requirement.length,
            expected_object_bytes: requirement.expected_object_bytes,
        })
    }).transpose()?;
    Ok((LanceBlobPlanResult {
        selection_sha256: Some(checksum(&selection.encode_to_vec())),
        is_null: descriptor.is_none(), blob_descriptor: descriptor, sdk_joined: true,
    }, prepared))
}

async fn run_plan(storage: &StorageContext, request: LanceBlobPlanRequest) -> Result<LanceBlobPlanResult, String> {
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
        let source = admitted_source(storage, selection,
            request.catalog.as_ref().ok_or("Missing Blob catalog")?,
            request.security.as_ref().ok_or("Missing Blob security")?,
            request.deadline_epoch_ms, task.clone())?;
        Ok(plan(&source, selection).await?.0)
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    result
}

async fn run_read(storage: &StorageContext, request: LanceBlobReadRequest) -> Result<LanceBlobReadResult, String> {
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
        let source = admitted_source(storage, selection,
            request.catalog.as_ref().ok_or("Missing Blob catalog")?,
            request.security.as_ref().ok_or("Missing Blob security")?,
            request.deadline_epoch_ms, task.clone())?;
        let (observed, prepared) = plan(&source, selection).await?;
        let original = request.original_plan.as_ref().ok_or("Missing original joined Blob plan")?;
        if original != &observed || original.is_null || !original.sdk_joined {
            return Err("Blob range differs from the original exact descriptor plan".into());
        }
        let descriptor = observed.blob_descriptor.as_ref().ok_or("Missing original Blob descriptor")?;
        let end = request.range_offset.checked_add(u64::from(request.range_length))
            .filter(|end| *end <= descriptor.length)
            .ok_or("Blob requested range exceeds selected descriptor")?;
        if request.range_length > MAX_PAGE
            || u64::from(request.range_length) > selection.decoded_byte_budget
            || (request.range_length == 0 && end != descriptor.length)
        {
            return Err("Blob requested page exceeds bounded range grant".into());
        }
        let payload = request.payload.as_ref().ok_or("Missing original selected Blob payload receipt")?;
        if payload.relative_path != descriptor.relative_path
            || descriptor.expected_object_bytes.is_some_and(|bytes|
                payload.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(bytes))
        {
            return Err("Blob payload receipt differs from selected descriptor".into());
        }
        let prepared = prepared.ok_or("Missing actual selected Blob")?;
        let blob = if let Some(carrier) = selection.descriptor_objects.iter().find(|member| member.relative_path == payload.relative_path) {
            if carrier != payload { return Err("Blob payload differs from original descriptor carrier".into()); }
            prepared.open_with_joined_task(&source.task).await
        } else {
            prepared.open_with_joined_payload(&source.task, source.open(payload).await?).await
        }.map_err(|error| error.to_string())?;
        let bytes = blob.read_at(request.range_offset, request.range_length as usize).await
            .map_err(|error| error.to_string())?;
        Ok(LanceBlobReadResult {
            selection_sha256: observed.selection_sha256,
            plan_sha256: Some(checksum(&original.encode_to_vec())),
            range_offset: request.range_offset, data: bytes.to_vec(), blob_size: blob.size(),
            eof: end == blob.size(), sdk_joined: true,
        })
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    result
}

/// Borrowed protobuf bytes cross only the synchronous command boundary.
/// The output is not returned until the actual joined read task has drained.
unsafe fn decode_request<T: Message + Default>(
    bytes: *const u8, len: usize, out: *mut LanceCBuffer,
) -> Result<T, String> {
    if bytes.is_null() || len == 0 || len > MAX_REQUEST || out.is_null() {
        return Err("Canonical bounded Blob request required".into());
    }
    unsafe { *out = LanceCBuffer { data: std::ptr::null_mut(), len: 0, capacity: 0 }; }
    let input = unsafe { std::slice::from_raw_parts(bytes, len) };
    let decoded = T::decode(input).map_err(|_| "Malformed Blob command".to_owned())?;
    if decoded.encode_to_vec() != input { return Err("Noncanonical Blob command".into()); }
    Ok(decoded)
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_plan(
    storage: *const LanceCStorage, bytes: *const u8, len: usize, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobPlanRequest = unsafe { decode_request(bytes, len, out) }?;
        let storage = unsafe { storage.as_ref() }.ok_or("Missing Blob storage authority")?.context();
        let result = complete_command(request.deadline_epoch_ms, run_plan(storage, request))?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_read(
    storage: *const LanceCStorage, bytes: *const u8, len: usize, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobReadRequest = unsafe { decode_request(bytes, len, out) }?;
        let storage = unsafe { storage.as_ref() }.ok_or("Missing Blob storage authority")?.context();
        let result = complete_command(request.deadline_epoch_ms, run_read(storage, request))?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}
