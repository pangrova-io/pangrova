//! Private canonical Blob v2 plan/read control commands. The common exact
//! filesystem reader owns every provider range under the same joined task;
//! Lance selects only its official retained descriptor and payload slice.
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use futures::StreamExt;
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    blob::descriptor::BlobPlacement,
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider, BlobFieldReadRequirements,
        DatasetPlanPartitionReadRequest, LanceOssBlobReadTarget, AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum, LanceBlobDescriptor, LanceBlobPlanRequest,
        LanceBlobPlanResult, LanceBlobPlacement, LanceBlobReadRequest, LanceBlobReadResult,
        LanceBlobSelection, LanceReadObjectReceipt, SecurityContext,
        lance_blob_candidate_observe_result::FieldRows,
        LanceBlobAppendBase, LanceBlobCandidateObserveRequest, LanceBlobCandidateObserveResult, LanceBlobRowSegmentSeal,
        LanceBlobRowTreeSeal, LanceBlobStageInventory,
        OriginalArrowRetainedMediaInput, LanceBlobExtentSuccessorWitness, LanceBlobExtentProofRequest, LanceBlobExtentProofResult, LanceBlobExtentPackReference, LanceBlobExtentManifestResult,
    },
    storage::exact_object::ExactObject,
    storage::joined_owner::{complete_command, native_owner::{take_joined_source, LanceCJoinedReadOwner},
        JoinedReadSource, JoinedReadTask, JOINED_RANGE_BYTES},
    blob::retained_source::{digest32, joined_source, joined_source_at, manifest_input, RetainedSource},
    blob::managed_write::{digest_object_window,
        ManagedBlobCandidateExpectation, ManagedBlobParent, ManagedBlobParentExpectation, ManagedBlobExtentParentExpectation, ObservedManagedBlobCandidate,
        require_parent_segment_manifest,
        ResolvedManagedBlobSource, RetainedBlobAppendInput},
    table::managed_reference::{lance_object_membership_digest, remaining_commit_time, validate, validate_joined_ordinary, ordinary_provider},
    table::snapshot::{PartitionObjectRequirement, PreparedBlob, ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES},
    ffi::reader::ffi,
    ffi::storage::{into_c_buffer, LanceCBuffer, LanceCStorage},
    read::physical_file::METADATA_BUDGET,
    read::row_lineage::MAX_PARTITION_ROWS,
    schema::semantic_schema_v3::SemanticSchemaIdentityV3,
    storage::execution_context::StorageContext,
};

#[cfg(test)]
use crate::blob::managed_write::observe_managed_blob_candidate_with_parent;

const MAX_BACKEND_BYTES: u64 = 128 * 1024 * 1024;
const MAX_PAGE: u32 = 4 * 1024 * 1024;
const MAX_REQUEST: usize = 16 * 1024 * 1024;

fn checksum(bytes: &[u8]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: Sha256::digest(bytes).to_vec() }
}

// Semantic and range bounds are common. The physical provider admission is
// separate: existing Rust S3 transport remains S3, while OSS uses only a
// finite roster of already-admitted exact Native read owners.
fn require_blob_selection<'a>(
    selection: &'a LanceBlobSelection, catalog: &CatalogExecutionBinding, security: &SecurityContext,
) -> Result<&'a AcceptedSourceSnapshotRef, String> {
    let accepted = selection.accepted_snapshot.as_ref().ok_or("Blob requires accepted source membership")?;
    if selection.closure_profile==2 {
        crate::table::managed_reference::validate_extent_snapshot(accepted)?;
        crate::blob::extent_pack_read::require_selection(selection)?;
    }else{crate::table::managed_reference::require_legacy_blob_selection(selection)?;}
    if accepted.catalog.as_ref() != Some(catalog)
        || accepted.tenant_id != security.tenant_id || security.principal.is_empty()
        || accepted.exact_revision_scope_sha256.len() != 32
        || selection.field_id < 0
        || selection.metadata_budget_bytes == 0 || selection.metadata_budget_bytes > METADATA_BUDGET
        || selection.decoded_byte_budget == 0 || selection.decoded_byte_budget > MAX_DECODED_BYTES as u64
        || selection.object_read_budget_bytes == 0 || selection.object_read_budget_bytes > MAX_BACKEND_BYTES
        || selection.descriptor_objects.is_empty() || selection.descriptor_objects.len() > 3
        || (selection.closure_profile==0 && selection.complete_data_objects < selection.descriptor_objects.len() as u64)
    {
        return Err("Blob requires its bounded exact retained root-local selection".into());
    }
    digest32(selection.semantic_schema_sha256.as_ref())?;
    digest32(selection.selected_membership_sha256.as_ref())?;
    if selection.closure_profile==0{digest32(selection.complete_membership_sha256.as_ref())?;}
    Ok(accepted)
}

fn admitted_source<'a>(
    storage: &'a StorageContext, selection: &'a LanceBlobSelection,
    catalog: &CatalogExecutionBinding, security: &SecurityContext, deadline: u64,
    task: Arc<JoinedReadTask>,
) -> Result<RetainedSource<'a>, String> {
    let accepted = require_blob_selection(selection, catalog, security)?;
    if selection.closure_profile==2{crate::table::managed_reference::validate_extent_snapshot(accepted)?}
    else{validate(accepted, &accepted.dataset_uri, accepted.version)?;}
    if !accepted.dataset_uri.starts_with("s3://") {
        return Err("Original Rust Blob provider is S3 only".into());
    }
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_source_revision_scope(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256)?;
    joined_source(storage, accepted, deadline, selection.object_read_budget_bytes, task)
}

trait BlobReadSource {
    fn root(&self) -> &Path;
    fn task(&self) -> &Arc<JoinedReadTask>;
    fn relative(&self, path: &Path) -> Result<String, String>;
    async fn open(&self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject, String>;
}

impl BlobReadSource for RetainedSource<'_> {
    fn root(&self) -> &Path { &self.root }
    fn task(&self) -> &Arc<JoinedReadTask> { &self.task }
    fn relative(&self, path: &Path) -> Result<String, String> { RetainedSource::relative(self, path) }
    async fn open(&self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject, String> {
        RetainedSource::open(self, receipt).await
            .map(|object| object.with_blob_receipt(Sha256::digest(receipt.encode_to_vec()).into()))
    }
}

// The host retains the original exact read lease, cumulative
// range/call budget and SSE policy. Rust receives no provider credentials
// and cannot open a path or version outside this finite, frozen roster.
pub(crate) struct NativeJoinedBlobSource {
    root: Path,
    task: Arc<JoinedReadTask>,
    members: HashMap<String, (LanceReadObjectReceipt, JoinedReadSource)>,
}

impl NativeJoinedBlobSource {
    unsafe fn take(accepted: &AcceptedSourceSnapshotRef, receipts: &[&LanceReadObjectReceipt],
            owners: &mut [LanceCJoinedReadOwner], task: Arc<JoinedReadTask>) -> Result<Self, String> {
        validate_joined_ordinary(accepted, &accepted.dataset_uri, accepted.version, Provider::Oss)?;
        unsafe { Self::take_root(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256,
            receipts, owners, task, 5) }
    }

    unsafe fn take_s3(accepted: &AcceptedSourceSnapshotRef, receipts: &[&LanceReadObjectReceipt],
            owners: &mut [LanceCJoinedReadOwner], task: Arc<JoinedReadTask>) -> Result<Self, String> {
        validate_joined_ordinary(accepted, &accepted.dataset_uri, accepted.version, Provider::S3)?;
        unsafe { Self::take_root_for(Provider::S3, &accepted.dataset_uri, &accepted.exact_revision_scope_sha256,
            receipts, owners, task, 5) }
    }

    // The retired candidate has no accepted snapshot. Its real V330 stage
    // supplies the exact target and finite, independently verified receipts.
    unsafe fn take_root(dataset_uri: &str, scope: &[u8], receipts: &[&LanceReadObjectReceipt],
            owners: &mut [LanceCJoinedReadOwner], task: Arc<JoinedReadTask>, maximum: usize)
            -> Result<Self, String> {
        unsafe { Self::take_root_for(Provider::Oss, dataset_uri, scope, receipts, owners, task, maximum) }
    }

    unsafe fn take_root_for(provider: Provider, dataset_uri: &str, scope: &[u8],
            receipts: &[&LanceReadObjectReceipt], owners: &mut [LanceCJoinedReadOwner],
            task: Arc<JoinedReadTask>, maximum: usize) -> Result<Self, String> {
        if ordinary_provider(dataset_uri)? != provider || scope.len() != 32 {
            return Err("Original Blob requires its accepted provider".into());
        }
        if receipts.is_empty() || receipts.len() > maximum || receipts.len() != owners.len() {
            return Err("Original Blob requires its bounded exact read roster".into());
        }
        let uri = url::Url::parse(dataset_uri).map_err(|error| error.to_string())?;
        if uri.host_str().is_none() || !uri.username().is_empty()
            || uri.password().is_some() || uri.query().is_some() || uri.fragment().is_some()
            || dataset_uri.contains('%') {
            return Err("Original Blob root differs from its accepted provider".into());
        }
        let key = uri.path().strip_prefix('/').ok_or("Original OSS Blob root has no key")?;
        let root = Path::parse(key).map_err(|error| error.to_string())?;
        if root.as_ref().is_empty() || root.as_ref() != key {
            return Err("Original OSS Blob root key is not canonical".into());
        }
        // Validate the complete roster before transferring any slot.
        let mut paths = HashSet::new();
        let mut physical = Vec::with_capacity(receipts.len());
        for receipt in receipts {
            digest32(receipt.content_sha256.as_ref())?;
            let revision = receipt.revision.as_ref().ok_or("Original OSS Blob receipt has no version")?;
            let relative = Path::parse(&receipt.relative_path).map_err(|error| error.to_string())?;
            let path = Path::from_iter(root.parts().chain(relative.parts()));
            if relative.as_ref().is_empty() || relative.as_ref() != receipt.relative_path
                || !paths.insert(receipt.relative_path.as_str())
                || revision.provider != provider as i32
                || revision.scope_sha256.as_slice() != scope
                || revision.object_key != path.as_ref()
                || !crate::ffi::source_version::valid_version(&revision.version_id) {
                return Err("Original OSS Blob member differs from its exact accepted root".into());
            }
            let size = revision.size_bytes.ok_or("Original OSS Blob receipt has no length")?;
            physical.push((path, revision.version_id.clone(), size));
        }
        let mut members = HashMap::with_capacity(receipts.len());
        for ((receipt, (path, version, size)), slot) in receipts.iter().zip(physical).zip(owners.iter_mut()) {
            let source = unsafe { take_joined_source(task.clone(), slot.take_slot(), path, version, size) }
                .map_err(|error| error.to_string())?;
            members.insert(receipt.relative_path.clone(), ((**receipt).clone(), source));
        }
        Ok(Self { root, task, members })
    }
}

impl BlobReadSource for NativeJoinedBlobSource {
    fn root(&self) -> &Path { &self.root }
    fn task(&self) -> &Arc<JoinedReadTask> { &self.task }
    fn relative(&self, path: &Path) -> Result<String, String> {
        path.as_ref().strip_prefix(self.root.as_ref()).and_then(|suffix| suffix.strip_prefix('/'))
            .filter(|suffix| !suffix.is_empty()).map(str::to_owned)
            .ok_or_else(|| "Original OSS Blob object escapes its accepted root".into())
    }
    async fn open(&self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject, String> {
        let (original, source) = self.members.get(&receipt.relative_path)
            .ok_or("OSS Blob SDK selected an object outside the original read roster")?;
        if original != receipt { return Err("OSS Blob selected a different original receipt".into()); }
        let object = ExactObject::from_joined(source.clone(), JOINED_RANGE_BYTES).await
            .map_err(|error| error.to_string())?;
        Ok(if receipt.revision.as_ref().is_some_and(|revision| revision.provider == Provider::S3 as i32) {
            object.with_blob_receipt(Sha256::digest(receipt.encode_to_vec()).into())
        } else { object })
    }
}

fn blob_read_roster<'a>(selection: &'a LanceBlobSelection,
        payload: Option<&'a LanceReadObjectReceipt>) -> Result<Vec<&'a LanceReadObjectReceipt>, String> {
    let manifest = selection.manifest.as_ref().ok_or("Missing original Blob manifest")?;
    let mut receipts = vec![manifest];
    receipts.extend(selection.descriptor_objects.iter());
    if let Some(payload) = payload {
        if let Some(carrier) = receipts.iter().find(|receipt| receipt.relative_path == payload.relative_path) {
            if **carrier != *payload { return Err("Original Blob payload differs from its retained carrier".into()); }
        } else { receipts.push(payload); }
    }
    Ok(receipts)
}

pub(crate) async fn manifest_requirements(
    storage: &StorageContext, accepted: &AcceptedSourceSnapshotRef, receipt: &LanceReadObjectReceipt,
    partition_id: u64, physical_rows: u64, field_id: i32, metadata_budget: u64, deadline: u64,
) -> Result<(Path, Vec<PartitionObjectRequirement>, SemanticSchemaIdentityV3), String> {
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let source = joined_source(storage, accepted, deadline, metadata_budget, task.clone())?;
        let (schema, required) = SnapshotReadSession::observe_blob_manifest(
            manifest_input(&source, accepted, receipt).await?, partition_id, physical_rows, field_id, metadata_budget,
        ).await.map_err(|error| error.to_string())?;
        Ok((source.root, required, schema))
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(deadline)?;
    result
}

async fn plan(
    source: &impl BlobReadSource, selection: &LanceBlobSelection,
) -> Result<(LanceBlobPlanResult, Option<PreparedBlob>), String> {
    if selection.closure_profile==2{crate::blob::extent_pack_read::require_selection(selection)?;}
    else{crate::table::managed_reference::require_legacy_blob_selection(selection)?;}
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
            manifest: source.open(manifest_receipt).await?, dataset_root: source.root().clone(),
            bases: HashMap::new(), objects: HashMap::new(),
        },
        source.task(), MAX_PARTITION_ROWS, selection.metadata_budget_bytes, selection.decoded_byte_budget as usize,
    ).await.map_err(|error| error.to_string())?;
    let field_name = session.blob_field_name(selection.field_id).map_err(|error| error.to_string())?.to_owned();
    if !selection.field_name.is_empty() && selection.field_name != field_name {
        return Err("Selected Blob field name differs from its original accepted schema".into());
    }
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
    session.hydrate_blob_descriptor_receipts(source.task(), manifest_sha,
        selection.partition_id, selection.field_id, objects).map_err(|error| error.to_string())?;
    let prepared = session.prepare_blob_at(manifest_sha, selection.partition_id,
        selection.physical_offset, selection.stable_row_id, selection.field_id).await
        .map_err(|error| error.to_string())?;
    let descriptor = prepared.as_ref().map(|prepared| {
        let requirement = prepared.requirement();
        if requirement.base_id.is_some() {
            return Err("Blob explicit base requires separate original base authority".to_owned());
        }
        let mut retained_receipt_sha256 = None;
        let placement = match requirement.placement {
            BlobPlacement::Inline => LanceBlobPlacement::Inline,
            BlobPlacement::Packed => LanceBlobPlacement::Packed,
            BlobPlacement::Dedicated => LanceBlobPlacement::Dedicated,
            BlobPlacement::Managed => LanceBlobPlacement::Managed,
            BlobPlacement::External(digest) => {
                if !accepted.dataset_uri.starts_with("s3://") {
                    return Err("Retained external Blob requires its original S3 table".into());
                }
                retained_receipt_sha256 = Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() });
                LanceBlobPlacement::External
            }
            BlobPlacement::ManagedWithBase => return Err("Blob explicit base is not qualified".into()),
        };
        Ok(LanceBlobDescriptor {
            placement: placement as i32, base_id: None,
            relative_path: source.relative(&requirement.object_path)?,
            object_offset: requirement.offset, length: requirement.length,
            expected_object_bytes: requirement.expected_object_bytes, retained_receipt_sha256,
        })
    }).transpose()?;
    Ok((LanceBlobPlanResult {
        selection_sha256: Some(checksum(&selection.encode_to_vec())),
        is_null: descriptor.is_none(), blob_descriptor: descriptor, sdk_joined: true,
        field_name,
    }, prepared))
}

async fn run_plan(storage: &StorageContext, request: LanceBlobPlanRequest) -> Result<LanceBlobPlanResult, String> {
    if request.original_oss_blob_target.is_some() {
        return Err("Original OSS Blob target cannot use the ordinary Rust S3 provider".into());
    }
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
    if request.original_oss_blob_target.is_some() {
        return Err("Original OSS Blob target cannot use the ordinary Rust S3 provider".into());
    }
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
        let source = admitted_source(storage, selection,
            request.catalog.as_ref().ok_or("Missing Blob catalog")?,
            request.security.as_ref().ok_or("Missing Blob security")?,
            request.deadline_epoch_ms, task.clone())?;
        read_selected(&source, &request, selection).await
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    result
}

async fn read_selected(source: &impl BlobReadSource, request: &LanceBlobReadRequest,
        selection: &LanceBlobSelection) -> Result<LanceBlobReadResult, String> {
    if selection.closure_profile==2{
        crate::blob::extent_pack_read::require_member(
            selection.accepted_snapshot.as_ref().ok_or("Missing typed extent snapshot")?,
            selection.extent_root.as_ref().ok_or("Missing typed extent root")?,
            request.payload.as_ref().ok_or("Missing exact typed Blob payload")?,
            request.payload_member_proof.as_ref().ok_or("Missing exact typed Blob payload proof")?)?;
    }else if request.payload_member_proof.is_some(){return Err("Legacy Blob cannot consume a typed member proof".into())}
    let (observed, prepared) = plan(source, selection).await?;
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
        || descriptor.retained_receipt_sha256.as_ref().is_some_and(|seal| seal != &checksum(&payload.encode_to_vec()))
        || descriptor.expected_object_bytes.is_some_and(|bytes|
            payload.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(bytes))
    {
        return Err("Blob payload receipt differs from selected descriptor".into());
    }
    let prepared = prepared.ok_or("Missing actual selected Blob")?;
    let blob = if let Some(carrier) = selection.descriptor_objects.iter().find(|member| member.relative_path == payload.relative_path) {
        if carrier != payload { return Err("Blob payload differs from original descriptor carrier".into()); }
        prepared.open_with_joined_task(source.task()).await
    } else {
        prepared.open_with_joined_payload(source.task(), source.open(payload).await?).await
    }.map_err(|error| error.to_string())?;
    let bytes = blob.read_at(request.range_offset, request.range_length as usize).await
        .map_err(|error| error.to_string())?;
    Ok(LanceBlobReadResult {
        selection_sha256: observed.selection_sha256,
        plan_sha256: Some(checksum(&original.encode_to_vec())),
        range_offset: request.range_offset, data: bytes.to_vec(), blob_size: blob.size(),
        eof: end == blob.size(), sdk_joined: true,
    })
}


/// Re-select the original held source cell through the official manifest
/// and the same complete accepted parent receipts. This returns only the
/// bounded exact object range for the existing private APPEND writer.
pub(crate) async fn resolve_retained_append_input(
    source: &RetainedSource<'_>, base: &LanceBlobAppendBase,
    media: &OriginalArrowRetainedMediaInput,
) -> Result<RetainedBlobAppendInput, String> {
    resolve_exact_retained_append_input(source, base, media).await
}

pub(crate) async fn resolve_oss_retained_append_input(
    source: &NativeJoinedBlobSource, base: &LanceBlobAppendBase,
    media: &OriginalArrowRetainedMediaInput,
) -> Result<RetainedBlobAppendInput, String> {
    resolve_exact_retained_append_input(source, base, media).await
}

/// Require the same exact original typed parent, with descriptor DATA membership
/// and the detached MEDIA receipt authenticated separately by the accepted root.
pub(crate) fn require_extent_retained_media(base:&LanceBlobAppendBase,media:&OriginalArrowRetainedMediaInput)
        ->Result<(),String>{
    let parent=base.snapshot.as_ref().ok_or("Missing typed retained media parent")?;
    let selection=media.selection.as_ref().ok_or("Missing typed retained media selection")?;
    let root=base.extent_root.as_ref().ok_or("Missing original typed retained media root")?;
    let receipts=base.receipts.as_ref().ok_or("Missing typed retained media manifest")?;
    let payload=media.payload.as_ref().ok_or("Missing detached typed MEDIA receipt")?;
    crate::table::managed_reference::validate_extent_snapshot(parent)?;
    crate::blob::extent_pack_read::require_selection(selection)?;
    let plan=media.original_plan.as_ref().ok_or("Missing retained media SDK plan")?;
    let descriptor=plan.blob_descriptor.as_ref().ok_or("Missing retained media SDK descriptor")?;
    let carrier=match LanceBlobPlacement::try_from(descriptor.placement){
        Ok(LanceBlobPlacement::Managed)=>{
            let proof=media.payload_member_proof.as_ref().ok_or("Missing detached typed MEDIA proof")?;
            crate::blob::extent_pack_read::require_member(parent,root,payload,proof)?;
            proof.role==4&&payload.relative_path.starts_with("_blobs/")
                &&!selection.descriptor_objects.iter().any(|member|member.relative_path==payload.relative_path)
        },
        Ok(LanceBlobPlacement::Inline)=>media.payload_member_proof.is_none()&&payload.relative_path.starts_with("data/")
            &&selection.descriptor_objects.contains(payload),
        _=>false,
    };
    if !carrier||base.closure_profile!=2||!matches!(ordinary_provider(&parent.dataset_uri)?,Provider::S3|Provider::Oss)
        ||selection.accepted_snapshot.as_ref()!=Some(parent)||selection.extent_root.as_ref()!=Some(root)
        ||selection.extent_pack!=base.extent_pack||selection.manifest!=receipts.manifest
        ||selection.field_id!=base.blob_field_id.ok_or("Missing original typed Blob field")?
        ||selection.field_name!=media.destination_column||media.destination_column.is_empty()
        ||selection.metadata_budget_bytes==0||selection.metadata_budget_bytes>METADATA_BUDGET
        ||selection.decoded_byte_budget==0||selection.decoded_byte_budget>MAX_DECODED_BYTES as u64
        ||selection.member_proofs.iter().any(|member|member.role!=3)
        ||plan.selection_sha256.as_ref()!=Some(&checksum(&selection.encode_to_vec()))
        ||plan.is_null||!plan.sdk_joined||plan.field_name!=selection.field_name
        ||descriptor.base_id.is_some()
        ||descriptor.relative_path!=payload.relative_path
        ||media.range_offset.checked_add(media.range_length).is_none_or(|end|end>descriptor.length)
        ||media.execution_id.is_empty()||media.source_hold_id!=format!(
            "original-blob-write:{}:generation:0:attempt:retained-media",media.execution_id)
        ||media.range_length==0||media.range_length>64*1024*1024-64*1024
        ||selection.object_read_budget_bytes==0||selection.object_read_budget_bytes>MAX_BACKEND_BYTES
        ||media.range_length.checked_mul(2).is_none_or(|bytes|bytes>selection.object_read_budget_bytes)
        ||digest32(selection.semantic_schema_sha256.as_ref())?!=base.semantic_schema_sha256.as_slice()
        ||(media.external_reference&&(!parent.dataset_uri.starts_with("s3://")
            ||descriptor.placement!=LanceBlobPlacement::Managed as i32)) {
        return Err("Typed retained media differs from its original held detached managed source".into());
    }
    digest32(media.range_sha256.as_ref())?;
    Ok(())
}

async fn resolve_exact_retained_append_input(
    source: &impl BlobReadSource, base: &LanceBlobAppendBase,
    media: &OriginalArrowRetainedMediaInput,
) -> Result<RetainedBlobAppendInput, String> {
    let selection = media.selection.as_ref().ok_or("Missing original retained media selection")?;
    let typed=base.closure_profile==2;
    let parent = base.snapshot.as_ref().ok_or("Missing original retained media parent")?;
    let payload = media.payload.as_ref().ok_or("Missing original retained media receipt")?;
    if typed {
        require_extent_retained_media(base,media)?;
    } else {
    if media.payload_member_proof.is_some(){return Err("Legacy retained media cannot carry typed proof".into())}
    crate::table::managed_reference::require_legacy_blob_selection(selection)?;
    if base.closure_profile != 0 || base.extent_root.is_some() || base.extent_pack.is_some() || !base.legacy_origins.is_empty() {
        return Err("Extent-pack parent is not admitted by the original flat Blob APPEND".into());
    }
    let receipts = base.receipts.as_ref().ok_or("Missing original retained media parent receipts")?;
    crate::table::managed_reference::require_legacy_receipts(receipts)?;
    if selection.accepted_snapshot.as_ref() != Some(parent)
        || selection.field_id != base.blob_field_id.ok_or("Missing original retained media field")?
        || selection.field_name != media.destination_column || media.destination_column.is_empty()
        || selection.complete_data_objects != receipts.complete_data_objects
        || selection.complete_membership_sha256 != receipts.complete_membership_sha256
        || selection.manifest != receipts.manifest
        || !selection.descriptor_objects.iter().all(|object| receipts.objects.contains(object))
        || !receipts.objects.contains(payload)
        || media.execution_id.is_empty()
        || media.source_hold_id != format!("original-blob-write:{}:generation:0:attempt:retained-media", media.execution_id)
        || media.range_length == 0 || media.range_length > 64 * 1024 * 1024 - 64 * 1024
        || selection.object_read_budget_bytes == 0 || selection.object_read_budget_bytes > MAX_BACKEND_BYTES
        || media.range_length.checked_mul(2).is_none_or(|bytes| bytes > selection.object_read_budget_bytes)
    {
        return Err("Retained media differs from its original complete accepted scope".into());
    }
    if digest32(selection.semantic_schema_sha256.as_ref())? != base.semantic_schema_sha256.as_slice()
        || lance_object_membership_digest(&parent.dataset_uri, &parent.exact_revision_scope_sha256,
            &selection.descriptor_objects)? != digest32(selection.selected_membership_sha256.as_ref())?
    {
        return Err("Retained media differs from its original exact descriptor selection".into());
    }
    }
    let (observed, prepared) = plan(source, selection).await?;
    if Some(&observed) != media.original_plan.as_ref() || observed.is_null || !observed.sdk_joined
        || observed.field_name != media.destination_column || prepared.is_none() {
        return Err("Retained media differs from independently reselected SDK cell".into());
    }
    let descriptor = observed.blob_descriptor.as_ref().ok_or("Missing original retained media descriptor")?;
    // An inline cell lives in the very DATA version used to decode its descriptor. Membership in
    // the parent alone cannot authorize another DATA object or turn a sidecar into a source.
    let retained_carrier = match LanceBlobPlacement::try_from(descriptor.placement) {
        Ok(LanceBlobPlacement::Managed) => descriptor.relative_path.starts_with("_blobs/"),
        Ok(LanceBlobPlacement::Inline) => descriptor.relative_path.starts_with("data/")
            && selection.descriptor_objects.contains(payload),
        _ => false,
    };
    if !retained_carrier || descriptor.base_id.is_some() || descriptor.relative_path != payload.relative_path
        || media.range_offset.checked_add(media.range_length).is_none_or(|end| end > descriptor.length)
    {
        return Err("Retained media differs from its selected root-local cell".into());
    }
    let object = source.open(payload).await?;
    if descriptor.expected_object_bytes.is_some_and(|bytes| bytes != object.size()) {
        return Err("Retained media differs from its original carrier extent".into());
    }
    let offset = descriptor.object_offset.checked_add(media.range_offset).ok_or("Retained media offset overflow")?;
    if offset.checked_add(media.range_length).is_none_or(|end| end > object.size()) {
        return Err("Retained media exceeds its exact carrier".into());
    }
    let external_path = if media.external_reference {
        if !parent.dataset_uri.starts_with("s3://") || descriptor.placement != LanceBlobPlacement::Managed as i32
            || object.blob_receipt() != Some(Sha256::digest(payload.encode_to_vec()).into()) {
            return Err("External Blob requires its retained same-table Managed S3 receipt".into());
        }
        Some(payload.relative_path.clone())
    } else { None };
    let budget = crate::storage::exact_object::MetadataReadBudget::new(
        if media.external_reference { media.range_length } else { media.range_length * 2 });
    Ok(RetainedBlobAppendInput { source: ResolvedManagedBlobSource {
        external_path, row: 0, object, offset, length: media.range_length, sha256: digest32(media.range_sha256.as_ref())?,
    }, budget })
}

/// Encode the one original field witness for both S3 and OSS source owners.
fn observed_field_rows(observation: &ObservedManagedBlobCandidate,
        inventory: &LanceBlobStageInventory) -> Result<Vec<FieldRows>, String> {
    observation.field_rows().map_err(|error| error.to_string())?.into_iter().map(|(id, rows)| {
        let (segment_count, root) = observation.segment_root(id).map_err(|e| e.to_string())?;
        let tree_seal = if let Some(expected) = inventory.producer_tree_seal.as_ref() {
            let (peak_count, root_sha256) = observation.tree_root(id).map_err(|e| e.to_string())?;
            if (peak_count, root_sha256) != tree_root(inventory.rows, expected)? {
                return Err("Independent managed Blob tree root differs from its original producer".into());
            }
            Some(LanceBlobRowTreeSeal { format_version: 3, peak_count, root_sha256: root_sha256.to_vec() })
        } else { None };
        Ok(FieldRows { field_id: Some(id), rows_sha256: rows.to_vec(),
            segment_seal: Some(LanceBlobRowSegmentSeal { format_version: 2,
                segment_count, root_sha256: root.to_vec() }), tree_seal, extent_root: None })
    }).collect()
}

fn tree_root(rows: u64, seal: &LanceBlobRowTreeSeal) -> Result<(u32, [u8; 32]), String> {
    if rows == 0 || rows > 4096 || seal.format_version != 3
        || seal.peak_count != (rows / 256).count_ones() + u32::from(rows % 256 != 0) {
        return Err("Invalid original managed Blob tree seal format or extent".into());
    }
    let root = seal.root_sha256.as_slice().try_into()
        .map_err(|_| "Missing original managed Blob tree root".to_owned())?;
    Ok((seal.peak_count, root))
}

fn original_tree_root(base: &LanceBlobAppendBase) -> Result<Option<(u32, [u8; 32])>, String> {
    base.field_tree_seal.as_ref().map(|seal| {
        if original_segment_root(base)?.is_none() || base.segment_manifest.is_none() {
            return Err("Original Blob parent tree requires its retained V2 metadata receipt".into());
        }
        tree_root(base.rows, seal)
    }).transpose()
}

/// This root-only addition never replaces the original V1/V2 evidence, and
/// an already corroborated parent cannot be downgraded by a later producer.
fn require_extent_candidate_request(request:&LanceBlobCandidateObserveRequest)->Result<bool,String>{
    let stage=request.stage.as_ref().ok_or("Missing original candidate stage")?;
    let selection=request.selection.as_ref().ok_or("Missing original candidate selection")?;
    if selection.closure_profile==0 { if stage.extent_successor_witness.is_some()||selection.create_reservation.is_some(){return Err("Legacy candidate carries typed successor witness".into())} require_legacy_candidate_request(request)?; return Ok(false); }
    let inventory=selection.inventory.as_ref().ok_or("Missing original extent inventory")?;
    let base=selection.append_base.as_ref();
    let create=selection.create_reservation.as_ref();
    if base.is_some()==create.is_some(){return Err("Original extent requires exactly one CREATE or APPEND authority".into())}
    if stage.closure_profile!=2 || selection.closure_profile!=2 || stage.extent_finalize.is_some()
        || selection.extent_pack.is_none() || selection.segment_manifest.is_some()
        || (selection.retained_media.is_some() && selection.retained_file.is_some())
        || inventory.producer_extent_root.is_none() || inventory.producer_segment_seal.is_some()
        || inventory.producer_tree_seal.is_some() || inventory.rows>1u64<<32 {
        return Err("Invalid original first extent conversion observer".into());
    }
    if let Some(file)=selection.retained_file.as_ref(){
        require_extent_retained_file(stage,base.ok_or("Retained FILE extent requires its original APPEND parent")?,inventory.rows,file)?;
    }
    let successor=stage.extent_successor_witness.as_ref();
    if let Some(media)=selection.retained_media.as_ref(){
        let base=base.ok_or("Missing original typed retained media parent")?;
        require_extent_retained_media(base,media)?;
        if successor.is_none()||base.rows.checked_add(1)!=Some(inventory.rows)
            ||media.execution_id!=stage.execution_id||base.snapshot.as_ref().is_none_or(|parent|
                parent.dataset_uri!=stage.dataset_uri||stage.security.as_ref().is_none_or(|security|
                    security.tenant_id!=parent.tenant_id)){
            return Err("Typed retained media differs from its original APPEND invocation".into())
        }
    }
    let mut create_scope=None;
    if let Some(witness)=successor{
        let base=base.ok_or("Missing original typed successor parent")?;
        successor_receipts(base,witness)?;
        if inventory.rows<=base.rows || inventory.rows-base.rows>4096 {
            return Err("Typed successor row delta exceeds original bound".into())
        }
    }else if let Some(base)=base{
        crate::blob::extent_stage::LegacyExtentPrior::from_base(base)?;
        if inventory.rows>4096{return Err("First conversion exceeds frozen legacy rows".into())}
    }else{
        create_scope=Some(create_extent_authority(stage,selection)?.stable_scope());
        if inventory.version!=1||inventory.rows==0||inventory.rows>4096 {
            return Err("Direct extent CREATE requires version one and bounded actual rows".into())
        }
    }
    crate::blob::extent_stage::recover_initial(inventory)?;
    let root=inventory.producer_extent_root.as_ref().ok_or("Missing producer extent root")?;
    let terminal=inventory.members.last().ok_or("Missing terminal extent member")?;
    let intent:[u8;32]=inventory.publication_intent_sha256.as_slice().try_into()
        .map_err(|_|"Invalid original extent intent")?;
    let pack:[u8;32]=root.pack_sha256.as_slice().try_into().map_err(|_|"Invalid original extent pack digest")?;
    let path=format!("_pangrova/blob-extents/{}/{}.bin",crate::write::write_identity::hex_digest(&intent),
        crate::write::write_identity::hex_digest(&pack));
    if terminal.relative_path!=path || terminal.sha256!=root.pack_sha256 || terminal.size_bytes!=root.pack_bytes
        || root.version!=inventory.version || root.rows!=inventory.rows
        || inventory.blob_field_ids.as_slice()!=root.blob_field_id.as_slice()
        || root.row_root_sha256!=inventory.producer_extent_row_root_sha256
        || create_scope.is_some_and(|scope|root.source_scope_sha256!=scope)
        || if successor.is_some(){
            base.and_then(|value|value.extent_root.as_ref()).is_none_or(|parent|root.parent_pack_sha256!=parent.pack_sha256)
        }else{!root.parent_pack_sha256.is_empty()} {
        return Err("Original extent terminal descriptor differs from exact producer root".into());
    }
    Ok(true)
}

/// The separate original FILE source remains legacy and held by its existing
/// owner. This cannot open it or grant a new read; only the exact new typed
/// destination suffix is independently inspected below.
fn require_extent_retained_file(stage:&crate::canonical::pangrova::protocol::v2::LanceBlobStageControlRequest,
        base:&LanceBlobAppendBase,rows:u64,file:&crate::canonical::pangrova::protocol::v2::OriginalArrowRetainedFileInput)
        ->Result<(),String>{
    let destination=base.snapshot.as_ref().ok_or("Missing original retained FILE destination")?;
    let source=file.source_snapshot.as_ref().ok_or("Missing original retained FILE source")?;
    let security=stage.security.as_ref().ok_or("Missing retained FILE tenant")?;
    let revision=file.revision.as_ref().ok_or("Missing original retained FILE revision")?;
    let size=revision.size_bytes.ok_or("Missing original retained FILE size")?;
    crate::table::managed_reference::validate(source,&source.dataset_uri,source.version)?;
    digest32(file.content_sha256.as_ref())?;
    if base.closure_profile!=2||destination.closure_profile!=2||base.extent_root.is_none()||base.extent_pack.is_none()
        ||stage.extent_successor_witness.is_none()||!stage.dataset_uri.starts_with("s3://")
        ||destination.dataset_uri!=stage.dataset_uri||!source.dataset_uri.starts_with("s3://")
        ||source.table_id==destination.table_id||source.dataset_uri==destination.dataset_uri
        ||source.exact_revision_scope_sha256.len()!=32||destination.tenant_id!=security.tenant_id
        ||source.tenant_id!=security.tenant_id||base.rows.checked_add(1)!=Some(rows)
        ||revision.provider!=Provider::S3 as i32||revision.scope_sha256.len()!=32||revision.object_key.is_empty()
        ||!crate::ffi::source_version::valid_version(&revision.version_id)||!(1..=8*1024*1024).contains(&size)
        ||stage.execution_id.is_empty()||file.execution_id!=stage.execution_id
        ||file.source_hold_id!=format!("stage-file-read:{}",stage.execution_id)
        ||file.file_publication_id.is_empty()||!file.exact_locator.starts_with("pangrova-blob://exact/")
        ||file.mime_type.is_empty()||file.source_schema.is_empty()||file.source_table.is_empty()
        ||file.source_column.is_empty()||file.destination_column.is_empty(){
        return Err("Typed retained FILE differs from its independently held original source and exact APPEND destination".into());
    }
    Ok(())
}

#[cfg(test)]
mod extent_retained_file_tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{LanceBlobStageControlRequest,
        OriginalArrowRetainedFileInput,ExactObjectRevisionRef};
    fn accepted(uri:&str,table:&str,profile:i32)->AcceptedSourceSnapshotRef{
        let id="a".repeat(64);
        AcceptedSourceSnapshotRef{catalog:Some(CatalogExecutionBinding{catalog_name:"lake".into(),
            catalog_incarnation_id:"incarnation".into(),catalog_revision:3,..Default::default()}),table_id:table.into(),
            table_generation:9,dataset_uri:uri.into(),version:1,manifest_relative_path:format!("_pangrova/prepared/{id}.manifest"),
            manifest_sha256:Some(checksum(b"manifest")),physical_schema_sha256:Some(checksum(b"schema")),
            size_bytes:64,naming_scheme:"V2".into(),membership_id:id,tenant_id:"tenant".into(),
            accepted_origin_catalog_revision:3,exact_revision_scope_sha256:vec![1;32],closure_profile:profile}
    }
    #[test]
    fn typed_file_append_keeps_independent_ordinary_source_and_one_exact_delta(){
        let target=accepted("s3://bucket/db/blob","target",2);
        let base=LanceBlobAppendBase{snapshot:Some(target.clone()),rows:42,closure_profile:2,
            extent_root:Some(Default::default()),extent_pack:Some(Default::default()),..Default::default()};
        let stage=LanceBlobStageControlRequest{dataset_uri:target.dataset_uri.clone(),execution_id:"query".into(),
            security:Some(SecurityContext{tenant_id:"tenant".into(),..Default::default()}),
            extent_successor_witness:Some(Default::default()),..Default::default()};
        let file=OriginalArrowRetainedFileInput{source_snapshot:Some(accepted("s3://bucket/db/file","source",0)),
            source_schema:"db".into(),source_table:"file".into(),source_column:"payload".into(),destination_column:"blob".into(),
            execution_id:"query".into(),source_hold_id:"stage-file-read:query".into(),file_publication_id:"fixture".into(),
            exact_locator:"pangrova-blob://exact/fixture".into(),mime_type:"application/octet-stream".into(),
            content_sha256:Some(checksum(b"file bytes")),revision:Some(ExactObjectRevisionRef{provider:Provider::S3 as i32,
                scope_sha256:vec![2;32],object_key:"fixture/file".into(),version_id:"exact-version".into(),size_bytes:Some(10)})};
        assert!(require_extent_retained_file(&stage,&base,43,&file).is_ok());
        assert!(require_extent_retained_file(&stage,&base,44,&file).is_err());
        let mut legacy=base.clone();legacy.closure_profile=0;legacy.snapshot.as_mut().unwrap().closure_profile=0;
        assert!(require_extent_retained_file(&stage,&legacy,43,&file).is_err());
        let mut no_witness=stage.clone();no_witness.extent_successor_witness=None;
        assert!(require_extent_retained_file(&no_witness,&base,43,&file).is_err());
        let mut wrong=file.clone();wrong.source_snapshot.as_mut().unwrap().closure_profile=2;
        assert!(require_extent_retained_file(&stage,&base,43,&wrong).is_err());
        let mut wrong=file.clone();wrong.source_snapshot.as_mut().unwrap().table_id="target".into();
        assert!(require_extent_retained_file(&stage,&base,43,&wrong).is_err());
        let mut wrong=file.clone();wrong.source_snapshot.as_mut().unwrap().tenant_id="another".into();
        assert!(require_extent_retained_file(&stage,&base,43,&wrong).is_err());
        let mut wrong=file.clone();wrong.revision.as_mut().unwrap().version_id="null".into();
        assert!(require_extent_retained_file(&stage,&base,43,&wrong).is_err());
        let mut wrong=file.clone();wrong.source_hold_id="other".into();
        assert!(require_extent_retained_file(&stage,&base,43,&wrong).is_err());
    }
}

fn create_extent_authority(stage:&crate::canonical::pangrova::protocol::v2::LanceBlobStageControlRequest,
        selection:&crate::canonical::pangrova::protocol::v2::LanceBlobCandidateSelection)
        ->Result<crate::blob::extent_stage::CreateExtentAuthority,String>{
    let inventory=selection.inventory.as_ref().ok_or("Missing original extent CREATE inventory")?;
    let reservation=selection.create_reservation.as_ref().ok_or("Missing original extent CREATE reservation")?;
    let catalog=stage.catalog.as_ref().ok_or("Missing original extent CREATE catalog")?;
    let security=stage.security.as_ref().ok_or("Missing original extent CREATE security")?;
    if selection.append_base.is_some()||stage.extent_successor_witness.is_some()||stage.input.is_some()
        ||selection.manifest.as_ref().is_none_or(|manifest|manifest.relative_path!=reservation.manifest_relative_path){
        return Err("Original extent CREATE cannot supply a parent or producer input".into())
    }
    crate::blob::extent_stage::CreateExtentAuthority::new(catalog,&security.tenant_id,&stage.dataset_uri,
        &stage.exact_revision_scope_sha256,reservation,
        inventory.physical_schema_sha256.as_slice().try_into().map_err(|_|"Invalid original CREATE physical schema")?,
        inventory.publication_intent_sha256.as_slice().try_into().map_err(|_|"Invalid original CREATE intent")?)
}

async fn read_extent_pack(object:&ExactObject)->Result<Vec<u8>,String>{
    if object.size()==0 || object.size()>1024*1024 {return Err("Original extent pack exceeds its bound".into())}
    let mut stream=object.stream_range(0..object.size(),object.size() as usize).await.map_err(|e|e.to_string())?;
    let mut bytes=Vec::with_capacity(object.size() as usize);
    while let Some(chunk)=stream.next().await{
        let chunk=chunk.map_err(|e|e.to_string())?;
        if bytes.len().checked_add(chunk.len()).is_none_or(|end|end>object.size() as usize){
            return Err("Original extent pack length changed".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64!=object.size(){return Err("Original extent pack truncated".into())}
    Ok(bytes)
}

fn observed_extent_field(observation:&ObservedManagedBlobCandidate,
        stage:&crate::canonical::pangrova::protocol::v2::LanceBlobStageControlRequest,
        selection:&crate::canonical::pangrova::protocol::v2::LanceBlobCandidateSelection,
        pack:&[u8],successor:Option<ExtentPacks>)->Result<Vec<crate::canonical::pangrova::protocol::v2::lance_blob_candidate_observe_result::FieldRows>,String>{
    use crate::blob::extent_stage::{FirstExtent,SuccessorExtent,LegacyExtentPrior,recover_initial,verified_prefix_digest};
    use crate::canonical::pangrova::protocol::v2::{LanceBlobExtentFinalizeInput,lance_blob_stage_inventory::member::Role};
    let inventory=selection.inventory.as_ref().ok_or("Missing original extent inventory")?;
    let base=selection.append_base.as_ref();
    let field=*inventory.blob_field_ids.first().ok_or("Missing extent field")?;
    let intent=inventory.publication_intent_sha256.as_slice().try_into().map_err(|_|"Invalid original extent intent")?;
    let initial=recover_initial(inventory)?;
    let mut data=selection.data_and_media.iter();
    let mut verified=Vec::with_capacity(initial.members.len());
    for member in &initial.members{
        let receipt=match Role::try_from(member.role).map_err(|_|"Unknown extent role")?{
            Role::Manifest=>selection.manifest.as_ref(),
            Role::Transaction=>selection.transaction.as_ref(),
            Role::Data|Role::Media=>data.next(),
            _=>None,
        }.ok_or("Missing original extent prefix receipt")?;
        verified.push(receipt.clone());
    }
    if data.next().is_some(){return Err("Unexpected original extent receipt".into())}
    let input=LanceBlobExtentFinalizeInput{initial_inventory_sha256:inventory.original_initial_inventory_sha256.clone(),
        verified_prefix:verified};
    if verified_prefix_digest(&input)?.as_slice()!=inventory.verified_prefix_receipts_sha256{
        return Err("Original extent verified prefix changed".into());
    }
    let (independently_built,root)=if let Some((prior,ancestors))=successor{
        let facts=observation.extent_successor().map_err(|e|e.to_string())?;
        let mut builder=SuccessorExtent::from_observed(base.and_then(|value|value.snapshot.as_ref()).ok_or("Missing typed extent parent")?.clone(),prior,ancestors,
            intent,observation.manifest.version,observation.manifest.next_row_id,facts.old_tail.clone(),facts.suffix.clone())?;
        builder.preflight(&initial,selection.metadata_budget_bytes)?;
        builder.final_pack(&initial,&input)?
    }else{
        let facts=observation.extent_rows(field).map_err(|e|e.to_string())?;
        let row_root=observation.tree_root(field).map_err(|e|e.to_string())?.1;
        let mut first=if let Some(base)=base{
            FirstExtent::from_observed(LegacyExtentPrior::from_base(base)?,intent,observation.manifest.version,
                observation.manifest.next_row_id,row_root,facts)?
        }else{
            FirstExtent::from_created(create_extent_authority(stage,selection)?,field,intent,observation.manifest.version,
                observation.manifest.next_row_id,row_root,facts)?
        };
        first.preflight(&initial,selection.metadata_budget_bytes)?;
        first.final_pack(&initial,&input)?
    };
    if independently_built!=pack || inventory.producer_extent_root.as_ref()!=Some(&root){
        return Err("Independent retained extent pack differs from producer".into());
    }
    Ok(vec![crate::canonical::pangrova::protocol::v2::lance_blob_candidate_observe_result::FieldRows{
        field_id:Some(field),rows_sha256:Vec::new(),segment_seal:None,tree_seal:None,extent_root:Some(root)}])
}

fn require_legacy_candidate_request(request: &LanceBlobCandidateObserveRequest) -> Result<(), String> {
    use crate::canonical::pangrova::protocol::v2::lance_blob_stage_inventory::member::Role;
    let stage = request.stage.as_ref().ok_or("Missing original candidate stage")?;
    let selection = request.selection.as_ref().ok_or("Missing original candidate selection")?;
    let inventory = selection.inventory.as_ref().ok_or("Missing original candidate inventory")?;
    if stage.closure_profile != 0 || stage.extent_finalize.is_some() || stage.extent_successor_witness.is_some()
        || selection.closure_profile != 0 || selection.extent_pack.is_some() || selection.create_reservation.is_some()
        || inventory.closure_profile != 0 || inventory.producer_extent_root.is_some()
        || !inventory.producer_extent_row_root_sha256.is_empty()
        || !inventory.original_initial_inventory_sha256.is_empty()
        || !inventory.verified_prefix_receipts_sha256.is_empty()
        || inventory.members.iter().any(|member| member.role == Role::ExtentPack as i32)
        || selection.append_base.as_ref().is_some_and(|base| base.closure_profile != 0
            || base.extent_root.is_some() || base.extent_pack.is_some() || !base.legacy_origins.is_empty()) {
        return Err("Extent-pack candidate is not admitted by the original flat Blob observer".into());
    }
    if let Some(media) = selection.retained_media.as_ref() {
        if media.payload_member_proof.is_some(){return Err("Legacy retained media cannot carry typed proof".into())}
        crate::table::managed_reference::require_legacy_blob_selection(
            media.selection.as_ref().ok_or("Missing original retained media selection")?)?;
    }
    if let Some(file) = selection.retained_file.as_ref() {
        crate::table::managed_reference::require_legacy_snapshot(
            file.source_snapshot.as_ref().ok_or("Missing original retained FILE snapshot")?)?;
    }
    if let Some(base) = selection.append_base.as_ref() {
        if let Some(snapshot) = base.snapshot.as_ref() {
            crate::table::managed_reference::require_legacy_snapshot(snapshot)?;
        }
        if let Some(receipts) = base.receipts.as_ref() {
            crate::table::managed_reference::require_legacy_receipts(receipts)?;
        }
    }
    Ok(())
}

fn require_tree_profile(inventory: &LanceBlobStageInventory,
        base: Option<&LanceBlobAppendBase>, has_segment_manifest: bool) -> Result<(), String> {
    if let Some(seal) = inventory.producer_tree_seal.as_ref() {
        tree_root(inventory.rows, seal)?;
        let segment = inventory.producer_segment_seal.as_ref()
            .ok_or("Blob producer tree requires its original V2 segment seal")?;
        if !has_segment_manifest || segment.format_version != 2
            || u64::from(segment.segment_count) != inventory.rows.div_ceil(256)
            || segment.root_sha256.len() != 32 {
            return Err("Blob producer tree requires its original V2 metadata receipt".into());
        }
    }
    if let Some(base) = base {
        if original_tree_root(base)?.is_some() && inventory.producer_tree_seal.is_none() {
            return Err("Blob APPEND cannot omit its inherited tree commitment".into());
        }
    }
    Ok(())
}

async fn read_segment_manifest(object: &ExactObject) -> Result<Vec<u8>, String> {
    if object.size() == 0 || object.size() > 1024 {
        return Err("Original Blob segment manifest exceeds its bounded metadata extent".into());
    }
    let mut stream = object.stream_range(0..object.size(), object.size() as usize).await
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::with_capacity(object.size() as usize);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| error.to_string())?;
        if bytes.len().checked_add(chunk.len()).is_none_or(|end| end > object.size() as usize) {
            return Err("Original Blob segment manifest exceeds its exact retained extent".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 != object.size() {
        return Err("Original Blob segment manifest is truncated".into());
    }
    Ok(bytes)
}

fn segment_manifest_path(intent: &str, sha: &[u8; 32]) -> String {
    format!("_pangrova/blob-segments/{intent}/{}.bin", crate::write::write_identity::hex_digest(sha))
}

fn validate_parent_segment_receipt(base: &LanceBlobAppendBase, receipt: &LanceReadObjectReceipt,
        object: &ExactObject, bytes: &[u8], intent: &str, field: i32) -> Result<(), String> {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    if receipt.relative_path != segment_manifest_path(intent, &digest)
        || digest32(receipt.content_sha256.as_ref())? != digest
        || receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(object.size()) {
        return Err("Original Blob parent segment receipt differs from its exact bytes".into());
    }
    require_parent_segment_manifest(bytes, field, base.rows,
        original_segment_root(base)?.ok_or("Missing retained parent segment root")?)
        .map_err(|error| error.to_string())
}

/// Decode only the optional segment commitment from the original retained parent receipt.
fn original_segment_root(base: &LanceBlobAppendBase) -> Result<Option<(u32, [u8; 32])>, String> {
    base.field_segment_seal.as_ref().map(|seal| {
        if seal.format_version != 2 || u64::from(seal.segment_count) != base.rows.div_ceil(256)
            || seal.segment_count == 0 {
            return Err("Invalid original Blob parent segment seal format or extent".to_owned());
        }
        let root = seal.root_sha256.as_slice().try_into()
            .map_err(|_| "Missing original Blob parent segment root".to_owned())?;
        Ok((seal.segment_count, root))
    }).transpose()
}

/// A typed accepted successor carries only the original current metadata and
/// authenticated partial tail, never the complete historical DATA/MEDIA roster.
pub(crate) type ExtentPacks = (crate::blob::extent_pack_read::AcceptedPack, Vec<crate::blob::extent_pack_read::AcceptedPack>);
pub(crate) fn successor_receipts<'a>(base:&'a LanceBlobAppendBase,witness:&'a LanceBlobExtentSuccessorWitness)
        ->Result<Vec<&'a LanceReadObjectReceipt>,String>{
    use crate::table::managed_reference::{validate_extent_snapshot,blob_extent_scope};
    use crate::blob::extent_pack_read::require_member;
    let accepted=base.snapshot.as_ref().ok_or("Missing typed original APPEND parent")?;
    validate_extent_snapshot(accepted)?;
    let scope=blob_extent_scope(accepted)?;
    let root=base.extent_root.as_ref().ok_or("Missing typed parent root")?;
    let pack=base.extent_pack.as_ref().ok_or("Missing typed parent pack")?;
    let selected=base.receipts.as_ref().ok_or("Missing typed parent manifest cohort")?;
    let manifest=selected.manifest.as_ref().ok_or("Missing typed parent manifest")?;
    if base.closure_profile!=2 || selected.closure_profile!=2 || !selected.objects.is_empty()
        || selected.selected_membership_sha256.is_some() || selected.complete_membership_sha256.is_some()
        || selected.complete_data_objects!=0 || !selected.physical_projection.is_empty()
        || selected.extent_root.is_some() || selected.extent_pack.is_some() || !selected.member_proofs.is_empty()
        || !selected.extent_role_sha256.is_empty()
        || base.rows==0 || base.rows>=1u64<<32 || base.rows!=root.rows || base.blob_field_id!=root.blob_field_id
        || base.blob_field_id.is_none_or(|id|id<0) || base.semantic_schema_sha256.len()!=32
        || !base.field_rows_sha256.is_empty() || base.field_segment_seal.is_some() || base.field_tree_seal.is_some()
        || base.segment_manifest.is_some() || !base.legacy_origins.is_empty()
        || root.version!=accepted.version || root.source_scope_sha256!=scope
        || root.pack_bytes==0 || root.pack_bytes>1024*1024
        || manifest.relative_path!=accepted.manifest_relative_path
        || manifest.content_sha256!=accepted.manifest_sha256
        || manifest.revision.as_ref().and_then(|r|r.size_bytes)!=Some(accepted.size_bytes)
        || witness.tail_receipts.len()!=witness.tail_proofs.len() || witness.tail_receipts.len()>512
        || (base.rows%256==0)!=witness.tail_receipts.is_empty() || witness.ancestors.len()>128
    { return Err("Original typed APPEND parent or bounded tail differs".into()) }
    fn check_pack(source:&AcceptedSourceSnapshotRef,root:&crate::canonical::pangrova::protocol::v2::LanceBlobExtentRoot,
            receipt:&LanceReadObjectReceipt)->Result<(),String>{
        let digest=digest32(receipt.content_sha256.as_ref())?;
        let intent=crate::write::write_identity::hex_digest(&root.publication_intent_sha256);
        let expected=format!("_pangrova/blob-extents/{}/{}.bin",source.membership_id,
            crate::write::write_identity::hex_digest(&digest));
        if root.format_version!=1 || root.publication_intent_sha256.len()!=32 || intent!=source.membership_id
            || root.pack_sha256!=digest || receipt.relative_path!=expected
            || receipt.revision.as_ref().and_then(|r|r.size_bytes)!=Some(root.pack_bytes){
            return Err("Typed pack differs from exact accepted receipt".into())
        }
        Ok(())
    }
    check_pack(accepted,root,pack)?;
    let mut receipts=vec![manifest,pack];
    let mut paths=HashSet::from([manifest.relative_path.as_str(),pack.relative_path.as_str()]);
    let mut previous="";
    let mut tail_bytes=0u64;
    for (receipt,proof) in witness.tail_receipts.iter().zip(&witness.tail_proofs){
        if receipt.relative_path.as_str()<=previous || !paths.insert(receipt.relative_path.as_str()){
            return Err("Typed parent tail must be exact ordered distinct paths".into())
        }
        previous=&receipt.relative_path;
        require_member(accepted,root,receipt,proof)?;
        tail_bytes=tail_bytes.checked_add(receipt.revision.as_ref().and_then(|r|r.size_bytes)
            .ok_or("Missing typed tail bytes")?).filter(|b|*b<=256*1024*1024).ok_or("Typed parent tail exceeds bound")?;
        receipts.push(receipt);
    }
    let mut versions=HashSet::new();
    let mut pack_bytes=root.pack_bytes;
    for reference in &witness.ancestors{
        let snapshot=reference.snapshot.as_ref().ok_or("Missing typed ancestor snapshot")?;
        validate_extent_snapshot(snapshot)?;
        let ancestor_root=reference.root.as_ref().ok_or("Missing typed ancestor root")?;
        let ancestor_pack=reference.pack.as_ref().ok_or("Missing typed ancestor pack")?;
        if blob_extent_scope(snapshot)?!=scope || snapshot.version>=accepted.version
            || !versions.insert(snapshot.version) || !paths.insert(ancestor_pack.relative_path.as_str())
            || ancestor_root.version!=snapshot.version || ancestor_root.source_scope_sha256!=scope
            || ancestor_root.pack_bytes==0 || ancestor_root.pack_bytes>1024*1024
        { return Err("Typed ancestor differs from exact accepted source".into()) }
        check_pack(snapshot,ancestor_root,ancestor_pack)?;
        pack_bytes=pack_bytes.checked_add(ancestor_root.pack_bytes).filter(|b|*b<=8*1024*1024)
            .ok_or("Typed ancestor pack budget exhausted")?;
        receipts.push(ancestor_pack);
    }
    Ok(receipts)
}

async fn reopen_extent_parent(source:&impl BlobReadSource,base:&LanceBlobAppendBase,witness:&LanceBlobExtentSuccessorWitness,
        metadata_budget:u64)->Result<(ManagedBlobParent,ExtentPacks),String>{
    successor_receipts(base,witness)?;
    let accepted=base.snapshot.as_ref().unwrap();
    let root=base.extent_root.as_ref().unwrap();
    let pack=base.extent_pack.as_ref().unwrap();
    let prior=crate::blob::extent_pack_read::AcceptedPack::open(accepted,root,pack,&source.open(pack).await?).await?;
    let mut ancestors=Vec::with_capacity(witness.ancestors.len());
    for reference in &witness.ancestors{
        ancestors.push(open_extent_reference(source,reference).await?);
    }
    let mut selected=HashMap::new();
    for receipt in &witness.tail_receipts{
        let exact=source.open(receipt).await?;
        if digest_object_window(&exact,1024*1024).await.map_err(|e|e.to_string())?!=digest32(receipt.content_sha256.as_ref())?
            || selected.insert((None,exact.location().clone()),exact).is_some(){
            return Err("Original partial parent tail differs from its exact receipt".into())
        }
    }
    let manifest=source.open(base.receipts.as_ref().unwrap().manifest.as_ref().unwrap()).await?;
    let original=ManagedBlobExtentParentExpectation{
        membership:&accepted.membership_id,version:accepted.version,rows:base.rows,
        manifest_sha256:digest32(accepted.manifest_sha256.as_ref())?,
        physical_schema_sha256:digest32(accepted.physical_schema_sha256.as_ref())?,
        semantic_schema_sha256:base.semantic_schema_sha256.as_slice().try_into()
            .map_err(|_|"Missing original typed semantic identity")?,
        field_id:base.blob_field_id.unwrap(),metadata_budget,
    };
    let parent=ManagedBlobParent::reopen_extent(source.root().clone(),manifest,selected,&original).await
        .map_err(|e|e.to_string())?;
    Ok((parent,(prior,ancestors)))
}
pub(crate) async fn reopen_s3_extent_parent(storage:&StorageContext,source:&RetainedSource<'_>,
        base:&LanceBlobAppendBase,witness:&LanceBlobExtentSuccessorWitness,catalog:&CatalogExecutionBinding,
        tenant:&str,dataset:&str,scope:&[u8],metadata_budget:u64)->Result<(ManagedBlobParent,ExtentPacks),String>{
    let accepted=base.snapshot.as_ref().ok_or("Missing original typed parent")?;
    if accepted.catalog.as_ref()!=Some(catalog)||accepted.tenant_id!=tenant||accepted.dataset_uri!=dataset
        ||accepted.exact_revision_scope_sha256!=scope||!dataset.starts_with("s3://"){
        return Err("Typed parent differs from its exact catalog and provider owner".into())
    }
    storage.require_binding(catalog,tenant)?;
    storage.require_source_revision_scope(dataset,scope)?;
    reopen_extent_parent(source,base,witness,metadata_budget).await
}
pub(crate) fn retained_extent_roster<'a>(base:&'a LanceBlobAppendBase,witness:&'a LanceBlobExtentSuccessorWitness,
        media:Option<&'a OriginalArrowRetainedMediaInput>)->Result<Vec<&'a LanceReadObjectReceipt>,String>{
    let mut roster=successor_receipts(base,witness)?;
    if let Some(media)=media{
        require_extent_retained_media(base,media)?;
        let selection=media.selection.as_ref().unwrap();
        for receipt in selection.descriptor_objects.iter().chain(media.payload.iter()){
            if let Some(prior)=roster.iter().find(|prior|prior.relative_path==receipt.relative_path){
                if *prior!=receipt{return Err("Typed retained MEDIA conflicts with original parent receipt".into())}
            }else{roster.push(receipt);}
        }
    }
    if roster.len()>642{return Err("Typed retained MEDIA exceeds original finite joined parent roster".into())}
    Ok(roster)
}

pub(crate) async unsafe fn reopen_oss_extent_parent(base:&LanceBlobAppendBase,witness:&LanceBlobExtentSuccessorWitness,
        media:Option<&OriginalArrowRetainedMediaInput>,owners:&mut[LanceCJoinedReadOwner],task:Arc<JoinedReadTask>,metadata_budget:u64)
        ->Result<(ManagedBlobParent,ExtentPacks,Option<RetainedBlobAppendInput>),String>{
    let roster=retained_extent_roster(base,witness,media)?;
    let accepted=base.snapshot.as_ref().unwrap();
    let source=unsafe{NativeJoinedBlobSource::take_root(&accepted.dataset_uri,&accepted.exact_revision_scope_sha256,
        &roster,owners,task,642)}?;
    let (parent,packs)=reopen_extent_parent(&source,base,witness,metadata_budget).await?;
    let resolved=if let Some(media)=media{Some(resolve_oss_retained_append_input(&source,base,media).await?)}
        else{None};
    Ok((parent,packs,resolved))
}

/// Reopen the original accepted V289 parent on the already admitted joined
/// source owner. The original full selected digest and every actual retained
/// byte are checked; neither a current object lookup nor a new lease is issued.
pub(crate) async fn reopen_blob_append_parent(
    storage: &StorageContext, source: &RetainedSource<'_>, base: &LanceBlobAppendBase,
    catalog: &CatalogExecutionBinding, tenant: &str, dataset_uri: &str, scope: &[u8],
    metadata_budget: u64,
) -> Result<ManagedBlobParent, String> {
    let accepted = base.snapshot.as_ref().ok_or("Missing original Blob APPEND parent")?;
    if base.closure_profile != 0 || base.extent_root.is_some() || base.extent_pack.is_some() || !base.legacy_origins.is_empty() {
        return Err("Extent-pack parent is not admitted by the original flat Blob APPEND".into());
    }
    let selected = base.receipts.as_ref().ok_or("Missing original Blob APPEND complete membership")?;
    crate::table::managed_reference::require_legacy_receipts(selected)?;
    validate(accepted, dataset_uri, accepted.version)?;
    let field_id = base.blob_field_id.filter(|id| *id >= 0)
        .ok_or("Missing stable original Blob field")?;
    if accepted.catalog.as_ref() != Some(catalog) || accepted.tenant_id != tenant
        || accepted.exact_revision_scope_sha256 != scope || !dataset_uri.starts_with("s3://")
        || base.rows == 0 || base.rows >= 4096 || !selected.physical_projection.is_empty()
        || selected.objects.is_empty() || selected.objects.len() >= 256
        || selected.complete_data_objects != selected.objects.len() as u64 {
        return Err("Blob APPEND parent differs from its original accepted selection".into());
    }
    let tree_root = original_tree_root(base)?;
    let digest = digest32(selected.complete_membership_sha256.as_ref())?;
    if digest32(selected.selected_membership_sha256.as_ref())? != digest
        || lance_object_membership_digest(dataset_uri, scope, &selected.objects)? != digest {
        return Err("Blob APPEND parent membership differs from the original retained seal".into());
    }
    storage.require_binding(catalog, tenant)?;
    storage.require_source_revision_scope(dataset_uri, scope)?;
    let manifest = manifest_input(source, accepted, selected.manifest.as_ref()
        .ok_or("Missing original Blob parent manifest")?).await?.manifest;
    let mut receipts = HashMap::new();
    let mut total = 0u64;
    for receipt in &selected.objects {
        if !receipt.relative_path.starts_with("data/") && !receipt.relative_path.starts_with("_blobs/") {
            return Err("Blob APPEND parent contains a non-media ordinary member".into());
        }
        let exact = BlobReadSource::open(source, receipt).await?;
        total = total.checked_add(exact.size()).filter(|bytes| *bytes < 256 * 1024 * 1024)
            .ok_or("Blob APPEND parent exceeds its existing read cohort")?;
        if digest_object_window(&exact, 1024 * 1024).await.map_err(|e| e.to_string())?
                != digest32(receipt.content_sha256.as_ref())?
            || receipts.insert((None, exact.location().clone()), exact).is_some() {
            return Err("Blob APPEND parent differs from its exact retained bytes".into());
        }
    }
    if let Some(receipt) = base.segment_manifest.as_ref() {
        let exact = source.open(receipt).await?;
        if manifest.size().checked_add(exact.size()).filter(|size| *size <= metadata_budget).is_none() {
            return Err("Original Blob parent metadata exceeds its existing budget".into());
        }
        let bytes = read_segment_manifest(&exact).await?;
        validate_parent_segment_receipt(base, receipt, &exact, &bytes, &accepted.membership_id, field_id)?;
    }
    let original = ManagedBlobParentExpectation {
        membership: &accepted.membership_id, version: accepted.version, rows: base.rows,
        manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
        physical_schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
        semantic_schema_sha256: base.semantic_schema_sha256.as_slice().try_into()
            .map_err(|_| "Missing original Blob parent semantic identity")?,
        rows_digest: base.field_rows_sha256.as_slice().try_into()
            .map_err(|_| "Missing original Blob parent row seal")?,
        segment_root: original_segment_root(base)?,
        tree_root,
        field_id, metadata_budget,
    };
    ManagedBlobParent::reopen(source.root.clone(), manifest, receipts, &original).await
        .map_err(|error| error.to_string())
}

/// Private original OSS APPEND parent. The actual joined host supplies all and only
/// the already accepted immutable parent receipts; no provider discovery or PUT.
pub(crate) async unsafe fn reopen_oss_blob_append_parent(
    base: &LanceBlobAppendBase, owners: &mut [LanceCJoinedReadOwner], task: Arc<JoinedReadTask>,
    metadata_budget: u64,
) -> Result<(ManagedBlobParent, NativeJoinedBlobSource), String> {
    let accepted = base.snapshot.as_ref().ok_or("Missing original Blob APPEND parent")?;
    if base.closure_profile != 0 || base.extent_root.is_some() || base.extent_pack.is_some() || !base.legacy_origins.is_empty() {
        return Err("Extent-pack parent is not admitted by the original flat Blob APPEND".into());
    }
    let selected = base.receipts.as_ref().ok_or("Missing original Blob APPEND complete membership")?;
    crate::table::managed_reference::require_legacy_receipts(selected)?;
    let dataset_uri = accepted.dataset_uri.as_str();
    let scope = accepted.exact_revision_scope_sha256.as_slice();
    validate_joined_ordinary(accepted, dataset_uri, accepted.version, Provider::Oss)?;
    if metadata_budget < 64 * 1024 || metadata_budget > 8 * 1024 * 1024 {
        return Err("Original OSS Blob APPEND metadata exceeds its existing grant".into());
    }
    let field_id = base.blob_field_id.filter(|id| *id >= 0)
        .ok_or("Missing stable original Blob field")?;
    if base.rows == 0 || base.rows >= 4096 || !selected.physical_projection.is_empty()
        || selected.objects.is_empty() || selected.objects.len() >= 256
        || selected.complete_data_objects != selected.objects.len() as u64 {
        return Err("Blob APPEND parent differs from its original accepted selection".into());
    }
    let tree_root = original_tree_root(base)?;
    let digest = digest32(selected.complete_membership_sha256.as_ref())?;
    if digest32(selected.selected_membership_sha256.as_ref())? != digest
        || lance_object_membership_digest(dataset_uri, scope, &selected.objects)? != digest {
        return Err("Blob APPEND parent membership differs from the original retained seal".into());
    }
    let original_manifest = selected.manifest.as_ref().ok_or("Missing original Blob parent manifest")?;
    let revision = original_manifest.revision.as_ref().ok_or("Missing original Blob parent manifest version")?;
    if revision.provider != Provider::Oss as i32 || revision.scope_sha256 != scope
        || revision.size_bytes != Some(accepted.size_bytes)
        || original_manifest.relative_path != accepted.manifest_relative_path
        || digest32(original_manifest.content_sha256.as_ref())? != digest32(accepted.manifest_sha256.as_ref())? {
        return Err("Blob APPEND parent manifest differs from its original immutable receipt".into());
    }
    let mut roster = vec![original_manifest];
    roster.extend(selected.objects.iter());
    if let Some(receipt) = base.segment_manifest.as_ref() { roster.push(receipt); }
    if owners.len() != roster.len() {
        return Err("Original OSS Blob APPEND requires its exact finite parent roster".into());
    }
    let source = unsafe { NativeJoinedBlobSource::take_root(dataset_uri, scope, &roster, owners, task,
        256 + usize::from(base.segment_manifest.is_some())) }?;
    let manifest = source.open(original_manifest).await?;
    let mut receipts = HashMap::new();
    let mut total = 0u64;
    for receipt in &selected.objects {
        let revision = receipt.revision.as_ref().ok_or("Missing original Blob APPEND member version")?;
        if revision.provider != Provider::Oss as i32 || revision.scope_sha256 != scope
            || (!receipt.relative_path.starts_with("data/") && !receipt.relative_path.starts_with("_blobs/")) {
            return Err("Blob APPEND parent contains a non-media ordinary member".into());
        }
        let exact = source.open(receipt).await?;
        total = total.checked_add(exact.size()).filter(|bytes| *bytes < 256 * 1024 * 1024)
            .ok_or("Blob APPEND parent exceeds its existing read cohort")?;
        if digest_object_window(&exact, 1024 * 1024).await.map_err(|e| e.to_string())?
                != digest32(receipt.content_sha256.as_ref())?
            || receipts.insert((None, exact.location().clone()), exact).is_some() {
            return Err("Blob APPEND parent differs from its exact retained bytes".into());
        }
    }
    if let Some(receipt) = base.segment_manifest.as_ref() {
        let exact = source.open(receipt).await?;
        if manifest.size().checked_add(exact.size()).filter(|size| *size <= metadata_budget).is_none() {
            return Err("Original Blob parent metadata exceeds its existing budget".into());
        }
        let bytes = read_segment_manifest(&exact).await?;
        validate_parent_segment_receipt(base, receipt, &exact, &bytes, &accepted.membership_id, field_id)?;
    }
    let original = ManagedBlobParentExpectation {
        membership: &accepted.membership_id, version: accepted.version, rows: base.rows,
        manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
        physical_schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
        semantic_schema_sha256: base.semantic_schema_sha256.as_slice().try_into()
            .map_err(|_| "Missing original Blob parent semantic identity")?,
        rows_digest: base.field_rows_sha256.as_slice().try_into()
            .map_err(|_| "Missing original Blob parent row seal")?,
        segment_root: original_segment_root(base)?,
        tree_root,
        field_id, metadata_budget,
    };
    let parent = ManagedBlobParent::reopen(source.root().clone(), manifest, receipts, &original).await
        .map_err(|error| error.to_string())?;
    Ok((parent, source))
}



/// This bounded observation reads exact member versions only. No live stage,
/// provider PUT, latest-version discovery, or accepted catalog object is used.
async fn run_candidate(
    storage: &StorageContext, request: LanceBlobCandidateObserveRequest,
) -> Result<LanceBlobCandidateObserveResult, String> {
    use crate::canonical::pangrova::protocol::v2::lance_blob_stage_inventory::member::Role;
    const MIB: u64 = 1024 * 1024;
    const MAX_CANDIDATE_READ: u64 = 768 * MIB;
    let extent=require_extent_candidate_request(&request)?;
    let observer = request.original_observer.as_ref().ok_or("Missing original independent Blob observer")?;
    let worker = observer.target_worker.as_ref().ok_or("Missing original registered observer process")?;
    let mut unissued = request.clone();
    let unissued_observer = unissued.original_observer.as_mut().unwrap();
    unissued_observer.invocation_id.clear();
    unissued_observer.request_sha256.clear();
    if observer.invocation_id.len() != 32
        || !observer.invocation_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || observer.request_sha256.len() != 32
        || observer.request_sha256.as_slice() != Sha256::digest(unissued.encode_to_vec()).as_slice()
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty() {
        return Err("Independent Blob observer differs from its original canonical invocation".into());
    }
    let stage = request.stage.as_ref().ok_or("Missing original Blob invocation")?;
    let selection = request.selection.as_ref().ok_or("Missing original Blob candidate selection")?;
    let inventory = selection.inventory.as_ref().ok_or("Missing original SDK sealed inventory")?;
    let catalog = stage.catalog.as_ref().ok_or("Missing original Blob catalog authority")?;
    let security = stage.security.as_ref().ok_or("Missing original Blob security authority")?;
    let sha = |value: &[u8]| -> Result<[u8; 32], String> {
        value.try_into().map_err(|_| "Original Blob digest length differs".into())
    };
    if stage.input.is_some() || !stage.retirement_response_sha256.is_empty()
        || stage.execution_id.is_empty() || stage.invocation_id.len() != 32
        || stage.request_sha256.len() != 32 || stage.exact_revision_scope_sha256.len() != 32
        || stage.control_epoch == 0 || stage.execution_owner.is_none()
        || security.tenant_id.is_empty() || security.principal.is_empty()
        || !stage.dataset_uri.starts_with("s3://") || selection.retirement_response_sha256.len() != 32
        || stage.publication_intent_sha256 != inventory.publication_intent_sha256
        || inventory.version != selection.append_base.as_ref()
            .and_then(|base| base.snapshot.as_ref()).map(|snapshot| snapshot.version)
            .unwrap_or(0).checked_add(1).ok_or("Blob candidate version overflow")?
        || inventory.rows == 0 || inventory.rows > if stage.extent_successor_witness.is_some(){1u64<<32}else{4096}
        || inventory.blob_field_ids.len() != 1 || inventory.blob_field_ids[0] < 0
        || selection.metadata_budget_bytes < 64 * 1024 || selection.metadata_budget_bytes > 8 * MIB
        || selection.data_and_media.is_empty() || selection.data_and_media.len() > 256
        || inventory.members.len() != selection.data_and_media.len() + 2
            + usize::from(selection.segment_manifest.is_some()) + usize::from(extent)
    {
        return Err("Invalid bounded original managed Blob candidate selection".into());
    }
    if !extent { require_tree_profile(inventory, selection.append_base.as_ref(), selection.segment_manifest.is_some())?; }
    let intent = crate::write::write_identity::hex_digest(&sha(&inventory.publication_intent_sha256)?);
    let transaction_id = uuid::Uuid::from_slice(&inventory.transaction_uuid).map_err(|error| error.to_string())?;
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_source_revision_scope(&stage.dataset_uri, &stage.exact_revision_scope_sha256)?;
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let source = joined_source_at(storage, &stage.dataset_uri, &stage.exact_revision_scope_sha256,
            stage.deadline_epoch_ms, MAX_CANDIDATE_READ, task.clone())?;
        let (parent,packs)=if let Some(base)=selection.append_base.as_ref(){
            if let Some(witness)=stage.extent_successor_witness.as_ref(){
                let (parent,packs)=reopen_s3_extent_parent(storage,&source,base,witness,catalog,&security.tenant_id,
                    &stage.dataset_uri,&stage.exact_revision_scope_sha256,selection.metadata_budget_bytes).await?;
                (Some(parent),Some(packs))
            }else{
                let mut original=base.clone(); if extent{original.legacy_origins.clear();}
                (Some(reopen_blob_append_parent(storage,&source,&original,catalog,&security.tenant_id,
                    &stage.dataset_uri,&stage.exact_revision_scope_sha256,selection.metadata_budget_bytes).await?),None)
            }
        }else{(None,None)};
        let mut seal = Sha256::new();
        seal.update(if extent {b"pangrova.lance.managed-blob.members.v2\0"} else {b"pangrova.lance.managed-blob.members.v1\0"});
        seal.update((inventory.members.len() as u32).to_be_bytes());
        let mut manifest = None;
        let mut transaction = None;
        let mut manifest_sha = None;
        let mut transaction_sha = None;
        let mut segment_manifest = None;
        let mut extent_pack = None;
        let mut metadata_bytes = 0_u64;
        let mut data_bytes = 0_u64;
        let mut selected = selection.data_and_media.iter();
        let mut objects = parent.as_ref().map(|base| base.receipts.clone()).unwrap_or_default();
        let mut prior = "";
        for (ordinal,member) in inventory.members.iter().enumerate() {
            if (prior >= member.relative_path.as_str() && !(extent && ordinal+1==inventory.members.len())) || member.size_bytes == 0 || member.size_bytes > 64 * MIB {
                return Err("Original Blob candidate member ordinal or length differs".into());
            }
            prior = member.relative_path.as_str();
            let role = Role::try_from(member.role).map_err(|_| "Unknown original Blob candidate role")?;
            let receipt = match role {
                Role::Manifest => selection.manifest.as_ref().ok_or("Missing original manifest receipt")?,
                Role::Transaction => selection.transaction.as_ref().ok_or("Missing original transaction receipt")?,
                Role::SegmentManifest => selection.segment_manifest.as_ref().ok_or("Missing original segment manifest receipt")?,
                Role::ExtentPack if extent && ordinal+1==inventory.members.len() => selection.extent_pack.as_ref().ok_or("Missing original extent pack")?,
                Role::Data | Role::Media => selected.next().ok_or("Missing original data/media receipt")?,
                _ => return Err("Invalid original Blob candidate member role".into()),
            };
            if receipt.relative_path != member.relative_path
                || receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(member.size_bytes)
                || digest32(receipt.content_sha256.as_ref())? != sha(&member.sha256)? {
                return Err("Exact candidate receipt differs from original sealed member".into());
            }
            let exact = source.open(receipt).await?;
            // One bounded mebibyte avoids per-64 KiB backend calls for
            // large staged carriers, retaining the existing joined range grant.
            let segment_bytes = if role == Role::SegmentManifest { Some(read_segment_manifest(&exact).await?) }
                else { None };
            let pack_bytes=if role==Role::ExtentPack {Some(read_extent_pack(&exact).await?)}else{None};
            let digest: [u8; 32] = if let Some(bytes) = segment_bytes.as_ref().or(pack_bytes.as_ref()) {
                Sha256::digest(bytes).into()
            } else { digest_object_window(&exact, MIB as usize).await.map_err(|error| error.to_string())? };
            if digest != sha(&member.sha256)? || exact.size() != member.size_bytes {
                return Err("Retained candidate actual content differs from original SDK member".into());
            }
            seal.update((member.role as u32).to_be_bytes());
            seal.update((member.relative_path.len() as u32).to_be_bytes());
            seal.update(member.relative_path.as_bytes());
            seal.update(exact.size().to_be_bytes());
            seal.update(digest);
            match role {
                Role::Manifest => {
                    if manifest.replace(exact).is_some() { return Err("Repeated exact candidate manifest".into()); }
                    manifest_sha = Some(digest);
                    metadata_bytes += member.size_bytes;
                }
                Role::Transaction => {
                    if transaction.replace(exact).is_some() { return Err("Repeated exact candidate transaction".into()); }
                    transaction_sha = Some(digest);
                    metadata_bytes += member.size_bytes;
                }
                Role::SegmentManifest => {
                    if receipt.relative_path != segment_manifest_path(&intent, &digest)
                        || inventory.producer_segment_seal.is_none()
                        || segment_manifest.replace(segment_bytes.ok_or("Missing segment manifest bytes")?).is_some() {
                        return Err("Invalid original retained segment manifest".into());
                    }
                    metadata_bytes += member.size_bytes;
                }
                Role::ExtentPack if extent => {
                    if extent_pack.replace(pack_bytes.ok_or("Missing actual extent pack")?).is_some(){return Err("Repeated extent pack".into())}
                    metadata_bytes += member.size_bytes;
                }
                Role::Data | Role::Media => {
                    data_bytes += member.size_bytes;
                    if objects.insert((None, exact.location().clone()), exact).is_some() {
                        return Err("Blob candidate repeats an original exact retained object".into());
                    }
                }
                _ => unreachable!(),
            }
        }
        let observed_inventory: [u8; 32] = seal.finalize().into();
        if selected.next().is_some() || segment_manifest.is_some() != selection.segment_manifest.is_some()
            || (!extent && selection.append_base.as_ref().is_some_and(|base| base.segment_manifest.is_some() && segment_manifest.is_none()))
            || extent_pack.is_some()!=extent
            || metadata_bytes > selection.metadata_budget_bytes
            || data_bytes == 0 || data_bytes > 256 * MIB
            || metadata_bytes + data_bytes != inventory.total_bytes
            || observed_inventory != sha(&inventory.inventory_sha256)? {
            return Err("Actual retained closure differs from original SDK stage inventory".into());
        }
        // Independently reselect the original SDK source before comparing
        // the candidate External descriptor, including its exact byte offset.
        let mut external=None;
        if let Some(media)=selection.retained_media.as_ref().filter(|value|extent||value.external_reference){
            let base=selection.append_base.as_ref().ok_or("Missing original retained Blob parent")?;
            let resolved=resolve_retained_append_input(&source,base,media).await?;
            external=resolved.source.external_requirement().map_err(|error|error.to_string())?;
            if extent&&external.is_some(){
                let object=resolved.source.object;
                let key=(None,object.location().clone());
                if let Some(prior)=objects.get(&key){
                    if prior.blob_receipt()!=object.blob_receipt()||prior.size()!=object.size(){
                        return Err("Typed external reference differs from its retained original object".into())
                    }
                }else{objects.insert(key,object);}
            }
        }
        let original = ManagedBlobCandidateExpectation {
            external,
            intent: &intent, transaction_id, timestamp_nanos: u128::from(inventory.timestamp_nanos),
            rows: inventory.rows, manifest_sha256: manifest_sha.ok_or("Missing observed manifest hash")?,
            transaction_sha256: transaction_sha.ok_or("Missing observed transaction hash")?,
            physical_schema_sha256: sha(&inventory.physical_schema_sha256)?,
            semantic_schema_sha256: sha(&inventory.semantic_schema_sha256)?,
            blob_field_ids: inventory.blob_field_ids.clone(),
            metadata_budget: selection.metadata_budget_bytes,
        };
        let observation = crate::blob::managed_write::observe_managed_blob_candidate_profile(&source.root,
            manifest.ok_or("Missing observed manifest")?, transaction.ok_or("Missing observed transaction")?,
            objects, &original, parent.as_ref(), extent).await.map_err(|error| error.to_string())?;
        if let Some(bytes) = segment_manifest.as_ref() {
            observation.require_segment_manifest(inventory.blob_field_ids[0], bytes)
                .map_err(|error| error.to_string())?;
        }
        if let Some(file) = selection.retained_file.as_ref() {
            let base = selection.append_base.as_ref().ok_or("Missing retained FILE APPEND parent")?;
            let source = file.source_snapshot.as_ref().ok_or("Missing retained FILE source")?;
            let revision = file.revision.as_ref().ok_or("Missing retained FILE revision")?;
            let size = revision.size_bytes.ok_or("Missing retained FILE size")?;
            if selection.retained_media.is_some() || file.execution_id != stage.execution_id
                || file.source_hold_id != format!("stage-file-read:{}", stage.execution_id)
                || source.tenant_id != security.tenant_id || !(1..=8 * MIB).contains(&size)
                || revision.version_id.is_empty() || revision.scope_sha256.len() != 32
                || !file.exact_locator.starts_with("pangrova-blob://exact/") {
                return Err("Retained FILE candidate differs from its original source".into());
            }
            // Observe the actual appended SDK value independently of the
            // producing Worker, without reopening the external source.
            observation.require_retained_append(base.blob_field_id.ok_or("Missing Blob destination field")?,
                base.rows, size, digest32(file.content_sha256.as_ref())?)
                .map_err(|error| error.to_string())?;
        }
        if let Some(media) = selection.retained_media.as_ref() {
            let base = selection.append_base.as_ref().ok_or("Missing retained media candidate parent")?;
            let source_cell = media.selection.as_ref().ok_or("Missing original retained media candidate cell")?;
            if media.execution_id != stage.execution_id || source_cell.accepted_snapshot != base.snapshot
                || source_cell.field_id != base.blob_field_id.ok_or("Missing original retained media field")?
                || media.range_length == 0 || media.range_length > 64 * MIB - 64 * 1024 {
                return Err("Retained media candidate differs from its original selected row".into());
            }
            // Independent observer does not fetch the old media again merely to
            // recreate evidence: the original range witness is in the sealed input.
            observation.require_retained_append(source_cell.field_id, base.rows, media.range_length,
                digest32(media.range_sha256.as_ref())?).map_err(|error| error.to_string())?;
        }
        let schema = arrow_schema::Schema::from(&observation.manifest.schema);
        Ok(LanceBlobCandidateObserveResult {
            selection_sha256: Sha256::digest(selection.encode_to_vec()).to_vec(),
            inventory_sha256: observed_inventory.to_vec(),
            physical_schema_sha256: crate::read::physical_file::physical_shape_digest(&schema)
                .map_err(|error| error.to_string())?.to_vec(),
            semantic_schema_sha256: SemanticSchemaIdentityV3::from_arrow(&schema).digest().to_vec(),
            field_rows: if let Some(pack)=extent_pack.as_ref(){observed_extent_field(&observation,stage,selection,pack,packs)?}else{observed_field_rows(&observation, inventory)?},
            rows: observation.manifest.next_row_id, sdk_joined: true,
            original_observer: request.original_observer.clone(), closure_profile: if extent {2}else{0},
        })
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(stage.deadline_epoch_ms)?;
    result
}

// Independent private OSS observer accepts only the original version-one CREATE.
fn validate_initial_oss_candidate(request: &LanceBlobCandidateObserveRequest) -> Result<(), String> {
    let extent=require_extent_candidate_request(request)?;
    const MIB: u64 = 1024 * 1024;
    let observer = request.original_observer.as_ref().ok_or("Missing original independent Blob observer")?;
    let worker = observer.target_worker.as_ref().ok_or("Missing original registered observer process")?;
    let mut unissued = (*request).clone();
    let unissued_observer = unissued.original_observer.as_mut().unwrap();
    unissued_observer.invocation_id.clear();
    unissued_observer.request_sha256.clear();
    if observer.invocation_id.len() != 32
        || !observer.invocation_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || observer.request_sha256.len() != 32
        || observer.request_sha256.as_slice() != Sha256::digest(unissued.encode_to_vec()).as_slice()
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty() {
        return Err("Independent Blob observer differs from its original canonical invocation".into());
    }
    let stage = request.stage.as_ref().ok_or("Missing original Blob invocation")?;
    let selection = request.selection.as_ref().ok_or("Missing original Blob candidate selection")?;
    let inventory = selection.inventory.as_ref().ok_or("Missing original SDK sealed inventory")?;
    stage.catalog.as_ref().ok_or("Missing original Blob catalog authority")?;
    let security = stage.security.as_ref().ok_or("Missing original Blob security authority")?;
    if stage.input.is_some() || !stage.retirement_response_sha256.is_empty()
        || stage.execution_id.is_empty() || stage.invocation_id.len() != 32
        || stage.request_sha256.len() != 32 || stage.exact_revision_scope_sha256.len() != 32
        || stage.control_epoch == 0 || stage.execution_owner.is_none()
        || security.tenant_id.is_empty() || security.principal.is_empty()
        || !stage.dataset_uri.starts_with("oss://")
        || selection.append_base.is_some() || selection.retained_media.is_some() || selection.retained_file.is_some()
        || selection.retirement_response_sha256.len() != 32
        || stage.publication_intent_sha256 != inventory.publication_intent_sha256
        || inventory.version != 1
        || inventory.rows == 0 || inventory.rows > 4096
        || inventory.blob_field_ids.len() != 1 || inventory.blob_field_ids[0] < 0
        || selection.metadata_budget_bytes < 64 * 1024 || selection.metadata_budget_bytes > 8 * MIB
        || selection.data_and_media.is_empty() || selection.data_and_media.len() > 256
        || inventory.members.len() != selection.data_and_media.len() + 2
            + usize::from(selection.segment_manifest.is_some()) + usize::from(extent)
    {
        return Err("Invalid bounded original managed Blob candidate selection".into());
    }
    if !extent {require_tree_profile(inventory, selection.append_base.as_ref(), selection.segment_manifest.is_some())?;}
    Ok(())
}

fn validate_oss_append_candidate(request: &LanceBlobCandidateObserveRequest, retained: bool) -> Result<(), String> {
    let extent=require_extent_candidate_request(request)?;
    const MIB: u64 = 1024 * 1024;
    let observer = request.original_observer.as_ref().ok_or("Missing original independent Blob observer")?;
    let worker = observer.target_worker.as_ref().ok_or("Missing original registered observer process")?;
    let mut unissued = (*request).clone();
    let unissued_observer = unissued.original_observer.as_mut().unwrap();
    unissued_observer.invocation_id.clear();
    unissued_observer.request_sha256.clear();
    if observer.invocation_id.len() != 32
        || !observer.invocation_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || observer.request_sha256.len() != 32
        || observer.request_sha256.as_slice() != Sha256::digest(unissued.encode_to_vec()).as_slice()
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty() {
        return Err("Independent Blob observer differs from its original canonical invocation".into());
    }
    let stage = request.stage.as_ref().ok_or("Missing original Blob invocation")?;
    let selection = request.selection.as_ref().ok_or("Missing original Blob candidate selection")?;
    let inventory = selection.inventory.as_ref().ok_or("Missing original SDK sealed inventory")?;
    stage.catalog.as_ref().ok_or("Missing original Blob catalog authority")?;
    let security = stage.security.as_ref().ok_or("Missing original Blob security authority")?;
    if stage.input.is_some() || !stage.retirement_response_sha256.is_empty()
        || stage.execution_id.is_empty() || stage.invocation_id.len() != 32
        || stage.request_sha256.len() != 32 || stage.exact_revision_scope_sha256.len() != 32
        || stage.control_epoch == 0 || stage.execution_owner.is_none()
        || security.tenant_id.is_empty() || security.principal.is_empty()
        || !stage.dataset_uri.starts_with("oss://")
        || selection.append_base.is_none() || selection.retained_media.is_some() != retained
        || selection.retained_file.is_some()
        || selection.retirement_response_sha256.len() != 32
        || stage.publication_intent_sha256 != inventory.publication_intent_sha256
        || inventory.version != selection.append_base.as_ref()
            .and_then(|base| base.snapshot.as_ref()).map(|snapshot| snapshot.version)
            .ok_or("Missing original OSS Blob APPEND parent")?.checked_add(1)
            .ok_or("Blob candidate version overflow")?
        || inventory.rows == 0 || inventory.rows > if stage.extent_successor_witness.is_some(){1u64<<32}else{4096}
        || inventory.blob_field_ids.len() != 1 || inventory.blob_field_ids[0] < 0
        || selection.metadata_budget_bytes < 64 * 1024 || selection.metadata_budget_bytes > 8 * MIB
        || selection.data_and_media.is_empty() || selection.data_and_media.len() > 256
        || inventory.members.len() != selection.data_and_media.len() + 2
            + usize::from(selection.segment_manifest.is_some()) + usize::from(extent)
    {
        return Err("Invalid bounded original managed Blob candidate selection".into());
    }
    let base = selection.append_base.as_ref().ok_or("Missing original OSS Blob APPEND parent")?;
    let accepted = base.snapshot.as_ref().ok_or("Missing original accepted OSS Blob APPEND parent")?;
    if accepted.catalog!=stage.catalog || accepted.tenant_id!=security.tenant_id
        || accepted.dataset_uri!=stage.dataset_uri || accepted.exact_revision_scope_sha256!=stage.exact_revision_scope_sha256
        || base.rows==0 || base.rows>=inventory.rows{
        return Err("Original OSS Blob APPEND differs from its same source".into())
    }
    if let Some(witness)=stage.extent_successor_witness.as_ref(){
        successor_receipts(base,witness)?;
    }else{
        if base.closure_profile!=0 || base.extent_root.is_some() || base.extent_pack.is_some()
            || (!extent&&!base.legacy_origins.is_empty()){
            return Err("Legacy APPEND requires its exact original parent".into())
        }
        let receipts=base.receipts.as_ref().ok_or("Missing original OSS Blob APPEND parent receipts")?;
        crate::table::managed_reference::require_legacy_receipts(receipts)?;
        if receipts.objects.is_empty()||receipts.objects.len()>=256
            || receipts.objects.len()+selection.data_and_media.len()>256{
            return Err("Original OSS Blob APPEND differs from its exact same-source parent".into())
        }
    }
    if !extent {require_tree_profile(inventory, selection.append_base.as_ref(), selection.segment_manifest.is_some())?;}
    Ok(())
}

async fn observe_initial_oss_candidate(source: &NativeJoinedBlobSource,
        request: &LanceBlobCandidateObserveRequest) -> Result<LanceBlobCandidateObserveResult, String> {
    observe_oss_candidate(source, request, None, None).await
}

async fn observe_oss_candidate(source: &NativeJoinedBlobSource, request: &LanceBlobCandidateObserveRequest,
        parent: Option<&ManagedBlobParent>,packs:Option<ExtentPacks>) -> Result<LanceBlobCandidateObserveResult, String> {
    let extent=require_extent_candidate_request(request)?;
    use crate::canonical::pangrova::protocol::v2::lance_blob_stage_inventory::member::Role;
    const MIB: u64 = 1024 * 1024;
    let stage = request.stage.as_ref().ok_or("Missing original Blob invocation")?;
    let selection = request.selection.as_ref().ok_or("Missing original Blob candidate selection")?;
    let inventory = selection.inventory.as_ref().ok_or("Missing original SDK sealed inventory")?;
    let sha = |value: &[u8]| -> Result<[u8; 32], String> {
        value.try_into().map_err(|_| "Original Blob digest length differs".into())
    };
    let intent = crate::write::write_identity::hex_digest(&sha(&inventory.publication_intent_sha256)?);
    let transaction_id = uuid::Uuid::from_slice(&inventory.transaction_uuid).map_err(|error| error.to_string())?;
    let mut seal = Sha256::new();
    seal.update(if extent {b"pangrova.lance.managed-blob.members.v2\0"} else {b"pangrova.lance.managed-blob.members.v1\0"});
    seal.update((inventory.members.len() as u32).to_be_bytes());
    let mut manifest = None;
    let mut transaction = None;
    let mut manifest_sha = None;
    let mut transaction_sha = None;
        let mut segment_manifest = None;
        let mut extent_pack = None;
    let mut metadata_bytes = 0_u64;
    let mut data_bytes = 0_u64;
    let mut selected = selection.data_and_media.iter();
    let mut objects = parent.map(|original| original.receipts.clone()).unwrap_or_default();
    let mut prior = "";
    for (ordinal,member) in inventory.members.iter().enumerate() {
        if (prior >= member.relative_path.as_str() && !(extent && ordinal+1==inventory.members.len())) || member.size_bytes == 0 || member.size_bytes > 64 * MIB {
            return Err("Original Blob candidate member ordinal or length differs".into());
        }
        prior = member.relative_path.as_str();
        let role = Role::try_from(member.role).map_err(|_| "Unknown original Blob candidate role")?;
        let receipt = match role {
            Role::Manifest => selection.manifest.as_ref().ok_or("Missing original manifest receipt")?,
            Role::Transaction => selection.transaction.as_ref().ok_or("Missing original transaction receipt")?,
                Role::SegmentManifest => selection.segment_manifest.as_ref().ok_or("Missing original segment manifest receipt")?,
            Role::ExtentPack if extent && ordinal+1==inventory.members.len() => selection.extent_pack.as_ref().ok_or("Missing original extent pack")?,
                Role::Data | Role::Media => selected.next().ok_or("Missing original data/media receipt")?,
            _ => return Err("Invalid original Blob candidate member role".into()),
        };
        if receipt.relative_path != member.relative_path
            || receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(member.size_bytes)
            || digest32(receipt.content_sha256.as_ref())? != sha(&member.sha256)? {
            return Err("Exact candidate receipt differs from original sealed member".into());
        }
        let exact = source.open(receipt).await?;
        // One bounded mebibyte avoids per-64 KiB backend calls for
        // large staged carriers, retaining the existing joined range grant.
        let segment_bytes = if role == Role::SegmentManifest { Some(read_segment_manifest(&exact).await?) }
                else { None };
            let pack_bytes=if role==Role::ExtentPack {Some(read_extent_pack(&exact).await?)}else{None};
            let digest: [u8; 32] = if let Some(bytes) = segment_bytes.as_ref().or(pack_bytes.as_ref()) {
                Sha256::digest(bytes).into()
            } else { digest_object_window(&exact, MIB as usize).await.map_err(|error| error.to_string())? };
        if digest != sha(&member.sha256)? || exact.size() != member.size_bytes {
            return Err("Retained candidate actual content differs from original SDK member".into());
        }
        seal.update((member.role as u32).to_be_bytes());
        seal.update((member.relative_path.len() as u32).to_be_bytes());
        seal.update(member.relative_path.as_bytes());
        seal.update(exact.size().to_be_bytes());
        seal.update(digest);
        match role {
            Role::Manifest => {
                if manifest.replace(exact).is_some() { return Err("Repeated exact candidate manifest".into()); }
                manifest_sha = Some(digest);
                metadata_bytes += member.size_bytes;
            }
            Role::Transaction => {
                if transaction.replace(exact).is_some() { return Err("Repeated exact candidate transaction".into()); }
                transaction_sha = Some(digest);
                metadata_bytes += member.size_bytes;
            }
            Role::SegmentManifest => {
                if receipt.relative_path != segment_manifest_path(&intent, &digest)
                    || inventory.producer_segment_seal.is_none()
                    || segment_manifest.replace(segment_bytes.ok_or("Missing segment manifest bytes")?).is_some() {
                    return Err("Invalid original retained segment manifest".into());
                }
                metadata_bytes += member.size_bytes;
            }
            Role::ExtentPack if extent => {
                    if extent_pack.replace(pack_bytes.ok_or("Missing actual extent pack")?).is_some(){return Err("Repeated extent pack".into())}
                    metadata_bytes += member.size_bytes;
                }
                Role::Data | Role::Media => {
                data_bytes += member.size_bytes;
                if objects.insert((None, exact.location().clone()), exact).is_some() {
                    return Err("Blob candidate repeats an original exact retained object".into());
                }
            }
            _ => unreachable!(),
        }
    }
    let observed_inventory: [u8; 32] = seal.finalize().into();
    if selected.next().is_some() || segment_manifest.is_some() != selection.segment_manifest.is_some()
            || (!extent && selection.append_base.as_ref().is_some_and(|base| base.segment_manifest.is_some() && segment_manifest.is_none()))
            || extent_pack.is_some()!=extent
            || metadata_bytes > selection.metadata_budget_bytes
        || data_bytes == 0 || data_bytes > 256 * MIB
        || metadata_bytes + data_bytes != inventory.total_bytes
        || observed_inventory != sha(&inventory.inventory_sha256)? {
        return Err("Actual retained closure differs from original SDK stage inventory".into());
    }
    let original = ManagedBlobCandidateExpectation {
        external: None, intent: &intent, transaction_id, timestamp_nanos: u128::from(inventory.timestamp_nanos),
        rows: inventory.rows, manifest_sha256: manifest_sha.ok_or("Missing observed manifest hash")?,
        transaction_sha256: transaction_sha.ok_or("Missing observed transaction hash")?,
        physical_schema_sha256: sha(&inventory.physical_schema_sha256)?,
        semantic_schema_sha256: sha(&inventory.semantic_schema_sha256)?,
        blob_field_ids: inventory.blob_field_ids.clone(),
        metadata_budget: selection.metadata_budget_bytes,
    };
    let observation = crate::blob::managed_write::observe_managed_blob_candidate_profile(source.root(),
        manifest.ok_or("Missing observed manifest")?, transaction.ok_or("Missing observed transaction")?,
        objects, &original, parent, extent).await.map_err(|error| error.to_string())?;
    if let Some(bytes) = segment_manifest.as_ref() {
        observation.require_segment_manifest(inventory.blob_field_ids[0], bytes)
            .map_err(|error| error.to_string())?;
    }
    if let Some(media) = selection.retained_media.as_ref() {
        let stage = request.stage.as_ref().ok_or("Missing original Blob invocation")?;
        let base = selection.append_base.as_ref().ok_or("Missing original retained media parent")?;
        let source_cell = media.selection.as_ref().ok_or("Missing original retained media candidate cell")?;
        if extent {
            require_extent_retained_media(base,media)?;
        } else {
        if base.closure_profile != 0 || base.extent_root.is_some() || base.extent_pack.is_some() || !base.legacy_origins.is_empty() {
            return Err("Extent-pack parent is not admitted by the original flat Blob APPEND".into());
        }
        let receipts = base.receipts.as_ref().ok_or("Missing original retained parent receipts")?;
        crate::table::managed_reference::require_legacy_receipts(receipts)?;
        if media.external_reference || media.execution_id != stage.execution_id || source_cell.accepted_snapshot != base.snapshot
            || source_cell.field_id != base.blob_field_id.ok_or("Missing original retained media field")?
            || !receipts.objects.contains(media.payload.as_ref().ok_or("Missing original payload")?)
            || media.range_length == 0 || media.range_length > 64 * MIB - 64 * 1024 {
            return Err("Original OSS retained media candidate differs from its same source row".into());
        }
        }
        observation.require_retained_append(source_cell.field_id, base.rows, media.range_length,
            digest32(media.range_sha256.as_ref())?).map_err(|error| error.to_string())?;
    }
    let schema = arrow_schema::Schema::from(&observation.manifest.schema);
    Ok(LanceBlobCandidateObserveResult {
        selection_sha256: Sha256::digest(selection.encode_to_vec()).to_vec(),
        inventory_sha256: observed_inventory.to_vec(),
        physical_schema_sha256: crate::read::physical_file::physical_shape_digest(&schema)
            .map_err(|error| error.to_string())?.to_vec(),
        semantic_schema_sha256: SemanticSchemaIdentityV3::from_arrow(&schema).digest().to_vec(),
        field_rows: if let Some(pack)=extent_pack.as_ref(){observed_extent_field(&observation,stage,selection,pack,packs)?}else{observed_field_rows(&observation, inventory)?},
        rows: observation.manifest.next_row_id, sdk_joined: true,
        original_observer: request.original_observer.clone(), closure_profile: if extent {2}else{0},
    })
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


fn extent_proof_roster(request:&LanceBlobExtentProofRequest)
        ->Result<(&AcceptedSourceSnapshotRef,Vec<&LanceReadObjectReceipt>),String>{
    let current=request.current.as_ref().ok_or("Missing original current extent pack")?;
    let source=current.snapshot.as_ref().ok_or("Missing original accepted extent snapshot")?;
    let catalog=request.catalog.as_ref().ok_or("Missing original extent catalog")?;
    let security=request.security.as_ref().ok_or("Missing original extent security")?;
    crate::table::managed_reference::validate_extent_snapshot(source)?;
    if source.catalog.as_ref()!=Some(catalog)||source.tenant_id!=security.tenant_id||security.principal.is_empty()
        ||request.execution_id.is_empty()||request.execution_owner.is_none()||request.control_epoch==0
        ||request.relative_path.len()>1024||request.ancestors.len()>128||request.extent_role_sha256.len()!=32{return Err("Invalid original extent proof owner or path".into())}
    let scope=crate::table::managed_reference::blob_extent_scope(source)?;
    if let Some(mode)=request.manifest_plan.as_ref(){
        let root=current.root.as_ref().ok_or("Missing original typed manifest root")?;
        let manifest=mode.manifest.as_ref().ok_or("Missing exact typed manifest receipt")?;
        if current.pack.is_some()||!request.relative_path.is_empty()||!request.ancestors.is_empty()||request.successor_dependencies
            ||root.source_scope_sha256!=scope||root.version!=source.version||root.rows==0||root.rows>1u64<<32
            ||root.blob_field_id.is_none_or(|v|v<0)||!(1..=256).contains(&mode.page_size)
            ||(!mode.has_cursor&&mode.after_partition_id!=0)||mode.max_fragments>100_000
            ||mode.stable_row_id.is_some_and(|row|row>=root.rows||mode.page_size!=1||mode.has_cursor||mode.max_fragments==0)
            ||manifest.relative_path!=source.manifest_relative_path
            ||digest32(manifest.content_sha256.as_ref())?!=digest32(source.manifest_sha256.as_ref())?
            ||manifest.revision.as_ref().and_then(|r|r.size_bytes)!=Some(source.size_bytes)
            ||source.size_bytes>8*1024*1024{
            return Err("Original typed manifest metadata grant differs".into())
        }
        remaining_commit_time(request.deadline_epoch_ms)?;
        return Ok((source,vec![manifest]))
    }
    if (request.successor_dependencies&&!request.relative_path.is_empty())||(!request.successor_dependencies&&
        (request.relative_path.is_empty()||(!request.relative_path.starts_with("data/")&&!request.relative_path.starts_with("_blobs/"))
        ||request.relative_path.split('/').any(|p|p.is_empty()||p=="."||p==".."))){return Err("Invalid original extent proof path".into())}

    let mut receipts=Vec::new();let mut versions=HashSet::new();let mut total=0u64;
    for reference in std::iter::once(current).chain(request.ancestors.iter()){
        let accepted=reference.snapshot.as_ref().ok_or("Missing original extent ancestor snapshot")?;
        crate::table::managed_reference::validate_extent_snapshot(accepted)?;
        let root=reference.root.as_ref().ok_or("Missing original extent ancestor root")?;
        let pack=reference.pack.as_ref().ok_or("Missing original extent ancestor receipt")?;
        if crate::table::managed_reference::blob_extent_scope(accepted)?!=scope
            ||accepted.version>source.version||!versions.insert(accepted.version)||root.version!=accepted.version
            ||root.source_scope_sha256!=scope||root.pack_bytes==0||root.pack_bytes>1024*1024
            ||pack.revision.as_ref().and_then(|r|r.size_bytes)!=Some(root.pack_bytes)
            ||root.pack_sha256.as_slice()!=digest32(pack.content_sha256.as_ref())?
            ||pack.relative_path!=format!("_pangrova/blob-extents/{}/{}.bin",accepted.membership_id,
                crate::write::write_identity::hex_digest(&digest32(pack.content_sha256.as_ref())?)){
            return Err("Original extent ancestor roster differs from accepted exact packs".into())
        }
        total=total.checked_add(root.pack_bytes).filter(|n|*n<=8*1024*1024).ok_or("Original extent pack grant exhausted")?;
        receipts.push(pack);
    }
    remaining_commit_time(request.deadline_epoch_ms)?;
    Ok((source,receipts))
}

async fn open_extent_reference(source:&impl BlobReadSource,reference:&LanceBlobExtentPackReference)
        ->Result<crate::blob::extent_pack_read::AcceptedPack,String>{
    let snapshot=reference.snapshot.as_ref().ok_or("Missing original extent reference snapshot")?;
    let receipt=reference.pack.as_ref().ok_or("Missing original extent reference receipt")?;
    let object=source.open(receipt).await?;
    crate::blob::extent_pack_read::AcceptedPack::open(snapshot,
        reference.root.as_ref().ok_or("Missing original extent reference root")?,receipt,&object).await
}
async fn extent_manifest_observation(source:&impl BlobReadSource,request:&LanceBlobExtentProofRequest)
        ->Result<LanceBlobExtentManifestResult,String>{
    use crate::canonical::pangrova::protocol::v2::{DatasetScanPartitionsResult,LanceOssBlobLocationResult,
        ScanPartitionDetail,LancePartitionObjectRequirement};
    let current=request.current.as_ref().ok_or("Missing original typed manifest scope")?;
    let accepted=current.snapshot.as_ref().ok_or("Missing original typed manifest snapshot")?;
    let root=current.root.as_ref().ok_or("Missing original typed manifest root")?;
    let mode=request.manifest_plan.as_ref().ok_or("Missing original typed manifest mode")?;
    let manifest=mode.manifest.as_ref().ok_or("Missing original typed manifest receipt")?;
    let (page,location,requirements,semantic,field_name)=SnapshotReadSession::extent_manifest_plan(SnapshotReadInput{
        membership:ReadMembership::CatalogV1{id:accepted.membership_id.clone(),schema_sha256:digest32(accepted.physical_schema_sha256.as_ref())?},
        version:accepted.version,manifest_sha256:digest32(accepted.manifest_sha256.as_ref())?,
        manifest:source.open(manifest).await?,dataset_root:source.root().clone(),bases:HashMap::new(),objects:HashMap::new(),
    },root.blob_field_id.ok_or("Missing typed field")?,root.rows,
        mode.stable_row_id.map(|row|(row,mode.max_fragments as usize)),mode.has_cursor.then_some(mode.after_partition_id),
        mode.page_size as usize,8*1024*1024).await.map_err(|e|e.to_string())?;
    let observed=Some(Checksum{algorithm:Algorithm::Sha256 as i32,digest:page.manifest_sha256.to_vec()});
    let partitions=page.partitions.into_iter().map(|entry|ScanPartitionDetail{ ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(),
        partition_id:entry.partition_id,physical_rows:entry.physical_rows,manifest_sha256:observed.clone(),
        physical_schema_sha256:accepted.physical_schema_sha256.clone(),accepted_snapshot:Some(accepted.clone()),
        exact_read_receipts:None,external_lance:None,visible_rows:entry.visible_rows,
    }).collect();
    let mut descriptor_objects=Vec::new();
    for needed in requirements{
        descriptor_objects.push(LancePartitionObjectRequirement{relative_path:source.relative(&needed.path)?,
            expected_size_bytes:needed.expected_bytes});
    }
    descriptor_objects.sort_by(|a,b|a.relative_path.cmp(&b.relative_path));
    let location_result=location.map(|(physical_offset,inspected)|LanceOssBlobLocationResult{
        row_ordinal:mode.stable_row_id.unwrap_or_default(),physical_offset,inspected_fragments:inspected as u32});
    Ok(LanceBlobExtentManifestResult{scan:Some(DatasetScanPartitionsResult{version:page.version,manifest_sha256:observed,
        physical_schema_sha256:accepted.physical_schema_sha256.clone(),total_partitions:page.total_partitions as u64,
        partitions,has_more:page.next_partition_id.is_some(),next_partition_id:page.next_partition_id.unwrap_or(0),
        accepted_snapshot:Some(accepted.clone()),retained_manifest:Some(manifest.clone()),retained_metadata_read_bytes:None,
        original_fields:vec![],next_field_id:None,selected_rows:None,original_oss_blob_location:location_result}),
        descriptor_objects,semantic_schema_sha256:semantic.digest().to_vec(),blob_field_name:field_name})
}

async fn prove_extent(source:&impl BlobReadSource,request:&LanceBlobExtentProofRequest)
        ->Result<LanceBlobExtentProofResult,String>{
    use crate::blob::extent_pack_read::WireSelect;
    let mut response=LanceBlobExtentProofResult{request_sha256:Sha256::digest(request.encode_to_vec()).to_vec(),
        sdk_joined:true,..Default::default()};
    if request.manifest_plan.is_some(){
        response.manifest_plan=Some(extent_manifest_observation(source,request).await?);return Ok(response)
    }
    let current=open_extent_reference(source,request.current.as_ref().ok_or("Missing current extent")?).await?;
    let mut ancestors=Vec::new();let mut used=HashSet::new();
    loop{
        let selected=if request.successor_dependencies{
            match current.next_successor_prior(&ancestors)?{
                Some(prior)=>WireSelect::Prior(prior),
                None=>{if used.len()!=request.ancestors.len(){return Err("Original extent contains unrelated ancestor authority".into())}
                    response.dependencies_complete=true;return Ok(response)}
            }
        }else{current.select_wire(&request.relative_path,&ancestors)?};
        match selected{
            WireSelect::Member(member)=>{
                if used.len()!=request.ancestors.len(){return Err("Original extent contains unused ancestor authority".into())}
                response.member=Some(member);return Ok(response)
            }
            WireSelect::Absent=>{
                if used.len()!=request.ancestors.len(){return Err("Original extent contains unused ancestor authority".into())}
                response.absent=true;return Ok(response)
            }
            WireSelect::Prior(prior)=>{
                let selected=request.ancestors.iter().enumerate().find(|(_,v)|v.snapshot.as_ref().is_some_and(|s|s.version==prior.version)
                    &&v.pack.as_ref().is_some_and(|p|Sha256::digest(p.encode_to_vec()).as_slice()==prior.receipt_sha256));
                if let Some((index,reference))=selected{
                    if !used.insert(index){return Err("Original extent prior page could not be authenticated".into())}
                    ancestors.push(open_extent_reference(source,reference).await?);
                }else{
                    if used.len()!=request.ancestors.len(){return Err("Original extent contains unrelated ancestor authority".into())}
                    response.prior=Some(prior);return Ok(response)
                }
            }
        }
    }
}

/// Original selected extent proof on the same exact S3 storage owner. No
/// selected DATA/MEDIA receipt or payload is opened by this command.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_extent_proof(storage:*const LanceCStorage,
        bytes:*const u8,len:usize,out:*mut LanceCBuffer)->i32{
    ffi(-1,||{
        let request:LanceBlobExtentProofRequest=unsafe{decode_request(bytes,len,out)}?;
        let (accepted,_)=extent_proof_roster(&request)?;
        if ordinary_provider(&accepted.dataset_uri)?!=Provider::S3||request.original_oss_blob_target.is_some(){
            return Err("Original S3 extent proof requires its exact provider".into())
        }
        let context=unsafe{storage.as_ref()}.ok_or("Missing original extent storage owner")?.context();
        context.require_binding(request.catalog.as_ref().ok_or("Missing catalog")?,&accepted.tenant_id)?;
        context.require_source_revision_scope(&accepted.dataset_uri,&accepted.exact_revision_scope_sha256)?;
        let task=Arc::new(JoinedReadTask::default());
        let result=complete_command(request.deadline_epoch_ms,async{
            const METADATA_GRANT:u64=8*1024*1024;
            let result=async{
                let source=joined_source(context,accepted,request.deadline_epoch_ms,METADATA_GRANT,task.clone())?;
                let result=prove_extent(&source,&request).await?;
                Ok::<_,String>((source,result))
            }.await;
            task.close().await.map_err(|e|e.to_string())?;
            remaining_commit_time(request.deadline_epoch_ms)?;
            let (source,mut result)=result?;
            if let Some(manifest)=result.manifest_plan.as_mut(){
                let consumed=METADATA_GRANT.checked_sub(source.remaining_read_bytes())
                    .filter(|bytes|*bytes>0&&*bytes>=accepted.size_bytes)
                    .ok_or("Joined typed manifest did not account for its complete original bytes")?;
                let scan=manifest.scan.as_mut().ok_or("Missing joined typed manifest scan")?;
                if scan.retained_metadata_read_bytes.is_some(){
                    return Err("Duplicate joined typed manifest byte receipt".into())
                }
                scan.retained_metadata_read_bytes=Some(consumed);
            }
            Ok(result)
        })?;
        unsafe{*out=into_c_buffer(result.encode_to_vec());}Ok(0)
    })
}

/// Same finite exact-version joined owner roster for OSS (and S3 joined
/// hosts). The Native host still owns its original storage lease.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_extent_proof_from_joined(bytes:*const u8,len:usize,
        owners:*mut LanceCJoinedReadOwner,owner_count:usize,out:*mut LanceCBuffer)->i32{
    ffi(-1,||{
        let request:LanceBlobExtentProofRequest=unsafe{decode_request(bytes,len,out)}?;
        let (accepted,receipts)=extent_proof_roster(&request)?;
        let provider=ordinary_provider(&accepted.dataset_uri)?;
        if provider==Provider::Oss{require_native_oss_target(request.original_oss_blob_target.as_ref())?;}
        else if request.original_oss_blob_target.is_some(){return Err("S3 extent has no OSS target".into())}
        if owners.is_null()||owner_count!=receipts.len()||owner_count==0||owner_count>129{
            return Err("Original joined extent owner roster differs".into())
        }
        let slots=unsafe{std::slice::from_raw_parts_mut(owners,owner_count)};
        let task=Arc::new(JoinedReadTask::default());
        let result=complete_command(request.deadline_epoch_ms,async{
            let result=async{
                let source=unsafe{NativeJoinedBlobSource::take_root_for(provider,&accepted.dataset_uri,
                    &accepted.exact_revision_scope_sha256,&receipts,slots,task.clone(),129)}?;
                prove_extent(&source,&request).await
            }.await;
            task.close().await.map_err(|e|e.to_string())?;result
        })?;
        unsafe{*out=into_c_buffer(result.encode_to_vec());}Ok(0)
    })
}

fn require_native_oss_target(target: Option<&LanceOssBlobReadTarget>) -> Result<(), String> {
    let target = target.ok_or("Missing original registered OSS Blob target")?;
    let worker = target.worker.as_ref().ok_or("Missing original OSS Blob worker identity")?;
    if target.worker_id.is_empty() || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty() {
        return Err("Original OSS Blob read target is incomplete".into());
    }
    Ok(())
}

// Only a qualified exact Blob host can construct these slots. The
// ABI is synchronous and transfers only the finite exact retained roster.
unsafe fn native_owner_slots<'a>(owners: *mut LanceCJoinedReadOwner, count: usize)
        -> Result<&'a mut [LanceCJoinedReadOwner], String> {
    if owners.is_null() || count == 0 || count > 5 {
        return Err("Original Blob owner roster is missing or unbounded".into());
    }
    Ok(unsafe { std::slice::from_raw_parts_mut(owners, count) })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_plan_from_joined(
    bytes: *const u8, len: usize, owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobPlanRequest = unsafe { decode_request(bytes, len, out) }?;
        let slots = unsafe { native_owner_slots(owners, owner_count) }?;
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(request.deadline_epoch_ms, async {
            let result = async {
                let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
                let accepted = require_blob_selection(selection,
                    request.catalog.as_ref().ok_or("Missing Blob catalog")?,
                    request.security.as_ref().ok_or("Missing Blob security")?)?;
                let receipts = blob_read_roster(selection, None)?;
                let source = if selection.closure_profile==2 {
                    let provider=ordinary_provider(&accepted.dataset_uri)?;
                    if provider==Provider::Oss{require_native_oss_target(request.original_oss_blob_target.as_ref())?;}
                    else if request.original_oss_blob_target.is_some(){return Err("S3 extent has no OSS target".into())}
                    unsafe { NativeJoinedBlobSource::take_root_for(provider,&accepted.dataset_uri,
                        &accepted.exact_revision_scope_sha256,&receipts,slots,task.clone(),5) }?
                }else if let Some(target) = request.original_oss_blob_target.as_ref() {
                    require_native_oss_target(Some(target))?;
                    unsafe { NativeJoinedBlobSource::take(accepted, &receipts, slots, task.clone()) }?
                } else {
                    unsafe { NativeJoinedBlobSource::take_s3(accepted, &receipts, slots, task.clone()) }?
                };
                Ok::<_, String>(plan(&source, selection).await?.0)
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_read_from_joined(
    bytes: *const u8, len: usize, owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobReadRequest = unsafe { decode_request(bytes, len, out) }?;
        let slots = unsafe { native_owner_slots(owners, owner_count) }?;
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(request.deadline_epoch_ms, async {
            let result = async {
                let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
                let accepted = require_blob_selection(selection,
                    request.catalog.as_ref().ok_or("Missing Blob catalog")?,
                    request.security.as_ref().ok_or("Missing Blob security")?)?;
                let payload = request.payload.as_ref().ok_or("Missing original Blob payload")?;
                let receipts = blob_read_roster(selection, Some(payload))?;
                let source = if selection.closure_profile==2 {
                    let provider=ordinary_provider(&accepted.dataset_uri)?;
                    if provider==Provider::Oss{require_native_oss_target(request.original_oss_blob_target.as_ref())?;}
                    else if request.original_oss_blob_target.is_some(){return Err("S3 extent has no OSS target".into())}
                    unsafe { NativeJoinedBlobSource::take_root_for(provider,&accepted.dataset_uri,
                        &accepted.exact_revision_scope_sha256,&receipts,slots,task.clone(),5) }?
                }else if let Some(target) = request.original_oss_blob_target.as_ref() {
                    require_native_oss_target(Some(target))?;
                    unsafe { NativeJoinedBlobSource::take(accepted, &receipts, slots, task.clone()) }?
                } else {
                    unsafe { NativeJoinedBlobSource::take_s3(accepted, &receipts, slots, task.clone()) }?
                };
                read_selected(&source, &request, selection).await
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_plan_oss_blob_manifest_from_joined(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: DatasetPlanPartitionReadRequest = unsafe { decode_request(bytes, len, out) }?;
        let slot = unsafe { native_owner_slots(owner, 1) }?;
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(request.deadline_epoch_ms, async {
            let result = async {
                let owner = request.original_oss_blob_owner.as_ref().ok_or("Missing original Blob manifest owner")?;
                require_native_oss_target(owner.target.as_ref())?;
                if owner.execution_id.is_empty() || owner.control_epoch == 0
                    || !owner.execution_owner.as_ref().is_some_and(|identity| identity.fencing_token > 0
                        && !identity.owner_id.is_empty() && !identity.owner_incarnation.is_empty()) {
                    return Err("Original OSS Blob manifest lacks its admitted execution owner".into());
                }
                let partition = request.manifest_partition.as_ref().ok_or("Missing original Blob partition")?;
                let accepted = partition.accepted_snapshot.as_ref().ok_or("Missing original Blob snapshot")?;
                let security = request.security.as_ref().ok_or("Missing original Blob security")?;
                let receipts = partition.exact_read_receipts.as_ref().ok_or("Missing original Blob receipts")?;
                crate::table::managed_reference::require_legacy_receipts(receipts)?;
                let manifest = receipts.manifest.as_ref().ok_or("Missing original Blob manifest")?;
                let field_id = request.blob_field_id.filter(|id| *id >= 0).ok_or("Missing original Blob field")?;
                if request.original_oss_selected_owner.is_some()
                    || !request.physical_projection.is_empty() || !receipts.objects.is_empty()
                    || !receipts.physical_projection.is_empty() || accepted.catalog != request.catalog
                    || security.tenant_id != accepted.tenant_id || security.principal.is_empty()
                    || request.metadata_budget_bytes == 0 || request.metadata_budget_bytes > METADATA_BUDGET
                    || request.metadata_budget_bytes > 8 * 1024 * 1024
                    || manifest.relative_path != accepted.manifest_relative_path
                    || digest32(manifest.content_sha256.as_ref())? != digest32(accepted.manifest_sha256.as_ref())?
                    || digest32(partition.manifest_sha256.as_ref())? != digest32(accepted.manifest_sha256.as_ref())?
                    || digest32(partition.physical_schema_sha256.as_ref())? != digest32(accepted.physical_schema_sha256.as_ref())?
                    || manifest.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(accepted.size_bytes) {
                    return Err("Original OSS Blob manifest-only selection differs from accepted source".into());
                }
                let source = unsafe { NativeJoinedBlobSource::take(accepted, &[manifest], slot, task.clone()) }?;
                let (schema, required) = SnapshotReadSession::observe_blob_manifest(SnapshotReadInput {
                    membership: ReadMembership::CatalogV1 {
                        id: accepted.membership_id.clone(),
                        schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
                    },
                    version: accepted.version, manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
                    manifest: source.open(manifest).await?, dataset_root: source.root.clone(),
                    bases: HashMap::new(), objects: HashMap::new(),
                }, partition.partition_id, partition.physical_rows, field_id, request.metadata_budget_bytes)
                    .await.map_err(|error| error.to_string())?;
                crate::ffi::partition_plan::encode_plan(&request, &source.root, required,
                    Some(BlobFieldReadRequirements {
                        field_id: Some(field_id),
                        semantic_schema_v3_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: schema.digest().to_vec() })
                    }))
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result); }
        Ok(0)
    })
}

/// Original held-media manifest discovery has exactly one immutable read owner.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scan_oss_blob_manifest_from_joined(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    unsafe { scan_original_oss_manifest_from_joined(bytes, len, owner, out, false) }
}

/// Independent Dataset metadata, with the same immutable manifest SDK reader.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scan_oss_selected_manifest_from_joined(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    unsafe { scan_original_oss_manifest_from_joined(bytes, len, owner, out, true) }
}

fn require_original_selected_owner(
    owner: Option<&crate::canonical::pangrova::protocol::v2::LanceOssSelectedPartitionPlanOwner>,
) -> Result<(), String> {
    let owner = owner.ok_or("Missing original OSS Dataset execution owner")?;
    if owner.execution_id.is_empty() || owner.control_epoch == 0 || owner.worker_id.is_empty()
        || !owner.worker.as_ref().is_some_and(|worker|
            !worker.admission_domain_id.is_empty() && !worker.incarnation_id.is_empty())
        || !owner.execution_owner.as_ref().is_some_and(|identity| identity.fencing_token > 0
            && !identity.owner_id.is_empty() && !identity.owner_incarnation.is_empty()) {
        return Err("Original OSS Dataset metadata lacks its registered Worker and execution".into());
    }
    Ok(())
}

unsafe fn scan_original_oss_manifest_from_joined(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
    selected: bool,
) -> i32 {
    use crate::canonical::pangrova::protocol::v2::{DatasetScanPartitionsRequest, DatasetScanPartitionsResult,
        LanceOssBlobLocationResult, ScanPartitionDetail};
    ffi(-1, || {
        let request: DatasetScanPartitionsRequest = unsafe { decode_request(bytes, len, out) }?;
        if request.protected_manifest_input.is_some() || request.ordinary_scalar_manifest.is_some()
            || request.quality_manifest.is_some() {
            return Err("Private SQL metadata observation cannot borrow an OSS object owner".into());
        }
        if selected {
            require_original_selected_owner(request.original_oss_selected_owner.as_ref())?;
            if request.original_oss_blob_owner.is_some() || !(1..=256).contains(&request.page_size)
                || request.after_partition_id >= u64::from(u32::MAX) {
                return Err("Only the separate OSS Dataset owner can enumerate a bounded selected page".into());
            }
        } else {
            let original = request.original_oss_blob_owner.as_ref().ok_or("Missing original OSS held-media read owner")?;
            require_native_oss_target(original.target.as_ref())?;
            if request.original_oss_selected_owner.is_some() || request.page_size != 1
                || original.execution_id.is_empty() || original.control_epoch == 0 || original.execution_owner.is_none() {
                return Err("Original OSS held-media scan requires its one bounded manifest page".into());
            }
        }
        if !request.original_schema_authorization_scope.is_empty() && (!selected || !request.include_original_fields) {
            return Err("Schema authority belongs only to original OSS field observation".into());
        }
        let location = request.original_oss_blob_location.as_ref();
        if location.is_some_and(|target| selected || request.has_cursor || request.after_partition_id != 0
            || target.row_ordinal >= target.expected_rows || target.max_fragments == 0
            || target.max_fragments > 100_000) {
            return Err("OSS Blob location requires its original owned first manifest and fragment budget".into());
        }
        if (request.include_original_fields && (!selected || request.has_cursor
                || request.after_partition_id != 0 || request.page_size != 1)) || request.delete_selection.is_some()
            || (!request.has_cursor && request.after_partition_id != 0)
            || request.metadata_budget_bytes == 0 || request.metadata_budget_bytes > 8 * 1024 * 1024
            || owner.is_null() {
            return Err("Original OSS scan requires its bounded immutable manifest".into());
        }
        let accepted = request.accepted_snapshot.as_ref().ok_or("Missing original accepted snapshot")?;
        let security = request.security.as_ref().ok_or("Missing original retained principal")?;
        let manifest = request.retained_manifest.as_ref().ok_or("Missing original retained manifest")?;
        if accepted.catalog != request.catalog || accepted.tenant_id != security.tenant_id
            || security.principal.is_empty() || accepted.dataset_uri != request.dataset_uri
            || accepted.version != request.version || accepted.physical_schema_sha256 != request.physical_schema_sha256
            || accepted.size_bytes > request.metadata_budget_bytes || manifest.relative_path != accepted.manifest_relative_path
            || manifest.content_sha256 != accepted.manifest_sha256
            || manifest.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(accepted.size_bytes) {
            return Err("Original OSS metadata scan differs from its accepted manifest".into());
        }
        let slots = unsafe { std::slice::from_raw_parts_mut(owner, 1) };
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(request.deadline_epoch_ms, async {
            let result = async {
                let source = unsafe { NativeJoinedBlobSource::take(accepted, &[manifest], slots, task.clone()) }?;
                let input = SnapshotReadInput {
                    membership: ReadMembership::CatalogV1 {
                        id: accepted.membership_id.clone(), schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
                    },
                    version: accepted.version, manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
                    manifest: source.open(manifest).await?, dataset_root: source.root.clone(),
                    bases: HashMap::new(), objects: HashMap::new(),
                };
                let mut original_fields = Vec::new();
                let mut next_field_id = None;
                let (page, location_result) = if request.include_original_fields {
                    let (page, fields, next) = SnapshotReadSession::retained_partition_page_with_fields(
                        input, request.metadata_budget_bytes,
                    ).await.map_err(|error| error.to_string())?;
                    original_fields = fields.into_iter().map(|field|
                        crate::canonical::pangrova::protocol::v2::LanceOriginalSourceField {
                            field_id: Some(field.field_id), name: field.name,
                        }).collect();
                    next_field_id = next;
                    (page, None)
                } else if let Some(target) = location {
                    let (page, offset, inspected) = SnapshotReadSession::retained_blob_location(
                        input, target.row_ordinal, target.expected_rows, target.max_fragments as usize,
                        request.metadata_budget_bytes,
                    ).await.map_err(|error| error.to_string())?;
                    (page, Some(LanceOssBlobLocationResult {
                        row_ordinal: target.row_ordinal,
                        physical_offset: offset,
                        inspected_fragments: u32::try_from(inspected).map_err(|_| "Blob fragment count overflow")?,
                    }))
                } else {
                    (SnapshotReadSession::retained_partition_page(
                        input, request.has_cursor.then_some(request.after_partition_id),
                        request.page_size as usize, request.metadata_budget_bytes,
                    ).await.map_err(|error| error.to_string())?, None)
                };
                let observed = Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: page.manifest_sha256.to_vec() });
                let partitions = page.partitions.into_iter().map(|entry| ScanPartitionDetail { ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(),
                    partition_id: entry.partition_id, physical_rows: entry.physical_rows,
                    manifest_sha256: observed.clone(), physical_schema_sha256: accepted.physical_schema_sha256.clone(),
                    accepted_snapshot: Some(accepted.clone()), exact_read_receipts: None, external_lance: None, visible_rows: entry.visible_rows,
                }).collect();
                Ok(DatasetScanPartitionsResult { version: page.version, manifest_sha256: observed,
                    physical_schema_sha256: accepted.physical_schema_sha256.clone(),
                    total_partitions: page.total_partitions as u64, partitions,
                    has_more: page.next_partition_id.is_some(), next_partition_id: page.next_partition_id.unwrap_or(0),
                    accepted_snapshot: Some(accepted.clone()), retained_manifest: Some(manifest.clone()),
                    retained_metadata_read_bytes: None, original_fields, next_field_id,
                    selected_rows: None, original_oss_blob_location: location_result,
                }.encode_to_vec())
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result); }
        Ok(0)
    })
}

/// Read only the immutable manifest and obtain the official SDK's selected physical requirements.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_plan_oss_selected_manifest_from_joined(
    bytes: *const u8, len: usize, owner: *mut LanceCJoinedReadOwner, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: DatasetPlanPartitionReadRequest = unsafe { decode_request(bytes, len, out) }?;
        require_original_selected_owner(request.original_oss_selected_owner.as_ref())?;
        if request.original_oss_blob_owner.is_some() || request.blob_field_id.is_some()
            || !(1..=256).contains(&request.physical_projection.len())
            || request.metadata_budget_bytes == 0 || request.metadata_budget_bytes > METADATA_BUDGET
            || owner.is_null() {
            return Err("Original OSS Dataset plan requires one bounded non-Blob projection".into());
        }
        let partition = request.manifest_partition.as_ref().ok_or("Missing original OSS Dataset partition")?;
        let accepted = partition.accepted_snapshot.as_ref().ok_or("Missing original OSS Dataset snapshot")?;
        let security = request.security.as_ref().ok_or("Missing original OSS Dataset principal")?;
        let receipts = partition.exact_read_receipts.as_ref().ok_or("Missing original OSS Dataset receipts")?;
        let typed=accepted.closure_profile==2;
        if typed{crate::ffi::partition_plan::require_extent_partition_receipts(accepted,receipts,Provider::Oss,false)?;}
        else{crate::table::managed_reference::require_legacy_receipts(receipts)?;}
        let manifest = receipts.manifest.as_ref().ok_or("Missing original OSS Dataset manifest")?;
        let manifest_hash = digest32(accepted.manifest_sha256.as_ref())?;
        let schema = digest32(accepted.physical_schema_sha256.as_ref())?;
        let mut columns = HashSet::new();
        if request.physical_projection.iter().any(|column| column.is_empty() || column.len() > 8192
                || !columns.insert(column.as_str()))
            || accepted.catalog != request.catalog || security.tenant_id != accepted.tenant_id
            || security.principal.is_empty() || !receipts.objects.is_empty() || !receipts.physical_projection.is_empty()
            || manifest.relative_path != accepted.manifest_relative_path || accepted.size_bytes > request.metadata_budget_bytes
            || digest32(manifest.content_sha256.as_ref())? != manifest_hash
            || digest32(partition.manifest_sha256.as_ref())? != manifest_hash
            || digest32(partition.physical_schema_sha256.as_ref())? != schema
            || manifest.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(accepted.size_bytes) {
            return Err("Original OSS Dataset plan differs from its immutable manifest and projection".into());
        }
        let slots = unsafe { std::slice::from_raw_parts_mut(owner, 1) };
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(request.deadline_epoch_ms, async {
            let result = async {
                let source=if typed{unsafe{NativeJoinedBlobSource::take_root(&accepted.dataset_uri,
                    &accepted.exact_revision_scope_sha256,&[manifest],slots,task.clone(),1)}?}
                else{unsafe{NativeJoinedBlobSource::take(accepted,&[manifest],slots,task.clone())}?};
                let session = SnapshotReadSession::open(SnapshotReadInput {
                    membership: ReadMembership::CatalogV1 { id: accepted.membership_id.clone(), schema_sha256: schema },
                    version: accepted.version, manifest_sha256: manifest_hash,
                    manifest: source.open(manifest).await?, dataset_root: source.root.clone(),
                    bases: HashMap::new(), objects: HashMap::new(),
                }, crate::read::row_lineage::MAX_PARTITION_ROWS, request.metadata_budget_bytes, MAX_DECODED_BYTES)
                    .await.map_err(|error| error.to_string())?;
                let mut reader = session.partition(partition.partition_id, partition.physical_rows, manifest_hash, schema)
                    .map_err(|error| error.to_string())?;
                let projection: Vec<&str> = request.physical_projection.iter().map(String::as_str).collect();
                if typed{crate::ffi::partition_plan::require_extent_scalar_projection(&reader,&projection)?;}
                reader.set_projection(&projection).map_err(|error| error.to_string())?;
                let required = reader.required_objects().map_err(|error| error.to_string())?;
                crate::ffi::partition_plan::encode_plan(&request, &source.root, required, None)
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result); }
        Ok(0)
    })
}

/// Independent original OSS CREATE candidate: no accepted snapshot or PUT owner.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_oss_blob_observe_candidate_from_joined(
    bytes: *const u8, len: usize, owners: *mut LanceCJoinedReadOwner, count: usize,
    out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobCandidateObserveRequest = unsafe { decode_request(bytes, len, out) }?;
        validate_initial_oss_candidate(&request)?;
        if owners.is_null() || count < 3 || count > 259 {
            return Err("Original OSS Blob candidate requires its bounded verified receipt roster".into());
        }
        let slots = unsafe { std::slice::from_raw_parts_mut(owners, count) };
        let stage = request.stage.as_ref().ok_or("Missing original Blob stage")?;
        let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
        let mut receipts = vec![selection.manifest.as_ref().ok_or("Missing original manifest")?,
            selection.transaction.as_ref().ok_or("Missing original transaction")?];
        receipts.extend(selection.data_and_media.iter());
        if let Some(receipt) = selection.segment_manifest.as_ref() { receipts.push(receipt); }
        if let Some(receipt) = selection.extent_pack.as_ref() { receipts.push(receipt); }
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(stage.deadline_epoch_ms, async {
            let result = async {
                let source = unsafe { NativeJoinedBlobSource::take_root(&stage.dataset_uri,
                    &stage.exact_revision_scope_sha256, &receipts, slots, task.clone(), 258 + usize::from(selection.segment_manifest.is_some()) + usize::from(selection.extent_pack.is_some())) }?;
                observe_initial_oss_candidate(&source, &request).await
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

/// Independent original OSS APPEND observation: separate finite parent and
/// new candidate rosters share the actual host's cumulative read lease.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_oss_blob_observe_append_from_joined(
    bytes: *const u8, len: usize, parent_owners: *mut LanceCJoinedReadOwner, parent_count: usize,
    candidate_owners: *mut LanceCJoinedReadOwner, candidate_count: usize, out: *mut LanceCBuffer,
) -> i32 {
    unsafe { observe_oss_append_joined(bytes, len, parent_owners, parent_count, candidate_owners, candidate_count,
        false, out) }
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_oss_blob_observe_retained_append_from_joined(
    bytes: *const u8, len: usize, parent_owners: *mut LanceCJoinedReadOwner, parent_count: usize,
    candidate_owners: *mut LanceCJoinedReadOwner, candidate_count: usize, out: *mut LanceCBuffer,
) -> i32 {
    unsafe { observe_oss_append_joined(bytes, len, parent_owners, parent_count, candidate_owners, candidate_count,
        true, out) }
}

unsafe fn observe_oss_append_joined(
    bytes: *const u8, len: usize, parent_owners: *mut LanceCJoinedReadOwner, parent_count: usize,
    candidate_owners: *mut LanceCJoinedReadOwner, candidate_count: usize, retained: bool,
    out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobCandidateObserveRequest = unsafe { decode_request(bytes, len, out) }?;
        validate_oss_append_candidate(&request, retained)?;
        if parent_owners.is_null() || parent_count < 2 || parent_count > if request.stage.as_ref().is_some_and(|s|s.extent_successor_witness.is_some()){642}else{257}
            || candidate_owners.is_null() || candidate_count < 3 || candidate_count > 259 {
            return Err("Original OSS Blob APPEND candidate requires its two bounded verified rosters".into());
        }
        let parent_slots = unsafe { std::slice::from_raw_parts_mut(parent_owners, parent_count) };
        let candidate_slots = unsafe { std::slice::from_raw_parts_mut(candidate_owners, candidate_count) };
        let stage = request.stage.as_ref().ok_or("Missing original Blob stage")?;
        let selection = request.selection.as_ref().ok_or("Missing original Blob selection")?;
        let base = selection.append_base.as_ref().ok_or("Missing original OSS Blob APPEND parent")?;
        let mut receipts = vec![selection.manifest.as_ref().ok_or("Missing original manifest")?,
            selection.transaction.as_ref().ok_or("Missing original transaction")?];
        receipts.extend(selection.data_and_media.iter());
        if let Some(receipt) = selection.segment_manifest.as_ref() { receipts.push(receipt); }
        if let Some(receipt) = selection.extent_pack.as_ref() { receipts.push(receipt); }
        let task = Arc::new(JoinedReadTask::default());
        let result = complete_command(stage.deadline_epoch_ms, async {
            let result = async {
                let (parent,packs)=if let Some(witness)=stage.extent_successor_witness.as_ref(){
                    let (parent,packs,_resolved)=unsafe{reopen_oss_extent_parent(base,witness,selection.retained_media.as_ref(),
                        parent_slots,task.clone(),selection.metadata_budget_bytes).await}?;
                    (parent,Some(packs))
                }else{
                    let mut original=base.clone(); if selection.closure_profile==2 {original.legacy_origins.clear();}
                    let (parent,_)=unsafe{reopen_oss_blob_append_parent(&original,parent_slots,task.clone(),
                        selection.metadata_budget_bytes).await}?;
                    (parent,None)
                };
                let source = unsafe { NativeJoinedBlobSource::take_root(&stage.dataset_uri,
                    &stage.exact_revision_scope_sha256, &receipts, candidate_slots, task.clone(), 258 + usize::from(selection.segment_manifest.is_some()) + usize::from(selection.extent_pack.is_some())) }?;
                observe_oss_candidate(&source, &request, Some(&parent),packs).await
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

/// Independently reopens the retired exact managed Blob candidate. The
/// canonical result is returned after the original provider task drains.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_observe_candidate(
    storage: *const LanceCStorage, bytes: *const u8, len: usize, out: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let request: LanceBlobCandidateObserveRequest = unsafe { decode_request(bytes, len, out) }?;
        let storage = unsafe { storage.as_ref() }.ok_or("Missing Blob candidate storage authority")?.context();
        let deadline = request.stage.as_ref().ok_or("Missing Blob candidate invocation")?.deadline_epoch_ms;
        let result = complete_command(deadline, run_candidate(storage, request))?;
        unsafe { *out = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

#[cfg(test)]
mod original_append_owner_tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{ExactObjectRevisionRef, LancePartitionReadReceipts};
    use crate::storage::joined_owner::native_owner::LanceCObjectStat;
    use crate::blob::managed_write::{prepare_managed_blob_append, prepare_managed_blob_create,
        tests::ordinary_media};
    use std::{ffi::c_void, slice, sync::atomic::{AtomicUsize, Ordering}};

    const VERSION: &str = "fixture-immutable-version";
    const ROOT: &str = "warehouse/original-blob";
    const SCOPE: [u8; 32] = [12; 32];
    const MIB: u64 = 1024 * 1024;

    struct LocalExactRead {
        bytes: Vec<u8>,
        closed: Arc<AtomicUsize>,
    }

    // These test callbacks wrap actual official SDK-generated immutable
    // bytes. They are not live OSS credentials or a durable provider claim.
    unsafe extern "C" fn stat(owner: *mut c_void, out: *mut LanceCObjectStat) -> i32 {
        let Some(owner) = (unsafe { owner.cast::<LocalExactRead>().as_ref() }) else { return -1; };
        let Some(out) = (unsafe { out.as_mut() }) else { return -1; };
        let mut value = LanceCObjectStat::default();
        value.size = owner.bytes.len() as u64;
        value.last_modified_seconds = 1_800_000_000;
        value.version[..VERSION.len()].copy_from_slice(VERSION.as_bytes());
        value.version_len = VERSION.len() as u32;
        *out = value;
        0
    }

    unsafe extern "C" fn read(owner: *mut c_void, offset: u64, out: *mut u8, count: usize) -> i32 {
        let Some(owner) = (unsafe { owner.cast::<LocalExactRead>().as_ref() }) else { return -1; };
        let Ok(start) = usize::try_from(offset) else { return -1; };
        let Some(end) = start.checked_add(count) else { return -1; };
        let Some(bytes) = owner.bytes.get(start..end) else { return -1; };
        if out.is_null() { return -1; }
        unsafe { slice::from_raw_parts_mut(out, count) }.copy_from_slice(bytes);
        0
    }

    unsafe extern "C" fn cancel(_: *mut c_void) {}
    unsafe extern "C" fn close(owner: *mut c_void) {
        let owner = unsafe { Box::from_raw(owner.cast::<LocalExactRead>()) };
        owner.closed.fetch_add(1, Ordering::Relaxed);
    }

    fn owner(bytes: Vec<u8>, closed: &Arc<AtomicUsize>) -> LanceCJoinedReadOwner {
        LanceCJoinedReadOwner {
            owner: Box::into_raw(Box::new(LocalExactRead { bytes, closed: closed.clone() })).cast(),
            stat: Some(stat), read: Some(read), cancel: Some(cancel), close: Some(close),
        }
    }

    fn receipt(relative: &str, bytes: &[u8]) -> LanceReadObjectReceipt {
        LanceReadObjectReceipt {
            relative_path: relative.into(),
            revision: Some(ExactObjectRevisionRef {
                provider: Provider::Oss as i32, scope_sha256: SCOPE.to_vec(),
                object_key: format!("{ROOT}/{relative}"), version_id: VERSION.into(),
                size_bytes: Some(bytes.len() as u64),
            }),
            content_sha256: Some(checksum(bytes)),
        }
    }

    fn original_row_facts() -> [u8; 32] {
        // Independently known ordinary_media input oracle: NULL, empty,
        // inline 3 bytes and a 2 MiB managed payload.
        let mut digest = Sha256::new();
        digest.update(b"pangrova.lance.managed-blob.rows.v1\0");
        digest.update(4_u64.to_be_bytes());
        digest.update([0_u8]);
        for bytes in [vec![], b"abc".to_vec(), vec![7_u8; (2 * MIB) as usize]] {
            digest.update([1_u8]);
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(Sha256::digest(bytes));
        }
        digest.finalize().into()
    }

    // Structural pre-I/O control only; actual pack contents and the SDK
    // partial-tail observation are independently proved by the successor builder.
    #[test]
    fn typed_successor_accepts_aligned_exact_roster_and_rejects_transplants_before_io(){
        use crate::canonical::pangrova::protocol::v2::LanceBlobExtentRoot;
        let intent=[17u8;32];
        let membership=crate::write::write_identity::hex_digest(&intent);
        let manifest_path=format!("_pangrova/prepared/{membership}.manifest");
        let manifest_receipt=receipt(&manifest_path,b"manifest");
        let catalog=CatalogExecutionBinding{catalog_name:"fixture".into(),connector_provider:"lance".into(),
            catalog_incarnation_id:"fixture-incarnation".into(),catalog_revision:1,
            configuration_fingerprint:Some(checksum(b"fixture"))};
        let accepted=AcceptedSourceSnapshotRef{closure_profile:2,catalog:Some(catalog),table_id:"fixture-table".into(),
            table_generation:1,dataset_uri:format!("oss://fixture-bucket/{ROOT}"),version:2,
            manifest_relative_path:manifest_path,manifest_sha256:manifest_receipt.content_sha256.clone(),
            physical_schema_sha256:Some(checksum(b"schema")),size_bytes:8,naming_scheme:"V2".into(),
            membership_id:membership.clone(),tenant_id:"fixture-tenant".into(),accepted_origin_catalog_revision:1,
            exact_revision_scope_sha256:SCOPE.to_vec()};
        let scope=crate::table::managed_reference::blob_extent_scope(&accepted).unwrap();
        let pack_bytes=b"not a decoded pack";
        let pack_hash=Sha256::digest(pack_bytes).to_vec();
        let pack_path=format!("_pangrova/blob-extents/{membership}/{}.bin",
            crate::write::write_identity::hex_digest(&pack_hash));
        let pack_receipt=receipt(&pack_path,pack_bytes);
        let root=LanceBlobExtentRoot{format_version:1,source_scope_sha256:scope.to_vec(),
            publication_intent_sha256:intent.to_vec(),version:2,rows:256,data_objects:1,data_bytes:1,
            blob_field_id:Some(0),row_root_sha256:vec![1;32],member_root_sha256:vec![2;32],
            pack_index_sha256:vec![3;32],pack_index_bytes:1,pack_bytes:pack_bytes.len() as u64,
            pack_sha256:pack_hash,parent_pack_sha256:vec![]};
        let base=LanceBlobAppendBase{closure_profile:2,snapshot:Some(accepted),rows:256,
            semantic_schema_sha256:vec![4;32],blob_field_id:Some(0),extent_root:Some(root),
            extent_pack:Some(pack_receipt),receipts:Some(LancePartitionReadReceipts{closure_profile:2,
                manifest:Some(manifest_receipt),..Default::default()}),..Default::default()};
        let witness=LanceBlobExtentSuccessorWitness::default();
        assert_eq!(successor_receipts(&base,&witness).unwrap().len(),2);
        let mut bad=base.clone();bad.extent_pack.as_mut().unwrap().relative_path="foreign/pack.bin".into();
        assert!(successor_receipts(&bad,&witness).is_err());
        let mut bad=base.clone();bad.rows=255;bad.extent_root.as_mut().unwrap().rows=255;
        assert!(successor_receipts(&bad,&witness).is_err());
        let mut bad=base.clone();bad.closure_profile=0;
        assert!(successor_receipts(&bad,&witness).is_err());
        let mut bad=witness.clone();bad.tail_receipts.push(receipt("data/foreign",b"x"));
        assert!(successor_receipts(&base,&bad).is_err());
        let mut bad=witness.clone();
        bad.ancestors.push(LanceBlobExtentPackReference{snapshot:base.snapshot.clone(),
            root:base.extent_root.clone(),pack:base.extent_pack.clone()});
        assert!(successor_receipts(&base,&bad).is_err());
    }

    #[test]
    fn official_blob_append_reopens_exact_joined_oss_parent_and_preserves_history() {
        exercise_oss_append(None);
    }

    #[test]
    fn official_oss_held_blob_append_reopens_actual_selected_range_and_preserves_history() {
        exercise_oss_append(Some(LanceBlobPlacement::Managed));
    }

    #[test]
    fn official_held_inline_append_copies_only_the_selected_data_range() {
        exercise_oss_append(Some(LanceBlobPlacement::Inline));
    }

    fn exercise_oss_append(placement: Option<LanceBlobPlacement>) {
        let held = placement.is_some();
        let inline = placement == Some(LanceBlobPlacement::Inline);
        let expected = if inline { b"bc".to_vec() } else { vec![7u8; (2 * MIB - 29) as usize] };
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap();
        runtime.block_on(async {
            let old_id = "1a".repeat(32);
            let old = prepare_managed_blob_create(&std::env::temp_dir(), ordinary_media(false),
                (8 * MIB) as usize, 16 * MIB, 4 * MIB, &old_id, uuid::Uuid::new_v4(), 1000)
                .await.unwrap();
            let closed = Arc::new(AtomicUsize::new(0));
            let task = Arc::new(JoinedReadTask::default());
            let root = format!("oss://fixture-bucket/{ROOT}");
            let manifest_path = format!("_pangrova/prepared/{old_id}.manifest");
            let manifest_receipt = receipt(&manifest_path, &old.manifest_bytes);
            let mut entries = Vec::new();
            for member in &old.members {
                let mut bytes = Vec::with_capacity(member.bytes as usize);
                let mut offset = 0;
                while offset < member.bytes {
                    let length = (member.bytes - offset).min(MIB) as usize;
                    bytes.extend_from_slice(&old.read_member_range(&member.relative_path, offset, length)
                        .await.unwrap());
                    offset += length as u64;
                }
                let actual: [u8; 32] = Sha256::digest(&bytes).into();
                assert_eq!(actual, member.sha256);
                entries.push((receipt(&member.relative_path, &bytes), bytes));
            }
            entries.sort_by(|a, b| a.0.relative_path.cmp(&b.0.relative_path));
            let objects = entries.iter().map(|(receipt, _)| receipt.clone()).collect::<Vec<_>>();
            let member_digest = lance_object_membership_digest(&root, &SCOPE, &objects).unwrap();
            let membership = Checksum { algorithm: Algorithm::Sha256 as i32, digest: member_digest.to_vec() };
            let catalog = CatalogExecutionBinding { catalog_name: "fixture".into(), connector_provider: "lance".into(),
                catalog_incarnation_id: "fixture-incarnation".into(), catalog_revision: 1,
                configuration_fingerprint: Some(checksum(b"fixture")) };
            let accepted = AcceptedSourceSnapshotRef {
            closure_profile: 0,
                catalog: Some(catalog.clone()), table_id: "fixture-table".into(), table_generation: 1,
                dataset_uri: root.clone(), version: 1, manifest_relative_path: manifest_path,
                manifest_sha256: manifest_receipt.content_sha256.clone(),
                physical_schema_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32,
                    digest: old.physical_schema_sha256.to_vec() }), size_bytes: old.manifest_bytes.len() as u64,
                naming_scheme: "V2".into(), membership_id: old_id, tenant_id: "fixture-tenant".into(),
                accepted_origin_catalog_revision: 1, exact_revision_scope_sha256: SCOPE.to_vec(),
            };
            let base = LanceBlobAppendBase {
            closure_profile: 0, extent_root: None, extent_pack: None,
                legacy_origins: Vec::new(),
                snapshot: Some(accepted.clone()), receipts: Some(LancePartitionReadReceipts {
            closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],
                    manifest: Some(manifest_receipt.clone()), complete_data_objects: objects.len() as u64,
                    objects, selected_membership_sha256: Some(membership.clone()),
                    complete_membership_sha256: Some(membership), physical_projection: vec![],
                }), rows: 4, semantic_schema_sha256: old.semantic_schema_sha256.to_vec(),
                blob_field_id: Some(old.qualified_blob_field_id().unwrap()), field_rows_sha256: original_row_facts().to_vec(), field_segment_seal: None, segment_manifest: None, field_tree_seal: None,
            };
            let selected = base.receipts.as_ref().unwrap();
            let mut receipts = vec![selected.manifest.as_ref().unwrap()];
            receipts.extend(selected.objects.iter());
            let count = receipts.len();
            let mut total_callbacks = count;
            let mut owners = vec![owner(old.manifest_bytes.clone(), &closed)];
            owners.extend(entries.into_iter().map(|(_, bytes)| owner(bytes, &closed)));
            let (parent, source) = unsafe { reopen_oss_blob_append_parent(&base, &mut owners,
                task.clone(), 4 * MIB).await }.unwrap();
            let intent = "2b".repeat(32);
            let transaction = uuid::Uuid::new_v4();
            let next = if let Some(placement) = placement {
                use arrow_array::{Int64Array, LargeBinaryArray, StringArray, StructArray, RecordBatch,
                    RecordBatchIterator};
                use arrow_buffer::NullBuffer;
                use arrow_schema::DataType;
                let page = SnapshotReadSession::retained_partition_page(SnapshotReadInput {
                    membership: ReadMembership::CatalogV1 { id: accepted.membership_id.clone(),
                        schema_sha256: old.physical_schema_sha256 },
                    version: 1, manifest_sha256: old.manifest_sha256,
                    manifest: source.open(&manifest_receipt).await.unwrap(), dataset_root: source.root.clone(),
                    bases: HashMap::new(), objects: HashMap::new(),
                }, None, 1, 4 * MIB).await.unwrap();
                assert_eq!(page.partitions[0].physical_rows, 4);
                let descriptors = selected.objects.iter().filter(|member| member.relative_path.starts_with("data/"))
                    .cloned().collect::<Vec<_>>();
                let descriptor_digest = lance_object_membership_digest(&root, &SCOPE, &descriptors).unwrap();
                let row = if inline { 2 } else { 3 };
                let selected_cell = LanceBlobSelection {
            closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],
                    accepted_snapshot: Some(accepted.clone()), semantic_schema_sha256: Some(Checksum {
                        algorithm: Algorithm::Sha256 as i32, digest: old.semantic_schema_sha256.to_vec() }),
                    partition_id: page.partitions[0].partition_id, physical_offset: row, stable_row_id: u64::from(row),
                    field_id: old.qualified_blob_field_id().unwrap(), manifest: Some(manifest_receipt.clone()),
                    descriptor_objects: descriptors, metadata_budget_bytes: 4 * MIB, decoded_byte_budget: 4 * MIB,
                    selected_membership_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32,
                        digest: descriptor_digest.to_vec() }), complete_data_objects: selected.complete_data_objects,
                    complete_membership_sha256: selected.complete_membership_sha256.clone(),
                    object_read_budget_bytes: 16 * MIB, field_name: "payload".into(),
                };
                let (plan, _) = plan(&source, &selected_cell).await.unwrap();
                let descriptor = plan.blob_descriptor.as_ref().unwrap();
                assert_eq!(descriptor.placement, placement as i32);
                let payload = selected.objects.iter().find(|r| r.relative_path == descriptor.relative_path)
                    .unwrap().clone();
                let length = expected.len() as u64;
                let execution = "fixture-original-oss-held-append";
                let media = OriginalArrowRetainedMediaInput { payload_member_proof: None, external_reference: false, selection: Some(selected_cell), original_plan: Some(plan),
                    payload: Some(payload), destination_column: "payload".into(), execution_id: execution.into(),
                    source_hold_id: format!("original-blob-write:{execution}:generation:0:attempt:retained-media"),
                    range_offset: if inline { 1 } else { 17 }, range_length: length,
                    range_sha256: Some(checksum(&expected)),
                };
                let mut replaced = media.clone();
                replaced.payload.as_mut().unwrap().revision.as_mut().unwrap().version_id = "other".into();
                assert!(resolve_oss_retained_append_input(&source, &base, &replaced).await.is_err());
                if inline {
                    let mut beyond_cell = media.clone();
                    beyond_cell.range_length += 1;
                    assert!(resolve_oss_retained_append_input(&source, &base, &beyond_cell).await.is_err());
                }
                let resolved = resolve_oss_retained_append_input(&source, &base, &media).await.unwrap();
                let schema = ordinary_media(false).schema();
                let DataType::Struct(fields) = schema.field(1).data_type() else { unreachable!() };
                let column = StructArray::new(fields.clone(), vec![
                    Arc::new(LargeBinaryArray::from_iter([None::<&[u8]>])),
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ], Some(NullBuffer::from(vec![true])));
                let batch = RecordBatch::try_new(schema.clone(), vec![
                    Arc::new(Int64Array::from(vec![4])), Arc::new(column),
                ]).unwrap();
                crate::blob::managed_write::prepare_managed_blob_append_resolved(&std::env::temp_dir(),
                    Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema)), MIB as usize,
                    16 * MIB, 4 * MIB, &intent, transaction, 2000, &parent, resolved).await.unwrap()
            } else {
                prepare_managed_blob_append(&std::env::temp_dir(), ordinary_media(false),
                    (8 * MIB) as usize, 16 * MIB, 4 * MIB, &intent, transaction, 2000, &parent).await.unwrap()
            };
            assert_eq!(next.manifest.version, 2);
            if inline {
                // The SDK materializes the selected bytes in a new managed object, even for a tiny source.
                assert!(next.members.iter().any(|member| member.relative_path.starts_with("_blobs/")));
            }
            assert_eq!(next.manifest.next_row_id, if held { 5 } else { 8 });
            if held {
                let mut roster = vec![receipt(&format!("_pangrova/prepared/{intent}.manifest"), &next.manifest_bytes),
                    receipt(&next.transaction_relative_path, &next.transaction_bytes)];
                let mut slots = vec![owner(next.manifest_bytes.clone(), &closed), owner(next.transaction_bytes.clone(), &closed)];
                for member in &next.members {
                    let mut bytes = Vec::new();
                    let mut offset = 0;
                    while offset < member.bytes {
                        let count = (member.bytes - offset).min(MIB) as usize;
                        bytes.extend_from_slice(&next.read_member_range(&member.relative_path, offset, count).await.unwrap());
                        offset += count as u64;
                    }
                    roster.push(receipt(&member.relative_path, &bytes));
                    slots.push(owner(bytes, &closed));
                }
                total_callbacks += slots.len();
                let candidate = unsafe { NativeJoinedBlobSource::take_root(&root, &SCOPE,
                    &roster.iter().collect::<Vec<_>>(), &mut slots, task.clone(), 258) }.unwrap();
                let mut objects = parent.receipts.clone();
                for receipt in &roster[2..] {
                    let exact = candidate.open(receipt).await.unwrap();
                    objects.insert((None, exact.location().clone()), exact);
                }
                let observed = observe_managed_blob_candidate_with_parent(candidate.root(),
                    candidate.open(&roster[0]).await.unwrap(), candidate.open(&roster[1]).await.unwrap(), objects,
                    &ManagedBlobCandidateExpectation { external: None, intent: &intent, transaction_id: transaction,
                        timestamp_nanos: 2000, rows: 5, manifest_sha256: next.manifest_sha256,
                        transaction_sha256: next.transaction_sha256, physical_schema_sha256: next.physical_schema_sha256,
                        semantic_schema_sha256: next.semantic_schema_sha256,
                        blob_field_ids: next.blob_field_ids().to_vec(), metadata_budget: 4 * MIB },
                    Some(&parent)).await.unwrap();
                observed.require_retained_append(old.qualified_blob_field_id().unwrap(), 4, expected.len() as u64,
                    Sha256::digest(&expected).into()).unwrap();
                assert!(slots.iter().all(|slot| slot.owner.is_null()));
                drop(candidate);
                // The candidate callback roster has joined together with the original source task below.
            }
            assert_eq!(parent.manifest.version, 1);
            assert!(next.manifest.fragments.iter().take(old.manifest.fragments.len())
                .eq(old.manifest.fragments.iter()));
            assert_eq!(next.physical_schema_sha256, old.physical_schema_sha256);
            assert_eq!(next.semantic_schema_sha256, old.semantic_schema_sha256);
            assert!(next.members.iter().all(|member| old.members.iter()
                .all(|prior| prior.relative_path != member.relative_path)));
            for receipt in &receipts {
                let exact = source.open(receipt).await.unwrap();
                assert_eq!(digest_object_window(&exact, MIB as usize).await.unwrap(),
                    digest32(receipt.content_sha256.as_ref()).unwrap());
            }
            next.retire_stage().unwrap();
            drop(next);
            drop(parent);
            drop(source);
            task.close().await.unwrap();
            assert!(owners.iter().all(|owner| owner.owner.is_null()));
            assert_eq!(closed.load(Ordering::Relaxed), total_callbacks);
        });
    }
}
