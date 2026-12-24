//! Actual private canonical scalar-index preparation and observation. Reopen
//! the original immutable retained S3 or OSS members through the same joined source
//! transport, and never echo a request as proof of SDK completion.
use std::{collections::HashSet, path::Path as FsPath, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use futures::TryStreamExt;
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, AcceptedSourceSnapshotRef, Checksum, LanceScalarIndexKind,
        LanceScalarIndexPrepareRequest, LanceScalarIndexPrepareResult, LanceScalarIndexMemberFact,
        LanceScalarIndexSdkSegment,
        LanceScalarIndexObserveRequest, LanceScalarIndexObserveResult, LanceReadObjectReceipt,
        LanceScalarIndexMemberPutRequest, LanceScalarIndexMemberPutResult,
        LanceScalarIndexRetireRequest, LanceScalarIndexRetireResult, ExactObjectRevisionRef,
        exact_object_revision_ref::Provider,
    },
    storage::exact_object::ExactObject,
    storage::joined_owner::JoinedReadTask,
    table::managed_reference::{
        exact_managed_root, original_managed_object, require_original_manifest, remaining_commit_time,
        lance_object_membership_digest,
    },
    table::snapshot::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES, MAX_PARTITION_REQUIREMENTS,
        MAX_PARTITION_REQUIREMENT_BYTES, index_query},
    table::snapshot::scalar_index_build::{
        observe_scalar_candidate, observe_sdk_scalar_candidate, ScalarBuildGrant, ScalarIndexStage,
    },
    blob::retained_source::{digest32, joined_source, manifest_input, RetainedSource},
    storage::execution_context::StorageContext,
    storage::payload::OwnedPayload,
};

#[path = "oss_scalar.rs"]
mod oss_scalar_index;
use oss_scalar_index::{ScalarRead, ScalarSource, ScalarPut};

type Result<T> = std::result::Result<T, String>;
const MAX_PREPARE_BYTES: usize = 2 * 1024 * 1024;
const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
const MAX_INDEX_BYTES: u64 = 64 * 1024 * 1024;

fn checksum(digest: [u8; 32]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() }
}
fn canonical_uuid(value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).ok().filter(|uuid| !uuid.is_nil() && uuid.hyphenated().to_string() == value)
        .ok_or_else(|| "Scalar index requires its original canonical allocated UUID".into())
}
fn allocated_uuid(domain: &str, proposal: &str) -> Uuid {
    let mut digest = Sha256::new();
    for value in [domain, proposal] {
        digest.update((value.len() as u32).to_be_bytes());
        digest.update(value.as_bytes());
    }
    let digest = digest.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}
fn fingerprint(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// A canonical ordinary typed payload, not a request/credential/admission.
/// The actual host selected Worker, current original DB owner and local
/// bound separately control whether it may invoke this private function.
pub(crate) fn decode_prepare(bytes: &[u8]) -> Result<LanceScalarIndexPrepareRequest> {
    if bytes.is_empty() || bytes.len() > MAX_PREPARE_BYTES {
        return Err("Scalar prepare exceeds its original typed request bound".into());
    }
    let request = LanceScalarIndexPrepareRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Scalar prepare is not the original canonical typed request".into());
    }
    Ok(request)
}

fn original_grant(request: &LanceScalarIndexPrepareRequest) -> Result<(ScalarBuildGrant, Option<Uuid>)> {
    let owner = request.execution_owner.as_ref().ok_or("Missing original scalar execution owner")?;
    let worker = request.target_worker.as_ref().ok_or("Missing original scalar registered Worker")?;
    let security = request.security.as_ref().ok_or("Missing scalar original security scope")?;
    if request.execution_id.is_empty() || request.target_worker_id.is_empty()
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty()
        || owner.owner_id.is_empty() || owner.owner_incarnation.is_empty() || owner.fencing_token == 0
        || request.control_epoch == 0 || security.tenant_id.is_empty() || security.principal.is_empty()
        || request.expected_rows == 0 || request.expected_rows > index_query::MAX_QUERY_ROWS
        || !fingerprint(&request.proposal_fingerprint)
        || !LanceScalarIndexKind::from_str_name("LANCE_SCALAR_INDEX_KIND_BTREE")
            .is_some_and(|kind| request.kind == kind as i32)
        || request.source_read_budget_bytes == 0 || request.index_write_budget_bytes == 0
        || request.index_write_budget_bytes > MAX_INDEX_BYTES || request.maximum_index_members == 0
        || request.maximum_index_members as usize > MAX_PARTITION_REQUIREMENTS
        || request.metadata_budget_bytes == 0 || request.metadata_budget_bytes > MAX_METADATA_BYTES
        || request.stable_field_id < 0 || request.timestamp_epoch_nanos == 0
    {
        return Err("Scalar preparation differs from its bounded original owner/field/grant".into());
    }
    let index_uuid = canonical_uuid(&request.index_uuid)?;
    let transaction_uuid = canonical_uuid(&request.transaction_uuid)?;
    if index_uuid != allocated_uuid("pangrova-lance-scalar-index-uuid-v1", &request.proposal_fingerprint)
        || transaction_uuid != allocated_uuid("pangrova-lance-scalar-index-transaction-v1", &request.proposal_fingerprint)
    {
        return Err("Scalar index IDs differ from their original durable proposal allocation".into());
    }
    let second = if request.second_segment_uuid.is_empty() {
        None
    } else {
        let id = canonical_uuid(&request.second_segment_uuid)?;
        if id != allocated_uuid("pangrova-lance-scalar-index-second-uuid-v1", &request.proposal_fingerprint)
            || id == index_uuid || id == transaction_uuid || request.maximum_index_members < 2
        {
            return Err("Second scalar segment differs from its exact proposal allocation".into());
        }
        Some(id)
    };
    Ok((ScalarBuildGrant {
        rows: request.expected_rows, field: request.stable_field_id, field_name: request.field_name.clone(),
        index_name: request.index_name.clone(), index_uuid, transaction_uuid,
        intent: request.proposal_fingerprint.clone(),
        timestamp_nanos: u128::from(request.timestamp_epoch_nanos), output_bytes: request.index_write_budget_bytes,
        output_objects: request.maximum_index_members as usize, metadata_bytes: request.metadata_budget_bytes,
    }, second))
}

fn generated_fragment_scope(request: &LanceScalarIndexPrepareRequest) -> Result<Vec<(u32, u64)>> {
    let scope = request.sdk_fragments.iter().map(|fragment| (fragment.fragment_id, fragment.visible_rows))
        .collect::<Vec<_>>();
    let residual = request.sdk_residual_fragment.as_ref().map(|item| (item.fragment_id, item.visible_rows));
    if scope.is_empty() && residual.is_none() { return Ok(scope); }
    if !request.second_segment_uuid.is_empty() || scope.len() < 2
        || scope.len() + residual.is_some() as usize > index_query::MAX_QUERY_FRAGMENTS
        || scope.len() > request.maximum_index_members as usize
        || scope.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        || residual.is_some_and(|(id, count)| scope.len() != 2 || count == 0
            || scope.iter().any(|(fragment, _)| *fragment == id))
    {
        return Err("SDK BTree preparation mixes profiles or has a noncanonical fragment scope".into());
    }
    let total = scope.iter().copied().chain(residual).try_fold(0u64, |rows, (_, count)| {
        rows.checked_add(count).filter(|_| count > 0).ok_or("Invalid SDK BTree fragment row count")
    })?;
    if total != request.expected_rows {
        return Err("SDK BTree fragment scope differs from its exact original row population".into());
    }
    Ok(scope)
}

fn require_complete_original(request: &LanceScalarIndexPrepareRequest) -> Result<&AcceptedSourceSnapshotRef> {
    if request.accepted_source.as_ref().is_some_and(|source| source.dataset_uri.starts_with("oss://"))
        && (!request.second_segment_uuid.is_empty() || !request.sdk_fragments.is_empty()
            || request.sdk_residual_fragment.is_some()) {
        return Err("OSS scalar preparation requires one originally reserved BTree".into());
    }
    require_complete_index_scope(
        request.accepted_source.as_ref(), request.catalog.as_ref(), request.security.as_ref(),
        request.exact_receipts.as_ref(), request.source_read_budget_bytes, false)
}

fn require_complete_index_scope<'a>(
    accepted: Option<&'a AcceptedSourceSnapshotRef>,
    catalog: Option<&crate::canonical::pangrova::protocol::v2::CatalogExecutionBinding>,
    security: Option<&crate::canonical::pangrova::protocol::v2::SecurityContext>,
    receipts: Option<&crate::canonical::pangrova::protocol::v2::LancePartitionReadReceipts>,
    source_read_budget_bytes: u64, allow_original_ranked_index: bool,
) -> Result<&'a AcceptedSourceSnapshotRef> {
    let accepted = accepted.ok_or("Missing original retained index source")?;
    let catalog = catalog.ok_or("Missing original index catalog")?;
    let security = security.ok_or("Missing original index security")?;
    let receipts = receipts.ok_or("Missing original index DATA closure")?;
    crate::table::managed_reference::require_legacy_receipts(receipts)?;
    let (provider, root) = oss_scalar_index::index_root(accepted, !allow_original_ranked_index)?;
    if accepted.catalog.as_ref() != Some(catalog) || accepted.tenant_id != security.tenant_id
        || !receipts.physical_projection.is_empty() || receipts.objects.is_empty()
        || receipts.objects.len() >= MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects != receipts.objects.len() as u64
        || receipts.selected_membership_sha256 != receipts.complete_membership_sha256
    {
        return Err("Scalar preparation requires its complete original accepted DATA closure".into());
    }
    let original_receipt = receipts.manifest.as_ref().ok_or("Missing exact original scalar manifest")?;
    let original_manifest = crate::table::managed_reference::original_managed_object_for(&root, &accepted.exact_revision_scope_sha256, original_receipt, provider)?;
    require_original_manifest(accepted, original_receipt, &original_manifest)?;
    let mut path_bytes = 0usize;
    let mut read_bytes = original_manifest.bytes;
    let mut previous: Option<&str> = None;
    let mut has_data = false;
    for receipt in &receipts.objects {
        let current = crate::table::managed_reference::original_managed_object_for(&root, &accepted.exact_revision_scope_sha256, receipt, provider)?;
        let is_data = receipt.relative_path.starts_with("data/");
        has_data |= is_data;
        if current.path == original_manifest.path || previous.is_some_and(|path| path >= receipt.relative_path.as_str())
            || current.bytes == 0 || !(is_data || (allow_original_ranked_index && receipt.relative_path.starts_with("_indices/")))
        {
            return Err("Scalar preparation repeats or differs from original canonical DATA member".into());
        }
        previous = Some(&receipt.relative_path);
        path_bytes = path_bytes.checked_add(receipt.relative_path.len())
            .filter(|bytes| *bytes <= MAX_PARTITION_REQUIREMENT_BYTES)
            .ok_or("Original scalar receipt paths exceed their bound")?;
        read_bytes = read_bytes.checked_add(current.bytes).ok_or("Scalar source byte extent overflow")?;
    }
    if !has_data || read_bytes > source_read_budget_bytes
        || lance_object_membership_digest(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256,
            &receipts.objects)? != digest32(receipts.complete_membership_sha256.as_ref())?
    {
        return Err("Scalar original DATA receipts differ from their complete membership seal".into());
    }
    Ok(accepted)
}

async fn open_complete_original(source: &ScalarSource<'_>, request: &LanceScalarIndexPrepareRequest,
    accepted: &AcceptedSourceSnapshotRef, decoded_budget: usize, task: &Arc<JoinedReadTask>)
    -> Result<Arc<SnapshotReadSession>> {
    match source {
        ScalarSource::S3(reader) => open_complete_index_scope(reader, request.exact_receipts.as_ref(), accepted,
            request.expected_rows, request.metadata_budget_bytes, decoded_budget, task).await,
        ScalarSource::Oss { .. } => source.open_original(request, accepted, decoded_budget, task).await,
    }
}

async fn open_complete_index_scope(source: &RetainedSource<'_>,
    receipts: Option<&crate::canonical::pangrova::protocol::v2::LancePartitionReadReceipts>,
    accepted: &AcceptedSourceSnapshotRef, expected_rows: u64, metadata_budget_bytes: u64,
    decoded_budget: usize, task: &Arc<JoinedReadTask>) -> Result<Arc<SnapshotReadSession>> {
    let receipts = receipts.ok_or("Missing original index receipts")?;
    let mut input = manifest_input(source, accepted, receipts.manifest.as_ref()
        .ok_or("Missing original index manifest")?).await?;
    for receipt in &receipts.objects {
        let exact = source.open(receipt).await?;
        if input.objects.insert((None, exact.location().clone()), exact).is_some() {
            return Err("Repeated original scalar DATA receipt".into());
        }
    }
    SnapshotReadSession::open_joined(input, task, expected_rows,
        metadata_budget_bytes, decoded_budget).await.map_err(|error| error.to_string())
}

pub(crate) struct PreparedScalarStage {
    // The complete original canonical bytes remain the process-local stage key.
    pub(crate) original: LanceScalarIndexPrepareRequest,
    pub(crate) request_sha256: [u8; 32],
    pub(crate) response: LanceScalarIndexPrepareResult,
    pub(crate) response_sha256: [u8; 32],
    pub(crate) stage: ScalarIndexStage,
    uploads: Vec<Option<MemberUpload>>,
}

/// The host passes actual separately reserved local memory/spill/read limits.
/// SDK success is returned only after real exact input callbacks have joined;
/// the bounded closed INDEX stage remains privately owned until durable retire.
async fn prepare_scalar_stage(
    storage: ScalarRead<'_>, request: LanceScalarIndexPrepareRequest, spill: &FsPath,
    local_read_bytes: u64, local_spill_bytes: u64, local_decoded_bytes: usize,
) -> Result<PreparedScalarStage> {
    let (grant, second) = original_grant(&request)?;
    let sdk_fragments = generated_fragment_scope(&request)?;
    let accepted = require_complete_original(&request)?;
    if request.source_read_budget_bytes > local_read_bytes
        || request.index_write_budget_bytes > local_spill_bytes
        || local_decoded_bytes == 0 || local_decoded_bytes > MAX_DECODED_BYTES {
        return Err("Scalar preparation exceeds its actual Worker-local grants".into());
    }
    remaining_commit_time(request.deadline_epoch_ms)?;
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let source = storage.source(accepted, &request, None, task.clone()).await?;
        let session = open_complete_original(&source, &request, accepted, local_decoded_bytes, &task).await?;
        if sdk_fragments.is_empty() {
            session.prepare_scalar_index(&grant, spill, second).await
        } else if let Some(residual) = &request.sdk_residual_fragment {
            session.prepare_sdk_scalar_candidate(&grant, spill, &sdk_fragments,
                Some((residual.fragment_id, residual.visible_rows))).await
        } else {
            session.prepare_sdk_scalar_index(&grant, spill, &sdk_fragments).await
        }.map_err(|error| error.to_string())
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(request.deadline_epoch_ms)?;
    let stage = result?;
    // Canonical message has no maps; its exact bytes remain the original V194
    // typed request identity as persisted and sent by the producer owner.
    let request_sha256 = Sha256::digest(request.encode_to_vec()).into();
    let response = LanceScalarIndexPrepareResult {
        proposal_fingerprint: request.proposal_fingerprint.clone(),
        prepare_request_sha256: Some(checksum(request_sha256)),
        index_uuid: request.index_uuid.clone(), transaction_uuid: request.transaction_uuid.clone(),
        stable_field_id: request.stable_field_id, indexed_rows: stage.rows,
        manifest_bytes: stage.frozen.manifest_bytes.clone(),
        manifest_sha256: Some(checksum(stage.frozen.candidate_manifest_sha256)),
        transaction_bytes: stage.frozen.transaction_bytes.clone(),
        transaction_sha256: Some(checksum(stage.frozen.transaction_sha256)),
        index_members: stage.outputs().iter().map(|member| LanceScalarIndexMemberFact {
            relative_path: member.relative.clone(), size_bytes: member.size(),
            content_sha256: Some(checksum(member.sha256)),
        }).collect(),
        sdk_segments: stage.sdk_segments.iter().map(|(fragment_id, uuid)| LanceScalarIndexSdkSegment {
            fragment_id: *fragment_id, physical_index_uuid: uuid.hyphenated().to_string(),
        }).collect(),
        sdk_joined: true,
    };
    let response_sha256 = Sha256::digest(response.encode_to_vec()).into();
    let uploads = (0..stage.outputs().len()).map(|_| None).collect();
    Ok(PreparedScalarStage { original: request, request_sha256, response, response_sha256, stage, uploads })
}

async fn require_exact_payload(object: &ExactObject, receipt: &LanceReadObjectReceipt) -> Result<()> {
    let expected = digest32(receipt.content_sha256.as_ref())?;
    let mut digest = Sha256::new();
    let mut bytes = 0u64;
    let mut stream = object.stream_range(0..object.size(), 65_536).await.map_err(|error| error.to_string())?;
    while let Some(chunk) = stream.try_next().await.map_err(|error| error.to_string())? {
        bytes = bytes.checked_add(chunk.len() as u64).ok_or("Scalar receipt readback overflow")?;
        digest.update(chunk);
    }
    if bytes != object.size() || <[u8; 32]>::from(digest.finalize()) != expected {
        return Err("Observed index member differs from its original immutable receipt".into());
    }
    Ok(())
}

pub(crate) fn decode_observe(bytes: &[u8]) -> Result<LanceScalarIndexObserveRequest> {
    // The request includes the original bounded prepare, plus exact final
    // version receipts; no candidate bytes or credentials need to cross it.
    if bytes.is_empty() || bytes.len() > 2 * MAX_PREPARE_BYTES {
        return Err("Scalar observation exceeds its original typed request bound".into());
    }
    let request = LanceScalarIndexObserveRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Scalar observe is not the original canonical typed request".into());
    }
    Ok(request)
}

fn canonical_sdk_roster(original: &LanceScalarIndexPrepareRequest, request: &LanceScalarIndexObserveRequest,
    fragments: &[(u32, u64)], grant: &ScalarBuildGrant) -> Result<Vec<(u32, Uuid)>> {
    if fragments.len() != request.sdk_segments.len() {
        return Err("Independent SDK BTree observation has incomplete original fragment assignments".into());
    }
    let mut distinct = HashSet::new();
    fragments.iter().zip(&request.sdk_segments).map(|((fragment, _), received)| {
        let id = canonical_uuid(&received.physical_index_uuid)?;
        if received.fragment_id != *fragment || id == grant.index_uuid || id == grant.transaction_uuid
            || !distinct.insert(id)
        {
            return Err("SDK BTree observer found a changed original fragment or physical identity".into());
        }
        if request.observer_worker_id == original.target_worker_id
            || request.observer_worker.as_ref() == original.target_worker.as_ref()
        {
            return Err("SDK BTree producer cannot act as its own independent observer".into());
        }
        Ok((*fragment, id))
    }).collect()
}

fn sdk_roster_digest(original: &LanceScalarIndexPrepareRequest, fragments: &[(u32, u64)], ids: &[(u32, Uuid)],
    by_segment: &[Vec<(&LanceReadObjectReceipt, u64, [u8; 32])>]) -> [u8; 32] {
    fn frame(digest: &mut Sha256, value: &str) {
        digest.update((value.len() as u32).to_be_bytes());
        digest.update(value.as_bytes());
    }
    let mut digest = Sha256::new();
    for value in ["pangrova-sdk-btree-physical-roster-v1", &original.proposal_fingerprint,
        &original.index_uuid, &original.transaction_uuid, &ids.len().to_string()]
    {
        frame(&mut digest, value);
    }
    for (((fragment, rows), (_, uuid)), files) in fragments.iter().zip(ids).zip(by_segment) {
        for value in [fragment.to_string(), rows.to_string(), uuid.hyphenated().to_string(), files.len().to_string()] {
            frame(&mut digest, &value);
        }
        for (member, size, checksum) in files {
            let hex = checksum.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
            frame(&mut digest, &member.relative_path);
            frame(&mut digest, &size.to_string());
            frame(&mut digest, &hex);
        }
    }
    digest.finalize().into()
}

struct ObserveScope<'a> {
    original: &'a LanceScalarIndexPrepareRequest,
    accepted: &'a AcceptedSourceSnapshotRef,
    manifest: &'a LanceReadObjectReceipt,
    transaction: &'a LanceReadObjectReceipt,
    expected_manifest_sha256: [u8; 32],
    expected_transaction_sha256: [u8; 32],
    complete_membership_sha256: [u8; 32],
    sdk_fragments: Vec<(u32, u64)>,
    sdk_ids: Vec<(u32, Uuid)>,
    sdk_roster_sha256: Option<[u8; 32]>,
}

impl ObserveScope<'_> {
    fn residual_fragment(&self) -> Option<(u32, u64)> {
        self.original.sdk_residual_fragment.as_ref().map(|item| (item.fragment_id, item.visible_rows))
    }

    fn residual_coverage_sha256(&self) -> Option<[u8; 32]> {
        self.residual_fragment().map(|uncovered| index_query::residual_coverage_commitment(
            self.expected_manifest_sha256, self.original.expected_rows,
            &self.sdk_ids.iter().map(|(_, uuid)| *uuid).collect::<Vec<_>>(), &[uncovered]))
    }
}

fn require_observe_scope(request: &LanceScalarIndexObserveRequest) -> Result<ObserveScope<'_>> {
    let original = request.original.as_ref().ok_or("Observation lacks original scalar prepare")?;
    let accepted = require_complete_original(original)?;
    let (grant, second) = original_grant(original)?;
    let sdk_fragments = generated_fragment_scope(original)?;
    let sdk_ids = canonical_sdk_roster(original, request, &sdk_fragments, &grant)?;
    let owner = request.execution_owner.as_ref().ok_or("Missing current original scalar observer owner")?;
    let worker = request.observer_worker.as_ref().ok_or("Missing actual original scalar observer Worker")?;
    let original_upper_read = original.source_read_budget_bytes.checked_add(original.index_write_budget_bytes)
        .and_then(|bytes| bytes.checked_add(original.metadata_budget_bytes))
        .ok_or("Original observer read bound overflow")?;
    digest32(request.prepare_response_sha256.as_ref())?;
    if owner.owner_id.is_empty() || owner.owner_incarnation.is_empty() || owner.fencing_token == 0
        || request.control_epoch == 0 || request.observer_worker_id.is_empty()
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty()
        || request.object_read_budget_bytes == 0 || request.object_read_budget_bytes > original_upper_read
        || request.index_members.is_empty() || request.index_members.len() > grant.output_objects
    {
        return Err("Scalar independent observation exceeds its original issued owner/grant".into());
    }
    let (provider, root) = oss_scalar_index::index_root(accepted, true)?;
    let manifest = request.manifest.as_ref().ok_or("Missing actual scalar candidate manifest receipt")?;
    let transaction = request.transaction.as_ref().ok_or("Missing actual scalar candidate transaction receipt")?;
    let observed_manifest = crate::table::managed_reference::original_managed_object_for(&root, &accepted.exact_revision_scope_sha256, manifest, provider)?;
    let observed_transaction = crate::table::managed_reference::original_managed_object_for(&root, &accepted.exact_revision_scope_sha256, transaction, provider)?;
    if manifest.relative_path != format!("_pangrova/prepared/{}.manifest", original.proposal_fingerprint)
        || transaction.relative_path != format!("_transactions/{}-{}.txn", accepted.version, original.transaction_uuid)
        || observed_manifest.bytes == 0 || observed_transaction.bytes == 0
        || observed_manifest.bytes.checked_add(observed_transaction.bytes)
            .is_none_or(|bytes| bytes > grant.metadata_bytes)
    {
        return Err("Scalar observation metadata differs from its original reserved publication objects".into());
    }
    let original_data = &original.exact_receipts.as_ref().unwrap().objects;
    if original_data.len().checked_add(request.index_members.len())
        .is_none_or(|count| count >= MAX_PARTITION_REQUIREMENTS)
    {
        return Err("Scalar observation exceeds the original complete immutable receipt bound".into());
    }
    let prefixes = if sdk_ids.is_empty() {
        [Some(grant.index_uuid), second].into_iter().flatten().map(|id| format!("_indices/{id}/"))
            .collect::<Vec<_>>()
    } else {
        sdk_ids.iter().map(|(_, id)| format!("_indices/{id}/")).collect()
    };
    let mut by_segment = vec![Vec::new(); prefixes.len()];
    let mut members = original_data.clone();
    let mut previous: Option<&str> = None;
    let mut bytes = 0u64;
    for member in &request.index_members {
        let object = crate::table::managed_reference::original_managed_object_for(&root, &accepted.exact_revision_scope_sha256, member, provider)?;
        let segment = prefixes.iter().position(|prefix| member.relative_path.strip_prefix(prefix.as_str())
            .is_some_and(|name| !name.is_empty() && !name.contains('/') && name.ends_with(".lance")))
            .ok_or("Scalar observed member differs from its original allocated segments")?;
        if previous.is_some_and(|path| path >= member.relative_path.as_str())
            || object.bytes == 0
        {
            return Err("Scalar observed member differs from its original closed index namespace".into());
        }
        by_segment[segment].push((member, object.bytes, object.sha256));
        previous = Some(&member.relative_path);
        bytes = bytes.checked_add(object.bytes).filter(|total| *total <= grant.output_bytes)
            .ok_or("Scalar observed index bytes exceed the original stage grant")?;
        members.push(member.clone());
    }
    if by_segment.iter().any(Vec::is_empty) {
        return Err("Scalar observation lacks an original segment's immutable members".into());
    }
    members.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    let closure = lance_object_membership_digest(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256, &members)?;
    let sdk_roster_sha256 = (!sdk_ids.is_empty())
        .then(|| sdk_roster_digest(original, &sdk_fragments, &sdk_ids, &by_segment));
    Ok(ObserveScope {
        original, accepted, manifest, transaction, sdk_fragments, sdk_ids, sdk_roster_sha256,
        expected_manifest_sha256: observed_manifest.sha256,
        expected_transaction_sha256: observed_transaction.sha256,
        complete_membership_sha256: closure,
    })
}

/// Independent observer reads the actual original source and each exact
/// already-verified candidate object, on its own original Worker-local grant.
/// Native manifest, transaction and complete official search coverage must
/// all agree before the original owner can adopt the result.
async fn observe_scalar_index(
    storage: ScalarRead<'_>, request: &LanceScalarIndexObserveRequest,
    local_read_bytes: u64, local_decoded_bytes: usize,
) -> Result<LanceScalarIndexObserveResult> {
    let scope = require_observe_scope(request)?;
    let (grant, second) = original_grant(scope.original)?;
    if request.object_read_budget_bytes > local_read_bytes
        || local_decoded_bytes == 0 || local_decoded_bytes > MAX_DECODED_BYTES {
        return Err("Scalar observation exceeds its actual Worker-local resource grants".into());
    }
    remaining_commit_time(request.deadline_epoch_ms)?;
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let source = storage.source(scope.accepted, scope.original, Some(request), task.clone()).await?;
        let original = open_complete_original(&source, scope.original, scope.accepted, local_decoded_bytes, &task).await?;
        let original_members = &scope.original.exact_receipts.as_ref().unwrap().objects;
        let mut objects = std::collections::HashMap::new();
        for member in original_members {
            let exact = source.open(member).await?;
            if objects.insert((None, exact.location().clone()), exact).is_some() {
                return Err("Repeated original scalar DATA in independent observation".to_owned());
            }
        }
        for member in &request.index_members {
            let exact = source.open(member).await?;
            require_exact_payload(&exact, member).await?;
            if objects.insert((None, exact.location().clone()), exact).is_some() {
                return Err("Repeated scalar INDEX in independent observation".to_owned());
            }
        }
        let candidate_manifest = source.open(scope.manifest).await?;
        let transaction = source.open(scope.transaction).await?;
        let candidate = SnapshotReadSession::open_joined(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: scope.original.proposal_fingerprint.clone(),
                schema_sha256: digest32(scope.accepted.physical_schema_sha256.as_ref())?,
            },
            version: scope.accepted.version.checked_add(1).ok_or("Scalar candidate version overflow")?,
            manifest_sha256: scope.expected_manifest_sha256,
            manifest: candidate_manifest, dataset_root: source.root().clone(),
            bases: std::collections::HashMap::new(), objects,
        }, &task, grant.rows, grant.metadata_bytes, local_decoded_bytes).await.map_err(|error| error.to_string())?;
        let rows = if scope.sdk_ids.is_empty() {
            observe_scalar_candidate(&original, &candidate, &transaction,
                scope.expected_transaction_sha256, &grant, second).await
        } else {
            observe_sdk_scalar_candidate(&original, &candidate, &transaction,
                scope.expected_transaction_sha256, &grant, &scope.sdk_fragments, &scope.sdk_ids, scope.residual_fragment()).await
        }.map_err(|error| error.to_string())?;
        Ok(LanceScalarIndexObserveResult {
            proposal_fingerprint: scope.original.proposal_fingerprint.clone(),
            observe_request_sha256: Some(checksum(Sha256::digest(request.encode_to_vec()).into())),
            prepare_response_sha256: request.prepare_response_sha256.clone(),
            index_uuid: scope.original.index_uuid.clone(), transaction_uuid: scope.original.transaction_uuid.clone(),
            stable_field_id: scope.original.stable_field_id, field_name: scope.original.field_name.clone(),
            index_name: scope.original.index_name.clone(), kind: scope.original.kind, indexed_rows: rows,
            complete_coverage: rows == grant.rows,
            manifest_sha256: Some(checksum(scope.expected_manifest_sha256)),
            transaction_sha256: Some(checksum(scope.expected_transaction_sha256)),
            original_data_members: original_members.clone(), index_members: request.index_members.clone(),
            complete_membership_sha256: Some(checksum(scope.complete_membership_sha256)),
            sdk_roster_sha256: scope.sdk_roster_sha256.map(checksum),
            residual_coverage_sha256: scope.residual_coverage_sha256().map(checksum),
            sdk_joined: true,
        })
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(request.deadline_epoch_ms)?;
    result
}

struct ClosedIndexMemberReceipt {
    revision: ExactObjectRevisionRef,
    content_sha256: Checksum,
    sdk_joined: bool,
}

fn require_index_payload(storage: &StorageContext, source: &AcceptedSourceSnapshotRef,
    catalog: &crate::canonical::pangrova::protocol::v2::CatalogExecutionBinding,
    output: &crate::table::snapshot::scalar_index_build::OfficialIndexOutput,
    payload: &OwnedPayload) -> Result<()> {
    storage.require_binding(catalog, &source.tenant_id)?;
    storage.require_uri(&source.dataset_uri, Some(&source.tenant_id))?;
    storage.require_source_revision_scope(&source.dataset_uri, &source.exact_revision_scope_sha256)?;
    if payload.as_ref().len() as u64 != output.size() {
        return Err("Index member requires its actual original Native payload allocation".into());
    }
    Ok(())
}

fn fill_index_payload(output: &crate::table::snapshot::scalar_index_build::OfficialIndexOutput,
    payload: &mut OwnedPayload) -> Result<()> {
    let runtime = crate::ffi::reader::runtime()?;
    runtime.block_on(async {
        let mut offset = 0usize;
        let mut chunks = output.chunks().await.map_err(|error| error.to_string())?;
        while let Some(chunk) = chunks.try_next().await.map_err(|error| error.to_string())? {
            let end = offset.checked_add(chunk.len()).filter(|end| *end <= payload.as_ref().len())
                .ok_or("Index stage payload extent overflow")?;
            payload.as_mut_slice()[offset..end].copy_from_slice(&chunk);
            offset = end;
        }
        if offset != payload.as_ref().len() { return Err("Original index member is incomplete".to_owned()); }
        Ok(())
    })?;
    Ok(())
}

fn transfer_closed_index_member(storage: &StorageContext, source: &AcceptedSourceSnapshotRef,
    output: &crate::table::snapshot::scalar_index_build::OfficialIndexOutput,
    mut payload: OwnedPayload, deadline: u64, release_state: &mut Option<Arc<AtomicBool>>,
) -> Result<ClosedIndexMemberReceipt> {
    fill_index_payload(output, &mut payload)?;
    remaining_commit_time(deadline)?;
    let uri = format!("{}/{}", source.dataset_uri, output.relative);
    storage.require_uri(&uri, Some(&source.tenant_id))?;
    let root = exact_managed_root(source)?;
    let relative = object_store::path::Path::parse(&output.relative).map_err(|error| error.to_string())?;
    let key = object_store::path::Path::from_iter(root.parts().chain(relative.parts()));
    // This is the same one conditional-create provider receipt transport as
    // the original scalar owner. State records the actual allocation drain
    // even when the original provider response is unknown.
    let (result, released) = storage.scoped_s3_session()?.put_versioned_tracked(&uri, &output.sha256, payload)?;
    *release_state = Some(released.clone());
    let version = String::from_utf8(result?).map_err(|_| "Original S3 version is not UTF-8")?;
    Ok(ClosedIndexMemberReceipt {
        revision: ExactObjectRevisionRef {
            provider: Provider::S3 as i32, scope_sha256: source.exact_revision_scope_sha256.clone(),
            object_key: key.as_ref().to_owned(), version_id: version, size_bytes: Some(output.size()),
        },
        content_sha256: checksum(output.sha256),
        sdk_joined: released.load(Ordering::Acquire),
    })
}

struct MemberUpload {
    reservation: String,
    // Actual provider response and actual allocation lifetime remain distinct.
    // A START without this response is never retry authority.
    returned: Option<LanceScalarIndexMemberPutResult>,
    released: Option<Arc<AtomicBool>>,
}

fn require_current_owner(owner: Option<&crate::canonical::pangrova::protocol::v2::ExecutionOwnerIdentity>,
    epoch: u64, deadline: u64) -> Result<()> {
    let owner = owner.ok_or("Missing current original scalar owner")?;
    if owner.owner_id.is_empty() || owner.owner_incarnation.is_empty() || owner.fencing_token == 0 || epoch == 0 {
        return Err("Missing current original scalar owner fence".into());
    }
    remaining_commit_time(deadline)?;
    Ok(())
}

pub(crate) fn decode_member_put(bytes: &[u8]) -> Result<LanceScalarIndexMemberPutRequest> {
    if bytes.is_empty() || bytes.len() > 2 * MAX_PREPARE_BYTES {
        return Err("Scalar member exceeds its original typed request bound".into());
    }
    let request = LanceScalarIndexMemberPutRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Scalar member request differs from its original canonical wire".into());
    }
    Ok(request)
}
pub(crate) fn decode_retire(bytes: &[u8]) -> Result<LanceScalarIndexRetireRequest> {
    if bytes.is_empty() || bytes.len() > 4 * MAX_PREPARE_BYTES {
        return Err("Scalar retirement exceeds its original typed request bound".into());
    }
    let request = LanceScalarIndexRetireRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Scalar retirement differs from its original canonical wire".into());
    }
    Ok(request)
}

impl PreparedScalarStage {
    fn require_member(&self, request: &LanceScalarIndexMemberPutRequest) -> Result<usize> {
        require_current_owner(request.execution_owner.as_ref(), request.control_epoch, request.deadline_epoch_ms)?;
        let ordinal = request.ordinal as usize;
        let member = self.response.index_members.get(ordinal).ok_or("Unknown original scalar member ordinal")?;
        if request.original.as_ref() != Some(&self.original)
            || digest32(request.prepare_response_sha256.as_ref())? != self.response_sha256
            || request.member.as_ref() != Some(member)
            || canonical_uuid(&request.reservation_id).is_err()
        {
            return Err("Scalar member differs from its original durable START and closed stage".into());
        }
        Ok(ordinal)
    }

    /// Actual same-task member transfer after the original V192 owner
    /// durably starts the exact slot. The host is responsible for that
    /// original START authorization; this private implementation refuses
    /// different bytes or repeated physical creation even on an uncertain response.
    fn put_member(&mut self, storage: ScalarPut<'_>,
        request: &LanceScalarIndexMemberPutRequest, payload: Option<OwnedPayload>)
        -> Result<LanceScalarIndexMemberPutResult> {
        let ordinal = self.require_member(request)?;
        let source = self.original.accepted_source.as_ref().ok_or("Missing original scalar source")?;
        storage.require_route(source)?;
        if let Some(acknowledged) = request.acknowledged_revision.as_ref() {
            if payload.is_some() {
                return Err("Original scalar acknowledgement reopen cannot allocate a new provider payload".into());
            }
            let prior = self.uploads[ordinal].as_ref()
                .ok_or("Original scalar member stage is absent; no physical retry or acknowledgement inferred")?;
            let mut actual = prior.returned.clone().ok_or("Original scalar member PUT acknowledgement is unconfirmed")?;
            if prior.reservation != request.reservation_id || actual.revision.as_ref() != Some(acknowledged) {
                return Err("Scalar acknowledgement reopen differs from its original durable provider version".into());
            }
            actual.sdk_joined = prior.released.as_ref().is_some_and(|released| released.load(Ordering::Acquire));
            return Ok(actual);
        }
        if self.uploads[ordinal].is_some() {
            return Err("Original scalar member has already STARTED and cannot re-enter physical creation".into());
        }
        let catalog = self.original.catalog.as_ref().ok_or("Missing original scalar catalog")?;
        let output = self.stage.outputs().get(ordinal).ok_or("Original closed scalar output is absent")?;
        let payload = payload.ok_or("Original scalar first START lacks its actual Native payload allocation")?;
        if let ScalarPut::S3(context) = &storage {
            require_index_payload(context, source, catalog, output, &payload)?;
        }
        if payload.as_ref().len() as u64 != output.size() {
            return Err("Scalar member differs from the closed stage extent".into());
        }
        self.uploads[ordinal] = Some(MemberUpload {
            reservation: request.reservation_id.clone(), returned: None, released: None,
        });
        let state = self.uploads[ordinal].as_mut().ok_or("Missing original scalar START")?;
        let receipt = match storage {
            ScalarPut::S3(context) => transfer_closed_index_member(context, source, output, payload,
                request.deadline_epoch_ms, &mut state.released)?,
            ScalarPut::Oss(callback) => callback.transfer(source, output, payload,
                request.deadline_epoch_ms, &mut state.released)?,
        };
        let receipt = LanceScalarIndexMemberPutResult {
            proposal_fingerprint: self.original.proposal_fingerprint.clone(),
            prepare_response_sha256: Some(checksum(self.response_sha256)),
            reservation_id: request.reservation_id.clone(), ordinal: request.ordinal,
            revision: Some(receipt.revision), content_sha256: Some(receipt.content_sha256),
            sdk_joined: receipt.sdk_joined,
        };
        // A returned provider version survives even a late or not-yet-drained
        // command; the durable owner decides acknowledgement and later verification.
        state.returned = Some(receipt.clone());
        Ok(receipt)
    }

    /// Validate the exact durable returned/observed proof before a real local
    /// stage may retire. This is not a persistence authority. Worker host must
    /// have authenticated this original current durable V320 retirement.
    pub(crate) fn require_retirement(&self, request: &LanceScalarIndexRetireRequest)
        -> Result<LanceScalarIndexRetireResult> {
        require_current_owner(request.execution_owner.as_ref(), request.control_epoch, request.deadline_epoch_ms)?;
        let observation = request.observation.as_ref().ok_or("Retirement lacks original independent observation")?;
        let observed = request.observed.as_ref().ok_or("Retirement lacks actual original observation result")?;
        let scope = require_observe_scope(observation)?;
        let observed_sha = digest32(request.observation_response_sha256.as_ref())?;
        if scope.original != &self.original
            || observation.sdk_segments != self.response.sdk_segments
            || observed.sdk_roster_sha256 != scope.sdk_roster_sha256.map(checksum)
            || digest32(observation.prepare_response_sha256.as_ref())? != self.response_sha256
            || observed_sha != <[u8; 32]>::from(Sha256::digest(observed.encode_to_vec()))
            || digest32(observed.observe_request_sha256.as_ref())? != <[u8; 32]>::from(Sha256::digest(observation.encode_to_vec()))
            || digest32(observed.prepare_response_sha256.as_ref())? != self.response_sha256
            || observed.proposal_fingerprint != self.original.proposal_fingerprint
            || observed.index_uuid != self.original.index_uuid || observed.transaction_uuid != self.original.transaction_uuid
            || observed.stable_field_id != self.original.stable_field_id || observed.field_name != self.original.field_name
            || observed.index_name != self.original.index_name || observed.kind != self.original.kind
            || observed.indexed_rows != self.response.indexed_rows || !observed.sdk_joined
            || observed.complete_coverage != scope.residual_fragment().is_none()
            || observed.residual_coverage_sha256 != scope.residual_coverage_sha256().map(checksum)
            || digest32(observed.manifest_sha256.as_ref())? != self.stage.frozen.candidate_manifest_sha256
            || digest32(observed.transaction_sha256.as_ref())? != self.stage.frozen.transaction_sha256
            || scope.expected_manifest_sha256 != self.stage.frozen.candidate_manifest_sha256
            || scope.expected_transaction_sha256 != self.stage.frozen.transaction_sha256
            || digest32(observed.complete_membership_sha256.as_ref())? != scope.complete_membership_sha256
            || observed.original_data_members != self.original.exact_receipts.as_ref().unwrap().objects
            || observed.index_members != observation.index_members
            || observed.index_members.len() != self.uploads.len()
        {
            return Err("Scalar retirement differs from the original completed exact observation".into());
        }
        for (ordinal, (upload, observed_member)) in self.uploads.iter().zip(&observed.index_members).enumerate() {
            let actual = upload.as_ref().and_then(|state| state.returned.as_ref())
                .ok_or("Original scalar member lacks its actual authoritative provider response")?;
            let fact = &self.response.index_members[ordinal];
            if !upload.as_ref().and_then(|state| state.released.as_ref())
                .is_some_and(|released| released.load(Ordering::Acquire))
                || actual.revision != observed_member.revision || actual.content_sha256 != observed_member.content_sha256
                || fact.relative_path != observed_member.relative_path
            {
                return Err("Original scalar member transfer is unjoined or differs from its immutable observation".into());
            }
        }
        Ok(LanceScalarIndexRetireResult {
            proposal_fingerprint: self.original.proposal_fingerprint.clone(),
            prepare_response_sha256: Some(checksum(self.response_sha256)),
            observation_response_sha256: Some(checksum(observed_sha)),
            // Only the separate actual stage retire call may emit true.
            sdk_retired: false,
        })
    }

    /// Normal process-local retirement or shutdown. No durable provider
    /// object is deleted. On an ambiguous provider result, only local stage
    /// resources may be drained and no publication/retry claim is made.
    pub(crate) fn retire_local(&mut self) -> Result<()> {
        if self.uploads.iter().flatten().any(|state| state.released.as_ref()
            .is_some_and(|released| !released.load(Ordering::Acquire))) {
            return Err("Original scalar provider still retains its actual Native allocation".into());
        }
        self.stage.retire().map_err(|error| error.to_string())
    }
}


use std::{ffi::{c_char, CStr}, ptr, slice};
use crate::{
    ffi::reader::{ffi, runtime},
    ffi::storage::{into_c_buffer, LanceCBuffer, LanceCStorage},
    storage::payload::NativePayload,
};

#[repr(C)]
pub struct LanceCScalarIndexStageOptions {
    spill_directory: *const c_char,
    source_read_bytes: u64,
    spill_bytes: u64,
    decoded_bytes: u64,
}

pub struct LanceCScalarIndexStage {
    stage: PreparedScalarStage,
}

unsafe fn canonical_bytes<'a>(data: *const u8, len: usize, maximum: usize) -> Result<&'a [u8]> {
    if data.is_null() || len == 0 || len > maximum {
        return Err("Private scalar command exceeds its exact wire envelope".into());
    }
    Ok(unsafe { slice::from_raw_parts(data, len) })
}

unsafe fn initialize_output(output: *mut LanceCBuffer) -> Result<()> {
    if output.is_null() { return Err("Private scalar command lacks its original result buffer".into()); }
    unsafe { *output = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 }; }
    Ok(())
}
unsafe fn original_storage<'a>(storage: *const LanceCStorage) -> Result<&'a StorageContext> {
    unsafe { storage.as_ref() }.map(LanceCStorage::context)
        .ok_or_else(|| "Private scalar command lacks its already resolved Worker-local storage".to_owned())
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scalar_index_stage_prepare(
    storage: *const LanceCStorage, request: *const u8, request_len: usize,
    options: *const LanceCScalarIndexStageOptions, result: *mut LanceCBuffer,
) -> *mut LanceCScalarIndexStage {
    ffi(ptr::null_mut(), || {
        unsafe { initialize_output(result)?; }
        let options = unsafe { options.as_ref() }.ok_or("Missing actual scalar Worker-local stage grants")?;
        if options.spill_directory.is_null() { return Err("Missing actual scalar spill owner".into()); }
        let spill = unsafe { CStr::from_ptr(options.spill_directory) }.to_str()
            .map_err(|_| "Scalar spill directory must have a valid local path")?;
        let decoded = usize::try_from(options.decoded_bytes).map_err(|_| "Invalid scalar decoded memory grant")?;
        let request = decode_prepare(unsafe { canonical_bytes(request, request_len, MAX_PREPARE_BYTES)? })?;
        let stage = runtime()?.block_on(prepare_scalar_stage(
            ScalarRead::S3(unsafe { original_storage(storage)? }), request, FsPath::new(spill),
            options.source_read_bytes, options.spill_bytes, decoded))?;
        unsafe { *result = into_c_buffer(stage.response.encode_to_vec()); }
        Ok(Box::into_raw(Box::new(LanceCScalarIndexStage { stage })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scalar_index_stage_member_put(
    stage: *mut LanceCScalarIndexStage, storage: *const LanceCStorage,
    request: *const u8, request_len: usize, payload: NativePayload, result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        let payload = if payload.data.is_null() && payload.len == 0 && payload.owner.is_null() && payload.release.is_none() {
            None
        } else {
            // Consume the actual Native owner on entry, including all errors.
            Some(unsafe { OwnedPayload::take(payload)? })
        };
        unsafe { initialize_output(result)?; }
        let request = decode_member_put(unsafe { canonical_bytes(request, request_len, 2 * MAX_PREPARE_BYTES)? })?;
        let stage = unsafe { stage.as_mut() }.ok_or("Original scalar stage owner is absent")?;
        let actual = stage.stage.put_member(ScalarPut::S3(unsafe { original_storage(storage)? }), &request, payload)?;
        unsafe { *result = into_c_buffer(actual.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scalar_index_observe(
    storage: *const LanceCStorage, request: *const u8, request_len: usize,
    local_read_bytes: u64, local_decoded_bytes: u64, result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        unsafe { initialize_output(result)?; }
        let request = decode_observe(unsafe { canonical_bytes(request, request_len, 2 * MAX_PREPARE_BYTES)? })?;
        let decoded = usize::try_from(local_decoded_bytes).map_err(|_| "Invalid scalar observer decoded grant")?;
        let actual = runtime()?.block_on(observe_scalar_index(
            ScalarRead::S3(unsafe { original_storage(storage)? }), &request, local_read_bytes, decoded))?;
        unsafe { *result = into_c_buffer(actual.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scalar_index_stage_validate_retire(
    stage: *const LanceCScalarIndexStage, request: *const u8, request_len: usize,
) -> i32 {
    ffi(-1, || {
        let request = decode_retire(unsafe { canonical_bytes(request, request_len, 4 * MAX_PREPARE_BYTES)? })?;
        let stage = unsafe { stage.as_ref() }.ok_or("Original scalar stage owner is absent")?;
        stage.stage.require_retirement(&request)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scalar_index_stage_close(stage: *mut LanceCScalarIndexStage) -> i32 {
    ffi(-1, || {
        let actual = unsafe { stage.as_mut() }.ok_or("Original scalar stage is absent")?;
        actual.stage.retire_local()?;
        // Only destroy after actual local cleanup and Native payload joins.
        drop(unsafe { Box::from_raw(stage) });
        Ok(0)
    })
}

// A separate typed official index command shares the exact physical source/transfer owner,
// not the old scalar qualification or persisted canonical command bytes.
#[path = "official_control.rs"]
pub(crate) mod official;

#[cfg(test)]
mod sdk_roster_wire_tests {
    use super::*;

    #[test]
    fn residual_coverage_commitment_matches_java_canonical_frame() {
        let sha = index_query::residual_coverage_commitment(
            [0xab; 32], 13, &[Uuid::from_u128(13), Uuid::from_u128(12)], &[(8, 5)]);
        assert_eq!(sha.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
            "e0586ab9ee9ed9fbf75be2d5eac1861995132efd97bc9606f26e24b6641d8a58");
    }

    #[test]
    fn independent_commitment_matches_java_canonical_roster() {
        let logical = Uuid::from_u128(10);
        let transaction = Uuid::from_u128(11);
        let original = LanceScalarIndexPrepareRequest {
            proposal_fingerprint: "a".repeat(64),
            index_uuid: logical.hyphenated().to_string(),
            transaction_uuid: transaction.hyphenated().to_string(),
            ..Default::default()
        };
        let fragments = [(2, 7), (4, 9), (8, 11)];
        let ids = [(2, Uuid::from_u128(12)), (4, Uuid::from_u128(13)), (8, Uuid::from_u128(14))];
        let receipts = ids.map(|(_, id)| LanceReadObjectReceipt {
            relative_path: format!("_indices/{id}/index.lance"),
            ..Default::default()
        });
        let members = receipts.each_ref().map(|receipt| vec![(receipt, 10u64, [0xaa; 32])]);
        let hash = sdk_roster_digest(&original, &fragments, &ids, &members);
        assert_eq!(hash.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
            "b762303368419d431ba187d6cbdf3e85b3297b3642f7b729a81a49e286cf8b45");
        let changed = [ids[1], ids[0], ids[2]];
        assert_ne!(sdk_roster_digest(&original, &fragments, &changed, &members), hash);
    }
}
