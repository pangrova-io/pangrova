//! Actual private canonical scalar-index preparation and observation. Reopen
//! the original immutable retained S3 members through the same joined source
//! transport, and never echo a request as proof of SDK completion.
use std::{path::Path as FsPath, sync::Arc};
use futures::TryStreamExt;
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, AcceptedSourceSnapshotRef, Checksum, LanceScalarIndexKind,
        LanceScalarIndexPrepareRequest, LanceScalarIndexPrepareResult, LanceScalarIndexMemberFact,
        LanceScalarIndexObserveRequest, LanceScalarIndexObserveResult, LanceReadObjectReceipt,
    },
    exact_object::ExactObject,
    joined_owner::JoinedReadTask,
    managed_reference::{
        exact_managed_root, original_managed_object, require_original_manifest, remaining_commit_time,
        lance_object_membership_digest,
    },
    modern_read::{ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES, MAX_PARTITION_REQUIREMENTS,
        MAX_PARTITION_REQUIREMENT_BYTES, index_query},
    modern_read::scalar_index_build::{observe_scalar_candidate, ScalarBuildGrant, ScalarIndexStage},
    modern_retained_source::{digest32, joined_source, manifest_input, RetainedSource},
    storage::StorageContext,
};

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

fn original_grant(request: &LanceScalarIndexPrepareRequest) -> Result<ScalarBuildGrant> {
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
    Ok(ScalarBuildGrant {
        rows: request.expected_rows, field: request.stable_field_id, field_name: request.field_name.clone(),
        index_name: request.index_name.clone(), index_uuid, transaction_uuid,
        intent: request.proposal_fingerprint.clone(),
        timestamp_nanos: u128::from(request.timestamp_epoch_nanos), output_bytes: request.index_write_budget_bytes,
        output_objects: request.maximum_index_members as usize, metadata_bytes: request.metadata_budget_bytes,
    })
}

fn require_complete_original(request: &LanceScalarIndexPrepareRequest) -> Result<&AcceptedSourceSnapshotRef> {
    let accepted = request.accepted_source.as_ref().ok_or("Missing original retained scalar source")?;
    let catalog = request.catalog.as_ref().ok_or("Missing original scalar catalog")?;
    let security = request.security.as_ref().ok_or("Missing original scalar security")?;
    let receipts = request.exact_receipts.as_ref().ok_or("Missing original scalar DATA closure")?;
    let root = exact_managed_root(accepted)?;
    if accepted.catalog.as_ref() != Some(catalog) || accepted.tenant_id != security.tenant_id
        || !receipts.physical_projection.is_empty() || receipts.objects.is_empty()
        || receipts.objects.len() >= MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects != receipts.objects.len() as u64
        || receipts.selected_membership_sha256 != receipts.complete_membership_sha256
    {
        return Err("Scalar preparation requires its complete original accepted DATA closure".into());
    }
    let original_receipt = receipts.manifest.as_ref().ok_or("Missing exact original scalar manifest")?;
    let original_manifest = original_managed_object(&root, &accepted.exact_revision_scope_sha256, original_receipt)?;
    require_original_manifest(accepted, original_receipt, &original_manifest)?;
    let mut path_bytes = 0usize;
    let mut read_bytes = original_manifest.bytes;
    let mut previous: Option<&str> = None;
    for receipt in &receipts.objects {
        let current = original_managed_object(&root, &accepted.exact_revision_scope_sha256, receipt)?;
        if current.path == original_manifest.path || previous.is_some_and(|path| path >= receipt.relative_path.as_str())
            || current.bytes == 0 || !receipt.relative_path.starts_with("data/")
        {
            return Err("Scalar preparation repeats or differs from original canonical DATA member".into());
        }
        previous = Some(&receipt.relative_path);
        path_bytes = path_bytes.checked_add(receipt.relative_path.len())
            .filter(|bytes| *bytes <= MAX_PARTITION_REQUIREMENT_BYTES)
            .ok_or("Original scalar receipt paths exceed their bound")?;
        read_bytes = read_bytes.checked_add(current.bytes).ok_or("Scalar source byte extent overflow")?;
    }
    if read_bytes > request.source_read_budget_bytes
        || lance_object_membership_digest(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256,
            &receipts.objects)? != digest32(receipts.complete_membership_sha256.as_ref())?
    {
        return Err("Scalar original DATA receipts differ from their complete membership seal".into());
    }
    Ok(accepted)
}

async fn open_complete_original(source: &RetainedSource<'_>, request: &LanceScalarIndexPrepareRequest,
    accepted: &AcceptedSourceSnapshotRef, decoded_budget: usize, task: &Arc<JoinedReadTask>)
    -> Result<Arc<SnapshotReadSession>> {
    let receipts = request.exact_receipts.as_ref().ok_or("Missing original scalar receipts")?;
    let mut input = manifest_input(source, accepted, receipts.manifest.as_ref()
        .ok_or("Missing original scalar manifest")?).await?;
    for receipt in &receipts.objects {
        let exact = source.open(receipt).await?;
        if input.objects.insert((None, exact.location().clone()), exact).is_some() {
            return Err("Repeated original scalar DATA receipt".into());
        }
    }
    SnapshotReadSession::open_joined(input, task, request.expected_rows,
        request.metadata_budget_bytes, decoded_budget).await.map_err(|error| error.to_string())
}

pub(crate) struct PreparedScalarStage {
    // The complete original canonical bytes remain the process-local stage key.
    pub(crate) original: LanceScalarIndexPrepareRequest,
    pub(crate) request_sha256: [u8; 32],
    pub(crate) response: LanceScalarIndexPrepareResult,
    pub(crate) response_sha256: [u8; 32],
    pub(crate) stage: ScalarIndexStage,
}

/// The host passes actual separately reserved local memory/spill/read limits.
/// SDK success is returned only after real exact input callbacks have joined;
/// the bounded closed INDEX stage remains privately owned until durable retire.
pub(crate) async fn prepare_scalar_stage(
    storage: &StorageContext, request: LanceScalarIndexPrepareRequest, spill: &FsPath,
    local_read_bytes: u64, local_spill_bytes: u64, local_decoded_bytes: usize,
) -> Result<PreparedScalarStage> {
    let grant = original_grant(&request)?;
    let accepted = require_complete_original(&request)?;
    let catalog = request.catalog.as_ref().unwrap();
    if request.source_read_budget_bytes > local_read_bytes
        || request.index_write_budget_bytes > local_spill_bytes
        || local_decoded_bytes == 0 || local_decoded_bytes > MAX_DECODED_BYTES {
        return Err("Scalar preparation exceeds its actual Worker-local grants".into());
    }
    remaining_commit_time(request.deadline_epoch_ms)?;
    storage.require_binding(catalog, &accepted.tenant_id)?;
    storage.require_uri(&accepted.dataset_uri, Some(&accepted.tenant_id))?;
    storage.require_source_revision_scope(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256)?;
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let source = joined_source(storage, accepted, request.deadline_epoch_ms,
            request.source_read_budget_bytes, task.clone())?;
        let session = open_complete_original(&source, &request, accepted, local_decoded_bytes, &task).await?;
        session.prepare_scalar_index(&grant, spill).await.map_err(|error| error.to_string())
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
        sdk_joined: true,
    };
    let response_sha256 = Sha256::digest(response.encode_to_vec()).into();
    Ok(PreparedScalarStage { original: request, request_sha256, response, response_sha256, stage })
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

struct ObserveScope<'a> {
    original: &'a LanceScalarIndexPrepareRequest,
    accepted: &'a AcceptedSourceSnapshotRef,
    manifest: &'a LanceReadObjectReceipt,
    transaction: &'a LanceReadObjectReceipt,
    expected_manifest_sha256: [u8; 32],
    expected_transaction_sha256: [u8; 32],
    complete_membership_sha256: [u8; 32],
}

fn require_observe_scope(request: &LanceScalarIndexObserveRequest) -> Result<ObserveScope<'_>> {
    let original = request.original.as_ref().ok_or("Observation lacks original scalar prepare")?;
    let accepted = require_complete_original(original)?;
    let grant = original_grant(original)?;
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
    let root = exact_managed_root(accepted)?;
    let manifest = request.manifest.as_ref().ok_or("Missing actual scalar candidate manifest receipt")?;
    let transaction = request.transaction.as_ref().ok_or("Missing actual scalar candidate transaction receipt")?;
    let observed_manifest = original_managed_object(&root, &accepted.exact_revision_scope_sha256, manifest)?;
    let observed_transaction = original_managed_object(&root, &accepted.exact_revision_scope_sha256, transaction)?;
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
    let prefix = format!("_indices/{}/", original.index_uuid);
    let mut members = original_data.clone();
    let mut previous: Option<&str> = None;
    let mut bytes = 0u64;
    for member in &request.index_members {
        let object = original_managed_object(&root, &accepted.exact_revision_scope_sha256, member)?;
        let name = member.relative_path.strip_prefix(&prefix)
            .filter(|name| !name.is_empty() && !name.contains('/') && name.ends_with(".lance"));
        if name.is_none() || previous.is_some_and(|path| path >= member.relative_path.as_str())
            || object.bytes == 0
        {
            return Err("Scalar observed member differs from its original closed index namespace".into());
        }
        previous = Some(&member.relative_path);
        bytes = bytes.checked_add(object.bytes).filter(|total| *total <= grant.output_bytes)
            .ok_or("Scalar observed index bytes exceed the original stage grant")?;
        members.push(member.clone());
    }
    members.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    let closure = lance_object_membership_digest(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256, &members)?;
    Ok(ObserveScope {
        original, accepted, manifest, transaction,
        expected_manifest_sha256: observed_manifest.sha256,
        expected_transaction_sha256: observed_transaction.sha256,
        complete_membership_sha256: closure,
    })
}

/// Independent observer reads the actual original source and each exact
/// already-verified candidate object, on its own original Worker-local grant.
/// Native manifest, transaction and complete official search coverage must
/// all agree before the original owner can adopt the result.
pub(crate) async fn observe_scalar_index(
    storage: &StorageContext, request: &LanceScalarIndexObserveRequest,
    local_read_bytes: u64, local_decoded_bytes: usize,
) -> Result<LanceScalarIndexObserveResult> {
    let scope = require_observe_scope(request)?;
    let grant = original_grant(scope.original)?;
    if request.object_read_budget_bytes > local_read_bytes
        || local_decoded_bytes == 0 || local_decoded_bytes > MAX_DECODED_BYTES {
        return Err("Scalar observation exceeds its actual Worker-local resource grants".into());
    }
    remaining_commit_time(request.deadline_epoch_ms)?;
    storage.require_binding(scope.original.catalog.as_ref().unwrap(), &scope.accepted.tenant_id)?;
    storage.require_uri(&scope.accepted.dataset_uri, Some(&scope.accepted.tenant_id))?;
    storage.require_source_revision_scope(&scope.accepted.dataset_uri, &scope.accepted.exact_revision_scope_sha256)?;
    let task = Arc::new(JoinedReadTask::default());
    let result = async {
        let source = joined_source(storage, scope.accepted, request.deadline_epoch_ms,
            request.object_read_budget_bytes, task.clone())?;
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
            manifest: candidate_manifest, dataset_root: source.root.clone(),
            bases: std::collections::HashMap::new(), objects,
        }, &task, grant.rows, grant.metadata_bytes, local_decoded_bytes).await.map_err(|error| error.to_string())?;
        let rows = observe_scalar_candidate(&original, &candidate, &transaction,
            scope.expected_transaction_sha256, &grant).await.map_err(|error| error.to_string())?;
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
            sdk_joined: true,
        })
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(request.deadline_epoch_ms)?;
    result
}
