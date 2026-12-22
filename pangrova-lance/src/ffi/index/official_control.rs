//! Private typed official IVF_FLAT and BM25 index control. This distinct
//! command never reinterprets original scalar wire or grants authority.
//! Immutable source opens, local stage receipts, physical transfer and join use
//! the same original owner implementation beneath both typed protocols.
use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{
        LanceOfficialIndexSpec, lance_official_index_spec::Kind,
        LanceOfficialIndexRowDomain, LanceBm25TokenizerProfile,
        LanceOfficialIndexPrepareRequest, LanceOfficialIndexPrepareResult,
        LanceOfficialIndexMemberFact, LanceOfficialIndexMemberPutRequest, LanceOfficialIndexMemberPutResult,
        LanceOfficialIndexObserveRequest, LanceOfficialIndexObserveResult,
        LanceOfficialIndexRetireRequest, LanceOfficialIndexRetireResult,
    },
    table::snapshot::index_query::{OfficialSearchKind, official_index_details_sha256},
    table::snapshot::scalar_index_build::{IndexBuildGrant, OfficialIndexStage, observe_official_search_candidate},
};

pub(crate) fn decode_spec(spec: Option<&LanceOfficialIndexSpec>) -> Result<OfficialSearchKind> {
    let spec = spec.ok_or("Missing original official index specification")?;
    if !LanceOfficialIndexRowDomain::from_str_name("LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID")
        .is_some_and(|kind| spec.row_domain == kind as i32) {
        return Err("Official index requires the original stable row-ID domain".into());
    }
    match spec.kind.as_ref() {
        Some(Kind::Vector(vector)) if (1..=4096).contains(&vector.dimensions) =>
            Ok(OfficialSearchKind::IvfFlatL2 { dimensions: vector.dimensions as i32 }),
        Some(Kind::Text(text)) if LanceBm25TokenizerProfile::from_str_name(
            "LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15")
            .is_some_and(|profile| text.tokenizer_profile == profile as i32) =>
            Ok(OfficialSearchKind::Utf8Bm25SimpleEnglishV15),
        _ => Err("Unsupported original official index specification".into()),
    }
}

fn require_member_profile(kind: OfficialSearchKind, names: &[&str]) -> Result<()> {
    match kind {
        OfficialSearchKind::IvfFlatL2 { .. } if names == ["auxiliary.idx", "index.idx"] => Ok(()),
        OfficialSearchKind::IvfFlatL2 { .. } =>
            Err("Official IVF_FLAT receipt must contain its two actual index members".into()),
        OfficialSearchKind::Utf8Bm25SimpleEnglishV15 => {
            let mut metadata = false;
            let mut parts = std::collections::BTreeMap::<&str, u8>::new();
            for &name in names {
                if name == "metadata.lance" { metadata = true; continue; }
                let (part, member) = name.strip_prefix("part_").and_then(|suffix| suffix.split_once('_'))
                    .ok_or("Official BM25 receipt lacks actual partition identity")?;
                if !crate::write::private_generated_stage::canonical_inverted_partition_ordinal(part) {
                    return Err("Official BM25 receipt has invalid partition ordinal".into());
                }
                let bit = match member {
                    "docs.lance" => 1, "invert.lance" => 2, "tokens.lance" => 4,
                    _ => return Err("Official BM25 receipt has an unsupported index member".into()),
                };
                *parts.entry(part).or_default() |= bit;
            }
            if !metadata || parts.is_empty() || parts.values().any(|bits| *bits != 7) {
                return Err("Official BM25 receipt lacks metadata and complete partition members".into());
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod member_profile_tests {
    use super::*;

    #[test]
    fn official_observation_separates_retained_objects_from_allocated_outputs() {
        let receipt = |path: String| LanceReadObjectReceipt { relative_path: path, ..Default::default() };
        let old = "26b0b1a2-511d-41f0-8522-d4541d7a6e22";
        let new = "368d740a-a422-4ecf-9338-38e1534c8e54";
        let data = receipt("data/original.lance".into());
        let prior = receipt(format!("_indices/{old}/index.idx"));
        let output = receipt(format!("_indices/{new}/metadata.lance"));
        let original = [data.clone(), prior.clone()];
        let written = [output.clone()];
        let split = ObservationReceipts::split(&original, &written, new).unwrap();
        assert_eq!(split.data, vec![&data]);
        assert_eq!(split.retained_index, vec![&prior]);
        assert_eq!(split.written_index, &[output.clone()]);
        assert!(ObservationReceipts::split(&[data.clone(), output.clone()], &written, new).is_err());
        assert!(ObservationReceipts::split(&original, &[prior], new).is_err());
        assert!(ObservationReceipts::split(&original, &[output.clone(), output], new).is_err());
    }

    #[test]
    fn official_bm25_receipts_include_the_actual_zero_partition() {
        // SDK15 may assign partition zero or a positive ordinal; both still
        // require the original complete docs/invert/tokens group and metadata.
        require_member_profile(OfficialSearchKind::Utf8Bm25SimpleEnglishV15, &[
            "metadata.lance", "part_0_docs.lance", "part_0_invert.lance", "part_0_tokens.lance",
        ]).unwrap();
        require_member_profile(OfficialSearchKind::Utf8Bm25SimpleEnglishV15, &[
            "metadata.lance", "part_0_docs.lance", "part_0_invert.lance", "part_0_tokens.lance",
            "part_17_docs.lance", "part_17_invert.lance", "part_17_tokens.lance",
        ]).unwrap();
    }
}

pub struct LanceCOfficialIndexStage {
    stage: PreparedOfficialStage,
}

pub(crate) fn decode_prepare(bytes: &[u8]) -> Result<LanceOfficialIndexPrepareRequest> {
    if bytes.is_empty() || bytes.len() > MAX_PREPARE_BYTES {
        return Err("Official index prepare exceeds its original typed request bound".into());
    }
    let request = LanceOfficialIndexPrepareRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Official index prepare is not the original canonical typed request".into());
    }
    Ok(request)
}

fn original_grant(request: &LanceOfficialIndexPrepareRequest) -> Result<IndexBuildGrant> {
    decode_spec(request.spec.as_ref())?;
    let owner = request.execution_owner.as_ref().ok_or("Missing original official index execution owner")?;
    let worker = request.target_worker.as_ref().ok_or("Missing original official index registered Worker")?;
    let security = request.security.as_ref().ok_or("Missing official index original security scope")?;
    if request.execution_id.is_empty() || request.target_worker_id.is_empty()
        || worker.admission_domain_id.is_empty() || worker.incarnation_id.is_empty()
        || owner.owner_id.is_empty() || owner.owner_incarnation.is_empty() || owner.fencing_token == 0
        || request.control_epoch == 0 || security.tenant_id.is_empty() || security.principal.is_empty()
        || request.expected_rows == 0 || request.expected_rows > index_query::MAX_QUERY_ROWS
        || !fingerprint(&request.proposal_fingerprint)
        || request.source_read_budget_bytes == 0 || request.index_write_budget_bytes == 0
        || request.index_write_budget_bytes > MAX_INDEX_BYTES || request.maximum_index_members == 0
        || request.maximum_index_members as usize > MAX_PARTITION_REQUIREMENTS
        || request.metadata_budget_bytes == 0 || request.metadata_budget_bytes > MAX_METADATA_BYTES
        || request.stable_field_id < 0 || request.timestamp_epoch_nanos == 0
    {
        return Err("Official index preparation differs from its bounded original owner/field/grant".into());
    }
    let index_uuid = canonical_uuid(&request.index_uuid)?;
    let transaction_uuid = canonical_uuid(&request.transaction_uuid)?;
    if index_uuid != allocated_uuid("pangrova-lance-official-index-uuid-v1", &request.proposal_fingerprint)
        || transaction_uuid != allocated_uuid("pangrova-lance-official-index-transaction-v1", &request.proposal_fingerprint)
    {
        return Err("Official index index IDs differ from their original durable proposal allocation".into());
    }
    Ok(IndexBuildGrant {
        rows: request.expected_rows, field: request.stable_field_id, field_name: request.field_name.clone(),
        index_name: request.index_name.clone(), index_uuid, transaction_uuid,
        intent: request.proposal_fingerprint.clone(),
        timestamp_nanos: u128::from(request.timestamp_epoch_nanos), output_bytes: request.index_write_budget_bytes,
        output_objects: request.maximum_index_members as usize, metadata_bytes: request.metadata_budget_bytes,
    })
}

fn require_complete_original(request: &LanceOfficialIndexPrepareRequest) -> Result<&AcceptedSourceSnapshotRef> {
    require_complete_index_scope(request.accepted_source.as_ref(), request.catalog.as_ref(),
        request.security.as_ref(), request.exact_receipts.as_ref(), request.source_read_budget_bytes, true)
}

async fn open_complete_original(source: &RetainedSource<'_>, request: &LanceOfficialIndexPrepareRequest,
    accepted: &AcceptedSourceSnapshotRef, decoded_budget: usize, task: &Arc<JoinedReadTask>)
    -> Result<Arc<SnapshotReadSession>> {
    open_complete_index_scope(source, request.exact_receipts.as_ref(), accepted,
        request.expected_rows, request.metadata_budget_bytes, decoded_budget, task).await
}

pub(crate) struct PreparedOfficialStage {
    // The complete original canonical bytes remain the process-local stage key.
    pub(crate) original: LanceOfficialIndexPrepareRequest,
    pub(crate) request_sha256: [u8; 32],
    pub(crate) response: LanceOfficialIndexPrepareResult,
    pub(crate) response_sha256: [u8; 32],
    pub(crate) stage: OfficialIndexStage,
    uploads: Vec<Option<OfficialMemberUpload>>,
}

/// The host passes actual separately reserved local memory/spill/read limits.
/// SDK success is returned only after real exact input callbacks have joined;
/// the bounded closed INDEX stage remains privately owned until durable retire.
pub(crate) async fn prepare_official_stage(
    storage: &StorageContext, request: LanceOfficialIndexPrepareRequest, spill: &FsPath,
    local_read_bytes: u64, local_spill_bytes: u64, local_decoded_bytes: usize,
) -> Result<PreparedOfficialStage> {
    let grant = original_grant(&request)?;
    let kind = decode_spec(request.spec.as_ref())?;
    let accepted = require_complete_original(&request)?;
    let catalog = request.catalog.as_ref().unwrap();
    if request.source_read_budget_bytes > local_read_bytes
        || request.index_write_budget_bytes > local_spill_bytes
        || local_decoded_bytes == 0 || local_decoded_bytes > MAX_DECODED_BYTES {
        return Err("Official index preparation exceeds its actual Worker-local grants".into());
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
        session.prepare_official_search_index(&grant, kind, spill).await.map_err(|error| error.to_string())
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(request.deadline_epoch_ms)?;
    let stage = result?;
    // Canonical message has no maps; its exact bytes remain the original V194
    // typed request identity as persisted and sent by the producer owner.
    let request_sha256 = Sha256::digest(request.encode_to_vec()).into();
    let response = LanceOfficialIndexPrepareResult {
        proposal_fingerprint: request.proposal_fingerprint.clone(),
        prepare_request_sha256: Some(checksum(request_sha256)),
        index_uuid: request.index_uuid.clone(), transaction_uuid: request.transaction_uuid.clone(),
        stable_field_id: request.stable_field_id, indexed_rows: stage.rows,
        manifest_bytes: stage.frozen.manifest_bytes.clone(),
        manifest_sha256: Some(checksum(stage.frozen.candidate_manifest_sha256)),
        transaction_bytes: stage.frozen.transaction_bytes.clone(),
        transaction_sha256: Some(checksum(stage.frozen.transaction_sha256)),
        index_members: stage.outputs().iter().map(|member| LanceOfficialIndexMemberFact {
            relative_path: member.relative.clone(), size_bytes: member.size(),
            content_sha256: Some(checksum(member.sha256)),
        }).collect(),
        sdk_joined: true,
        spec: request.spec.clone(),
        index_details_sha256: Some(checksum(official_index_details_sha256(&stage.index).map_err(|error| error.to_string())?)),
    };
    let response_sha256 = Sha256::digest(response.encode_to_vec()).into();
    let uploads = (0..stage.outputs().len()).map(|_| None).collect();
    Ok(PreparedOfficialStage { original: request, request_sha256, response, response_sha256, stage, uploads })
}

pub(crate) fn decode_observe(bytes: &[u8]) -> Result<LanceOfficialIndexObserveRequest> {
    // The request includes the original bounded prepare, plus exact final
    // version receipts; no candidate bytes or credentials need to cross it.
    if bytes.is_empty() || bytes.len() > 2 * MAX_PREPARE_BYTES {
        return Err("Official index observation exceeds its original typed request bound".into());
    }
    let request = LanceOfficialIndexObserveRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Official index observe is not the original canonical typed request".into());
    }
    Ok(request)
}

/// Three disjoint roles inside the original prepare + observe request pair.
struct ObservationReceipts<'a> {
    data: Vec<&'a LanceReadObjectReceipt>,
    retained_index: Vec<&'a LanceReadObjectReceipt>,
    written_index: &'a [LanceReadObjectReceipt],
}

impl<'a> ObservationReceipts<'a> {
    fn split(original: &'a [LanceReadObjectReceipt], written_index: &'a [LanceReadObjectReceipt],
        new_id: &str) -> Result<Self> {
        let new_prefix = format!("_indices/{new_id}/");
        let mut paths = std::collections::BTreeSet::new();
        let mut data = Vec::new();
        let mut retained_index = Vec::new();
        let mut retained_id = None;
        for receipt in original {
            let path = receipt.relative_path.as_str();
            if !paths.insert(path) {
                return Err("Observation repeats an original object".into());
            }
            if path.starts_with("data/") {
                data.push(receipt);
                continue;
            }
            let (id, name) = path.strip_prefix("_indices/").and_then(|path| path.split_once('/'))
                .ok_or("Observation original receipt is not DATA or a retained INDEX")?;
            let uuid = uuid::Uuid::parse_str(id).map_err(|_| "Retained INDEX has no canonical segment")?;
            if id == new_id || uuid.is_nil() || uuid.hyphenated().to_string() != id
                || name.is_empty() || name.contains('/') || retained_id.is_some_and(|prior| prior != uuid)
            {
                return Err("Observation INDEX does not belong to one distinct original segment".into());
            }
            retained_id = Some(uuid);
            retained_index.push(receipt);
        }
        if data.is_empty() || written_index.is_empty() {
            return Err("Observation needs original DATA and new INDEX write receipts".into());
        }
        for receipt in written_index {
            let path = receipt.relative_path.as_str();
            if !path.starts_with(&new_prefix) || !paths.insert(path) {
                return Err("Observation new INDEX aliases another object or segment".into());
            }
        }
        Ok(Self { data, retained_index, written_index })
    }
}

struct ObserveScope<'a> {
    original: &'a LanceOfficialIndexPrepareRequest,
    receipts: ObservationReceipts<'a>,
    accepted: &'a AcceptedSourceSnapshotRef,
    manifest: &'a LanceReadObjectReceipt,
    transaction: &'a LanceReadObjectReceipt,
    expected_manifest_sha256: [u8; 32],
    expected_transaction_sha256: [u8; 32],
    complete_membership_sha256: [u8; 32],
}

fn require_observe_scope(request: &LanceOfficialIndexObserveRequest) -> Result<ObserveScope<'_>> {
    let original = request.original.as_ref().ok_or("Observation lacks original official index prepare")?;
    let accepted = require_complete_original(original)?;
    let grant = original_grant(original)?;
    let owner = request.execution_owner.as_ref().ok_or("Missing current original official index observer owner")?;
    let worker = request.observer_worker.as_ref().ok_or("Missing actual original official index observer Worker")?;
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
        return Err("Official index independent observation exceeds its original issued owner/grant".into());
    }
    let root = exact_managed_root(accepted)?;
    let manifest = request.manifest.as_ref().ok_or("Missing actual official index candidate manifest receipt")?;
    let transaction = request.transaction.as_ref().ok_or("Missing actual official index candidate transaction receipt")?;
    let observed_manifest = original_managed_object(&root, &accepted.exact_revision_scope_sha256, manifest)?;
    let observed_transaction = original_managed_object(&root, &accepted.exact_revision_scope_sha256, transaction)?;
    if manifest.relative_path != format!("_pangrova/prepared/{}.manifest", original.proposal_fingerprint)
        || transaction.relative_path != format!("_transactions/{}-{}.txn", accepted.version, original.transaction_uuid)
        || observed_manifest.bytes == 0 || observed_transaction.bytes == 0
        || observed_manifest.bytes.checked_add(observed_transaction.bytes)
            .is_none_or(|bytes| bytes > grant.metadata_bytes)
    {
        return Err("Official index observation metadata differs from its original reserved publication objects".into());
    }
    let original_receipts = &original.exact_receipts.as_ref().unwrap().objects;
    let receipts = ObservationReceipts::split(original_receipts, &request.index_members, &original.index_uuid)?;
    if original_receipts.len().checked_add(request.index_members.len())
        .is_none_or(|count| count >= MAX_PARTITION_REQUIREMENTS)
    {
        return Err("Official index observation exceeds the original complete immutable receipt bound".into());
    }
    let kind = decode_spec(original.spec.as_ref())?;
    let prefix = format!("_indices/{}/", original.index_uuid);
    let mut members = original_receipts.clone();
    let mut previous: Option<&str> = None;
    let mut bytes = 0u64;
    let mut names = Vec::with_capacity(request.index_members.len());
    for member in &request.index_members {
        let object = original_managed_object(&root, &accepted.exact_revision_scope_sha256, member)?;
        let name = member.relative_path.strip_prefix(&prefix)
            .filter(|name| !name.is_empty() && !name.contains('/'))
            .ok_or("Official index receipt differs from its original allocated segment")?;
        if previous.is_some_and(|path| path >= member.relative_path.as_str()) || object.bytes == 0 {
            return Err("Official index receipt is repeated or empty".into());
        }
        previous = Some(&member.relative_path);
        bytes = bytes.checked_add(object.bytes).filter(|total| *total <= grant.output_bytes)
            .ok_or("Official index observed bytes exceed the original stage grant")?;
        names.push(name);
        members.push(member.clone());
    }
    require_member_profile(kind, &names)?;
    members.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    let closure = lance_object_membership_digest(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256, &members)?;
    Ok(ObserveScope {
        original, receipts, accepted, manifest, transaction,
        expected_manifest_sha256: observed_manifest.sha256,
        expected_transaction_sha256: observed_transaction.sha256,
        complete_membership_sha256: closure,
    })
}

/// Independent observer reads the actual original source and each exact
/// already-verified candidate object, on its own original Worker-local grant.
/// Native manifest, transaction and complete official search coverage must
/// all agree before the original owner can adopt the result.
pub(crate) async fn observe_official_index(
    storage: &StorageContext, request: &LanceOfficialIndexObserveRequest,
    local_read_bytes: u64, local_decoded_bytes: usize,
) -> Result<LanceOfficialIndexObserveResult> {
    let scope = require_observe_scope(request)?;
    let grant = original_grant(scope.original)?;
    let kind = decode_spec(scope.original.spec.as_ref())?;
    if request.object_read_budget_bytes > local_read_bytes
        || local_decoded_bytes == 0 || local_decoded_bytes > MAX_DECODED_BYTES {
        return Err("Official index observation exceeds its actual Worker-local resource grants".into());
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
        let mut objects = std::collections::HashMap::new();
        for member in &scope.receipts.data {
            let exact = source.open(member).await?;
            if objects.insert((None, exact.location().clone()), exact).is_some() {
                return Err("Repeated original official index DATA in independent observation".to_owned());
            }
        }
        // Both groups use exact versioned provider opens on this same
        // observer task; a retained member can never satisfy a writer slot.
        for member in scope.receipts.retained_index.iter().copied().chain(scope.receipts.written_index) {
            let exact = source.open(member).await?;
            require_exact_payload(&exact, member).await?;
            if objects.insert((None, exact.location().clone()), exact).is_some() {
                return Err("Repeated official index INDEX in independent observation".to_owned());
            }
        }
        let candidate_manifest = source.open(scope.manifest).await?;
        let transaction = source.open(scope.transaction).await?;
        let candidate = SnapshotReadSession::open_joined(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: scope.original.proposal_fingerprint.clone(),
                schema_sha256: digest32(scope.accepted.physical_schema_sha256.as_ref())?,
            },
            version: scope.accepted.version.checked_add(1).ok_or("Official index candidate version overflow")?,
            manifest_sha256: scope.expected_manifest_sha256,
            manifest: candidate_manifest, dataset_root: source.root.clone(),
            bases: std::collections::HashMap::new(), objects,
        }, &task, grant.rows, grant.metadata_bytes, local_decoded_bytes).await.map_err(|error| error.to_string())?;
        let rows = observe_official_search_candidate(&original, &candidate, &transaction,
            scope.expected_transaction_sha256, &grant, kind).await.map_err(|error| error.to_string())?;
        let inventory = candidate.index_inventory_page(scope.expected_manifest_sha256, 0, 2)
            .await.map_err(|error| error.to_string())?;
        let selected = inventory.segments.iter().find(|index| index.uuid == grant.index_uuid)
            .ok_or("Official observation lacks its new actual segment")?;
        let details_sha256 = official_index_details_sha256(selected)
            .map_err(|error| error.to_string())?;
        Ok(LanceOfficialIndexObserveResult {
            proposal_fingerprint: scope.original.proposal_fingerprint.clone(),
            observe_request_sha256: Some(checksum(Sha256::digest(request.encode_to_vec()).into())),
            prepare_response_sha256: request.prepare_response_sha256.clone(),
            index_uuid: scope.original.index_uuid.clone(), transaction_uuid: scope.original.transaction_uuid.clone(),
            stable_field_id: scope.original.stable_field_id, field_name: scope.original.field_name.clone(),
            index_name: scope.original.index_name.clone(), spec: scope.original.spec.clone(), indexed_rows: rows,
            complete_coverage: rows == grant.rows,
            manifest_sha256: Some(checksum(scope.expected_manifest_sha256)),
            transaction_sha256: Some(checksum(scope.expected_transaction_sha256)),
            original_data_members: scope.receipts.data.iter().copied().cloned().collect(),
            index_members: scope.receipts.written_index.to_vec(),
            complete_membership_sha256: Some(checksum(scope.complete_membership_sha256)),
            sdk_joined: true,
            index_details_sha256: Some(checksum(details_sha256)),
        })
    }.await;
    task.close().await.map_err(|error| error.to_string())?;
    remaining_commit_time(request.deadline_epoch_ms)?;
    result
}

struct OfficialMemberUpload {
    reservation: String,
    // Actual provider response and actual allocation lifetime remain distinct.
    // A START without this response is never retry authority.
    returned: Option<LanceOfficialIndexMemberPutResult>,
    released: Option<Arc<AtomicBool>>,
}

pub(crate) fn decode_member_put(bytes: &[u8]) -> Result<LanceOfficialIndexMemberPutRequest> {
    if bytes.is_empty() || bytes.len() > 2 * MAX_PREPARE_BYTES {
        return Err("Official index member exceeds its original typed request bound".into());
    }
    let request = LanceOfficialIndexMemberPutRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Official index member request differs from its original canonical wire".into());
    }
    Ok(request)
}
pub(crate) fn decode_retire(bytes: &[u8]) -> Result<LanceOfficialIndexRetireRequest> {
    if bytes.is_empty() || bytes.len() > 4 * MAX_PREPARE_BYTES {
        return Err("Official index retirement exceeds its original typed request bound".into());
    }
    let request = LanceOfficialIndexRetireRequest::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Official index retirement differs from its original canonical wire".into());
    }
    Ok(request)
}

impl PreparedOfficialStage {
    fn require_member(&self, request: &LanceOfficialIndexMemberPutRequest) -> Result<usize> {
        require_current_owner(request.execution_owner.as_ref(), request.control_epoch, request.deadline_epoch_ms)?;
        let ordinal = request.ordinal as usize;
        let member = self.response.index_members.get(ordinal).ok_or("Unknown original official index member ordinal")?;
        if request.original.as_ref() != Some(&self.original)
            || digest32(request.prepare_response_sha256.as_ref())? != self.response_sha256
            || request.member.as_ref() != Some(member)
            || canonical_uuid(&request.reservation_id).is_err()
        {
            return Err("Official index member differs from its original durable START and closed stage".into());
        }
        Ok(ordinal)
    }

    /// Actual same-task member transfer after the original V192 owner
    /// durably starts the exact slot. The host is responsible for that
    /// original START authorization; this private implementation refuses
    /// different bytes or repeated physical creation even on an uncertain response.
    pub(crate) fn put_member(&mut self, storage: &StorageContext,
        request: &LanceOfficialIndexMemberPutRequest, payload: Option<OwnedPayload>)
        -> Result<LanceOfficialIndexMemberPutResult> {
        let ordinal = self.require_member(request)?;
        if let Some(acknowledged) = request.acknowledged_revision.as_ref() {
            if payload.is_some() {
                return Err("Original official index acknowledgement reopen cannot allocate a new provider payload".into());
            }
            let prior = self.uploads[ordinal].as_ref()
                .ok_or("Original official index member stage is absent; no physical retry or acknowledgement inferred")?;
            let mut actual = prior.returned.clone().ok_or("Original official index member PUT acknowledgement is unconfirmed")?;
            if prior.reservation != request.reservation_id || actual.revision.as_ref() != Some(acknowledged) {
                return Err("Official index acknowledgement reopen differs from its original durable provider version".into());
            }
            actual.sdk_joined = prior.released.as_ref().is_some_and(|released| released.load(Ordering::Acquire));
            return Ok(actual);
        }
        if self.uploads[ordinal].is_some() {
            return Err("Original official index member has already STARTED and cannot re-enter physical creation".into());
        }
        let source = self.original.accepted_source.as_ref().ok_or("Missing original official index source")?;
        let catalog = self.original.catalog.as_ref().ok_or("Missing original official index catalog")?;
        let output = self.stage.outputs().get(ordinal).ok_or("Original closed official index output is absent")?;
        let payload = payload.ok_or("Original official index first START lacks its actual Native payload allocation")?;
        require_index_payload(storage, source, catalog, output, &payload)?;
        self.uploads[ordinal] = Some(OfficialMemberUpload {
            reservation: request.reservation_id.clone(), returned: None, released: None,
        });
        let state = self.uploads[ordinal].as_mut().ok_or("Missing original official index START")?;
        let receipt = transfer_closed_index_member(storage, source, output, payload,
            request.deadline_epoch_ms, &mut state.released)?;
        let receipt = LanceOfficialIndexMemberPutResult {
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
    pub(crate) fn require_retirement(&self, request: &LanceOfficialIndexRetireRequest)
        -> Result<LanceOfficialIndexRetireResult> {
        require_current_owner(request.execution_owner.as_ref(), request.control_epoch, request.deadline_epoch_ms)?;
        let observation = request.observation.as_ref().ok_or("Retirement lacks original independent observation")?;
        let observed = request.observed.as_ref().ok_or("Retirement lacks actual original observation result")?;
        let scope = require_observe_scope(observation)?;
        let observed_sha = digest32(request.observation_response_sha256.as_ref())?;
        if scope.original != &self.original
            || digest32(observation.prepare_response_sha256.as_ref())? != self.response_sha256
            || observed_sha != <[u8; 32]>::from(Sha256::digest(observed.encode_to_vec()))
            || digest32(observed.observe_request_sha256.as_ref())? != <[u8; 32]>::from(Sha256::digest(observation.encode_to_vec()))
            || digest32(observed.prepare_response_sha256.as_ref())? != self.response_sha256
            || observed.proposal_fingerprint != self.original.proposal_fingerprint
            || observed.index_uuid != self.original.index_uuid || observed.transaction_uuid != self.original.transaction_uuid
            || observed.stable_field_id != self.original.stable_field_id || observed.field_name != self.original.field_name
            || observed.index_name != self.original.index_name || observed.spec != self.original.spec
            || digest32(observed.index_details_sha256.as_ref())? != digest32(self.response.index_details_sha256.as_ref())?
            || observed.indexed_rows != self.response.indexed_rows || !observed.complete_coverage || !observed.sdk_joined
            || digest32(observed.manifest_sha256.as_ref())? != self.stage.frozen.candidate_manifest_sha256
            || digest32(observed.transaction_sha256.as_ref())? != self.stage.frozen.transaction_sha256
            || scope.expected_manifest_sha256 != self.stage.frozen.candidate_manifest_sha256
            || scope.expected_transaction_sha256 != self.stage.frozen.transaction_sha256
            || digest32(observed.complete_membership_sha256.as_ref())? != scope.complete_membership_sha256
            || !observed.original_data_members.iter().eq(scope.receipts.data.iter().copied())
            || observed.index_members != observation.index_members
            || observed.index_members.len() != self.uploads.len()
        {
            return Err("Official index retirement differs from the original completed exact observation".into());
        }
        for (ordinal, (upload, observed_member)) in self.uploads.iter().zip(&observed.index_members).enumerate() {
            let actual = upload.as_ref().and_then(|state| state.returned.as_ref())
                .ok_or("Original official index member lacks its actual authoritative provider response")?;
            let fact = &self.response.index_members[ordinal];
            if !upload.as_ref().and_then(|state| state.released.as_ref())
                .is_some_and(|released| released.load(Ordering::Acquire))
                || actual.revision != observed_member.revision || actual.content_sha256 != observed_member.content_sha256
                || fact.relative_path != observed_member.relative_path
            {
                return Err("Original official index member transfer is unjoined or differs from its immutable observation".into());
            }
        }
        Ok(LanceOfficialIndexRetireResult {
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
            return Err("Original official index provider still retains its actual Native allocation".into());
        }
        self.stage.retire().map_err(|error| error.to_string())
    }
}


#[no_mangle]
pub unsafe extern "C" fn lance_ffi_official_index_stage_prepare(
    storage: *const LanceCStorage, request: *const u8, request_len: usize,
    options: *const LanceCScalarIndexStageOptions, result: *mut LanceCBuffer,
) -> *mut LanceCOfficialIndexStage {
    ffi(ptr::null_mut(), || {
        unsafe { initialize_output(result)?; }
        let options = unsafe { options.as_ref() }.ok_or("Missing actual official index Worker-local stage grants")?;
        if options.spill_directory.is_null() { return Err("Missing actual official index spill owner".into()); }
        let spill = unsafe { CStr::from_ptr(options.spill_directory) }.to_str()
            .map_err(|_| "Scalar spill directory must have a valid local path")?;
        let decoded = usize::try_from(options.decoded_bytes).map_err(|_| "Invalid official index decoded memory grant")?;
        let request = decode_prepare(unsafe { canonical_bytes(request, request_len, MAX_PREPARE_BYTES)? })?;
        let stage = runtime()?.block_on(prepare_official_stage(
            unsafe { original_storage(storage)? }, request, FsPath::new(spill),
            options.source_read_bytes, options.spill_bytes, decoded))?;
        unsafe { *result = into_c_buffer(stage.response.encode_to_vec()); }
        Ok(Box::into_raw(Box::new(LanceCOfficialIndexStage { stage })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_official_index_stage_member_put(
    stage: *mut LanceCOfficialIndexStage, storage: *const LanceCStorage,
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
        let stage = unsafe { stage.as_mut() }.ok_or("Original official index stage owner is absent")?;
        let actual = stage.stage.put_member(unsafe { original_storage(storage)? }, &request, payload)?;
        unsafe { *result = into_c_buffer(actual.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_official_index_observe(
    storage: *const LanceCStorage, request: *const u8, request_len: usize,
    local_read_bytes: u64, local_decoded_bytes: u64, result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        unsafe { initialize_output(result)?; }
        let request = decode_observe(unsafe { canonical_bytes(request, request_len, 2 * MAX_PREPARE_BYTES)? })?;
        let decoded = usize::try_from(local_decoded_bytes).map_err(|_| "Invalid official index observer decoded grant")?;
        let actual = runtime()?.block_on(observe_official_index(
            unsafe { original_storage(storage)? }, &request, local_read_bytes, decoded))?;
        unsafe { *result = into_c_buffer(actual.encode_to_vec()); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_official_index_stage_validate_retire(
    stage: *const LanceCOfficialIndexStage, request: *const u8, request_len: usize,
) -> i32 {
    ffi(-1, || {
        let request = decode_retire(unsafe { canonical_bytes(request, request_len, 4 * MAX_PREPARE_BYTES)? })?;
        let stage = unsafe { stage.as_ref() }.ok_or("Original official index stage owner is absent")?;
        stage.stage.require_retirement(&request)?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_official_index_stage_close(stage: *mut LanceCOfficialIndexStage) -> i32 {
    ffi(-1, || {
        let actual = unsafe { stage.as_mut() }.ok_or("Original official index stage is absent")?;
        actual.stage.retire_local()?;
        // Only destroy after actual local cleanup and Native payload joins.
        drop(unsafe { Box::from_raw(stage) });
        Ok(0)
    })
}
