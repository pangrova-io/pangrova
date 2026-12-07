//! Shared typed source admission for bounded ordinary Lance mutation
//! preparation. The Java catalog owner has authenticated the complete
//! selection seal; this Native reader must still reopen the actual accepted
//! manifest and require its concrete SDK lineage/deletion dependencies.
//! This private qualification path creates neither a provider publication
//! nor SDK-joined evidence for a caller that has not actually drained.
use std::{collections::HashMap, sync::Arc};

use object_store::{path::Path, ObjectStore};
use uuid::Uuid;

use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider, CatalogExecutionBinding,
        Checksum, LanceMutationCandidate, LanceMutationIntent, LanceMutationSource,
        LanceReadObjectReceipt, SecurityContext,
    },
    control_metadata::observe,
    exact_object::ExactObject,
    managed_reference::validate,
    modern_read::{
        ReadMembership, SnapshotReadInput, SnapshotReadSession, MAX_DECODED_BYTES,
        MAX_PARTITION_REQUIREMENTS, MAX_PARTITION_REQUIREMENT_BYTES,
    },
    modern_snapshot_change::FrozenSnapshotCandidate,
    storage::StorageContext,
};

const MAX_ARTIFACT_BYTES: u64 = 8 * 1024 * 1024;
const MAX_MUTATION_ROWS: u64 = 4096;

pub(crate) fn digest32(checksum: Option<&Checksum>) -> Result<[u8; 32], String> {
    let value = checksum.ok_or("Mutation source lacks its accepted digest")?;
    if value.algorithm != Algorithm::Sha256 as i32 || value.digest.len() != 32 {
        return Err("Mutation source requires SHA-256 evidence".into());
    }
    value.digest.as_slice().try_into().map_err(|_| "Invalid mutation digest".into())
}

pub(crate) struct AcceptedMutationSource {
    pub(crate) session: Arc<SnapshotReadSession>,
    pub(crate) intent: LanceMutationIntent,
    pub(crate) transaction_id: Uuid,
    pub(crate) candidate_budget: u64,
}

fn validate_intent(intent: &LanceMutationIntent) -> Result<Uuid, String> {
    let uuid = Uuid::parse_str(&intent.transaction_uuid)
        .map_err(|_| "Mutation requires its canonical caller-owned UUID")?;
    if uuid.is_nil() || uuid.hyphenated().to_string() != intent.transaction_uuid
        || intent.publication_intent_id.len() != 64
        || !intent.publication_intent_id.bytes().all(|byte|
            byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || intent.timestamp_epoch_nanos == 0
    {
        return Err("Mutation requires its original immutable preparation intent".into());
    }
    Ok(uuid)
}

pub(crate) async fn open_receipt(
    store: &Arc<dyn ObjectStore>,
    base: &Path,
    scope: &[u8],
    receipt: &LanceReadObjectReceipt,
    range_bound: usize,
) -> Result<ExactObject, String> {
    digest32(receipt.content_sha256.as_ref())?;
    let revision = receipt.revision.as_ref().ok_or("Mutation lacks an original exact revision")?;
    let relative = Path::parse(&receipt.relative_path).map_err(|error| error.to_string())?;
    if relative.as_ref().is_empty() || relative.as_ref() != receipt.relative_path
        || scope.len() != 32 || revision.scope_sha256 != scope
        || revision.provider != Provider::S3 as i32 || revision.version_id.is_empty()
    {
        return Err("Mutation receipt differs from its original scoped exact S3 object".into());
    }
    let path = Path::from_iter(base.parts().chain(relative.parts()));
    if revision.object_key != path.as_ref() {
        return Err("Mutation receipt key differs from its original scoped object".into());
    }
    let size = revision.size_bytes.ok_or("Mutation receipt lacks its original byte length")?;
    let observed = observe(store.as_ref(), &path, Some(&revision.version_id))
        .await.map_err(|error| error.to_string())?;
    if observed.size != size {
        return Err("Mutation object differs from its original exact byte length".into());
    }
    ExactObject::new(store.clone(), observed, range_bound).map_err(|error| error.to_string())
}

/// Admit only the actual existing retained source, never a version-derived
/// manifest location or a new latest-state lookup.
pub(crate) async fn open_mutation_source(
    storage: &StorageContext,
    source: &LanceMutationSource,
    catalog: &CatalogExecutionBinding,
    security: &SecurityContext,
    dataset_uri: &str,
    version: u64,
    source_manifest_sha256: [u8; 32],
) -> Result<AcceptedMutationSource, String> {
    let reference = source.accepted_snapshot.as_ref().ok_or("Mutation lacks accepted source")?;
    let receipts = source.exact_receipts.as_ref().ok_or("Mutation lacks original receipt selection")?;
    let intent = source.intent.as_ref().ok_or("Mutation lacks its caller-owned intent")?;
    let transaction_id = validate_intent(intent)?;
    validate(reference, dataset_uri, version)?;
    if reference.catalog.as_ref() != Some(catalog)
        || reference.tenant_id != security.tenant_id
        || reference.exact_revision_scope_sha256.len() != 32
        || security.tenant_id.is_empty() || security.principal.is_empty()
        || source.metadata_budget_bytes == 0 || source.metadata_budget_bytes > MAX_ARTIFACT_BYTES
        || source.physical_row_budget == 0 || source.physical_row_budget > MAX_MUTATION_ROWS
        || source.decoded_byte_budget == 0 || source.decoded_byte_budget > MAX_DECODED_BYTES as u64
        || receipts.objects.len() > MAX_PARTITION_REQUIREMENTS
        || receipts.complete_data_objects != receipts.objects.len() as u64
        || !receipts.physical_projection.is_empty()
        || digest32(receipts.selected_membership_sha256.as_ref())? != digest32(receipts.complete_membership_sha256.as_ref())?
        || digest32(reference.manifest_sha256.as_ref())? != source_manifest_sha256
    {
        return Err("Mutation source differs from its complete original accepted selection".into());
    }
    storage.require_binding(catalog, &security.tenant_id)?;
    storage.require_uri(dataset_uri, None)?;
    storage.require_source_revision_scope(dataset_uri, &reference.exact_revision_scope_sha256)?;
    let original_manifest = receipts.manifest.as_ref().ok_or("Mutation lacks original manifest receipt")?;
    if original_manifest.relative_path != reference.manifest_relative_path
        || digest32(original_manifest.content_sha256.as_ref())? != source_manifest_sha256
        || original_manifest.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(reference.size_bytes)
    {
        return Err("Mutation manifest differs from its accepted original receipt".into());
    }

    let (store, base) = storage.ordinary_object_store(dataset_uri).await?;
    let range_bound = source.metadata_budget_bytes as usize;
    let manifest = open_receipt(&store, &base, &reference.exact_revision_scope_sha256,
        original_manifest, range_bound).await?;
    let mut objects = HashMap::with_capacity(receipts.objects.len());
    let mut path_bytes = 0usize;
    for receipt in &receipts.objects {
        path_bytes = path_bytes.checked_add(receipt.relative_path.len())
            .filter(|bytes| *bytes <= MAX_PARTITION_REQUIREMENT_BYTES)
            .ok_or("Mutation complete selection exceeds its path metadata bound")?;
        let object = open_receipt(&store, &base, &reference.exact_revision_scope_sha256,
            receipt, range_bound).await?;
        if object.location() == manifest.location()
            || objects.insert((None, object.location().clone()), object).is_some()
        {
            return Err("Mutation complete selection repeats a physical object".into());
        }
    }

    let session = SnapshotReadSession::open(
        SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: reference.membership_id.clone(),
                schema_sha256: digest32(reference.physical_schema_sha256.as_ref())?,
            },
            version,
            manifest_sha256: source_manifest_sha256,
            manifest,
            dataset_root: base,
            bases: HashMap::new(),
            objects,
        },
        source.physical_row_budget,
        source.metadata_budget_bytes,
        source.decoded_byte_budget as usize,
    ).await.map_err(|error| error.to_string())?;
    session.require_complete_mutation_scope().map_err(|error| error.to_string())?;
    Ok(AcceptedMutationSource {
        session,
        intent: intent.clone(),
        transaction_id,
        candidate_budget: source.metadata_budget_bytes.min(MAX_ARTIFACT_BYTES),
    })
}

/// Transfer exact candidate evidence, not a new manifest location or
/// publication. Callers separately own the original transaction bytes and
/// actual SDK-operation drain state.
pub(crate) fn candidate_evidence(
    frozen: FrozenSnapshotCandidate,
    intent: &LanceMutationIntent,
) -> Result<(Vec<u8>, LanceMutationCandidate), String> {
    if frozen.publication_intent_id != intent.publication_intent_id
        || frozen.transaction_uuid != intent.transaction_uuid
        || (frozen.transaction_bytes.len() as u64)
            .checked_add(frozen.manifest_bytes.len() as u64)
            .is_none_or(|size| size > MAX_ARTIFACT_BYTES)
    {
        return Err("Frozen mutation evidence differs from its original intent or byte grant".into());
    }
    let checksum = |digest: [u8; 32]| Checksum {
        algorithm: Algorithm::Sha256 as i32,
        digest: digest.to_vec(),
    };
    Ok((frozen.transaction_bytes, LanceMutationCandidate {
        source_manifest_sha256: Some(checksum(frozen.source_manifest_sha256)),
        candidate_manifest_sha256: Some(checksum(frozen.candidate_manifest_sha256)),
        candidate_manifest_bytes: frozen.manifest_bytes,
        intent: Some(intent.clone()),
        transaction_sha256: Some(checksum(frozen.transaction_sha256)),
        transaction_relative_path: format!("_transactions/{}", frozen.transaction_file),
    }))
}

/// Complete the whole bounded SDK command on a dedicated runtime. Do not
/// drop an in-flight future on deadline: the Worker retains its allocation
/// owner until this function has fully shut down its operation runtime.
/// Only a successful result after shutdown can carry sdk_joined.
pub(crate) fn complete_mutation<T>(
    deadline_epoch_ms: u64,
    operation: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    crate::managed_reference::remaining_commit_time(deadline_epoch_ms)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all().build().map_err(|error| error.to_string())?;
    let result = runtime.block_on(operation);
    // Drop joins runtime blocking owners; no shutdown_timeout or abandoned
    // SDK future is allowed to stand in for actual completion.
    drop(runtime);
    crate::managed_reference::remaining_commit_time(deadline_epoch_ms)?;
    result
}
