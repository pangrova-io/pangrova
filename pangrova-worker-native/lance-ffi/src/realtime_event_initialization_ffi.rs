//! Joined official empty event-table initialization and independent reopen.
//! This layer carries only the original canonical request and exact receipts.
use std::{ffi::c_char, slice};
use prost::Message;

use crate::{
    canonical::pangrova::protocol::v2::{
        ObserveRealtimeEventInitializationRequest, ObserveRealtimeEventInitializationResult,
        PrepareRealtimeEventInitializationRequest, PrepareRealtimeEventInitializationResult,
    },
    modern_mutation_source::{candidate_evidence, complete_mutation, digest32, open_mutation_source, open_receipt},
    modern_read::realtime_event_initialization::{observe_initialization, EventInitializationGrant},
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, LanceCBuffer, LanceCStorage},
    storage::StorageContext,
    write_identity::parse_required_string,
};

const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;

fn canonical_request<T: Message + Default>(bytes: &[u8]) -> Result<T, String> {
    let request = T::decode(bytes).map_err(|error| error.to_string())?;
    if request.encode_to_vec() != bytes {
        return Err("Realtime initialization requires canonical request bytes".into());
    }
    Ok(request)
}

fn grant(request: &PrepareRealtimeEventInitializationRequest, source: &crate::modern_mutation_source::AcceptedMutationSource)
        -> EventInitializationGrant {
    EventInitializationGrant {
        transaction_uuid: source.transaction_id,
        intent: source.intent.publication_intent_id.clone(),
        timestamp_nanos: u128::from(source.intent.timestamp_epoch_nanos),
        metadata_bytes: source.candidate_budget,
        stage_bytes: request.stage_bytes,
    }
}

async fn open_original(context: &StorageContext, request: &PrepareRealtimeEventInitializationRequest)
        -> Result<crate::modern_mutation_source::AcceptedMutationSource, String> {
    let wire = request.source.as_ref().ok_or("Realtime initialization lacks its original source")?;
    let accepted = wire.accepted_snapshot.as_ref().ok_or("Realtime initialization lacks its original accepted snapshot")?;
    let original = wire.exact_receipts.as_ref().ok_or("Realtime initialization lacks its complete inventory")?;
    if accepted.version != 1 || original.complete_data_objects != 0 || !original.objects.is_empty() {
        return Err("Realtime initialization requires its original empty v1".into());
    }
    open_mutation_source(context, wire,
        request.catalog.as_ref().ok_or("Realtime initialization lacks its original catalog")?,
        request.security.as_ref().ok_or("Realtime initialization lacks its original source identity")?,
        &accepted.dataset_uri, accepted.version, digest32(accepted.manifest_sha256.as_ref())?).await
}

async fn prepare(context: &StorageContext, request: &PrepareRealtimeEventInitializationRequest, spill: &str)
        -> Result<PrepareRealtimeEventInitializationResult, String> {
    let source = open_original(context, request).await?;
    let wire = request.source.as_ref().unwrap();
    let accepted = wire.accepted_snapshot.as_ref().unwrap();
    let receipt = request.base_transaction.as_ref().ok_or("Realtime initialization lacks its original CREATE transaction")?;
    let (store, root) = context.ordinary_object_store(&accepted.dataset_uri).await?;
    let transaction = open_receipt(&store, &root, &accepted.exact_revision_scope_sha256,
        receipt, wire.metadata_budget_bytes as usize).await?;
    let candidate = source.session.prepare_realtime_event_initialization(
        &transaction, digest32(receipt.content_sha256.as_ref())?, std::path::Path::new(spill),
        &grant(request, &source)).await.map_err(|error| error.to_string())?;
    let (transaction_bytes, evidence) = candidate_evidence(candidate.frozen, &source.intent)?;
    Ok(PrepareRealtimeEventInitializationResult {
        transaction_bytes,
        manifest_sha256: accepted.manifest_sha256.clone(),
        new_version: 2,
        sdk_joined: true,
        candidate: Some(evidence),
        event_store_incarnation: candidate.directory,
    })
}

/// Runs the admitted official initialization in the original joined runtime.
/// The local stage must retire; publication remains the original catalog owner's task.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_prepare_realtime_event_initialization(storage: *const LanceCStorage,
    request: *const u8, length: usize, spill_directory: *const c_char, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        if request.is_null() || length == 0 || length > MAX_REQUEST_BYTES || output.is_null() {
            return Err("Realtime initialization requires bounded request and result slots".into());
        }
        unsafe { *output = LanceCBuffer::empty(); }
        let bytes = unsafe { slice::from_raw_parts(request, length) };
        let request: PrepareRealtimeEventInitializationRequest = canonical_request(bytes)?;
        let context = unsafe { storage.as_ref() }.ok_or("Realtime initialization lacks storage authority")?.context();
        let spill = parse_required_string(spill_directory, "realtime initialization spill directory", 8192)?;
        let result = complete_mutation(request.deadline_epoch_ms, prepare(context, &request, &spill))?;
        unsafe { *output = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}

/// Read-only independent SDK observation of the actual already acknowledged
/// original manifest and transaction. No provider mutation occurs here.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_observe_realtime_event_initialization(storage: *const LanceCStorage,
    request: *const u8, length: usize, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        if request.is_null() || length == 0 || length > MAX_REQUEST_BYTES || output.is_null() {
            return Err("Realtime initialization observation requires bounded original receipts".into());
        }
        unsafe { *output = LanceCBuffer::empty(); }
        let bytes = unsafe { slice::from_raw_parts(request, length) };
        let request: ObserveRealtimeEventInitializationRequest = canonical_request(bytes)?;
        let original = request.preparation.as_ref().ok_or("Realtime observation lacks its original preparation")?;
        digest32(request.joined_response_sha256.as_ref())?;
        let context = unsafe { storage.as_ref() }.ok_or("Realtime observation lacks storage authority")?.context();
        let directory = complete_mutation(request.deadline_epoch_ms, async {
            let source = open_original(context, original).await?;
            let wire = original.source.as_ref().unwrap();
            let accepted = wire.accepted_snapshot.as_ref().unwrap();
            let manifest = request.candidate_manifest.as_ref().ok_or("Realtime observation lacks candidate manifest")?;
            let transaction = request.candidate_transaction.as_ref().ok_or("Realtime observation lacks candidate transaction")?;
            let (store, root) = context.ordinary_object_store(&accepted.dataset_uri).await?;
            let range = wire.metadata_budget_bytes as usize;
            let candidate = open_receipt(&store, &root, &accepted.exact_revision_scope_sha256, manifest, range).await?;
            let sidecar = open_receipt(&store, &root, &accepted.exact_revision_scope_sha256, transaction, range).await?;
            observe_initialization(&source.session, &candidate, digest32(manifest.content_sha256.as_ref())?,
                &sidecar, digest32(transaction.content_sha256.as_ref())?, &request.event_store_incarnation,
                &grant(original, &source)).await.map_err(|error| error.to_string())
        })?;
        let accepted = original.source.as_ref().unwrap().accepted_snapshot.as_ref().unwrap();
        let result = ObserveRealtimeEventInitializationResult {
            joined_response_sha256: request.joined_response_sha256,
            original_manifest_sha256: accepted.manifest_sha256.clone(),
            candidate_manifest_sha256: request.candidate_manifest.as_ref().unwrap().content_sha256.clone(),
            candidate_transaction: request.candidate_transaction,
            version: 2,
            event_store_incarnation: directory,
            sdk_joined: true,
        };
        unsafe { *output = into_c_buffer(result.encode_to_vec()); }
        Ok(0)
    })
}
