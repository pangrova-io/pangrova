//! Bounded ordinary stable-row mutation candidate; no provider publication.
use prost::Message;
use crate::{
    canonical::pangrova::protocol::v2::{PrepareRowDeleteRequest, PrepareRowDeleteResult},
    modern_mutation_source::{candidate_evidence, complete_mutation, digest32, open_mutation_source,
        AcceptedMutationSource},
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, LanceCBuffer, LanceCStorage},
};

#[path = "modern/oss_row_delete.rs"]
mod oss;

fn decode_preparation(bytes: &[u8]) -> Result<PrepareRowDeleteRequest, String> {
    let request = PrepareRowDeleteRequest::decode(bytes)
        .map_err(|_| "Row-delete request is not canonical protobuf".to_owned())?;
    if request.encode_to_vec() != bytes || request.stable_row_ids.is_empty()
        || request.stable_row_ids.len() > 4096
        || request.stable_row_ids.iter().copied().collect::<std::collections::BTreeSet<_>>().len()
            != request.stable_row_ids.len()
    {
        return Err("Row deletion requires canonical bounded distinct stable IDs".into());
    }
    Ok(request)
}

async fn prepare(source: AcceptedMutationSource, request: &PrepareRowDeleteRequest)
        -> Result<PrepareRowDeleteResult, String> {
    let version = request.version.checked_add(1).ok_or("Row-delete version exceeds its bound")?;
    let change = source.session.prepare_row_delete(&request.stable_row_ids,
        &source.intent.publication_intent_id, source.transaction_id,
        u128::from(source.intent.timestamp_epoch_nanos)).await.map_err(|error| error.to_string())?;
    let frozen = change.freeze_in_memory(source.candidate_budget).await.map_err(|error| error.to_string())?;
    if frozen.version != version { return Err("SDK candidate version differs from accepted source".into()); }
    let (transaction_bytes, candidate) = candidate_evidence(frozen, &source.intent)?;
    Ok(PrepareRowDeleteResult {
        transaction_bytes,
        manifest_sha256: request.manifest_sha256.clone(),
        new_version: version,
        sdk_joined: true,
        candidate: Some(candidate),
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_prepare_row_delete(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if request_bytes.is_null() || request_len == 0
            || request_len > 16 * 1024 * 1024 || out_result.is_null()
        {
            return Err("Canonical bounded row-delete request and output are required".into());
        }
        unsafe { *out_result = LanceCBuffer { data: std::ptr::null_mut(), len: 0, capacity: 0 } };
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = decode_preparation(bytes)?;
        let context = unsafe { storage.as_ref() }.ok_or("Row deletion requires storage authority")?.context();
        let manifest_sha256 = request.manifest_sha256.clone();
        let result = complete_mutation(request.deadline_epoch_ms, async {
            let source = open_mutation_source(context,
                request.source.as_ref().ok_or("Row deletion requires immutable source")?,
                request.catalog.as_ref().ok_or("Row deletion requires catalog")?,
                request.security.as_ref().ok_or("Row deletion requires security")?,
                &request.dataset_uri, request.version, digest32(manifest_sha256.as_ref())?).await?;
            prepare(source, &request).await
        })?;
        unsafe { *out_result = into_c_buffer(result.encode_to_vec()) };
        Ok(0)
    })
}

/// Independent read-only observation of the candidate that was already
/// persisted by the original authority. No new UUID or SDK transaction.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_observe_row_deletion(
    storage: *const LanceCStorage,
    request_bytes: *const u8,
    request_len: usize,
    out_result: *mut LanceCBuffer,
) -> i32 {
    use crate::canonical::pangrova::protocol::v2::{
        ObserveRowDeletionRequest, ObserveRowDeletionResult,
    };
    use crate::modern_mutation_source::open_receipt;
    ffi(-1, || {
        if request_bytes.is_null() || request_len == 0
            || request_len > 16 * 1024 * 1024 || out_result.is_null()
        {
            return Err("Canonical bounded candidate observation request and output are required".into());
        }
        unsafe { *out_result = LanceCBuffer { data: std::ptr::null_mut(), len: 0, capacity: 0 } };
        let bytes = unsafe { std::slice::from_raw_parts(request_bytes, request_len) };
        let request = ObserveRowDeletionRequest::decode(bytes)
            .map_err(|_| "Mutation observation request is not canonical protobuf".to_owned())?;
        if request.encode_to_vec() != bytes {
            return Err("Mutation observation request is not canonical protobuf".into());
        }
        digest32(request.joined_response_sha256.as_ref())?;
        let preparation = request.preparation.as_ref().ok_or("Mutation observation lacks original preparation")?;
        let wire_source = preparation.source.as_ref().ok_or("Mutation observation lacks original accepted source")?;
        let base_receipt = wire_source.exact_receipts.as_ref()
            .and_then(|receipts| receipts.manifest.clone()).ok_or("Mutation observation lacks original manifest receipt")?;
        let candidate_receipt = request.candidate_manifest.as_ref().ok_or("Mutation observation lacks candidate receipt")?;
        let transaction_receipt = request.candidate_transaction.as_ref().ok_or("Mutation observation lacks original transaction receipt")?;
        let reference = wire_source.accepted_snapshot.as_ref().ok_or("Mutation observation lacks original catalog source")?;
        let context = unsafe { storage.as_ref() }.ok_or("Mutation observation requires storage authority")?.context();
        let (base, candidate, removed_stable_ids) = complete_mutation(request.deadline_epoch_ms, async {
            // Observation has a fresh admitted command owner. The original
            // preparation's immutable snapshot+intent remain unchanged.
            let accepted = open_mutation_source(context, wire_source,
                preparation.catalog.as_ref().ok_or("Mutation observation requires catalog")?,
                preparation.security.as_ref().ok_or("Mutation observation requires security")?,
                &preparation.dataset_uri, preparation.version,
                digest32(preparation.manifest_sha256.as_ref())?).await?;
            let (store, root) = context.ordinary_object_store(&preparation.dataset_uri).await?;
            let range = wire_source.metadata_budget_bytes as usize;
            let candidate_object = open_receipt(&store, &root, &reference.exact_revision_scope_sha256,
                candidate_receipt, range).await?;
            let transaction_object = open_receipt(&store, &root, &reference.exact_revision_scope_sha256,
                transaction_receipt, range).await?;
            accepted.session.observe_row_deletion(preparation, base_receipt,
                candidate_object, candidate_receipt.clone(), transaction_object,
                transaction_receipt.clone(), request.candidate_version).await
                .map_err(|error| error.to_string())
        })?;
        let result = ObserveRowDeletionResult {
            joined_response_sha256: request.joined_response_sha256,
            base: Some(base), candidate: Some(candidate),
            transaction: request.candidate_transaction,
            removed_stable_ids, sdk_joined: true,
        };
        let encoded = result.encode_to_vec();
        if encoded.len() > 8 * 1024 * 1024 {
            return Err("Candidate observation exceeds its bounded result".into());
        }
        unsafe { *out_result = into_c_buffer(encoded) };
        Ok(0)
    })
}
