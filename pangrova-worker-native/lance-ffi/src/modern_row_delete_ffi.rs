//! Bounded ordinary stable-row mutation candidate; no provider publication.
use prost::Message;
use crate::{
    canonical::pangrova::protocol::v2::{PrepareRowDeleteRequest, PrepareRowDeleteResult},
    modern_mutation_source::{candidate_evidence, complete_mutation, digest32, open_mutation_source},
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, LanceCBuffer, LanceCStorage},
};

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
        let request = PrepareRowDeleteRequest::decode(bytes)
            .map_err(|_| "Row-delete request is not canonical protobuf".to_owned())?;
        if request.encode_to_vec() != bytes || request.stable_row_ids.is_empty()
            || request.stable_row_ids.len() > 4096
            || request.stable_row_ids.iter().copied().collect::<std::collections::BTreeSet<_>>().len()
                != request.stable_row_ids.len()
        {
            return Err("Row deletion requires canonical bounded distinct stable IDs".into());
        }
        let context = unsafe { storage.as_ref() }.ok_or("Row deletion requires storage authority")?.context();
        let version = request.version.checked_add(1).ok_or("Row-delete version exceeds its bound")?;
        let manifest_sha256 = request.manifest_sha256.clone();
        let prepared = complete_mutation(request.deadline_epoch_ms, async {
            let source = open_mutation_source(context,
                request.source.as_ref().ok_or("Row deletion requires immutable source")?,
                request.catalog.as_ref().ok_or("Row deletion requires catalog")?,
                request.security.as_ref().ok_or("Row deletion requires security")?,
                &request.dataset_uri, request.version, digest32(manifest_sha256.as_ref())?).await?;
            let change = source.session.prepare_row_delete(&request.stable_row_ids,
                &source.intent.publication_intent_id, source.transaction_id,
                u128::from(source.intent.timestamp_epoch_nanos)).await.map_err(|error| error.to_string())?;
            let frozen = change.freeze_in_memory(source.candidate_budget).await.map_err(|error| error.to_string())?;
            if frozen.version != version { return Err("SDK candidate version differs from accepted source".into()); }
            candidate_evidence(frozen, &source.intent)
        })?;
        let result = PrepareRowDeleteResult {
            transaction_bytes: prepared.0,
            manifest_sha256,
            new_version: version,
            sdk_joined: true,
            candidate: Some(prepared.1),
        };
        unsafe { *out_result = into_c_buffer(result.encode_to_vec()) };
        Ok(0)
    })
}
