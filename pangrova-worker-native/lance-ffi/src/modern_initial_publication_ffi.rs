//! Private original ordinary CREATE/APPEND SDK producer. The actual Native host owns
//! every joined V4 read, original invocation, resource grant and credentials.
//! This command generates only bounded immutable candidate bytes, never PUTs
//! or publishes a table.
use std::{collections::HashSet, ffi::{c_char, CStr}, ptr, sync::Arc};
use prost::Message;
use crate::{
    canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, LanceReadObjectReceipt, exact_object_revision_ref::Provider},
    exact_object::ExactObject,
    joined_owner::{complete_command, native_owner::{take_joined_source, LanceCJoinedReadOwner}, JoinedReadTask, JOINED_RANGE_BYTES},
    managed_reference::{exact_digest32, remaining_commit_time},
    modern_read_ffi::ffi,
    modern_snapshot_change::{OriginalInitialWinner, prepare_initial_from_original_winners,
        prepare_append_from_original_winners, read_original_ordinary_base},
    modern_storage_ffi::{LanceCBuffer, into_c_buffer},
};

type Result<T> = std::result::Result<T, String>;
const MAX_METADATA: u64 = 8 * 1024 * 1024;
const MAX_WIRE: usize = 2 * 1024 * 1024;
const MAX_WINNERS: usize = 256;

#[repr(C)]
pub(crate) struct LanceCOrdinaryReceipt {
    pub(crate) bytes: *const u8,
    pub(crate) len: usize,
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryInitialInput {
    pub(crate) data: *const LanceCOrdinaryReceipt,
    pub(crate) data_count: usize,
    pub(crate) transaction: *const u8,
    pub(crate) transaction_len: usize,
    pub(crate) attempt_sha256: [u8; 32],
    pub(crate) rows: u64,
}

struct OriginalObject {
    path: object_store::path::Path,
    version: String,
    size: u64,
    digest: [u8; 32],
}

unsafe fn decode_receipt(root: &object_store::path::Path, scope: &[u8], provider: Provider,
        bytes: *const u8, len: usize) -> Result<OriginalObject> {
    if bytes.is_null() || len == 0 || len > MAX_WIRE { return Err("Missing bounded original receipt".into()); }
    let wire = unsafe { std::slice::from_raw_parts(bytes, len) };
    let receipt = LanceReadObjectReceipt::decode(wire).map_err(|error| error.to_string())?;
    if receipt.encode_to_vec().as_slice() != wire {
        return Err("Noncanonical original ordinary receipt".into());
    }
    let path = receipt.relative_path.as_str();
    if path.is_empty() || path.len() > 2048
        || path.split('/').any(|part| part.is_empty() || part == "." || part == "..")
        || !path.bytes().all(|byte| byte.is_ascii_alphanumeric()
            || matches!(byte, b'/' | b'-' | b'_' | b'.' | b'=')) {
        return Err("Original receipt requires a canonical object key".into());
    }
    let relative = object_store::path::Path::parse(path).map_err(|error| error.to_string())?;
    let path = object_store::path::Path::from_iter(root.parts().chain(relative.parts()));
    let revision = receipt.revision.as_ref().ok_or("Missing original immutable object revision")?;
    let size = revision.size_bytes.ok_or("Missing original immutable byte extent")?;
    if revision.provider != provider as i32 || revision.scope_sha256 != scope
        || revision.object_key != path.as_ref() || size == 0
        || !crate::source_version_ffi::valid_version(&revision.version_id) {
        return Err("Original ordinary receipt differs from its exact managed source route".into());
    }
    Ok(OriginalObject { path, version: revision.version_id.clone(), size,
        digest: exact_digest32(receipt.content_sha256.as_ref())? })
}

async fn open_original(joined: &Arc<JoinedReadTask>, original: &OriginalObject,
        owner: &mut LanceCJoinedReadOwner) -> Result<ExactObject> {
    let source = unsafe { take_joined_source(joined.clone(), owner.take_slot(), original.path.clone(),
        original.version.clone(), original.size) }.map_err(|error| error.to_string())?;
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

fn uuid_from_digest(digest: &[u8]) -> Result<uuid::Uuid> {
    let mut bytes: [u8; 16] = digest.get(..16).ok_or("Missing original UUID digest")?.try_into()
        .map_err(|_| "Missing original UUID digest")?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(uuid::Uuid::from_bytes(bytes))
}

#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_initial_prepare(
    dataset_uri: *const c_char, scope: *const u8, schema_fence: *const u8,
    fingerprint: *const c_char, timestamp_ms: u64, deadline: u64, metadata_budget: u64,
    schema_profile: u32,
    inputs: *const LanceCOrdinaryInitialInput, count: usize,
    base_reference: *const u8, base_reference_len: usize,
    base_manifest: *const u8, base_manifest_len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out_transaction: *mut LanceCBuffer, out_manifest: *mut LanceCBuffer, out_rows: *mut u64,
) -> i32 {
    ffi(-1, || {
        if dataset_uri.is_null() || scope.is_null() || schema_fence.is_null() || fingerprint.is_null()
            || inputs.is_null() || owners.is_null() || out_transaction.is_null() || out_manifest.is_null()
            || out_rows.is_null() || count == 0 || count > MAX_WINNERS
            || owner_count < count || owner_count > count + MAX_WINNERS
            || metadata_budget == 0 || metadata_budget > MAX_METADATA || timestamp_ms == 0
            || schema_profile > 1 || (schema_profile == 1 && base_reference_len != 0) {
            return Err("Missing bounded original ordinary final input".into());
        }
        remaining_commit_time(deadline)?;
        let uri = unsafe { CStr::from_ptr(dataset_uri) }.to_str().map_err(|error| error.to_string())?;
        let provider = crate::modern_ordinary_file_ffi::ordinary_provider(uri)?;
        let url = url::Url::parse(uri).map_err(|error| error.to_string())?;
        let root = object_store::path::Path::parse(url.path().trim_start_matches('/'))
            .map_err(|error| error.to_string())?;
        if root.as_ref().is_empty() { return Err("Missing original Dataset root key".into()); }
        let scope = unsafe { std::slice::from_raw_parts(scope, 32) };
        let schema_fence: [u8; 32] = unsafe { std::slice::from_raw_parts(schema_fence, 32) }.try_into()
            .map_err(|_| "Missing original schema fence")?;
        let fingerprint = unsafe { CStr::from_ptr(fingerprint) }.to_str()
            .map_err(|error| error.to_string())?;
        if fingerprint.len() != 64 || !fingerprint.bytes().all(|byte| byte.is_ascii_digit()
            || (b'a'..=b'f').contains(&byte)) {
            return Err("Original publication fingerprint is malformed".into());
        }
        let fingerprint_bytes = (0..64).step_by(2).map(|i| u8::from_str_radix(&fingerprint[i..i+2], 16))
            .collect::<std::result::Result<Vec<_>, _>>().map_err(|error| error.to_string())?;
        let final_uuid = uuid_from_digest(&fingerprint_bytes)?;
        let original_base = if base_reference_len == 0 && base_manifest_len == 0 {
            None
        } else {
            if base_reference.is_null() || base_manifest.is_null() || base_reference_len == 0
                || base_reference_len > MAX_WIRE || base_manifest_len == 0
                || base_manifest_len as u64 > metadata_budget {
                return Err("Missing bounded original APPEND base".into());
            }
            let wire = unsafe { std::slice::from_raw_parts(base_reference, base_reference_len) };
            let reference = AcceptedSourceSnapshotRef::decode(wire).map_err(|error| error.to_string())?;
            if reference.encode_to_vec().as_slice() != wire || reference.dataset_uri != uri
                || reference.exact_revision_scope_sha256 != scope
                || exact_digest32(reference.physical_schema_sha256.as_ref())? != schema_fence {
                return Err("Original APPEND differs from its allocated accepted source".into());
            }
            let bytes = unsafe { std::slice::from_raw_parts(base_manifest, base_manifest_len) };
            Some((reference, bytes))
        };
        let inputs = unsafe { std::slice::from_raw_parts(inputs, count) };
        let mut wire_bytes = 0usize;
        let mut decoded = Vec::with_capacity(count);
        let mut keys = HashSet::new();
        let mut expected_owners = 0usize;
        let mut total_files = 0usize;
        for input in inputs {
            if input.data_count > MAX_WINNERS - total_files
                || (input.data_count == 0) != (input.rows == 0)
                || (input.data_count == 0) != input.data.is_null() {
                return Err("Original ordinary DATA roster exceeds its actual winner contract".into());
            }
            total_files += input.data_count;
            let original_data = if input.data_count == 0 { &[] } else {
                unsafe { std::slice::from_raw_parts(input.data, input.data_count) }
            };
            let mut data = Vec::with_capacity(input.data_count);
            for receipt in original_data {
                wire_bytes = wire_bytes.checked_add(receipt.len).ok_or("Ordinary DATA descriptor overflow")?;
                if wire_bytes > MAX_WIRE { return Err("Original ordinary descriptor exceeds its bound".into()); }
                let receipt = unsafe { decode_receipt(&root, scope, provider, receipt.bytes, receipt.len) }?;
                if !keys.insert(receipt.path.clone()) {
                    return Err("Original ordinary receipt cohort repeats a physical object".into());
                }
                data.push(receipt);
            }
            wire_bytes = wire_bytes.checked_add(input.transaction_len).ok_or("Ordinary transaction descriptor overflow")?;
            if wire_bytes > MAX_WIRE { return Err("Original ordinary descriptor exceeds its bound".into()); }
            let transaction = unsafe { decode_receipt(&root, scope, provider, input.transaction, input.transaction_len) }?;
            if !keys.insert(transaction.path.clone()) {
                return Err("Original ordinary receipt cohort repeats a physical object".into());
            }
            expected_owners += data.len() + 1;
            decoded.push((input, data, transaction));
        }
        if expected_owners != owner_count {
            return Err("Original ordinary receipt roles differ from their actual owners".into());
        }
        let slots = unsafe { std::slice::from_raw_parts_mut(owners, owner_count) };
        let mut contexts = HashSet::new();
        if slots.iter().any(|slot| slot.owner.is_null() || !contexts.insert(slot.owner) || slot.stat.is_none()
            || slot.read.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
            return Err("Original ordinary candidate requires complete joined owners".into());
        }
        let joined = Arc::new(JoinedReadTask::default());
        // Use the existing operation-owned SDK runtime. Joining the original
        // exact reads alone is not the whole command lifetime; dropping that
        // runtime also joins its remaining blocking SDK work before returning.
        let (frozen, rows) = complete_command(deadline, async {
            let result = async {
                let mut winners = Vec::with_capacity(count);
                let mut rows = 0u64;
                let mut owners = slots.iter_mut();
                for (input, data, transaction) in decoded {
                    rows = rows.checked_add(input.rows).ok_or("Original row total overflow")?;
                    let mut original_data = Vec::with_capacity(data.len());
                    for original in data {
                        original_data.push((open_original(&joined, &original, owners.next()
                            .ok_or("Missing original ordered DATA owner")?).await?, original.digest));
                    }
                    winners.push(OriginalInitialWinner {
                        data: original_data,
                        transaction: open_original(&joined, &transaction, owners.next()
                            .ok_or("Missing original TRANSACTION owner")?).await?,
                        transaction_sha256: transaction.digest,
                        expected_uuid: uuid_from_digest(&input.attempt_sha256)?,
                        rows: input.rows,
                    });
                }
                if owners.next().is_some() { return Err("Unconsumed original ordinary owner".into()); }
                let (prepared, rows) = if let Some((reference, bytes)) = original_base {
                    let base = read_original_ordinary_base(bytes, &reference).await.map_err(|error| error.to_string())?;
                    prepare_append_from_original_winners(&root, &base, exact_digest32(reference.manifest_sha256.as_ref())?,
                        bytes.len() as u64, &winners, schema_fence, fingerprint, final_uuid,
                        u128::from(timestamp_ms) * 1_000_000, metadata_budget).await.map_err(|error| error.to_string())?
                } else {
                    (prepare_initial_from_original_winners(&root, &winners, schema_fence, fingerprint,
                        final_uuid, u128::from(timestamp_ms) * 1_000_000, metadata_budget)
                        .await.map_err(|error| error.to_string())?, rows)
                };
                if schema_profile == 1 {
                    if rows != 0 {
                        return Err("Realtime event CREATE must have no original winner rows".into());
                    }
                    crate::realtime_event_memwal::require_event_lance_schema(&prepared.manifest.schema)
                        .map_err(|error| error.to_string())?;
                }
                let frozen = prepared.freeze_in_memory(metadata_budget).await.map_err(|error| error.to_string())?;
                Ok::<_, String>((frozen, rows))
            }.await;
            // Drain on both successful computation and a returned SDK error.
            // Failure remains the original non-success ABI outcome; it is not
            // a new externally observable join receipt.
            joined.close().await.map_err(|error| error.to_string())?;
            result
        })?;
        remaining_commit_time(deadline)?;
        unsafe {
            ptr::write(out_transaction, into_c_buffer(frozen.transaction_bytes));
            ptr::write(out_manifest, into_c_buffer(frozen.manifest_bytes));
            ptr::write(out_rows, rows);
        }
        Ok(0)
    })
}
