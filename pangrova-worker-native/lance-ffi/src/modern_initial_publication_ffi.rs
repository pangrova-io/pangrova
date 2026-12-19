//! Private original ordinary publication SDK producer. The actual Native host owns
//! every joined V4 read, original invocation, resource grant and credentials.
//! This command generates only bounded immutable candidate bytes, never PUTs
//! or publishes a table.
use std::{collections::HashSet, ffi::{c_char, CStr}, ptr, sync::Arc};
use prost::Message;
use crate::{
    canonical::pangrova::protocol::v2::{
        AcceptedSourceSnapshotRef, LanceDatasetSchemaProfile, LanceWriteOperation,
        LanceReadObjectReceipt, exact_object_revision_ref::Provider,
    },
    joined_owner::{complete_command, native_owner::{open_original_ordinary, LanceCJoinedReadOwner}, JoinedReadTask},
    managed_reference::{exact_digest32, ordinary_replacement_profile, remaining_commit_time,
        original_ordinary_object, OriginalOrdinaryObject},
    modern_read_ffi::ffi,
    modern_snapshot_change::{ordinary_row_update::{self, Mutation}, OriginalInitialWinner, prepare_initial_with_frozen_stage_rows,
        prepare_existing_with_frozen_stage_rows, read_ordinary_write_base},
    frozen_stage_rows::{FrozenStageRowExpectation, FrozenStageRows},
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

unsafe fn decode_receipt(root: &object_store::path::Path, scope: &[u8], provider: Provider,
        bytes: *const u8, len: usize) -> Result<OriginalOrdinaryObject> {
    if bytes.is_null() || len == 0 || len > MAX_WIRE { return Err("Missing bounded original receipt".into()); }
    let wire = unsafe { std::slice::from_raw_parts(bytes, len) };
    let receipt = LanceReadObjectReceipt::decode(wire).map_err(|error| error.to_string())?;
    if receipt.encode_to_vec().as_slice() != wire {
        return Err("Noncanonical original ordinary receipt".into());
    }
    original_ordinary_object(root, scope, provider, &receipt)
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
    schema_profile: u32, operation: u32,
    inputs: *const LanceCOrdinaryInitialInput, count: usize,
    base_reference: *const u8, base_reference_len: usize,
    base_manifest: *const u8, base_manifest_len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out_transaction: *mut LanceCBuffer, out_manifest: *mut LanceCBuffer, out_rows: *mut u64,
) -> i32 {
    ffi(-1, || unsafe {
        ordinary_initial_prepare_impl(dataset_uri, scope, schema_fence, fingerprint,
            timestamp_ms, deadline, metadata_budget, schema_profile, operation, inputs, count,
            base_reference, base_reference_len, base_manifest, base_manifest_len, owners, owner_count,
            out_transaction, out_manifest, out_rows, None, ptr::null_mut(), None)
    })
}

#[repr(C)]
pub(crate) struct LanceCOrdinaryMutationRows {
    ids: *const u64,
    count: usize,
}

// A separate entry point keeps a missing mapping distinguishable from
// an explicitly zero-row update. Input slices are borrowed until join.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_ordinary_mutation_prepare(
    dataset_uri: *const c_char, scope: *const u8, schema_fence: *const u8,
    fingerprint: *const c_char, timestamp_ms: u64, deadline: u64, metadata_budget: u64,
    schema_profile: u32, operation: u32,
    inputs: *const LanceCOrdinaryInitialInput, count: usize,
    base_reference: *const u8, base_reference_len: usize,
    base_manifest: *const u8, base_manifest_len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out_transaction: *mut LanceCBuffer, out_manifest: *mut LanceCBuffer, out_rows: *mut u64,
    updates: *const LanceCOrdinaryMutationRows, out_removed_paths: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || unsafe {
        if updates.is_null() || out_removed_paths.is_null() || count == 0 || count > MAX_WINNERS {
            return Err("Missing bounded mutation row mapping".into());
        }
        let mut remaining = ordinary_row_update::MAX_CHANGED_ROWS;
        let mut ids = Vec::with_capacity(count);
        for update in std::slice::from_raw_parts(updates, count) {
            if update.count > remaining || update.ids.is_null() != (update.count == 0) {
                return Err("Invalid bounded mutation row mapping".into());
            }
            remaining -= update.count;
            ids.push(if update.count == 0 { &[][..] } else {
                std::slice::from_raw_parts(update.ids, update.count)
            });
        }
        ordinary_initial_prepare_impl(dataset_uri, scope, schema_fence, fingerprint,
            timestamp_ms, deadline, metadata_budget, schema_profile, operation, inputs, count,
            base_reference, base_reference_len, base_manifest, base_manifest_len, owners, owner_count,
            out_transaction, out_manifest, out_rows, None, ptr::null_mut(), Some((&ids, out_removed_paths)))
    })
}

// Additive original writer entry. The legacy ABI never accepts an inferred FILE proof.
#[no_mangle]
pub(crate) unsafe extern "C" fn lance_ffi_stage_ordinary_initial_prepare(
    dataset_uri: *const c_char, scope: *const u8, schema_fence: *const u8,
    fingerprint: *const c_char, timestamp_ms: u64, deadline: u64, metadata_budget: u64,
    schema_profile: u32, operation: u32,
    inputs: *const LanceCOrdinaryInitialInput, count: usize,
    base_reference: *const u8, base_reference_len: usize,
    base_manifest: *const u8, base_manifest_len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out_transaction: *mut LanceCBuffer, out_manifest: *mut LanceCBuffer, out_rows: *mut u64,
    frozen_column: *const c_char, frozen_projection_sha256: *const u8, frozen_rows: u64,
    out_observed_projection_sha256: *mut u8,
) -> i32 {
    ffi(-1, || {
        if frozen_column.is_null() || frozen_projection_sha256.is_null() || out_observed_projection_sha256.is_null() {
            return Err("Frozen Stage FILE column and projection witness are required".into());
        }
        let column = unsafe { CStr::from_ptr(frozen_column) }.to_str().map_err(|e| e.to_string())?;
        if column.is_empty() || column.len() > 256 {
            return Err("Invalid original Stage FILE column".into());
        }
        let expected_sha256 = unsafe { std::slice::from_raw_parts(frozen_projection_sha256, 32) }
            .try_into().map_err(|_| "Invalid original Stage projection digest")?;
        let expectation = FrozenStageRowExpectation {
            column,
            expected_sha256,
            rows: FrozenStageRows::new(frozen_rows).map_err(|error| error.to_string())?,
        };
        unsafe {
            ordinary_initial_prepare_impl(dataset_uri, scope, schema_fence, fingerprint,
                timestamp_ms, deadline, metadata_budget, schema_profile, operation, inputs, count,
                base_reference, base_reference_len, base_manifest, base_manifest_len, owners, owner_count,
                out_transaction, out_manifest, out_rows, Some(expectation), out_observed_projection_sha256, None)
        }
    })
}

unsafe fn ordinary_initial_prepare_impl(
    dataset_uri: *const c_char, scope: *const u8, schema_fence: *const u8,
    fingerprint: *const c_char, timestamp_ms: u64, deadline: u64, metadata_budget: u64,
    schema_profile: u32, operation: u32,
    inputs: *const LanceCOrdinaryInitialInput, count: usize,
    base_reference: *const u8, base_reference_len: usize,
    base_manifest: *const u8, base_manifest_len: usize,
    owners: *mut LanceCJoinedReadOwner, owner_count: usize,
    out_transaction: *mut LanceCBuffer, out_manifest: *mut LanceCBuffer, out_rows: *mut u64,
    mut frozen_rows: Option<FrozenStageRowExpectation<'_>>,
    out_observed_projection_sha256: *mut u8,
    mutation: Option<(&[&[u64]], *mut LanceCBuffer)>,
) -> Result<i32> {
    let profile = LanceDatasetSchemaProfile::try_from(schema_profile as i32)
        .map_err(|_| "Unknown original ordinary schema profile")?;
    if dataset_uri.is_null() || scope.is_null() || schema_fence.is_null() || fingerprint.is_null()
        || inputs.is_null() || owners.is_null() || out_transaction.is_null() || out_manifest.is_null()
        || out_rows.is_null() || count == 0 || count > MAX_WINNERS
        || owner_count < count || owner_count > count + MAX_WINNERS
        || metadata_budget == 0 || metadata_budget > MAX_METADATA || timestamp_ms == 0
        || (profile == LanceDatasetSchemaProfile::RealtimeEvent && base_reference_len != 0) {
        return Err("Missing bounded original ordinary final input".into());
    }
    remaining_commit_time(deadline)?;
    let uri = unsafe { CStr::from_ptr(dataset_uri) }.to_str().map_err(|error| error.to_string())?;
    let provider = crate::managed_reference::ordinary_provider(uri)?;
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
    let operation = LanceWriteOperation::try_from(operation as i32)
        .map_err(|_| "Unknown ordinary operation")?;
    let mapping = match (operation, original_base.is_some(), mutation) {
        (LanceWriteOperation::Create, false, None) | (LanceWriteOperation::Append, true, None) => None,
        (LanceWriteOperation::Overwrite, true, None)
            if ordinary_replacement_profile(provider, profile as i32) => None,
        (LanceWriteOperation::Update | LanceWriteOperation::Merge, true, Some((ids, _)))
            if provider == Provider::S3 && ordinary_replacement_profile(provider, profile as i32)
                && frozen_rows.is_none() => {
                let mode = if operation == LanceWriteOperation::Update { Mutation::Update } else { Mutation::Merge };
                Some((mode, ids))
            }
        _ => return Err("Original ordinary operation differs from its accepted source".into()),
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
    let (frozen, rows, observed_projection, removed) = complete_command(deadline, async {
        let result = async {
            let mut winners = Vec::with_capacity(count);
            let mut rows = 0u64;
            let mut owners = slots.iter_mut();
            for (input, data, transaction) in decoded {
                rows = rows.checked_add(input.rows).ok_or("Original row total overflow")?;
                let mut original_data = Vec::with_capacity(data.len());
                for original in data {
                    original_data.push((open_original_ordinary(&joined, &original, owners.next()
                        .ok_or("Missing original ordered DATA owner")?).await?, original.digest));
                }
                winners.push(OriginalInitialWinner {
                    data: original_data,
                    transaction: open_original_ordinary(&joined, &transaction, owners.next()
                        .ok_or("Missing original TRANSACTION owner")?).await?,
                    transaction_sha256: transaction.digest,
                    expected_uuid: uuid_from_digest(&input.attempt_sha256)?,
                    rows: input.rows,
                });
            }
            if owners.next().is_some() { return Err("Unconsumed original ordinary owner".into()); }
            let mut removed = Vec::new();
            let (prepared, rows) = if let Some((reference, bytes)) = original_base {
                let (base, retirement) = read_ordinary_write_base(bytes, &reference, mapping.is_some())
                    .await.map_err(|error| error.to_string())?;
                let digest = exact_digest32(reference.manifest_sha256.as_ref())?;
                let timestamp = u128::from(timestamp_ms) * 1_000_000;
                if let Some((mode, ids)) = mapping {
                    let mut result = ordinary_row_update::prepare_from_winners(mode, &root, &base, digest,
                        bytes.len() as u64, &winners, ids, schema_fence, fingerprint, final_uuid, timestamp,
                        metadata_budget).await.map_err(|error| error.to_string())?;
                    if let Some(index) = retirement {
                        index.attach(&mut result.0, metadata_budget).map_err(|error| error.to_string())?;
                    }
                    removed = ordinary_row_update::removed_data_paths(&base, &result.0)
                        .map_err(|error| error.to_string())?;
                    if removed.len() > MAX_WIRE { return Err("Oversized retired DATA paths".into()); }
                    result
                } else {
                    prepare_existing_with_frozen_stage_rows(operation, &root, &base, digest, bytes.len() as u64,
                        &winners, schema_fence, fingerprint, final_uuid, timestamp, metadata_budget,
                        frozen_rows.as_mut()).await.map_err(|error| error.to_string())?
                }
            } else {
                (prepare_initial_with_frozen_stage_rows(&root, &winners, schema_fence, fingerprint,
                    final_uuid, u128::from(timestamp_ms) * 1_000_000, metadata_budget, frozen_rows.as_mut())
                    .await.map_err(|error| error.to_string())?, rows)
            };
            let observed_projection = frozen_rows.map(FrozenStageRowExpectation::require_match)
                .transpose().map_err(|error| error.to_string())?;
            match profile {
                LanceDatasetSchemaProfile::Standard => {}
                LanceDatasetSchemaProfile::RealtimeEvent => {
                    if rows != 0 {
                        return Err("Realtime event CREATE must have no original winner rows".into());
                    }
                    crate::realtime_event_memwal::require_event_lance_schema(&prepared.manifest.schema)
                        .map_err(|error| error.to_string())?;
                }
                LanceDatasetSchemaProfile::OrdinaryVector => {
                    // Every winner already matches the allocated physical schema digest.
                    // Also require the promised vector in the final SDK manifest.
                    use arrow_schema::{DataType, Schema};
                    let schema = Schema::from(&prepared.manifest.schema);
                    if !schema.fields().iter().any(|field| matches!(field.data_type(),
                        DataType::FixedSizeList(item, dimension) if *dimension > 0
                            && matches!(item.data_type(), DataType::Float32 | DataType::Float64))) {
                        return Err("Original VECTOR manifest lacks a fixed-size floating list".into());
                    }
                }
            }
            let frozen = prepared.freeze_in_memory(metadata_budget).await.map_err(|error| error.to_string())?;
            Ok::<_, String>((frozen, rows, observed_projection, removed))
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
        if let Some((_, output)) = mutation {
            ptr::write(output, into_c_buffer(removed));
        }
        if let Some(digest) = observed_projection {
            ptr::copy_nonoverlapping(digest.as_ptr(), out_observed_projection_sha256, digest.len());
        }
    }
    Ok(0)
}
