//! Private Native bridge for the already journaled event-table operation.
//! The Worker owns the exact staged bytes and current original execution fence.
use std::{ffi::c_char, io::Cursor, ptr, slice};

use arrow_ipc::reader::StreamReader;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef,
    managed_reference, modern_read_ffi::{ffi, runtime},
    modern_storage_ffi::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage},
    realtime_event_memwal::{event_table_schema, observe_admitted_event_store, observe_admitted_event_version,
        publish_admitted_events, OriginalFragmentExtent},
    storage::StorageContext, write_identity::parse_required_string};

const MAX_REFERENCE_BYTES: usize = 1024 * 1024;
const MAX_EVENT_BYTES: usize = 64 * 1024 * 1024;

#[repr(C)]
pub struct LanceCRealtimeEventOptions {
    accepted_base: *const u8,
    accepted_base_len: usize,
    event_store_incarnation: *const c_char,
    shard: [u8; 16],
    fragment_sha256: [u8; 32],
    native_memory_bytes: u64,
    expected_rows: u64,
    first_offset: i64,
    last_offset_exclusive: i64,
    retained_shard_version: u64,
    retained_writer_epoch: u64,
    deadline_epoch_ms: u64,
}

#[repr(C)]
pub struct LanceCRealtimeEventReceipt {
    base_version: u64,
    shard_version: u64,
    writer_epoch: u64,
    matched_rows: u64,
    inserted_rows: u64,
    fragment_sha256: [u8; 32],
}

fn reference(storage: *const LanceCStorage, bytes: *const u8, length: usize)
        -> Result<(StorageContext, AcceptedSourceSnapshotRef), String> {
    if bytes.is_null() || length == 0 || length > MAX_REFERENCE_BYTES {
        return Err("Realtime events require the bounded original accepted base".into());
    }
    let bytes = unsafe { slice::from_raw_parts(bytes, length) };
    let reference = AcceptedSourceSnapshotRef::decode(bytes).map_err(|error| error.to_string())?;
    if reference.encode_to_vec() != bytes {
        return Err("Realtime event accepted base is not canonical".into());
    }
    managed_reference::validate(&reference, &reference.dataset_uri, reference.version)?;
    let context = scoped_storage(storage, &reference.dataset_uri, Some(&reference.tenant_id))?;
    context.require_binding(reference.catalog.as_ref().ok_or("No original catalog")?, &reference.tenant_id)?;
    Ok((context, reference))
}

/// Returns the official exact event-table schema and its existing V1 shape
/// digest; the caller owns and releases the transferred Arrow schema on success.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_realtime_event_table_schema(input: *const FFI_ArrowSchema,
    output: *mut FFI_ArrowSchema, output_sha256: *mut u8, output_len: usize) -> i32 {
    ffi(-1, || {
        if input.is_null() || output.is_null() || output_sha256.is_null() || output_len != 32 {
            return Err("Realtime CREATE schema requires complete original output slots".into());
        }
        let input = arrow_schema::Schema::try_from(unsafe { &*input }).map_err(|error| error.to_string())?;
        let schema = event_table_schema(&input).map_err(|error| error.to_string())?;
        let digest = crate::physical_schema_identity::try_fingerprint(&schema)
            .map_err(|error| error.to_string())?;
        let exported = FFI_ArrowSchema::try_from(&schema).map_err(|error| error.to_string())?;
        unsafe {
            output.write(exported);
            ptr::copy_nonoverlapping(digest.as_ptr(), output_sha256, digest.len());
        }
        Ok(0)
    })
}

/// Observes the exact original accepted schema and official MemWAL incarnation.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_realtime_event_store_observe(storage: *const LanceCStorage,
    accepted: *const u8, accepted_len: usize, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        if output.is_null() { return Err("Missing realtime event observation output".into()); }
        unsafe { ptr::write(output, LanceCBuffer::empty()); }
        let (context, accepted) = reference(storage, accepted, accepted_len)?;
        let directory = runtime()?.block_on(observe_admitted_event_store(&context, &accepted))?;
        unsafe { ptr::write(output, into_c_buffer(directory.into_bytes())); }
        Ok(0)
    })
}

/// Synchronously publishes one exact original partition-local staged IPC batch,
/// or independently reopens the already terminal exact historical version without a writer.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_realtime_events_publish(storage: *const LanceCStorage,
    options: *const LanceCRealtimeEventOptions, ipc: *const u8, ipc_len: usize,
    output: *mut LanceCRealtimeEventReceipt) -> i32 {
    ffi(-1, || {
        let options = unsafe { options.as_ref() }.ok_or("Missing original event publication options")?;
        managed_reference::remaining_commit_time(options.deadline_epoch_ms)?;
        let memory_bytes = usize::try_from(options.native_memory_bytes).map_err(|error| error.to_string())?;
        if output.is_null() || ipc.is_null() || ipc_len == 0 || ipc_len > memory_bytes
            || memory_bytes == 0 || memory_bytes > MAX_EVENT_BYTES {
            return Err("Realtime event publication exceeds its original bounded Native grant".into());
        }
        let (context, accepted) = reference(storage, options.accepted_base, options.accepted_base_len)?;
        let directory = parse_required_string(options.event_store_incarnation, "event_store_incarnation", 1024)?;
        let ipc = unsafe { slice::from_raw_parts(ipc, ipc_len) };
        let actual_sha256: [u8; 32] = Sha256::digest(ipc).into();
        if actual_sha256 != options.fragment_sha256 {
            return Err("Realtime event staged bytes differ from the original journaled fragment".into());
        }
        let mut reader = StreamReader::try_new(Cursor::new(ipc), None).map_err(|error| error.to_string())?;
        let batch = reader.next().transpose().map_err(|error| error.to_string())?
            .ok_or("Realtime event staged fragment has no Arrow batch")?;
        if batch.num_rows() == 0 || batch.get_array_memory_size() > memory_bytes || reader.next().is_some() {
            return Err("Realtime event staged fragment must contain one complete bounded event batch".into());
        }
        let extent = OriginalFragmentExtent {
            rows: usize::try_from(options.expected_rows).map_err(|error| error.to_string())?,
            first_offset: options.first_offset,
            last_offset_exclusive: options.last_offset_exclusive,
        };
        let shard = Uuid::from_bytes(options.shard);
        let facts = match (options.retained_shard_version, options.retained_writer_epoch) {
            (0, 0) => runtime()?.block_on(publish_admitted_events(&context, &accepted, &directory,
                shard, batch, extent, memory_bytes, options.deadline_epoch_ms))?,
            (version, epoch) if version > 0 && epoch > 0 => runtime()?.block_on(observe_admitted_event_version(
                &context, &accepted, &directory, shard, batch, extent, memory_bytes, version, epoch))?,
            _ => return Err("Retained event observation requires both original shard version and epoch".into()),
        };
        managed_reference::remaining_commit_time(options.deadline_epoch_ms)?;
        let receipt = LanceCRealtimeEventReceipt {
            base_version: facts.base_version,
            shard_version: facts.shard_version,
            writer_epoch: facts.writer_epoch,
            matched_rows: u64::try_from(facts.matched_rows).map_err(|error| error.to_string())?,
            inserted_rows: u64::try_from(facts.inserted_rows).map_err(|error| error.to_string())?,
            fragment_sha256: actual_sha256,
        };
        unsafe { output.write(receipt); }
        Ok(0)
    })
}
