//! Private Native bridge for the already journaled event-table operation.
//! The Worker owns the exact staged bytes and current original execution fence.
use std::{ffi::c_char, io::Cursor, ptr, slice, sync::Arc};

use arrow_ipc::reader::StreamReader;
use arrow_schema::ffi::FFI_ArrowSchema;
use futures::TryStreamExt;
use prost::Message;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, LanceRealtimeMergedBase},
    storage::exact_object::{ExactObject, ExactReadOnlyStore},
    storage::joined_owner::{native_owner::{take_joined_source, LanceCJoinedReadOwner}, JoinedReadTask, JOINED_RANGE_BYTES},
    write::managed::PinnedBase,
    table::managed_reference, ffi::reader::{ffi, runtime},
    ffi::storage::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage},
    realtime::event_memwal::{event_table_schema, observe_admitted_event_store, observe_admitted_event_version,
        publish_admitted_events, OriginalFragmentExtent},
    storage::execution_context::StorageContext, write::write_identity::parse_required_string};

const MAX_REFERENCE_BYTES: usize = 1024 * 1024;
const MAX_EVENT_BYTES: usize = 64 * 1024 * 1024;

#[repr(C)]
pub struct LanceCRealtimeEventBase {
    accepted_base: *const u8,
    accepted_base_len: usize,
    merged: *const u8,
    merged_len: usize,
    owners: *mut LanceCJoinedReadOwner,
    owner_count: usize,
    read_bytes: u64,
}

#[repr(C)]
pub struct LanceCRealtimeEventOptions {
    base: *const LanceCRealtimeEventBase,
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

async fn consume_original(task: &Arc<JoinedReadTask>, slot: &mut LanceCJoinedReadOwner,
    original: managed_reference::OriginalManagedObject) -> Result<ExactObject, String> {
    let source = unsafe { take_joined_source(task.clone(), slot.take_slot(), original.path,
        original.version, original.bytes) }.map_err(|error| error.to_string())?;
    ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
}

// The v3 manifest and its sole data file are catalog receipts. Each owner is
// consumed once. Reopening the SDK cannot reset the physical I/O budget.
async unsafe fn pin_base(task: &Arc<JoinedReadTask>, base: &LanceCRealtimeEventBase,
    accepted: &AcceptedSourceSnapshotRef) -> Result<Option<PinnedBase>, String> {
    if accepted.version == 2 && base.merged.is_null() && base.merged_len == 0
        && base.owners.is_null() && base.owner_count == 0 && base.read_bytes == 0 {
        return Ok(None);
    }
    if accepted.version != 3 || base.merged.is_null() || base.merged_len == 0 || base.merged_len > 64 << 10
        || base.owners.is_null() || base.owner_count != 2 || base.read_bytes > 256 << 20 {
        return Err("Realtime publication requires the original merged base or an empty initialized base".into());
    }
    let wire = unsafe { slice::from_raw_parts(base.merged, base.merged_len) };
    let merged = LanceRealtimeMergedBase::decode(wire).map_err(|error| error.to_string())?;
    if merged.encode_to_vec() != wire {
        return Err("Noncanonical merged realtime source receipts".into());
    }
    let root = managed_reference::exact_managed_root(accepted)?;
    let scope = &accepted.exact_revision_scope_sha256;
    let receipt = merged.manifest.as_ref().ok_or("Missing original merged manifest")?;
    let manifest = managed_reference::original_managed_object(&root, scope, receipt)?;
    managed_reference::require_original_manifest(accepted, receipt, &manifest)?;
    let receipt = merged.data.as_ref().ok_or("Missing original merged data")?;
    let data = managed_reference::original_managed_object(&root, scope, receipt)?;
    if manifest.bytes > 8 << 20 || data.bytes == 0 || data.bytes > 64 << 20
        || data.bytes + manifest.bytes > base.read_bytes
        || !receipt.relative_path.strip_prefix("data/").is_some_and(|file|
            file.ends_with(".lance") && !file.contains('/')) {
        return Err("Original merged base differs from its file or read grant".into());
    }
    let slots = unsafe { slice::from_raw_parts_mut(base.owners, 2) };
    if slots[0].owner == slots[1].owner || slots.iter().any(|slot| slot.owner.is_null()
        || slot.read.is_none() || slot.stat.is_none() || slot.cancel.is_none() || slot.close.is_none()) {
        return Err("Missing distinct joined merged base readers".into());
    }
    let remaining = base.read_bytes - manifest.bytes - data.bytes;
    if remaining > JOINED_RANGE_BYTES as u64 { return Err("Merged base lookup exceeds its read grant".into()); }
    let digest = data.sha256;
    let manifest = consume_original(task, &mut slots[0], manifest).await?;
    let data = consume_original(task, &mut slots[1], data).await?;
    let mut bytes = Vec::with_capacity(manifest.size() as usize);
    for (object, expected) in [(&manifest, managed_reference::exact_digest32(accepted.manifest_sha256.as_ref())?),
                               (&data, digest)] {
        let mut chunks = object.stream_range(0..object.size(), 64 * 1024).await.map_err(|e| e.to_string())?;
        let mut hash = Sha256::new();
        while let Some(chunk) = chunks.try_next().await.map_err(|e| e.to_string())? {
            hash.update(&chunk);
            if object.location() == manifest.location() { bytes.extend_from_slice(&chunk); }
        }
        if <[u8; 32]>::from(hash.finalize()) != expected {
            return Err("Merged realtime base differs from its original digest".into());
        }
    }
    Ok(Some(PinnedBase { manifest: bytes.into(), data_path: data.location().clone(), data_bytes: data.size(),
        data: Arc::new(ExactReadOnlyStore::new(data, remaining)) }))
}

unsafe fn with_base<T, F, Fut>(storage: *const LanceCStorage, base: *const LanceCRealtimeEventBase,
    operation: F) -> Result<T, String>
where
    F: FnOnce(StorageContext, AcceptedSourceSnapshotRef, Option<PinnedBase>) -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let base = unsafe { base.as_ref() }.ok_or("Missing original event base")?;
    let (context, accepted) = reference(storage, base.accepted_base, base.accepted_base_len)?;
    context.require_source_revision_scope(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256)?;
    let joined = Arc::new(JoinedReadTask::default());
    runtime()?.block_on(async {
        let result = match unsafe { pin_base(&joined, base, &accepted).await } {
            Ok(pinned) => operation(context, accepted, pinned).await,
            Err(error) => Err(error),
        };
        joined.close().await.map_err(|error| error.to_string())?;
        result
    })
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
        let digest = crate::schema::physical_schema_identity::try_fingerprint(&schema)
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
    base: *const LanceCRealtimeEventBase, output: *mut LanceCBuffer) -> i32 {
    ffi(-1, || {
        if output.is_null() { return Err("Missing realtime event observation output".into()); }
        unsafe { ptr::write(output, LanceCBuffer::empty()); }
        let directory = unsafe { with_base(storage, base, |context, accepted, pinned| async move {
            observe_admitted_event_store(&context, &accepted, pinned.as_ref()).await
        }) }?;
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
        let facts = unsafe { with_base(storage, options.base, |context, accepted, pinned| async move {
            match (options.retained_shard_version, options.retained_writer_epoch) {
                (0, 0) => publish_admitted_events(&context, &accepted, pinned.as_ref(), &directory,
                    shard, batch, extent, memory_bytes, options.deadline_epoch_ms).await,
                (version, epoch) if version > 0 && epoch > 0 => observe_admitted_event_version(
                    &context, &accepted, pinned.as_ref(), &directory, shard, batch, extent,
                    memory_bytes, version, epoch).await,
                _ => Err("Retained event observation requires both original shard version and epoch".into()),
            }
        }) }?;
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

#[cfg(test)]
pub(crate) async fn verify_merged_readers(mut accepted: AcceptedSourceSnapshotRef,
    id: String, manifest: &[u8], relative: &str, data: &[u8]) {
    use crate::canonical::pangrova::protocol::v2::exact_object_revision_ref::Provider;
    use crate::ffi::realtime_initialization::tests::{owners, receipt};
    use object_store::ObjectStoreExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    accepted.version = 3;
    accepted.manifest_relative_path = format!("_pangrova/prepared/{id}.manifest");
    accepted.membership_id = id;
    accepted.size_bytes = manifest.len() as u64;
    let original = receipt(Provider::S3, &accepted.manifest_relative_path, manifest);
    accepted.manifest_sha256 = original.content_sha256.clone();
    let merged = LanceRealtimeMergedBase {
        manifest: Some(original), data: Some(receipt(Provider::S3, relative, data)),
    };
    for changed in [false, true] {
        let mut selected = merged.clone();
        if changed {
            selected.data.as_mut().unwrap().revision.as_mut().unwrap().version_id = "replacement".into();
        }
        let wire = selected.encode_to_vec();
        let closed = Arc::new(AtomicUsize::new(0));
        let mut slots = owners(&[manifest, data], &closed);
        let mut base = LanceCRealtimeEventBase {
            accepted_base: ptr::null(), accepted_base_len: 0, merged: wire.as_ptr(), merged_len: wire.len(),
            owners: slots.as_mut_ptr(), owner_count: slots.len(), read_bytes: (manifest.len() + data.len() + 2) as u64,
        };
        let joined = Arc::new(JoinedReadTask::default());
        let mut empty = accepted.clone();
        empty.version = 2;
        assert!(unsafe { pin_base(&joined, &base, &empty).await }.is_err());
        base.read_bytes -= 3;
        assert!(unsafe { pin_base(&joined, &base, &accepted).await }.is_err());
        base.read_bytes += 3;
        let result = unsafe { pin_base(&joined, &base, &accepted).await };
        if changed {
            assert!(result.is_err());
        } else {
            let pin = result.as_ref().unwrap().as_ref().unwrap();
            assert_eq!(pin.manifest.as_ref(), manifest);
            for _ in 0..2 {
                assert_eq!(pin.data.get_range(&pin.data_path, 0..1).await.unwrap().as_ref(), &data[..1]);
            }
            assert!(pin.data.get_range(&pin.data_path, 0..1).await.is_err());
        }
        joined.close().await.unwrap();
        drop(result);
        assert_eq!(closed.load(Ordering::Relaxed), 2);
    }
}
