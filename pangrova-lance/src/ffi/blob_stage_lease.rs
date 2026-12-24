//! Internal native data plane API for an already issued, locally bounded
//! managed Blob stage. No bucket access, publication or global handle table.
use std::{ffi::c_char, path::Path, ptr, slice, sync::Arc};

use arrow_array::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use arrow_schema::ffi::FFI_ArrowSchema;
use uuid::Uuid;
use prost::Message;

use crate::{
    blob::stage_lease::{LanceCBlobStage, TRANSFER_WINDOW},
    blob::extent_stage::{CreateExtentAuthority,LegacyExtentPrior},
    canonical::pangrova::protocol::v2::{CatalogExecutionBinding,LanceBlobStageInputRequest,LanceBlobAppendBase, LanceBlobExtentSuccessorWitness, OriginalArrowRetainedMediaInput},
    blob::managed_write::{prepare_managed_blob_append, prepare_managed_blob_append_resolved, prepare_managed_blob_create,
        managed_blob_input_schema, PreparedManagedBlob, prepare_managed_blob_extent_create,prepare_managed_blob_extent_migration,prepare_managed_blob_extent_successor,prepare_managed_blob_extent_successor_resolved},
    ffi::blob::{reopen_blob_append_parent, reopen_oss_blob_append_parent, reopen_s3_extent_parent,reopen_oss_extent_parent,retained_extent_roster,resolve_retained_append_input, resolve_oss_retained_append_input},
    blob::retained_source::{digest32,joined_source},
    ffi::storage::{LanceCStorage,LanceCBuffer,into_c_buffer},
    storage::joined_owner::{JoinedReadTask, native_owner::LanceCJoinedReadOwner},
    table::managed_reference::remaining_commit_time,
    ffi::reader::{ffi, runtime},
    write::write_identity::{hex_digest, parse_required_string},
};

#[repr(C)]
pub struct LanceCBlobStageOptions {
    spill_directory: *const c_char,
    intent_sha256: [u8; 32],
    transaction_uuid: [u8; 16],
    timestamp_nanos: u64,
    input_bytes: u64,
    stage_bytes: u64,
    metadata_bytes: u64,
}

#[repr(C)]
pub struct LanceCBlobStageInfo {
    inventory_sha256: [u8; 32],
    physical_schema_sha256: [u8; 32],
    semantic_schema_sha256: [u8; 32],
    blob_field_count: u32,
    member_count: u32,
    total_bytes: u64,
    version: u64,
    row_count: u64,
}

#[repr(C)]
pub struct LanceCBlobStageMember {
    path: *const u8,
    path_len: usize,
    role: u32,
    size: u64,
    sha256: [u8; 32],
}

/// Borrow the ordinary Native input schema; transfer one official logical
/// input schema and its exact target manifest digest on success only.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_managed_blob_fields_input_schema(
    input: *const FFI_ArrowSchema, columns: *const *const c_char, column_count: usize,
    out_logical: *mut FFI_ArrowSchema, out_sha256: *mut u8, out_len: usize,
) -> i32 {
    ffi(-1, || {
        if input.is_null() || out_logical.is_null() || out_sha256.is_null() || out_len != 32 {
            return Err("Managed Blob schema observation requires complete output slots".into());
        }
        if columns.is_null() || column_count == 0 || column_count > 4096 {
            return Err("Managed Blob observation requires bounded explicit input fields".into());
        }
        let columns = unsafe { slice::from_raw_parts(columns, column_count) }.iter()
            .map(|column| parse_required_string(*column, "managed_blob_columns", 1024))
            .collect::<Result<Vec<_>, _>>()?;
        let ordinary = arrow_schema::Schema::try_from(unsafe { &*input }).map_err(|e| e.to_string())?;
        let (logical, digest) = managed_blob_input_schema(&ordinary, &columns).map_err(|e| e.to_string())?;
        let exported = FFI_ArrowSchema::try_from(&logical).map_err(|e| e.to_string())?;
        unsafe {
            out_logical.write(exported);
            ptr::copy_nonoverlapping(digest.as_ptr(), out_sha256, digest.len());
        }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_create(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    ffi(ptr::null_mut(), || {
        if stream.is_null() { return Err("Missing managed Blob Arrow stream".into()); }
        // Move the stream even if options are invalid. Arrow clears its release
        // callback in the original slot; all later exits drop the local owner.
        let moved = unsafe { FFI_ArrowArrayStream::from_raw(stream) };
        let options = unsafe { options.as_ref() }.ok_or("Missing managed Blob stage options")?;
        if info.is_null() { return Err("Missing managed Blob stage result".into()); }
        let directory = parse_required_string(options.spill_directory, "spill_directory", 4096)?;
        let input = ArrowArrayStreamReader::try_new(moved).map_err(|e| e.to_string())?;
        let runtime = runtime()?;
        let prepared = runtime.block_on(prepare_managed_blob_create(
            Path::new(&directory), Box::new(input),
            usize::try_from(options.input_bytes).map_err(|e| e.to_string())?,
            options.stage_bytes, options.metadata_bytes, &hex_digest(&options.intent_sha256),
            Uuid::from_bytes(options.transaction_uuid), u128::from(options.timestamp_nanos),
        )).map_err(|e| e.to_string())?;
        stage_result(runtime, prepared, info)
    })
}

/// Additive direct P2 CREATE on the original already-issued owner. No parent or provider read.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_create_extent(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,
    request:*const u8,request_len:usize,catalog:*const u8,catalog_len:usize,
    dataset_uri:*const c_char,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage {
    ffi(ptr::null_mut(),||{
        if stream.is_null(){return Err("Missing managed Blob Arrow stream".into())}
        let moved=unsafe{FFI_ArrowArrayStream::from_raw(stream)};
        let options=unsafe{options.as_ref()}.ok_or("Missing managed Blob stage options")?;
        if info.is_null()||request.is_null()||request_len==0||request_len>16*1024*1024
            ||catalog.is_null()||catalog_len==0||catalog_len>64*1024{
            return Err("Missing bounded original extent CREATE input".into())
        }
        let raw=unsafe{slice::from_raw_parts(request,request_len)};
        let input=LanceBlobStageInputRequest::decode(raw).map_err(|e|e.to_string())?;
        let catalog_raw=unsafe{slice::from_raw_parts(catalog,catalog_len)};
        let catalog=CatalogExecutionBinding::decode(catalog_raw).map_err(|e|e.to_string())?;
        let allocation=input.allocation.as_ref().ok_or("Missing original extent CREATE allocation")?;
        let reservation=input.create_reservation.as_ref().ok_or("Missing original extent CREATE reservation")?;
        if input.encode_to_vec()!=raw||catalog.encode_to_vec()!=catalog_raw||input.closure_profile!=2
            ||input.append_base.is_some()||allocation.retained_media.is_some()||allocation.retained_file.is_some()
            ||input.publication_intent_sha256!=options.intent_sha256||input.transaction_uuid!=options.transaction_uuid
            ||input.timestamp_nanos!=options.timestamp_nanos||input.stage_bytes!=options.stage_bytes
            ||input.metadata_bytes!=options.metadata_bytes||allocation.maximum_total_bytes!=options.input_bytes
            ||input.rows==0||input.rows>4096||input.rows>allocation.maximum_rows
            ||input.winners.is_empty()||input.winners.len()>allocation.maximum_objects as usize
            ||input.input_object_bytes==0||input.input_object_bytes>allocation.maximum_total_bytes {
            return Err("Original extent CREATE differs from its exact elected input".into())
        }
        let schema=digest32(allocation.dataset_schema_fence_sha256.as_ref())?;
        let uri=parse_required_string(dataset_uri,"dataset_uri",4096)?;
        let authority=CreateExtentAuthority::new(&catalog,&reservation.tenant_id,&uri,
            &reservation.exact_revision_scope_sha256,reservation,schema,options.intent_sha256)?;
        let directory=parse_required_string(options.spill_directory,"spill_directory",4096)?;
        let reader=ArrowArrayStreamReader::try_new(moved).map_err(|e|e.to_string())?;
        let runtime=runtime()?;
        let prepared=runtime.block_on(prepare_managed_blob_extent_create(Path::new(&directory),Box::new(reader),
            usize::try_from(options.input_bytes).map_err(|e|e.to_string())?,options.stage_bytes,options.metadata_bytes,
            &hex_digest(&options.intent_sha256),Uuid::from_bytes(options.transaction_uuid),u128::from(options.timestamp_nanos)))
            .map_err(|e|e.to_string())?;
        if prepared.manifest.version!=1||prepared.manifest.next_row_id!=input.rows{
            return Err("Original extent CREATE differs from its exact elected row closure".into())
        }
        stage_result_value(LanceCBlobStage::new_extent_create(runtime,prepared,authority,options.intent_sha256,
            options.transaction_uuid,options.timestamp_nanos,options.metadata_bytes)?,info)
    })
}

/// Same supplied original stage owner, now rooted in the exact retained
/// parent of an APPEND. It neither discovers latest nor commits any provider.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    storage: *const LanceCStorage, base: *const u8, base_len: usize, deadline: u64,
    info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    unsafe { blob_stage_append(stream, options, storage, base, base_len, ptr::null(), 0, false, false, deadline, info) }
}

/// Additive original retained-media owner. The prior APPEND ABI continues
/// to receive only its original accepted parent; this route additionally
/// receives the typed selection frozen in the original V156 allocation.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_retained(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    storage: *const LanceCStorage, base: *const u8, base_len: usize,
    media: *const u8, media_len: usize, deadline: u64, info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    unsafe { blob_stage_append(stream, options, storage, base, base_len, media, media_len, true, false, deadline, info) }
}

/// The same original S3 APPEND and provider readers, explicitly electing the
/// bounded first legacy conversion only. No new provider or catalog owner.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_extent_migration(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,
    storage:*const LanceCStorage,base:*const u8,base_len:usize,deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    unsafe{blob_stage_append(stream,options,storage,base,base_len,ptr::null(),0,false,true,deadline,info)}
}

unsafe fn blob_stage_append(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    storage: *const LanceCStorage, base: *const u8, base_len: usize,
    media: *const u8, media_len: usize, require_media: bool, extent: bool, deadline: u64, info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    ffi(ptr::null_mut(), || {
        if stream.is_null() { return Err("Missing managed Blob Arrow stream".into()); }
        let moved = unsafe { FFI_ArrowArrayStream::from_raw(stream) };
        let options = unsafe { options.as_ref() }.ok_or("Missing managed Blob stage options")?;
        let storage = unsafe { storage.as_ref() }.ok_or("Missing original Blob parent storage")?.context();
        if info.is_null() || base.is_null() || base_len == 0 || base_len > 16 * 1024 * 1024 {
            return Err("Missing bounded exact original Blob APPEND parent".into());
        }
        remaining_commit_time(deadline)?;
        let raw_base=unsafe{slice::from_raw_parts(base,base_len)};
        let mut base = LanceBlobAppendBase::decode(raw_base).map_err(|error| error.to_string())?;
        let extent_prior=if extent{
            if require_media||base.encode_to_vec()!=raw_base{return Err("Original extent conversion parent is not canonical".into())}
            let prior=LegacyExtentPrior::from_base(&base)?;base.legacy_origins.clear();Some(prior)
        }else{None};
        let media = if media.is_null() && media_len == 0 { None } else {
            if media.is_null() || media_len == 0 || media_len > 16 * 1024 * 1024 {
                return Err("Missing bounded original retained media selection".into());
            }
            let bytes = unsafe { slice::from_raw_parts(media, media_len) };
            let decoded = OriginalArrowRetainedMediaInput::decode(bytes).map_err(|error| error.to_string())?;
            if decoded.encode_to_vec() != bytes { return Err("Original retained media is not canonical".into()); }
            Some(decoded)
        };
        if require_media != media.is_some() { return Err("Missing original retained media input".into()); }
        let accepted = base.snapshot.as_ref().ok_or("Missing original accepted Blob parent")?;
        let catalog = accepted.catalog.as_ref().ok_or("Missing original Blob catalog")?;
        storage.require_binding(catalog, &accepted.tenant_id)?;
        storage.require_source_revision_scope(&accepted.dataset_uri, &accepted.exact_revision_scope_sha256)?;
        let directory = parse_required_string(options.spill_directory, "spill_directory", 4096)?;
        let input = ArrowArrayStreamReader::try_new(moved).map_err(|e| e.to_string())?;
        let runtime = runtime()?;
        let task = Arc::new(JoinedReadTask::default());
        let prepared = runtime.block_on(async {
            let result = async {
                // The same original candidate observation limit also covers
                // the accepted parent, never an expanded grant per object.
                let source = joined_source(storage, accepted, deadline, 768 * 1024 * 1024, task.clone())?;
                let parent = reopen_blob_append_parent(storage, &source, &base, catalog,
                    &accepted.tenant_id, &accepted.dataset_uri, &accepted.exact_revision_scope_sha256,
                    options.metadata_bytes).await?;
                let input_bytes = usize::try_from(options.input_bytes).map_err(|e| e.to_string())?;
                let intent = hex_digest(&options.intent_sha256);
                let transaction = Uuid::from_bytes(options.transaction_uuid);
                let timestamp = u128::from(options.timestamp_nanos);
                if let Some(selected) = media.as_ref() {
                    let selected = resolve_retained_append_input(&source, &base, selected).await?;
                    prepare_managed_blob_append_resolved(Path::new(&directory), Box::new(input),
                        input_bytes, options.stage_bytes, options.metadata_bytes, &intent, transaction,
                        timestamp, &parent, selected).await.map_err(|error| error.to_string())
                } else if extent {
                    prepare_managed_blob_extent_migration(Path::new(&directory),Box::new(input),input_bytes,
                        options.stage_bytes,options.metadata_bytes,&intent,transaction,timestamp,&parent)
                        .await.map_err(|e|e.to_string())
                } else {
                    prepare_managed_blob_append(Path::new(&directory), Box::new(input), input_bytes,
                        options.stage_bytes, options.metadata_bytes, &intent, transaction,
                        timestamp, &parent).await.map_err(|error| error.to_string())
                }
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            remaining_commit_time(deadline)?;
            result
        })?;
        if let Some(prior)=extent_prior {
            stage_result_value(LanceCBlobStage::new_extent(runtime,prepared,prior,options.intent_sha256,
                options.transaction_uuid,options.timestamp_nanos,options.metadata_bytes)?,info)
        }else{stage_result(runtime,prepared,info)}
    })
}

/// Original private OSS APPEND receives the already admitted, finite parent
/// read owners. No provider configuration, discovery, PUT authority or new
/// physical state crosses this ABI. The old S3 APPEND entry is unchanged.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_from_joined(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    base: *const u8, base_len: usize, owners: *mut LanceCJoinedReadOwner,
    count: usize, deadline: u64, info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    unsafe { blob_stage_append_joined(stream, options, base, base_len, ptr::null(), 0, false, false,
        owners, count, deadline, info) }
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_retained_from_joined(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    base: *const u8, base_len: usize, media: *const u8, media_len: usize,
    owners: *mut LanceCJoinedReadOwner, count: usize, deadline: u64, info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    unsafe { blob_stage_append_joined(stream, options, base, base_len, media, media_len, true, false,
        owners, count, deadline, info) }
}

/// The same original finite joined OSS APPEND reader, first legacy conversion.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_extent_migration_from_joined(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,
    base:*const u8,base_len:usize,owners:*mut LanceCJoinedReadOwner,count:usize,
    deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    unsafe{blob_stage_append_joined(stream,options,base,base_len,ptr::null(),0,false,true,owners,count,deadline,info)}
}

unsafe fn blob_stage_append_joined(
    stream: *mut FFI_ArrowArrayStream, options: *const LanceCBlobStageOptions,
    base: *const u8, base_len: usize, media: *const u8, media_len: usize, require_media: bool, extent: bool,
    owners: *mut LanceCJoinedReadOwner, count: usize, deadline: u64, info: *mut LanceCBlobStageInfo,
) -> *mut LanceCBlobStage {
    ffi(ptr::null_mut(), || {
        if stream.is_null() { return Err("Missing managed Blob Arrow stream".into()); }
        let moved = unsafe { FFI_ArrowArrayStream::from_raw(stream) };
        let options = unsafe { options.as_ref() }.ok_or("Missing managed Blob stage options")?;
        if info.is_null() || base.is_null() || base_len == 0 || base_len > 16 * 1024 * 1024
            || owners.is_null() || count < 2 || count > 256 {
            return Err("Original OSS Blob APPEND requires its bounded exact joined parent".into());
        }
        remaining_commit_time(deadline)?;
        let base_bytes = unsafe { slice::from_raw_parts(base, base_len) };
        let mut base = LanceBlobAppendBase::decode(base_bytes).map_err(|error| error.to_string())?;
        if base.encode_to_vec() != base_bytes { return Err("Original OSS Blob parent is not canonical".into()); }
        let extent_prior=if extent{
            if require_media{return Err("Original extent conversion does not elect retained media".into())}
            let prior=LegacyExtentPrior::from_base(&base)?;base.legacy_origins.clear();Some(prior)
        }else{None};
        let media = if media.is_null() && media_len == 0 { None } else {
            if media.is_null() || media_len == 0 || media_len > 16 * 1024 * 1024 {
                return Err("Missing bounded original retained media selection".into());
            }
            let bytes = unsafe { slice::from_raw_parts(media, media_len) };
            let decoded = OriginalArrowRetainedMediaInput::decode(bytes).map_err(|error| error.to_string())?;
            if decoded.encode_to_vec() != bytes { return Err("Original OSS retained media is not canonical".into()); }
            Some(decoded)
        };
        if require_media != media.is_some() { return Err("Missing original retained media input".into()); }
        let directory = parse_required_string(options.spill_directory, "spill_directory", 4096)?;
        let input = ArrowArrayStreamReader::try_new(moved).map_err(|error| error.to_string())?;
        let slots = unsafe { slice::from_raw_parts_mut(owners, count) };
        let runtime = runtime()?;
        let task = Arc::new(JoinedReadTask::default());
        let prepared = runtime.block_on(async {
            let result = async {
                let (parent, source) = unsafe { reopen_oss_blob_append_parent(&base, slots,
                    task.clone(), options.metadata_bytes).await }?;
                let input_bytes = usize::try_from(options.input_bytes).map_err(|e| e.to_string())?;
                let intent = hex_digest(&options.intent_sha256);
                let transaction = Uuid::from_bytes(options.transaction_uuid);
                let timestamp = u128::from(options.timestamp_nanos);
                if let Some(media) = media.as_ref() {
                    let selected = resolve_oss_retained_append_input(&source, &base, media).await?;
                    prepare_managed_blob_append_resolved(Path::new(&directory), Box::new(input), input_bytes,
                        options.stage_bytes, options.metadata_bytes, &intent, transaction, timestamp, &parent, selected)
                        .await.map_err(|error| error.to_string())
                } else if extent {
                    prepare_managed_blob_extent_migration(Path::new(&directory),Box::new(input),input_bytes,
                        options.stage_bytes,options.metadata_bytes,&intent,transaction,timestamp,&parent)
                        .await.map_err(|e|e.to_string())
                } else {
                    prepare_managed_blob_append(Path::new(&directory), Box::new(input), input_bytes,
                        options.stage_bytes, options.metadata_bytes, &intent, transaction, timestamp, &parent)
                        .await.map_err(|error| error.to_string())
                }
            }.await;
            task.close().await.map_err(|error| error.to_string())?;
            remaining_commit_time(deadline)?;
            result
        })?;
        if let Some(prior)=extent_prior {
            stage_result_value(LanceCBlobStage::new_extent(runtime,prepared,prior,options.intent_sha256,
                options.transaction_uuid,options.timestamp_nanos,options.metadata_bytes)?,info)
        }else{stage_result(runtime,prepared,info)}
    })
}

/// Additive ABI49 successor. Legacy conversion and ordinary APPEND keep their
/// original entry points; only the independently frozen typed parent is accepted.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_extent_successor(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,storage:*const LanceCStorage,
    base:*const u8,base_len:usize,witness:*const u8,witness_len:usize,deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    unsafe{blob_stage_successor(stream,options,storage,base,base_len,witness,witness_len,
        ptr::null(),0,ptr::null_mut(),0,deadline,info)}
}

/// Original same-parent retained MEDIA, with independent detached sparse proof.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_extent_successor_retained(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,storage:*const LanceCStorage,
    base:*const u8,base_len:usize,witness:*const u8,witness_len:usize,media:*const u8,media_len:usize,
    deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    unsafe{blob_stage_successor(stream,options,storage,base,base_len,witness,witness_len,
        media,media_len,ptr::null_mut(),0,deadline,info)}
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_extent_successor_from_joined(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,
    base:*const u8,base_len:usize,witness:*const u8,witness_len:usize,
    owners:*mut LanceCJoinedReadOwner,count:usize,deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    unsafe{blob_stage_successor(stream,options,ptr::null(),base,base_len,witness,witness_len,
        ptr::null(),0,owners,count,deadline,info)}
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_append_extent_successor_retained_from_joined(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,
    base:*const u8,base_len:usize,witness:*const u8,witness_len:usize,media:*const u8,media_len:usize,
    owners:*mut LanceCJoinedReadOwner,count:usize,deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    unsafe{blob_stage_successor(stream,options,ptr::null(),base,base_len,witness,witness_len,
        media,media_len,owners,count,deadline,info)}
}

unsafe fn blob_stage_successor(
    stream:*mut FFI_ArrowArrayStream,options:*const LanceCBlobStageOptions,storage:*const LanceCStorage,
    base:*const u8,base_len:usize,witness:*const u8,witness_len:usize,
    media:*const u8,media_len:usize,owners:*mut LanceCJoinedReadOwner,count:usize,deadline:u64,info:*mut LanceCBlobStageInfo,
)->*mut LanceCBlobStage{
    ffi(ptr::null_mut(),||{
        if stream.is_null(){return Err("Missing typed successor Arrow stream".into())}
        let moved=unsafe{FFI_ArrowArrayStream::from_raw(stream)};
        let options=unsafe{options.as_ref()}.ok_or("Missing typed successor stage options")?;
        if info.is_null()||base.is_null()||base_len==0||base_len>16*1024*1024
            ||witness.is_null()||witness_len>16*1024*1024||(!storage.is_null())!=owners.is_null(){
            return Err("Missing original bounded typed successor parent and authority".into())
        }
        remaining_commit_time(deadline)?;
        let raw_base=unsafe{slice::from_raw_parts(base,base_len)};
        let base=LanceBlobAppendBase::decode(raw_base).map_err(|e|e.to_string())?;
        let raw_witness=unsafe{slice::from_raw_parts(witness,witness_len)};
        let witness=LanceBlobExtentSuccessorWitness::decode(raw_witness).map_err(|e|e.to_string())?;
        if base.encode_to_vec()!=raw_base||witness.encode_to_vec()!=raw_witness{
            return Err("Original typed successor parent or witness is not canonical".into())
        }
        let media=if media.is_null()&&media_len==0{None}else{
            if media.is_null()||media_len==0||media_len>16*1024*1024{
                return Err("Typed retained media requires its original bounded authority".into())
            }
            let bytes=unsafe{slice::from_raw_parts(media,media_len)};
            let value=OriginalArrowRetainedMediaInput::decode(bytes).map_err(|e|e.to_string())?;
            if value.encode_to_vec()!=bytes{return Err("Typed retained media input is not canonical".into())}
            Some(value)
        };
        let roster=retained_extent_roster(&base,&witness,media.as_ref())?;
        let accepted=base.snapshot.as_ref().unwrap();
        let catalog=accepted.catalog.as_ref().unwrap();
        let directory=parse_required_string(options.spill_directory,"spill_directory",4096)?;
        let input=ArrowArrayStreamReader::try_new(moved).map_err(|e|e.to_string())?;
        let runtime=runtime()?;
        let task=Arc::new(JoinedReadTask::default());
        let (prepared,(prior,ancestors))=runtime.block_on(async{
            let result=async{
                let (parent,packs,resolved)=if let Some(storage)=unsafe{storage.as_ref()}{
                    if count!=0{return Err("S3 successor has unexpected joined authorities".into())}
                    let context=storage.context();
                    let source=joined_source(context,accepted,deadline,768*1024*1024,task.clone())?;
                    let (parent,packs)=reopen_s3_extent_parent(context,&source,&base,&witness,catalog,&accepted.tenant_id,
                        &accepted.dataset_uri,&accepted.exact_revision_scope_sha256,options.metadata_bytes).await?;
                    let resolved=if let Some(media)=media.as_ref(){
                        Some(resolve_retained_append_input(&source,&base,media).await?)
                    }else{None};
                    (parent,packs,resolved)
                }else{
                    if owners.is_null()||count!=roster.len()||count>642{
                        return Err("Typed successor differs from its exact joined roster".into())
                    }
                    let slots=unsafe{slice::from_raw_parts_mut(owners,count)};
                    unsafe{reopen_oss_extent_parent(&base,&witness,media.as_ref(),slots,task.clone(),options.metadata_bytes).await}?
                };
                let input_bytes=usize::try_from(options.input_bytes).map_err(|e|e.to_string())?;
                let intent=hex_digest(&options.intent_sha256);
                let transaction=Uuid::from_bytes(options.transaction_uuid);
                let timestamp=u128::from(options.timestamp_nanos);
                let prepared=if let Some(resolved)=resolved{
                    prepare_managed_blob_extent_successor_resolved(Path::new(&directory),Box::new(input),input_bytes,
                        options.stage_bytes,options.metadata_bytes,&intent,transaction,timestamp,&parent,resolved).await
                }else{
                    prepare_managed_blob_extent_successor(Path::new(&directory),Box::new(input),input_bytes,
                        options.stage_bytes,options.metadata_bytes,&intent,transaction,timestamp,&parent).await
                }.map_err(|e|e.to_string())?;
                Ok::<_,String>((prepared,packs))
            }.await;
            task.close().await.map_err(|e|e.to_string())?;
            remaining_commit_time(deadline)?;
            result
        })?;
        stage_result_value(LanceCBlobStage::new_extent_successor(runtime,prepared,accepted.clone(),prior,ancestors,
            options.intent_sha256,options.transaction_uuid,options.timestamp_nanos,options.metadata_bytes)?,info)
    })
}

fn stage_result(runtime: Arc<tokio::runtime::Runtime>, prepared: PreparedManagedBlob,
        info: *mut LanceCBlobStageInfo) -> Result<*mut LanceCBlobStage, String> {
    prepared.qualified_blob_field_id()?;
    stage_result_value(LanceCBlobStage::new(runtime, prepared)?,info)
}

fn stage_result_value(stage:LanceCBlobStage,info:*mut LanceCBlobStageInfo)->Result<*mut LanceCBlobStage,String>{
    let result = LanceCBlobStageInfo {
        inventory_sha256: stage.inventory, physical_schema_sha256: stage.prepared.physical_schema_sha256,
        semantic_schema_sha256: stage.prepared.semantic_schema_sha256,
        blob_field_count: u32::try_from(stage.prepared.blob_field_ids().len()).map_err(|e| e.to_string())?,
        member_count: u32::try_from(stage.members.len()).map_err(|e| e.to_string())?,
        total_bytes: stage.total_bytes, version: stage.prepared.manifest.version,
        row_count: stage.prepared.manifest.next_row_id,
    };
    unsafe { info.write(result); }
    Ok(Box::into_raw(Box::new(stage)))
}

/// Exact canonical initial inventory from the original local P2 stage.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_extent_inventory(
    stage:*const LanceCBlobStage,out:*mut LanceCBuffer,
)->i32{
    ffi(-1,||{
        let stage=unsafe{stage.as_ref()}.ok_or("Missing original extent stage")?;
        if out.is_null(){return Err("Missing original extent inventory output".into())}
        let raw=stage.extent_inventory(false)?;
        unsafe{out.write(into_c_buffer(raw))};Ok(0)
    })
}

/// One local extent pack using only the exact original verified prefix receipts.
/// No provider operation is performed here. Caller retains the original stage.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_finalize_extent(
    stage:*mut LanceCBlobStage,request:*const u8,len:usize,out:*mut LanceCBuffer,
)->i32{
    ffi(-1,||{
        let stage=unsafe{stage.as_mut()}.ok_or("Missing original extent stage")?;
        if request.is_null()||len==0||len>1024*1024||out.is_null(){
            return Err("Missing bounded original extent finalization input".into())
        }
        let raw=stage.finalize_extent(unsafe{slice::from_raw_parts(request,len)})?;
        unsafe{out.write(into_c_buffer(raw))};Ok(0)
    })
}

/// Observe the exact cached local result only; 1 is absence, never a retry grant.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_observe_extent(
    stage:*const LanceCBlobStage,request:*const u8,len:usize,out:*mut LanceCBuffer,
)->i32{
    ffi(-1,||{
        let stage=unsafe{stage.as_ref()}.ok_or("Missing original extent stage")?;
        if request.is_null()||len==0||len>1024*1024||out.is_null(){
            return Err("Missing bounded original extent observation input".into())
        }
        match stage.observe_extent(unsafe{slice::from_raw_parts(request,len)})?{
            Some(raw)=>{unsafe{out.write(into_c_buffer(raw))};Ok(0)},
            None=>Ok(1),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_field_id(
    stage: *const LanceCBlobStage, ordinal: u32, out: *mut i32,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_ref() }.ok_or("Missing managed Blob stage")?;
        if out.is_null() { return Err("Missing field ID output".into()); }
        let id = stage.field_id(ordinal as usize)?;
        unsafe { out.write(id); }
        Ok(0)
    })
}

/// Read the original sealed producer's bounded segment root without changing the existing stage ABI.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_field_segment_seal(
    stage: *const LanceCBlobStage, ordinal: u32, count: *mut u32, root: *mut u8,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_ref() }.ok_or("Missing managed Blob stage")?;
        if count.is_null() || root.is_null() { return Err("Missing segment seal output".into()); }
        let field = stage.field_id(ordinal as usize)?;
        let (segments, digest) = stage.prepared.segment_root(field).map_err(|e| e.to_string())?;
        unsafe {
            count.write(segments);
            std::ptr::copy_nonoverlapping(digest.as_ptr(), root, digest.len());
        }
        Ok(0)
    })
}

/// Read an additional bounded V3 corroboration from the same sealed producer.
/// This never replaces the original segment seal or changes its member grant.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_field_tree_seal(
    stage: *const LanceCBlobStage, ordinal: u32, count: *mut u32, root: *mut u8,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_ref() }.ok_or("Missing managed Blob stage")?;
        if count.is_null() || root.is_null() { return Err("Missing tree seal output".into()); }
        let field = stage.field_id(ordinal as usize)?;
        let (peaks, digest) = stage.prepared.tree_root(field).map_err(|e| e.to_string())?;
        unsafe {
            count.write(peaks);
            std::ptr::copy_nonoverlapping(digest.as_ptr(), root, digest.len());
        }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_member(
    stage: *const LanceCBlobStage, ordinal: u32, out: *mut LanceCBlobStageMember,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_ref() }.ok_or("Missing managed Blob stage")?;
        let member = stage.member(ordinal as usize)?;
        if out.is_null() { return Err("Missing member output".into()); }
        unsafe { out.write(LanceCBlobStageMember {
            path: member.fact.relative_path.as_ptr(), path_len: member.fact.relative_path.len(),
            role: member.role as u32, size: member.fact.bytes, sha256: member.fact.sha256,
        }); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_read(
    stage: *const LanceCBlobStage, ordinal: u32, offset: u64, dst: *mut u8, size: usize,
) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_ref() }.ok_or("Missing managed Blob stage")?;
        if dst.is_null() || size == 0 || size > TRANSFER_WINDOW { return Err("Invalid managed Blob transfer window".into()); }
        let dst = unsafe { slice::from_raw_parts_mut(dst, size) };
        stage.runtime.block_on(stage.read(ordinal as usize, offset, dst))?;
        Ok(0)
    })
}

/// Stops all further member reads and verifies disposal of the sealed local
/// spool. The caller retains the handle on failure and may retry retirement.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_retire(stage: *mut LanceCBlobStage) -> i32 {
    ffi(-1, || {
        let stage = unsafe { stage.as_mut() }.ok_or("Missing managed Blob stage")?;
        stage.retire()?;
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_blob_stage_close(stage: *mut LanceCBlobStage) {
    ffi((), || {
        if !stage.is_null() { unsafe { drop(Box::from_raw(stage)); } }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, ffi::{CStr, CString}, mem::MaybeUninit, str};
    use sha2::{Digest, Sha256};
    use super::*;

    struct Stage(*mut LanceCBlobStage);

    impl Drop for Stage {
        fn drop(&mut self) {
            unsafe { lance_ffi_blob_stage_close(self.0) }
        }
    }

    #[test]
    fn direct_extent_create_uses_original_stream_and_only_actual_verified_prefix() {
        use crate::canonical::pangrova::protocol::v2::{Checksum,checksum::Algorithm,SourcePublicationReservation,
            OriginalArrowInputAllocation,LanceOriginalArrowInputFragment,LanceBlobStageInventory,LanceBlobExtentFinalizeInput,
            LanceReadObjectReceipt,ExactObjectRevisionRef,exact_object_revision_ref::Provider};
        let source=crate::blob::managed_write::tests::ordinary_media(false);
        let (_,physical)=managed_blob_input_schema(&source.schema(), &["payload".into()]).unwrap();
        let mut stream=FFI_ArrowArrayStream::new(source);
        let parent=std::env::temp_dir().join(format!("lance-blob-extent-create-{}",Uuid::new_v4()));
        std::fs::create_dir(&parent).unwrap();let directory=CString::new(parent.to_str().unwrap()).unwrap();
        let options=LanceCBlobStageOptions{spill_directory:directory.as_ptr(),intent_sha256:[0x77;32],
            transaction_uuid:*Uuid::new_v4().as_bytes(),timestamp_nanos:123_456,input_bytes:16<<20,stage_bytes:32<<20,
            metadata_bytes:8<<20};
        let catalog=CatalogExecutionBinding{catalog_name:"lake".into(),catalog_incarnation_id:"incarnation".into(),
            catalog_revision:3,..Default::default()};
        let scope=[0x42;32];let uri=CString::new("s3://bucket/db/t").unwrap();
        let request=LanceBlobStageInputRequest{publication_intent_sha256:options.intent_sha256.to_vec(),
            transaction_uuid:options.transaction_uuid.to_vec(),timestamp_nanos:options.timestamp_nanos,
            stage_bytes:options.stage_bytes,metadata_bytes:options.metadata_bytes,rows:4,input_object_bytes:4<<20,
            allocation:Some(OriginalArrowInputAllocation{dataset_schema_fence_sha256:Some(Checksum{
                algorithm:Algorithm::Sha256 as i32,digest:physical.to_vec()}),maximum_rows:4,maximum_objects:1,
                maximum_total_bytes:options.input_bytes,..Default::default()}),winners:vec![LanceOriginalArrowInputFragment::default()],
            closure_profile:2,create_reservation:Some(SourcePublicationReservation{table_id:"table".into(),table_generation:9,
                tenant_id:"tenant".into(),manifest_relative_path:format!("_pangrova/prepared/{}.manifest","77".repeat(32)),
                exact_revision_scope_sha256:scope.to_vec(),base_snapshot:None}),..Default::default()};
        // This is a private FFI fixture on actual Arrow bytes, not a worker authorization or provider fixture.
        let raw=request.encode_to_vec();let catalog_raw=catalog.encode_to_vec();let mut info=MaybeUninit::uninit();
        let stage=Stage(unsafe{lance_ffi_blob_stage_create_extent(&mut stream,&options,raw.as_ptr(),raw.len(),
            catalog_raw.as_ptr(),catalog_raw.len(),uri.as_ptr(),info.as_mut_ptr())});
        if stage.0.is_null(){let err=crate::ffi::reader::lance_ffi_last_error();assert!(!err.is_null());
            panic!("{}",unsafe{CStr::from_ptr(err)}.to_string_lossy())}
        drop(stream);let info=unsafe{info.assume_init()};assert_eq!((info.version,info.row_count),(1,4));
        let initial_raw=unsafe{&*stage.0}.extent_inventory(false).unwrap();
        let initial=LanceBlobStageInventory::decode(initial_raw.as_slice()).unwrap();
        assert!(initial.producer_extent_root.is_none());assert_eq!(initial.closure_profile,2);
        let proof=LanceBlobExtentFinalizeInput{initial_inventory_sha256:Sha256::digest(&initial_raw).to_vec(),
            verified_prefix:initial.members.iter().enumerate().map(|(i,m)|LanceReadObjectReceipt{
                relative_path:m.relative_path.clone(),revision:Some(ExactObjectRevisionRef{provider:Provider::S3 as i32,
                    scope_sha256:scope.to_vec(),object_key:format!("db/t/{}",m.relative_path),version_id:format!("fixture-{i}"),
                    size_bytes:Some(m.size_bytes)}),content_sha256:Some(Checksum{algorithm:Algorithm::Sha256 as i32,
                        digest:m.sha256.clone()})}).collect()};
        let proof_raw=proof.encode_to_vec();let terminal=unsafe{&mut *stage.0}.finalize_extent(&proof_raw).unwrap();
        assert_eq!(unsafe{&mut *stage.0}.finalize_extent(&proof_raw).unwrap(),terminal);
        let final_inventory=LanceBlobStageInventory::decode(terminal.as_slice()).unwrap();let root=final_inventory.producer_extent_root.unwrap();
        assert_eq!(root.version,1);assert!(root.parent_pack_sha256.is_empty());
        assert_eq!(final_inventory.members.len(),initial.members.len()+1);
        assert_eq!(unsafe{lance_ffi_blob_stage_retire(stage.0)},0);drop(stage);std::fs::remove_dir(parent).unwrap();
    }

    #[test]
    fn original_mixed_media_arrow_stream_is_moved_into_one_readable_sealed_stage() {
        let source = crate::blob::managed_write::tests::ordinary_media(false);
        let mut stream = FFI_ArrowArrayStream::new(source);
        let parent = std::env::temp_dir().join(format!("lance-blob-lease-{}", Uuid::new_v4()));
        std::fs::create_dir(&parent).unwrap();
        let directory = CString::new(parent.to_str().unwrap()).unwrap();
        let options = LanceCBlobStageOptions {
            spill_directory: directory.as_ptr(), intent_sha256: [0x77; 32],
            transaction_uuid: *Uuid::new_v4().as_bytes(), timestamp_nanos: 123_456,
            input_bytes: 16 << 20, stage_bytes: 32 << 20, metadata_bytes: 8 << 20,
        };
        let mut info = MaybeUninit::uninit();
        let stage = Stage(unsafe { lance_ffi_blob_stage_create(&mut stream, &options, info.as_mut_ptr()) });
        if stage.0.is_null() {
            let err = crate::ffi::reader::lance_ffi_last_error();
            assert!(!err.is_null());
            panic!("{}", unsafe { CStr::from_ptr(err) }.to_string_lossy());
        }
        drop(stream);
        let info = unsafe { info.assume_init() };
        assert_eq!((info.version, info.row_count), (1, 4));
        assert_eq!(info.blob_field_count, 1);
        let mut id = -1;
        assert_eq!(unsafe { lance_ffi_blob_stage_field_id(stage.0, 0, &mut id) }, 0);
        assert!(id >= 0);
        let expected_id = id;
        id = -1;
        assert_eq!(unsafe { lance_ffi_blob_stage_field_id(stage.0, 0, &mut id) }, 0);
        assert_eq!(id, expected_id);
        let mut segment_count = 0;
        let mut segment_root = [0_u8; 32];
        assert_eq!(unsafe { lance_ffi_blob_stage_field_segment_seal(stage.0, 0,
            &mut segment_count, segment_root.as_mut_ptr()) }, 0);
        assert_eq!(segment_count, 1);
        // Independent explicit wire framing over the known original payloads.
        let mut segment = Sha256::new();
        segment.update(b"pangrova.lance.managed-blob.segment.v2\0");
        segment.update((expected_id as u32).to_be_bytes());
        segment.update(0_u64.to_be_bytes());
        segment.update(4_u32.to_be_bytes());
        segment.update([0_u8]);
        for payload in [Vec::new(), b"abc".to_vec(), vec![7_u8; 2 * 1024 * 1024]] {
            segment.update([1_u8]);
            segment.update((payload.len() as u64).to_be_bytes());
            segment.update(Sha256::digest(&payload));
        }
        let mut root = Sha256::new();
        root.update(b"pangrova.lance.managed-blob.segment-root.v2\0");
        root.update((expected_id as u32).to_be_bytes());
        root.update(4_u64.to_be_bytes());
        root.update(1_u32.to_be_bytes());
        root.update(0_u64.to_be_bytes());
        root.update(4_u32.to_be_bytes());
        root.update(segment.finalize());
        assert_eq!(segment_root, <[u8; 32]>::from(root.finalize()));
        assert_ne!(unsafe { lance_ffi_blob_stage_field_segment_seal(stage.0, 1,
            &mut segment_count, segment_root.as_mut_ptr()) }, 0);
        assert_eq!(unsafe { lance_ffi_blob_stage_field_segment_seal(stage.0, 0,
            std::ptr::null_mut(), segment_root.as_mut_ptr()) }, -1);
        let mut peak_count = 0;
        let mut tree_root = [0_u8; 32];
        assert_eq!(unsafe { lance_ffi_blob_stage_field_tree_seal(stage.0, 0,
            &mut peak_count, tree_root.as_mut_ptr()) }, 0);
        assert_eq!(peak_count, 1);
        // Independent explicit V3 leaf/root framing over the same actual
        // NULL, empty, inline and managed original SDK payloads.
        let mut leaf = Sha256::new();
        leaf.update(b"pangrova.lance.managed-blob.segment.v3\0");
        leaf.update((expected_id as u32).to_be_bytes());
        leaf.update(0_u64.to_be_bytes());
        leaf.update(4_u32.to_be_bytes());
        leaf.update([0_u8]);
        for payload in [Vec::new(), b"abc".to_vec(), vec![7_u8; 2 * 1024 * 1024]] {
            leaf.update([1_u8]);
            leaf.update((payload.len() as u64).to_be_bytes());
            leaf.update(Sha256::digest(&payload));
        }
        let mut tree = Sha256::new();
        tree.update(b"pangrova.lance.managed-blob.tree-root.v3\0");
        tree.update((expected_id as u32).to_be_bytes());
        tree.update(4_u64.to_be_bytes());
        tree.update(1_u32.to_be_bytes());
        tree.update(0_u64.to_be_bytes());
        tree.update(4_u64.to_be_bytes());
        tree.update(leaf.finalize());
        assert_eq!(tree_root, <[u8; 32]>::from(tree.finalize()));
        assert_ne!(unsafe { lance_ffi_blob_stage_field_tree_seal(stage.0, 1,
            &mut peak_count, tree_root.as_mut_ptr()) }, 0);
        assert_eq!(unsafe { lance_ffi_blob_stage_field_tree_seal(stage.0, 0,
            std::ptr::null_mut(), tree_root.as_mut_ptr()) }, -1);
        assert_ne!(info.physical_schema_sha256, info.semantic_schema_sha256);

        let mut inventory = Sha256::new();
        inventory.update(b"pangrova.lance.managed-blob.members.v1\0");
        inventory.update(info.member_count.to_be_bytes());
        let mut previous = String::new();
        let mut roles = BTreeSet::new();
        let mut total = 0_u64;
        let mut window = vec![0_u8; TRANSFER_WINDOW];
        for ordinal in 0..info.member_count {
            let mut member = MaybeUninit::uninit();
            assert_eq!(unsafe { lance_ffi_blob_stage_member(stage.0, ordinal, member.as_mut_ptr()) }, 0);
            let member = unsafe { member.assume_init() };
            let path = str::from_utf8(unsafe { slice::from_raw_parts(member.path, member.path_len) }).unwrap();
            assert!(previous.as_str() < path);
            previous = path.to_owned();
            roles.insert(member.role);
            match member.role {
                1 => assert_eq!(path, format!("_pangrova/prepared/{}.manifest", "77".repeat(32))),
                2 => assert!(path.starts_with("_transactions/0-")),
                3 => assert!(path.starts_with("data/")),
                4 => assert!(path.starts_with("_blobs/")),
                5 => assert_eq!(path, format!("_pangrova/blob-segments/{}/{}.bin",
                    "77".repeat(32), crate::write::write_identity::hex_digest(&member.sha256))),
                other => panic!("unknown member role {other}"),
            }
            let mut data = Sha256::new();
            let mut offset = 0;
            while offset < member.size {
                let n = (member.size - offset).min(window.len() as u64) as usize;
                assert_eq!(unsafe { lance_ffi_blob_stage_read(stage.0, ordinal, offset, window.as_mut_ptr(), n) }, 0);
                data.update(&window[..n]);
                offset += n as u64;
            }
            assert_eq!(<[u8; 32]>::from(data.finalize()), member.sha256);
            if member.role == 5 {
                assert!(member.size <= 1024);
                crate::blob::managed_write::require_parent_segment_manifest(
                    &window[..member.size as usize], expected_id, 4, (segment_count, segment_root)).unwrap();
            }
            inventory.update(member.role.to_be_bytes());
            inventory.update((path.len() as u32).to_be_bytes());
            inventory.update(path.as_bytes());
            inventory.update(member.size.to_be_bytes());
            inventory.update(member.sha256);
            total += member.size;
        }
        assert_eq!(roles, BTreeSet::from([1, 2, 3, 4, 5]));
        assert_eq!(<[u8; 32]>::from(inventory.finalize()), info.inventory_sha256);
        assert_eq!(total, info.total_bytes);
        assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 1);
        assert_eq!(unsafe { lance_ffi_blob_stage_retire(stage.0) }, 0);
        assert_ne!(unsafe { lance_ffi_blob_stage_field_id(stage.0, 0, &mut id) }, 0);
        assert_ne!(unsafe { lance_ffi_blob_stage_field_segment_seal(stage.0, 0,
            &mut segment_count, segment_root.as_mut_ptr()) }, 0);
        assert_ne!(unsafe { lance_ffi_blob_stage_field_tree_seal(stage.0, 0,
            &mut peak_count, tree_root.as_mut_ptr()) }, 0);
        assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 0);
        assert_eq!(unsafe { lance_ffi_blob_stage_retire(stage.0) }, 0);
        drop(stage);
        std::fs::remove_dir(parent).unwrap();
    }
}
