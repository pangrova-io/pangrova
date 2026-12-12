//! One original-source C entry point and exact authorization contract.
//! The selected official SDK owns the exact version reader; neither the
//! original Worker-local scope nor Iceberg/Paimon publication checks change.
use std::os::raw::c_char;
#[cfg(feature = "official-candidate")]
use std::ptr;
#[cfg(feature = "official-candidate")]
use prost::Message;
#[cfg(feature = "official-candidate")]
use crate::{
    canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, LanceReadObjectReceipt},
    managed_reference::{exact_managed_root, original_managed_object, require_original_manifest},
    modern_read_ffi::{ffi, runtime},
};
use crate::filesystem_source_context::PublishedFormat;

use crate::modern_storage_ffi::{scoped_storage, LanceCStorage};
use crate::modern_s3_read_ffi::LanceCVersionReader;

pub(crate) use crate::filesystem_source_ffi::text;
#[cfg(feature = "managed-dataset-abi")]
pub(crate) use crate::filesystem_source_ffi::valid_version;
use crate::filesystem_source_ffi::open_original_source;
#[cfg(feature = "official-candidate")]
use crate::filesystem_source_ffi::require_catalog;

#[no_mangle]
pub extern "C" fn lance_ffi_source_version_reader_open(
    storage: *const LanceCStorage, uri: *const c_char, version: *const c_char,
    object_size: u64, scope: *const u8, catalog: *const u8, catalog_len: usize,
    tenant: *const c_char,
) -> *mut LanceCVersionReader {
    source_version_reader_open(storage, uri, version, object_size, scope, catalog, catalog_len, tenant, None)
}

#[no_mangle]
pub extern "C" fn lance_ffi_iceberg_source_version_reader_open(
    storage: *const LanceCStorage, uri: *const c_char, version: *const c_char,
    object_size: u64, scope: *const u8, catalog: *const u8, catalog_len: usize,
    tenant: *const c_char, table_root: *const c_char,
) -> *mut LanceCVersionReader {
    source_version_reader_open(storage, uri, version, object_size, scope, catalog, catalog_len, tenant,
        Some((PublishedFormat::Iceberg, table_root)))
}

#[no_mangle]
pub extern "C" fn lance_ffi_paimon_source_version_reader_open(
    storage: *const LanceCStorage, uri: *const c_char, version: *const c_char,
    object_size: u64, scope: *const u8, catalog: *const u8, catalog_len: usize,
    tenant: *const c_char, table_root: *const c_char,
) -> *mut LanceCVersionReader {
    source_version_reader_open(storage, uri, version, object_size, scope, catalog, catalog_len, tenant,
        Some((PublishedFormat::Paimon, table_root)))
}

fn source_version_reader_open(
    storage: *const LanceCStorage, uri: *const c_char, version: *const c_char,
    object_size: u64, scope: *const u8, catalog: *const u8, catalog_len: usize,
    tenant: *const c_char, publication: Option<(PublishedFormat, *const c_char)>,
) -> *mut LanceCVersionReader {
    open_original_source(uri, version, object_size, scope, catalog, catalog_len, tenant, publication,
        |uri, tenant| {
            let scoped = scoped_storage(storage, uri, Some(tenant))?;
            Ok((scoped.filesystem_source_context().clone(), scoped.scoped_s3_session()?.clone()))
        })
}

// Exact retained member of the already selected, original ManagedSource.
// Native supplies this only from its authenticated retained partition owner.
// This function opens the same local S3 historical reader; it neither checks
// nor creates a catalog retention grant, and never performs provider HEAD/GET.
#[cfg(feature = "official-candidate")]
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_managed_source_version_reader_open(
    storage: *const LanceCStorage,
    accepted: *const u8, accepted_len: usize,
    receipt: *const u8, receipt_len: usize,
) -> *mut LanceCVersionReader {
    ffi(ptr::null_mut(), || {
        if accepted.is_null() || accepted_len == 0 || accepted_len > 64 * 1024
            || receipt.is_null() || receipt_len == 0 || receipt_len > 16 * 1024
        {
            return Err("Original retained member requires its bounded canonical source and receipt".into());
        }
        let accepted_bytes = unsafe { std::slice::from_raw_parts(accepted, accepted_len) };
        let receipt_bytes = unsafe { std::slice::from_raw_parts(receipt, receipt_len) };
        let accepted = AcceptedSourceSnapshotRef::decode(accepted_bytes)
            .map_err(|_| "Malformed original accepted managed snapshot")?;
        let receipt = LanceReadObjectReceipt::decode(receipt_bytes)
            .map_err(|_| "Malformed original retained managed receipt")?;
        if accepted.encode_to_vec().as_slice() != accepted_bytes
            || receipt.encode_to_vec().as_slice() != receipt_bytes
        {
            return Err("Original retained managed member is not canonical".into());
        }
        let root = exact_managed_root(&accepted)?;
        let scope = accepted.exact_revision_scope_sha256.as_slice();
        let original = original_managed_object(&root, scope, &receipt)?;
        if receipt.relative_path == accepted.manifest_relative_path {
            require_original_manifest(&accepted, &receipt, &original)?;
        }
        let catalog = accepted.catalog.as_ref().ok_or("Missing original managed catalog")?;
        require_catalog(catalog, "lance")?;
        let uri = format!("{}/{}", accepted.dataset_uri, receipt.relative_path);
        let owner = scoped_storage(storage, &uri, Some(&accepted.tenant_id))?;
        owner.require_binding(catalog, &accepted.tenant_id)?;
        owner.require_uri(&accepted.dataset_uri, Some(&accepted.tenant_id))?;
        owner.require_source_revision_scope(&accepted.dataset_uri, scope)?;
        let runtime = runtime()?;
        let reader = runtime.block_on(owner.open_exact_version_reader(&uri, &original.version,
            original.bytes))?;
        Ok(Box::into_raw(Box::new(LanceCVersionReader::from_exact(reader, runtime))))
    })
}
