//! One original-source C entry point and exact authorization contract.
//! The selected official SDK owns the exact version reader; neither the
//! original Worker-local scope nor Iceberg/Paimon publication checks change.
use std::{ffi::CStr, os::raw::c_char, ptr};
use prost::Message;
use crate::canonical::pangrova::protocol::v2::{CatalogExecutionBinding, checksum::Algorithm};
use crate::storage::PublishedFormat;
use crate::set_last_error;

#[cfg(not(pangrova_sdk_modern_storage))]
use crate::{scoped_storage, LanceCStorage};
#[cfg(not(pangrova_sdk_modern_storage))]
use crate::artifact_storage_ffi::LanceCVersionReader;
#[cfg(pangrova_sdk_modern_storage)]
use crate::modern_storage_ffi::{scoped_storage, LanceCStorage};
#[cfg(pangrova_sdk_modern_storage)]
use crate::modern_s3_read_ffi::LanceCVersionReader;

pub(crate) fn valid_version(version: &str) -> bool {
    !version.trim().is_empty() && version != "null" && version.len() <= 1024 && !version.chars().any(char::is_control)
}

// C strings are borrowed only for this synchronous, joined operation.
pub(crate) unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, String> {
    if value.is_null() { return Err("Missing scoped artifact I/O parameter".into()); }
    unsafe { CStr::from_ptr(value) }.to_str().map_err(|_| "Invalid artifact I/O UTF-8".into())
}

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
    ffi_guard!("source_version_reader_open", ptr::null_mut(), {
        let result = (|| -> Result<LanceCVersionReader, String> {
            if scope.is_null() || catalog.is_null() || catalog_len == 0 || catalog_len > 64 * 1024
                || object_size == 0 || object_size > i64::MAX as u64 {
                return Err("Missing exact source object authority".into());
            }
            let uri = unsafe { text(uri)? };
            let version = unsafe { text(version)? };
            let tenant = unsafe { text(tenant)? };
            let catalog = CatalogExecutionBinding::decode(unsafe {
                std::slice::from_raw_parts(catalog, catalog_len)
            }).map_err(|_| "Malformed original source deployment")?;
            let connector = publication.map_or("iceberg", |(format, _)| format.connector());
            if catalog.connector_provider != connector || catalog.catalog_name.trim().is_empty()
                || catalog.catalog_incarnation_id.trim().is_empty() || catalog.catalog_revision == 0
                || catalog.catalog_revision > i64::MAX as u64
                || catalog.configuration_fingerprint.as_ref().is_none_or(|fingerprint|
                    fingerprint.algorithm != Algorithm::Sha256 as i32 || fingerprint.digest.len() != 32) {
                return Err("Exact source requires its original catalog deployment".into());
            }
            let scoped = scoped_storage(storage, uri, Some(tenant))?;
            scoped.require_binding(&catalog, tenant)?;
            let table_root = publication.map(|(format, ptr)| unsafe { text(ptr) }.map(|root| (format, root))).transpose()?;
            scoped.require_file_revision_scope(uri, unsafe { std::slice::from_raw_parts(scope, 32) }, table_root)?;
            if !valid_version(version) || version.contains(' ') {
                return Err("Ordinary source lacks its exact original version".into());
            }
            // SDK route/credential resolution only; no HEAD or network read.
            #[cfg(not(pangrova_sdk_modern_storage))]
            let runtime = crate::get_or_create_runtime();
            #[cfg(pangrova_sdk_modern_storage)]
            let runtime = crate::modern_read_ffi::runtime()?;
            let reader = runtime.block_on(scoped.open_exact_version_reader(uri, version, object_size))?;
            Ok(LanceCVersionReader::from_exact(reader, runtime))
        })();
        match result {
            Ok(reader) => Box::into_raw(Box::new(reader)),
            Err(error) => { set_last_error(&error); ptr::null_mut() }
        }
    })
}
