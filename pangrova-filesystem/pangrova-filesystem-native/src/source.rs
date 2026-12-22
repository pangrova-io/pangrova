//! Original private filesystem source entry, independent of a Lance SDK handle.
//! The canonical Worker-local binding, catalog, scope and provider receipt
//! remain mandatory. The shared session retains the actual exact SDK reader.
use std::{ffi::CStr, os::raw::c_char, ptr};
use prost::Message;
use crate::ffi::{guard, PangrovaFsS3Storage, PangrovaFsVersionReader};
use crate::{canonical::pangrova::protocol::v2::{CatalogExecutionBinding, checksum::Algorithm},
    source_context::{FilesystemSourceContext, PublishedFormat}};

pub fn valid_version(version: &str) -> bool {
    !version.trim().is_empty() && version != "null" && version.len() <= 1024 && !version.chars().any(char::is_control)
}

// C strings are borrowed only for this synchronous, joined operation.
pub unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, String> {
    if value.is_null() { return Err("Missing scoped artifact I/O parameter".into()); }
    unsafe { CStr::from_ptr(value) }.to_str().map_err(|_| "Invalid artifact I/O UTF-8".into())
}

pub fn require_catalog(catalog: &CatalogExecutionBinding, connector: &str) -> Result<(), String> {
    if catalog.connector_provider != connector || catalog.catalog_name.trim().is_empty()
        || catalog.catalog_incarnation_id.trim().is_empty() || catalog.catalog_revision == 0
        || catalog.catalog_revision > i64::MAX as u64
        || catalog.configuration_fingerprint.as_ref().is_none_or(|fingerprint|
            fingerprint.algorithm != Algorithm::Sha256 as i32 || fingerprint.digest.len() != 32) {
        return Err("Exact source requires its original catalog deployment".into());
    }
    Ok(())
}

// Only the caller can guarantee that the pointer addresses the declared bytes.
pub(crate) unsafe fn binding(bytes: *const u8, length: usize) -> Result<FilesystemSourceContext, String> {
    if bytes.is_null() || length == 0 || length > 64 * 1024 {
        return Err("Worker-local storage binding violates its pointer/size contract".into());
    }
    FilesystemSourceContext::decode(unsafe { std::slice::from_raw_parts(bytes, length) })
}

pub(crate) fn open<T>(operation: impl FnOnce() -> Result<T, String>) -> *mut T {
    guard(ptr::null_mut(), || match operation() {
        Ok(value) => Box::into_raw(Box::new(value)),
        Err(_) => ptr::null_mut(),
    })
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_s3_open(bytes: *const u8, length: usize)
        -> *mut PangrovaFsS3Storage {
    open(|| unsafe { binding(bytes, length) }?.s3_session(crate::runtime()?))
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_source_version_reader_open(
    bytes: *const u8, length: usize, uri: *const c_char,
    version: *const c_char, object_size: u64, scope: *const u8, catalog: *const u8,
    catalog_len: usize, tenant: *const c_char, profile: u32, table_root: *const c_char,
) -> *mut PangrovaFsVersionReader {
    open(|| {
        let publication = match profile {
            0 if table_root.is_null() => None,
            1 => Some((PublishedFormat::Iceberg, unsafe { text(table_root)? })),
            2 => Some((PublishedFormat::Paimon, unsafe { text(table_root)? })),
            _ => return Err("Invalid exact source publication profile".into()),
        };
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
        require_catalog(&catalog, publication.map_or("iceberg", |(format, _)| format.connector()))?;
        let owner = unsafe { binding(bytes, length)? };
        owner.require_binding(&catalog, tenant)?;
        owner.require_file_revision_scope(uri, unsafe { std::slice::from_raw_parts(scope, 32) }, publication)?;
        if !valid_version(version) || version.contains(' ') {
            return Err("Ordinary source lacks its exact original version".into());
        }
        let runtime = crate::runtime()?;
        let session = owner.s3_session(runtime.clone())?;
        let reader = runtime.block_on(session.open_exact_version_reader(uri, version, object_size))?;
        Ok(PangrovaFsVersionReader::from_exact(reader, runtime))
    })
}
