//! Original private filesystem source entry, independent of a Lance SDK handle.
//! The canonical Worker-local binding, catalog, scope and provider receipt
//! remain mandatory. The shared session retains the actual exact SDK reader.
use std::{ffi::CStr, os::raw::c_char, ptr};
use prost::Message;
use pangrova_native_filesystem::{S3Session, ffi::PangrovaFsVersionReader};
use crate::{canonical::pangrova::protocol::v2::{CatalogExecutionBinding, checksum::Algorithm},
    filesystem_source_context::{FilesystemSourceContext, PublishedFormat}, set_last_error};

pub(crate) fn valid_version(version: &str) -> bool {
    !version.trim().is_empty() && version != "null" && version.len() <= 1024 && !version.chars().any(char::is_control)
}

// C strings are borrowed only for this synchronous, joined operation.
pub(crate) unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, String> {
    if value.is_null() { return Err("Missing scoped artifact I/O parameter".into()); }
    unsafe { CStr::from_ptr(value) }.to_str().map_err(|_| "Invalid artifact I/O UTF-8".into())
}

pub(crate) fn require_catalog(catalog: &CatalogExecutionBinding, connector: &str) -> Result<(), String> {
    if catalog.connector_provider != connector || catalog.catalog_name.trim().is_empty()
        || catalog.catalog_incarnation_id.trim().is_empty() || catalog.catalog_revision == 0
        || catalog.catalog_revision > i64::MAX as u64
        || catalog.configuration_fingerprint.as_ref().is_none_or(|fingerprint|
            fingerprint.algorithm != Algorithm::Sha256 as i32 || fingerprint.digest.len() != 32) {
        return Err("Exact source requires its original catalog deployment".into());
    }
    Ok(())
}

pub(crate) fn open_original_source(
    uri: *const c_char, version: *const c_char, object_size: u64, scope: *const u8,
    catalog: *const u8, catalog_len: usize, tenant: *const c_char,
    publication: Option<(PublishedFormat, *const c_char)>,
    owner: impl FnOnce(&str, &str) -> Result<(FilesystemSourceContext, S3Session), String>,
) -> *mut PangrovaFsVersionReader {
    ffi_guard!("source_version_reader_open", ptr::null_mut(), {
        let result = (|| -> Result<PangrovaFsVersionReader, String> {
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
            require_catalog(&catalog, connector)?;
            let (scoped, session) = owner(uri, tenant)?;
            scoped.require_binding(&catalog, tenant)?;
            let table_root = publication.map(|(format, ptr)| unsafe { text(ptr) }.map(|root| (format, root))).transpose()?;
            scoped.require_file_revision_scope(uri, unsafe { std::slice::from_raw_parts(scope, 32) }, table_root)?;
            if !valid_version(version) || version.contains(' ') {
                return Err("Ordinary source lacks its exact original version".into());
            }
            scoped.require_uri(uri, None)?;
            // The original shared filesystem runtime and actual version reader; no Lance SDK registry.
            let runtime = pangrova_native_filesystem::runtime()?;
            let reader = runtime.block_on(session.open_exact_version_reader(uri, version, object_size))?;
            Ok(PangrovaFsVersionReader::from_exact(reader, runtime))
        })();
        match result {
            Ok(reader) => Box::into_raw(Box::new(reader)),
            Err(error) => { set_last_error(&error); ptr::null_mut() }
        }
    })
}

// The same ordinary exact source qualification, with no format-specific handle.
// Values mirror the fixed original ordinary/accepted publication profiles.
#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_source_version_reader_open(
    binding: *const u8, binding_len: usize, uri: *const c_char,
    version: *const c_char, object_size: u64, scope: *const u8, catalog: *const u8,
    catalog_len: usize, tenant: *const c_char, profile: u32, table_root: *const c_char,
) -> *mut PangrovaFsVersionReader {
    let publication = match profile {
        0 if table_root.is_null() => None,
        1 if !table_root.is_null() => Some((PublishedFormat::Iceberg, table_root)),
        2 if !table_root.is_null() => Some((PublishedFormat::Paimon, table_root)),
        _ => return ptr::null_mut(),
    };
    open_original_source(uri, version, object_size, scope, catalog, catalog_len, tenant, publication,
        |uri, tenant| {
            if binding.is_null() || binding_len == 0 || binding_len > 64 * 1024 {
                return Err("Worker-local storage binding violates its pointer/size contract".into());
            }
            let owner = FilesystemSourceContext::decode(unsafe { std::slice::from_raw_parts(binding, binding_len) })?;
            owner.require_uri(uri, Some(tenant))?;
            let runtime = pangrova_native_filesystem::runtime()?;
            let session = S3Session::new(owner.warehouse.clone(), owner.options.clone(), runtime)?;
            Ok((owner, session))
        })
}
