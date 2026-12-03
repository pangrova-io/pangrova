//! Scoped immutable artifact I/O. The only delete authority is the version
//! returned by this exact conditional create, never a subsequent HEAD.
use super::{get_or_create_runtime, into_c_buffer, scoped_storage, set_last_error,
    LanceCBuffer, LanceCStorage};
use crate::physical_payload::{NativePayload, OwnedPayload};
use object_store::{ObjectStore, PutMode, PutOptions};
use sha2::{Digest, Sha256};
use std::{ffi::CStr, os::raw::c_char, ptr, sync::Arc};
use tokio::runtime::Runtime;

const MAX_PUT_BYTES: usize = 64 * 1024 * 1024;
use crate::exact_version_range::{ExactStatFailure, ExactVersionReader, MAX_RANGE_BYTES,
    MAX_STAT_ETAG_BYTES, MAX_STAT_VERSION_BYTES};
use crate::canonical::pangrova::protocol::v2::{CatalogExecutionBinding, checksum::Algorithm};
use prost::Message;
use crate::storage::PublishedFormat;

fn valid_version(version: &str) -> bool {
    !version.trim().is_empty() && version != "null" && version.len() <= 1024 && !version.chars().any(char::is_control)
}

// C strings are borrowed only for this synchronous, joined operation.
unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, String> {
    if value.is_null() { return Err("Missing scoped artifact I/O parameter".into()); }
    CStr::from_ptr(value).to_str().map_err(|_| "Invalid artifact I/O UTF-8".into())
}

#[no_mangle]
pub extern "C" fn lance_ffi_artifact_put_versioned(
    storage: *const LanceCStorage, uri: *const c_char,
    expected_sha256: *const u8, payload: NativePayload, out_version: *mut LanceCBuffer,
) -> i32 {
    ffi_guard!("artifact_put_versioned", -1, {
        // Transfer ownership on entry even if subsequent validation fails.
        let owned = match unsafe { OwnedPayload::take(payload) } {
            Ok(value) => value,
            Err(error) => { set_last_error(&error); return -1; }
        };
        if out_version.is_null() || expected_sha256.is_null() {
            set_last_error("Missing artifact version receipt or checksum");
            return -1;
        }
        unsafe { *out_version = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 }; }
        let result = (|| -> Result<String, String> {
            let uri = unsafe { text(uri)? };
            if !uri.starts_with("s3://") || owned.as_ref().len() > MAX_PUT_BYTES
                || Sha256::digest(owned.as_ref()).as_slice() != unsafe { std::slice::from_raw_parts(expected_sha256, 32) } {
                return Err("Artifact create requires a bounded exact S3 payload".into());
            }
            let scoped = scoped_storage(storage, uri, None)?;
            get_or_create_runtime().block_on(async {
                let (store, path) = scoped.artifact_s3(uri)
                    .map_err(|_| "Cannot resolve scoped artifact storage")?;
                let result = store.put_opts(&path, owned.into_bytes().into(),
                    PutOptions::from(PutMode::Create)).await
                    .map_err(|_| "Immutable artifact create was not acknowledged")?;
                // A missing version can mean the write happened on an unversioned
                // bucket. Hold unknown; no overwrite, HEAD inference, or deletion.
                result.version.filter(|value| valid_version(value))
                    .ok_or("Immutable artifact create returned no authoritative version".into())
            })
        })();
        match result {
            Ok(version) => { unsafe { *out_version = into_c_buffer(version.into_bytes()); } 0 }
            Err(error) => { set_last_error(&error); -1 }
        }
    })
}

#[no_mangle]
pub extern "C" fn lance_ffi_artifact_read_version_range(
    storage: *const LanceCStorage, uri: *const c_char, version: *const c_char,
    object_size: u64, offset: u64, length: u64, out_buffer: *mut LanceCBuffer,
) -> i32 {
    ffi_guard!("artifact_read_version_range", -1, {
        if out_buffer.is_null() { set_last_error("Missing artifact read buffer"); return -1; }
        unsafe { *out_buffer = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 }; }
        let result = (|| -> Result<Vec<u8>, String> {
            let uri = unsafe { text(uri)? };
            let version = unsafe { text(version)? };
            let count = usize::try_from(length).map_err(|_| "Artifact range overflow")?;
            if !uri.starts_with("s3://") || !valid_version(version) || count == 0
                || count > MAX_RANGE_BYTES || offset > object_size || length > object_size - offset {
                return Err("Invalid exact versioned artifact range".into());
            }
            let scoped = scoped_storage(storage, uri, None)?;
            get_or_create_runtime().block_on(async {
                let reader = scoped.open_exact_version_reader(uri, version, object_size).await?;
                let mut bytes = vec![0; count];
                reader.read(offset, &mut bytes).await?;
                Ok(bytes)
            })
        })();
        match result {
            Ok(bytes) => { unsafe { *out_buffer = into_c_buffer(bytes); } 0 }
            Err(error) => { set_last_error(&error); -1 }
        }
    })
}

/// A read-only exact version lease. The owning C++ ReadFile keeps this alive
/// over synchronous calls; the provider client and original route are reused.
pub struct LanceCVersionReader {
    reader: ExactVersionReader,
    runtime: Arc<Runtime>,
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
            let runtime = get_or_create_runtime();
            let reader = runtime.block_on(scoped.open_exact_version_reader(uri, version, object_size))?;
            Ok(LanceCVersionReader { reader, runtime })
        })();
        match result {
            Ok(reader) => Box::into_raw(Box::new(reader)),
            Err(error) => { set_last_error(&error); ptr::null_mut() }
        }
    })
}

#[no_mangle]
pub extern "C" fn lance_ffi_version_reader_read(
    reader: *const LanceCVersionReader, offset: u64, destination: *mut u8, count: usize,
) -> i32 {
    match lance_ffi_version_reader_read_with_timeout(reader, offset, destination, count, 30_000) {
        0 => 0,
        _ => -1,
    }
}

#[no_mangle]
pub extern "C" fn lance_ffi_version_reader_read_with_timeout(
    reader: *const LanceCVersionReader, offset: u64, destination: *mut u8, count: usize, timeout_ms: u64,
) -> i32 {
    ffi_guard!("version_reader_read", -1, {
        if reader.is_null() || destination.is_null() || count == 0 || count > MAX_RANGE_BYTES {
            set_last_error("Invalid scoped exact source read buffer");
            return -1;
        }
        // This call consumes no ownership and always joins before return.
        // The C++ caller owns the preallocated range and discards it on error.
        let reader = unsafe { &*reader };
        let destination = unsafe { std::slice::from_raw_parts_mut(destination, count) };
        if timeout_ms == 0 {
            set_last_error("Scoped exact read deadline expired");
            return -2;
        }
        // The read future borrows the destination. Dropping it on expiration
        // ends its access before returning the buffer to the synchronous caller.
        let timeout = std::time::Duration::from_millis(timeout_ms.min(30_000));
        match reader.runtime.block_on(async {
            tokio::time::timeout(timeout, reader.reader.read(offset, destination)).await
        }) {
            Ok(Ok(())) => 0,
            Ok(Err(error)) => { set_last_error(&error); -1 }
            Err(_) => { set_last_error("Scoped exact read deadline expired"); -2 }
        }
    })
}

// Fixed, bounded C ABI metadata. A zero ETag length means the provider did
// not return an ETag; version and Last-Modified are required on success.
#[repr(C)]
pub struct LanceCObjectStat {
    size: u64,
    last_modified_seconds: i64,
    version_len: u32,
    etag_len: u32,
    version: [u8; MAX_STAT_VERSION_BYTES],
    etag: [u8; MAX_STAT_ETAG_BYTES],
}

impl LanceCObjectStat {
    fn empty() -> Self {
        Self { size: 0, last_modified_seconds: 0, version_len: 0, etag_len: 0,
            version: [0; MAX_STAT_VERSION_BYTES], etag: [0; MAX_STAT_ETAG_BYTES] }
    }
}

#[no_mangle]
pub extern "C" fn lance_ffi_version_reader_stat(
    reader: *const LanceCVersionReader, timeout_ms: u64, out: *mut LanceCObjectStat,
) -> i32 {
    ffi_guard!("version_reader_stat", -1, {
        if out.is_null() {
            set_last_error("Missing scoped exact object stat output");
            return -1;
        }
        unsafe { out.write(LanceCObjectStat::empty()); }
        if reader.is_null() {
            set_last_error("Missing scoped exact object reader");
            return -1;
        }
        if timeout_ms == 0 {
            set_last_error("Scoped exact metadata deadline expired");
            return -2;
        }
        let reader = unsafe { &*reader };
        match reader.runtime.block_on(reader.reader.stat(std::time::Duration::from_millis(timeout_ms))) {
            Ok(observed) => {
                let mut result = LanceCObjectStat::empty();
                result.size = observed.size;
                result.last_modified_seconds = observed.last_modified_seconds;
                let version = observed.version.as_bytes();
                result.version[..version.len()].copy_from_slice(version);
                result.version_len = version.len() as u32;
                if let Some(etag) = observed.etag {
                    let bytes = etag.as_bytes();
                    result.etag[..bytes.len()].copy_from_slice(bytes);
                    result.etag_len = bytes.len() as u32;
                }
                unsafe { out.write(result); }
                0
            }
            Err(failure) => {
                // These internal C ABI statuses carry no signed URL or provider diagnostic.
                let (status, message) = match failure {
                    ExactStatFailure::Transport => (-1, "Exact metadata transport unconfirmed"),
                    ExactStatFailure::Deadline => (-2, "Exact metadata deadline expired"),
                    ExactStatFailure::Authorization => (-3, "Exact metadata authorization denied"),
                    ExactStatFailure::Response => (-4, "Exact metadata response unconfirmed"),
                };
                set_last_error(message);
                status
            }
        }
    })
}

#[no_mangle]
pub extern "C" fn lance_ffi_version_reader_close(reader: *mut LanceCVersionReader) {
    if !reader.is_null() { drop(unsafe { Box::from_raw(reader) }); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{
        ObjectStoreExecutionBinding, S3ExecutionSettings,
    };
    use std::ffi::{c_void, CString};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn receipt_requires_real_provider_version() {
        assert!(valid_version("opaque-provider-version"));
        for version in ["", "null", "   ", "v\0"] { assert!(!valid_version(version)); }
        assert!(!valid_version(&"v".repeat(1025)));
    }

    // Real pinned object_store SDK protocol calls over a loopback HTTP fixture.
    // The fixture is not a claim of MinIO/S3 provider conformance.
    fn request(stream: &mut TcpStream) -> (String, Vec<u8>) {
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut reader = BufReader::new(stream);
        let mut header = String::new();
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).unwrap() > 0);
            if line == "\r\n" { break; }
            header.push_str(&line);
        }
        let length = header.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
        }).unwrap_or(0);
        let mut payload = vec![0; length];
        reader.read_exact(&mut payload).unwrap();
        (header, payload)
    }

    fn fixture_storage(listener: &TcpListener) -> LanceCStorage {
        let wire = ObjectStoreExecutionBinding {
            catalog: Some(CatalogExecutionBinding {
                catalog_name: "lake".into(), connector_provider: "lance".into(),
                catalog_incarnation_id: "fixture".into(), catalog_revision: 1,
                ..Default::default()
            }),
            tenant_id: "tenant".into(),
            warehouse_uri: "s3://test-bucket/warehouse".into(),
            s3: Some(S3ExecutionSettings {
                endpoint: format!("http://{}", listener.local_addr().unwrap()),
                region: "test-region".into(), path_style_access: true,
                tls_enabled: false, access_key: "fixture-access".into(),
                secret_key: "fixture-secret".into(), security_token: String::new(),
            }),
            oss: None,
        };
        LanceCStorage { context: crate::StorageContext::decode(&wire.encode_to_vec()).unwrap() }
    }

    unsafe extern "C" fn release(owner: *mut c_void) {
        drop(Box::from_raw(owner.cast::<Vec<u8>>()));
    }

    fn put(storage: &LanceCStorage, uri: &CString, data: &[u8]) -> (i32, Option<String>) {
        let digest = Sha256::digest(data);
        let mut owner = Box::new(data.to_vec());
        let payload = NativePayload {
            data: owner.as_mut_ptr(), len: owner.len(),
            owner: Box::into_raw(owner).cast(), release: Some(release),
        };
        let mut output = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 };
        let status = lance_ffi_artifact_put_versioned(storage, uri.as_ptr(),
            digest.as_ptr(), payload, &mut output);
        let version = if output.data.is_null() { None } else {
            Some(String::from_utf8(unsafe { std::slice::from_raw_parts(output.data, output.len) }.to_vec()).unwrap())
        };
        crate::lance_ffi_buffer_free(output);
        (status, version)
    }

    #[test]
    fn actual_sdk_conditional_put_returns_only_acknowledged_version_and_pins_ranges() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let storage = fixture_storage(&listener);
        let server = thread::spawn(move || {
            let (mut first, _) = listener.accept().unwrap();
            let (header, payload) = request(&mut first);
            assert!(header.starts_with("PUT /test-bucket/warehouse/dataset/object HTTP/1.1"));
            assert!(header.to_ascii_lowercase().contains("if-none-match: *"));
            assert_eq!(payload, b"abcd");
            write!(first, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"etag\"\r\nx-amz-version-id: ack-version\r\nConnection: close\r\n\r\n").unwrap();
            drop(first);
            let (mut second, _) = listener.accept().unwrap();
            let (header, _) = request(&mut second);
            assert!(header.starts_with("GET /test-bucket/warehouse/dataset/object?"));
            assert!(header.contains("versionId=ack-version"));
            assert!(header.to_ascii_lowercase().contains("range: bytes=1-2"));
            write!(second, "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 1-2/4\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"etag\"\r\nx-amz-version-id: ack-version\r\nConnection: close\r\n\r\nbc").unwrap();
        });
        let uri = CString::new("s3://test-bucket/warehouse/dataset/object").unwrap();
        let (status, version) = put(&storage, &uri, b"abcd");
        assert_eq!(status, 0);
        assert_eq!(version.as_deref(), Some("ack-version"));
        let version = CString::new(version.unwrap()).unwrap();
        let mut output = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 };
        assert_eq!(lance_ffi_artifact_read_version_range(&storage, uri.as_ptr(), version.as_ptr(),
            4, 1, 2, &mut output), 0);
        assert_eq!(unsafe { std::slice::from_raw_parts(output.data, output.len) }, b"bc");
        crate::lance_ffi_buffer_free(output);
        server.join().unwrap();
    }

    #[test]
    fn unversioned_ack_is_held_without_head_or_overwrite_inference() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let storage = fixture_storage(&listener);
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let (header, payload) = request(&mut stream);
            assert!(header.to_ascii_lowercase().contains("if-none-match: *"));
            assert_eq!(payload, b"abcd");
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"etag\"\r\nConnection: close\r\n\r\n").unwrap();
            // Deliberately no second endpoint request. No HEAD can turn an
            // unversioned creation into a physical deletion authorization.
        });
        let uri = CString::new("s3://test-bucket/warehouse/dataset/object").unwrap();
        let (status, version) = put(&storage, &uri, b"abcd");
        assert_eq!(status, -1);
        assert!(version.is_none());
        server.join().unwrap();
    }

    #[test]
    fn original_source_lease_fences_scope_and_tenant_then_reads_actual_original_version() {
        verify_original_source_lease(None);
    }

    #[test]
    fn iceberg_publication_lease_reads_original_version_only_under_its_exact_table_root() {
        verify_original_source_lease(Some(PublishedFormat::Iceberg));
    }

    #[test]
    fn paimon_publication_lease_reads_the_original_version_in_its_own_namespace() {
        verify_original_source_lease(Some(PublishedFormat::Paimon));
    }

    fn verify_original_source_lease(published: Option<PublishedFormat>) {
        use crate::canonical::pangrova::protocol::v2::Checksum;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let catalog = CatalogExecutionBinding {
            catalog_name: "lake".into(), connector_provider: published.map_or("iceberg", PublishedFormat::connector).into(),
            catalog_incarnation_id: "instance".into(), catalog_revision: 1,
            configuration_fingerprint: Some(Checksum {
                algorithm: Algorithm::Sha256 as i32, digest: vec![1; 32],
            }),
        };
        let encoded_catalog = catalog.encode_to_vec();
        let wire = ObjectStoreExecutionBinding {
            catalog: Some(catalog), tenant_id: "tenant".into(),
            warehouse_uri: "s3://test-bucket/warehouse".into(),
            s3: Some(S3ExecutionSettings {
                endpoint: endpoint.clone(), region: "test-region".into(),
                path_style_access: true, tls_enabled: false,
                access_key: "fixture-access".into(), secret_key: "fixture-secret".into(),
                security_token: String::new(),
            }),
            oss: None,
        };
        let storage = LanceCStorage { context: crate::StorageContext::decode(&wire.encode_to_vec()).unwrap() };
        let mut digest = Sha256::new();
        let (profile, prefix) = match published {
            None => ("ordinary-source-file-v1", "warehouse"),
            Some(PublishedFormat::Iceberg) => ("iceberg-warehouse", "warehouse/t"),
            Some(PublishedFormat::Paimon) => ("paimon-retained-source-v1", "warehouse/t"),
        };
        for field in ["pangrova-object-route-v1", profile, "S3",
                "test-bucket", prefix, &endpoint, "test-region", prefix, "true", "", ""] {
            digest.update((field.len() as u32).to_be_bytes());
            digest.update(field.as_bytes());
        }
        let scope = digest.finalize();
        let uri = CString::new("s3://test-bucket/warehouse/t/data.parquet").unwrap();
        let version = CString::new("old").unwrap();
        let tenant = CString::new("tenant").unwrap();
        let other = CString::new("other-tenant").unwrap();
        let open_at = |root: *const c_char, scope: &[u8], tenant: &CString| {
            let open = match published {
                Some(PublishedFormat::Paimon) => lance_ffi_paimon_source_version_reader_open,
                _ => lance_ffi_iceberg_source_version_reader_open,
            };
            open(&storage, uri.as_ptr(), version.as_ptr(), 4,
                scope.as_ptr(), encoded_catalog.as_ptr(), encoded_catalog.len(), tenant.as_ptr(), root)
        };
        let root = CString::new("s3://test-bucket/warehouse/t").unwrap();
        let open = |scope: &[u8], tenant: &CString| {
            if published.is_some() {
                open_at(root.as_ptr(), scope, tenant)
            } else {
                lance_ffi_source_version_reader_open(&storage, uri.as_ptr(), version.as_ptr(), 4,
                    scope.as_ptr(), encoded_catalog.as_ptr(), encoded_catalog.len(), tenant.as_ptr())
            }
        };
        assert!(open_at(ptr::null(), &scope, &tenant).is_null());
        for wrong in ["s3://test-bucket/warehouse/t/", "s3://test-bucket/warehouse/other",
                "s3://test-bucket/warehouse", "s3://test-bucket/warehouse/t/data.parquet"] {
            let wrong = CString::new(wrong).unwrap();
            assert!(open_at(wrong.as_ptr(), &scope, &tenant).is_null());
        }
        if published == Some(PublishedFormat::Paimon) {
            assert!(lance_ffi_iceberg_source_version_reader_open(&storage, uri.as_ptr(), version.as_ptr(), 4,
                scope.as_ptr(), encoded_catalog.as_ptr(), encoded_catalog.len(), tenant.as_ptr(), root.as_ptr()).is_null());
        }
        assert!(open(&[0; 32], &tenant).is_null());
        assert!(open(scope.as_slice(), &other).is_null());
        let reader = open(scope.as_slice(), &tenant);
        assert!(!reader.is_null());
        listener.set_nonblocking(true).unwrap();
        assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        listener.set_nonblocking(false).unwrap();
        let server = thread::spawn(move || {
            let (mut head, _) = listener.accept().unwrap();
            let (header, payload) = request(&mut head);
            assert!(header.starts_with("HEAD /test-bucket/warehouse/t/data.parquet?versionId=old HTTP/1.1"));
            assert!(!header.to_ascii_lowercase().contains("\r\nrange:"));
            assert!(payload.is_empty());
            write!(head, "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nx-amz-version-id: old\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nETag: \"old-etag\"\r\nConnection: close\r\n\r\n").unwrap();
            drop(head);
            let (mut stream, _) = listener.accept().unwrap();
            let (header, _) = request(&mut stream);
            assert!(header.starts_with("GET /test-bucket/warehouse/t/data.parquet?versionId=old HTTP/1.1"));
            assert!(header.to_ascii_lowercase().contains("range: bytes=1-2"));
            write!(stream, "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 1-2/4\r\nx-amz-version-id: old\r\nConnection: close\r\n\r\nbc").unwrap();
            if published.is_some() {
                // Send only the first byte of a legitimate response and hold
                // the connection past the caller's deadline.
                let (mut stalled, _) = listener.accept().unwrap();
                let (header, _) = request(&mut stalled);
                assert!(header.starts_with("GET /test-bucket/warehouse/t/data.parquet?versionId=old "));
                write!(stalled, "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 1-2/4\r\nx-amz-version-id: old\r\n\r\nb").unwrap();
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        });
        assert_eq!(std::mem::size_of::<LanceCObjectStat>(), 5144);
        let mut observed = LanceCObjectStat::empty();
        assert_eq!(lance_ffi_version_reader_stat(reader, 0, &mut observed), -2);
        assert_eq!(observed.version_len, 0);
        assert_eq!(lance_ffi_version_reader_stat(reader, 3000, &mut observed), 0);
        assert_eq!((observed.size, observed.last_modified_seconds), (4, 1445412480));
        assert_eq!(&observed.version[..observed.version_len as usize], b"old");
        assert_eq!(&observed.etag[..observed.etag_len as usize], b"\"old-etag\"");
        let mut bytes = [0u8; 2];
        assert_eq!(lance_ffi_version_reader_read(reader, 3, bytes.as_mut_ptr(), 2), -1);
        assert_eq!(lance_ffi_version_reader_read(reader, 1, bytes.as_mut_ptr(), 2), 0);
        assert_eq!(&bytes, b"bc");
        assert_eq!(lance_ffi_version_reader_read_with_timeout(reader, 1, bytes.as_mut_ptr(), 2, 0), -2);
        if published.is_some() {
            assert_eq!(lance_ffi_version_reader_read_with_timeout(reader, 1, bytes.as_mut_ptr(), 2, 500), -2);
        }
        lance_ffi_version_reader_close(reader);
        server.join().unwrap();
    }

}
