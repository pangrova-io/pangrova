//! Scoped immutable artifact I/O. The only delete authority is the version
//! returned by this exact conditional create, never a subsequent HEAD.
use super::{get_or_create_runtime, into_c_buffer, scoped_storage, set_last_error,
    LanceCBuffer, LanceCStorage};
use crate::physical_payload::{NativePayload, OwnedPayload};
use futures::StreamExt;
use object_store::{GetOptions, GetRange, ObjectStore, PutMode, PutOptions};
use sha2::{Digest, Sha256};
use std::{ffi::CStr, os::raw::c_char, ptr};

const MAX_PUT_BYTES: usize = 64 * 1024 * 1024;
const MAX_RANGE_BYTES: usize = 8 * 1024 * 1024;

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
            let start = usize::try_from(offset).map_err(|_| "Artifact range overflow")?;
            let count = usize::try_from(length).map_err(|_| "Artifact range overflow")?;
            let end = start.checked_add(count).ok_or("Artifact range overflow")?;
            if !uri.starts_with("s3://") || !valid_version(version) || count == 0
                || count > MAX_RANGE_BYTES || end as u64 > object_size {
                return Err("Invalid exact versioned artifact range".into());
            }
            let scoped = scoped_storage(storage, uri, None)?;
            get_or_create_runtime().block_on(async {
                let (store, path) = scoped.artifact_s3(uri)
                    .map_err(|_| "Cannot resolve scoped artifact storage")?;
                let response = store.get_opts(&path, GetOptions {
                    version: Some(version.to_owned()),
                    range: Some(GetRange::Bounded(start..end)),
                    ..Default::default()
                }).await.map_err(|_| "Exact artifact version range was not acknowledged")?;
                if response.meta.version.as_deref() != Some(version)
                    || response.meta.size as u64 != object_size || response.range != (start..end) {
                    return Err("Artifact response differs from its exact version and range".into());
                }
                let mut stream = response.into_stream();
                let mut bytes = Vec::with_capacity(count);
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(|_| "Exact artifact version range failed")?;
                    if chunk.len() > count - bytes.len() {
                        return Err("Artifact range exceeded its bounded response".into());
                    }
                    bytes.extend_from_slice(&chunk);
                }
                if bytes.len() != count { return Err("Incomplete exact artifact range".into()); }
                Ok(bytes)
            })
        })();
        match result {
            Ok(bytes) => { unsafe { *out_buffer = into_c_buffer(bytes); } 0 }
            Err(error) => { set_last_error(&error); -1 }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{
        CatalogExecutionBinding, ObjectStoreExecutionBinding, S3ExecutionSettings,
    };
    use prost::Message;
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
}
