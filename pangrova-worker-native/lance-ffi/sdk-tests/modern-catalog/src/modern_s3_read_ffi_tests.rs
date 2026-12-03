//! Ordinary same-provider ABI stat/read through the actual released SDK,
//! using only the isolated positive historical endpoint fixture.
use super::*;
use crate::exact_version_range::tests::{historical_fixture, pooled_historical_fixture, OFFSET, SIZE, VERSION};
use sha2::{Digest, Sha256};
use std::ffi::CStr;

fn original_scope(endpoint: &str) -> [u8; 32] {
    profile_scope(endpoint, "managed-source-v2")
}

fn profile_scope(endpoint: &str, profile: &str) -> [u8; 32] {
    // Exact same original Java ObjectLocation route framing. This endpoint
    // is dynamically allocated by the local ordinary test, never ambient.
    let mut hash = Sha256::new();
    for value in [
        "pangrova-object-route-v1", profile, "S3", "bucket", "warehouse",
        endpoint, "us-east-1", "warehouse", "true", "", "",
    ] {
        hash.update((value.len() as u32).to_be_bytes());
        hash.update(value.as_bytes());
    }
    hash.finalize().into()
}

fn error() -> String {
    unsafe { CStr::from_ptr(lance_ffi_last_error()) }.to_string_lossy().into_owned()
}

#[test]
fn modern_managed_original_s3_abi_retains_stat_and_large_range_semantics() {
    assert_eq!(std::mem::size_of::<LanceCModernS3ReadRoute>(), 192);
    assert_eq!(std::mem::offset_of!(LanceCModernS3ReadRoute, scope_sha256), 144);
    historical_fixture(|endpoint| {
        let route = LanceCModernS3ReadRoute {
            root_uri: LanceCModernText::view("s3://bucket/warehouse"),
            bucket: LanceCModernText::view("bucket"),
            object_key: LanceCModernText::view("warehouse/file.lance"),
            endpoint: LanceCModernText::view(endpoint),
            region: LanceCModernText::view("us-east-1"),
            access_key_id: LanceCModernText::view("fixture-access"),
            secret_access_key: LanceCModernText::view("fixture-secret"),
            session_token: LanceCModernText::view("fixture-session"),
            version: LanceCModernText::view(VERSION),
            scope_sha256: original_scope(endpoint),
            object_size: SIZE,
            path_style: 1,
            tls: 0,
        };
        let reader = unsafe { lance_modern_s3_managed_version_reader_open(&route) };
        assert!(!reader.is_null(), "{}", error());
        let mut observed = LanceCObjectStat::default();
        assert_eq!(unsafe { lance_ffi_version_reader_stat(reader, 5_000, &mut observed) }, 0,
            "{}", error());
        assert_eq!(observed.size, SIZE);
        assert_eq!(&observed.version[..observed.version_len as usize], VERSION.as_bytes());
        assert_eq!(observed.last_modified_seconds, 1445412480);
        assert_eq!(&observed.etag[..observed.etag_len as usize], b"\"original-etag\"");
        let mut bytes = [0u8; 4];
        assert_eq!(unsafe {
            lance_ffi_version_reader_read_with_timeout(reader, OFFSET, bytes.as_mut_ptr(), bytes.len(), 5_000)
        }, 0, "{}", error());
        assert_eq!(bytes, *b"old!");
        unsafe { lance_ffi_version_reader_close(reader); }
    });
}

#[test]
fn modern_original_members_share_one_official_sdk_connection_after_session_close() {
    assert_eq!(std::mem::size_of::<LanceCModernS3ReadOriginal>(), 72);
    assert_eq!(std::mem::offset_of!(LanceCModernS3ReadOriginal, scope_sha256), 32);
    pooled_historical_fixture(|endpoint| {
        let scope = original_scope(endpoint);
        let seed = LanceCModernS3ReadRoute {
            root_uri: LanceCModernText::view("s3://bucket/warehouse"),
            bucket: LanceCModernText::view("bucket"),
            object_key: LanceCModernText::view("warehouse/file.lance"),
            endpoint: LanceCModernText::view(endpoint),
            region: LanceCModernText::view("us-east-1"),
            access_key_id: LanceCModernText::view("fixture-access"),
            secret_access_key: LanceCModernText::view("fixture-secret"),
            session_token: LanceCModernText::view("fixture-session"),
            version: LanceCModernText::view(VERSION),
            scope_sha256: scope,
            object_size: SIZE,
            path_style: 1,
            tls: 0,
        };
        let mut session = unsafe { lance_modern_s3_managed_session_open(&seed) };
        assert!(!session.is_null(), "{}", error());
        let mut readers = Vec::new();
        for (key, version, payload) in [
            ("warehouse/file.lance", VERSION, *b"old!"),
            ("warehouse/second.lance", "ordinary-historical-8", *b"new!"),
        ] {
            let original = LanceCModernS3ReadOriginal {
                object_key: LanceCModernText::view(key),
                version: LanceCModernText::view(version),
                scope_sha256: scope,
                object_size: SIZE,
            };
            let reader = unsafe { lance_modern_s3_managed_session_reader_open(session, &original) };
            assert!(!reader.is_null(), "{}", error());
            readers.push((reader, version, payload));
        }
        // Existing original readers retain the same pool; closing this
        // local construction session does not revoke their owning task.
        unsafe { lance_modern_s3_managed_session_close(&mut session); }
        assert!(session.is_null());
        let original_runtime = unsafe { &*readers[0].0 }.runtime.clone();
        // Use the real existing Native runtime lifecycle. Retained exact
        // readers preserve their original runtime even across re-init.
        crate::modern_read_ffi::lance_ffi_runtime_shutdown();
        assert_eq!(crate::modern_read_ffi::lance_ffi_runtime_init(), 0);
        let current = runtime().unwrap();
        assert!(!Arc::ptr_eq(&original_runtime, &current));
        for (reader, version, payload) in readers {
            assert!(Arc::ptr_eq(&unsafe { &*reader }.runtime, &original_runtime));
            let mut observed = LanceCObjectStat::default();
            assert_eq!(unsafe { lance_ffi_version_reader_stat(reader, 5_000, &mut observed) }, 0, "{}", error());
            assert_eq!(observed.size, SIZE);
            assert_eq!(&observed.version[..observed.version_len as usize], version.as_bytes());
            let mut bytes = [0u8; 4];
            assert_eq!(unsafe { lance_ffi_version_reader_read_with_timeout(
                reader, OFFSET, bytes.as_mut_ptr(), bytes.len(), 5_000) }, 0, "{}", error());
            assert_eq!(bytes, payload);
            unsafe { lance_ffi_version_reader_close(reader); }
        }
    });
}

// Exercise each existing source profile against the actual released SDK and
// the same historical stat/range endpoint used by the managed Reader.
fn verify_original_source(profile: u32, name: &str, root: &str) {
    historical_fixture(|endpoint| {
        let route = LanceCModernS3ReadRoute {
            root_uri: LanceCModernText::view(root),
            bucket: LanceCModernText::view("bucket"),
            object_key: LanceCModernText::view("warehouse/file.lance"),
            endpoint: LanceCModernText::view(endpoint),
            region: LanceCModernText::view("us-east-1"),
            access_key_id: LanceCModernText::view("fixture-access"),
            secret_access_key: LanceCModernText::view("fixture-secret"),
            session_token: LanceCModernText::view("fixture-session"),
            version: LanceCModernText::view(VERSION),
            scope_sha256: profile_scope(endpoint, name),
            object_size: SIZE,
            path_style: 1,
            tls: 0,
        };
        let reader = unsafe { lance_modern_s3_source_version_reader_open(&route, profile) };
        assert!(!reader.is_null(), "{}", error());
        let mut observed = LanceCObjectStat::default();
        assert_eq!(unsafe { lance_ffi_version_reader_stat(reader, 5_000, &mut observed) }, 0, "{}", error());
        assert_eq!(observed.size, SIZE);
        assert_eq!(&observed.version[..observed.version_len as usize], VERSION.as_bytes());
        assert_eq!(observed.last_modified_seconds, 1445412480);
        assert_eq!(&observed.etag[..observed.etag_len as usize], b"\"original-etag\"");
        let mut bytes = [0u8; 4];
        assert_eq!(unsafe { lance_ffi_version_reader_read_with_timeout(
            reader, OFFSET, bytes.as_mut_ptr(), bytes.len(), 5_000) }, 0, "{}", error());
        assert_eq!(bytes, *b"old!");
        unsafe { lance_ffi_version_reader_close(reader); }
    });
}

#[test]
fn modern_ordinary_source_preserves_original_warehouse_trailing_separator() {
    verify_original_source(1, "ordinary-source-file-v1", "s3://bucket/warehouse/");
}

#[test]
fn modern_iceberg_source_preserves_original_publication_root() {
    verify_original_source(2, "iceberg-warehouse", "s3://bucket/warehouse");
}

#[test]
fn modern_paimon_source_preserves_original_publication_root() {
    verify_original_source(3, "paimon-retained-source-v1", "s3://bucket/warehouse");
}
