//! Ordinary same-provider ABI stat/read through the actual released SDK,
//! using only the isolated positive historical endpoint fixture.
use super::*;
use crate::exact_version_range::tests::{historical_fixture, OFFSET, SIZE, VERSION};
use sha2::{Digest, Sha256};
use std::ffi::CStr;

fn original_scope(endpoint: &str) -> [u8; 32] {
    // Exact same original Java ObjectLocation route framing. This endpoint
    // is dynamically allocated by the local ordinary test, never ambient.
    let mut hash = Sha256::new();
    for value in [
        "pangrova-object-route-v1", "managed-source-v2", "S3", "bucket", "warehouse",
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
