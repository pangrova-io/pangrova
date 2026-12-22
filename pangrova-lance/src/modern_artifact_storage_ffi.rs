//! Existing scoped immutable S3 artifact operations in the single modern SDK
//! graph. Publication and durable original-attempt custody remain outside
//! this transport adapter; no latest-version inference or physical cleanup.

use std::{ffi::c_char, ptr, slice};

#[cfg(test)]
use sha2::{Digest, Sha256};

use crate::{
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage},
    physical_payload::{NativePayload, OwnedPayload},
};

use crate::source_version_ffi::text;

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_artifact_put_versioned(
    storage: *const LanceCStorage, uri: *const c_char,
    expected_sha256: *const u8, payload: NativePayload, out_version: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        // Adopt the original Native allocation on entry, including failure.
        let owned = unsafe { OwnedPayload::take(payload)? };
        if out_version.is_null() || expected_sha256.is_null() {
            return Err("Missing artifact version receipt or checksum".into());
        }
        unsafe { *out_version = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 }; }
        let uri = unsafe { text(uri)? };
        let scoped = scoped_storage(storage, uri, None)?;
        let version = scoped.scoped_s3_session()?.put_versioned(uri,
            unsafe { slice::from_raw_parts(expected_sha256, 32) }, owned)?;
        unsafe { *out_version = into_c_buffer(version); }
        Ok(0)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_artifact_read_version_range(
    storage: *const LanceCStorage, uri: *const c_char, version: *const c_char,
    object_size: u64, offset: u64, length: u64, out_buffer: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if out_buffer.is_null() {
            return Err("Missing artifact read buffer".into());
        }
        unsafe { *out_buffer = LanceCBuffer { data: ptr::null_mut(), len: 0, capacity: 0 }; }
        let uri = unsafe { text(uri)? };
        let version = unsafe { text(version)? };
        let scoped = scoped_storage(storage, uri, None)?;
        let bytes = scoped.scoped_s3_session()?.read_version_range(uri, version, object_size, offset, length)?;
        unsafe { *out_buffer = into_c_buffer(bytes); }
        Ok(0)
    })
}

#[cfg(test)]
#[path = "../sdk-tests/modern-catalog/src/modern_artifact_storage_ffi_tests.rs"]
mod tests;
