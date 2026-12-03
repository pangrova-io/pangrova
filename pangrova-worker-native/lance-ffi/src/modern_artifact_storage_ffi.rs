//! Existing scoped immutable S3 artifact operations in the single modern SDK
//! graph. Publication and durable original-attempt custody remain outside
//! this transport adapter; no latest-version inference or physical cleanup.

use std::{ffi::{c_char, CStr}, ptr, slice};

use object_store::{ObjectStore, PutMode, PutOptions};
use sha2::{Digest, Sha256};

use crate::{
    exact_version_range::MAX_RANGE_BYTES,
    modern_read_ffi::ffi,
    modern_storage_ffi::{into_c_buffer, scoped_storage, LanceCBuffer, LanceCStorage},
    physical_payload::{NativePayload, OwnedPayload},
};

const MAX_PUT_BYTES: usize = 64 * 1024 * 1024;

fn valid_version(version: &str) -> bool {
    !version.trim().is_empty() && version != "null" && version.len() <= 1024
        && !version.chars().any(char::is_control)
}

// The input strings and Native payload remain valid through the existing
// synchronous, joined ABI. The storage owner validates the original scope.
unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, String> {
    if value.is_null() {
        return Err("Missing scoped artifact I/O parameter".into());
    }
    unsafe { CStr::from_ptr(value) }.to_str().map_err(|_| "Invalid artifact I/O UTF-8".into())
}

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
        if !uri.starts_with("s3://") || owned.as_ref().len() > MAX_PUT_BYTES
            || Sha256::digest(owned.as_ref()).as_slice() != unsafe { slice::from_raw_parts(expected_sha256, 32) }
        {
            return Err("Artifact create requires a bounded exact S3 payload".into());
        }
        let scoped = scoped_storage(storage, uri, None)?;
        let version = scoped.runtime().block_on(async {
            let (store, path) = scoped.artifact_s3(uri)?;
            // The scoped owner uses the same official conditional-create
            // backend with retry budget zero. Payload bytes pin the original
            // Native allocation rather than allocate another whole buffer.
            let result = store.put_opts(&path, owned.into_bytes().into(),
                PutOptions::from(PutMode::Create)).await
                .map_err(|_| "Immutable artifact create was not acknowledged".to_owned())?;
            result.version.filter(|value| valid_version(value))
                .ok_or_else(|| "Immutable artifact create returned no authoritative version".to_owned())
        })?;
        unsafe { *out_version = into_c_buffer(version.into_bytes()); }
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
        let count = usize::try_from(length).map_err(|_| "Artifact range overflow".to_owned())?;
        if !uri.starts_with("s3://") || !valid_version(version) || count == 0
            || count > MAX_RANGE_BYTES || offset > object_size || length > object_size - offset
        {
            return Err("Invalid exact versioned artifact range".into());
        }
        let scoped = scoped_storage(storage, uri, None)?;
        let bytes = scoped.runtime().block_on(async {
            let reader = scoped.open_exact_version_reader(uri, version, object_size).await?;
            let mut bytes = vec![0; count];
            reader.read(offset, &mut bytes).await?;
            Ok::<Vec<u8>, String>(bytes)
        })?;
        unsafe { *out_buffer = into_c_buffer(bytes); }
        Ok(0)
    })
}

#[cfg(test)]
#[path = "../sdk-tests/modern-catalog/src/modern_artifact_storage_ffi_tests.rs"]
mod tests;
