//! Existing canonical storage and returned buffer ownership on the one modern
//! SDK graph. The same StorageContext decodes original Worker-local authority;
//! SDK representation changes do not create another storage policy.
use std::{ffi::{c_char, CStr}, ptr, slice};

use crate::{modern_read_ffi::ffi, storage::StorageContext};

const MAX_CONTROL_BYTES: u64 = 64 * 1024 * 1024;

pub use pangrova_native_filesystem::ffi::PangrovaFsBuffer as LanceCBuffer;

pub(crate) fn into_c_buffer(bytes: Vec<u8>) -> LanceCBuffer {
    LanceCBuffer::from_vec(bytes)
}

// Canonical metadata is decoded once here; the returned pointer contains
// only the shared provider session, no Lance metadata/registry or SDK.
#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_s3_open(bytes: *const u8, length: usize)
        -> *mut pangrova_native_filesystem::ffi::PangrovaFsS3Storage {
    ffi(ptr::null_mut(), || {
        if bytes.is_null() || length == 0 || length > 64 * 1024 {
            return Err("Worker-local storage binding violates its pointer/size contract".into());
        }
        let context = StorageContext::decode(unsafe { slice::from_raw_parts(bytes, length) })?;
        Ok(Box::into_raw(Box::new(context.scoped_s3_session()?.clone())))
    })
}

pub struct LanceCStorage {
    context: StorageContext,
}

impl LanceCStorage {
    #[cfg(any(feature = "managed-dataset-abi", feature = "staged-writer"))]
    pub(crate) fn context(&self) -> &StorageContext { &self.context }
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_storage_open(bytes: *const u8, length: usize) -> *mut LanceCStorage {
    ffi(ptr::null_mut(), || {
        if bytes.is_null() || length == 0 || length > 64 * 1024 {
            return Err("Worker-local storage binding violates its pointer/size contract".into());
        }
        let context = StorageContext::decode(unsafe { slice::from_raw_parts(bytes, length) })?;
        Ok(Box::into_raw(Box::new(LanceCStorage { context })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_storage_close(storage: *mut LanceCStorage) {
    ffi((), || {
        if !storage.is_null() { drop(unsafe { Box::from_raw(storage) }); }
        Ok(())
    })
}

pub(crate) fn scoped_storage(
    storage: *const LanceCStorage, uri: &str, tenant: Option<&str>,
) -> Result<StorageContext, String> {
    let storage = unsafe { storage.as_ref() }.ok_or("Dataset access requires Worker-local storage authority")?;
    storage.context.require_uri(uri, tenant)?;
    Ok(storage.context.clone())
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_buffer_free(buffer: LanceCBuffer) {
    unsafe { pangrova_native_filesystem::ffi::pangrova_fs_buffer_free(buffer); }
}

// The existing ordinary immutable Paimon auxiliary range remains distinct
// from a retained exact-version S3 reader. It still requires the original
// scoped location and a bounded complete range. No new public admission.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_storage_read_range(
    storage: *const LanceCStorage, uri: *const c_char,
    offset: u64, length: u64, out_buffer: *mut LanceCBuffer,
) -> i32 {
    ffi(-1, || {
        if uri.is_null() || out_buffer.is_null() || length == 0 || length > MAX_CONTROL_BYTES {
            return Err("Object range requires URI, output and a 1..64 MiB byte length".into());
        }
        unsafe { ptr::write(out_buffer, LanceCBuffer::empty()); }
        let uri = unsafe { CStr::from_ptr(uri) }.to_str().map_err(|_| "Object range URI is not UTF-8")?;
        let scoped = scoped_storage(storage, uri, None)?;
        let end = offset.checked_add(length).ok_or("Object range overflows its offset")?;
        let bytes = scoped.runtime().block_on(scoped.ordinary_range(uri, offset, end))?;
        if bytes.len() as u64 != length {
            return Err("Object range was not complete".to_owned());
        }
        let bytes = bytes.to_vec();
        unsafe { ptr::write(out_buffer, into_c_buffer(bytes)); }
        Ok(0)
    })
}

#[cfg(test)]
#[path = "../sdk-tests/modern-catalog/src/modern_storage_ffi_tests.rs"]
mod tests;
