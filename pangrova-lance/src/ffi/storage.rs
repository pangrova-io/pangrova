//! Existing canonical storage and returned buffer ownership on the one modern
//! SDK graph. The same StorageContext decodes original Worker-local authority;
//! SDK representation changes do not create another storage policy.
use std::{ptr, slice};

use crate::{ffi::reader::ffi, storage::execution_context::StorageContext};

pub use pangrova_native_filesystem::ffi::PangrovaFsBuffer as LanceCBuffer;

pub(crate) fn into_c_buffer(bytes: Vec<u8>) -> LanceCBuffer {
    LanceCBuffer::from_vec(bytes)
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

#[cfg(test)]
#[path = "../../sdk-tests/modern-catalog/src/modern_storage_ffi_tests.rs"]
mod tests;
