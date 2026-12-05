//! Actual C boundary of the standalone official Lance15 selected reader.
//! The old product graph does not link this ABI. The Native task remains
//! responsible for canonical receipt/route admission, credentials and grants.
use std::{
    cell::RefCell,
    ffi::{c_char, CString},
    panic::{catch_unwind, AssertUnwindSafe},
    ptr,
    sync::{Arc, Mutex},
};

use arrow_schema::ffi::FFI_ArrowSchema;
use tokio::runtime::Runtime;



type Result<T> = std::result::Result<T, String>;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::default());
}

// Same one-runtime-per-active-Native-lifecycle contract as the existing
// product. Open handles retain their actual runtime, so dropping the global
// reference never detaches or invalidates an active operation. This module
// belongs only to the single official modern SDK graph.
static RUNTIME: Mutex<Option<Arc<Runtime>>> = Mutex::new(None);

pub(crate) fn runtime() -> Result<Arc<Runtime>> {
    let mut active = RUNTIME.lock().unwrap_or_else(|failure| failure.into_inner());
    if let Some(runtime) = active.as_ref() {
        return Ok(runtime.clone());
    }
    let created = Arc::new(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("lance-ffi-rt")
        .enable_all().build().map_err(|error| error.to_string())?);
    *active = Some(created.clone());
    Ok(created)
}

#[no_mangle]
pub extern "C" fn lance_ffi_runtime_init() -> i32 {
    ffi(-1, || runtime().map(|_| 0))
}

#[no_mangle]
pub extern "C" fn lance_ffi_runtime_shutdown() {
    ffi((), || {
        let active = RUNTIME.lock().unwrap_or_else(|failure| failure.into_inner()).take();
        // Runtime drop can join; never hold the global mutex while waiting.
        drop(active);
        Ok(())
    })
}

pub(crate) fn set_error(error: String) {
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(error.replace('\0', " ")).unwrap_or_default();
    });
}

// No panic crosses a C boundary, and no failed call reports successful IO.
pub(crate) fn ffi<T>(fallback: T, operation: impl FnOnce() -> Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => { set_error(error); fallback }
        Err(_) => { set_error("Modern Lance read operation failed".into()); fallback }
    }
}















// Historical callers retrieve the same per-thread error on this graph.
#[no_mangle]
pub extern "C" fn lance_ffi_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| {
        let error = slot.borrow();
        if error.as_bytes().is_empty() { ptr::null() } else { error.as_ptr() }
    })
}

// Must stay in lockstep with PANGROVA_LANCE_C_FFI_ABI_VERSION in lance_c_ffi.h.
#[no_mangle]
pub extern "C" fn lance_ffi_abi_version() -> u32 {
    17
}

/// Preserve the established public V1 physical schema fence. The modern
/// semantic V3 authority is distinct: it must never replace this digest.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_schema_fingerprint(
    schema: *const FFI_ArrowSchema, out_sha256: *mut u8, out_len: usize,
) -> i32 {
    ffi(-1, || {
        if schema.is_null() || out_sha256.is_null() || out_len != 32 {
            return Err("Schema and 32-byte fingerprint output are required".into());
        }
        // Parse the borrowed C schema once with the actual official Arrow
        // runtime; the fixed V1 byte codec does not need another SDK.
        let current = arrow_schema::Schema::try_from(unsafe { &*schema })
            .map_err(|error| error.to_string())?;
        crate::blob_contract::require_managed_dataset_schema(&current)?;
        let fingerprint = crate::physical_schema_identity::try_fingerprint(&current)
            .map_err(|error| error.to_string())?;
        unsafe { ptr::copy_nonoverlapping(fingerprint.as_ptr(), out_sha256, fingerprint.len()); }
        Ok(0)
    })
}












