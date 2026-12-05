//! Actual format-neutral S3 exact object ABI for the single modern SDK
//! process. The canonical C++ filesystem SPI remains the task admission
//! owner. This adapter reuses the original native scope codec and the
//! existing synchronous stat/read/close contract, without a new signer.
use std::{ptr, slice, sync::Arc, time::Duration};
use tokio::runtime::Runtime;


use crate::{
    exact_version_range::{ExactStatFailure, ExactVersionReader, MAX_RANGE_BYTES},
    joined_owner::native_owner::LanceCObjectStat,
    modern_read_ffi::{ffi, set_error},
};


pub struct LanceCVersionReader {
    reader: ExactVersionReader,
    runtime: Arc<Runtime>,
}
impl LanceCVersionReader {
    pub(crate) fn from_exact(reader: ExactVersionReader, runtime: Arc<Runtime>) -> Self {
        Self { reader, runtime }
    }
}


// The common runtime owns the sole existing C error symbol.
#[cfg(test)]

fn credential(value: String) -> Result<String, String> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err("Missing explicit admitted S3 credential".into());
    }
    Ok(value)
}












/// Borrow the caller's exact destination only while the joined local read
/// is active. The existing C++ task deadline and budget surround this call.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_version_reader_read_with_timeout(
    reader: *const LanceCVersionReader, offset: u64, destination: *mut u8,
    count: usize, timeout_ms: u64,
) -> i32 {
    ffi(-1, || {
        let reader = unsafe { reader.as_ref() }.ok_or("Missing scoped exact object reader")?;
        if destination.is_null() || count == 0 || count > MAX_RANGE_BYTES {
            return Err("Invalid scoped exact source read buffer".into());
        }
        if timeout_ms == 0 {
            set_error("Scoped exact read deadline expired".into());
            return Ok(-2);
        }
        let destination = unsafe { slice::from_raw_parts_mut(destination, count) };
        let timeout = Duration::from_millis(timeout_ms.min(30_000));
        match reader.runtime.block_on(async {
            tokio::time::timeout(timeout, reader.reader.read(offset, destination)).await
        }) {
            Ok(Ok(())) => Ok(0),
            Ok(Err(error)) => Err(error),
            Err(_) => {
                set_error("Scoped exact read deadline expired".into());
                Ok(-2)
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_version_reader_read(
    reader: *const LanceCVersionReader, offset: u64, destination: *mut u8, count: usize,
) -> i32 {
    match unsafe { lance_ffi_version_reader_read_with_timeout(reader, offset, destination, count, 30_000) } {
        0 => 0,
        _ => -1,
    }
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_version_reader_stat(
    reader: *const LanceCVersionReader, timeout_ms: u64, out: *mut LanceCObjectStat,
) -> i32 {
    ffi(-1, || {
        if out.is_null() { return Err("Missing scoped exact object stat output".into()); }
        unsafe { ptr::write(out, LanceCObjectStat::default()); }
        let reader = unsafe { reader.as_ref() }.ok_or("Missing scoped exact object reader")?;
        if timeout_ms == 0 {
            set_error("Scoped exact metadata deadline expired".into());
            return Ok(-2);
        }
        match reader.runtime.block_on(reader.reader.stat(Duration::from_millis(timeout_ms))) {
            Ok(observed) => {
                let mut result = LanceCObjectStat::default();
                result.size = observed.size;
                result.last_modified_seconds = observed.last_modified_seconds;
                let version = observed.version.as_bytes();
                result.version[..version.len()].copy_from_slice(version);
                result.version_len = version.len() as u32;
                if let Some(etag) = observed.etag {
                    result.etag[..etag.len()].copy_from_slice(etag.as_bytes());
                    result.etag_len = etag.len() as u32;
                }
                unsafe { ptr::write(out, result); }
                Ok(0)
            }
            Err(failure) => {
                let (status, message) = match failure {
                    ExactStatFailure::Transport => (-1, "Exact metadata transport unconfirmed"),
                    ExactStatFailure::Deadline => (-2, "Exact metadata deadline expired"),
                    ExactStatFailure::Authorization => (-3, "Exact metadata authorization denied"),
                    ExactStatFailure::Response => (-4, "Exact metadata response unconfirmed"),
                };
                set_error(message.into());
                Ok(status)
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_ffi_version_reader_close(reader: *mut LanceCVersionReader) {
    ffi((), || {
        if !reader.is_null() {
            drop(unsafe { Box::from_raw(reader) });
        }
        Ok(())
    })
}

