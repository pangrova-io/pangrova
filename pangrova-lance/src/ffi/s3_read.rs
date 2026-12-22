//! Existing format ABI delegates exact filesystem operations to the shared
//! Native transport. Canonical source admission remains with the caller.
use std::{ptr, slice};
use crate::{
    storage::exact_version_range::{ExactStatFailure, MAX_RANGE_BYTES},
    storage::joined_owner::native_owner::LanceCObjectStat,
    ffi::reader::{ffi, set_error},
};
pub use pangrova_native_filesystem::ffi::PangrovaFsVersionReader as LanceCVersionReader;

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
        let status = reader.read(offset, destination, timeout_ms)?;
        if status == -2 { set_error("Scoped exact read deadline expired".into()); }
        Ok(status)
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
        match reader.stat(timeout_ms) {
            Ok(result) => {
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
    unsafe { pangrova_native_filesystem::ffi::pangrova_fs_version_reader_close(reader); }
}
