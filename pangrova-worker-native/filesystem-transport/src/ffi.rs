//! C ABI for already-admitted exact filesystem handles. The host owns scope,
//! receipts, retirement and the original deadline. No credentials or format
//! identities enter these joined operations.
use std::{panic::{catch_unwind, AssertUnwindSafe}, ptr, slice, sync::Arc, time::Duration};
use tokio::runtime::Runtime;
use crate::{ExactVersionReader, ExactStatFailure, MAX_RANGE_BYTES};

#[repr(C)]
pub struct PangrovaFsObjectStat {
    pub size: u64,
    pub last_modified_seconds: i64,
    pub version_len: u32,
    pub etag_len: u32,
    pub version: [u8; 1024],
    pub etag: [u8; 4096],
}
impl Default for PangrovaFsObjectStat {
    fn default() -> Self {
        Self { size: 0, last_modified_seconds: 0, version_len: 0, etag_len: 0,
            version: [0; 1024], etag: [0; 4096] }
    }
}
pub struct PangrovaFsVersionReader {
    reader: ExactVersionReader,
    runtime: Arc<Runtime>,
}

impl PangrovaFsVersionReader {
    pub fn from_exact(reader: ExactVersionReader, runtime: Arc<Runtime>) -> Self {
        Self { reader, runtime }
    }

    // Preserve the original read error taxonomy for the product's existing ABI
    // callers. A deadline is a distinct successful status transition, never
    // a transport success or completed output.
    pub fn read(&self, offset: u64, destination: &mut [u8], timeout_ms: u64) -> Result<i32, String> {
        if destination.is_empty() || destination.len() > MAX_RANGE_BYTES {
            return Err("Invalid scoped exact source read buffer".into());
        }
        if timeout_ms == 0 { return Ok(-2); }
        match self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_millis(timeout_ms.min(30_000)),
                self.reader.read(offset, destination)).await
        }) {
            Ok(Ok(())) => Ok(0),
            Ok(Err(error)) => Err(error),
            Err(_) => Ok(-2),
        }
    }

    pub fn stat(&self, timeout_ms: u64) -> Result<PangrovaFsObjectStat, ExactStatFailure> {
        let observed = self.runtime.block_on(self.reader.stat(Duration::from_millis(timeout_ms)))?;
        let mut result = PangrovaFsObjectStat::default();
        let version = observed.version.as_bytes();
        if version.is_empty() || version.len() > result.version.len() {
            return Err(ExactStatFailure::Response);
        }
        result.size = observed.size;
        result.last_modified_seconds = observed.last_modified_seconds;
        result.version[..version.len()].copy_from_slice(version);
        result.version_len = version.len() as u32;
        if let Some(etag) = observed.etag {
            if etag.len() > result.etag.len() { return Err(ExactStatFailure::Response); }
            result.etag[..etag.len()].copy_from_slice(etag.as_bytes());
            result.etag_len = etag.len() as u32;
        }
        Ok(result)
    }
}
fn guard<T>(fallback: T, operation: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(operation)).unwrap_or(fallback)
}
#[no_mangle]
pub extern "C" fn pangrova_fs_abi_version() -> u32 { 2 }
#[no_mangle]
pub extern "C" fn pangrova_fs_runtime_init() -> i32 {
    guard(-1, || crate::runtime().map_or(-1, |_| 0))
}
#[no_mangle]
pub extern "C" fn pangrova_fs_runtime_shutdown() {
    guard((), crate::shutdown);
}
#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_version_reader_read(
    reader: *const PangrovaFsVersionReader, offset: u64, destination: *mut u8,
    count: usize, timeout_ms: u64,
) -> i32 {
    guard(-1, || {
        let Some(reader) = (unsafe { reader.as_ref() }) else { return -1; };
        if destination.is_null() || count == 0 || count > MAX_RANGE_BYTES { return -1; }
        reader.read(offset, unsafe { slice::from_raw_parts_mut(destination, count) }, timeout_ms)
            .unwrap_or(-1)
    })
}
#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_version_reader_stat(
    reader: *const PangrovaFsVersionReader, timeout_ms: u64, out: *mut PangrovaFsObjectStat,
) -> i32 {
    guard(-1, || {
        if out.is_null() { return -1; }
        unsafe { ptr::write(out, PangrovaFsObjectStat::default()); }
        let Some(reader) = (unsafe { reader.as_ref() }) else { return -1; };
        match reader.stat(timeout_ms) {
            Ok(stat) => { unsafe { ptr::write(out, stat); } 0 }
            Err(ExactStatFailure::Transport) => -1,
            Err(ExactStatFailure::Deadline) => -2,
            Err(ExactStatFailure::Authorization) => -3,
            Err(ExactStatFailure::Response) => -4,
        }
    })
}
#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_version_reader_close(reader: *mut PangrovaFsVersionReader) {
    guard((), || {
        if !reader.is_null() { drop(unsafe { Box::from_raw(reader) }); }
    });
}

// The common Native-owned bytes and scoped S3 session have no format types.
#[repr(C)]
pub struct PangrovaFsBuffer {
    pub data: *mut u8,
    pub len: usize,
    pub capacity: usize,
}
impl PangrovaFsBuffer {
    pub fn empty() -> Self {
        Self { data: ptr::null_mut(), len: 0, capacity: 0 }
    }
    pub fn from_vec(mut bytes: Vec<u8>) -> Self {
        let result = Self { data: bytes.as_mut_ptr(), len: bytes.len(), capacity: bytes.capacity() };
        std::mem::forget(bytes);
        result
    }
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_buffer_free(buffer: PangrovaFsBuffer) {
    guard((), || {
        if !buffer.data.is_null() {
            drop(unsafe { Vec::from_raw_parts(buffer.data, buffer.len, buffer.capacity) });
        }
    });
}

pub type PangrovaFsS3Storage = crate::S3Session;

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_s3_close(storage: *mut PangrovaFsS3Storage) {
    guard((), || {
        if !storage.is_null() { drop(unsafe { Box::from_raw(storage) }); }
    });
}

unsafe fn text<'a>(value: *const std::ffi::c_char) -> Result<&'a str, String> {
    if value.is_null() { return Err("Missing scoped artifact I/O parameter".into()); }
    unsafe { std::ffi::CStr::from_ptr(value) }.to_str().map_err(|_| "Invalid artifact I/O UTF-8".into())
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_artifact_put_versioned(
    storage: *const PangrovaFsS3Storage, uri: *const std::ffi::c_char,
    expected_sha256: *const u8, payload: crate::payload::NativePayload,
    out_version: *mut PangrovaFsBuffer,
) -> i32 {
    guard(-1, || {
        let Ok(owned) = (unsafe { crate::payload::OwnedPayload::take(payload) }) else { return -1; };
        if out_version.is_null() || expected_sha256.is_null() { return -1; }
        unsafe { ptr::write(out_version, PangrovaFsBuffer::empty()); }
        let Some(storage) = (unsafe { storage.as_ref() }) else { return -1; };
        let Ok(uri) = (unsafe { text(uri) }) else { return -1; };
        match storage.put_versioned(uri, unsafe { slice::from_raw_parts(expected_sha256, 32) }, owned) {
            Ok(version) => { unsafe { ptr::write(out_version, PangrovaFsBuffer::from_vec(version)); } 0 }
            Err(_) => -1,
        }
    })
}

/// Retain one exact artifact reader over the original scoped provider session.
/// The returned handle owns its runtime and provider client, not caller memory.
#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_artifact_version_reader_open(
    storage: *const PangrovaFsS3Storage, uri: *const std::ffi::c_char,
    version: *const std::ffi::c_char, object_size: u64,
) -> *mut PangrovaFsVersionReader {
    guard(ptr::null_mut(), || {
        let Some(storage) = (unsafe { storage.as_ref() }) else { return ptr::null_mut(); };
        let (Ok(uri), Ok(version)) = (unsafe { text(uri) }, unsafe { text(version) }) else { return ptr::null_mut(); };
        let runtime = storage.runtime();
        match runtime.block_on(storage.open_exact_version_reader(uri, version, object_size)) {
            Ok(reader) => Box::into_raw(Box::new(PangrovaFsVersionReader::from_exact(reader, runtime))),
            Err(_) => ptr::null_mut(),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_artifact_read_version_range(
    storage: *const PangrovaFsS3Storage, uri: *const std::ffi::c_char,
    version: *const std::ffi::c_char, object_size: u64,
    offset: u64, length: u64, out_buffer: *mut PangrovaFsBuffer,
) -> i32 {
    guard(-1, || {
        if out_buffer.is_null() { return -1; }
        unsafe { ptr::write(out_buffer, PangrovaFsBuffer::empty()); }
        let Some(storage) = (unsafe { storage.as_ref() }) else { return -1; };
        let (Ok(uri), Ok(version)) = (unsafe { text(uri) }, unsafe { text(version) }) else { return -1; };
        match storage.read_version_range(uri, version, object_size, offset, length) {
            Ok(bytes) => { unsafe { ptr::write(out_buffer, PangrovaFsBuffer::from_vec(bytes)); } 0 }
            Err(_) => -1,
        }
    })
}
