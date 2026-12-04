//! Actual format-neutral S3 exact object ABI for the single modern SDK
//! process. The canonical C++ filesystem SPI remains the task admission
//! owner. This adapter reuses the original native scope codec and the
//! existing synchronous stat/read/close contract, without a new signer.
use std::{ptr, slice, sync::Arc, time::Duration};
use tokio::runtime::Runtime;

use object_store::{
    aws::{AmazonS3, AmazonS3Builder}, client::HttpClient, path::Path, RetryConfig,
};
use url::Url;

use crate::{
    exact_s3_transport::{self, require_s3_scope},
    exact_version_range::{ExactStatFailure, ExactVersionReader, MAX_RANGE_BYTES},
    joined_owner::native_owner::LanceCObjectStat,
    modern_read_ffi::{ffi, runtime, set_error, LanceCModernText},
};

#[repr(C)]
pub struct LanceCModernS3ReadRoute {
    root_uri: LanceCModernText,
    bucket: LanceCModernText,
    object_key: LanceCModernText,
    endpoint: LanceCModernText,
    region: LanceCModernText,
    access_key_id: LanceCModernText,
    secret_access_key: LanceCModernText,
    session_token: LanceCModernText,
    version: LanceCModernText,
    scope_sha256: [u8; 32],
    object_size: u64,
    path_style: u32,
    tls: u32,
}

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
use crate::modern_read_ffi::lance_ffi_last_error;

fn credential(value: String) -> Result<String, String> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err("Missing explicit admitted S3 credential".into());
    }
    Ok(value)
}

#[repr(C)]
pub struct LanceCModernS3ReadOriginal {
    object_key: LanceCModernText,
    version: LanceCModernText,
    scope_sha256: [u8; 32],
    object_size: u64,
}

impl LanceCModernS3ReadRoute {
    fn original(&self) -> LanceCModernS3ReadOriginal {
        LanceCModernS3ReadOriginal {
            object_key: self.object_key, version: self.version,
            scope_sha256: self.scope_sha256, object_size: self.object_size,
        }
    }
}

pub struct LanceCModernS3ReadSession {
    root_key: String,
    region: String,
    scope_sha256: [u8; 32],
    store: AmazonS3,
    client: HttpClient,
    tls: bool,
    runtime: Arc<Runtime>,
}

#[derive(Clone, Copy)]
enum ReadProfile {
    Managed,
    Ordinary,
    Iceberg,
    Paimon,
}

impl ReadProfile {
    fn from_source_abi(profile: u32) -> Result<Self, String> {
        match profile {
            1 => Ok(Self::Ordinary),
            2 => Ok(Self::Iceberg),
            3 => Ok(Self::Paimon),
            _ => Err("Invalid original S3 source profile".into()),
        }
    }

    fn scope(self) -> &'static str {
        match self {
            Self::Managed => "managed-source-v2",
            Self::Ordinary => "ordinary-source-file-v1",
            Self::Iceberg => "iceberg-warehouse",
            Self::Paimon => "paimon-retained-source-v1",
        }
    }
}

impl LanceCModernS3ReadSession {
    unsafe fn open(route: &LanceCModernS3ReadRoute) -> Result<Self, String> {
        unsafe { Self::open_profile(route, ReadProfile::Managed) }
    }

    unsafe fn open_profile(route: &LanceCModernS3ReadRoute, profile: ReadProfile) -> Result<Self, String> {
        // Ordinary source publications retain the existing qualified literal
        // path-style cohort. Do not extend it via the managed reader's routes.
        if route.path_style > 1 || route.tls > 1
            || (!matches!(profile, ReadProfile::Managed) && route.path_style != 1)
        {
            return Err("Invalid admitted S3 exact route".into());
        }
        let root = unsafe { route.root_uri.copy(8192)? };
        let bucket = unsafe { route.bucket.copy(255)? };
        let endpoint = unsafe { route.endpoint.copy(2048)? };
        let region = unsafe { route.region.copy(256)? };
        let root_key = root.strip_prefix("s3://").and_then(|uri| uri.split_once('/'))
            .filter(|(original_bucket, _)| *original_bucket == bucket)
            .map(|(_, prefix)| if matches!(profile, ReadProfile::Ordinary) {
                // Same ordinary warehouse framing as require_s3_scope:
                // one optional trailing separator, never an empty bucket root.
                prefix.strip_suffix('/').unwrap_or(prefix)
            } else { prefix })
            .filter(|prefix| !prefix.is_empty() && !prefix.ends_with('/'))
            .ok_or("Original source root differs from S3 route")?.to_owned();
        // The original manifest is the existing admitted seed, not a grant.
        let original = route.original();
        let (original_path, original_version) = unsafe {
            Self::require_original(&root_key, &route.scope_sha256, &original)?
        };
        // Keep the ordinary source's existing canonical literal URI and
        // exact version vocabulary. Managed admission remains unchanged.
        if !matches!(profile, ReadProfile::Managed)
            && (original_path.as_ref().contains(['%', '\\', '?', '#'])
                || original_version.contains(' '))
        {
            return Err("Non-canonical original S3 source identity".into());
        }
        let origin = Url::parse(&endpoint).map_err(|_| "Invalid admitted S3 endpoint")?;
        if origin.path() != "/" || endpoint.ends_with('/') || origin.host().is_none()
            || !origin.username().is_empty() || origin.password().is_some()
            || origin.query().is_some() || origin.fragment().is_some()
            || (route.tls == 1 && origin.scheme() != "https")
            || (route.tls == 0 && origin.scheme() != "http")
        {
            return Err("Invalid original literal S3 endpoint".into());
        }
        let path_style = if route.path_style == 1 { "true" } else { "false" };
        require_s3_scope(profile.scope(), &root, &endpoint, &region,
            path_style, &route.scope_sha256)?;

        // Explicit original task credentials, never from environment or an
        // independent provider profile. Errors contain no credential bytes.
        let access = credential(unsafe { route.access_key_id.copy(1024)? })?;
        let secret = credential(unsafe { route.secret_access_key.copy(4096)? })?;
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket).with_region(region.clone())
            .with_endpoint(endpoint)
            .with_virtual_hosted_style_request(route.path_style == 0)
            .with_allow_http(route.tls == 0)
            .with_access_key_id(access).with_secret_access_key(secret)
            .with_retry(RetryConfig { max_retries: 0, ..Default::default() });
        if route.session_token.len != 0 {
            let token = credential(unsafe { route.session_token.copy(16 * 1024)? })?;
            builder = builder.with_token(token);
        }
        let store = builder.build().map_err(|_| "Cannot initialize admitted S3 provider")?;
        // The one-attempt raw HTTP policy is identical to the existing path.
        // Clone the SDK's HttpClient (Arc-backed) per original reader, not a
        // new reqwest client or connection pool per selected object.
        let client = HttpClient::new(exact_s3_transport::client(&origin)?);
        Ok(Self { root_key, region, scope_sha256: route.scope_sha256, store, client,
            tls: route.tls == 1, runtime: runtime()? })
    }

    // Borrowed FFI views must be valid for the synchronous call.
    unsafe fn require_original(
        root_key: &str, scope: &[u8; 32], original: &LanceCModernS3ReadOriginal,
    ) -> Result<(Path, String), String> {
        if &original.scope_sha256 != scope || original.object_size == 0
            || original.object_size > i64::MAX as u64
        {
            return Err("Invalid admitted S3 exact original".into());
        }
        let key = unsafe { original.object_key.copy(1024)? };
        let version = unsafe { original.version.copy(1024)? };
        if !key.strip_prefix(root_key).is_some_and(|suffix| {
            suffix.starts_with('/') && suffix.len() > 1
        }) {
            return Err("Exact object differs from its original managed root".into());
        }
        let path = Path::parse(&key).map_err(|_| "Invalid original S3 object key")?;
        if path.as_ref() != key {
            return Err("Exact S3 object key must not be normalized".into());
        }
        exact_s3_transport::require_version(&version)?;
        Ok((path, version))
    }

    unsafe fn reader(&self, original: &LanceCModernS3ReadOriginal) -> Result<LanceCVersionReader, String> {
        let (path, version) = unsafe { Self::require_original(
            &self.root_key, &self.scope_sha256, original)? };
        let reader = self.runtime.block_on(ExactVersionReader::in_session(
            &self.store, &self.client, &path, &self.region, &version, original.object_size, self.tls))?;
        Ok(LanceCVersionReader { reader, runtime: self.runtime.clone() })
    }
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_s3_managed_session_open(
    route: *const LanceCModernS3ReadRoute,
) -> *mut LanceCModernS3ReadSession {
    ffi(ptr::null_mut(), || {
        let route = unsafe { route.as_ref() }.ok_or("Missing admitted S3 exact route")?;
        let session = unsafe { LanceCModernS3ReadSession::open(route)? };
        Ok(Box::into_raw(Box::new(session)))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_s3_managed_session_reader_open(
    session: *const LanceCModernS3ReadSession, original: *const LanceCModernS3ReadOriginal,
) -> *mut LanceCVersionReader {
    ffi(ptr::null_mut(), || {
        let session = unsafe { session.as_ref() }.ok_or("Missing admitted S3 read session")?;
        let original = unsafe { original.as_ref() }.ok_or("Missing exact S3 original")?;
        Ok(Box::into_raw(Box::new(unsafe { session.reader(original)? })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_s3_managed_session_close(slot: *mut *mut LanceCModernS3ReadSession) {
    ffi((), || {
        let slot = unsafe { slot.as_mut() }.ok_or("Missing admitted S3 session slot")?;
        if !slot.is_null() {
            drop(unsafe { Box::from_raw(*slot) });
            *slot = ptr::null_mut();
        }
        Ok(())
    })
}

#[no_mangle]
pub unsafe extern "C" fn lance_modern_s3_managed_version_reader_open(
    route: *const LanceCModernS3ReadRoute,
) -> *mut LanceCVersionReader {
    ffi(ptr::null_mut(), || {
        let route = unsafe { route.as_ref() }.ok_or("Missing admitted S3 exact route")?;
        let session = unsafe { LanceCModernS3ReadSession::open(route)? };
        Ok(Box::into_raw(Box::new(unsafe { session.reader(&route.original())? })))
    })
}

/// Existing ordinary source owners select only their original canonical
/// profile. This uses the same provider and version Reader as managed parts.
#[no_mangle]
pub unsafe extern "C" fn lance_modern_s3_source_version_reader_open(
    route: *const LanceCModernS3ReadRoute, profile: u32,
) -> *mut LanceCVersionReader {
    ffi(ptr::null_mut(), || {
        let route = unsafe { route.as_ref() }.ok_or("Missing admitted S3 source route")?;
        let profile = ReadProfile::from_source_abi(profile)?;
        let session = unsafe { LanceCModernS3ReadSession::open_profile(route, profile)? };
        Ok(Box::into_raw(Box::new(unsafe { session.reader(&route.original())? })))
    })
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

#[cfg(test)]
#[path = "../sdk-tests/modern-catalog/src/modern_s3_read_ffi_tests.rs"]
mod tests;
