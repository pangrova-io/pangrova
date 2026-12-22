//! A single, scoped ordinary object observation. This ABI never accepts an
//! exact receipt and cannot be substituted for a retained version reader.
use crate::{ffi::guard, source::{binding, open, text}, FilesystemSourceContext, MAX_RANGE_BYTES};
use futures::TryStreamExt;
use object_store::{aws::AmazonS3, path::Path, GetOptions, ObjectStore, ObjectStoreExt};
use std::{
    ffi::c_char,
    fs::File,
    io::{Read, Seek, SeekFrom},
    ptr, slice,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};
use tokio::runtime::Runtime;

enum Backend {
    Local { file: Mutex<File>, modified: SystemTime },
    S3 { runtime: Arc<Runtime>, store: AmazonS3, path: Path, etag: String, version: Option<String> },
}

pub struct PangrovaFsOrdinaryReader {
    backend: Backend,
    size: u64,
}

impl PangrovaFsOrdinaryReader {
    fn observe(scope: FilesystemSourceContext, uri: &str, limit: Duration) -> Result<Self, String> {
        scope.require_uri(uri, None)?;
        if scope.is_s3() {
            let runtime = crate::runtime()?;
            let (store, _, path) = scope.s3_session(runtime.clone())?.transport(uri)?;
            let meta = runtime.block_on(async {
                tokio::time::timeout(limit, store.head(&path)).await
            }).map_err(|_| "Ordinary object observation timed out")?
                .map_err(|_| "Ordinary object metadata unavailable")?;
            let etag = meta.e_tag.filter(|value| !value.trim().is_empty() && value != "*"
                && !value.starts_with("W/")).ok_or("Missing strong S3 entity tag")?;
            let backend = Backend::S3 { runtime, store, path, etag, version: meta.version };
            return Ok(Self { backend, size: meta.size });
        }
        let (kind, path) = crate::location(uri)?;
        if kind != "file" { return Err("Unsupported ordinary object provider".into()); }
        let root = crate::location(&scope.warehouse)?.1.canonicalize()
            .map_err(|_| "Missing ordinary warehouse")?;
        let target = path.canonicalize().map_err(|_| "Missing ordinary file")?;
        if target == root || !target.starts_with(&root) {
            return Err("Ordinary file escaped its warehouse".into());
        }
        let file = File::open(target).map_err(|_| "Ordinary file open failed")?;
        let meta = file.metadata().map_err(|_| "Ordinary file metadata unavailable")?;
        if !meta.is_file() { return Err("Expected an ordinary file".into()); }
        let modified = meta.modified().map_err(|_| "Missing file modification time")?;
        Ok(Self { backend: Backend::Local { file: Mutex::new(file), modified }, size: meta.len() })
    }

    fn read(&self, offset: u64, destination: &mut [u8], limit: Duration) -> Result<(), i32> {
        let end = offset.checked_add(destination.len() as u64).filter(|&end| end <= self.size).ok_or(-1)?;
        match &self.backend {
            Backend::Local { file, modified } => {
                let mut file = file.lock().map_err(|_| -1)?;
                file.seek(SeekFrom::Start(offset)).map_err(|_| -1)?;
                file.read_exact(destination).map_err(|_| -1)?;
                let meta = file.metadata().map_err(|_| -1)?;
                if meta.len() != self.size || meta.modified().map_err(|_| -1)? != *modified {
                    return Err(-1);
                }
                Ok(())
            }
            Backend::S3 { runtime, store, path, etag, version } => runtime.block_on(async {
                tokio::time::timeout(limit, async {
                    let options = GetOptions {
                        if_match: Some(etag.clone()),
                        range: Some((offset..end).into()),
                        ..Default::default()
                    };
                    let result = store.get_opts(path, options).await.map_err(|_| -1)?;
                    if result.range != (offset..end) || result.meta.size != self.size
                        || result.meta.e_tag.as_ref() != Some(etag) || &result.meta.version != version {
                        return Err(-1);
                    }
                    let mut stream = result.into_stream();
                    let mut written: usize = 0;
                    while let Some(chunk) = stream.try_next().await.map_err(|_| -1)? {
                        let next = written.checked_add(chunk.len()).ok_or(-1)?;
                        destination.get_mut(written..next).ok_or(-1)?.copy_from_slice(&chunk);
                        written = next;
                    }
                    if written != destination.len() { return Err(-1); }
                    Ok(())
                }).await.map_err(|_| -2)?
            }),
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_ordinary_reader_open(
    bytes: *const u8, length: usize, uri: *const c_char, timeout_ms: u64,
) -> *mut PangrovaFsOrdinaryReader {
    if timeout_ms == 0 { return ptr::null_mut(); }
    open(|| {
        let start = Instant::now();
        let limit = Duration::from_millis(timeout_ms.min(30_000));
        let scope = unsafe { binding(bytes, length) }?;
        let reader = PangrovaFsOrdinaryReader::observe(scope, unsafe { text(uri) }?, limit)?;
        if start.elapsed() >= limit { return Err("Ordinary reader deadline expired".into()); }
        Ok(reader)
    })
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_ordinary_reader_read(
    reader: *const PangrovaFsOrdinaryReader, offset: u64, destination: *mut u8,
    count: usize, timeout_ms: u64,
) -> i32 {
    guard(-1, || {
        let Some(reader) = (unsafe { reader.as_ref() }) else { return -1; };
        if destination.is_null() || count == 0 || count > MAX_RANGE_BYTES { return -1; }
        if timeout_ms == 0 { return -2; }
        let start = Instant::now();
        let limit = Duration::from_millis(timeout_ms.min(30_000));
        match reader.read(offset, unsafe { slice::from_raw_parts_mut(destination, count) }, limit) {
            Err(code) => code,
            Ok(()) if start.elapsed() >= limit => -2,
            Ok(()) => 0,
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn pangrova_fs_ordinary_reader_close(reader: *mut PangrovaFsOrdinaryReader) {
    guard((), || {
        if !reader.is_null() { drop(unsafe { Box::from_raw(reader) }); }
    });
}
