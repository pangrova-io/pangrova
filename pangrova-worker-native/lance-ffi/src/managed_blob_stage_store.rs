//! Private multi-object SDK write stage. A caller supplies one admitted
//! spill directory/byte grant; generated output paths stay within this
//! newly allocated local owner. The closed write ledger is not a provider
//! receipt and must not be confused with SDK directory listing.
use std::{
    collections::BTreeMap, fmt::{Debug, Display, Formatter},
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
};
use async_trait::async_trait;
use futures::{FutureExt, stream::{self, BoxStream}};
use lance_core::{Error as LanceError, Result as LanceResult};
use lance_io::object_store::{
    ObjectStore as LanceStore, ObjectStoreParams, providers::ObjectStoreProvider,
};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result, UploadPart,
};
use url::Url;

const MAX_STAGE_OBJECTS: usize = 256;

fn error(message: &'static str) -> object_store::Error {
    object_store::Error::Generic { store: "private managed Blob stage", source: std::io::Error::other(message).into() }
}

#[derive(Debug, Default)]
struct Entry { bytes: u64, completed: bool }
#[derive(Debug, Default)]
struct Ledger { entries: BTreeMap<Path, Entry>, allocated: u64, sealed: bool }

#[derive(Debug)]
struct StageDirectory(Mutex<Option<PathBuf>>);
impl StageDirectory {
    /// Clear ownership only after the private directory is actually absent.
    /// Retry still addresses the same owner if the filesystem returns an error.
    fn remove(&self) -> std::io::Result<()> {
        let mut slot = self.0.lock().map_err(|_| std::io::Error::other("Blob stage owner unavailable"))?;
        if let Some(path) = slot.as_deref() {
            match std::fs::remove_dir_all(path) {
                Ok(()) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    // NotFound for a child is not proof that the root is gone.
                    if !std::fs::symlink_metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
            *slot = None;
        }
        Ok(())
    }
}
impl Drop for StageDirectory {
    fn drop(&mut self) { let _ = self.remove(); }
}

pub(crate) struct ManagedBlobStageStore {
    directory: Arc<StageDirectory>,
    root: Path,
    inner: object_store::local::LocalFileSystem,
    limit: u64,
    ledger: Arc<Mutex<Ledger>>,
}
impl Debug for ManagedBlobStageStore {
    fn fmt(&self, out: &mut Formatter<'_>) -> std::fmt::Result { out.write_str("ManagedBlobStageStore") }
}
impl Display for ManagedBlobStageStore {
    fn fmt(&self, out: &mut Formatter<'_>) -> std::fmt::Result { Debug::fmt(self, out) }
}
impl ManagedBlobStageStore {
    pub(crate) fn new(parent: &FsPath, limit: u64) -> std::result::Result<Arc<Self>, String> {
        if !parent.is_absolute() || limit == 0 {
            return Err("Managed Blob stage requires its admitted absolute spill directory and byte grant".into());
        }
        let parent = parent.canonicalize().map_err(|error| error.to_string())?;
        if !parent.is_dir() { return Err("Managed Blob spill parent is not a directory".into()); }
        let directory = parent.join(format!("managed-blob-{}", uuid::Uuid::new_v4()));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)] {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&directory).map_err(|error| error.to_string())?;
        let owner = Arc::new(StageDirectory(Mutex::new(Some(directory.clone()))));
        let root = Path::from_absolute_path(&directory).map_err(|error| error.to_string())?;
        Ok(Arc::new(Self {
            directory: owner, root, inner: object_store::local::LocalFileSystem::new(),
            limit, ledger: Arc::new(Mutex::new(Ledger::default())),
        }))
    }
    pub(crate) fn root(&self) -> &Path { &self.root }
    pub(crate) fn relative(&self, object: &Path) -> Result<String> {
        object.as_ref().strip_prefix(self.root.as_ref()).and_then(|suffix| suffix.strip_prefix('/'))
            .filter(|suffix| !suffix.is_empty()).map(str::to_owned)
            .ok_or_else(|| error("Staged Blob object is outside its allocated directory"))
    }

    fn require_inside(&self, object: &Path) -> Result<()> {
        if !object.prefix_matches(&self.root) { return Err(error("Blob stage read lies outside its owner")); }
        Ok(())
    }
    fn start(&self, object: &Path) -> Result<()> {
        let relative = self.relative(object)?;
        // Only official immutable data and managed Blob output namespaces.
        if !relative.starts_with("data/") && !relative.starts_with("_blobs/") {
            return Err(error("SDK requested an unallocated managed Blob output namespace"));
        }
        let mut ledger = self.ledger.lock().map_err(|_| error("Blob write ledger unavailable"))?;
        if ledger.sealed || ledger.entries.len() >= MAX_STAGE_OBJECTS || ledger.entries.contains_key(object) {
            return Err(error("Blob staged output count or single allocation exceeded"));
        }
        ledger.entries.insert(object.clone(), Entry::default());
        Ok(())
    }

    /// Freeze exactly successful SDK-written objects, not directory contents.
    pub(crate) fn seal(&self) -> Result<BTreeMap<Path, u64>> {
        let mut ledger = self.ledger.lock().map_err(|_| error("Blob write ledger unavailable"))?;
        if ledger.entries.is_empty() || ledger.entries.values().any(|entry| !entry.completed || entry.bytes == 0) {
            return Err(error("SDK Blob stage has unclosed output owners"));
        }
        ledger.sealed = true;
        Ok(ledger.entries.iter().map(|(path, entry)| (path.clone(), entry.bytes)).collect())
    }

    /// This proves local spill cleanup only. Provider receipts and snapshot
    /// publication remain the responsibility of the original catalog owner.
    pub(crate) fn retire(&self) -> std::result::Result<(), String> {
        if !self.ledger.lock().map_err(|_| "Blob stage ledger unavailable")?.sealed {
            return Err("Cannot retire an unsealed managed Blob stage".into());
        }
        if Arc::strong_count(&self.directory) != 1 {
            return Err("Local managed Blob multipart owners have not yet joined".into());
        }
        self.directory.remove().map_err(|error| error.to_string())
    }
}
fn reserve(ledger: &Arc<Mutex<Ledger>>, path: &Path, limit: u64, bytes: usize) -> Result<()> {
    let mut ledger = ledger.lock().map_err(|_| error("Blob write ledger unavailable"))?;
    let next = ledger.allocated.checked_add(bytes as u64).filter(|value| *value <= limit)
        .ok_or_else(|| error("Managed Blob staging byte grant exhausted"))?;
    let entry = ledger.entries.get_mut(path).filter(|entry| !entry.completed)
        .ok_or_else(|| error("Managed Blob output owner is terminal"))?;
    entry.bytes = entry.bytes.checked_add(bytes as u64)
        .ok_or_else(|| error("Managed Blob object length overflow"))?;
    ledger.allocated = next;
    Ok(())
}
fn completed(ledger: &Arc<Mutex<Ledger>>, path: &Path) -> Result<()> {
    let mut ledger = ledger.lock().map_err(|_| error("Blob write ledger unavailable"))?;
    let entry = ledger.entries.get_mut(path).filter(|entry| !entry.completed)
        .ok_or_else(|| error("Managed Blob output owner is terminal"))?;
    entry.completed = true;
    Ok(())
}
#[derive(Debug)]
struct StageUpload {
    inner: Box<dyn MultipartUpload>,
    path: Path,
    ledger: Arc<Mutex<Ledger>>,
    limit: u64,
    directory: Arc<StageDirectory>,
}
#[async_trait]
impl MultipartUpload for StageUpload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        if let Err(error) = reserve(&self.ledger, &self.path, self.limit, payload.content_length()) {
            return async move { Err(error) }.boxed();
        }
        let pending = self.inner.put_part(payload);
        let directory = self.directory.clone();
        async move { let result = pending.await; drop(directory); result }.boxed()
    }
    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await?;
        completed(&self.ledger, &self.path)?;
        Ok(result)
    }
    async fn abort(&mut self) -> Result<()> { self.inner.abort().await }
}
#[async_trait]
impl ObjectStore for ManagedBlobStageStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, mut opts: PutOptions) -> Result<PutResult> {
        self.start(location)?;
        reserve(&self.ledger, location, self.limit, payload.content_length())?;
        opts.mode = PutMode::Create;
        let result = self.inner.put_opts(location, payload, opts).await?;
        completed(&self.ledger, location)?;
        Ok(result)
    }
    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.start(location)?;
        Ok(Box::new(StageUpload {
            inner: self.inner.put_multipart_opts(location, opts).await?,
            path: location.clone(), ledger: self.ledger.clone(), limit: self.limit,
            directory: self.directory.clone(),
        }))
    }
    async fn get_opts(&self, location: &Path, opts: GetOptions) -> Result<GetResult> {
        self.require_inside(location)?;
        self.inner.get_opts(location, opts).await
    }
    fn delete_stream(&self, _: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Err(error("Blob write stage cannot delete objects")) }).boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        // SDK initial existence check may list its own private stage only.
        let prefix = prefix.unwrap_or(&self.root);
        if self.require_inside(prefix).is_err() {
            return stream::once(async { Err(error("Blob stage listing is out of scope")) }).boxed();
        }
        self.inner.list(Some(prefix))
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let prefix = prefix.unwrap_or(&self.root);
        self.require_inside(prefix)?;
        self.inner.list_with_delimiter(Some(prefix)).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> { Err(error("Blob stage cannot copy objects")) }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> Result<()> { Err(error("Blob stage cannot rename objects")) }
}

use futures::StreamExt;

/// Official SDK provider SPI for only this private staging owner. No ambient
/// file/cloud provider or external URI is installed in the session registry.
#[derive(Debug)]
pub(crate) struct ManagedBlobStageProvider(pub(crate) Arc<ManagedBlobStageStore>);
pub(crate) const STAGE_URI: &str = "pangrova-blob-stage:///dataset";
#[async_trait]
impl ObjectStoreProvider for ManagedBlobStageProvider {
    async fn new_store(&self, url: Url, _: &ObjectStoreParams) -> LanceResult<LanceStore> {
        if url.scheme() != "pangrova-blob-stage" || url.host().is_some() {
            return Err(LanceError::invalid_input("Unexpected managed Blob stage owner"));
        }
        Ok(LanceStore::new(self.0.clone(), url, Some(4 * 1024), None, false, false, 2, 0, None))
    }
    fn extract_path(&self, url: &Url) -> LanceResult<Path> {
        let path = Path::from_url_path(url.path())?;
        if url.scheme() != "pangrova-blob-stage" || url.host().is_some() || path.as_ref() != "dataset" {
            return Err(LanceError::invalid_input("Unexpected managed Blob stage location"));
        }
        Ok(self.0.root().clone())
    }
}
