//! Private multi-object SDK write stage. A caller supplies one admitted
//! spill directory/byte grant; generated output paths stay within this
//! newly allocated local owner. The closed write ledger is not a provider
//! receipt and must not be confused with SDK directory listing.
use std::{
    collections::{BTreeMap, HashSet}, fmt::{Debug, Display, Formatter},
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
};
use async_trait::async_trait;
use futures::{FutureExt, stream::{self, BoxStream}};
use crate::exact_object::ExactReadOnlyStore;
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result, UploadPart,
};

const MAX_STAGE_OBJECTS: usize = 256;

// The official pinned inverted SDK uses either zero or a canonical nonzero
// partition ordinal. Both refer to the same admitted segment/member domain.
pub(crate) fn canonical_inverted_partition_ordinal(ordinal: &str) -> bool {
    ordinal == "0" || (ordinal.as_bytes().first().is_some_and(|byte| matches!(byte, b'1'..=b'9'))
        && ordinal.bytes().all(|byte| byte.is_ascii_digit()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputKind {
    ManagedBlob,
    OrdinaryRewrite,
    ScalarIndex(uuid::Uuid, Option<uuid::Uuid>),
    IvfFlatIndex(uuid::Uuid),
    InvertedIndex(uuid::Uuid),
    RealtimeInitialization,
}

fn scalar_member(relative: &str, id: uuid::Uuid) -> bool {
    relative.strip_prefix(&format!("_indices/{}/", id.hyphenated()))
        .is_some_and(|name| !name.is_empty() && !name.contains('/') && name.ends_with(".lance"))
}

fn error(message: &'static str) -> object_store::Error {
    object_store::Error::Generic { store: "private generated SDK stage", source: std::io::Error::other(message).into() }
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
        let mut slot = self.0.lock().map_err(|_| std::io::Error::other("Generated stage owner unavailable"))?;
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

pub(crate) struct GeneratedStageStore {
    directory: Arc<StageDirectory>,
    root: Path,
    inner: object_store::local::LocalFileSystem,
    limit: u64,
    object_limit: usize,
    kind: OutputKind,
    ledger: Arc<Mutex<Ledger>>,
}
impl Debug for GeneratedStageStore {
    fn fmt(&self, out: &mut Formatter<'_>) -> std::fmt::Result { out.write_str("GeneratedStageStore") }
}
impl Display for GeneratedStageStore {
    fn fmt(&self, out: &mut Formatter<'_>) -> std::fmt::Result { Debug::fmt(self, out) }
}
impl GeneratedStageStore {
    pub(crate) fn new_blob(parent: &FsPath, limit: u64) -> std::result::Result<Arc<Self>, String> {
        Self::new(parent, limit, MAX_STAGE_OBJECTS, OutputKind::ManagedBlob)
    }

    pub(crate) fn new_rewrite(parent: &FsPath, limit: u64, object_limit: usize) -> std::result::Result<Arc<Self>, String> {
        Self::new(parent, limit, object_limit, OutputKind::OrdinaryRewrite)
    }

    pub(crate) fn new_scalar_index(parent: &FsPath, limit: u64, object_limit: usize, index: uuid::Uuid,
        second: Option<uuid::Uuid>) -> std::result::Result<Arc<Self>, String> {
        if index.is_nil() || second.is_some_and(|id| id.is_nil() || id == index) {
            return Err("Scalar stage lacks distinct allocated index identities".into());
        }
        Self::new(parent, limit, object_limit, OutputKind::ScalarIndex(index, second))
    }

    pub(crate) fn new_ivf_flat_index(parent: &FsPath, limit: u64, object_limit: usize, index: uuid::Uuid)
        -> std::result::Result<Arc<Self>, String> {
        if index.is_nil() || object_limit < 2 {
            return Err("IVF_FLAT stage lacks its original two-member allocation".into());
        }
        Self::new(parent, limit, 2, OutputKind::IvfFlatIndex(index))
    }

    pub(crate) fn new_inverted_index(parent: &FsPath, limit: u64, object_limit: usize, index: uuid::Uuid)
        -> std::result::Result<Arc<Self>, String> {
        if index.is_nil() { return Err("Inverted stage lacks its allocated index ID".into()); }
        Self::new(parent, limit, object_limit, OutputKind::InvertedIndex(index))
    }

    pub(crate) fn new_realtime_initialization(parent: &FsPath, limit: u64)
        -> std::result::Result<Arc<Self>, String> {
        Self::new(parent, limit, 4, OutputKind::RealtimeInitialization)
    }

    fn new(parent: &FsPath, limit: u64, object_limit: usize, kind: OutputKind) -> std::result::Result<Arc<Self>, String> {
        if !parent.is_absolute() || limit == 0 || object_limit == 0 || object_limit > MAX_STAGE_OBJECTS {
            return Err("Generated stage requires its admitted absolute spill directory and byte grant".into());
        }
        let parent = parent.canonicalize().map_err(|error| error.to_string())?;
        if !parent.is_dir() { return Err("Generated spill parent is not a directory".into()); }
        let prefix = match kind {
            OutputKind::ManagedBlob => "managed-blob",
            OutputKind::OrdinaryRewrite => "ordinary-compact",
            OutputKind::ScalarIndex(..) => "scalar-index",
            OutputKind::IvfFlatIndex(_) => "ivf-flat-index",
            OutputKind::InvertedIndex(_) => "inverted-index",
            OutputKind::RealtimeInitialization => "realtime-event-init",
        };
        let directory = parent.join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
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
            limit, object_limit, kind, ledger: Arc::new(Mutex::new(Ledger::default())),
        }))
    }
    pub(crate) fn root(&self) -> &Path { &self.root }
    pub(crate) fn relative(&self, object: &Path) -> Result<String> {
        object.as_ref().strip_prefix(self.root.as_ref()).and_then(|suffix| suffix.strip_prefix('/'))
            .filter(|suffix| !suffix.is_empty()).map(str::to_owned)
            .ok_or_else(|| error("Staged generated object is outside its allocated directory"))
    }

    fn require_inside(&self, object: &Path) -> Result<()> {
        if !object.prefix_matches(&self.root) { return Err(error("Generated stage read lies outside its owner")); }
        Ok(())
    }
    fn start(&self, object: &Path) -> Result<()> {
        let relative = self.relative(object)?;
        // Sharing a local stage implementation never shares an allocation or
        // a format's authority. Ordinary COMPACT may only create data files.
        if !self.allows_relative_output(&relative) {
            return Err(error("SDK requested an unallocated generated output namespace"));
        }
        let mut ledger = self.ledger.lock().map_err(|_| error("Generated write ledger unavailable"))?;
        if ledger.sealed || ledger.entries.len() >= self.object_limit || ledger.entries.contains_key(object) {
            return Err(error("Generated staged output count or single allocation exceeded"));
        }
        ledger.entries.insert(object.clone(), Entry::default());
        Ok(())
    }

    fn allows_relative_output(&self, relative: &str) -> bool {
        match self.kind {
            OutputKind::ManagedBlob => relative.starts_with("data/") || relative.starts_with("_blobs/"),
            OutputKind::OrdinaryRewrite => relative.strip_prefix("data/")
                .is_some_and(|name| !name.is_empty() && !name.contains('/') && name.ends_with(".lance")),
            // Both allocated namespaces, when present, share one byte and
            // object ledger. Neither opens the source DATA namespace.
            OutputKind::ScalarIndex(index, second) => [Some(index), second].into_iter().flatten()
                .any(|id| scalar_member(relative, id)),
            // Pinned official Lance15 IVF_FLAT has exactly these two files.
            // Do not let a typed vector stage write arbitrary .idx objects.
            OutputKind::RealtimeInitialization => {
                use lance_table::io::commit::ManifestNamingScheme;
                // Exactly the two official manifests and two SDK sidecars of
                // an empty v1 -> v2 operation; no data or index members.
                let naming = ManifestNamingScheme::V2;
                if [1, 2].into_iter().any(|version| self.relative(
                    &naming.manifest_path(&self.root, version)).is_ok_and(|path| path == relative)) {
                    return true;
                }
                relative.strip_prefix("_transactions/").and_then(|name|
                    name.strip_suffix(".txn")).and_then(|name| name.split_once('-'))
                    .is_some_and(|(base, id)| matches!(base, "0" | "1")
                        && uuid::Uuid::parse_str(id).is_ok_and(|value|
                            !value.is_nil() && value.hyphenated().to_string() == id))
            },
            OutputKind::IvfFlatIndex(index) => relative
                .strip_prefix(&format!("_indices/{}/", index.hyphenated()))
                .is_some_and(|name| matches!(name, "index.idx" | "auxiliary.idx")),
            OutputKind::InvertedIndex(index) => relative
                .strip_prefix(&format!("_indices/{}/", index.hyphenated()))
                .is_some_and(|name| {
                    if name == "metadata.lance" { return true; }
                    let Some(part) = name.strip_prefix("part_") else { return false; };
                    let Some((ordinal, member)) = part.split_once('_') else { return false; };
                    canonical_inverted_partition_ordinal(ordinal)
                        && matches!(member, "docs.lance" | "invert.lance" | "tokens.lance")
                }),
        }
    }

    /// Snapshot the private closed SDK outputs between part encoding and assembly.
    /// This does not authorize object publication or retire any object.
    pub(crate) fn closed_blob_part(&self, expected_bytes: u64) -> Result<Path> {
        if self.kind != OutputKind::ManagedBlob || expected_bytes == 0 {
            return Err(error("Blob part requires its original private stage"));
        }
        let ledger = self.ledger.lock().map_err(|_| error("Generated write ledger unavailable"))?;
        if ledger.sealed || ledger.entries.values().any(|entry| !entry.completed || entry.bytes == 0) {
            return Err(error("Blob part still has unjoined output owners"));
        }
        let mut parts = ledger.entries.iter().filter(|(path, _)|
            self.relative(path).is_ok_and(|relative| relative.starts_with("data/")));
        let (path, entry) = parts.next().ok_or_else(|| error("Official Blob part is absent"))?;
        if entry.bytes != expected_bytes || parts.next().is_some() {
            return Err(error("Official Blob part differs from its closed SDK byte extent"));
        }
        Ok(path.clone())
    }

    /// Freeze exactly successful SDK-written objects, not directory contents.
    pub(crate) fn seal(&self) -> Result<BTreeMap<Path, u64>> {
        let mut ledger = self.ledger.lock().map_err(|_| error("Generated write ledger unavailable"))?;
        if ledger.entries.is_empty() || ledger.entries.values().any(|entry| !entry.completed || entry.bytes == 0) {
            return Err(error("SDK generated stage has unclosed output owners"));
        }
        ledger.sealed = true;
        Ok(ledger.entries.iter().map(|(path, entry)| (path.clone(), entry.bytes)).collect())
    }

    /// For ordinary rewrite, certify the stage after its SDK owners joined.
    /// The separate directory belongs to this attempt alone.
    pub(crate) fn seal_rewrite(&self) -> Result<BTreeMap<Path, u64>> {
        if self.kind != OutputKind::OrdinaryRewrite || Arc::strong_count(&self.directory) != 1 {
            return Err(error("Ordinary rewrite has unjoined local output owners"));
        }
        self.seal()
    }

    /// Seal the separately allocated scalar stage only after every SDK owner joined.
    pub(crate) fn seal_realtime_initialization(&self) -> Result<BTreeMap<Path, u64>> {
        if self.kind != OutputKind::RealtimeInitialization || Arc::strong_count(&self.directory) != 1 {
            return Err(error("Realtime initialization has unjoined local output owners"));
        }
        let inventory = self.seal()?;
        if inventory.len() != 4 {
            return Err(error("Realtime initialization differs from its four joined metadata objects"));
        }
        Ok(inventory)
    }

    pub(crate) fn seal_scalar_index(&self, index: uuid::Uuid, second: Option<uuid::Uuid>)
        -> Result<BTreeMap<Path, u64>> {
        if self.kind != OutputKind::ScalarIndex(index, second) || Arc::strong_count(&self.directory) != 1 {
            return Err(error("Scalar index has unjoined local output owners"));
        }
        let inventory = self.seal()?;
        for id in [Some(index), second].into_iter().flatten() {
            if !inventory.keys().any(|path| self.relative(path).is_ok_and(|name| scalar_member(&name, id))) {
                return Err(error("Scalar stage lacks an allocated contributor's closed members"));
            }
        }
        Ok(inventory)
    }

    pub(crate) fn seal_ivf_flat_index(&self, index: uuid::Uuid) -> Result<BTreeMap<Path, u64>> {
        if self.kind != OutputKind::IvfFlatIndex(index) || Arc::strong_count(&self.directory) != 1 {
            return Err(error("IVF_FLAT stage has unjoined local output owners"));
        }
        let members = self.seal()?;
        // The role-specific write ledger has already restricted the names;
        // both actual physical files must have closed.
        if members.len() != 2 {
            return Err(error("IVF_FLAT stage lacks its original two closed index members"));
        }
        Ok(members)
    }

    pub(crate) fn seal_inverted_index(&self, index: uuid::Uuid) -> Result<BTreeMap<Path, u64>> {
        if self.kind != OutputKind::InvertedIndex(index) || Arc::strong_count(&self.directory) != 1 {
            return Err(error("Inverted stage has unjoined local output owners"));
        }
        let inventory = self.seal()?;
        let prefix = format!("_indices/{}/", index.hyphenated());
        let mut metadata = false;
        let mut partitions = BTreeMap::<String, u8>::new();
        for path in inventory.keys() {
            let relative = self.relative(path)?;
            let name = relative.strip_prefix(&prefix)
                .ok_or_else(|| error("Inverted stage member differs from its allocated index"))?;
            if name == "metadata.lance" { metadata = true; continue; }
            let (ordinal, member) = name.strip_prefix("part_").and_then(|part| part.split_once('_'))
                .ok_or_else(|| error("Inverted stage member lacks its actual partition"))?;
            if !canonical_inverted_partition_ordinal(ordinal) {
                return Err(error("Inverted stage member differs from its canonical partition"));
            }
            let bit = match member {
                "docs.lance" => 1, "invert.lance" => 2, "tokens.lance" => 4,
                _ => return Err(error("Inverted stage member differs from its typed component")),
            };
            *partitions.entry(ordinal.to_owned()).or_default() |= bit;
        }
        if !metadata || partitions.is_empty() || partitions.values().any(|components| *components != 7) {
            return Err(error("Inverted stage lacks its closed metadata and complete partition files"));
        }
        Ok(inventory)
    }

    /// This proves local spill cleanup only. Provider receipts and snapshot
    /// publication remain the responsibility of the original catalog owner.
    pub(crate) fn retire(&self) -> std::result::Result<(), String> {
        if !self.ledger.lock().map_err(|_| "Generated stage ledger unavailable")?.sealed {
            return Err("Cannot retire an unsealed generated stage".into());
        }
        if Arc::strong_count(&self.directory) != 1 {
            return Err("Local generated multipart owners have not yet joined".into());
        }
        self.directory.remove().map_err(|error| error.to_string())
    }
}
fn reserve(ledger: &Arc<Mutex<Ledger>>, path: &Path, limit: u64, bytes: usize) -> Result<()> {
    let mut ledger = ledger.lock().map_err(|_| error("Generated write ledger unavailable"))?;
    let next = ledger.allocated.checked_add(bytes as u64).filter(|value| *value <= limit)
        .ok_or_else(|| error("Generated staging byte grant exhausted"))?;
    let entry = ledger.entries.get_mut(path).filter(|entry| !entry.completed)
        .ok_or_else(|| error("Generated output owner is terminal"))?;
    entry.bytes = entry.bytes.checked_add(bytes as u64)
        .ok_or_else(|| error("Generated object length overflow"))?;
    ledger.allocated = next;
    Ok(())
}
fn completed(ledger: &Arc<Mutex<Ledger>>, path: &Path) -> Result<()> {
    let mut ledger = ledger.lock().map_err(|_| error("Generated write ledger unavailable"))?;
    let entry = ledger.entries.get_mut(path).filter(|entry| !entry.completed)
        .ok_or_else(|| error("Generated output owner is terminal"))?;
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
impl ObjectStore for GeneratedStageStore {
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
        stream::once(async { Err(error("Generated write stage cannot delete objects")) }).boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        // SDK initial existence check may list its own private stage only.
        let prefix = prefix.unwrap_or(&self.root);
        if self.require_inside(prefix).is_err() {
            return stream::once(async { Err(error("Generated stage listing is out of scope")) }).boxed();
        }
        self.inner.list(Some(prefix))
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let prefix = prefix.unwrap_or(&self.root);
        self.require_inside(prefix)?;
        self.inner.list_with_delimiter(Some(prefix)).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> { Err(error("Generated stage cannot copy objects")) }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> Result<()> { Err(error("Generated stage cannot rename objects")) }
}

use futures::StreamExt;

/// The SDK's original table-relative paths are mapped to the isolated stage
/// on writes. Existing inputs are read only by exact receipt; a generated
/// name can never replace an accepted or otherwise unselected source object.
#[derive(Debug)]
pub(crate) struct GeneratedStageOverlay {
    source: Arc<ExactReadOnlyStore>,
    selected: HashSet<Path>,
    original: HashSet<Path>,
    base: Path,
    output: Arc<GeneratedStageStore>,
}
impl Display for GeneratedStageOverlay {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("PrivateGeneratedStageOverlay")
    }
}
impl GeneratedStageOverlay {
    pub(crate) fn new(source: Arc<ExactReadOnlyStore>, selected: HashSet<Path>,
            original: HashSet<Path>, base: Path, output: Arc<GeneratedStageStore>) -> Self {
        Self { source, selected, original, base, output }
    }

    fn local(&self, location: &Path) -> object_store::Result<Path> {
        if self.original.contains(location) || self.selected.contains(location) {
            return Err(error("Generated stage cannot change accepted input"));
        }
        let relative = location.as_ref().strip_prefix(self.base.as_ref())
            .and_then(|suffix| suffix.strip_prefix('/'))
            .filter(|name| self.output.allows_relative_output(name))
            .ok_or_else(|| error("SDK file is outside its private generated output namespace"))?;
        let path = Path::parse(relative)?;
        Ok(Path::from_iter(self.output.root().parts().chain(path.parts())))
    }
}
#[async_trait]
impl ObjectStore for GeneratedStageOverlay {
    async fn put_opts(&self, path: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.output.put_opts(&self.local(path)?, payload, opts).await
    }
    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions)
            -> object_store::Result<Box<dyn MultipartUpload>> {
        self.output.put_multipart_opts(&self.local(path)?, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        if self.selected.contains(path) { return self.source.get_opts(path, opts).await; }
        let mut result = self.output.get_opts(&self.local(path)?, opts).await?;
        result.meta.location = path.clone();
        Ok(result)
    }
    fn delete_stream(&self, _: BoxStream<'static, object_store::Result<Path>>)
            -> BoxStream<'static, object_store::Result<Path>> {
        // Even an SDK error cannot delete accepted data. The private owner
        // retains its own generated directory until the local writers join.
        stream::once(async { Err(error("Generated SDK cannot delete source or publish cleanup")) }).boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::once(async { Err(error("Generated stage has no physical directory discovery")) }).boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(error("Generated stage has no physical directory discovery"))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(error("Generated stage cannot copy source objects"))
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> object_store::Result<()> {
        Err(error("Generated stage cannot rename source objects"))
    }
}
