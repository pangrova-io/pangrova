//! Owned local immutable snapshot data file. File name derives solely from
//! canonical manifest checksum; no peer-supplied path and no second authority.
//! Selection lives in the same GroupDb and is NOT inferred from directory names.
use meta_common::hex::encode_lower;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
};

static NEXT_STAGING: AtomicU64 = AtomicU64::new(1);
fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
fn artifact_kinds(name: &str) -> (bool, bool) {
    let immutable = name
        .strip_prefix("snapshot-")
        .and_then(|v| v.strip_suffix(".bin"))
        .is_some_and(|v| {
            v.len() == 64
                && v.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        });
    let incoming = name
        .strip_prefix("incoming-")
        .and_then(|v| v.split_once('-'))
        .is_some_and(|(pid, seq)| {
            !pid.is_empty()
                && !seq.is_empty()
                && pid.bytes().all(|b| b.is_ascii_digit())
                && seq.bytes().all(|b| b.is_ascii_digit())
        });
    (immutable, incoming)
}
struct Root {
    path: PathBuf,
}
impl Root {
    fn validate(path: &Path) -> io::Result<()> {
        if !path.is_absolute() || fs::canonicalize(path)? != path {
            return Err(invalid("snapshot root not exact canonical local path"));
        }
        for ancestor in path.ancestors() {
            let meta = fs::symlink_metadata(ancestor)?;
            if !meta.is_dir() || meta.file_type().is_symlink() {
                return Err(invalid("snapshot root has symlink or non-directory"));
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if fs::metadata(path)?.permissions().mode() & 0o022 != 0 {
                return Err(invalid("snapshot root writable by another principal"));
            }
        }
        Ok(())
    }
    fn artifact_path(&self, manifest: &[u8]) -> PathBuf {
        self.path.join(format!(
            "snapshot-{}.bin",
            encode_lower(&Sha256::digest(manifest))
        ))
    }
    fn sync(&self) -> io::Result<()> {
        File::open(&self.path)?.sync_all()
    }
}

struct StageReservation {
    bytes: u64,
    linked: bool,
    lease: Weak<()>,
}
#[derive(Default)]
struct Registry {
    artifacts: BTreeMap<PathBuf, Weak<()>>,
    stages: BTreeMap<PathBuf, StageReservation>,
}
pub struct ArtifactStore {
    root: Root,
    max_files: usize,
    max_bytes: u64,
    registry: Mutex<Registry>,
}
pub struct StagingFile {
    path: PathBuf,
    file: File,
    reserve_bytes: u64,
    lease: Arc<()>,
}
/// An owned validated read handle with immutable manifest bytes. Not a path,
/// not a peer-generated id, not a selected-state handle.
pub struct SnapshotData {
    manifest: Vec<u8>,
    file: File,
    _lease: Arc<()>,
}
impl SnapshotData {
    pub fn manifest(&self) -> &[u8] {
        &self.manifest
    }
    pub fn read_handle(&mut self) -> io::Result<&mut File> {
        self.file.seek(SeekFrom::Start(0))?;
        Ok(&mut self.file)
    }
}
/// Egress holds the original immutable artifact lease, never a caller path.
/// A bounded raw digest scan precedes exact chunk iteration; the receiver
/// independently verifies raw SHA and canonical domain content.
pub struct SnapshotTransferSource {
    data: SnapshotData,
    bytes: u64,
    sha: [u8; 32],
    offset: u64,
    chunk: usize,
}
impl SnapshotTransferSource {
    pub fn prepare(mut data: SnapshotData, max_bytes: u64, chunk: usize) -> io::Result<Self> {
        use std::io::Read;
        if chunk == 0 || u64::try_from(chunk).map_err(io::Error::other)? > max_bytes {
            return Err(invalid("invalid snapshot chunk capacity"));
        }
        let bytes = data.file.metadata()?.len();
        if bytes > max_bytes {
            return Err(invalid("snapshot egress exceeds bound"));
        }
        data.file.seek(SeekFrom::Start(0))?;
        let mut digest = Sha256::new();
        let mut handled = 0u64;
        let mut buffer = [0u8; 65536];
        loop {
            let n = data.file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            handled = handled
                .checked_add(n as u64)
                .ok_or_else(|| invalid("snapshot egress size overflow"))?;
            if handled > bytes {
                return Err(invalid("snapshot egress file grew during digest"));
            }
            digest.update(&buffer[..n]);
        }
        if handled != bytes {
            return Err(invalid("snapshot egress file length changed"));
        }
        data.file.seek(SeekFrom::Start(0))?;
        Ok(Self {
            data,
            bytes,
            sha: digest.finalize().into(),
            offset: 0,
            chunk,
        })
    }
    pub fn manifest(&self) -> &[u8] {
        &self.data.manifest
    }
    pub fn artifact_bytes(&self) -> u64 {
        self.bytes
    }
    pub fn artifact_sha256(&self) -> [u8; 32] {
        self.sha
    }
    pub fn next_chunk(&mut self) -> io::Result<Option<(u64, Vec<u8>)>> {
        use std::io::Read;
        if self.offset == self.bytes {
            return Ok(None);
        }
        let cap = u64::try_from(self.chunk).map_err(io::Error::other)?;
        let count =
            usize::try_from((self.bytes - self.offset).min(cap)).map_err(io::Error::other)?;
        let mut out = vec![0u8; count];
        self.data.file.read_exact(&mut out)?;
        let start = self.offset;
        self.offset += count as u64;
        Ok(Some((start, out)))
    }
}
impl StagingFile {
    pub fn writer(&mut self) -> &mut Self {
        self
    }
    pub fn read_handle(&mut self) -> io::Result<&mut File> {
        self.file.seek(SeekFrom::Start(0))?;
        Ok(&mut self.file)
    }
}
impl Write for StagingFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = u64::try_from(bytes.len())
            .map_err(|_| invalid("snapshot stage write size overflow"))?;
        let position = self.file.stream_position()?;
        if position
            .checked_add(n)
            .is_none_or(|end| end > self.reserve_bytes)
        {
            return Err(invalid("snapshot staging write exceeds exact reservation"));
        }
        self.file.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
impl ArtifactStore {
    /// Only trusted group placement owner supplies this dedicated private root.
    pub fn open(db: &crate::GroupDb, max_files: usize, max_bytes: u64) -> io::Result<Self> {
        let root = db.snapshot_directory().map_err(io::Error::other)?;
        // A second private registry would invalidate live staging/GC safety.
        // Claims are sticky for this one opened physical GroupDb lifecycle.
        db.claim_artifact_owner().map_err(io::Error::other)?;
        Self::open_owned(&root, max_files, max_bytes)
    }
    fn open_owned(root: &Path, max_files: usize, max_bytes: u64) -> io::Result<Self> {
        Root::validate(root)?;
        if max_files < 2 || max_bytes == 0 {
            return Err(invalid("invalid snapshot artifact quota"));
        }
        Ok(Self {
            root: Root {
                path: root.to_owned(),
            },
            max_files,
            max_bytes,
            registry: Mutex::new(Registry::default()),
        })
    }
    /// Reclaim only abandoned private incoming names before a new network
    /// receive. Immutable artifacts and every live reservation are untouched;
    /// immutable selection is still exclusively the state owner's GC decision.
    pub fn collect_abandoned_stages(&self) -> io::Result<usize> {
        Root::validate(&self.root.path)?;
        let mut registry = self
            .registry
            .lock()
            .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
        let mut removed = 0usize;
        let mut visited = 0usize;
        for row in fs::read_dir(&self.root.path)? {
            let row = row?;
            let path = row.path();
            visited = visited
                .checked_add(1)
                .ok_or_else(|| invalid("snapshot artifact inventory overflow"))?;
            if visited > self.max_files {
                return Err(invalid("snapshot artifact inventory exceeds bound"));
            }
            let meta = fs::symlink_metadata(&path)?;
            if !meta.is_file() || meta.file_type().is_symlink() {
                return Err(invalid("unknown snapshot artifact entry"));
            }
            let name = row.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| invalid("unknown snapshot artifact name"))?;
            let (immutable, incoming) = artifact_kinds(name);
            if !immutable && !incoming {
                return Err(invalid("unknown non-owned snapshot artifact; preserve"));
            }
            if !incoming
                || registry
                    .stages
                    .get(&path)
                    .is_some_and(|r| r.lease.strong_count() > 0)
            {
                continue;
            }
            fs::remove_file(&path)?;
            registry.stages.remove(&path);
            removed += 1;
        }
        if removed > 0 {
            self.root.sync()?
        }
        Ok(removed)
    }
    pub fn new_stage(&self, reserve_bytes: u64) -> io::Result<StagingFile> {
        Root::validate(&self.root.path)?;
        let mut registry = self
            .registry
            .lock()
            .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
        // An incoming transport may be writing outside the state owner gate.
        // Charge both its complete reserved bytes and possible future hardlink,
        // and keep the exact live stage protected from collection.
        registry.stages.retain(|_, r| r.lease.strong_count() > 0);
        let mut files = 2usize;
        let mut bytes = reserve_bytes
            .checked_mul(2)
            .ok_or_else(|| invalid("snapshot reservation overflow"))?;
        let mut seen_live = 0usize;
        if files > self.max_files || bytes > self.max_bytes {
            return Err(invalid("snapshot reservation exceeds quota"));
        }
        for row in fs::read_dir(&self.root.path)? {
            let row = row?;
            let meta = fs::symlink_metadata(row.path())?;
            if !meta.is_file() || meta.file_type().is_symlink() {
                return Err(invalid("unexpected snapshot root entry"));
            }
            let (file_charge, byte_charge) = if let Some(active) = registry.stages.get(&row.path())
            {
                if meta.len() > active.bytes {
                    return Err(invalid("live stage exceeds recorded reservation"));
                }
                seen_live += 1;
                if active.linked {
                    (1, active.bytes)
                } else {
                    (
                        2,
                        active
                            .bytes
                            .checked_mul(2)
                            .ok_or_else(|| invalid("snapshot reservation overflow"))?,
                    )
                }
            } else {
                (1, meta.len())
            };
            files = files
                .checked_add(file_charge)
                .ok_or_else(|| invalid("snapshot file count overflow"))?;
            bytes = bytes
                .checked_add(byte_charge)
                .ok_or_else(|| invalid("snapshot byte count overflow"))?;
            if files > self.max_files || bytes > self.max_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "snapshot artifact quota exhausted",
                ));
            }
        }
        if seen_live != registry.stages.len() {
            return Err(invalid("live snapshot stage missing from private root"));
        }
        for _ in 0..16 {
            let n = NEXT_STAGING
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .map_err(|_| invalid("snapshot staging id exhausted"))?;
            let path = self
                .root
                .path
                .join(format!("incoming-{}-{}", std::process::id(), n));
            let mut opts = OpenOptions::new();
            opts.read(true).write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            match opts.open(&path) {
                Ok(file) => {
                    let lease = Arc::new(());
                    registry.stages.insert(
                        path.clone(),
                        StageReservation {
                            bytes: reserve_bytes,
                            linked: false,
                            lease: Arc::downgrade(&lease),
                        },
                    );
                    return Ok(StagingFile {
                        path,
                        file,
                        reserve_bytes,
                        lease,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
        Err(invalid(
            "unable to exclusively allocate snapshot staging file",
        ))
    }
    fn lease_locked(registry: &mut Registry, path: &Path) -> Arc<()> {
        if let Some(lease) = registry.artifacts.get(path).and_then(Weak::upgrade) {
            return lease;
        }
        let lease = Arc::new(());
        registry
            .artifacts
            .insert(path.to_owned(), Arc::downgrade(&lease));
        lease
    }
    /// True only for a trusted immutable handle issued by this exact store
    /// and still bound to that exact selected-by-manifest local file identity.
    pub fn owns(&self, data: &SnapshotData) -> io::Result<bool> {
        let path = self.root.artifact_path(&data.manifest);
        let registry = self
            .registry
            .lock()
            .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
        let Some(lease) = registry.artifacts.get(&path).and_then(Weak::upgrade) else {
            return Ok(false);
        };
        if !Arc::ptr_eq(&lease, &data._lease) {
            return Ok(false);
        }
        let current = fs::symlink_metadata(&path)?;
        Self::require_file_identity(&data.file, &current)?;
        Ok(true)
    }
    fn require_file_identity(file: &File, current: &fs::Metadata) -> io::Result<()> {
        let opened = file.metadata()?;
        if !opened.is_file()
            || !current.is_file()
            || current.file_type().is_symlink()
            || opened.len() != current.len()
        {
            return Err(invalid("snapshot file identity changed"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if opened.dev() != current.dev() || opened.ino() != current.ino() {
                return Err(invalid("snapshot file identity changed"));
            }
        }
        Ok(())
    }
    /// Run under the state owner's same serialized gate, after exact durable
    /// current selection and active generation have been verified. Never
    /// unlink a selected artifact or a file with a live SnapshotData handle.
    /// Previous interrupted incoming files are not current authority.
    pub fn collect_unselected(&self, protected: &[&[u8]], maximum: usize) -> io::Result<usize> {
        Root::validate(&self.root.path)?;
        if protected.len() > 2 {
            return Err(invalid(
                "snapshot exact durable protected artifact roster bound",
            ));
        }
        let protected_paths: Vec<_> = protected
            .iter()
            .map(|manifest| self.root.artifact_path(manifest))
            .collect();
        let mut registry = self
            .registry
            .lock()
            .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
        let mut removed = 0usize;
        let mut visited = 0usize;
        for row in fs::read_dir(&self.root.path)? {
            let row = row?;
            let path = row.path();
            visited = visited
                .checked_add(1)
                .ok_or_else(|| invalid("snapshot artifact inventory overflow"))?;
            if visited > self.max_files {
                return Err(invalid("snapshot artifact inventory exceeds bound"));
            }
            let meta = fs::symlink_metadata(&path)?;
            if !meta.is_file() || meta.file_type().is_symlink() {
                return Err(invalid("unknown snapshot artifact entry"));
            }
            let name = row.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| invalid("unknown snapshot artifact name"))?;
            let (immutable, incoming) = artifact_kinds(name);
            if !immutable && !incoming {
                return Err(invalid("unknown non-owned snapshot artifact; preserve"));
            }
            if protected_paths.contains(&path)
                || registry
                    .artifacts
                    .get(&path)
                    .and_then(Weak::upgrade)
                    .is_some()
                || registry
                    .stages
                    .get(&path)
                    .is_some_and(|r| r.lease.strong_count() > 0)
            {
                continue;
            }
            if removed < maximum {
                fs::remove_file(&path)?;
                registry.artifacts.remove(&path);
                registry.stages.remove(&path);
                removed += 1;
            }
        }
        if removed > 0 {
            self.root.sync()?
        }
        registry
            .artifacts
            .retain(|path, weak| weak.strong_count() > 0 || protected_paths.contains(path));
        registry.stages.retain(|_, r| r.lease.strong_count() > 0);
        Ok(removed)
    }
    fn open_path(&self, path: &Path) -> io::Result<File> {
        Root::validate(&self.root.path)?;
        let meta = fs::symlink_metadata(path)?;
        if !meta.is_file() || meta.file_type().is_symlink() {
            return Err(invalid("snapshot artifact not a regular file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o022 != 0 {
                return Err(invalid("snapshot artifact writable by another principal"));
            }
        }
        File::open(path)
    }
    /// Publish an immutable file, never overwrite an existing artifact. Exact
    /// typed validation callback verifies manifest scope/framing/content hash.
    /// Neither link success nor file presence selects it in the state machine.
    pub fn seal<V>(
        &self,
        mut stage: StagingFile,
        manifest: Vec<u8>,
        max_file_bytes: u64,
        mut verify: V,
    ) -> io::Result<SnapshotData>
    where
        V: FnMut(&mut File, &[u8]) -> io::Result<()>,
    {
        if stage.file.metadata()?.len() > max_file_bytes.min(stage.reserve_bytes) {
            return Err(invalid("snapshot staging file exceeds bound"));
        }
        verify(stage.read_handle()?, &manifest)?;
        stage.file.sync_all()?;
        let path = self.root.artifact_path(&manifest);
        let (mut file, lease) = {
            let mut registry = self
                .registry
                .lock()
                .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
            let reserved = registry
                .stages
                .get(&stage.path)
                .ok_or_else(|| invalid("snapshot stage is not owned by this store"))?;
            if reserved.bytes != stage.reserve_bytes
                || reserved
                    .lease
                    .upgrade()
                    .is_none_or(|lease| !Arc::ptr_eq(&lease, &stage.lease))
            {
                return Err(invalid(
                    "snapshot stage identity differs from exact reservation",
                ));
            }
            Self::require_file_identity(&stage.file, &fs::symlink_metadata(&stage.path)?)?;
            let linked = match fs::hard_link(&stage.path, &path) {
                Ok(()) => true,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => false,
                Err(e) => return Err(e),
            };
            let reserved = registry
                .stages
                .get_mut(&stage.path)
                .ok_or_else(|| invalid("snapshot stage reservation missing during seal"))?;
            reserved.linked = linked;
            // Pin the immutable file under the same registry lock as GC,
            // then release the lock for potentially long full verification.
            (
                self.open_path(&path)?,
                Self::lease_locked(&mut registry, &path),
            )
        };
        if file.metadata()?.len() > max_file_bytes {
            return Err(invalid("snapshot artifact exceeds bound"));
        }
        verify(&mut file, &manifest)?;
        // Durably publish complete immutable file before authority selection.
        self.root.sync()?;
        {
            let mut registry = self
                .registry
                .lock()
                .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
            Self::require_file_identity(&stage.file, &fs::symlink_metadata(&stage.path)?)?;
            Self::require_file_identity(&file, &fs::symlink_metadata(&path)?)?;
            // Delete only this exact exclusively created stage (still pinned).
            fs::remove_file(&stage.path)?;
            self.root.sync()?;
            registry.stages.remove(&stage.path);
        }
        file.seek(SeekFrom::Start(0))?;
        Ok(SnapshotData {
            manifest,
            file,
            _lease: lease,
        })
    }
    /// True only for a genuinely absent immutable artifact path under a
    /// validated private root. A missing/corrupt root or a non-regular entry
    /// remains an error; existing bytes still require open_selected validation.
    pub fn selected_missing(&self, manifest: &[u8]) -> io::Result<bool> {
        Root::validate(&self.root.path)?;
        let path = self.root.artifact_path(manifest);
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if !meta.is_file() || meta.file_type().is_symlink() {
                    return Err(invalid("snapshot artifact not a regular file"));
                }
                Ok(false)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(e) => Err(e),
        }
    }
    pub fn open_selected<V>(
        &self,
        manifest: Vec<u8>,
        max_file_bytes: u64,
        mut verify: V,
    ) -> io::Result<SnapshotData>
    where
        V: FnMut(&mut File, &[u8]) -> io::Result<()>,
    {
        let path = self.root.artifact_path(&manifest);
        let (mut file, lease) = {
            let mut registry = self
                .registry
                .lock()
                .map_err(|_| invalid("snapshot artifact registry poisoned"))?;
            (
                self.open_path(&path)?,
                Self::lease_locked(&mut registry, &path),
            )
        };
        if file.metadata()?.len() > max_file_bytes {
            return Err(invalid("selected snapshot exceeds bound"));
        }
        verify(&mut file, &manifest)?;
        Self::require_file_identity(&file, &fs::symlink_metadata(&path)?)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(SnapshotData {
            manifest,
            file,
            _lease: lease,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    #[test]
    fn exclusive_stage_and_exact_selected_artifact() {
        // Unique fixture-owned temp directory, never any existing root.
        let root =
            std::env::temp_dir().join(format!("snapshot-artifact-test-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let store = ArtifactStore::open_owned(&root, 8, 512).unwrap();
        let verify = |file: &mut File, manifest: &[u8]| {
            let mut bytes = Vec::new();
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut bytes)?;
            if bytes != manifest {
                return Err(invalid("fixture bytes differ"));
            }
            Ok(())
        };
        let mut stage = store.new_stage(64).unwrap();
        stage.writer().write_all(b"exact").unwrap();
        let mut artifact = store.seal(stage, b"exact".to_vec(), 64, verify).unwrap();
        let mut data = Vec::new();
        artifact
            .read_handle()
            .unwrap()
            .read_to_end(&mut data)
            .unwrap();
        assert_eq!(data, b"exact");
        assert_eq!(artifact.manifest(), b"exact");
        let copy = store.open_selected(b"exact".to_vec(), 64, verify).unwrap();
        let mut source = SnapshotTransferSource::prepare(copy, 64, 2).unwrap();
        assert_eq!(source.artifact_bytes(), 5);
        assert_eq!(
            source.artifact_sha256(),
            <[u8; 32]>::from(Sha256::digest(b"exact"))
        );
        assert_eq!(source.next_chunk().unwrap(), Some((0, b"ex".to_vec())));
        assert_eq!(source.next_chunk().unwrap(), Some((2, b"ac".to_vec())));
        assert_eq!(source.next_chunk().unwrap(), Some((4, b"t".to_vec())));
        assert_eq!(source.next_chunk().unwrap(), None);
        drop(source);
        let mut peer = store.new_stage(64).unwrap();
        peer.writer().write_all(b"changed").unwrap();
        assert!(store.seal(peer, b"exact".to_vec(), 64, verify).is_err());
        assert!(store.open_selected(b"exact".to_vec(), 64, verify).is_ok());
        assert!(store
            .open_selected(b"unknown".to_vec(), 64, verify)
            .is_err());
        assert!(store.new_stage(1024).is_err());
        assert!(store.collect_unselected(&[], 8).unwrap() > 0); // known failed incoming only
        assert!(store.open_selected(b"exact".to_vec(), 64, verify).is_ok());
        assert_eq!(store.collect_unselected(&[b"exact"], 8).unwrap(), 0);
        drop(artifact);
        assert_eq!(store.collect_unselected(&[], 8).unwrap(), 1);
        assert!(store.open_selected(b"exact".to_vec(), 64, verify).is_err());
        drop(store);
        // Remove only files created inside this exact fresh disposable fixture.
        for entry in fs::read_dir(&root).unwrap() {
            fs::remove_file(entry.unwrap().path()).unwrap();
        }
        fs::remove_dir(root).unwrap();
    }
    #[test]
    fn concurrent_live_stage_budget_gc_and_interrupted_reopen() {
        use std::sync::Barrier;
        let root =
            std::env::temp_dir().join(format!("snapshot-stage-concurrent-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let store = Arc::new(ArtifactStore::open_owned(&root, 4, 128).unwrap());
        let gate = Arc::new(Barrier::new(2));
        let other = store.clone();
        let signal = gate.clone();
        let worker = std::thread::spawn(move || {
            let mut stage = other.new_stage(64).unwrap();
            stage.writer().write_all(b"partial").unwrap();
            signal.wait();
            signal.wait();
            assert!(stage.writer().write_all(&[0; 58]).is_err());
            // Drop interrupted stage. Its unknown physical bytes remain,
            // but no live reservation is represented after actual exit.
        });
        gate.wait();
        assert!(store.new_stage(1).is_err()); // actual 7 bytes != reserved128
        assert_eq!(store.collect_abandoned_stages().unwrap(), 0);
        assert_eq!(store.collect_unselected(&[], 4).unwrap(), 0);
        gate.wait();
        worker.join().unwrap();
        let count = fs::read_dir(&root).unwrap().count();
        assert_eq!(count, 1);
        drop(store);
        // Reopen same private fixture as after process restart; abandoned
        // physical file remains charged until explicit owned cleanup.
        let store = ArtifactStore::open_owned(&root, 4, 128).unwrap();
        assert!(store.new_stage(64).is_err());
        assert_eq!(store.collect_abandoned_stages().unwrap(), 1);
        let mut stage = store.new_stage(64).unwrap();
        stage.writer().write_all(b"exact").unwrap();
        let verify = |file: &mut File, manifest: &[u8]| {
            let mut b = Vec::new();
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut b)?;
            if b != manifest {
                return Err(invalid("fixture bytes differ"));
            }
            Ok(())
        };
        let data = store.seal(stage, b"exact".to_vec(), 64, verify).unwrap();
        assert!(store.owns(&data).unwrap());
        assert_eq!(store.collect_abandoned_stages().unwrap(), 0);
        assert_eq!(store.collect_unselected(&[], 4).unwrap(), 0);
        drop(data);
        assert_eq!(store.collect_unselected(&[], 4).unwrap(), 1);
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn sealed_abandoned_snapshot_needs_selected_aware_collection() {
        let root =
            std::env::temp_dir().join(format!("snapshot-sealed-abandoned-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let store = ArtifactStore::open_owned(&root, 4, 128).unwrap();
        let mut stage = store.new_stage(64).unwrap();
        stage.writer().write_all(b"exact").unwrap();
        let data = store
            .seal(stage, b"exact".to_vec(), 64, |file, manifest| {
                use std::io::Read;
                let mut bytes = Vec::new();
                file.seek(SeekFrom::Start(0))?;
                file.read_to_end(&mut bytes)?;
                if bytes != manifest {
                    return Err(invalid("fixture exact sealed payload differs"));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store.new_stage(64).err().unwrap().kind(),
            io::ErrorKind::StorageFull
        );
        assert_eq!(store.collect_abandoned_stages().unwrap(), 0);
        assert_eq!(store.collect_unselected(&[], 4).unwrap(), 0); // live
        drop(data);
        assert_eq!(store.collect_abandoned_stages().unwrap(), 0); // never immutable
        assert_eq!(store.collect_unselected(&[b"exact"], 4).unwrap(), 0); // selected
        assert_eq!(store.collect_unselected(&[], 4).unwrap(), 1); // exact unselected
        let next = store.new_stage(64).unwrap();
        drop(next);
        assert_eq!(store.collect_abandoned_stages().unwrap(), 1);
        fs::remove_dir(root).unwrap();
    }
    #[test]
    fn durable_active_capture_and_selected_snapshot_both_survive_gc_and_reopen() {
        let root =
            std::env::temp_dir().join(format!("snapshot-active-capture-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let verify = |file: &mut File, manifest: &[u8]| {
            use std::io::Read;
            let mut bytes = Vec::new();
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut bytes)?;
            if bytes != manifest {
                return Err(invalid("fixture exact immutable bytes differ"));
            }
            Ok(())
        };
        {
            let store = ArtifactStore::open_owned(&root, 6, 512).unwrap();
            for raw in [b"selected".as_slice(), b"active-capture", b"orphan"] {
                let mut stage = store.new_stage(64).unwrap();
                stage.writer().write_all(raw).unwrap();
                drop(store.seal(stage, raw.to_vec(), 64, verify).unwrap());
            }
        }
        let store = ArtifactStore::open_owned(&root, 6, 512).unwrap();
        assert_eq!(
            store
                .collect_unselected(&[b"selected", b"active-capture"], 6)
                .unwrap(),
            1
        );
        assert!(store.open_selected(b"orphan".to_vec(), 64, verify).is_err());
        let selected = store
            .open_selected(b"selected".to_vec(), 64, verify)
            .unwrap();
        let active = store
            .open_selected(b"active-capture".to_vec(), 64, verify)
            .unwrap();
        assert_eq!(store.collect_unselected(&[b"selected"], 6).unwrap(), 0); // still live
        drop(active);
        assert_eq!(store.collect_unselected(&[b"selected"], 6).unwrap(), 1);
        assert!(store
            .open_selected(b"active-capture".to_vec(), 64, verify)
            .is_err());
        drop(selected);
        assert_eq!(store.collect_unselected(&[], 6).unwrap(), 1);
        fs::remove_dir(root).unwrap();
    }
    #[test]
    fn actual_process_interrupted_stage_reopen() {
        use std::{
            io::{BufRead, BufReader},
            process::{Command, Stdio},
            time::Duration,
        };
        const ENV: &str = "PANGROVA_OWNED_ARTIFACT_STAGE_CRASH_ROOT";
        if let Some(root) = std::env::var_os(ENV) {
            let root = PathBuf::from(root);
            let store = ArtifactStore::open_owned(&root, 4, 128).unwrap();
            let mut stage = store.new_stage(64).unwrap();
            stage.writer().write_all(b"partial").unwrap();
            stage.file.sync_all().unwrap();
            store.root.sync().unwrap();
            println!("ACTUAL_STAGE_DURABLE");
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::sleep(Duration::from_secs(60))
            }
        }
        let root =
            std::env::temp_dir().join(format!("snapshot-stage-crash-{}", std::process::id()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("actual_process_interrupted_stage_reopen")
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(ENV, &root)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap() > 0 {
                if line.contains("ACTUAL_STAGE_DURABLE") {
                    let _ = tx.send(());
                    break;
                }
                line.clear();
            }
        });
        let reached = rx.recv_timeout(Duration::from_secs(10)).is_ok();
        child.kill().unwrap();
        let status = child.wait().unwrap();
        reader.join().unwrap();
        assert!(reached && !status.success());
        let store = ArtifactStore::open_owned(&root, 4, 128).unwrap();
        assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
        assert!(store.new_stage(64).is_err()); // uncertain abandoned bytes counted
        assert_eq!(store.collect_abandoned_stages().unwrap(), 1);
        let stage = store.new_stage(64).unwrap();
        drop(stage);
        assert_eq!(store.collect_unselected(&[], 4).unwrap(), 1);
        fs::remove_dir(root).unwrap();
    }
}
