//! Private, bounded file staging. Only the final storage PUT creates the allocated object.
use std::fmt::{Display, Formatter};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
#[cfg(pangrova_sdk_local_stage_output)]
use std::{
    fs::OpenOptions,
    io::{self, Write},
    sync::Mutex,
};
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::FutureExt;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, MultipartUpload, ObjectStore, PutOptions, PutPayload, PutResult, Result,
    UploadPart,
};
use sha2::{Digest, Sha256};

use crate::storage::sdk::StageMultipartOptions;

/// A write-before byte ledger for this one private writer directory. This is
/// not yet a shared task/global spill lease covering other operators.
pub(crate) struct FileStage {
    directory: PathBuf,
    file: PathBuf,
    quota: Arc<Quota>,
    opened: Arc<AtomicBool>,
    object: Path,
    limit: u64,
    #[cfg(pangrova_sdk_local_stage_output)]
    local_digest: Arc<Mutex<Option<[u8; 32]>>>,
}

impl FileStage {
    pub(crate) fn new(parent: &FsPath, spill_bytes: u64) -> std::result::Result<Self, String> {
        if !parent.is_absolute() || spill_bytes == 0 {
            return Err(
                "Physical file staging requires an absolute directory and explicit byte grant"
                    .into(),
            );
        }
        let parent = parent.canonicalize().map_err(|error| error.to_string())?;
        if !parent.is_dir() {
            return Err("Task spill directory is not a directory".into());
        }
        let directory = parent.join(format!("physical-{}", uuid::Uuid::new_v4()));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        let file = directory.join("data.lance");
        let object = Path::from_absolute_path(&file).map_err(|error| error.to_string())?;
        builder
            .create(&directory)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            directory,
            file,
            quota: Arc::new(Quota {
                used: AtomicU64::new(0),
                limit: spill_bytes,
            }),
            opened: Arc::new(AtomicBool::new(false)),
            object,
            limit: spill_bytes,
            #[cfg(pangrova_sdk_local_stage_output)]
            local_digest: Arc::new(Mutex::new(None)),
        })
    }

    /// Both SDK representation adapters share this one allocation and write-before ledger.
    pub(crate) fn bounded_store(&self, inner: Arc<dyn ObjectStore>) -> BoundedStore {
        BoundedStore {
            inner,
            object: self.object.clone(),
            quota: self.quota.clone(),
            opened: self.opened.clone(),
        }
    }
    pub(crate) fn object(&self) -> &Path {
        &self.object
    }

    /// Open the same private stage through one explicitly owned local sink.
    /// It shares the existing write-before ledger and single-open ownership
    /// with both SDK ObjectStore representations.
    #[cfg(pangrova_sdk_local_stage_output)]
    pub(crate) fn open_local_output(&self) -> io::Result<LocalStageOutput> {
        if self.opened.swap(true, Ordering::AcqRel) {
            return Err(io::Error::other("Physical stage may only be written once"));
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&self.file)?;
        Ok(LocalStageOutput {
            file: Some(file),
            quota: self.quota.clone(),
            position: 0,
            failed: false,
            hasher: Sha256::new(),
            closed_digest: Arc::clone(&self.local_digest),
        })
    }

    /// One-pass digest of bytes actually completed by the local writer. It is
    /// not the later provider's exact object receipt or publication evidence.
    #[cfg(pangrova_sdk_local_stage_output)]
    pub(crate) fn closed_local_digest(&self) -> io::Result<[u8; 32]> {
        let digest = *self.local_digest
            .lock()
            .map_err(|_| io::Error::other("Physical local stage digest is unavailable"))?;
        digest.ok_or_else(|| io::Error::other("Physical local stage has no closed content digest"))
    }

    /// The original completed ordinary encoder retains this single opened
    /// file throughout bounded provider transfer. Never expose its path.
    #[cfg(feature = "official-candidate")]
    pub(crate) fn open_completed_input(&self) -> std::result::Result<File, String> {
        self.closed_local_digest().map_err(|error| error.to_string())?;
        let size = self.size()?;
        let input = File::open(&self.file).map_err(|error| error.to_string())?;
        if input.metadata().map_err(|error| error.to_string())?.len() != size {
            return Err("Original completed physical file extent differs".into());
        }
        Ok(input)
    }

    /// Open one existing private file. Callers supply the actual transfer buffer;
    /// neither the reader nor checksum validation allocates a file-sized payload.
    fn transfer(&self) -> std::result::Result<StageTransfer, String> {
        let expected = self.size()?;
        let input = File::open(&self.file).map_err(|error| error.to_string())?;
        Ok(StageTransfer {
            input,
            remaining: expected,
            digest: Sha256::new(),
        })
    }

    /// Legacy single-PUT destination already owns the entire Native payload.
    /// Fill its final storage directly and digest while the bytes are hot.
    pub(crate) fn load(&self, output: &mut [u8]) -> std::result::Result<[u8; 32], String> {
        let mut transfer = self.transfer()?;
        if output.len() as u64 != transfer.remaining {
            return Err("Payload allocation differs from closed file size".into());
        }
        for chunk in output.chunks_mut(TRANSFER_CHUNK) {
            transfer.read_chunk(chunk)?;
        }
        transfer.finish()
    }

    /// Feed an already-owned unpublished destination, with a caller-supplied
    /// buffer and synchronous backpressure. This operation does not select a
    /// provider or path, close/publish the sink, or mint an object receipt.
    #[cfg(pangrova_sdk_local_stage_output)]
    pub(crate) fn transfer_into(
        &self,
        sink: &mut impl Write,
        scratch: &mut [u8],
    ) -> std::result::Result<(), String> {
        if scratch.is_empty() {
            return Err("Closed stage transfer requires a nonempty scratch buffer".into());
        }
        let expected = self
            .closed_local_digest()
            .map_err(|error| error.to_string())?;
        let mut transfer = self.transfer()?;
        while transfer.remaining != 0 {
            let len = transfer.remaining
                .min(TRANSFER_CHUNK as u64)
                .min(scratch.len() as u64) as usize;
            let chunk = &mut scratch[..len];
            transfer.read_chunk(chunk)?;
            sink.write_all(chunk).map_err(|error| error.to_string())?;
        }
        if transfer.finish()? != expected {
            return Err("Transferred stage differs from its closed content digest".into());
        }
        Ok(())
    }

    // Observed local encoder bytes, including its write-before reservation.
    // This is a rollover hint only; the same hard stage quota remains authoritative.
    #[cfg(feature = "official-candidate")]
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.quota.used.load(Ordering::Acquire)
    }

    pub(crate) fn size(&self) -> std::result::Result<u64, String> {
        let size = std::fs::metadata(&self.file)
            .map_err(|error| error.to_string())?
            .len();
        if size < 40 || size > self.limit {
            return Err("Closed physical file violates its staging byte grant".into());
        }
        Ok(size)
    }

    pub(crate) fn version(&self) -> std::result::Result<(u16, u16), String> {
        self.size()?;
        let mut input = File::open(&self.file).map_err(|error| error.to_string())?;
        input
            .seek(SeekFrom::End(-8))
            .map_err(|error| error.to_string())?;
        let mut footer = [0u8; 8];
        input
            .read_exact(&mut footer)
            .map_err(|error| error.to_string())?;
        if &footer[4..] != b"LANC" {
            return Err("Closed physical file has invalid footer magic".into());
        }
        Ok((
            u16::from_le_bytes(footer[..2].try_into().unwrap()),
            u16::from_le_bytes(footer[2..4].try_into().unwrap()),
        ))
    }

    pub(crate) fn close(&self) -> std::result::Result<(), String> {
        match std::fs::remove_dir_all(&self.directory) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

// Per-call transfer bound, independent of encoded file length.
const TRANSFER_CHUNK: usize = 64 * 1024;

struct StageTransfer {
    input: File,
    remaining: u64,
    digest: Sha256,
}
impl StageTransfer {
    fn read_chunk(&mut self, output: &mut [u8]) -> std::result::Result<(), String> {
        let remaining = self.remaining
            .checked_sub(output.len() as u64)
            .ok_or("Stage transfer exceeds the sealed encoding length")?;
        self.input.read_exact(output).map_err(|error| error.to_string())?;
        self.digest.update(&*output);
        self.remaining = remaining;
        Ok(())
    }

    fn finish(mut self) -> std::result::Result<[u8; 32], String> {
        let mut tail = [0; 1];
        if self.remaining != 0 || self.input.read(&mut tail).map_err(|error| error.to_string())? != 0 {
            return Err("Closed staged file changed while transferring bytes".into());
        }
        Ok(self.digest.finalize().into())
    }
}

impl Drop for FileStage {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.directory) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!("Physical file staging cleanup failed: {error}");
            }
        }
    }
}

/// Local spill output whose writes complete on the calling staging thread.
/// No multipart upload, detached operation or second allocation is created.
#[cfg(pangrova_sdk_local_stage_output)]
pub(crate) struct LocalStageOutput {
    file: Option<File>,
    quota: Arc<Quota>,
    position: u64,
    failed: bool,
    hasher: Sha256,
    closed_digest: Arc<Mutex<Option<[u8; 32]>>>,
}

#[cfg(pangrova_sdk_local_stage_output)]
impl LocalStageOutput {
    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    pub(crate) fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.failed {
            return Err(io::Error::other("Physical local stage is closed or failed"));
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("Physical local stage is closed"))?;
        self.failed = true;
        let next = self
            .position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("Physical stage position overflow"))?;
        // Reserve before any bytes are written. A partial I/O failure retains
        // its conservative allocation, and this terminal sink cannot resume.
        self.quota.reserve(bytes.len()).map_err(io::Error::other)?;
        file.write_all(bytes)?;
        self.hasher.update(bytes);
        self.position = next;
        self.failed = false;
        Ok(bytes.len())
    }

    pub(crate) fn flush(&mut self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("Physical local stage has failed"));
        }
        if let Some(file) = self.file.as_mut() {
            self.failed = true;
            file.flush()?;
            self.failed = false;
        }
        Ok(())
    }

    /// Idempotent successful local closure, not a remote publication receipt.
    pub(crate) fn finish(&mut self) -> io::Result<u64> {
        self.flush()?;
        if let Some(file) = self.file.as_ref() {
            self.failed = true;
            if file.metadata()?.len() != self.position {
                return Err(io::Error::other(
                    "Physical local stage size differs from closed output",
                ));
            }
            self.file.take();
            let digest: [u8; 32] = std::mem::take(&mut self.hasher).finalize().into();
            *self.closed_digest.lock().map_err(|_| {
                io::Error::other("Physical local stage digest could not be closed")
            })? = Some(digest);
            self.failed = false;
        }
        Ok(self.position)
    }
}

#[derive(Debug)]
struct Quota {
    used: AtomicU64,
    limit: u64,
}
impl Quota {
    fn reserve(&self, bytes: usize) -> Result<()> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes as u64)
                    .filter(|next| *next <= self.limit)
            })
            .map(|_| ())
            .map_err(|_| error("Physical staging byte grant exhausted"))
    }
}

pub(crate) fn error(message: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "task-bounded-physical-stage",
        source: std::io::Error::other(message).into(),
    }
}

#[derive(Debug)]
pub(crate) struct BoundedStore {
    pub(crate) inner: Arc<dyn ObjectStore>,
    pub(crate) object: Path,
    quota: Arc<Quota>,
    opened: Arc<AtomicBool>,
}
impl BoundedStore {
    /// Isolated metadata candidate memory owned by one admitted synchronous
    /// mutation command. The same write-before byte ledger as file staging
    /// prevents an allocation from exceeding its granted artifact bytes.
    #[cfg(feature = "official-candidate")]
    pub(crate) fn private_metadata(object: Path, limit: u64) -> Self {
        Self {
            inner: Arc::new(object_store::memory::InMemory::new()),
            object,
            quota: Arc::new(Quota { used: AtomicU64::new(0), limit }),
            opened: Arc::new(AtomicBool::new(false)),
        }
    }
    fn claim(&self, location: &Path) -> Result<()> {
        self.require(location)?;
        if self.opened.swap(true, Ordering::AcqRel) {
            return Err(error("Physical stage may only be written once"));
        }
        Ok(())
    }
    pub(crate) fn require(&self, location: &Path) -> Result<()> {
        require_path(&self.object, location)
    }
}

pub(crate) fn require_path(object: &Path, location: &Path) -> Result<()> {
    if location != object {
        return Err(error("Physical stage path escapes its task allocation"));
    }
    Ok(())
}
impl Display for BoundedStore {
    fn fmt(&self, output: &mut Formatter<'_>) -> std::fmt::Result {
        write!(output, "TaskBoundedPhysicalStage")
    }
}

impl BoundedStore {
    pub(crate) async fn put_bounded(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.claim(location)?;
        self.quota.reserve(payload.content_length())?;
        self.inner.put_opts(location, payload, opts).await
    }
    pub(crate) async fn put_multipart_bounded(
        &self,
        location: &Path,
        opts: StageMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.claim(location)?;
        Ok(Box::new(BoundedUpload {
            inner: self.inner.put_multipart_opts(location, opts).await?,
            quota: self.quota.clone(),
        }))
    }
    pub(crate) async fn get_bounded(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult> {
        self.require(location)?;
        self.inner.get_opts(location, options).await
    }
}

#[derive(Debug)]
struct BoundedUpload {
    inner: Box<dyn MultipartUpload>,
    quota: Arc<Quota>,
}
#[async_trait]
impl MultipartUpload for BoundedUpload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        if let Err(error) = self.quota.reserve(payload.content_length()) {
            return async move { Err(error) }.boxed();
        }
        self.inner.put_part(payload)
    }
    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await
    }
    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}
