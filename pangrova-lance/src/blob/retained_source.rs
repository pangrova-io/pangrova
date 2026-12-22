//! One exact storage/lease owner for retained manifest enumeration, descriptor
//! planning and payload access. Issuing a metadata observation grants no new
//! provider revision or authorization to read objects described by it.
use std::{collections::HashMap, sync::{Arc, atomic::{AtomicU64, Ordering}}, time::{Duration, Instant}};
use async_trait::async_trait;
use object_store::path::Path;
use tokio::runtime::Runtime;
use crate::{
    canonical::pangrova::protocol::v2::{checksum::Algorithm, exact_object_revision_ref::Provider,
        AcceptedSourceSnapshotRef, Checksum, LanceReadObjectReceipt},
    storage::exact_object::ExactObject, storage::exact_version_range::ExactVersionReader,
    storage::joined_owner::{JoinedExactOwner, JoinedObjectStat, JoinedReadSource, JoinedReadTask, JOINED_RANGE_BYTES},
    table::managed_reference::remaining_commit_time,
    table::snapshot::{ReadMembership, SnapshotReadInput},
    ffi::reader::runtime, storage::execution_context::StorageContext,
};

const MAX_BACKEND_CALLS: u64 = 8192;

fn error(message: &'static str) -> object_store::Error {
    object_store::Error::Generic { store: "joined retained source", source: std::io::Error::other(message).into() }
}
pub(crate) fn digest32(value: Option<&Checksum>) -> Result<[u8; 32], String> {
    let value = value.ok_or("Retained selection lacks its original digest")?;
    if value.algorithm != Algorithm::Sha256 as i32 {
        return Err("Retained selection requires SHA-256".into());
    }
    value.digest.as_slice().try_into().map_err(|_| "Retained selection digest length differs".into())
}
struct ReadGrant {
    remaining: AtomicU64,
    calls: AtomicU64,
    deadline: Instant,
}
impl ReadGrant {
    fn enter(&self, bytes: u64) -> object_store::Result<Duration> {
        self.calls.fetch_update(Ordering::AcqRel, Ordering::Acquire,
            |calls| calls.checked_sub(1)).map_err(|_| error("Retained backend call budget exhausted"))?;
        self.remaining.fetch_update(Ordering::AcqRel, Ordering::Acquire,
            |remaining| remaining.checked_sub(bytes)).map_err(|_| error("Retained backend read budget exhausted"))?;
        self.deadline.checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .map(|remaining| remaining.min(Duration::from_secs(30)))
            .ok_or_else(|| error("Retained command deadline expired"))
    }
}

/// Reuse the shared filesystem's actual exact-version HTTP implementation,
/// while retaining the existing joined Native SDK blocking-call latch.
struct ScopedReadOwner {
    reader: Arc<ExactVersionReader>,
    runtime: Arc<Runtime>,
    task: Arc<JoinedReadTask>,
    grant: Arc<ReadGrant>,
}
impl std::fmt::Debug for ScopedReadOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScopedReadOwner")
    }
}
#[async_trait]
impl JoinedExactOwner for ScopedReadOwner {
    async fn stat(&self) -> object_store::Result<JoinedObjectStat> {
        let (reader, runtime, grant) = (self.reader.clone(), self.runtime.clone(), self.grant.clone());
        self.task.blocking_call(move || {
            let timeout = grant.enter(0)?;
            let actual = runtime.block_on(reader.stat(timeout))
                .map_err(|_| error("Exact retained provider HEAD failed"))?;
            Ok(JoinedObjectStat {
                version: actual.version, size: actual.size,
                last_modified_epoch_seconds: actual.last_modified_seconds, etag: actual.etag,
            })
        }).await
    }

    async fn read_at(&self, offset: u64, mut destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        let (reader, runtime, grant) = (self.reader.clone(), self.runtime.clone(), self.grant.clone());
        self.task.blocking_call(move || {
            let timeout = grant.enter(destination.len() as u64)?;
            runtime.block_on(async {
                tokio::time::timeout(timeout, reader.read(offset, &mut destination)).await
                    .map_err(|_| error("Exact retained provider range deadline"))?
                    .map_err(|_| error("Exact retained provider range failed"))
            })?;
            Ok(destination)
        }).await
    }
}

pub(crate) struct RetainedSource<'a> {
    storage: &'a StorageContext,
    pub(crate) root: Path,
    root_uri: &'a str,
    scope: &'a [u8],
    pub(crate) task: Arc<JoinedReadTask>,
    runtime: Arc<Runtime>,
    grant: Arc<ReadGrant>,
}
impl RetainedSource<'_> {
    /// Remaining actual provider byte grant; observe after all entered
    /// command reads have joined, not at the time a range is merely queued.
    pub(crate) fn remaining_read_bytes(&self) -> u64 {
        self.grant.remaining.load(Ordering::Acquire)
    }

    /// Actual scope/key/version/length facts are original receipts, never
    /// current object lookup. The shared transport independently verifies
    /// each historical HEAD and bounded range response.
    pub(crate) async fn open(&self, receipt: &LanceReadObjectReceipt) -> Result<ExactObject, String> {
        digest32(receipt.content_sha256.as_ref())?;
        let revision = receipt.revision.as_ref().ok_or("Retained receipt lacks its original provider version")?;
        let relative = Path::parse(&receipt.relative_path).map_err(|error| error.to_string())?;
        if relative.as_ref().is_empty() || relative.as_ref() != receipt.relative_path
            || revision.scope_sha256.as_slice() != self.scope
            || revision.provider != Provider::S3 as i32
            || !crate::ffi::source_version::valid_version(&revision.version_id)
        {
            return Err("Retained receipt differs from its original root-local S3 scope".into());
        }
        let path = Path::from_iter(self.root.parts().chain(relative.parts()));
        if revision.object_key != path.as_ref() {
            return Err("Retained receipt key differs from its original selected object".into());
        }
        let size = revision.size_bytes.ok_or("Retained receipt lacks its original byte length")?;
        let uri = format!("{}/{}", self.root_uri, receipt.relative_path);
        let owner = Arc::new(ScopedReadOwner {
            reader: Arc::new(self.storage.open_exact_version_reader(&uri, &revision.version_id, size).await?),
            runtime: self.runtime.clone(), task: self.task.clone(), grant: self.grant.clone(),
        });
        let source = JoinedReadSource::new(self.task.clone(), owner, path, revision.version_id.clone(), size)
            .map_err(|error| error.to_string())?;
        ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.map_err(|error| error.to_string())
    }

    pub(crate) fn relative(&self, path: &Path) -> Result<String, String> {
        path.as_ref().strip_prefix(self.root.as_ref()).and_then(|suffix| suffix.strip_prefix('/'))
            .filter(|suffix| !suffix.is_empty()).map(str::to_owned)
            .ok_or("Retained selected object is outside its accepted root".into())
    }
}

// Exact manifest planning and subsequent descriptor/data access share the same
// storage authority, historical version/length validation and drain semantics.
pub(crate) fn joined_source<'a>(
    storage: &'a StorageContext, accepted: &'a AcceptedSourceSnapshotRef, deadline: u64,
    backend_bytes: u64, task: Arc<JoinedReadTask>,
) -> Result<RetainedSource<'a>, String> {
    joined_source_at(storage, &accepted.dataset_uri, &accepted.exact_revision_scope_sha256,
        deadline, backend_bytes, task)
}

// A previously admitted exact provider scope also serves private candidates
// without constructing a premature accepted catalog snapshot.
pub(crate) fn joined_source_at<'a>(
    storage: &'a StorageContext, root_uri: &'a str, scope: &'a [u8], deadline: u64,
    backend_bytes: u64, task: Arc<JoinedReadTask>,
) -> Result<RetainedSource<'a>, String> {
    let url = url::Url::parse(root_uri).map_err(|error| error.to_string())?;
    let (_, root) = object_store::ObjectStoreScheme::parse(&url).map_err(|error| error.to_string())?;
    let remaining = remaining_commit_time(deadline)?;
    Ok(RetainedSource {
        storage, root, root_uri, scope,
        task, runtime: runtime()?, grant: Arc::new(ReadGrant {
            remaining: AtomicU64::new(backend_bytes),
            calls: AtomicU64::new(MAX_BACKEND_CALLS),
            deadline: Instant::now().checked_add(remaining).ok_or("Retained deadline outside monotonic range")?,
        }),
    })
}

/// Require the original revision before reading any manifest. The caller has
/// already validated the catalog and authenticated tenant. The shared reader
/// checks key, version and size again against the provider.
pub(crate) async fn manifest_input(
    source: &RetainedSource<'_>, accepted: &AcceptedSourceSnapshotRef, receipt: &LanceReadObjectReceipt,
) -> Result<SnapshotReadInput, String> {
    if accepted.exact_revision_scope_sha256.len() != 32 || !accepted.dataset_uri.starts_with("s3://")
        || receipt.revision.as_ref().and_then(|revision| revision.size_bytes) != Some(accepted.size_bytes)
        || receipt.relative_path != accepted.manifest_relative_path
        || digest32(receipt.content_sha256.as_ref())? != digest32(accepted.manifest_sha256.as_ref())?
    {
        return Err("Manifest observation requires its original exact root-local S3 receipt".into());
    }
    Ok(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 {
            id: accepted.membership_id.clone(), schema_sha256: digest32(accepted.physical_schema_sha256.as_ref())?,
        },
        version: accepted.version, manifest_sha256: digest32(accepted.manifest_sha256.as_ref())?,
        manifest: source.open(receipt).await?, dataset_root: source.root.clone(),
        bases: HashMap::new(), objects: HashMap::new(),
    })
}
