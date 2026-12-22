//! Scoped physical object access for the modern SDK proof. A caller-supplied
//! authoritative receipt is mandatory; fixture observations are not production
//! inventory or deletion authority. No storage provider is constructed here.
use std::{
    ops::Range,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

#[cfg(feature = "managed-dataset-abi")]
use std::{collections::{HashMap, HashSet}, sync::Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, stream::BoxStream, StreamExt};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};

use crate::table::control_metadata::{
    expected_range, observe, read_exact_range_observed, ObservedRevision,
};
use crate::storage::joined_owner::{JoinedReadSource, JoinedReadTask, JOINED_RANGE_BYTES};

fn denied(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "exact scoped physical object",
        source: std::io::Error::other(message).into(),
    }
}

/// The storage SPI and exact revision receipt were selected by the caller's
/// snapshot authority. An ETag-only local fixture is not a historical provider
/// version claim; it is revalidated before every read.
#[derive(Debug, Clone)]
enum ExactReadSource {
    Sdk(Arc<dyn ObjectStore>),
    Joined(JoinedReadSource),
}

#[derive(Debug, Clone)]
pub(crate) struct ExactObject {
    source: ExactReadSource,
    // Present only for authenticated, versioned S3 Blob members. Includes
    // scope, key, exact revision, length and content digest.
    blob_receipt_sha256: Option<[u8; 32]>,
    receipt: ObjectMeta,
    bound: usize,
}

impl ExactObject {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore>,
        receipt: ObjectMeta,
        bound: usize,
    ) -> object_store::Result<Self> {
        ObservedRevision::new(&receipt)?;
        if bound == 0 {
            return Err(denied("Physical range bound must be positive"));
        }
        Ok(Self {
            source: ExactReadSource::Sdk(store),
            blob_receipt_sha256: None,
            receipt,
            bound,
        })
    }

    pub(crate) async fn from_joined(
        source: JoinedReadSource,
        bound: usize,
    ) -> object_store::Result<Self> {
        if bound == 0 || bound > JOINED_RANGE_BYTES {
            return Err(denied("Joined physical range exceeds its admitted bound"));
        }
        let receipt = source.observe(None).await?;
        Ok(Self { source: ExactReadSource::Joined(source), receipt, bound, blob_receipt_sha256: None })
    }

    #[cfg(feature = "official-candidate")]
    pub(crate) fn with_blob_receipt(mut self, digest: [u8; 32]) -> Self {
        self.blob_receipt_sha256 = Some(digest);
        self
    }

    pub(crate) fn blob_receipt(&self) -> Option<[u8; 32]> {
        self.blob_receipt_sha256
    }

    pub(crate) fn belongs_to_joined_task(&self, task: &Arc<JoinedReadTask>) -> bool {
        match &self.source {
            ExactReadSource::Joined(source) => source.belongs_to(task),
            ExactReadSource::Sdk(_) => false,
        }
    }

    pub(crate) fn location(&self) -> &Path {
        &self.receipt.location
    }
    pub(crate) fn size(&self) -> u64 {
        self.receipt.size
    }

    #[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
    pub(crate) fn original_metadata(&self) -> &ObjectMeta {
        &self.receipt
    }

    pub(crate) async fn verify(&self) -> object_store::Result<ObjectMeta> {
        match &self.source {
            ExactReadSource::Sdk(store) => {
                let revision = ObservedRevision::new(&self.receipt)?;
                let actual = observe(store.as_ref(), self.location(), revision.version()).await?;
                revision.require_metadata(&actual)?;
                Ok(actual)
            }
            ExactReadSource::Joined(source) => source.observe(Some(&self.receipt)).await,
        }
    }

    /// Bounded exact byte ranges. A logical Blob larger than one request is
    /// exposed as sequential chunks with no full-payload allocation.
    pub(crate) async fn stream_range(
        &self,
        range: Range<u64>,
        chunk_size: usize,
    ) -> object_store::Result<BoxStream<'static, object_store::Result<Bytes>>> {
        if range.start > range.end
            || range.end > self.size()
            || chunk_size == 0
            || chunk_size > self.bound
        {
            return Err(denied("Blob range or chunk size exceeds its exact receipt"));
        }
        // Also verify an empty value's object identity, without issuing an
        // invalid zero-length HTTP Range or discovering its current length.
        let observed = self.verify().await?;
        let object = self.clone();
        Ok(stream::try_unfold(
            (object, observed, range.start, range.end),
            move |(object, observed, start, end)| async move {
                if start == end {
                    return Ok(None);
                }
                let limit = start.saturating_add(chunk_size as u64).min(end);
                let result = object.read_observed_range(
                    &observed, start..limit, GetOptions::default(),
                ).await?;
                // The exact-range operation enforces byte and EOF bounds; only one
                // bounded chunk is collected here before advancing the cursor.
                let bytes = result.bytes().await?;
                Ok(Some((bytes, (object, observed, limit, end))))
            },
        )
        .boxed())
    }

    async fn request(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let old = ObservedRevision::new(&self.receipt)?;
        if path != self.location()
            || options
                .version
                .as_deref()
                .is_some_and(|version| Some(version) != old.version())
        {
            return Err(denied(
                "SDK requested a different object or storage revision",
            ));
        }
        if options.head {
            return match &self.source {
                ExactReadSource::Sdk(store) => {
                    let response = store.get_opts(path, old.constrain_options(options)).await?;
                    old.require_metadata(&response.meta)?;
                    Ok(response)
                }
                ExactReadSource::Joined(source) => source.head(&self.receipt, options).await,
            };
        }
        let range = expected_range(options.range.as_ref(), self.receipt.size)?;
        let length = range.end - range.start;
        if length <= self.bound as u64 || length > JOINED_RANGE_BYTES as u64 || options.range.is_none() {
            return self.read_observed_range(&self.receipt, range, options).await;
        }

        // The SDK can coalesce adjacent pages into one bounded logical read.
        // Every physical request still uses the original receipt and conditions.
        let first_end = range.start + self.bound as u64;
        let first = self.read_observed_range(&self.receipt, range.start..first_end, options.clone()).await?;
        let object = self.clone();
        let end = range.end;
        let rest = stream::try_unfold((object, first_end, options), move |(object, start, options)| async move {
            if start == end { return Ok(None); }
            let next = start.saturating_add(object.bound as u64).min(end);
            let part = object.read_observed_range(&object.receipt, start..next, options.clone()).await?;
            Ok(Some((part.bytes().await?, (object, next, options))))
        });
        let mut result = crate::storage::sdk::wrap_get_stream(first, |head| head.chain(rest).boxed());
        result.range = range;
        Ok(result)
    }

    async fn read_observed_range(
        &self,
        observed: &ObjectMeta,
        range: Range<u64>,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        match &self.source {
            ExactReadSource::Sdk(store) => read_exact_range_observed(
                store.as_ref(), observed, range, self.bound, options,
            ).await,
            ExactReadSource::Joined(source) => source.read(observed, range, self.bound, options).await,
        }
    }
}

/// A single bounded metadata-open budget can span every carrier in one
/// accepted snapshot. Clones share consumption, never reset it per file.
#[derive(Debug, Clone)]
pub(crate) struct MetadataReadBudget {
    remaining: Arc<AtomicU64>,
}

impl MetadataReadBudget {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            remaining: Arc::new(AtomicU64::new(limit)),
        }
    }

    pub(crate) fn remaining(&self) -> u64 {
        self.remaining.load(Ordering::Acquire)
    }

    pub(crate) fn charge(&self, size: u64) -> object_store::Result<()> {
        self.remaining
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(size)
            })
            .map_err(|_| denied("Physical file metadata open exceeds its aggregate byte budget"))?;
        Ok(())
    }
}

/// Same generic ObjectStore SPI the official file scheduler consumes. It
/// exposes only the accepted generation(s); all other objects and all
/// mutations are outside the capability. The single-file path retains its
/// existing allocation behavior; SDK dataset-level operations may consume a
/// bounded selected object inventory from the same receipt authority.
#[derive(Debug)]
enum ExactReadInventory {
    Single(ExactObject),
    #[cfg(feature = "managed-dataset-abi")]
    Selected {
        objects: HashMap<Path, ExactObject>,
        read_paths: Arc<Mutex<HashSet<Path>>>,
    },
}

#[derive(Debug)]
pub(crate) struct ExactReadOnlyStore {
    inventory: ExactReadInventory,
    metadata_budget: MetadataReadBudget,
    data_phase: AtomicBool,
}

impl ExactReadOnlyStore {
    #[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
    pub(crate) fn new(object: ExactObject, metadata_budget: u64) -> Self {
        Self::with_budget(object, MetadataReadBudget::new(metadata_budget))
    }

    pub(crate) fn with_budget(object: ExactObject, metadata_budget: MetadataReadBudget) -> Self {
        Self {
            inventory: ExactReadInventory::Single(object),
            metadata_budget,
            data_phase: AtomicBool::new(false),
        }
    }

    /// The supplied keys are already authenticated original object receipts;
    /// no directory discovery, provider construction, or write capability.
    #[cfg(feature = "managed-dataset-abi")]
    pub(crate) fn with_inventory(
        objects: HashMap<Path, ExactObject>,
        read_budget: u64,
    ) -> object_store::Result<Self> {
        if objects.is_empty() || read_budget == 0
            || objects.iter().any(|(path, object)| object.location() != path)
        {
            return Err(denied("Invalid selected exact object inventory"));
        }
        Ok(Self {
            inventory: ExactReadInventory::Selected {
                objects,
                read_paths: Arc::new(Mutex::new(HashSet::new())),
            },
            metadata_budget: MetadataReadBudget::new(read_budget),
            data_phase: AtomicBool::new(false),
        })
    }

    #[cfg(feature = "managed-dataset-abi")]
    pub(crate) fn read_selected_bytes(&self, path: &Path) -> object_store::Result<bool> {
        match &self.inventory {
            ExactReadInventory::Selected { read_paths, .. } => Ok(read_paths.lock()
                .map_err(|_| denied("Selected read evidence is unavailable"))?.contains(path)),
            ExactReadInventory::Single(_) => Ok(false),
        }
    }

    pub(crate) fn allow_data_reads(&self) {
        self.data_phase.store(true, Ordering::Release);
    }

    fn charge_metadata(&self, object: &ExactObject, options: &GetOptions) -> object_store::Result<()> {
        if options.head || self.data_phase.load(Ordering::Acquire) {
            return Ok(());
        }
        let range = expected_range(options.range.as_ref(), object.size())?;
        let size = range.end - range.start;
        self.metadata_budget.charge(size)
    }
}

impl std::fmt::Display for ExactReadOnlyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExactReadOnlyObjectStore")
    }
}

#[async_trait]
impl ObjectStore for ExactReadOnlyStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let object = match &self.inventory {
            ExactReadInventory::Single(object) => object,
            #[cfg(feature = "managed-dataset-abi")]
            ExactReadInventory::Selected { objects, .. } => objects.get(path)
                .ok_or_else(|| denied("Object is absent from the selected exact inventory"))?,
        };
        self.charge_metadata(object, &options)?;
        #[cfg(feature = "managed-dataset-abi")]
        let read_bytes = !options.head;
        let response = object.request(path, options).await?;
        #[cfg(feature = "managed-dataset-abi")]
        if read_bytes && !response.range.is_empty() {
            if let ExactReadInventory::Selected { read_paths, .. } = &self.inventory {
                // A GET response is not evidence that the SDK consumed data.
                // Witness an actual non-empty chunk without allocating a copy
                // or materializing the stream.
                let read_paths = read_paths.clone();
                let path = path.clone();
                return Ok(crate::storage::sdk::wrap_get_stream(response, move |source| {
                    let mut witnessed = false;
                    source.map(move |entry| {
                        let bytes = entry?;
                        if !witnessed && !bytes.is_empty() {
                            read_paths.lock()
                                .map_err(|_| denied("Selected read evidence is unavailable"))?
                                .insert(path.clone());
                            witnessed = true;
                        }
                        Ok(bytes)
                    }).boxed()
                }));
            }
        }
        Ok(response)
    }
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(denied("Read-only exact object cannot publish data"))
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(denied(
            "Read-only exact object cannot publish multipart data",
        ))
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations
            .map(|entry| {
                entry.and_then(|_| Err(denied("Read-only exact object cannot delete data")))
            })
            .boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::once(async {
            Err(denied(
                "Read-only exact object cannot discover other objects",
            ))
        })
        .boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(denied(
            "Read-only exact object cannot discover other objects",
        ))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(denied("Read-only exact object cannot copy data"))
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> object_store::Result<()> {
        Err(denied("Read-only exact object cannot rename data"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{memory::InMemory, GetRange, ObjectStoreExt};

    #[test]
    fn coalesced_read_pins_the_same_revision_across_physical_chunks() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let store = Arc::new(InMemory::new());
            let path = Path::from("immutable-member");
            store.put(&path, Bytes::from_static(b"abcdef").into()).await.unwrap();
            let object = ExactObject::new(store.clone(), store.head(&path).await.unwrap(), 2).unwrap();
            let options = GetOptions { range: Some(GetRange::Bounded(1..6)), ..Default::default() };
            let first = object.request(&path, options.clone()).await.unwrap();
            assert_eq!(first.range, 1..6);
            assert_eq!(first.bytes().await.unwrap().as_ref(), b"bcdef");

            let mut stream = object.request(&path, options).await.unwrap().into_stream();
            assert_eq!(stream.next().await.unwrap().unwrap().as_ref(), b"bc");
            store.put(&path, Bytes::from_static(b"ABCDEF").into()).await.unwrap();
            assert!(stream.next().await.unwrap().is_err());
            assert!(stream.next().await.is_none());
        });
    }
}
