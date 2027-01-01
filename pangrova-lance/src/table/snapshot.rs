//! Private migration seam for the existing Native Lance reader, qualified
//! against the pinned modern SDK by the independent SDK test graph. The old
//! production SDK cannot link this graph in-process. This module exports no
//! C symbols and creates no provider, catalog membership, write or GC route.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StructArray};
use arrow_schema::{ffi::FFI_ArrowSchema, DataType, Field, Schema, SchemaRef};
use futures::{stream::BoxStream, Stream, TryStreamExt};
use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::{
    format::{Fragment, IndexMetadata, Manifest},
    io::{
        commit::{ManifestLocation, ManifestNamingScheme},
        manifest::{read_manifest, read_manifest_indexes},
    },
};
use object_store::path::Path;
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;

use crate::{
    table::accepted_objects::{AcceptedObjects, SnapshotAuthority},
    blob::descriptor::{self, ResolvedBlob},
    storage::exact_object::{ExactObject, ExactReadOnlyStore, MetadataReadBudget},
    storage::joined_owner::JoinedReadTask,
    read::physical_file::{legacy_digest, read_visible_blob_row, METADATA_BUDGET},
    read::reader_output::{ExportedBatch, ReadProgress, ROW_POSITION, STABLE_ROW_ID},
    read::row_lineage::{
        require_readable_fragments, PartitionVisibility, StableRowScope, MAX_PARTITION_ROWS,
    },
    read::schema_projection::{
        projected_file_indices, select_schema, OpenedFragmentProjection, ProjectionSchemaContract,
        StructChildren,
    },
    schema::semantic_schema_v3::SemanticSchemaIdentityV3,
};

const PAGE_ROWS: usize = 4096;
pub(crate) const MAX_FIELDS: usize = 256;
const MAX_BASES: usize = 4096;
const MAX_RECEIPTS: usize = 65_536;
// Same bounded selection size as the existing private catalog receipt query.
// A format requirement does not confer an original provider object revision.
pub(crate) const MAX_PARTITION_REQUIREMENTS: usize = 256;
pub(crate) const MAX_PARTITION_REQUIREMENT_BYTES: usize = 512 * 1024;
pub(crate) const MAX_DECODED_BYTES: usize = 64 * 1024 * 1024;

fn invalid(message: impl Into<String>) -> Error {
    Error::invalid_input(message.into())
}

/// The caller already authenticated these canonical manifest base definitions
/// and selected each storage SPI. Path is the corresponding store-local root;
/// it is not inferred from an untrusted format URI. Some(0) remains explicit.
pub(crate) struct AuthorizedBase {
    pub(crate) recorded_uri: String,
    pub(crate) path: Path,
    pub(crate) is_dataset_root: bool,
}

/// Supplied by the governing accepted source membership + exact object receipt
/// inventory. This is not a constructor for catalog/provider authority.
pub(crate) enum ReadMembership {
    /// Exact existing Pangrova accepted source membership path and intent tag.
    CatalogV1 { id: String, schema_sha256: [u8; 32] },
    /// Separately authorized, externally retained observation, never an accepted write membership.
    Observed { id: String, version: u64, schema_sha256: [u8; 32] },
    /// Private official Lance15 semantic schema contract. The caller must already possess the
    /// accepted manifest and exact object inventory; no public catalog or ABI
    /// creates this variant yet.
    CatalogV3 {
        id: String,
        schema_identity: SemanticSchemaIdentityV3,
    },
    /// Official SDK historical compatibility fixture, never public admission.
    #[cfg(all(test, feature = "schema-fixtures"))]
    SdkFixture(String),
}

impl ReadMembership {
    fn id(&self) -> &str {
        match self {
            Self::CatalogV1 { id, .. } | Self::CatalogV3 { id, .. } | Self::Observed { id, .. } => id,
            #[cfg(all(test, feature = "schema-fixtures"))]
            Self::SdkFixture(id) => id,
        }
    }

    pub(crate) fn require_path(&self, dataset_root: &Path, manifest_path: &Path) -> Result<()> {
        match self {
            Self::CatalogV1 { id, .. } | Self::CatalogV3 { id, .. } => {
                if id.len() != 64
                    || !id
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    || manifest_path
                        != &dataset_root
                            .clone()
                            .join("_pangrova")
                            .join("prepared")
                            .join(format!("{id}.manifest"))
                {
                    return Err(invalid(
                        "Manifest path differs from existing accepted membership",
                    ));
                }
            }
            Self::Observed { id, version, .. } => {
                let versions = dataset_root.clone().join("_versions");
                if id.is_empty() || *version == 0
                    || (*manifest_path != versions.clone().join(format!("{version}.manifest"))
                        && *manifest_path != versions.join(format!("{:020}.manifest", !*version))) {
                    return Err(invalid("External manifest path differs from the observed version"));
                }
            }
            #[cfg(all(test, feature = "schema-fixtures"))]
            Self::SdkFixture(id) => {
                if id.is_empty()
                    || !manifest_path.prefix_matches(&dataset_root.clone().join("_versions"))
                {
                    return Err(invalid("Invalid isolated SDK fixture manifest path"));
                }
            }
        }
        Ok(())
    }

    fn require_manifest(&self, manifest: &Manifest) -> Result<()> {
        match self {
            Self::CatalogV1 { id, .. } | Self::CatalogV3 { id, .. } => {
                if manifest.tag.as_ref() != Some(id) {
                    return Err(invalid(
                        "Manifest intent tag differs from accepted membership",
                    ));
                }
            }
            #[cfg(all(test, feature = "schema-fixtures"))]
            Self::SdkFixture(_) => return Ok(()),
            Self::Observed { version, .. } => {
                if manifest.version != *version || manifest.branch.is_some() || manifest.index_section.is_some()
                    || !manifest.base_paths.is_empty() || manifest.has_managed_blobs()
                    || manifest.fragments.len() != 1 || manifest.fragments.iter().any(|f|
                        f.deletion_file.is_some() || f.has_spilled_row_lineage() || !f.overlays.is_empty()
                            || f.files.len() != 1 || f.files[0].base_id.is_some()) {
                    return Err(invalid("External observation requires its original plain partition"));
                }
            }
        }
        match self {
            Self::CatalogV1 { schema_sha256, .. } | Self::Observed { schema_sha256, .. } => {
                // Existing V1 membership freezes the legacy ordinary schema.
                // Its metadata-free digest is never a semantic Blob identity.
                let schema = Schema::from(&manifest.schema);
                if legacy_digest(&schema)? != *schema_sha256 {
                    return Err(invalid("Accepted membership legacy schema fence differs"));
                }
            }
            Self::CatalogV3 {
                schema_identity, ..
            } => {
                // Validate the actual format schema before converting it. The
                // manifest bytes and accepted base/receipt inventory remain
                // independently checked by SnapshotReadSession::open.
                manifest.schema.validate()?;
                if !schema_identity.matches(&Schema::from(&manifest.schema)) {
                    return Err(invalid(
                        "Accepted membership semantic schema identity differs",
                    ));
                }
            }
            #[cfg(all(test, feature = "schema-fixtures"))]
            Self::SdkFixture(_) => {}
        }
        Ok(())
    }
}

pub(crate) struct SnapshotReadInput {
    pub(crate) membership: ReadMembership,
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) manifest: ExactObject,
    pub(crate) dataset_root: Path,
    pub(crate) bases: HashMap<u32, AuthorizedBase>,
    pub(crate) objects: HashMap<(Option<u32>, Path), ExactObject>,
}

fn require_joined_read_sources<'a>(
    task: &Arc<JoinedReadTask>,
    manifest: &ExactObject,
    mut objects: impl Iterator<Item = &'a ExactObject>,
) -> Result<()> {
    if !manifest.belongs_to_joined_task(task)
        || objects.any(|object| !object.belongs_to_joined_task(task))
    {
        return Err(invalid("Selected partition sources belong to another read owner"));
    }
    Ok(())
}

/// Single immutable accepted manifest and private visible-row scope. No API
/// accepts another caller-supplied Manifest or a naked physical row address
/// after admission, including a different manifest with the same version.
pub(crate) struct SnapshotReadSession {
    manifest: Manifest,
    manifest_object: ExactObject,
    objects: AcceptedObjects,
    stable_rows: OnceCell<StableRowScope>,
    manifest_inline_visibility: bool,
    index_inventory: OnceCell<Vec<IndexMetadata>>,
    row_budget: u64,
    membership: ReadMembership,
    manifest_sha256: [u8; 32],
    metadata_budget: u64,
    decoded_budget: usize,
}

#[cfg(all(feature = "ordinary-row-delete", any(feature = "qualification", feature = "official-candidate")))]
#[path = "mutation/row_delete.rs"]
mod row_delete;

#[cfg(feature = "official-candidate")]
#[path = "maintenance/indexed_compaction.rs"]
pub(crate) mod indexed_compaction;
#[cfg(feature = "official-candidate")]
#[path = "maintenance/descriptor.rs"]
mod ordinary_compaction_descriptor;
#[cfg(feature = "official-candidate")]
#[path = "maintenance/compaction.rs"]
pub(crate) mod ordinary_compaction;
#[cfg(feature = "official-candidate")]
#[path = "mutation/schema.rs"]
mod schema_mutation;
#[cfg(feature = "official-candidate")]
#[path = "mutation/schema_type.rs"]
mod schema_type_change;

#[cfg(feature = "official-candidate")]
#[path = "mutation/transaction_observe.rs"]
mod transaction_observe;

#[cfg(feature = "official-candidate")]
#[path = "mutation/schema_observe.rs"]
mod schema_mutation_observe;
#[cfg(feature = "official-candidate")]
#[path = "mutation/deletion_observe.rs"]
mod row_deletion_observe;
#[cfg(feature = "official-candidate")]
#[path = "realtime/initialization.rs"]
pub(crate) mod realtime_event_initialization;
#[cfg(feature = "official-candidate")]
#[path = "realtime/history.rs"]
pub(crate) mod realtime_event_history;

#[cfg(feature = "managed-dataset-abi")]
#[path = "index/query.rs"]
pub(crate) mod index_query;
#[cfg(feature = "official-candidate")]
#[path = "index/scalar_build.rs"]
pub(crate) mod scalar_index_build;
#[cfg(feature = "official-candidate")]
#[path = "../ffi/index/scalar_control.rs"]
pub(crate) mod scalar_index_control;

/// Actual physical partition metadata from the immutable accepted manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestPartition {
    pub(crate) partition_id: u64,
    pub(crate) physical_rows: u64,
    pub(crate) visible_rows: Option<u64>,
}

/// The SDK's top-level field identity in its exact stored schema order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestSourceField {
    pub(crate) field_id: i32,
    pub(crate) name: String,
}

pub(crate) struct ManifestPartitionPage {
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) total_partitions: usize,
    pub(crate) partitions: Vec<ManifestPartition>,
    pub(crate) next_partition_id: Option<u64>,
}

/// A bounded page of the official stored index metadata, in original manifest
/// order. This is a declaration, not verified physical index object coverage,
/// a list of usable index implementations, or authority to query/delete them.
/// The borrowed entries never cross the Native storage SPI.
pub(crate) struct ManifestIndexPage<'a> {
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) total_segments: usize,
    pub(crate) segments: &'a [IndexMetadata],
    pub(crate) next_offset: Option<usize>,
}

/// Declared index file metadata paired with the original selected provider
/// receipt. The receipt has been verified, but does not confer write/GC
/// authority or establish retrieval eligibility.
pub(crate) struct ManifestIndexFilePage<'a> {
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) segment_uuid: uuid::Uuid,
    pub(crate) total_declared_files: usize,
    pub(crate) files: Vec<&'a ExactObject>,
    pub(crate) next_offset: Option<usize>,
}

const MAX_INDEX_PAGE_SEGMENTS: usize = 256;
// Use the same bounded exact receipt request budget as physical partition
// reads without coupling the segment/page semantics of the two operations.
const MAX_INDEX_FILE_PAGE: usize = MAX_PARTITION_REQUIREMENTS;
const MAX_INDEX_FILE_PAGE_BYTES: usize = MAX_PARTITION_REQUIREMENT_BYTES;

/// A local write stage tied to the exact accepted source manifest. The
/// surrounding catalog still owns allocation, provider receipts and CAS.
#[cfg(all(feature = "staged-writer", feature = "qualification"))]
pub(crate) struct AcceptedAppendStage {
    source_manifest_sha256: [u8; 32],
    writer: crate::write::staged_writer::ModernStagedWriter,
}

/// Closed immutable append metadata remains tied to the same original
/// accepted manifest even after the local encoder and spill are released.
#[cfg(all(feature = "ordinary-append", feature = "qualification"))]
pub(crate) struct VerifiedAppendFile {
    source_manifest_sha256: [u8; 32],
    file: crate::write::staged_writer::VerifiedStagedFile,
}

#[cfg(all(feature = "staged-writer", feature = "qualification"))]
impl AcceptedAppendStage {
    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.writer.write(batch).await
    }

    /// # Safety
    /// The supplied C Data array and borrowed schema form one valid Native batch.
    pub(crate) async unsafe fn write_native_c_data(
        &mut self,
        array: &mut arrow_array::ffi::FFI_ArrowArray,
        schema: &FFI_ArrowSchema,
    ) -> Result<()> {
        unsafe { self.writer.write_native_c_data(array, schema).await }
    }

    pub(crate) fn conversion_copied_bytes(&self) -> u64 {
        self.writer.conversion_copied_bytes()
    }

    pub(crate) async fn finish(
        &mut self,
    ) -> Result<Option<lance_file::writer::FileWriteSummary>> {
        let summary = self.writer.finish().await?;
        if summary.is_none() {
            // An empty append has no output to transfer or prepare.
            self.writer.close_completed_stage()?;
        }
        Ok(summary)
    }

    pub(crate) fn closed_facts(&self) -> Result<&crate::write::staged_writer::StagedFileFacts> {
        self.writer.closed_facts()
    }

    /// Transfer only this exact accepted append's sealed encoding. The
    /// caller owns the destination, any provider-specific conditional create,
    /// and its independent original-version receipt. Do not commit a sink
    /// unless this complete byte-and-digest check succeeded.
    pub(crate) fn transfer_into(
        &self,
        sink: &mut impl std::io::Write,
        scratch: &mut [u8],
    ) -> Result<()> {
        self.writer.closed_stage()?.transfer_into(sink, scratch)
            .map_err(Error::invalid_input)
    }

    pub(crate) fn closed_stage(&self) -> Result<&crate::write::physical_stage::FileStage> {
        self.writer.closed_stage()
    }
}

impl SnapshotReadSession {
    /// A joined Native-side session receives an already selected object
    /// inventory from the original authority. Check the caller-owned task
    /// scope before any SDK manifest IO; do not discover more objects.
    pub(crate) async fn open_joined(
        input: SnapshotReadInput,
        task: &Arc<JoinedReadTask>,
        row_budget: u64,
        metadata_budget: u64,
        decoded_budget: usize,
    ) -> Result<Arc<Self>> {
        if input.objects.len() > MAX_PARTITION_REQUIREMENTS {
            return Err(invalid("Joined partition receipt inventory exceeds its bound"));
        }
        require_joined_read_sources(task, &input.manifest, input.objects.values())?;
        Self::open(input, row_budget, metadata_budget, decoded_budget).await
    }

    pub(crate) async fn open(
        input: SnapshotReadInput,
        row_budget: u64,
        metadata_budget: u64,
        decoded_budget: usize,
    ) -> Result<Arc<Self>> {
        Self::open_with(input, row_budget, metadata_budget, decoded_budget, |membership, _| Ok(membership)).await
    }

    // Run the private schema resolver only after exact path, bytes and version verification.
    async fn open_with(
        input: SnapshotReadInput, row_budget: u64, metadata_budget: u64, decoded_budget: usize,
        resolve: impl FnOnce(ReadMembership, &Manifest) -> Result<ReadMembership>,
    ) -> Result<Arc<Self>> {
        if input.version == 0
            || row_budget == 0
            || row_budget > MAX_PARTITION_ROWS
            || input.manifest.size() == 0
            || input.manifest.size() > metadata_budget
            || metadata_budget == 0
            || metadata_budget > METADATA_BUDGET
            || decoded_budget == 0
            || decoded_budget > MAX_DECODED_BYTES
            || input.bases.len() > MAX_BASES
            || input.objects.len() > MAX_RECEIPTS
        {
            return Err(invalid("Invalid bounded accepted manifest admission"));
        }
        input
            .membership
            .require_path(&input.dataset_root, input.manifest.location())?;
        let mut digest = Sha256::new();
        let mut stream = input
            .manifest
            .stream_range(0..input.manifest.size(), 64 * 1024)
            .await?;
        while let Some(chunk) = stream.try_next().await? {
            digest.update(chunk);
        }
        let hash: [u8; 32] = digest.finalize().into();
        if hash != input.manifest_sha256 {
            return Err(invalid(
                "Accepted manifest differs from its exact byte digest",
            ));
        }
        let location = input.manifest.location().clone();
        let size = input.manifest.size();
        let mut sdk = LanceStore::memory();
        sdk.inner = Arc::new(ExactReadOnlyStore::new(
            input.manifest.clone(),
            metadata_budget,
        ));
        let manifest = read_manifest(&sdk, &location, Some(size)).await?;
        if manifest.version != input.version || manifest.base_paths.len() != input.bases.len() {
            return Err(invalid(
                "Accepted manifest version or base inventory differs",
            ));
        }
        let membership = resolve(input.membership, &manifest)?;
        membership.require_manifest(&manifest)?;
        require_readable_fragments(&manifest)?;
        let mut roots = HashMap::from([(None, input.dataset_root)]);
        for (&id, definition) in &manifest.base_paths {
            let base = input
                .bases
                .get(&id)
                .ok_or_else(|| invalid("Unaccepted manifest base ID"))?;
            if definition.path != base.recorded_uri
                || definition.is_dataset_root != base.is_dataset_root
            {
                return Err(invalid(
                    "Manifest base definition differs from accepted authority",
                ));
            }
            roots.insert(Some(id), base.path.clone());
        }
        for ((base, path), object) in &input.objects {
            if object.location() != path
                || !roots
                    .get(base)
                    .is_some_and(|root| path.prefix_matches(root))
            {
                return Err(invalid(
                    "Receipt location differs from its accepted exact base",
                ));
            }
        }
        let authority = SnapshotAuthority::verified(
            location,
            manifest.version,
            hash.iter().map(|byte| format!("{byte:02x}")).collect(),
        );
        let objects = AcceptedObjects {
            authority,
            base_roots: roots,
            receipts: input.objects,
        };
        // Admission is exact manifest metadata, not a whole-table row index.
        // Only an explicit stable-ID lookup below lazily builds that separately
        // bounded index. Ordinary Native reads qualify one partition at a time.
        let manifest_inline_visibility = crate::read::row_visibility::manifest_has_inline_visibility(&manifest);
        Ok(Arc::new(Self {
            manifest_inline_visibility,
            manifest,
            manifest_object: input.manifest,
            objects,
            stable_rows: OnceCell::new(),
            index_inventory: OnceCell::new(),
            row_budget,
            membership,
            manifest_sha256: hash,
            metadata_budget,
            decoded_budget,
        }))
    }

    /// Existing C ABI Dataset read-unit fields. Source membership and storage
    /// catalog scope remain authenticated by the outer Native read admission.
    /// The ordinary C Data path preserves the frozen legacy schema fence; a
    /// semantic Blob schema still needs an explicit future product contract.
    pub(crate) fn partition(
        self: &Arc<Self>,
        partition_id: u64,
        physical_rows: u64,
        manifest_sha256: [u8; 32],
        schema_sha256: [u8; 32],
    ) -> Result<PartitionReader> {
        if matches!(&self.membership, ReadMembership::CatalogV3 { .. }) {
            return Err(invalid(
                "V3 membership requires a semantic read-unit identity",
            ));
        }
        if manifest_sha256 != self.manifest_sha256
            || legacy_digest(&self.schema())? != schema_sha256
        {
            return Err(invalid(
                "Read unit differs from the accepted manifest or historical schema fence",
            ));
        }
        self.partition_for_manifest(partition_id, physical_rows, manifest_sha256)
    }

    /// Private modern read unit. An accepted V3 session and its exact typed
    /// identity must agree before selecting a physical fragment. The existing
    /// C ABI remains a separate V1 entry point; it acquires no semantic fallback.
    pub(crate) fn partition_v3(
        self: &Arc<Self>,
        partition_id: u64,
        physical_rows: u64,
        manifest_sha256: [u8; 32],
        schema_identity: SemanticSchemaIdentityV3,
    ) -> Result<PartitionReader> {
        match &self.membership {
            ReadMembership::CatalogV3 {
                schema_identity: accepted,
                ..
            } if *accepted == schema_identity => {}
            _ => {
                return Err(invalid(
                    "Read unit differs from its accepted semantic identity",
                ))
            }
        }
        self.partition_for_manifest(partition_id, physical_rows, manifest_sha256)
    }

    fn partition_for_manifest(
        self: &Arc<Self>,
        partition_id: u64,
        physical_rows: u64,
        manifest_sha256: [u8; 32],
    ) -> Result<PartitionReader> {
        if manifest_sha256 != self.manifest_sha256 {
            return Err(invalid("Read unit differs from the accepted manifest"));
        }
        let fragment_index = crate::read::fragment_page::find_fragment(
            &self.manifest.fragments,
            partition_id,
        )
        .ok_or_else(|| invalid("Read unit partition is absent from its accepted manifest"))?;
        let fragment = &self.manifest.fragments[fragment_index];
        if fragment.physical_rows.map(|rows| rows as u64) != Some(physical_rows)
            || physical_rows > self.row_budget
        {
            return Err(invalid(
                "Read unit physical row count differs from the accepted manifest",
            ));
        }
        Ok(PartitionReader {
            session: Arc::clone(self),
            fragment_index,
            next_offset: 0,
            columns: None,
            visibility: None,
            projection: None,
            children: StructChildren::default(),
            metadata: MetadataReadBudget::new(self.metadata_budget),
            progress: ReadProgress::default(),
        })
    }

    /// Positive complete ordinary mutation closure derived from the actual
    /// accepted format manifest, not from the caller's echoed seal. The
    /// first cohort is stable-row, no-index, no-Blob, single-base snapshots.
    #[cfg(feature = "official-candidate")]
    pub(crate) fn require_complete_mutation_scope(&self) -> Result<()> {
        if !self.manifest.uses_stable_row_ids()
            || self.manifest.index_section.is_some()
            || self.manifest.has_managed_blobs()
            || self.manifest.branch.is_some()
            || !self.manifest.base_paths.is_empty()
            || self.manifest.fragments.iter().any(|fragment| !fragment.overlays.is_empty())
        {
            return Err(invalid("Mutation requires an ordinary complete stable-row snapshot"));
        }
        let mut required = HashSet::new();
        let mut rows = 0u64;
        for fragment in self.manifest.fragments.iter() {
            let physical_rows = fragment.physical_rows
                .ok_or_else(|| invalid("Mutation scope lacks its physical row count"))? as u64;
            rows = rows.checked_add(physical_rows)
                .filter(|count| *count <= self.row_budget)
                .ok_or_else(|| invalid("Mutation scope exceeds its accepted physical row grant"))?;
            for file in &fragment.files {
                let receipt = self.objects.file(&self.manifest, file)?;
                required.insert((file.base_id, receipt.location().clone()));
            }
            if let Some(deletion) = fragment.deletion_file.as_ref().filter(|file| !file.is_inline()) {
                let path = self.objects.deletion_path(&self.manifest, fragment.id, deletion)?;
                self.objects.require(deletion.base_id, &path)?;
                required.insert((deletion.base_id, path));
            }
        }
        if required.len() != self.objects.receipts.len()
            || self.objects.receipts.keys().any(|key| !required.contains(key))
        {
            return Err(invalid("Mutation receipt scope differs from the complete SDK manifest dependencies"));
        }
        Ok(())
    }

    /// Read the complete stored index declarations for this selected snapshot
    /// from its original exact manifest receipt. Unlike the high-level SDK
    /// index selection API, the raw metadata reader preserves unknown and
    /// system entries. No directory listing or SDK latest version is used.
    pub(crate) async fn index_inventory_page(
        &self,
        manifest_sha256: [u8; 32],
        offset: usize,
        page_size: usize,
    ) -> Result<ManifestIndexPage<'_>> {
        if manifest_sha256 != self.manifest_sha256
            || page_size == 0
            || page_size > MAX_INDEX_PAGE_SEGMENTS
        {
            return Err(invalid("Invalid accepted index inventory page"));
        }
        let inventory = self.index_inventory.get_or_try_init(|| async {
            if self.manifest.index_section.is_none() {
                return Ok(Vec::new());
            }
            let mut sdk = LanceStore::memory();
            sdk.inner = Arc::new(ExactReadOnlyStore::new(
                self.manifest_object.clone(),
                self.metadata_budget,
            ));
            // The raw section reader consumes the explicit path and size. The
            // prepared catalog path is not inferred from a naming convention.
            let location = ManifestLocation {
                version: self.manifest.version,
                path: self.manifest_object.location().clone(),
                size: Some(self.manifest_object.size()),
                naming_scheme: ManifestNamingScheme::V1,
                e_tag: None,
                identity: Some(self.membership.id().to_owned()),
                last_modified: None,
            };
            read_manifest_indexes(&sdk, &location, &self.manifest).await
        }).await?;
        if offset > inventory.len() {
            return Err(invalid("Accepted index inventory offset is out of range"));
        }
        let end = offset.saturating_add(page_size).min(inventory.len());
        Ok(ManifestIndexPage {
            version: self.manifest.version,
            manifest_sha256: self.manifest_sha256,
            total_segments: inventory.len(),
            segments: &inventory[offset..end],
            next_offset: (end < inventory.len()).then_some(end),
        })
    }

    /// Reconcile one selected segment's declared file page with exact
    /// provider receipts from the original accepted object inventory.
    /// None means the SDK has no declared file inventory; it is not an empty
    /// authoritative inventory. Index execution and GC remain gated.
    pub(crate) async fn index_file_page(
        &self,
        manifest_sha256: [u8; 32],
        segment_offset: usize,
        file_offset: usize,
        page_size: usize,
    ) -> Result<Option<ManifestIndexFilePage<'_>>> {
        if page_size == 0 || page_size > MAX_INDEX_FILE_PAGE {
            return Err(invalid("Invalid accepted index file page size"));
        }
        let page = self.index_inventory_page(manifest_sha256, segment_offset, 1).await?;
        let segment = page.segments.first()
            .ok_or_else(|| invalid("Selected index segment is absent from the accepted manifest"))?;
        let Some(declarations) = segment.files.as_deref().filter(|files| !files.is_empty()) else {
            return Ok(None);
        };
        if file_offset > declarations.len() || declarations.len() > MAX_RECEIPTS {
            return Err(invalid("Declared index file inventory exceeds its accepted scope"));
        }
        let end = file_offset.saturating_add(page_size).min(declarations.len());
        let mut receipts = Vec::with_capacity(end - file_offset);
        let mut page_bytes = 0usize;
        for declaration in &declarations[file_offset..end] {
            page_bytes = page_bytes.checked_add(declaration.path.len())
                .ok_or_else(|| invalid("Index file metadata page exceeds its byte bound"))?;
            if page_bytes > MAX_INDEX_FILE_PAGE_BYTES {
                return Err(invalid("Index file metadata page exceeds its byte bound"));
            }
            receipts.push(self.objects.index_file(&self.manifest, segment, declaration)?);
        }
        // Verify all selected receipts before returning any of them. This
        // checks the original observed revision, never discovers a new one.
        self.manifest_object.verify().await?;
        for receipt in &receipts {
            receipt.verify().await?;
        }
        Ok(Some(ManifestIndexFilePage {
            version: page.version,
            manifest_sha256: page.manifest_sha256,
            segment_uuid: segment.uuid,
            total_declared_files: declarations.len(),
            files: receipts,
            next_offset: (end < declarations.len()).then_some(end),
        }))
    }

    /// Page the same immutable SDK manifest already verified at admission.
    /// No new listing, metadata clone or row read is performed.
    pub(crate) fn partition_page(
        &self,
        after: Option<u64>,
        page_size: usize,
    ) -> Result<ManifestPartitionPage> {
        let (page, has_more) = crate::read::fragment_page::ordered_fragment_page(
            &self.manifest.fragments,
            after,
            page_size,
        )
        .map_err(invalid)?;
        let metadata = MetadataReadBudget::new(self.metadata_budget);
        let partitions = page
            .iter()
            .map(|fragment| {
                Ok(ManifestPartition {
                    partition_id: fragment.id,
                    physical_rows: fragment
                        .physical_rows
                        .ok_or_else(|| invalid("Accepted partition lacks physical rows"))?
                        as u64,
                    visible_rows: self.manifest_inline_visibility.then(|| {
                        crate::read::row_visibility::manifest_partition_visible_rows(
                            fragment, self.manifest.version, &metadata)
                    }).transpose()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let next_partition_id = if has_more {
            Some(
                partitions
                    .last()
                    .ok_or_else(|| invalid("Accepted partition page cannot be empty"))?
                    .partition_id,
            )
        } else {
            None
        };
        Ok(ManifestPartitionPage {
            version: self.manifest.version,
            manifest_sha256: self.manifest_sha256,
            total_partitions: self.manifest.fragments.len(),
            partitions,
            next_partition_id,
        })
    }

    pub(crate) fn schema(&self) -> Schema {
        (&self.manifest.schema).into()
    }

    /// Build an ordinary metadata-only candidate from this exact accepted
    /// parent; neither these bytes nor a successful SDK build publish it.
    #[cfg(all(feature = "schema-project", feature = "qualification"))]
    pub(crate) async fn prepare_schema_reorder(
        &self,
        order: &[i32],
        intent_id: &str,
        transaction_id: uuid::Uuid,
        timestamp_nanos: u128,
    ) -> Result<crate::write::snapshot_change::PreparedSnapshotChange> {
        self.manifest_object.verify().await?;
        crate::write::snapshot_change::prepare_reorder(
            &self.manifest,
            self.manifest_sha256,
            order,
            intent_id,
            transaction_id,
            timestamp_nanos,
            self.metadata_budget,
        )
    }

    /// Private ordinary append encoding uses exactly this accepted schema.
    /// Its successful local stage remains a candidate, never publication.
    #[cfg(all(feature = "staged-writer", feature = "qualification"))]
    pub(crate) async fn stage_ordinary_append(
        &self,
        parent: &std::path::Path,
        spill_bytes: u64,
        writer_cache_bytes: u64,
    ) -> Result<AcceptedAppendStage> {
        self.manifest_object.verify().await?;
        use lance_file::version::ConcreteFileVersion;
        let format = self.manifest.data_storage_format.lance_file_format();
        let modern = match &self.membership {
            ReadMembership::CatalogV3 { .. } => true,
            #[cfg(all(test, feature = "schema-fixtures"))]
            ReadMembership::SdkFixture(_) => true,
            _ => false,
        };
        if format != ConcreteFileVersion::V2_0
            && !(format == ConcreteFileVersion::V2_2 && modern)
        {
            return Err(invalid("Ordinary append stage requires its admitted file grammar"));
        }
        Ok(AcceptedAppendStage {
            source_manifest_sha256: self.manifest_sha256,
            writer: crate::write::staged_writer::ModernStagedWriter::open_for_accepted_schema(
                parent,
                spill_bytes,
                writer_cache_bytes,
                format,
                &self.manifest.schema,
            )?,
        })
    }

    /// Prepare an ordinary append after the caller acquired the original
    /// exact output receipt through its allocated producer route. Read back
    /// that same immutable object in bounded ranges, not a latest observation.
    /// Nothing here grants a new receipt, updates the catalog or publishes.
    #[cfg(all(feature = "ordinary-append", feature = "qualification"))]
    pub(crate) async fn prepare_ordinary_append(
        &self,
        stage: &mut AcceptedAppendStage,
        output: &ExactObject,
        allocated_name: &str,
        intent_id: &str,
        transaction_id: uuid::Uuid,
        timestamp_nanos: u128,
    ) -> Result<crate::write::snapshot_change::PreparedSnapshotChange> {
        let file = self.verify_ordinary_append_file(stage, output, allocated_name).await?;
        let prepared = self.prepare_ordinary_append_many(&[file], intent_id, transaction_id, timestamp_nanos).await?;
        stage.writer.close_completed_stage()?;
        Ok(prepared)
    }

    /// Complete one member of a multi-file append. The caller gets the
    /// verified descriptor once the stage has released its private spill.
    #[cfg(all(feature = "ordinary-append", feature = "qualification"))]
    pub(crate) async fn complete_ordinary_append_file(
        &self,
        stage: &mut AcceptedAppendStage,
        output: &ExactObject,
        allocated_name: &str,
    ) -> Result<VerifiedAppendFile> {
        let file = self.verify_ordinary_append_file(stage, output, allocated_name).await?;
        stage.writer.close_completed_stage()?;
        Ok(file)
    }

    #[cfg(all(feature = "ordinary-append", feature = "qualification"))]
    async fn verify_ordinary_append_file(
        &self,
        stage: &AcceptedAppendStage,
        output: &ExactObject,
        allocated_name: &str,
    ) -> Result<VerifiedAppendFile> {
        self.manifest_object.verify().await?;
        let facts = stage.closed_facts()?;
        if stage.source_manifest_sha256 != self.manifest_sha256 {
            return Err(invalid("Append stage differs from the original accepted manifest"));
        }
        let file = facts.verify_data_file(
            &self.manifest.schema,
            self.manifest.data_storage_format.lance_file_format(),
            self.objects.root(None)?,
            allocated_name,
            output,
        ).await?;
        Ok(VerifiedAppendFile { source_manifest_sha256: self.manifest_sha256, file })
    }

    /// Prepare a deterministic metadata-only append from the caller's
    /// existing attempt order, using the same original accepted manifest.
    #[cfg(all(feature = "ordinary-append", feature = "qualification"))]
    pub(crate) async fn prepare_ordinary_append_many(
        &self,
        files: &[VerifiedAppendFile],
        intent_id: &str,
        transaction_id: uuid::Uuid,
        timestamp_nanos: u128,
    ) -> Result<crate::write::snapshot_change::PreparedSnapshotChange> {
        self.manifest_object.verify().await?;
        if files.is_empty() || files.len() > crate::write::staged_writer::MAX_ORDINARY_STAGED_FILES
            || files.iter().any(|file| file.source_manifest_sha256 != self.manifest_sha256)
        {
            return Err(invalid("Append file stages differ from the original accepted manifest"));
        }
        let files = files.iter().map(|file| file.file.clone()).collect::<Vec<_>>();
        crate::write::snapshot_change::prepare_append_many(
            &self.manifest,
            self.manifest_sha256,
            &files,
            intent_id,
            transaction_id,
            timestamp_nanos,
            self.metadata_budget,
        )
    }

    /// Ordinary replacement uses the modern accepted V3 source and the
    /// official fresh field-ID allocation. The private local file stage
    /// cannot publish or alter that source.
    #[cfg(all(feature = "ordinary-create", feature = "qualification"))]
    pub(crate) async fn stage_ordinary_replacement(
        &self,
        parent: &std::path::Path,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        schema: SchemaRef,
    ) -> Result<crate::qualification::dataset_stage::DatasetOverwriteStage> {
        self.manifest_object.verify().await?;
        if !matches!(&self.membership, ReadMembership::CatalogV3 { .. }) {
            return Err(invalid("Ordinary replacement requires its accepted V3 source"));
        }
        crate::qualification::dataset_stage::DatasetOverwriteStage::open_replacement(
            &self.manifest, self.manifest_sha256, self.objects.root(None)?.clone(),
            parent, spill_bytes, writer_cache_bytes, schema,
        )
    }

    /// The candidate references only newly allocated successful outputs.
    /// The original exact accepted version and historical objects remain
    /// owned by the existing metadata lifecycle.
    #[cfg(all(feature = "ordinary-create", feature = "qualification"))]
    pub(crate) async fn prepare_ordinary_replacement_many(
        &self,
        stages: &[crate::qualification::dataset_stage::CompletedOverwriteFile],
        intent_id: &str,
        transaction_id: uuid::Uuid,
        timestamp_nanos: u128,
    ) -> Result<crate::write::snapshot_change::PreparedSnapshotChange> {
        self.manifest_object.verify().await?;
        if !matches!(&self.membership, ReadMembership::CatalogV3 { .. }) {
            return Err(invalid("Ordinary replacement requires its accepted V3 source"));
        }
        crate::qualification::dataset_stage::DatasetOverwriteStage::prepare_replacement_many(
            &self.manifest, self.manifest_sha256, self.objects.root(None)?, stages,
            intent_id, transaction_id, timestamp_nanos, self.metadata_budget,
        )
    }

    async fn stable_scope(&self) -> Result<&StableRowScope> {
        self.stable_rows.get_or_try_init(|| {
            StableRowScope::from_manifest(
                self.membership.id().to_owned(), &self.manifest, &self.objects,
                self.row_budget.min(crate::read::row_lineage::MAX_STABLE_SCOPE_ROWS), self.metadata_budget,
            )
        }).await
    }

    /// Manifest-only: authenticates the persisted physical shape and actual
    /// Lance15 Blob semantics independently. It returns planning evidence,
    /// never a reader or an authority for an object discovered in a manifest.
    pub(crate) async fn observe_blob_manifest(
        input: SnapshotReadInput, partition_id: u64, physical_rows: u64, field_id: i32,
        metadata_budget: u64,
    ) -> Result<(SemanticSchemaIdentityV3, Vec<PartitionObjectRequirement>)> {
        if field_id < 0 { return Err(invalid("Blob field ID must be nonnegative")); }
        let manifest_sha256 = input.manifest_sha256;
        let session = Self::open_retained_metadata(input, metadata_budget).await?;
        let ReadMembership::CatalogV3 { schema_identity, .. } = &session.membership else {
            return Err(invalid("Missing independently observed semantic schema"));
        };
        // Checks manifest fragment membership, original row bound and row budget;
        // unlike a projected reader, no carrier/deletion/row-index bytes are read.
        session.partition_v3(partition_id, physical_rows, manifest_sha256, *schema_identity)?;
        let selected = session.blob_descriptor_requirements(manifest_sha256, partition_id, field_id)?;
        if !(1..=3).contains(&selected.len()) || selected.iter().any(|r| r.base.is_some()) {
            return Err(invalid("Blob observation requires bounded root-local descriptor dependencies"));
        }
        Ok((*schema_identity, selected))
    }

    /// Enumerate physical coordinates and, where proved by the manifest alone,
    /// visible rows. This never opens external deletion or data carriers, an
    /// index or payload, and does not qualify a row reader.
    pub(crate) async fn retained_partition_page(
        input: SnapshotReadInput, after: Option<u64>, page_size: usize, metadata_budget: u64,
    ) -> Result<ManifestPartitionPage> {
        Self::open_retained_metadata(input, metadata_budget).await?.partition_page(after, page_size)
    }

    /// Resolve a physical candidate while borrowing one authenticated manifest.
    /// The result cannot authorize a Blob read; the reader still proves the stable row.
    pub(crate) async fn retained_blob_location(
        input: SnapshotReadInput,
        row: u64,
        expected_rows: u64,
        max_fragments: usize,
        metadata_budget: u64,
    ) -> Result<(ManifestPartitionPage, u32, usize)> {
        let session = Self::open_retained_metadata(input, metadata_budget).await?;
        let fragments = &session.manifest.fragments;
        let (fragment, offset, inspected) = crate::read::fragment_page::locate_append_only_row(
            fragments, row, expected_rows, max_fragments,
        ).map_err(invalid)?;
        let physical_rows = fragment.physical_rows
            .ok_or_else(|| invalid("Selected Blob fragment lacks its original row count"))? as u64;
        Ok((ManifestPartitionPage {
            version: session.manifest.version,
            manifest_sha256: session.manifest_sha256,
            total_partitions: fragments.len(),
            partitions: vec![ManifestPartition {
                partition_id: fragment.id,
                physical_rows,
                visible_rows: Some(physical_rows),
            }],
            next_partition_id: None,
        }, offset, inspected))
    }

    /// Observe original top-level IDs from the same authenticated manifest and
    /// bounded first page, without assigning IDs from Arrow/declaration ordinals.
    pub(crate) async fn retained_partition_page_with_fields(
        input: SnapshotReadInput, metadata_budget: u64,
    ) -> Result<(ManifestPartitionPage, Vec<ManifestSourceField>, Option<i32>)> {
        let session = Self::open_retained_metadata(input, metadata_budget).await?;
        let fields = &session.manifest.schema.fields;
        if fields.is_empty() || fields.len() > MAX_FIELDS {
            return Err(invalid("Original manifest field roster exceeds its bound"));
        }
        let mut ids = HashSet::new();
        let mut names = HashSet::new();
        let original_fields = fields.iter().map(|field| {
            if field.id < 0 || field.name.trim().is_empty() || field.name.len() > 1024
                || field.name.bytes().any(|byte| byte < 32 || byte == 127)
                || !ids.insert(field.id) || !names.insert(field.name.as_str()) {
                return Err(invalid("Invalid original manifest field identity"));
            }
            Ok(ManifestSourceField { field_id: field.id, name: field.name.clone() })
        }).collect::<Result<Vec<_>>>()?;
        // Deleted and nested fields can have higher IDs than all visible roots.
        let next_field_id = session.manifest.max_allocated_field_id
            .filter(|_| session.manifest.uses_non_reusable_field_ids())
            .and_then(|last| last.checked_add(1));
        Ok((session.partition_page(None, 1)?, original_fields, next_field_id))
    }

    /// Original exact typed Blob metadata-only selected page. No component
    /// receipt or payload may be opened until the independent selected member proof.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn extent_manifest_plan(input:SnapshotReadInput,field:i32,rows:u64,
            target:Option<(u64,usize)>,after:Option<u64>,page_size:usize,metadata_budget:u64)
            ->Result<(ManifestPartitionPage,Option<(u32,usize)>,Vec<PartitionObjectRequirement>,SemanticSchemaIdentityV3,String)>{
        let session=Self::open_retained_metadata(input,metadata_budget).await?;
        let ReadMembership::CatalogV3{schema_identity,..}=&session.membership else{
            return Err(invalid("Missing original typed semantic manifest identity"))
        };
        if !session.manifest.has_managed_blobs()||!session.manifest.uses_stable_row_ids()
            ||!session.manifest.uses_non_reusable_field_ids()||!session.manifest.base_paths.is_empty()
            ||session.manifest.index_section.is_some()||session.manifest.next_row_id!=rows
            ||session.manifest.schema.fields.iter().filter(|f|f.is_blob_v2()).map(|f|f.id).collect::<Vec<_>>()!=vec![field]
            ||session.manifest.fragments.iter().any(|f|f.deletion_file.is_some()||!f.overlays.is_empty()){
            return Err(invalid("Original typed extent manifest does not preserve the append-only field and extent"))
        }
        let field_name=session.manifest.schema.fields.iter().find(|f|f.id==field).ok_or_else(||invalid("Missing original typed field"))?.name.clone();
        if field_name.is_empty(){return Err(invalid("Missing original typed field name"))}
        if let Some((row,max_fragments))=target{
            if after.is_some()||page_size!=1{return Err(invalid("Typed Blob coordinate requires its exact first selection"))}
            let (fragment,offset,inspected)=crate::read::fragment_page::locate_append_only_row(
                &session.manifest.fragments,row,rows,max_fragments).map_err(invalid)?;
            let physical_rows=fragment.physical_rows.ok_or_else(||invalid("Missing typed physical rows"))? as u64;
            let selected=session.blob_descriptor_requirements(session.manifest_sha256,fragment.id,field)?;
            if !(1..=3).contains(&selected.len())||selected.iter().any(|r|r.base.is_some()){
                return Err(invalid("Typed descriptor selection requires exact original root-local carriers"))
            }
            let page=ManifestPartitionPage{version:session.manifest.version,manifest_sha256:session.manifest_sha256,
                total_partitions:session.manifest.fragments.len(),partitions:vec![ManifestPartition{
                    partition_id:fragment.id,physical_rows,visible_rows:Some(physical_rows)}],next_partition_id:None};
            Ok((page,Some((offset,inspected)),selected,*schema_identity,field_name))
        }else{
            Ok((session.partition_page(after,page_size)?,None,Vec::new(),*schema_identity,field_name))
        }
    }

    async fn open_retained_metadata(input: SnapshotReadInput, metadata_budget: u64) -> Result<Arc<Self>> {
        if !input.objects.is_empty() || !input.bases.is_empty() {
            return Err(invalid("Retained metadata observation requires only its root-local manifest"));
        }
        Self::open_with(input, MAX_PARTITION_ROWS, metadata_budget, MAX_DECODED_BYTES,
            Self::retained_schema).await
    }

    fn retained_schema(original: ReadMembership, manifest: &Manifest) -> Result<ReadMembership> {
        let ReadMembership::CatalogV1 { id, schema_sha256 } = original else {
            return Err(invalid("Retained metadata needs the catalog's original physical fence"));
        };
        manifest.schema.validate()?;
        let schema = Schema::from(&manifest.schema);
        if crate::read::physical_file::physical_shape_digest(&schema)? != schema_sha256 {
            return Err(invalid("Manifest differs from its retained physical schema shape"));
        }
        Ok(ReadMembership::CatalogV3 { id, schema_identity: SemanticSchemaIdentityV3::from_arrow(&schema) })
    }

    pub(crate) fn scalar_blob_carrier(manifest: &Manifest) -> bool {
        manifest.has_managed_blobs()
            && manifest.uses_stable_row_ids()
            && manifest.uses_non_reusable_field_ids()
            && manifest.data_storage_format.lance_file_format() == lance_file::version::ConcreteFileVersion::V2_2
            && manifest.index_section.is_none()
            && manifest.branch.is_none()
            && manifest.schema.fields.iter().filter(|field| field.is_blob_v2()).count() == 1
            && manifest.fragments.iter().all(|f| f.deletion_file.is_none() && f.overlays.is_empty())
    }

    /// Planning and the joined reader independently verify the same exact manifest.
    /// Only a managed S3 Blob v2 carrier can accompany ordinary projected fields.
    /// This does not give the SQL reader an authority to open a Blob payload.
    pub(crate) async fn open_projection(
        input: SnapshotReadInput,
        joined: Option<&Arc<JoinedReadTask>>,
        s3: bool,
        row_budget: u64,
        metadata_budget: u64,
        decoded_budget: usize,
        partition_id: u64,
        physical_rows: u64,
    ) -> Result<PartitionReader> {
        if !input.objects.is_empty() || !input.bases.is_empty() {
            return Err(invalid("Partition projection requires only its original manifest"));
        }
        if let Some(task) = joined {
            require_joined_read_sources(task, &input.manifest, input.objects.values())?;
        }
        let (ReadMembership::CatalogV1 { schema_sha256, .. }
            | ReadMembership::Observed { schema_sha256, .. }) = &input.membership else {
            return Err(invalid("Partition projection requires its catalog physical fence"));
        };
        let physical = *schema_sha256;
        let digest = input.manifest_sha256;
        let session = Self::open_with(input, row_budget, metadata_budget, decoded_budget, |original, manifest| {
            if !manifest.has_managed_blobs() {
                return Ok(original);
            }
            if !s3 || !Self::scalar_blob_carrier(manifest) {
                return Err(invalid("Unqualified managed Blob carrier for SQL projection"));
            }
            Self::retained_schema(original, manifest)
        }).await?;
        match &session.membership {
            ReadMembership::CatalogV3 { schema_identity, .. } =>
                session.partition_v3(partition_id, physical_rows, digest, *schema_identity),
            _ => session.partition(partition_id, physical_rows, digest, physical),
        }
    }

    /// Resolve the exact selected Blob descriptor's physical prerequisites
    /// without opening them, so the authority can hydrate only its original
    /// accepted carrier/lineage/deletion receipts.
    /// The actual SDK manifest supplies the logical name for its stable Blob field.
    pub(crate) fn blob_field_name(&self, field_id: i32) -> Result<&str> {
        self.manifest.schema.fields.iter().find(|field| field.id == field_id && field.is_blob_v2())
            .map(|field| field.name.as_str())
            .ok_or_else(|| invalid("Blob logical field is absent from its exact manifest"))
    }

    pub(crate) fn blob_descriptor_requirements(
        &self, manifest_sha256: [u8; 32], partition_id: u64, field_id: i32,
    ) -> Result<Vec<PartitionObjectRequirement>> {
        use lance_table::format::{RowIdMeta, ROW_ID_FIELD_ID};
        if manifest_sha256 != self.manifest_sha256 || !self.manifest.uses_stable_row_ids() {
            return Err(invalid("Blob descriptor plan requires its immutable stable-row manifest"));
        }
        let field = self.manifest.schema.fields.iter().find(|field|
            field.id == field_id && field.is_blob_v2())
            .ok_or_else(|| invalid("Blob descriptor plan requires its accepted semantic field ID"))?;
        let fragment_index = crate::read::fragment_page::find_fragment(&self.manifest.fragments, partition_id)
            .ok_or_else(|| invalid("Blob descriptor plan requires its accepted fragment"))?;
        let fragment = &self.manifest.fragments[fragment_index];
        if !fragment.overlays.is_empty() || fragment.files.len() > MAX_PARTITION_REQUIREMENTS {
            return Err(invalid("Blob descriptor plan requires one bounded ordinary fragment"));
        }
        let mut carriers = fragment.files.iter().filter(|file| file.fields.contains(&field.id));
        let file = carriers.next().ok_or_else(|| invalid("Blob descriptor carrier is absent"))?;
        if carriers.next().is_some() || file.file_version()? != lance_file::version::ConcreteFileVersion::V2_2 {
            return Err(invalid("Blob descriptor carrier is not one exact V2.2 file"));
        }
        let mut selected = BTreeMap::new();
        let mut add = |file: &lance_table::format::DataFile| -> Result<()> {
            let path = self.objects.file_path(&self.manifest, file)?;
            let bytes = file.file_size_bytes.get().map(|size| size.get());
            if let Some(previous) = selected.insert((file.base_id, path), bytes) {
                if previous != bytes { return Err(invalid("Blob prerequisite sizes disagree")); }
            }
            Ok(())
        };
        add(file)?;
        match fragment.row_id_meta.as_ref() {
            Some(RowIdMeta::Column) => {
                let file = fragment.row_lineage_file(ROW_ID_FIELD_ID)?
                    .ok_or_else(|| invalid("Blob stable row prerequisite is absent"))?;
                add(file)?;
            }
            Some(RowIdMeta::Inline(_)) => (),
            None => return Err(invalid("Blob stable row prerequisite is absent")),
        }
        if let Some(deletion) = fragment.deletion_file.as_ref().filter(|file| !file.is_inline()) {
            let path = self.objects.deletion_path(&self.manifest, fragment.id, deletion)?;
            if selected.insert((deletion.base_id, path), None).is_some() {
                return Err(invalid("Blob deletion prerequisite overlaps a data carrier"));
            }
        }
        Ok(selected.into_iter().map(|((base, path), expected_bytes)|
            PartitionObjectRequirement { base, path, expected_bytes }).collect())
    }

    /// Freeze the actual required carrier selection under one joined task.
    /// The original immutable manifest was already read; do not reopen it
    /// or admit unrelated object receipts.
    pub(crate) fn hydrate_blob_descriptor_receipts(
        self: &mut Arc<Self>,
        task: &Arc<JoinedReadTask>,
        manifest_sha256: [u8; 32], partition_id: u64, field_id: i32,
        receipts: HashMap<(Option<u32>, Path), ExactObject>,
    ) -> Result<()> {
        let required = self.blob_descriptor_requirements(manifest_sha256, partition_id, field_id)?;
        require_joined_read_sources(task, &self.manifest_object, receipts.values())?;
        if required.len() != receipts.len() || required.iter().any(|need|
            receipts.get(&(need.base, need.path.clone())).is_none_or(|receipt|
                receipt.location() != &need.path
                    || need.expected_bytes.is_some_and(|bytes| bytes != receipt.size())))
        {
            return Err(invalid("Blob descriptor receipts differ from SDK-selected prerequisites"));
        }
        let session = Arc::get_mut(self).ok_or_else(|| invalid("Blob metadata session is already shared"))?;
        if !session.objects.receipts.is_empty() || session.stable_rows.get().is_some() {
            return Err(invalid("Blob metadata session already owns selected data receipts"));
        }
        session.objects.receipts = receipts;
        Ok(())
    }

    /// Native Blob v2 selected-row route: one immutable manifest, exact
    /// fragment/physical offset, stable row identity and persistent field ID.
    /// Unlike the older stable-ID-only fixture API this does not build a
    /// global row-ID index, so the bounded path scales with selected data.
    pub(crate) async fn prepare_blob_at(
        self: &Arc<Self>,
        manifest_sha256: [u8; 32],
        partition_id: u64,
        physical_offset: u32,
        stable_row_id: u64,
        field_id: i32,
    ) -> Result<Option<PreparedBlob>> {
        if manifest_sha256 != self.manifest_sha256 {
            return Err(invalid("Blob selection differs from its retained manifest"));
        }
        self.manifest_object.verify().await?;
        let field = self.manifest.schema.fields.iter().find(|field| field.id == field_id)
            .filter(|field| field.is_blob_v2())
            .ok_or_else(|| invalid("Blob selection requires an exact accepted semantic field ID"))?;
        let fragment_index = crate::read::fragment_page::find_fragment(&self.manifest.fragments, partition_id)
            .ok_or_else(|| invalid("Blob selection requires an accepted fragment"))?;
        let fragment = &self.manifest.fragments[fragment_index];
        let metadata = MetadataReadBudget::new(self.metadata_budget);
        let row = crate::read::row_lineage::select_exact_stable_row(
            &self.manifest, &self.objects, self.membership.id(), fragment,
            physical_offset, stable_row_id, self.row_budget, &metadata,
        ).await?;
        self.prepare_blob_from_row(BlobSelection { manifest_sha256, partition_id, physical_offset,
            stable_row_id, field_id }, &row, &field.name, metadata).await
    }

    /// Used only by the original bounded managed candidate observation. The
    /// accepted-manifest row scope is transient, never a provider grant or
    /// persistent index. It does not authorize arbitrary public point reads.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn managed_blob_rows(&self) -> Result<crate::read::row_lineage::ManagedBlobRows> {
        self.manifest_object.verify().await?;
        crate::read::row_lineage::ManagedBlobRows::open(&self.manifest, &self.objects,
            self.membership.id(), self.row_budget, self.metadata_budget)
    }

    #[cfg(feature = "official-candidate")]
    pub(crate) async fn prepare_managed_blob_at(self: &Arc<Self>,
            rows: &crate::read::row_lineage::ManagedBlobRows, stable_row_id: u64,
            field_id: i32) -> Result<Option<PreparedBlob>> {
        self.manifest_object.verify().await?;
        let field = self.manifest.schema.fields.iter().find(|field| field.id == field_id)
            .filter(|field| field.is_blob_v2())
            .ok_or_else(|| invalid("Blob selection requires an exact accepted semantic field ID"))?;
        let metadata = MetadataReadBudget::new(self.metadata_budget);
        let row = rows.resolve(stable_row_id, &metadata)?;
        let address = row.address();
        self.prepare_blob_from_row(BlobSelection { manifest_sha256: self.manifest_sha256,
            partition_id: u64::from(address.fragment_id()), physical_offset: address.row_offset(),
            stable_row_id, field_id }, &row, &field.name, metadata).await
    }

    async fn prepare_blob_from_row(self: &Arc<Self>, selection: BlobSelection,
            row: &crate::read::row_lineage::SnapshotRow, field: &str,
            metadata: MetadataReadBudget) -> Result<Option<PreparedBlob>> {
        let (batch, location) = crate::read::physical_file::read_visible_blob_row_with_budget(
            &self.objects, &self.manifest, self.membership.id(), row, field, metadata,
        ).await?;
        if batch.get_array_memory_size() > self.decoded_budget {
            return Err(invalid("Selected descriptor exceeds its decoded memory grant"));
        }
        let descriptors = batch.column(0).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Exact selected Blob is not an accepted descriptor"))?;
        let Some(descriptor) = descriptor::decode(batch.schema().field(0), descriptors, 0)? else {
            return Ok(None);
        };
        let target = descriptor::select_from_file(
            &self.objects, self.membership.id(), row, &location, &descriptor,
        )?;
        Ok(Some(PreparedBlob {
            target,
            selection,
            session: self.clone(),
        }))
    }

    /// The typed successor observer uses only the original independently
    /// admitted partial old leaf and suffix, never a whole-table row index.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn managed_blob_extent_window(&self, first: u64, end: u64)
            -> Result<crate::read::row_lineage::ManagedBlobRows> {
        self.manifest_object.verify().await?;
        crate::read::row_lineage::ManagedBlobRows::open_extent_window(&self.manifest, &self.objects,
            self.membership.id(), first, end, self.metadata_budget)
    }

    /// Resolve one qualified Blob through exact stable visibility and the
    /// accepted field's actual single carrier. Need no Arrow binary payload,
    /// provider-specific URI opening, listing or whole-object collection.
    /// Exact deletion visibility is resolved before the descriptor read; overlays
    /// and unowned external references remain outside this reader.
    pub(crate) async fn blob(
        self: &Arc<Self>,
        stable_row_id: u64,
        column: &str,
    ) -> Result<Option<BlobRead>> {
        self.manifest_object.verify().await?;
        let stable_rows = self.stable_scope().await?;
        let row = stable_rows.resolve(stable_row_id)?;
        let (batch, location) = read_visible_blob_row(
            &self.objects, &self.manifest, self.membership.id(), &row, column, self.metadata_budget,
        ).await?;
        let descriptors = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| invalid("Exact Blob selection is not an accepted descriptor"))?;
        let Some(descriptor) = descriptor::decode(batch.schema().field(0), descriptors, 0)?
        else {
            return Ok(None);
        };
        descriptor::resolve_from_file(
            &self.objects,
            self.membership.id(),
            &row,
            &location,
            &descriptor,
        )
        .map(|blob| {
            Some(BlobRead {
                session: Arc::clone(self),
                blob,
            })
        })
    }
}

/// Persistent typed identity of a privately selected Blob descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BlobSelection {
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) partition_id: u64,
    pub(crate) physical_offset: u32,
    pub(crate) stable_row_id: u64,
    pub(crate) field_id: i32,
}

/// One exact descriptor selection. This is a format dependency, not a
/// provider read permission: opening still needs the original exact receipt.
pub(crate) struct PreparedBlob {
    target: descriptor::BlobTarget,
    selection: BlobSelection,
    session: Arc<SnapshotReadSession>,
}

impl PreparedBlob {
    pub(crate) fn selection(&self) -> &BlobSelection { &self.selection }
    pub(crate) fn requirement(&self) -> &descriptor::BlobRequirement {
        self.target.requirement()
    }

    pub(crate) async fn open(self) -> Result<BlobRead> {
        self.session.manifest_object.verify().await?;
        let blob = self.target.resolve(&self.session.objects)?;
        // Do not fetch any Blob payload when opening a descriptor/handle.
        blob.object.verify().await?;
        Ok(BlobRead { blob, session: self.session })
    }

    /// Production-shaped Native caller retains its existing joined task.
    /// No private Blob handle may retire a shared storage owner.
    pub(crate) async fn open_with_joined_task(self, task: &Arc<JoinedReadTask>) -> Result<BlobRead> {
        require_joined_read_sources(task, &self.session.manifest_object,
            self.session.objects.receipts.values())?;
        self.open().await
    }

    /// Hydrate exactly one independently retained payload receipt under the
    /// same task as the descriptor. No mutation of the original accepted
    /// session, no duplicate lookup, no other path or provider owner.
    pub(crate) async fn open_with_joined_payload(
        self, task: &Arc<JoinedReadTask>, payload: ExactObject,
    ) -> Result<BlobRead> {
        require_joined_read_sources(task, &self.session.manifest_object,
            self.session.objects.receipts.values())?;
        let requirement = self.target.requirement();
        let key = (requirement.base_id, requirement.object_path.clone());
        if !payload.belongs_to_joined_task(task) || payload.location() != &key.1
            || self.session.objects.receipts.contains_key(&key)
        {
            return Err(invalid("Blob payload receipt differs from its selected task or dependency"));
        }
        self.session.manifest_object.verify().await?;
        let mut original = self.session.objects.clone();
        original.receipts.insert(key, payload);
        let blob = self.target.resolve(&original)?;
        blob.object.verify().await?;
        Ok(BlobRead { blob, session: self.session })
    }
}

const MAX_BLOB_CHUNK: usize = 4 * 1024 * 1024;

/// Pull-based data cursor. No prefetch buffer or whole payload allocation.
/// A cursor owns exactly one immutable range stream and stops permanently
/// after EOF, error or explicit close by dropping it.
pub(crate) struct BlobCursor {
    stream: BlobRangeStream,
    position: u64,
    end: u64,
    chunk_size: usize,
    state: BlobCursorState,
}

#[derive(Clone, Copy)]
enum BlobCursorState { Active, Eof, Failed }

impl BlobCursor {
    pub(crate) fn position(&self) -> u64 { self.position }

    pub(crate) async fn next(&mut self) -> Result<Option<bytes::Bytes>> {
        match self.state {
            BlobCursorState::Eof => return Ok(None),
            BlobCursorState::Failed => return Err(invalid("Selected Blob cursor is terminal after a read failure")),
            BlobCursorState::Active => (),
        }
        // The SDK stream only advances on this explicit pull. No independent
        // consumer task can accumulate unconsumed chunks in background.
        let result = self.stream.try_next().await;
        match result {
            Ok(Some(bytes)) if !bytes.is_empty() && bytes.len() <= self.chunk_size
                && self.position.checked_add(bytes.len() as u64).is_some_and(|next| next <= self.end) => {
                    self.position += bytes.len() as u64;
                    Ok(Some(bytes))
            }
            Ok(None) if self.position == self.end => {
                self.state = BlobCursorState::Eof;
                Ok(None)
            }
            Ok(_) => {
                self.state = BlobCursorState::Failed;
                Err(invalid("Selected Blob stream differs from admitted bounded range"))
            }
            Err(error) => {
                self.state = BlobCursorState::Failed;
                Err(error.into())
            }
        }
    }
}

/// A resolved range, not an object capability. A consumer cannot widen it or
/// use the underlying object key for another read. The handle and each
/// active range stream independently retain the same immutable admission.
pub(crate) struct BlobRead {
    blob: ResolvedBlob,
    // Drop the resolved object before releasing the snapshot admission.
    session: Arc<SnapshotReadSession>,
}

/// An opaque future Native stream handle can own this stream directly. No
/// self-referential borrow or full-object collection is needed.
pub(crate) struct BlobRangeStream {
    inner: BoxStream<'static, object_store::Result<bytes::Bytes>>,
    // Fields drop in declaration order: release the stream before its owner.
    _session: Arc<SnapshotReadSession>,
}

impl Stream for BlobRangeStream {
    type Item = object_store::Result<bytes::Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().inner.as_mut().poll_next(cx)
    }
}

impl BlobRead {
    pub(crate) fn size(&self) -> u64 {
        self.blob.size()
    }

    pub(crate) async fn cursor(
        &self, relative: Range<u64>, chunk_size: usize,
    ) -> Result<BlobCursor> {
        if chunk_size == 0 || chunk_size > MAX_BLOB_CHUNK.min(self.session.decoded_budget) {
            return Err(invalid("Blob cursor chunk exceeds its granted decoded memory"));
        }
        let position = relative.start;
        let end = relative.end;
        let stream = self.stream_range(relative, chunk_size).await?;
        Ok(BlobCursor { stream, position, end, chunk_size, state: BlobCursorState::Active })
    }

    /// Stateless bounded random access to this same resolved slice. Like
    /// sequential reads, this cannot open another provider URI or row.
    pub(crate) async fn read_at(&self, position: u64, length: usize) -> Result<bytes::Bytes> {
        if length == 0 {
            // Zero-byte reads still need to stay within this logical slice.
            if position > self.size() { return Err(invalid("Blob random range exceeds selected bytes")); }
            self.session.manifest_object.verify().await?;
            self.blob.object.verify().await?;
            return Ok(bytes::Bytes::new());
        }
        let end = position.checked_add(length as u64)
            .ok_or_else(|| invalid("Blob random range overflow"))?;
        let mut cursor = self.cursor(position..end, length).await?;
        let bytes = cursor.next().await?
            .filter(|bytes| bytes.len() == length)
            .ok_or_else(|| invalid("Blob random range returned incomplete bytes"))?;
        if cursor.next().await?.is_some() {
            return Err(invalid("Blob random range returned another page"));
        }
        Ok(bytes)
    }

    pub(crate) async fn stream_range(
        &self,
        relative: Range<u64>,
        chunk_size: usize,
    ) -> Result<BlobRangeStream> {
        self.session.manifest_object.verify().await?;
        let inner = self.blob.stream_range(relative, chunk_size).await?;
        Ok(BlobRangeStream {
            inner,
            _session: Arc::clone(&self.session),
        })
    }
}

/// The visibility page contains physical offsets. Resolve them in order against the
/// selected fragment, including gaps left by deletes and IDs moved by compaction.
fn projected_row_ids(sequence: &lance_table::rowids::RowIdSequence, offsets: &[u32],
    next_id: u64, remaining: usize) -> Result<ArrayRef> {
    if offsets.len() > remaining / std::mem::size_of::<i64>()
        || offsets.windows(2).any(|pair| pair[0] >= pair[1])
        || offsets.last().is_some_and(|last| u64::from(*last) >= sequence.len())
    {
        return Err(invalid("Invalid or over-budget stable row selection"));
    }
    let mut ids = Vec::with_capacity(offsets.len());
    for id in sequence.select(offsets.iter().map(|offset| *offset as usize)) {
        if id >= next_id {
            return Err(invalid("Unallocated stable row identity"));
        }
        ids.push(i64::try_from(id).map_err(|_| invalid("Stable row identity exceeds BIGINT"))?);
    }
    if ids.len() != offsets.len() {
        return Err(invalid("Incomplete stable row selection"));
    }
    Ok(Arc::new(Int64Array::from(ids)))
}

#[test]
fn projected_rows_preserve_physical_order_and_reject_unowned_ids() {
    use lance_table::rowids::RowIdSequence;
    let ids = RowIdSequence::try_from_iter([77, 2, 11, 4].into_iter()).unwrap();
    let result = projected_row_ids(&ids, &[0, 2], 78, 16).unwrap();
    assert_eq!(result.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[77, 11]);
    assert!(projected_row_ids(&ids, &[0, 2], 78, 15).is_err());
    assert!(projected_row_ids(&ids, &[0, 0], 78, 16).is_err());
    assert!(projected_row_ids(&ids, &[2, 0], 78, 16).is_err());
    assert!(projected_row_ids(&ids, &[4], 78, 16).is_err());
    assert!(projected_row_ids(&ids, &[0], 77, 16).is_err());
    let high = RowIdSequence::try_from_iter([1u64 << 63].into_iter()).unwrap();
    assert!(projected_row_ids(&high, &[0], u64::MAX, 8).is_err());
}

/// Private counterpart of the opaque LanceCReader's single-partition shape:
/// schema, projection before first read, bounded next, EOF, close by drop.
/// It uses the same Arrow C Data ownership and terminal-failure state.
struct PartitionProjection {
    columns: Vec<String>,
    schema: SchemaRef,
    ordinary: Option<OpenedFragmentProjection>,
    stable_ids: Option<lance_table::rowids::RowIdSequence>,
}

/// One exact SDK-derived storage requirement for the selected fragment.
/// The original accepted catalog receipt must supply the immutable revision;
/// a missing expected size is not permission to observe a current object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartitionObjectRequirement {
    pub(crate) base: Option<u32>,
    pub(crate) path: Path,
    pub(crate) expected_bytes: Option<u64>,
}

pub(crate) struct PartitionReader {
    // An eventual opaque Native handle can own this cursor without a
    // self-referential borrow. The immutable manifest owns the fragment.
    fragment_index: usize,
    next_offset: u64,
    columns: Option<Vec<String>>,
    visibility: Option<PartitionVisibility>,
    projection: Option<PartitionProjection>,
    children: StructChildren,
    metadata: MetadataReadBudget,
    progress: ReadProgress,
    // Drop visibility and file readers before releasing their admitted session.
    session: Arc<SnapshotReadSession>,
}

/// Owned cursor for one exact, projection-fixed partition receipt inventory.
/// Its caller already holds the original accepted source authority; this
/// wrapper only confirms the SDK's physical requirements match that inventory.
/// No new projection, manifest or physical object can be introduced afterward.
pub(crate) struct SelectedPartitionReader {
    reader: PartitionReader,
}

/// One exact partition whose manifest and all selected sources belong to a
/// single caller-owned joined read task. A task can own multiple cursors:
/// releasing a cursor is not task retirement and cannot close another cursor.
/// The outer task owner alone closes and joins its actual SDK latch.
pub(crate) struct JoinedPartitionReader {
    reader: SelectedPartitionReader,
}

impl JoinedPartitionReader {
    pub(crate) fn project_struct_children(&mut self, pairs: &[[u32; 2]]) -> Result<()> {
        self.reader.reader.project_struct_children(pairs)
    }

    pub(crate) fn export_schema(&self) -> Result<FFI_ArrowSchema> {
        self.reader.export_schema()
    }

    pub(crate) async fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        self.reader.next(max_rows).await
    }
}

impl SelectedPartitionReader {
    pub(crate) fn with_joined_task(self, task: &Arc<JoinedReadTask>) -> Result<JoinedPartitionReader> {
        let session = &self.reader.session;
        require_joined_read_sources(
            task,
            &session.manifest_object,
            session.objects.receipts.values(),
        )?;
        Ok(JoinedPartitionReader { reader: self })
    }

    pub(crate) fn export_schema(&self) -> Result<FFI_ArrowSchema> {
        self.reader.export_schema()
    }

    pub(crate) async fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        self.reader.next(max_rows).await
    }
}

impl PartitionReader {
    /// Consume a cursor after the caller has selected its projection and
    /// hydrated only the original accepted receipts required for that read
    /// unit. Check actual SDK metadata before carrier IO, then freeze it.
    pub(crate) fn into_exact_selection(self) -> Result<SelectedPartitionReader> {
        self.require_exact_receipts(&self.session.objects.receipts)?;
        Ok(SelectedPartitionReader { reader: self })
    }

    /// Hydrate an exclusive, pristine metadata-only reader exactly once.
    /// Its actual manifest was already opened to determine the projection;
    /// retaining that same immutable manifest avoids opening it twice.
    /// No already shared or read session can change its receipt inventory.
    pub(crate) fn hydrate_exact_selection(
        mut self,
        receipts: HashMap<(Option<u32>, Path), ExactObject>,
    ) -> Result<SelectedPartitionReader> {
        self.require_exact_receipts(&receipts)?;
        let session = Arc::get_mut(&mut self.session)
            .ok_or_else(|| invalid("Metadata reader already shared its accepted session"))?;
        if !session.objects.receipts.is_empty() || session.stable_rows.get().is_some() {
            return Err(invalid("Metadata reader already owns an accepted receipt inventory"));
        }
        session.objects.receipts = receipts;
        Ok(SelectedPartitionReader { reader: self })
    }

    fn require_exact_receipts(
        &self,
        receipts: &HashMap<(Option<u32>, Path), ExactObject>,
    ) -> Result<()> {
        let required = self.required_objects()?;
        if required.len() != receipts.len() {
            return Err(invalid(
                "Partition receipt inventory differs from its exact selected carriers",
            ));
        }
        for object in &required {
            if !object.path.prefix_matches(self.session.objects.root(object.base)?) {
                return Err(invalid("Accepted object lies outside its authorized base"));
            }
            let receipt = receipts.get(&(object.base, object.path.clone()))
                .filter(|receipt| receipt.location() == &object.path)
                .ok_or_else(|| invalid("Missing original selected object receipt"))?;
            if object.expected_bytes.is_some_and(|size| size != receipt.size()) {
                return Err(invalid(
                    "Selected partition receipt size differs from its SDK manifest",
                ));
            }
        }
        Ok(())
    }

    fn fragment(&self) -> &Fragment {
        // Only the admitted constructor chooses the index against this exact
        // immutable manifest; no caller can substitute another fragment.
        &self.session.manifest.fragments[self.fragment_index]
    }

    /// The same full accepted schema used to resolve the existing C ABI's
    /// projection; the caller need not retain a separate snapshot handle.
    pub(crate) fn export_schema(&self) -> Result<FFI_ArrowSchema> {
        Ok(FFI_ArrowSchema::try_from(&self.session.schema())?)
    }

    fn project_struct_children(&mut self, pairs: &[[u32; 2]]) -> Result<()> {
        if !self.progress.projection_mutable() || !self.children.is_empty() {
            return Err(invalid("STRUCT projection must precede the first read and be supplied once"));
        }
        let roots = self.columns.as_ref().ok_or_else(|| invalid("Missing original frozen projection"))?;
        let names = roots.iter().map(String::as_str).collect::<Vec<_>>();
        if names.iter().any(|name| matches!(*name, ROW_POSITION | STABLE_ROW_ID)) {
            return Err(invalid("STRUCT projection requires ordinary columns"));
        }
        let original = select_schema(&self.session.manifest, &names)?;
        self.children = StructChildren::bind(&original, pairs)?;
        Ok(())
    }

    /// Only the official schema reopened from the immutable selected manifest can admit these physical fields.
    /// There is no synthetic field ID, extension/Blob projection or read-time schema inference.
    pub(crate) fn require_ordinary_scalar_fields(&self, columns: &[&str], blob_quality: bool) -> Result<()> {
        let m = &self.session.manifest;
        let mut schema = arrow_schema::Schema::from(&m.schema);
        let mut ids = HashSet::new();
        let mut names = HashSet::new();
        if m.branch.is_some() || !m.base_paths.is_empty() || m.has_managed_blobs() != blob_quality
            || !(1..=256).contains(&m.schema.fields.len()) || columns.is_empty() || columns.len()>256
            || m.schema.fields.iter().any(|f|f.id<0 || f.name.is_empty() || !ids.insert(f.id) || !names.insert(f.name.as_str()))
            || columns.iter().any(|name|name.starts_with('$') || !names.contains(name)) {
            return Err(invalid("Ordinary SQL task differs from official scalar manifest fields"));
        }
        if blob_quality {
            // Only the borrowed quality purpose may project scalar columns of a managed Blob table.
            // Check SDK identities before opening any physical DATA callback.
            let mut indices = Vec::with_capacity(columns.len());
            for name in columns {
                let index = schema.index_of(name).map_err(|_| invalid("Missing quality column"))?;
                let field = m.schema.fields.get(index).ok_or_else(|| invalid("Missing original quality field"))?;
                if field.name != *name || field.is_blob() || field.is_blob_v2() {
                    return Err(invalid("Quality check cannot read Blob columns"));
                }
                indices.push(index);
            }
            schema = schema.project(&indices).map_err(|_| invalid("Invalid quality projection"))?;
        }
        if !crate::read::physical_file::ordinary_sql_scalar_schema(&schema) {
            return Err(invalid("Expected primitive physical SQL fields"));
        }
        Ok(())
    }

    /// Reopen the actual protected source, including the official field IDs; a same-looking Arrow display schema is insufficient.
    pub(crate) fn require_protected_original_fields(&self, expected:&[(String,i32)], blob:bool)->Result<()>{
        let m=&self.session.manifest;
        if m.branch.is_some() || !m.base_paths.is_empty() || m.has_managed_blobs()!=blob
            || !m.uses_stable_row_ids() || !(1..=256).contains(&expected.len()) || expected.len()!=m.schema.fields.len()
            || m.schema.fields.iter().any(|f| !expected.iter().any(|(name,id)| *id==f.id && *name==f.name)) {
            return Err(invalid("Protected task differs from the real Lance stable field/row identity"));
        }
        Ok(())
    }

    pub(crate) fn set_projection(&mut self, columns: &[&str]) -> Result<()> {
        if !self.progress.projection_mutable() || !self.children.is_empty()
            || columns.is_empty() || columns.len() > MAX_FIELDS {
            return Err(invalid(
                "Invalid projection or accepted reader already started",
            ));
        }
        let mut names = HashSet::new();
        if columns.iter().any(|column| !names.insert(*column)) {
            return Err(invalid("Duplicate accepted partition projection"));
        }
        self.projected_schema(columns)?;
        self.columns = Some(columns.iter().map(|column| (*column).to_owned()).collect());
        Ok(())
    }

    fn projected_schema(&self, columns: &[&str]) -> Result<SchemaRef> {
        let ordinary: Vec<_> = columns
            .iter()
            .copied()
            .filter(|column| !matches!(*column, ROW_POSITION | STABLE_ROW_ID))
            .collect();
        let logical = &self.session.manifest.schema;
        if logical
            .fields
            .iter()
            .any(|field| field.name == ROW_POSITION)
        {
            return Err(invalid(
                "Manifest schema collides with reserved Native physical position",
            ));
        }
        if columns.contains(&STABLE_ROW_ID)
            && (!self.session.manifest.uses_stable_row_ids()
                || logical.fields.iter().any(|field| field.name == STABLE_ROW_ID)
                || !matches!(self.fragment().row_id_meta.as_ref(),
                    Some(lance_table::format::RowIdMeta::Inline(_))))
        {
            return Err(invalid("Stable mutation projection requires unambiguous inline row identity"));
        }
        if !ordinary.is_empty() {
            select_schema(&self.session.manifest, &ordinary)?;
        }
        let accepted = self.session.schema();
        let fields = columns
            .iter()
            .map(|name| {
                if matches!(*name, ROW_POSITION | STABLE_ROW_ID) {
                    Ok(Field::new(*name, DataType::Int64, false))
                } else {
                    Ok(accepted.field_with_name(name)?.clone())
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Schema::new_with_metadata(
            fields,
            accepted.metadata().clone(),
        )))
    }

    fn projection_columns(&self) -> Vec<String> {
        self.columns.clone().unwrap_or_else(|| {
            self.session
                .manifest
                .schema
                .fields
                .iter()
                .map(|field| field.name.clone())
                .collect()
        })
    }

    /// Determine the selected physical-carrier and deletion requirements
    /// before data IO. Only this immutable fragment's metadata is traversed;
    /// the result can be resolved against the existing accepted receipt SPI.
    /// The explicit base/path identities are not provider versions or URIs.
    pub(crate) fn required_objects(&self) -> Result<Vec<PartitionObjectRequirement>> {
        if !self.progress.projection_mutable() {
            return Err(invalid("Accepted reader already started"));
        }
        let columns = self.projection_columns();
        let names = columns.iter().map(String::as_str).collect::<Vec<_>>();
        self.projected_schema(&names)?;
        let ordinary = names
            .into_iter()
            .filter(|name| !matches!(*name, ROW_POSITION | STABLE_ROW_ID))
            .collect::<Vec<_>>();
        let manifest = &self.session.manifest;
        let fragment = self.fragment();
        if fragment.files.len() > MAX_PARTITION_REQUIREMENTS {
            return Err(invalid(
                "Partition carrier metadata exceeds its selection bound",
            ));
        }
        let objects = &self.session.objects;
        let mut selected = BTreeMap::<(Option<u32>, Path), Option<u64>>::new();
        if !ordinary.is_empty() {
            let schema = select_schema(manifest, &ordinary)?;
            for index in projected_file_indices(manifest, fragment, &schema)? {
                let file = &fragment.files[index];
                let path = objects.file_path(manifest, file)?;
                let size = file.file_size_bytes.get().map(|size| size.get());
                let key = (file.base_id, path);
                if let Some(previous) = selected.insert(key, size) {
                    if previous != size {
                        return Err(invalid("Selected carriers disagree on object size"));
                    }
                }
            }
        }
        // Inline bitmaps are already covered by the exact manifest. Only a
        // sidecar requires its own provider receipt.
        if let Some(deletion) = fragment.deletion_file.as_ref().filter(|d| !d.is_inline()) {
            let path = objects.deletion_path(manifest, fragment.id, deletion)?;
            if selected.insert((deletion.base_id, path), None).is_some() {
                return Err(invalid("Deletion object overlaps a selected carrier"));
            }
        }
        let path_bytes = selected.keys().try_fold(0usize, |bytes, (_, path)| {
            bytes
                .checked_add(path.as_ref().len())
                .ok_or_else(|| invalid("Partition requirement byte count overflow"))
        })?;
        if selected.len() > MAX_PARTITION_REQUIREMENTS
            || path_bytes > MAX_PARTITION_REQUIREMENT_BYTES
        {
            return Err(invalid("Partition requirement selection exceeds its bound"));
        }
        Ok(selected
            .into_iter()
            .map(
                |((base, path), expected_bytes)| PartitionObjectRequirement {
                    base,
                    path,
                    expected_bytes,
                },
            )
            .collect())
    }

    async fn open_projection(&self) -> Result<PartitionProjection> {
        let columns = self.projection_columns();
        let names = columns.iter().map(String::as_str).collect::<Vec<_>>();
        let mut schema = self.projected_schema(&names)?;
        let ordinary = names
            .iter()
            .copied()
            .filter(|name| !matches!(*name, ROW_POSITION | STABLE_ROW_ID))
            .collect::<Vec<_>>();
        let ordinary = if ordinary.is_empty() {
            None
        } else {
            let selected = select_schema(&self.session.manifest, &ordinary)?;
            if !self.children.is_empty() {
                schema = Arc::new(Schema::from(&self.children.restrict(&selected)));
            }
            let contract = match &self.session.membership {
                ReadMembership::CatalogV3 {
                    schema_identity, ..
                } => ProjectionSchemaContract::SemanticV3(*schema_identity),
                _ => ProjectionSchemaContract::Ordinary,
            };
            Some(
                OpenedFragmentProjection::open_with_children(
                    &self.session.manifest,
                    &self.session.objects,
                    self.fragment(),
                    &selected,
                    &self.metadata,
                    contract,
                    &self.children,
                )
                .await?,
            )
        };
        let stable_ids = if names.contains(&STABLE_ROW_ID) {
            let fragment = self.fragment();
            let Some(lance_table::format::RowIdMeta::Inline(bytes)) = fragment.row_id_meta.as_ref() else {
                return Err(invalid("Mutation projection lost its inline stable row IDs"));
            };
            self.metadata.charge(bytes.len() as u64)?;
            let sequence = lance_table::rowids::read_row_ids(bytes)?;
            if Some(sequence.len()) != fragment.physical_rows.map(|count| count as u64) {
                return Err(invalid("Stable row IDs differ from accepted physical row count"));
            }
            Some(sequence)
        } else {
            None
        };
        Ok(PartitionProjection {
            columns,
            schema,
            ordinary,
            stable_ids,
        })
    }

    pub(crate) async fn next(&mut self, max_rows: u64) -> Result<Option<ExportedBatch>> {
        let Some(limit) = self.progress.begin(max_rows, PAGE_ROWS).map_err(invalid)? else {
            return Ok(None);
        };
        self.session.manifest_object.verify().await?;
        if self.visibility.is_none() {
            self.visibility = Some(
                PartitionVisibility::open(
                    &self.session.manifest,
                    &self.session.objects,
                    self.fragment(),
                    self.session.row_budget,
                    &self.metadata,
                )
                .await?,
            );
        }
        let page = self
            .visibility
            .as_ref()
            .unwrap()
            .page(self.next_offset, limit)
            .await?;
        if page.offsets().is_empty() {
            self.progress.exhausted();
            return Ok(None);
        }
        if self.projection.is_none() {
            self.projection = Some(self.open_projection().await?);
        }
        let projection = self.projection.as_ref().unwrap();
        let columns = projection
            .columns
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let position = if columns.contains(&ROW_POSITION) {
            if page
                .offsets()
                .len()
                .saturating_mul(std::mem::size_of::<i64>())
                > self.session.decoded_budget
            {
                return Err(invalid(
                    "Physical position output exceeds decoded byte budget",
                ));
            }
            Some(Arc::new(Int64Array::from_iter_values(
                page.offsets().iter().copied().map(i64::from),
            )) as ArrayRef)
        } else {
            None
        };
        let remaining = self
            .session
            .decoded_budget
            .checked_sub(
                position
                    .as_ref()
                    .map_or(0, |array| array.get_array_memory_size()),
            )
            .ok_or_else(|| invalid("Physical position allocation exceeds decoded byte budget"))?;
        let stable_ids = projection.stable_ids.as_ref().map(|sequence| {
            projected_row_ids(sequence, page.offsets(), self.session.manifest.next_row_id, remaining)
        }).transpose()?;
        let remaining = remaining
            .checked_sub(stable_ids.as_ref().map_or(0, |array| array.get_array_memory_size()))
            .ok_or_else(|| invalid("Stable row identity exceeds decoded byte budget"))?;
        let batch = match &projection.ordinary {
            None => None,
            Some(plan) => Some(plan.read_ordered(&page, remaining).await?),
        };
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
        for column in columns {
            if column == STABLE_ROW_ID {
                arrays.push(stable_ids.as_ref()
                    .ok_or_else(|| invalid("Missing accepted stable row IDs"))?.clone());
            } else if column == ROW_POSITION {
                arrays.push(
                    position
                        .as_ref()
                        .ok_or_else(|| invalid("Missing accepted physical position"))?
                        .clone(),
                );
            } else {
                arrays.push(
                    batch
                        .as_ref()
                        .and_then(|batch| batch.column_by_name(column))
                        .ok_or_else(|| invalid("Missing accepted projected output"))?
                        .clone(),
                );
            }
        }
        let output = RecordBatch::try_new(projection.schema.clone(), arrays)?;
        if output.num_rows() != page.offsets().len()
            || output.get_array_memory_size() > self.session.decoded_budget
        {
            return Err(invalid(
                "Exact partition output violates row or decoded byte bound",
            ));
        }
        // Select the already admitted schema identity contract explicitly.
        // The historical V1 emitter is unchanged; V3 exports its full
        // semantic schema directly through the same owned array contract.
        let exported = if matches!(self.session.membership, ReadMembership::CatalogV3 { .. }) {
            self.progress.emit_semantic(output)
        } else {
            self.progress.emit(output)
        }
        .map_err(invalid)?;
        self.next_offset = page.next_offset();
        Ok(Some(exported))
    }
}

#[cfg(all(test, feature = "schema-fixtures"))]
#[path = "../../sdk-tests/modern-catalog/src/native_reader_tests.rs"]
mod tests;
