//! Read stable row IDs and creation/update versions from exactly one accepted
//! manifest. Inline and spilled placements are the same semantic contract;
//! neither can fall back to a row offset or a newer snapshot.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use arrow_array::{Array, UInt64Array};
use arrow_schema::{DataType, Field as ArrowField};
use futures::TryStreamExt;
use lance_core::{
    datatypes::{Field, Schema},
    utils::{address::RowAddress, deletion::DeletionVector},
    Error, Result, ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION,
};
use lance_file::{reader::ReaderProjection, version::ConcreteFileVersion};
use lance_table::{
    feature_flags::{can_read_dataset, FLAG_SPILLED_ROW_LINEAGE},
    format::{
        DataFile, Fragment, Manifest, RowDatasetVersionMeta, RowIdMeta,
        ROW_CREATED_AT_VERSION_FIELD_ID, ROW_ID_FIELD_ID, ROW_LAST_UPDATED_AT_VERSION_FIELD_ID,
    },
    rowids::{
        read_row_ids,
        version::{read_dataset_versions, RowDatasetVersionSequence},
        FragmentRowIdIndex, RowIdIndex, RowIdSequence,
    },
};

use crate::{
    table::accepted_objects::{physical_field_map, AcceptedObjects, SnapshotAuthority},
    storage::exact_object::MetadataReadBudget,
    read::physical_file::{open_scoped_file_with_budget, read_accepted_projection, METADATA_BUDGET},
    read::row_visibility::read_exact_deletion,
};

#[cfg(feature = "snapshot-reader")]
use crate::{storage::exact_object::ExactObject, read::row_visibility::read_exact_deletion_with_receipt};

#[cfg(feature = "snapshot-reader")]
// An ordinary partition cursor retains at most one bounded page; its physical
// address domain is not the memory budget of a global stable-row index.
pub(crate) const MAX_PARTITION_ROWS: u64 = u32::MAX as u64;
pub(crate) const MAX_STABLE_SCOPE_ROWS: u64 = 1_048_576;
const MAX_FRAGMENTS: usize = 4096;
const BATCH_ROWS: u32 = 65_536;

fn invalid(message: &'static str) -> Error {
    Error::invalid_input(message)
}

/// Walk every live inline identity in physical order. Both compaction and
/// row updates must prove the same allocation frontier and version stamps.
#[cfg(feature = "official-candidate")]
pub(crate) fn visit_inline_lineage(fragments: &[Fragment], version: u64, high_water: u64, budget: u64,
    mut visit: impl FnMut(u64, u32, u64, u64, u64) -> Result<()>,
) -> Result<u64> {
    let metadata = MetadataReadBudget::new(budget);
    let mut count = 0u64;
    for fragment in fragments {
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Rewrite lacks physical rows"))? as u64;
        if rows == 0 || rows > u32::MAX as u64 || fragment.files.len() != 1
            || fragment.clustering_id.is_some() || !fragment.metadata.is_empty() || !fragment.overlays.is_empty()
            || fragment.files.iter().any(|file| file.base_id.is_some()) {
            return Err(invalid("Rewrite requires ordinary non-overlaid physical fragments"));
        }
        if fragment.files[0].file_version()? != ConcreteFileVersion::V2_0 {
            return Err(invalid("Ordinary rewrite carrier must preserve V2.0"));
        }
        let (Some(RowIdMeta::Inline(ids)), Some(RowDatasetVersionMeta::Inline(created)),
             Some(RowDatasetVersionMeta::Inline(updated))) = (
                fragment.row_id_meta.as_ref(), fragment.created_at_version_meta.as_ref(),
                fragment.last_updated_at_version_meta.as_ref()) else {
            return Err(invalid("Rewrite requires original inline stable row lineage"));
        };
        metadata.charge(ids.len() as u64)?;
        metadata.charge(created.len() as u64)?;
        metadata.charge(updated.len() as u64)?;
        let ids = read_row_ids(ids)?;
        let created = read_dataset_versions(created)?;
        let updated = read_dataset_versions(updated)?;
        if ids.len() != rows || created.len() != rows || updated.len() != rows {
            return Err(invalid("Rewrite lineage differs from physical row counts"));
        }
        let deleted = match fragment.deletion_file.as_ref() {
            Some(deletion) if deletion.base_id.is_none() && deletion.is_inline() =>
                Some(crate::read::row_visibility::read_manifest_inline_deletion(deletion, rows, version, &metadata)?),
            Some(_) => return Err(invalid("Rewrite requires inline deletion metadata")),
            None => None,
        };
        for (offset, ((id, first), last)) in ids.iter().zip(created.versions()).zip(updated.versions()).enumerate() {
            if id >= high_water || first > last || last > version {
                return Err(invalid("Rewrite contains unallocated stable row or version"));
            }
            if deleted.as_ref().is_some_and(|vector| vector.contains(offset as u32)) { continue; }
            count = count.checked_add(1).ok_or_else(|| invalid("Rewrite visible row count overflow"))?;
            visit(fragment.id, offset as u32, id, first, last)?;
        }
    }
    Ok(count)
}

/// Selected visible physical address for one accepted snapshot. Ordinary
/// partition scans do not claim global stable-ID uniqueness; an explicit
/// stable-ID lookup still requires the independently validated row index.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotRow {
    authority: SnapshotAuthority,
    snapshot: String,
    address: RowAddress,
}

impl SnapshotRow {
    pub(crate) fn belongs_to(&self, objects: &AcceptedObjects) -> bool {
        self.authority == objects.authority
    }
    pub(crate) fn snapshot(&self) -> &str {
        &self.snapshot
    }
    pub(crate) fn address(&self) -> RowAddress {
        self.address
    }
}

#[derive(Debug)]
pub(crate) struct ResolvedLineage {
    pub(crate) row: SnapshotRow,
    pub(crate) created_at: Option<u64>,
    pub(crate) last_updated_at: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
enum LineageKind {
    Id,
    Created,
    Updated,
}

impl LineageKind {
    fn from_id(id: i32) -> Result<Self> {
        match id {
            ROW_ID_FIELD_ID => Ok(Self::Id),
            ROW_CREATED_AT_VERSION_FIELD_ID => Ok(Self::Created),
            ROW_LAST_UPDATED_AT_VERSION_FIELD_ID => Ok(Self::Updated),
            _ => Err(invalid("Unknown reserved row lineage field ID")),
        }
    }
    fn id(self) -> i32 {
        match self {
            Self::Id => ROW_ID_FIELD_ID,
            Self::Created => ROW_CREATED_AT_VERSION_FIELD_ID,
            Self::Updated => ROW_LAST_UPDATED_AT_VERSION_FIELD_ID,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Id => ROW_ID,
            Self::Created => ROW_CREATED_AT_VERSION,
            Self::Updated => ROW_LAST_UPDATED_AT_VERSION,
        }
    }
    fn field(self) -> Result<Field> {
        // Match the upstream row-lineage reader: the hidden field is always a
        // non-null UInt64 with a RESERVED signed ID, not a user schema field.
        // The separate lineage file may have raw schema IDs 0,1,2 instead.
        let mut field = Field::try_from(&ArrowField::new(self.name(), DataType::UInt64, false))?;
        field.id = self.id();
        Ok(field)
    }
}

/// One admitted manifest can span many partitions. Structural validation is
/// bounded by fragment metadata rather than constructing an index per row.
pub(crate) fn require_readable_fragments(manifest: &Manifest) -> Result<()> {
    if !can_read_dataset(manifest.reader_feature_flags) || manifest.fragments.len() > 65_536 {
        return Err(invalid(
            "Unsupported or unbounded accepted fragment metadata",
        ));
    }
    crate::read::fragment_page::require_ordered_fragments(&manifest.fragments)
        .map_err(Error::invalid_input)?;
    for fragment in manifest.fragments.iter() {
        let id = u32::try_from(fragment.id).map_err(|_| invalid("Invalid accepted fragment ID"))?;
        if id == RowAddress::TOMBSTONE_FRAG
            || !fragment.overlays.is_empty()
            || fragment.physical_rows.is_none()
        {
            return Err(invalid(
                "Accepted fragments require unique physical bounds and supported visibility",
            ));
        }
        if manifest.uses_stable_row_ids() && fragment.row_id_meta.is_none() {
            return Err(invalid("Missing accepted stable-row sequence"));
        }
        if fragment.has_spilled_row_lineage()
            && (manifest.reader_feature_flags & FLAG_SPILLED_ROW_LINEAGE == 0
                || manifest.writer_feature_flags & FLAG_SPILLED_ROW_LINEAGE == 0)
        {
            return Err(invalid(
                "Spilled row lineage is missing its paired feature evidence",
            ));
        }
    }
    Ok(())
}

/// A single immutable partition-page capability with one authority owner
/// and bounded physical offsets. It cannot claim an arbitrary stable ID,
/// and never clones the accepted path/digest once per visible row.
#[cfg(feature = "snapshot-reader")]
pub(crate) struct PartitionPage {
    authority: SnapshotAuthority,
    partition: u32,
    offsets: Vec<u32>,
    next_offset: u64,
}

#[cfg(feature = "snapshot-reader")]
impl PartitionPage {
    pub(crate) fn belongs_to(&self, authority: &SnapshotAuthority, partition: u32) -> bool {
        &self.authority == authority && self.partition == partition
    }
    pub(crate) fn offsets(&self) -> &[u32] {
        &self.offsets
    }
    pub(crate) fn next_offset(&self) -> u64 {
        self.next_offset
    }
}

#[cfg(feature = "snapshot-reader")]
pub(crate) struct PartitionVisibility {
    authority: SnapshotAuthority,
    partition: u32,
    physical_rows: u64,
    deletions: DeletionVector,
    receipt: Option<ExactObject>,
}

#[cfg(feature = "snapshot-reader")]
impl PartitionVisibility {
    /// Only the named fragment's exact deletion vector affects ordinary
    /// physical visibility. No row-ID sequence from this or other fragments
    /// is materialized, and no global logical-ID claim is minted.
    pub(crate) async fn open(
        manifest: &Manifest,
        objects: &AcceptedObjects,
        fragment: &Fragment,
        row_budget: u64,
        metadata: &MetadataReadBudget,
    ) -> Result<Self> {
        objects.require_manifest(manifest)?;
        if !manifest
            .fragments
            .iter()
            .any(|accepted| std::ptr::eq(accepted, fragment))
        {
            return Err(invalid(
                "Visibility fragment is not the exact admitted manifest member",
            ));
        }
        let partition =
            u32::try_from(fragment.id).map_err(|_| invalid("Invalid accepted partition ID"))?;
        let physical_rows = fragment
            .physical_rows
            .ok_or_else(|| invalid("Missing accepted partition row bound"))?
            as u64;
        if partition == RowAddress::TOMBSTONE_FRAG
            || !fragment.overlays.is_empty()
            || row_budget == 0
            || row_budget > MAX_PARTITION_ROWS
            || physical_rows > row_budget
        {
            return Err(invalid(
                "Unsupported or unbounded accepted partition visibility",
            ));
        }
        let (deletions, receipt) =
            read_exact_deletion_with_receipt(manifest, fragment, objects, physical_rows, metadata)
                .await?;
        Ok(Self {
            authority: objects.authority.clone(),
            partition,
            physical_rows,
            deletions,
            receipt,
        })
    }

    /// A retained decoder is not permission to follow a replaced object. The
    /// exact receipt is revalidated at every emitted page, including position-
    /// only scans that otherwise need no user data reads.
    pub(crate) async fn page(&self, after: u64, limit: usize) -> Result<PartitionPage> {
        if after > self.physical_rows || limit == 0 || limit > 4096 {
            return Err(invalid("Invalid bounded accepted partition cursor"));
        }
        if let Some(receipt) = &self.receipt {
            receipt.verify().await?;
        }
        let mut offsets = Vec::with_capacity(limit);
        let mut next = after;
        while next < self.physical_rows && offsets.len() < limit {
            let offset =
                u32::try_from(next).map_err(|_| invalid("Physical row offset overflow"))?;
            next += 1;
            if !self.deletions.contains(offset) {
                offsets.push(offset);
            }
        }
        Ok(PartitionPage {
            authority: self.authority.clone(),
            partition: self.partition,
            offsets,
            next_offset: next,
        })
    }
}

/// Prove one caller-selected physical row against its exact retained
/// fragment, deletion state and stable row identity. This is not a global
/// stable-row lookup and never allocates an index for the whole dataset.
#[cfg(feature = "snapshot-reader")]
pub(crate) async fn select_exact_stable_row(
    manifest: &Manifest,
    objects: &AcceptedObjects,
    snapshot: &str,
    fragment: &Fragment,
    physical_offset: u32,
    stable_id: u64,
    row_budget: u64,
    metadata: &MetadataReadBudget,
) -> Result<SnapshotRow> {
    use crate::read::physical_file::read_accepted_indices;
    if snapshot.is_empty() || !manifest.uses_stable_row_ids() {
        return Err(invalid("Exact Blob row requires stable retained lineage"));
    }
    let visibility = PartitionVisibility::open(
        manifest, objects, fragment, row_budget, metadata,
    ).await?;
    if u64::from(physical_offset) >= visibility.physical_rows
        || visibility.deletions.contains(physical_offset)
    {
        return Err(invalid("Exact selected row is not visible in its retained fragment"));
    }
    let count = visibility.physical_rows;
    let actual = match fragment.row_id_meta.as_ref()
        .ok_or_else(|| invalid("Missing retained stable row identity"))? {
        RowIdMeta::Inline(bytes) => {
            metadata.charge(bytes.len() as u64)?;
            let sequence = read_row_ids(bytes)?;
            if sequence.len() != count {
                return Err(invalid("Retained inline row IDs differ from accepted physical rows"));
            }
            sequence.get(physical_offset as usize)
                .ok_or_else(|| invalid("Retained inline row identity is absent"))?
        }
        RowIdMeta::Column => {
            let file = fragment.row_lineage_file(ROW_ID_FIELD_ID)?
                .ok_or_else(|| invalid("Missing retained stable row carrier"))?;
            let version = file.file_version()?;
            if !matches!(version, ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1 | ConcreteFileVersion::V2_2) {
                return Err(invalid("Unqualified stable row carrier file version"));
            }
            let projection = lineage_projection(file, &[LineageKind::Id])?;
            let reader = open_scoped_file_with_budget(
                objects.file(manifest, file)?, version, count, Some(projection), metadata.clone(),
            ).await?;
            let (_, mut batches) = read_accepted_indices(&reader, &[physical_offset]).await?;
            let batch = batches.try_next().await?
                .filter(|batch| batch.num_rows() == 1 && batch.num_columns() == 1)
                .ok_or_else(|| invalid("Retained row carrier did not return one selected identity"))?;
            let value = batch.column(0).as_any().downcast_ref::<UInt64Array>()
                .filter(|column| column.len() == 1 && !column.is_null(0))
                .ok_or_else(|| invalid("Retained stable row carrier is not a UInt64 identity"))?.value(0);
            if batches.try_next().await?.is_some() {
                return Err(invalid("Retained row carrier returned another identity"));
            }
            value
        }
    };
    if actual != stable_id || actual >= manifest.next_row_id {
        return Err(invalid("Selected physical row differs from retained stable identity"));
    }
    Ok(SnapshotRow {
        authority: objects.authority.clone(),
        snapshot: snapshot.to_owned(),
        address: RowAddress::new_from_parts(visibility.partition, physical_offset),
    })
}

/// A bounded physical locator for one already accepted stable row identity.
/// This is not a new read grant. Only the accepted immutable manifest
/// scope below constructs SnapshotRow authority from this physical address.
#[cfg(feature = "official-candidate")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BlobRowAddress {
    pub(crate) fragment_id: u64,
    pub(crate) offset: u32,
}

/// Resolve the complete original bounded stable-ID domain, independent of
/// physical fragment or inline row sequence order. The old capacity remains
/// in force; no global or unbounded row index is constructed.
#[cfg(feature = "official-candidate")]
pub(crate) fn stable_blob_row_addresses(fragments: &[Fragment], rows: u64)
        -> Result<Vec<Option<BlobRowAddress>>> {
    let count = usize::try_from(rows).ok().filter(|&count| count > 0 && count <= MAX_DENSE_BLOB_ROWS)
        .ok_or_else(|| invalid("Managed Blob stable row address bound exceeds original grant"))?;
    let mut addresses = vec![None; count];
    for fragment in fragments {
        let physical_rows = fragment.physical_rows
            .ok_or_else(|| invalid("Missing managed Blob physical row count"))?;
        let Some(RowIdMeta::Inline(ids)) = fragment.row_id_meta.as_ref() else {
            return Err(invalid("Observed initial managed Blob candidate requires inline stable row assignment"));
        };
        let sequence = read_row_ids(ids)?;
        if sequence.len() != physical_rows as u64 || physical_rows > count {
            return Err(invalid("Managed Blob stable row assignment differs"));
        }
        // Lance 15's RowIdSequence::get starts at its first encoded segment
        // on every call. Keep exact physical ordinal semantics, but traverse
        // the actual original codec once, including sparse or reordered ranges.
        let mut visited = 0;
        for (offset, id) in sequence.iter().enumerate() {
            if offset >= physical_rows {
                return Err(invalid("Managed Blob stable row assignment differs"));
            }
            visited += 1;
            let slot = usize::try_from(id).ok().and_then(|id| addresses.get_mut(id))
                .ok_or_else(|| invalid("Managed Blob stable row ID differs from initial row domain"))?;
            let location = BlobRowAddress { fragment_id: fragment.id,
                offset: u32::try_from(offset).map_err(|_| invalid("Managed Blob physical offset overflow"))? };
            if slot.replace(location).is_some() {
                return Err(invalid("Managed Blob stable row ID differs from initial row domain"));
            }
        }
        if visited != physical_rows {
            return Err(invalid("Missing managed Blob stable row ID"));
        }
    }
    if addresses.iter().any(Option::is_none) {
        return Err(invalid("Official managed Blob stable row domain is incomplete"));
    }
    Ok(addresses)
}

#[cfg(feature = "official-candidate")]
pub(crate) const MAX_DENSE_BLOB_ROWS: usize = 4096;

/// One bounded dense managed-Blob row population, proved from the same
/// immutable accepted manifest as the descriptor reader. The original
/// selected-point reader remains unchanged for arbitrary retained snapshots.
#[cfg(feature = "official-candidate")]
pub(crate) struct ManagedBlobRows {
    authority: SnapshotAuthority,
    snapshot: String,
    addresses: Vec<Option<BlobRowAddress>>,
    inline_bytes: HashMap<u64, u64>,
}

#[cfg(feature = "official-candidate")]
impl ManagedBlobRows {
    pub(crate) fn open(manifest: &Manifest, objects: &AcceptedObjects,
            snapshot: &str, row_budget: u64, metadata_budget: u64) -> Result<Self> {
        objects.require_manifest(manifest)?;
        require_readable_fragments(manifest)?;
        if snapshot.is_empty() || !manifest.has_managed_blobs() || !manifest.uses_stable_row_ids()
            || manifest.next_row_id != row_budget || row_budget == 0
            || row_budget > MAX_DENSE_BLOB_ROWS as u64 || !manifest.base_paths.is_empty() {
            return Err(invalid("Managed Blob row scope differs from original observation grant"));
        }
        let mut inline_bytes = HashMap::with_capacity(manifest.fragments.len());
        for fragment in manifest.fragments.iter() {
            let Some(RowIdMeta::Inline(ids)) = fragment.row_id_meta.as_ref() else {
                return Err(invalid("Managed Blob row scope requires inline stable identity"));
            };
            if fragment.deletion_file.is_some() || !fragment.overlays.is_empty()
                || ids.len() as u64 > metadata_budget {
                return Err(invalid("Managed Blob row scope differs from retained visibility or metadata bound"));
            }
            inline_bytes.insert(fragment.id, ids.len() as u64);
        }
        let addresses = stable_blob_row_addresses(&manifest.fragments, row_budget)?;
        Ok(Self { authority: objects.authority.clone(), snapshot: snapshot.to_owned(), addresses, inline_bytes })
    }

    pub(crate) fn resolve(&self, stable_id: u64, metadata: &MetadataReadBudget) -> Result<SnapshotRow> {
        let address = usize::try_from(stable_id).ok().and_then(|id| self.addresses.get(id))
            .and_then(|address| *address)
            .ok_or_else(|| invalid("Managed Blob stable ID is absent from its accepted scope"))?;
        // Preserve the original per-point descriptor grant accounting even
        // though the immutable inline sequence is decoded only once.
        metadata.charge(*self.inline_bytes.get(&address.fragment_id)
            .ok_or_else(|| invalid("Managed Blob inline identity is absent"))?)?;
        let fragment = u32::try_from(address.fragment_id)
            .map_err(|_| invalid("Managed Blob fragment ID exceeds physical address"))?;
        Ok(SnapshotRow { authority: self.authority.clone(), snapshot: self.snapshot.clone(),
            address: RowAddress::new_from_parts(fragment, address.offset) })
    }
}

struct FragmentVersions {
    physical_rows: u64,
    deletions: Arc<DeletionVector>,
    created: Option<RowDatasetVersionSequence>,
    updated: Option<RowDatasetVersionSequence>,
}

pub(crate) struct StableRowScope {
    authority: SnapshotAuthority,
    snapshot: String,
    index: RowIdIndex,
    versions: HashMap<u32, FragmentVersions>,
    visible_rows: u64,
}

impl StableRowScope {
    pub(crate) async fn from_manifest(
        snapshot: String,
        manifest: &Manifest,
        objects: &AcceptedObjects,
        row_budget: u64,
        metadata_budget: u64,
    ) -> Result<Self> {
        Self::indexed_rows(snapshot, manifest, objects, row_budget, metadata_budget)
            .await.map(|(scope, _)| scope)
    }

    /// Use the same live population that was checked for duplicates and tombstones
    /// during index construction. Callers cannot synthesize IDs from physical slots.
    pub(crate) async fn indexed_rows(
        snapshot: String,
        manifest: &Manifest,
        objects: &AcceptedObjects,
        row_budget: u64,
        metadata_budget: u64,
    ) -> Result<(Self, HashSet<u64>)> {
        objects.require_manifest(manifest)?;
        if snapshot.is_empty()
            || !manifest.uses_stable_row_ids()
            || row_budget == 0
            || row_budget > MAX_STABLE_SCOPE_ROWS
            || metadata_budget == 0
            || metadata_budget > METADATA_BUDGET
            || manifest.fragments.len() > MAX_FRAGMENTS
        {
            return Err(invalid("Unsupported or unbounded stable row scope"));
        }
        require_readable_fragments(manifest)?;
        // Explicit logical-ID lookup still proves the whole bounded population
        // and duplicate live IDs. It is separate from a physical partition scan.
        let mut rows = 0_u64;
        for fragment in manifest.fragments.iter() {
            let count = fragment
                .physical_rows
                .expect("preflight physical row bound") as u64;
            rows = rows
                .checked_add(count)
                .filter(|total| *total <= row_budget)
                .ok_or_else(|| {
                    invalid("Stable-row index exceeds its row and decoded byte budget")
                })?;
        }
        let shared_metadata = MetadataReadBudget::new(metadata_budget);
        let mut indices = Vec::with_capacity(manifest.fragments.len());
        let mut versions = HashMap::with_capacity(manifest.fragments.len());
        let mut live_ids = HashSet::new();
        let mut visible_rows = 0_u64;
        live_ids
            .try_reserve(rows as usize)
            .map_err(|_| invalid("Stable row ID validation exceeds memory budget"))?;
        for fragment in manifest.fragments.iter() {
            let fragment_id = fragment.id as u32;
            let count = fragment
                .physical_rows
                .expect("preflight physical row count") as u64;
            let deletions = Arc::new(
                read_exact_deletion(manifest, fragment, objects, count, &shared_metadata).await?,
            );
            visible_rows = visible_rows
                .checked_add(count - deletions.len() as u64)
                .ok_or_else(|| invalid("Visible row count overflow"))?;
            let mut spilled =
                read_spilled(manifest, fragment, objects, count, &shared_metadata).await?;
            let sequence = match fragment
                .row_id_meta
                .as_ref()
                .expect("preflight row ID metadata")
            {
                RowIdMeta::Inline(bytes) => read_row_ids(bytes)?,
                RowIdMeta::Column => RowIdSequence::try_from_iter(
                    spilled
                        .remove(&LineageKind::Id)
                        .ok_or_else(|| invalid("Missing exact spilled row ID sequence"))?,
                )?,
            };
            if sequence.len() != count {
                return Err(invalid(
                    "Stable-row sequence differs from accepted physical count",
                ));
            }
            // The high-water mark covers every physical slot, including
            // tombstones. Only LIVE IDs must be unique: partial updates can
            // retain a tombstoned old ID and its live new physical address.
            for (offset, id) in sequence.iter().enumerate() {
                if id >= manifest.next_row_id
                    || (!deletions.contains(offset as u32) && !live_ids.insert(id))
                {
                    return Err(invalid("Duplicate live or unallocated stable row ID"));
                }
            }
            let created = version_sequence(
                fragment.created_at_version_meta.as_ref(),
                LineageKind::Created,
                &mut spilled,
                count,
            )?;
            let updated = version_sequence(
                fragment.last_updated_at_version_meta.as_ref(),
                LineageKind::Updated,
                &mut spilled,
                count,
            )?;
            if !spilled.is_empty() {
                return Err(invalid("Unexpected unconsumed row-lineage projection"));
            }
            if created
                .as_ref()
                .is_some_and(|s| s.versions().any(|version| version > manifest.version))
                || updated
                    .as_ref()
                    .is_some_and(|s| s.versions().any(|version| version > manifest.version))
            {
                return Err(invalid(
                    "Row lineage references a newer version than its accepted snapshot",
                ));
            }
            if let (Some(created), Some(updated)) = (&created, &updated) {
                if created
                    .versions()
                    .zip(updated.versions())
                    .any(|(first, last)| first > last)
                {
                    return Err(invalid(
                        "Row lineage creation version follows its update version",
                    ));
                }
            }
            indices.push(FragmentRowIdIndex {
                fragment_id,
                row_id_sequence: Arc::new(sequence),
                deletion_vector: deletions.clone(),
            });
            versions.insert(
                fragment_id,
                FragmentVersions {
                    physical_rows: count,
                    deletions,
                    created,
                    updated,
                },
            );
        }
        if live_ids.len() as u64 != visible_rows {
            return Err(invalid(
                "Live row index count differs from accepted deletion visibility",
            ));
        }
        Ok((Self {
            authority: objects.authority.clone(),
            snapshot,
            index: RowIdIndex::new(&indices)?,
            versions,
            visible_rows,
        }, live_ids))
    }

    pub(crate) fn resolve(&self, stable_id: u64) -> Result<SnapshotRow> {
        let address = self
            .index
            .get(stable_id)?
            .ok_or_else(|| invalid("Stable row is absent from its accepted snapshot"))?;
        let fragment = self
            .versions
            .get(&address.fragment_id())
            .ok_or_else(|| invalid("Missing accepted visible fragment"))?;
        if u64::from(address.row_offset()) >= fragment.physical_rows
            || fragment.deletions.contains(address.row_offset())
        {
            return Err(invalid("Row index returned a non-visible physical slot"));
        }
        Ok(SnapshotRow {
            authority: self.authority.clone(),
            snapshot: self.snapshot.clone(),
            address,
        })
    }

    #[cfg(feature = "ordinary-row-delete")]
    pub(crate) fn fragment_visibility(&self, id: u32) -> Result<(u64, &DeletionVector)> {
        let fragment = self.versions.get(&id).ok_or_else(|| invalid("No accepted row lineage for fragment"))?;
        Ok((fragment.physical_rows, fragment.deletions.as_ref()))
    }

    pub(crate) fn visible_rows(&self) -> u64 {
        self.visible_rows
    }

    pub(crate) fn lineage(&self, stable_id: u64) -> Result<ResolvedLineage> {
        let row = self.resolve(stable_id)?;
        let versions = self
            .versions
            .get(&row.address.fragment_id())
            .ok_or_else(|| invalid("Missing accepted fragment lineage"))?;
        let offset = row.address.row_offset() as usize;
        // A historical absence stays None; never synthesize a version from
        // the current manifest or from another generation's row position.
        let at = |sequence: &Option<RowDatasetVersionSequence>| -> Result<Option<u64>> {
            sequence
                .as_ref()
                .map(|sequence| {
                    sequence.version_at(offset).ok_or_else(|| {
                        invalid("Accepted row-version sequence has no physical offset")
                    })
                })
                .transpose()
        };
        let created_at = at(&versions.created)?;
        let last_updated_at = at(&versions.updated)?;
        Ok(ResolvedLineage {
            row,
            created_at,
            last_updated_at,
        })
    }
}

fn version_sequence(
    meta: Option<&RowDatasetVersionMeta>,
    kind: LineageKind,
    spilled: &mut HashMap<LineageKind, Vec<u64>>,
    count: u64,
) -> Result<Option<RowDatasetVersionSequence>> {
    let result = match meta {
        None => return Ok(None),
        Some(RowDatasetVersionMeta::Inline(bytes)) => read_dataset_versions(bytes)?,
        Some(RowDatasetVersionMeta::Column) => RowDatasetVersionSequence::from_versions(
            &spilled
                .remove(&kind)
                .ok_or_else(|| invalid("Missing exact spilled version sequence"))?,
        ),
    };
    if result.len() != count {
        return Err(invalid(
            "Row-version sequence differs from accepted physical count",
        ));
    }
    Ok(Some(result))
}

async fn read_spilled(
    manifest: &Manifest,
    fragment: &Fragment,
    objects: &AcceptedObjects,
    count: u64,
    metadata: &MetadataReadBudget,
) -> Result<HashMap<LineageKind, Vec<u64>>> {
    // Group by actual accepted file entry, so co-resident hidden columns are
    // read in one projection/open rather than performing three file scans.
    let mut groups = BTreeMap::<usize, Vec<LineageKind>>::new();
    for field_id in fragment.spilled_row_lineage_field_ids() {
        let file = fragment
            .row_lineage_file(field_id)?
            .ok_or_else(|| invalid("No accepted carrier for spilled row lineage"))?;
        let index = fragment
            .files
            .iter()
            .position(|candidate| std::ptr::eq(candidate, file))
            .ok_or_else(|| {
                invalid("Spilled row lineage carrier is not an accepted fragment file")
            })?;
        groups
            .entry(index)
            .or_default()
            .push(LineageKind::from_id(field_id)?);
    }
    let mut result = HashMap::new();
    for (index, kinds) in groups {
        let file = &fragment.files[index];
        let file_version = file.file_version()?;
        if !matches!(
            file_version,
            ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1 | ConcreteFileVersion::V2_2
        ) {
            return Err(invalid("Unqualified physical row-lineage file grammar"));
        }
        let projection = lineage_projection(file, &kinds)?;
        let exact = objects.file(manifest, file)?;
        let reader = open_scoped_file_with_budget(
            exact,
            file_version,
            count,
            Some(projection),
            metadata.clone(),
        )
        .await?;
        for kind in &kinds {
            let mut values = Vec::new();
            values
                .try_reserve_exact(count as usize)
                .map_err(|_| invalid("Spilled row lineage exceeds decoded byte budget"))?;
            if result.insert(*kind, values).is_some() {
                return Err(invalid("Duplicate planned lineage field"));
            }
        }
        if count == 0 {
            continue;
        }
        let mut batches = read_accepted_projection(&reader, 0..count, BATCH_ROWS).await?;
        let mut consumed = 0_u64;
        while let Some(batch) = batches.try_next().await? {
            consumed = consumed
                .checked_add(batch.num_rows() as u64)
                .filter(|rows| *rows <= count)
                .ok_or_else(|| {
                    invalid("Spilled lineage decoded more rows than the accepted fragment")
                })?;
            if batch.num_columns() != kinds.len() {
                return Err(invalid("Spilled lineage returned unexpected columns"));
            }
            for (position, kind) in kinds.iter().enumerate() {
                let column = batch
                    .column(position)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| invalid("Spilled row lineage is not UInt64"))?;
                if column.null_count() != 0 || column.len() != batch.num_rows() {
                    return Err(invalid(
                        "Spilled row lineage contains nulls or incorrect row count",
                    ));
                }
                result
                    .get_mut(kind)
                    .expect("planned projection")
                    .extend_from_slice(column.values());
            }
        }
        if consumed != count {
            return Err(invalid(
                "Spilled row lineage ended before accepted physical row count",
            ));
        }
    }
    Ok(result)
}

fn lineage_projection(file: &DataFile, kinds: &[LineageKind]) -> Result<ReaderProjection> {
    let mapping = physical_field_map(file)?;
    let mut fields = Vec::with_capacity(kinds.len());
    let mut columns = Vec::with_capacity(kinds.len());
    for kind in kinds {
        fields.push(kind.field()?);
        columns.push(
            *mapping.get(&kind.id()).ok_or_else(|| {
                invalid("Missing exact physical column for spilled lineage field")
            })?,
        );
    }
    Ok(ReaderProjection {
        schema: Arc::new(Schema {
            fields,
            metadata: Default::default(),
        }),
        column_indices: columns,
    })
}

#[cfg(all(test, feature = "lineage-fixtures"))]
#[path = "../../sdk-tests/modern-catalog/src/row_lineage/fixtures.rs"]
mod fixtures;
