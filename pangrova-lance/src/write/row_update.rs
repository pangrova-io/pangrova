//! Original ordinary UPDATE and MERGE. Each winner carries its matching
//! logical IDs in DATA order. Only MERGE can append an unmatched suffix.
//! The SDK removes the old physical locations, moves live identities and
//! allocates new ones in one transaction against the accepted parent.
use std::collections::{BTreeMap, HashMap, HashSet};
use lance_core::{utils::deletion::DeletionVector, Result};
use lance_io::object_store::ObjectStore;
use lance_table::{
    format::{Fragment, Manifest, RowIdMeta},
    rowids::{write_row_ids, RowIdSequence},
    transaction::{Operation, UpdateMode},
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{build_ordinary_change, invalid, ordinary_append_rows, reopen_winners,
    OriginalInitialWinner, PreparedSnapshotChange};
use crate::{
    canonical::pangrova::protocol::v2::LanceWriteOperation,
    storage::exact_object::MetadataReadBudget,
    read::row_lineage::{visit_inline_lineage, MAX_STABLE_SCOPE_ROWS},
    read::row_visibility::{extend_inline_deletion, read_manifest_inline_deletion},
};

pub(crate) const MAX_CHANGED_ROWS: usize = 4096;
const MAX_AFFECTED_FRAGMENTS: usize = 256;
const MAX_INLINE_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mutation {
    Update,
    Merge,
}

/// No old row-address segment can remain active after a row moves. Keep
/// its declaration and all physical UUIDs in the successor's official transaction.
/// The source manifest and its INDEX receipts remain immutable.
pub(crate) struct InvalidatedBtree {
    version: u64,
    declaration: String,
}

impl InvalidatedBtree {
    pub(super) fn from_original(base: &mut Manifest, roster: &[lance_table::format::IndexMetadata])
            -> Result<Self> {
        let created = base.version;
        Self::retire(base, roster, created)
    }

    /// A Rewrite preserves the index's original build version. Only the immediately
    /// preceding CREATE and its one independently accepted remap qualify here.
    /// Reopen the actual transaction embedded in the pinned manifest, never a
    /// caller-supplied replacement for the missing direct CREATE evidence.
    pub(crate) fn from_remap(base: &mut Manifest, roster: &[lance_table::format::IndexMetadata],
            transaction: &lance_table::transaction::Transaction) -> Result<Self> {
        let [index] = roster else { return Err(invalid("Expected one remapped index")); };
        let Operation::Rewrite { groups, rewritten_indices, frag_reuse_index: None } = &transaction.operation
            else { return Err(invalid("Expected an embedded BTree rewrite")); };
        let [group] = groups.as_slice() else { return Err(invalid("Expected one BTree rewrite group")); };
        let predecessors = rewritten_indices.iter().map(|replacement| replacement.old_id).collect::<Vec<_>>();
        let successor = crate::table::snapshot::indexed_compaction::require_replacements(&predecessors, rewritten_indices)?;
        let sidecar = format!("{}-{}.txn", transaction.read_version, transaction.uuid);
        if transaction.read_version.checked_add(1) != Some(base.version) || transaction.read_version < 2
            || transaction.tag.is_none() || transaction.tag != base.tag
            || !Uuid::parse_str(&transaction.uuid).is_ok_and(|id| !id.is_nil() && id.to_string() == transaction.uuid)
            || base.transaction_file.as_ref() != Some(&sidecar) || base.transaction_section.is_none()
            || successor != index.uuid || rewritten_indices[0].new_index_files != index.files
            || group.old_fragments.is_empty() || group.new_fragments.is_empty()
            || group.old_fragments.iter().any(|old| base.fragments.iter().any(|actual| old.id == actual.id))
            || group.new_fragments.iter().any(|new| !base.fragments.contains(new))
        {
            return Err(invalid("BTree rewrite differs from its exact manifest, field or successor"));
        }
        Self::retire(base, roster, transaction.read_version)
    }

    fn retire(base: &mut Manifest, roster: &[lance_table::format::IndexMetadata], created: u64) -> Result<Self> {
        use lance_table::feature_flags::FLAG_ROW_ADDR_INDICES;
        let multidirectory = match roster.len() {
            1 => false,
            3 if base.fragments.len() == 3 => true,
            _ => return Err(invalid("Expected a complete ordinary or three-segment SDK BTree")),
        };
        let index = &roster[0];
        let [field] = index.fields.as_slice() else { return Err(invalid("Missing BTree field")); };
        let column = base.schema.fields.iter().find(|column| column.id == *field)
            .ok_or_else(|| invalid("BTree field is absent from the original schema"))?;
        if base.index_section.is_none() || base.writer_feature_flags & FLAG_ROW_ADDR_INDICES == 0
            || column.data_type() != arrow_schema::DataType::Int64
            || index.name.is_empty() || index.name.len() > 128 || base.fragments.is_empty()
            || base.fragments.iter().any(|fragment| fragment.deletion_file.is_some())
            || roster.windows(2).any(|pair| pair[0].uuid >= pair[1].uuid)
        {
            return Err(invalid("Stable mutation requires a complete BIGINT BTree"));
        }
        let mut segments = Vec::with_capacity(roster.len());
        let mut assigned = HashSet::with_capacity(roster.len());
        for segment in roster {
            if segment.name != index.name || segment.fields != index.fields
                || segment.uuid.is_nil() || !segment.results_are_row_addrs()
                || segment.dataset_version.checked_add(1) != Some(created)
                || !segment.covering_fields.is_empty() || !segment.metadata.is_empty()
                || segment.base_id.is_some() || segment.clustering_id.is_some()
            {
                return Err(invalid("BTree contributors differ from the original index"));
            }
            segment.index_details.as_ref().ok_or_else(|| invalid("Missing BTree details"))?
                .to_msg::<lance_index::pbold::BTreeIndexDetails>().map_err(|_| invalid("Expected BTree SDK details"))?;
            let coverage = segment.fragment_bitmap.as_ref().filter(|ids| !ids.is_empty())
                .ok_or_else(|| invalid("Unknown BTree coverage"))?;
            if multidirectory {
                let fragment = coverage.iter().next().ok_or_else(|| invalid("Missing BTree fragment"))?;
                if coverage.len() != 1 || !assigned.insert(fragment) {
                    return Err(invalid("Each SDK BTree contributor must cover one distinct fragment"));
                }
                segments.push(serde_json::json!({"uuid": segment.uuid.to_string(), "fragment": fragment}));
            } else if coverage.len() != base.fragments.len() as u64 || base.fragments.iter().any(|fragment|
                !u32::try_from(fragment.id).is_ok_and(|id| coverage.contains(id))) {
                return Err(invalid("Incomplete BTree coverage"));
            }
        }
        let mut declaration = serde_json::json!({
            "status": "INVALIDATED", "type": "BTREE",
            "name": index.name, "field": column.name, "fieldId": field, "coveredRows": 0,
            "indexedSnapshot": base.version,
        });
        if multidirectory {
            if base.fragments.iter().any(|fragment|
                !u32::try_from(fragment.id).is_ok_and(|id| assigned.remove(&id))) || !assigned.is_empty() {
                return Err(invalid("SDK BTree coverage differs from the original fragment roster"));
            }
            declaration["segments"] = serde_json::Value::Array(segments);
        } else {
            declaration["uuid"] = serde_json::Value::String(index.uuid.to_string());
        }
        let declaration = declaration.to_string();
        // This is a private working copy only. The caller must attach the
        // retirement before closing the new transaction and manifest.
        base.index_section = None;
        base.writer_feature_flags &= !FLAG_ROW_ADDR_INDICES;
        Ok(Self { version: base.version, declaration })
    }

    pub(crate) fn attach(self, change: &mut PreparedSnapshotChange, budget: u64) -> Result<()> {
        use lance_table::format::pb;
        use prost::Message;
        if change.transaction.read_version != self.version
            || !matches!(change.transaction.operation, Operation::Update { .. })
            || change.transaction.transaction_properties.is_some()
            || change.manifest.index_section.is_some()
            || change.manifest.writer_feature_flags & lance_table::feature_flags::FLAG_ROW_ADDR_INDICES != 0
        {
            return Err(invalid("BTree invalidation differs from the original stable mutation"));
        }
        change.transaction.transaction_properties = Some(std::sync::Arc::new(HashMap::from([
            ("pangrova.invalidated_index".to_owned(), self.declaration),
        ])));
        change.transaction_bytes = pb::Transaction::try_from(&change.transaction)?.encode_to_vec();
        if change.transaction_bytes.len() as u64 > budget {
            return Err(invalid("Index invalidation exceeds the mutation metadata grant"));
        }
        Ok(())
    }
}

fn require_bounded_parent(base: &Manifest) -> Result<()> {
    let mut physical = 0u64;
    let mut previous = None;
    for fragment in base.fragments.iter() {
        if previous.is_some_and(|id| id >= fragment.id)
            || !base.max_fragment_id.is_some_and(|high| fragment.id <= u64::from(high))
        {
            return Err(invalid("Invalid ordinary fragment allocation order"));
        }
        previous = Some(fragment.id);
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Missing physical row extent"))?;
        physical = physical.checked_add(rows as u64)
            .filter(|count| *count <= MAX_STABLE_SCOPE_ROWS)
            .ok_or_else(|| invalid("Stable update exceeds the original row lineage budget"))?;
    }
    Ok(())
}

/// Tombstones may retain an old ID. Only its live occurrence is unique.
/// Sorting the bounded set uses a single u64 per visible physical row.
pub(super) fn require_unique_live_ids(base: &Manifest, expected: u64) -> Result<()> {
    require_bounded_parent(base)?;
    let mut ids = Vec::new();
    ids.try_reserve_exact(expected as usize)
        .map_err(|_| invalid("Stable update exceeds its live ID budget"))?;
    let count = visit_inline_lineage(&base.fragments, base.version, base.next_row_id,
        crate::read::physical_file::METADATA_BUDGET, |_, _, id, _, _| {
            ids.push(id);
            Ok(())
        })?;
    ids.sort_unstable();
    if count != expected || ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(invalid("Ordinary snapshot contains duplicate or missing live stable IDs"));
    }
    Ok(())
}

/// Winner selection and row ordering must come from the authenticated
/// admission. The membership of each winner is rechecked against the
/// exact SDK transaction and file bytes before any lineage is attached.
pub(crate) async fn prepare_from_winners(
    mode: Mutation,
    root: &object_store::path::Path,
    base: &Manifest,
    source_manifest_sha256: [u8; 32],
    base_manifest_bytes: u64,
    winners: &[OriginalInitialWinner],
    updated_ids: &[&[u64]],
    schema_fence: [u8; 32],
    intent_id: &str,
    transaction_id: Uuid,
    timestamp_nanos: u128,
    metadata_budget: u64,
) -> Result<(PreparedSnapshotChange, u64)> {
    if winners.len() != updated_ids.len() || winners.is_empty() || winners.len() > 256 {
        return Err(invalid("Mutation must bind one ID sequence to each original winner"));
    }
    let mut total = 0u64;
    for (winner, ids) in winners.iter().zip(updated_ids) {
        total = total.checked_add(winner.rows).filter(|n| *n <= MAX_CHANGED_ROWS as u64)
            .ok_or_else(|| invalid("Mutation exceeds its original changed row grant"))?;
        if ids.len() as u64 > winner.rows || (mode == Mutation::Update && ids.len() as u64 != winner.rows) {
            return Err(invalid("Mutation stable IDs differ from the original winner rows"));
        }
    }
    let (_, fragments, _) = reopen_winners(LanceWriteOperation::Append, root, base, base_manifest_bytes,
        winners, schema_fence, metadata_budget, None).await?;
    let mut assignments = Vec::with_capacity(fragments.len());
    for (winner, &ids) in winners.iter().zip(updated_ids) {
        let mut remaining = ids;
        for _ in &winner.data {
            let fragment = &fragments[assignments.len()];
            let rows = fragment.physical_rows.ok_or_else(|| invalid("Mutation DATA lacks row count"))?;
            let (prefix, rest) = remaining.split_at(remaining.len().min(rows));
            assignments.push(prefix);
            remaining = rest;
        }
        if !remaining.is_empty() {
            return Err(invalid("Mutation IDs exceed the exact physical DATA extent"));
        }
    }
    prepare_fragments(base, source_manifest_sha256, fragments, &assignments,
        intent_id, transaction_id, timestamp_nanos, metadata_budget).await
}

async fn prepare_fragments(
    base: &Manifest, source_manifest_sha256: [u8; 32], mut fragments: Vec<Fragment>,
    assignments: &[&[u64]], intent_id: &str, transaction_id: Uuid,
    timestamp_nanos: u128, metadata_budget: u64,
) -> Result<(PreparedSnapshotChange, u64)> {
    require_bounded_parent(base)?;
    let base_rows = ordinary_append_rows(base)?;
    if fragments.len() != assignments.len() || !base.uses_stable_row_ids()
        || !base.uses_non_reusable_field_ids() || base.index_section.is_some()
        || base_manifest_unqualified(base) || source_manifest_sha256 == [0; 32] {
        return Err(invalid("Mutation requires the complete accepted ordinary stable parent"));
    }
    let mut created = HashMap::new();
    let mut paths = HashSet::new();
    let mut inserted = 0u64;
    for (fragment, &ids) in fragments.iter_mut().zip(assignments) {
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Mutation DATA has no row count"))?;
        if rows == 0 || ids.len() > rows || fragment.files.len() != 1
            || !paths.insert(fragment.files[0].path.clone()) || fragment.row_id_meta.is_some()
            || fragment.created_at_version_meta.is_some() || fragment.last_updated_at_version_meta.is_some()
            || fragment.deletion_file.is_some() {
            return Err(invalid("Unqualified mutation DATA or lineage"));
        }
        inserted = inserted.checked_add((rows - ids.len()) as u64)
            .ok_or_else(|| invalid("Mutation insert count overflow"))?;
        for &id in ids {
            if id > i64::MAX as u64 || id >= base.next_row_id || created.insert(id, None).is_some() {
                return Err(invalid("Mutation selected duplicate or unallocated stable ID"));
            }
        }
        if !ids.is_empty() {
            let sequence = RowIdSequence::try_from_iter(ids.iter().copied())?;
            fragment.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&sequence).into()));
        }
    }
    if base.fragments.iter().flat_map(|f| &f.files).any(|f| paths.contains(&f.path)) {
        return Err(invalid("Mutation DATA overlaps an inherited object"));
    }
    let mut selected: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    let count = visit_inline_lineage(&base.fragments, base.version, base.next_row_id, metadata_budget,
        |fragment, offset, id, first, _| {
            if let Some(entry) = created.get_mut(&id) {
                if entry.replace(first).is_some() {
                    return Err(invalid("Stable mutation ID has more than one live address"));
                }
                selected.entry(fragment).or_default().push(offset);
            }
            Ok(())
        })?;
    if count != base_rows || created.values().any(Option::is_none)
        || selected.len() > MAX_AFFECTED_FRAGMENTS {
        return Err(invalid("Mutation requires live IDs in the exact accepted parent"));
    }

    let mut removed = Vec::new();
    let mut updated = Vec::new();
    let mut retained = Vec::new();
    let mut budget = metadata_budget;
    let metadata = MetadataReadBudget::new(metadata_budget);
    let local = ObjectStore::memory();
    for original in base.fragments.iter() {
        let mut current = original.clone();
        if let Some(offsets) = selected.remove(&original.id) {
            let rows = original.physical_rows.ok_or_else(|| invalid("Missing physical row count"))?;
            let before = match &original.deletion_file {
                Some(deletion) => read_manifest_inline_deletion(deletion, rows as u64, base.version, &metadata)?,
                None => DeletionVector::NoDeletions,
            };
            if before.len() + offsets.len() == rows {
                removed.push(original.id);
                continue;
            }
            let mut deletion = extend_inline_deletion(&local, original.id, base.version, &before,
                &offsets, MAX_INLINE_BYTES, &mut budget).await?;
            // SDK inline vectors get a random metadata ID by default. No
            // external object is addressed by it. Bind it to this exact
            // transaction and bitmap so a repeated preparation is identical.
            let bitmap = deletion.inline.as_ref().ok_or_else(|| invalid("Missing inline deletion bitmap"))?;
            let digest = Sha256::new().chain_update(b"pangrova/ordinary/update/inline/v1")
                .chain_update(transaction_id.as_bytes()).chain_update(original.id.to_be_bytes())
                .chain_update(bitmap.as_ref()).finalize();
            deletion.id = u64::from_be_bytes(digest[..8].try_into()
                .map_err(|_| invalid("Missing inline deletion identity"))?);
            current.deletion_file = Some(deletion);
            updated.push(current.clone());
        }
        retained.push(current);
    }
    let expected_next = base.next_row_id.checked_add(inserted)
        .ok_or_else(|| invalid("Mutation exhausted stable row IDs"))?;
    let expected_rows = base_rows.checked_add(inserted).ok_or_else(|| invalid("Mutation row count overflow"))?;
    let mut expected_lineage = Vec::new();
    let mut next_id = base.next_row_id;
    let next_version = base.version.checked_add(1).ok_or_else(|| invalid("Mutation version overflow"))?;
    let mut next_fragment = base.max_fragment_id;
    for (fragment, &ids) in fragments.iter().zip(assignments) {
        let id = match next_fragment {
            None => 0,
            Some(previous) => previous.checked_add(1).ok_or_else(|| invalid("Mutation exhausted fragment IDs"))?,
        };
        next_fragment = Some(id);
        for offset in 0..fragment.physical_rows.unwrap_or_default() {
            let (stable, first) = if let Some(&stable) = ids.get(offset) {
                (stable, created[&stable].ok_or_else(|| invalid("Missing original creation version"))?)
            } else {
                let stable = next_id;
                next_id += 1;
                (stable, next_version)
            };
            expected_lineage.push((u64::from(id), offset as u32, stable, first, next_version));
        }
    }
    let operation = Operation::Update {
        removed_fragment_ids: removed,
        updated_fragments: updated,
        new_fragments: fragments,
        fields_modified: base.schema.fields_pre_order().map(|field| u32::try_from(field.id)
            .map_err(|_| invalid("Mutation requires allocated nonnegative field IDs"))).collect::<Result<_>>()?,
        compacted_sstables: vec![],
        mem_wal_dir_id: None,
        fields_for_preserving_frag_bitmap: vec![],
        update_mode: Some(UpdateMode::RewriteRows),
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    let change = build_ordinary_change(base, source_manifest_sha256, operation, intent_id, transaction_id,
        timestamp_nanos, metadata_budget)?;
    let actual = &change.manifest;
    let Operation::Update { new_fragments, .. } = &change.transaction.operation else {
        return Err(invalid("SDK changed the approved mutation operation"));
    };
    if actual.schema.fields != base.schema.fields || actual.schema.metadata != base.schema.metadata
        || actual.next_row_id != expected_next || actual.max_fragment_id != next_fragment
        || actual.fragments.len() != retained.len() + new_fragments.len()
        || actual.fragments[..retained.len()] != retained
        || ordinary_append_rows(actual)? != expected_rows {
        return Err(invalid("SDK update changed unrelated inherited snapshot state"));
    }
    let added = &actual.fragments[retained.len()..];
    if added.iter().zip(new_fragments).any(|(file, staged)| file.files != staged.files
        || file.physical_rows != staged.physical_rows || file.deletion_file.is_some()) {
        return Err(invalid("SDK update changed the original ordered DATA descriptors"));
    }
    let mut expected = expected_lineage.into_iter();
    visit_inline_lineage(added, actual.version, actual.next_row_id, metadata_budget,
        |fragment, offset, row, first, last| {
            if expected.next() != Some((fragment, offset, row, first, last)) {
                return Err(invalid("SDK mutation changed row identity, placement or version lineage"));
            }
            Ok(())
        })?;
    if expected.next().is_some() {
        return Err(invalid("SDK mutation lost selected rows"));
    }
    Ok((change, expected_rows))
}

/// DATA removed from the new active membership. A fragment with an inline
/// deletion still needs its original immutable file. Derive the delta from
/// both SDK manifests and confirm it against the approved transaction.
pub(crate) fn removed_data_paths(base: &Manifest, change: &PreparedSnapshotChange) -> Result<Vec<u8>> {
    let Operation::Update { removed_fragment_ids, .. } = &change.transaction.operation else {
        return Err(invalid("Expected original row mutation transaction"));
    };
    let active: HashSet<_> = change.manifest.fragments.iter()
        .flat_map(|f| f.files.iter().map(|file| file.path.as_str())).collect();
    let mut removed: HashSet<_> = removed_fragment_ids.iter().copied().collect();
    let mut paths = std::collections::BTreeSet::new();
    for fragment in base.fragments.iter() {
        let retired = removed.remove(&fragment.id);
        for file in &fragment.files {
            if retired == active.contains(file.path.as_str()) {
                return Err(invalid("SDK DATA membership differs from the approved row mutation"));
            }
            if retired && (!file.path.ends_with(".lance") || file.path.contains(['/', '\\', '\0'])
                || !paths.insert(file.path.as_str()) || paths.len() > MAX_AFFECTED_FRAGMENTS) {
                return Err(invalid("Invalid retired ordinary DATA path"));
            }
        }
    }
    if !removed.is_empty() || paths.len() != removed_fragment_ids.len() {
        return Err(invalid("Missing retired ordinary DATA path"));
    }
    let mut result = Vec::new();
    for path in paths {
        result.extend_from_slice(b"data/");
        result.extend_from_slice(path.as_bytes());
        result.push(0);
    }
    Ok(result)
}

fn base_manifest_unqualified(base: &Manifest) -> bool {
    base.version == 0 || !base.base_paths.is_empty() || base.branch.is_some()
        || base.data_storage_format.lance_file_format() != lance_file::version::ConcreteFileVersion::V2_0
}

#[cfg(test)]
#[path = "row_update_tests.rs"]
mod tests;
