//! Bounded, original-snapshot row deletion. Only the official SDK may
//! encode visibility and build the candidate transaction. No data/sidecar
//! object is allocated, overwritten, or reclaimed by this route.
use std::collections::{BTreeMap, BTreeSet};

use lance_core::{utils::deletion::DeletionVector, Result};
use lance_io::object_store::ObjectStore;
use lance_table::{io::deletion::write_deletion_file, transaction::Operation};
use object_store::path::Path;
use roaring::RoaringBitmap;
use uuid::Uuid;

use super::{invalid, SnapshotReadSession};
use crate::{
    modern_snapshot_change::{build_ordinary_change, PreparedSnapshotChange},
};

pub(super) const MAX_SELECTED_ROWS: usize = 4096;
pub(super) const MAX_AFFECTED_FRAGMENTS: usize = 256;
pub(super) const MAX_INLINE_BYTES: usize = 64 * 1024;

impl SnapshotReadSession {
    /// Evaluate the admitted SQL predicate only against the accepted snapshot.
    /// The projection preserves ID order across fragments and missing nullable fields.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn select_delete_rows(
        &self, equality: Option<(&str, i64)>,
    ) -> Result<(u64, Vec<u64>)> {
        use arrow_array::{Array, Int64Array};
        self.require_complete_mutation_scope()?;
        self.manifest_object.verify().await?;
        let (scope, live) = crate::row_lineage::StableRowScope::indexed_rows(
            self.membership.id().to_owned(), &self.manifest, &self.objects,
            self.row_budget.min(MAX_SELECTED_ROWS as u64), self.metadata_budget,
        ).await?;
        let mut ids: Vec<_> = live.into_iter().collect();
        ids.sort_unstable();
        if let Some((name, value)) = equality {
            let field = self.manifest.schema.fields.iter().find(|field| field.name == name)
                .ok_or_else(|| invalid("Unknown stable row selection field"))?;
            if field.data_type() != arrow_schema::DataType::Int64 {
                return Err(invalid("Stable row equality requires a BIGINT field"));
            }
            if !ids.is_empty() {
                let rows = ids.iter().map(|id| scope.resolve(*id)).collect::<Result<Vec<_>>>()?;
                let batch = crate::schema_projection::read_visible_projection(
                    &self.manifest, &self.objects, &rows, &[name], self.metadata_budget, self.decoded_budget,
                ).await?;
                let values = batch.column(0).as_any().downcast_ref::<Int64Array>()
                    .filter(|array| array.len() == ids.len())
                    .ok_or_else(|| invalid("Stable row projection differs from the requested BIGINT field"))?;
                ids = ids.into_iter().zip(values.iter()).filter_map(|(id, actual)| {
                    (actual == Some(value)).then_some(id)
                }).collect();
            }
        }
        Ok((scope.visible_rows(), ids))
    }

    /// The stable IDs are query results from the accepted snapshot, not a
    /// caller-supplied list of fragment IDs or physical offsets. Return
    /// original transaction bytes for the catalog to persist and publish.
    /// The SDK may assign an ID to an inline vector: on retry reuse that
    /// frozen candidate, never generate another as a publication receipt.
    pub(crate) async fn prepare_row_delete(
        &self,
        ids: &[u64],
        intent_id: &str,
        transaction_id: Uuid,
        timestamp_nanos: u128,
    ) -> Result<PreparedSnapshotChange> {
        if ids.is_empty()
            || ids.len() > MAX_SELECTED_ROWS
            || ids.len() as u64 > self.row_budget
            || !self.manifest.base_paths.is_empty()
            || self.manifest.index_section.is_some()
            || self.manifest.branch.is_some()
            || !self.manifest.uses_stable_row_ids()
            || self.manifest.fragments.iter().any(|f| !f.overlays.is_empty())
        {
            return Err(invalid("Row deletion needs a bounded ordinary stable-ID selection"));
        }
        self.manifest_object.verify().await?;
        let scope = self.stable_scope().await?;

        let ordered: BTreeSet<_> = ids.iter().copied().collect();
        // Multiple joined matches for the same logical row delete it once.
        let mut selected = BTreeMap::<u32, Vec<u32>>::new();
        for &id in &ordered {
            let at = scope.resolve(id)?.address();
            selected.entry(at.fragment_id()).or_default().push(at.row_offset());
        }
        if selected.len() > MAX_AFFECTED_FRAGMENTS {
            return Err(invalid("Row deletion exceeds its fragment budget"));
        }

        let mut removed = Vec::new();
        let mut updated = Vec::new();
        let mut budget = self.metadata_budget;
        // This private SDK target is never a real storage provider. Preflight
        // each concrete bitmap serialization size before calling the SDK;
        // it must return the inline form, without an external object receipt.
        let local = ObjectStore::memory();
        let root = Path::from("inline");
        for (&id, offsets) in &selected {
            let (rows, before) = scope.fragment_visibility(id)?;
            let count = before.len().checked_add(offsets.len())
                .ok_or_else(|| invalid("Row delete count overflow"))?;
            if count as u64 == rows {
                removed.push(u64::from(id));
                continue;
            }
            let index = crate::fragment_page::find_fragment(&self.manifest.fragments, u64::from(id))
                .ok_or_else(|| invalid("Selected row fragment is absent from its original snapshot"))?;
            let mut bitmap = RoaringBitmap::from(before);
            bitmap.extend(offsets.iter().copied());
            let size = bitmap.serialized_size();
            if bitmap.len() != count as u64 || size > MAX_INLINE_BYTES || size as u64 > budget {
                return Err(invalid("Row deletion requires an external deletion-vector allocation"));
            }
            budget -= size as u64;
            let after = write_deletion_file(
                &root, u64::from(id), self.manifest.version, &DeletionVector::Bitmap(bitmap.clone()), &local, size,
            ).await?.ok_or_else(|| invalid("SDK did not return the inline deletion vector"))?;
            after.validate_location()?;
            if !after.is_inline()
                || after.num_deleted_rows != Some(count)
                || after.inline.as_ref().map(|bytes| bytes.len()) != Some(size)
            {
                return Err(invalid("SDK deletion receipt differs from the original selection"));
            }
            // Read the actual SDK inline carrier, not merely its reported
            // length/cardinality. This is ordinary selected-row semantics.
            let encoded = after.inline.as_ref()
                .ok_or_else(|| invalid("SDK inline deletion carrier is missing"))?;
            let mut cursor = std::io::Cursor::new(encoded.as_ref());
            let decoded = RoaringBitmap::deserialize_from(&mut cursor)
                .map_err(|_| invalid("SDK inline deletion bitmap could not be read"))?;
            if cursor.position() != encoded.len() as u64 || decoded != bitmap {
                return Err(invalid("SDK inline deletion carrier differs from selected stable rows"));
            }
            let mut changed = self.manifest.fragments[index].clone();
            changed.deletion_file = Some(after);
            updated.push(changed);
        }
        let predicate = format!("_rowid IN ({})", ordered.iter()
            .map(u64::to_string).collect::<Vec<_>>().join(","));
        let candidate = build_ordinary_change(
            &self.manifest, self.manifest_sha256,
            Operation::Delete {
                updated_fragments: updated,
                deleted_fragment_ids: removed,
                predicate,
            },
            intent_id, transaction_id, timestamp_nanos, self.metadata_budget,
        )?;
        if candidate.manifest.schema.fields != self.manifest.schema.fields
            || candidate.manifest.schema.metadata != self.manifest.schema.metadata
            || candidate.manifest.next_row_id != self.manifest.next_row_id
            || candidate.manifest.max_fragment_id != self.manifest.max_fragment_id
        {
            return Err(invalid("SDK deletion changed inherited schema or stable row allocation"));
        }
        let Operation::Delete { updated_fragments, deleted_fragment_ids, .. } = &candidate.transaction.operation else {
            return Err(invalid("SDK row deletion changed operation kind"));
        };
        let replacements: BTreeMap<_, _> = updated_fragments.iter().map(|f| (f.id, f)).collect();
        let removed: BTreeSet<_> = deleted_fragment_ids.iter().copied().collect();
        let inherited = self.manifest.fragments.iter().filter(|f| !removed.contains(&f.id))
            .map(|f| replacements.get(&f.id).copied().unwrap_or(f));
        if !candidate.manifest.fragments.iter().eq(inherited) {
            return Err(invalid("SDK row deletion changed unrelated fragment state"));
        }
        Ok(candidate)
    }
}
