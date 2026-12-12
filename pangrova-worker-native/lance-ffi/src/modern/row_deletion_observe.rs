//! Observe the closed official SDK inline Delete candidate once at its exact
//! provider version. This never prepares another transaction or publishes it.
use super::*;
use super::row_delete::{MAX_AFFECTED_FRAGMENTS, MAX_INLINE_BYTES, MAX_SELECTED_ROWS};
use lance_table::{
    feature_flags::{FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS},
    transaction::Operation,
};
use roaring::RoaringBitmap;
use std::collections::BTreeSet;

use crate::canonical::pangrova::protocol::v2::{
    LanceObservedMutationManifest, LanceReadObjectReceipt, PrepareRowDeleteRequest,
};

impl SnapshotReadSession {
    pub(crate) async fn observe_row_deletion(
        &self,
        request: &PrepareRowDeleteRequest,
        base_receipt: LanceReadObjectReceipt,
        candidate_object: ExactObject,
        candidate_receipt: LanceReadObjectReceipt,
        transaction_object: ExactObject,
        transaction_receipt: LanceReadObjectReceipt,
        candidate_version: u64,
    ) -> Result<(LanceObservedMutationManifest, LanceObservedMutationManifest, Vec<u64>)> {
        self.require_complete_mutation_scope()?;
        let intent = request.source.as_ref().and_then(|source| source.intent.as_ref())
            .ok_or_else(|| invalid("Row observation requires the original deletion intent"))?;
        let ids = request.stable_row_ids.iter().copied().collect::<BTreeSet<_>>();
        if ids.is_empty() || ids.len() > MAX_SELECTED_ROWS || ids.len() != request.stable_row_ids.len() {
            return Err(invalid("Observed row deletion requires bounded distinct selected stable IDs"));
        }
        let (actual, transaction, candidate_hash) = self.reopen_mutation_candidate(intent,
            &candidate_object, &candidate_receipt, &transaction_object, &transaction_receipt,
            candidate_version, self.manifest.max_allocated_field_id).await?;
        self.require_deletion_flags(&actual)?;
        if actual.schema.fields != self.manifest.schema.fields {
            return Err(invalid("Observed row deletion changed the schema"));
        }
        let Operation::Delete { updated_fragments, deleted_fragment_ids, predicate } = &transaction.operation else {
            return Err(invalid("Observed SDK transaction is not its original Delete"));
        };
        let expected_predicate = format!("_rowid IN ({})", ids.iter()
            .map(u64::to_string).collect::<Vec<_>>().join(","));
        if predicate != &expected_predicate {
            return Err(invalid("Observed SDK deletion predicate differs from the original selected IDs"));
        }

        // The original approved stable ID set resolves independently to its
        // physical offsets. Only those offsets may change visibility.
        let scope = self.stable_scope().await?;
        let mut selected = BTreeMap::<u32, Vec<u32>>::new();
        for &id in &ids {
            let address = scope.resolve(id)?.address();
            selected.entry(address.fragment_id()).or_default().push(address.row_offset());
        }
        if selected.len() > MAX_AFFECTED_FRAGMENTS {
            return Err(invalid("Observed row deletion exceeds its fragment grant"));
        }
        let actual_fragments = actual.fragments.iter().map(|fragment| (fragment.id, fragment))
            .collect::<BTreeMap<_, _>>();
        let mut updates = Vec::new();
        let mut removed = Vec::new();
        let mut receipts = HashMap::new();
        let mut remaining_metadata = self.metadata_budget;
        for original in self.manifest.fragments.iter() {
            let offsets = selected.remove(&(original.id as u32));
            let mut expected = original.clone();
            if let Some(offsets) = offsets {
                let (rows, before) = scope.fragment_visibility(original.id as u32)?;
                let mut bitmap = RoaringBitmap::from(before);
                bitmap.extend(offsets.iter().copied());
                if bitmap.len() != before.len() as u64 + offsets.len() as u64 {
                    return Err(invalid("Observed deletion offsets differ from original visible rows"));
                }
                if bitmap.len() == rows {
                    if actual_fragments.contains_key(&original.id) {
                        return Err(invalid("Observed wholly deleted fragment remains visible"));
                    }
                    removed.push(original.id);
                    continue;
                }
                let candidate = actual_fragments.get(&original.id)
                    .ok_or_else(|| invalid("Observed partially deleted fragment is absent"))?;
                let vector = candidate.deletion_file.as_ref()
                    .filter(|vector| vector.is_inline())
                    .ok_or_else(|| invalid("Observed deletion requires its bounded inline SDK vector"))?;
                vector.validate_location()?;
                let encoded = vector.inline.as_ref().ok_or_else(|| invalid("Observed inline vector is absent"))?;
                if encoded.len() > MAX_INLINE_BYTES || encoded.len() as u64 > remaining_metadata
                    || vector.num_deleted_rows != Some(bitmap.len() as usize) {
                    return Err(invalid("Observed inline deletion differs from its exact count or byte grant"));
                }
                remaining_metadata -= encoded.len() as u64;
                let mut cursor = std::io::Cursor::new(encoded.as_ref());
                let decoded = RoaringBitmap::deserialize_from(&mut cursor)
                    .map_err(|_| invalid("Observed official inline deletion vector could not be decoded"))?;
                if cursor.position() != encoded.len() as u64 || decoded != bitmap {
                    return Err(invalid("Observed row deletion changed unrelated visibility"));
                }
                expected.deletion_file = Some(vector.clone());
                updates.push(expected.clone());
            }
            let kept = actual_fragments.get(&original.id)
                .ok_or_else(|| invalid("Observed candidate removed an unrelated fragment"))?;
            if *kept != &expected {
                return Err(invalid("Observed deletion changed unrelated physical fragment metadata"));
            }
            // Derive the retained subset solely from the unchanged original
            // physical file receipts, including any original spilled row IDs.
            for file in &expected.files {
                let object = self.objects.file(&self.manifest, file)?;
                receipts.insert((file.base_id, object.location().clone()), object);
            }
            if let Some(vector) = expected.deletion_file.as_ref().filter(|vector| !vector.is_inline()) {
                let path = self.objects.deletion_path(&self.manifest, original.id, vector)?;
                let object = self.objects.require(vector.base_id, &path)?.clone();
                receipts.insert((vector.base_id, path), object);
            }
        }
        if !selected.is_empty()
            || actual_fragments.len() + removed.len() != self.manifest.fragments.len()
            || updated_fragments != &updates || deleted_fragment_ids != &removed {
            return Err(invalid("Observed fragment changes differ from the original SDK transaction"));
        }
        let candidate = SnapshotReadSession::open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: intent.publication_intent_id.clone(),
                schema_sha256: legacy_digest(&Schema::from(&actual.schema))?,
            },
            version: candidate_version, manifest_sha256: candidate_hash,
            manifest: candidate_object, dataset_root: self.objects.root(None)?.clone(),
            bases: HashMap::new(), objects: receipts,
        }, self.row_budget, self.metadata_budget, self.decoded_budget).await?;
        let base = self.observed_mutation_manifest(base_receipt).await?;
        let target = candidate.observed_mutation_manifest(candidate_receipt).await?;
        let after = candidate.stable_scope().await?;
        if base.rows.checked_sub(ids.len() as u64) != Some(target.rows)
            || ids.iter().any(|id| after.resolve(*id).is_ok()) {
            return Err(invalid("Observed retained stable-row visibility differs from the selected deletion"));
        }
        Ok((base, target, ids.into_iter().collect()))
    }

    fn require_deletion_flags(&self, actual: &Manifest) -> Result<()> {
        let visibility = FLAG_DELETION_FILES | FLAG_INLINE_DELETIONS;
        let mut expected = 0;
        for vector in actual.fragments.iter().filter_map(|fragment| fragment.deletion_file.as_ref()) {
            expected |= FLAG_DELETION_FILES;
            if vector.is_inline() { expected |= FLAG_INLINE_DELETIONS; }
        }
        if (actual.reader_feature_flags ^ self.manifest.reader_feature_flags) & !visibility != 0
            || (actual.writer_feature_flags ^ self.manifest.writer_feature_flags) & !visibility != 0
            || actual.reader_feature_flags & visibility != expected
            || actual.writer_feature_flags & visibility != expected {
            return Err(invalid("Observed deletion feature flags differ from actual inline visibility"));
        }
        Ok(())
    }
}
