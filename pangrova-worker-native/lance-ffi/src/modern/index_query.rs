//! Private exact-selected scalar index execution. The official SDK owns
//! query planning and semantics, while the original retained receipt scope
//! owns every physical read. No connector capability or C ABI is added.
use super::*;

use lance::{dataset::builder::DatasetBuilder, session::Session};
use lance_file::reader::FileReaderOptions;

const MAX_COUNT_ROWS: u64 = 4096;
const MAX_COUNT_FRAGMENTS: usize = 64;
const SDK_IO_BYTES: u64 = 4 * 1024 * 1024;

impl SnapshotReadSession {
    /// A deliberately narrow exact indexed count. A full immutable snapshot
    /// with one scalar segment and complete fragment coverage is required.
    /// Unsupported layouts, partial coverage and remapping are separate
    /// query contracts. There is no silently unindexed fallback.
    pub(crate) async fn count_indexed_i64(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
        value: i64,
    ) -> Result<u64> {
        if !self.manifest.base_paths.is_empty()
            || self.manifest.branch.is_some()
            || self.manifest.has_managed_blobs()
            || self.manifest.uses_stable_row_ids()
            || self.manifest.fragments.is_empty()
            || self.manifest.fragments.len() > MAX_COUNT_FRAGMENTS
        {
            return Err(invalid("Selected scalar count requires its bounded ordinary snapshot"));
        }
        let declaration = self.index_inventory_page(manifest_sha256, 0, 1).await?;
        if declaration.total_segments != 1 {
            return Err(invalid("Selected scalar count requires one complete index segment"));
        }
        let segment = &declaration.segments[0];
        if segment.fields.as_slice() != [field_id]
            || segment.base_id.is_some()
            || segment.dataset_version > self.manifest.version
        {
            return Err(invalid("Selected index differs from the accepted scalar field"));
        }
        let field = self.manifest.schema.fields.iter()
            .find(|field| field.id == field_id)
            .ok_or_else(|| invalid("Selected scalar field is absent from the accepted schema"))?;
        let schema = self.schema();
        let arrow = schema.field_with_name(&field.name)?;
        if arrow.data_type() != &DataType::Int64
            || field.name.is_empty()
            || !field.name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(invalid("Selected scalar count requires a supported integer field"));
        }

        let mut fragment_ids = Vec::with_capacity(self.manifest.fragments.len());
        let mut rows = 0u64;
        let mut objects = HashMap::new();
        objects.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        for fragment in self.manifest.fragments.iter() {
            if fragment.deletion_file.is_some() || !fragment.overlays.is_empty() {
                return Err(invalid("Selected scalar count does not admit mutation/remap state"));
            }
            let physical_rows = fragment.physical_rows
                .ok_or_else(|| invalid("Selected scalar scope lacks exact physical rows"))? as u64;
            rows = rows.checked_add(physical_rows)
                .ok_or_else(|| invalid("Selected scalar scope row count exceeds its bound"))?;
            if rows > self.row_budget.min(MAX_COUNT_ROWS) {
                return Err(invalid("Selected scalar scope exceeds its decoded row budget"));
            }
            fragment_ids.push(u32::try_from(fragment.id)
                .map_err(|_| invalid("Selected scalar scope fragment id is out of range"))?);
            for file in fragment.files.iter() {
                let receipt = self.objects.file(&self.manifest, file)?;
                objects.insert(receipt.location().clone(), receipt);
            }
        }
        let coverage = segment.fragment_bitmap.as_ref()
            .ok_or_else(|| invalid("Selected scalar segment has unknown coverage"))?;
        if coverage.len() != fragment_ids.len() as u64
            || fragment_ids.iter().any(|id| !coverage.contains(*id))
        {
            return Err(invalid("Selected scalar segment does not cover the whole snapshot"));
        }

        let index_page = self.index_file_page(manifest_sha256, 0, 0, MAX_INDEX_FILE_PAGE).await?
            .ok_or_else(|| invalid("Selected scalar index file declarations are unavailable"))?;
        if index_page.next_offset.is_some() || index_page.files.is_empty() {
            return Err(invalid("Selected scalar count exceeds its bounded index file inventory"));
        }
        let index_paths = index_page.files.iter()
            .map(|receipt| receipt.location().clone()).collect::<Vec<_>>();
        for receipt in index_page.files {
            objects.insert(receipt.location().clone(), receipt.clone());
        }
        if objects.len() > MAX_PARTITION_REQUIREMENTS {
            return Err(invalid("Selected scalar count exceeds its exact receipt budget"));
        }
        self.manifest_object.verify().await?;
        let base = self.objects.root(None)?.clone();
        let location = ManifestLocation {
            version: self.manifest.version,
            path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()),
            naming_scheme: ManifestNamingScheme::V1,
            e_tag: None,
            identity: Some(self.membership.id().to_owned()),
            last_modified: None,
        };
        let resolver = Arc::new(crate::modern_managed_read::CatalogReadResolver::new(
            base.clone(), location,
        ));
        // The one bounded receipt inventory backs the entire SDK operation,
        // including index metadata, index payload and any exact data reads.
        let owner = Arc::new(ExactReadOnlyStore::with_inventory(objects, self.metadata_budget)?);
        let sdk = Arc::new(crate::storage_sdk::scoped_lance_store(owner.clone()));
        let session = Arc::new(Session::new(0, SDK_IO_BYTES as usize, Default::default()));
        let dataset = DatasetBuilder::load_by_uri(
            session,
            Some(self.manifest.clone()),
            Some(FileReaderOptions {
                read_chunk_size: SDK_IO_BYTES,
                batch_size_bytes: Some(SDK_IO_BYTES),
                ..Default::default()
            }),
            "pangrova-exact://selected/".to_owned(),
            Some(self.manifest.version),
            sdk,
            base,
            resolver,
            None,
            None,
        ).await?;
        if dataset.version_id() != self.manifest.version
            || dataset.manifest().tag != self.manifest.tag
        {
            return Err(invalid("SDK scalar count differs from the accepted snapshot"));
        }
        // The only predicate inputs are the accepted simple field name and
        // a typed i64 value; the native call never accepts arbitrary SQL.
        let filter = format!("\"{}\" = {value}", field.name);
        let count = dataset.count_indexed_rows(
            &segment.name, &filter, Some(&[segment.uuid]), Some(&fragment_ids),
        ).await?;
        let mut consumed = false;
        for path in &index_paths {
            consumed |= owner.read_selected_bytes(path)?;
        }
        if !consumed || count > rows {
            return Err(invalid("Selected scalar count did not complete its indexed read contract"));
        }
        Ok(count)
    }
}
