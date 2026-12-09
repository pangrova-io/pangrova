//! The existing ordinary catalog-pinned Dataset reader, ported to the official
//! full Lance15 Dataset API. The original managed authority supplies manifest
//! path/size/byte digest and schema. Retained exact member reads remain a
//! separately admitted path and never discover a new revision here.
use std::{fmt, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use futures::{stream::{self, BoxStream}, StreamExt};
use lance::{dataset::builder::DatasetBuilder, session::Session, Dataset};
use lance_core::{Error, Result};
use lance_file::{reader::FileReaderOptions, version::ConcreteFileVersion};
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::{
    format::{Fragment, IndexMetadata, Manifest, Transaction},
    io::{
        commit::{CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter},
        manifest::read_manifest,
    },
};
use object_store::{
    memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use sha2::{Digest, Sha256};

use crate::{
    canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, ScanPartitionDetail},
    managed_reference::{validate, MAX_MANIFEST_BYTES},
    physical_file::legacy_digest,
    storage::StorageContext,
};

const IO_BUDGET: u64 = 8 * 1024 * 1024;
const TRANSACTION_BOUND: usize = 256 * 1024 * 1024;

/// The accepted membership is the only manifest location for this reader.
/// No SDK latest-version discovery/list-based fallback is involved.
#[derive(Debug)]
pub(crate) struct CatalogReadResolver {
    base: Path,
    location: ManifestLocation,
}

impl CatalogReadResolver {
    pub(crate) fn new(base: Path, location: ManifestLocation) -> Self {
        Self { base, location }
    }

    fn location(&self, base: &Path, version: u64) -> Result<ManifestLocation> {
        if base != &self.base || version != self.location.version {
            return Err(Error::invalid_input("Read does not match its accepted catalog manifest"));
        }
        Ok(self.location.clone())
    }
}

#[async_trait]
impl CommitHandler for CatalogReadResolver {
    async fn resolve_latest_location(&self, base: &Path, _: &LanceStore) -> Result<ManifestLocation> {
        self.location(base, self.location.version)
    }
    async fn resolve_version_location(&self, base: &Path, version: u64,
            _: &dyn ObjectStore) -> Result<ManifestLocation> {
        self.location(base, version)
    }
    async fn version_exists(&self, base: &Path, version: u64, _: &dyn ObjectStore,
            _: ManifestNamingScheme) -> Result<bool> {
        Ok(base == &self.base && version == self.location.version)
    }
    fn list_detached_manifest_locations<'a>(&self, _: &Path, _: &'a LanceStore)
            -> BoxStream<'a, Result<ManifestLocation>> {
        stream::empty().boxed()
    }
    fn list_manifest_locations<'a>(&self, base: &Path, _: &'a LanceStore, _: bool)
            -> BoxStream<'a, Result<ManifestLocation>> {
        stream::iter([self.location(base, self.location.version)]).boxed()
    }
    fn list_manifest_locations_since<'a>(&self, base: &Path, _: &'a LanceStore, since: u64)
            -> BoxStream<'a, Result<ManifestLocation>> {
        if since >= self.location.version { stream::empty().boxed() }
        else { stream::iter([self.location(base, self.location.version)]).boxed() }
    }
    async fn commit(&self, _: &mut Manifest, _: Option<Vec<IndexMetadata>>, _: &Path,
            _: &LanceStore, _: ManifestWriter, _: ManifestNamingScheme, _: Option<Transaction>)
            -> std::result::Result<ManifestLocation, CommitError> {
        Err(CommitError::OtherError(Error::invalid_input("Accepted read resolver cannot publish")))
    }
    async fn delete(&self, _: &Path) -> Result<()> {
        Err(Error::invalid_input("Accepted read resolver cannot delete"))
    }
}

fn denied(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "ordinary catalog Dataset",
        source: std::io::Error::other(message).into(),
    }
}

/// Same existing immutable manifest read authority, represented using the
/// modern official ObjectStore trait. The SDK gets the exact verified bytes
/// (including dictionary metadata); it cannot reopen a local path around them.
#[derive(Debug)]
struct FrozenManifestStore {
    physical: Arc<dyn ObjectStore>,
    frozen: InMemory,
    manifest: Path,
    root: Path,
    transactions: Path,
}

impl fmt::Display for FrozenManifestStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OrdinaryFrozenManifestStore")
    }
}

#[async_trait]
impl ObjectStore for FrozenManifestStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if !path.prefix_matches(&self.root) || path == &self.root {
            return Err(denied("Dataset read exceeds its original root"));
        }
        if path == &self.manifest {
            self.frozen.get_opts(path, options).await
        } else if path.prefix_matches(&self.transactions) {
            crate::control_metadata::sdk_get(self.physical.as_ref(), path, options, TRANSACTION_BOUND).await
        } else {
            self.physical.get_opts(path, options).await
        }
    }
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> object_store::Result<PutResult> {
        Err(denied("Ordinary accepted Dataset reader cannot publish"))
    }
    async fn put_multipart_opts(&self, _: &Path, _: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(denied("Ordinary accepted Dataset reader cannot publish"))
    }
    fn delete_stream(&self, paths: BoxStream<'static, object_store::Result<Path>>)
            -> BoxStream<'static, object_store::Result<Path>> {
        paths.map(|entry| entry.and_then(|_| Err(denied("Ordinary accepted Dataset reader cannot delete")))).boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if prefix.is_some_and(|prefix| prefix.prefix_matches(&self.root)) {
            self.physical.list(prefix)
        } else {
            stream::once(async { Err(denied("Dataset listing requires its original root")) }).boxed()
        }
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(denied("Ordinary accepted Dataset reader has no directory discovery route"))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(denied("Ordinary accepted Dataset reader cannot copy"))
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> object_store::Result<()> {
        Err(denied("Ordinary accepted Dataset reader cannot rename"))
    }
}

pub(crate) async fn open(storage: &StorageContext, reference: &AcceptedSourceSnapshotRef)
        -> std::result::Result<Dataset, String> {
    validate(reference, &reference.dataset_uri, reference.version)?;
    storage.require_binding(reference.catalog.as_ref().unwrap(), &reference.tenant_id)?;
    // Ordinary accepted identity has immutable object paths, not the exact
    // retained provider generations. The retained route must keep using its
    // actual selected-members receipt and joined original task authority.
    if !reference.exact_revision_scope_sha256.is_empty() {
        return Err("Retained Dataset requires its original exact read owner".into());
    }
    let (physical, base) = storage.ordinary_object_store(&reference.dataset_uri).await?;
    let relative = Path::parse(&reference.manifest_relative_path).map_err(|e| e.to_string())?;
    let path = Path::from_iter(base.parts().chain(relative.parts()));
    let bytes = crate::control_metadata::read(physical.as_ref(), &path,
        Some(reference.size_bytes as usize), MAX_MANIFEST_BYTES, None).await.map_err(|e| e.to_string())?;
    if Sha256::digest(&bytes).as_slice() != reference.manifest_sha256.as_ref().unwrap().digest {
        return Err("Accepted source manifest differs from its frozen byte digest".into());
    }
    let frozen = InMemory::new();
    frozen.put(&path, bytes.into()).await.map_err(|e| e.to_string())?;
    let owner = Arc::new(FrozenManifestStore {
        physical, frozen, manifest: path.clone(), root: base.clone(), transactions: base.clone().join("_transactions"),
    });
    let sdk = Arc::new(crate::storage_sdk::scoped_lance_store(owner));
    // Decode the genuine SDK manifest once before Dataset opens any base.
    let manifest = read_manifest(&sdk, &path, Some(reference.size_bytes)).await.map_err(|e| e.to_string())?;
    let schema: Schema = (&manifest.schema).into();
    crate::blob_contract::require_managed_dataset_schema(&schema)?;
    if !manifest.base_paths.is_empty() {
        return Err(format!(
            "Ordinary SDK manifest differs from its accepted historical membership: {} base paths are present",
            manifest.base_paths.len()
        ));
    }
    if manifest.version != reference.version {
        return Err(format!(
            "Ordinary SDK manifest differs from its accepted historical membership: version {} is not the accepted {}",
            manifest.version, reference.version
        ));
    }
    if manifest.tag.as_ref() != Some(&reference.membership_id) {
        return Err(format!(
            "Ordinary SDK manifest differs from its accepted historical membership: tag {:?} is not the accepted membership {}",
            manifest.tag, reference.membership_id
        ));
    }
    let file_format = manifest.data_storage_format.lance_file_format();
    if !matches!(
        file_format,
        ConcreteFileVersion::V1 | ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1
    ) {
        let admitted = match file_format {
            ConcreteFileVersion::V1 => "V1",
            ConcreteFileVersion::V2_0 => "V2_0",
            ConcreteFileVersion::V2_1 => "V2_1",
            _ => "outside the admitted V1/V2_0/V2_1 grammar",
        };
        return Err(format!(
            "Ordinary SDK manifest differs from its accepted historical membership: file format is {admitted}"
        ));
    }
    let actual_schema = legacy_digest(&schema).map_err(|e| e.to_string())?;
    let accepted_schema = reference
        .physical_schema_sha256
        .as_ref()
        .ok_or("Accepted source membership has no physical schema digest")?
        .digest
        .as_slice();
    if actual_schema.as_slice() != accepted_schema {
        let to_hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        return Err(format!(
            "Ordinary SDK manifest differs from its accepted historical membership: legacy schema fence {} is not the accepted {}",
            to_hex(&actual_schema), to_hex(accepted_schema)
        ));
    }
    let handler = Arc::new(CatalogReadResolver { base: base.clone(), location: ManifestLocation {
        version: reference.version, path, size: Some(reference.size_bytes),
        naming_scheme: if reference.naming_scheme == "V1" { ManifestNamingScheme::V1 } else { ManifestNamingScheme::V2 },
        e_tag: None, identity: Some(reference.membership_id.clone()), last_modified: None,
    }});
    let session = Arc::new(Session::new(0, 64 * 1024 * 1024, Default::default()));
    let dataset = DatasetBuilder::load_by_uri(session, Some(manifest),
        Some(FileReaderOptions { read_chunk_size: IO_BUDGET, batch_size_bytes: Some(IO_BUDGET), ..Default::default() }),
        reference.dataset_uri.clone(), Some(reference.version), sdk, base, handler, None, None)
        .await.map_err(|e| e.to_string())?;
    if dataset.version_id() != reference.version || dataset.manifest().tag.as_ref() != Some(&reference.membership_id) {
        return Err("SDK Dataset differs from its accepted manifest".into());
    }
    Ok(dataset)
}

pub(crate) fn select(storage: &StorageContext, uri: &str, version: u64, dataset: &Dataset,
        detail: &ScanPartitionDetail) -> std::result::Result<Fragment, String> {
    if detail.exact_read_receipts.is_some() {
        return Err("Retained Dataset uses its original exact read owner".into());
    }
    let source = detail.accepted_snapshot.as_ref().ok_or("Dataset lacks accepted membership")?;
    validate(source, uri, version)?;
    storage.require_binding(source.catalog.as_ref().unwrap(), &source.tenant_id)?;
    if dataset.version_id() != version || dataset.manifest().tag.as_ref() != Some(&source.membership_id)
            || detail.manifest_sha256 != source.manifest_sha256
            || detail.physical_schema_sha256 != source.physical_schema_sha256 {
        return Err("Dataset partition differs from its accepted membership".into());
    }
    let fragments = dataset.fragments();
    crate::fragment_page::require_ordered_fragments(fragments)?;
    let index = fragments.binary_search_by_key(&detail.partition_id, |fragment| fragment.id)
        .map_err(|_| "Dataset partition is absent from its accepted manifest")?;
    let fragment = &fragments[index];
    if fragment.physical_rows.map(|rows| rows as u64) != Some(detail.physical_rows) {
        return Err("Dataset partition differs from its accepted physical rows".into());
    }
    Ok(fragment.clone())
}

pub(crate) async fn start(dataset: &Dataset, fragment: &Fragment, columns: Option<&[String]>)
        -> std::result::Result<BoxStream<'static, Result<RecordBatch>>, String> {
    let mut scanner = dataset.scan();
    scanner.with_fragments(vec![fragment.clone()]);
    if crate::scan_identity::requested(columns) {
        let schema: Schema = dataset.schema().into();
        if schema.index_of(crate::scan_identity::POSITION).is_ok() || schema.index_of(lance_core::ROW_ADDR).is_ok() {
            return Err("Dataset schema collides with reserved physical identity metadata".into());
        }
        scanner.with_row_address().scan_in_order(true).use_scalar_index(false);
    }
    let accepted = dataset.schema();
    if let Some(columns) = columns {
        // The C ABI accepts exact top-level column names, not Lance expression
        // paths. Select the original field tree in requested order and let the
        // official SDK resolve its field IDs against the accepted Dataset.
        let fields = columns.iter()
            .filter(|column| column.as_str() != crate::scan_identity::POSITION)
            .map(|column| accepted.fields.iter().find(|field| field.name.as_str() == column.as_str())
                .cloned().ok_or("Projected field is absent from the accepted Dataset schema"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if fields.is_empty() {
            scanner.empty_project().map_err(|e| e.to_string())?;
        } else {
            let projection = lance_core::datatypes::Schema {
                fields,
                metadata: accepted.metadata.clone(),
            };
            scanner.project_with_schema(&projection).map_err(|e| e.to_string())?;
        }
    } else {
        // Even a full scan should use the actual accepted schema; an implicit
        // name-path projection can misinterpret literal field punctuation.
        scanner.project_with_schema(accepted).map_err(|e| e.to_string())?;
    }
    scanner.batch_size(8192).batch_size_bytes(IO_BUDGET).io_buffer_size(IO_BUDGET)
        .batch_readahead(1).fragment_readahead(1);
    scanner.try_into_stream().await.map(|stream| stream.boxed()).map_err(|e| e.to_string())
}

/// Original metadata-only bounded page C owner on the same ordinary Dataset
/// graph. No separate provider resolution or public retained dispatch.
#[no_mangle]
pub unsafe extern "C" fn lance_ffi_scan_partitions(
    storage: *const crate::modern_storage_ffi::LanceCStorage,
    request: *const u8, request_len: usize,
    out_page: *mut crate::modern_storage_ffi::LanceCBuffer,
) -> i32 {
    crate::modern_read_ffi::ffi(-1, || {
        let storage = unsafe { storage.as_ref() }.ok_or("Dataset enumeration requires storage authority")?;
        if request.is_null() || request_len == 0 || request_len > 64 * 1024 || out_page.is_null() {
            return Err("Dataset partition enumeration requires bounded request and output".into());
        }
        let context = storage.context();
        let bytes = unsafe { std::slice::from_raw_parts(request, request_len) };
        let page = context.runtime().block_on(crate::scan::enumerate(context, bytes))?;
        unsafe { std::ptr::write(out_page, crate::modern_storage_ffi::into_c_buffer(page)); }
        Ok(0)
    })
}

#[cfg(all(test, feature = "physical-fixtures"))]
#[path = "../sdk-tests/modern-catalog/src/modern_managed_read_tests.rs"]
mod tests;
