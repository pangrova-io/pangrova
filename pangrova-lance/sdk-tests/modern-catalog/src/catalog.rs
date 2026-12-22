//! Modern official Lance catalog resolver qualification. A frozen accepted
//! membership remains the only source of logical version identity. Neither
//! object listing nor the SDK's _versions convention is catalog authority.
use std::sync::Arc;

use async_trait::async_trait;
use futures::{stream, stream::BoxStream, FutureExt, StreamExt};
use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::format::{IndexMetadata, Manifest, Transaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
    PredecessorIdentity,
};
use object_store::{
    memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};
use sha2::{Digest, Sha256};

const MAX_MANIFEST_BYTES: usize = 256 * 1024 * 1024;
const LEGACY_FLAGS: u64 = lance_table::feature_flags::FLAG_USE_V2_FORMAT_DEPRECATED
    | lance_table::feature_flags::FLAG_TABLE_CONFIG;

fn authority_error() -> Error {
    Error::not_supported("Accepted catalog resolver cannot publish, forget, or delete manifests")
}

fn frozen_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "frozen accepted manifest",
        source: std::io::Error::other("Operation is outside the immutable accepted manifest")
            .into(),
    }
}

/// A typed, already catalog-authorized membership. Production conversion must
/// use the canonical Pangrova reference and its tenant/incarnation validation,
/// not infer acceptance from the presence of files.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AcceptedManifest {
    base: Path,
    version: u64,
    membership_id: String,
    size: usize,
    digest: [u8; 32],
    schema_digest: [u8; 32],
    storage_version: Option<String>,
    naming: ManifestNamingScheme,
}

impl AcceptedManifest {
    fn validate(&self) -> Result<()> {
        if self.base.as_ref().is_empty()
            || self.version == 0
            || lance_table::format::is_detached_version(self.version)
            || self.size == 0
            || self.size > MAX_MANIFEST_BYTES
            || self.membership_id.len() != 64
            || !self
                .membership_id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::invalid_input("Invalid accepted catalog membership"));
        }
        Ok(())
    }

    fn manifest_path(&self) -> Path {
        self.base
            .clone()
            .join("_pangrova")
            .join("prepared")
            .join(format!("{}.manifest", self.membership_id))
    }

    fn location(&self) -> ManifestLocation {
        ManifestLocation {
            version: self.version,
            path: self.manifest_path(),
            size: Some(self.size as u64),
            naming_scheme: self.naming,
            // A provider ETag is not the catalog identity; after freezing, the
            // memory store naturally has a different ETag from the provider.
            e_tag: None,
            identity: Some(self.membership_id.clone()),
            // The accepted catalog receipt does not claim a provider write
            // timestamp; never substitute the manifest's logical commit time.
            last_modified: None,
        }
    }

    fn identity(&self) -> PredecessorIdentity {
        PredecessorIdentity {
            version: self.version,
            identity: self.membership_id.clone(),
        }
    }
}

#[derive(Debug)]
struct AcceptedCatalogResolver {
    accepted: AcceptedManifest,
}

impl AcceptedCatalogResolver {
    fn new(accepted: AcceptedManifest) -> Result<Self> {
        accepted.validate()?;
        Ok(Self { accepted })
    }

    fn require_base(&self, base: &Path) -> Result<()> {
        if base != &self.accepted.base {
            return Err(Error::invalid_input(
                "Catalog resolver is scoped to one accepted root",
            ));
        }
        Ok(())
    }

    fn location(&self, base: &Path, version: Option<u64>) -> Result<ManifestLocation> {
        self.require_base(base)?;
        if version.is_some_and(|v| v != self.accepted.version) {
            return Err(Error::dataset_not_found(
                base.to_string(),
                std::io::Error::other("No accepted membership for the requested version").into(),
            ));
        }
        Ok(self.accepted.location())
    }

    fn manifest_stream<'a>(
        &self,
        base: &Path,
        since: Option<u64>,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        match self.require_base(base) {
            Err(error) => stream::once(async move { Err(error) }).boxed(),
            Ok(()) if since.is_none_or(|version| self.accepted.version > version) => {
                let location = self.accepted.location();
                stream::once(async move { Ok(location) }).boxed()
            }
            Ok(()) => stream::empty().boxed(),
        }
    }
}

#[async_trait]
impl CommitHandler for AcceptedCatalogResolver {
    async fn resolve_latest_location(
        &self,
        base: &Path,
        _: &LanceStore,
    ) -> Result<ManifestLocation> {
        self.location(base, None)
    }
    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        _: &dyn ObjectStore,
    ) -> Result<ManifestLocation> {
        self.location(base, Some(version))
    }
    async fn version_exists(
        &self,
        base: &Path,
        version: u64,
        _: &dyn ObjectStore,
        naming: ManifestNamingScheme,
    ) -> Result<bool> {
        self.require_base(base)?;
        Ok(version == self.accepted.version && naming == self.accepted.naming)
    }
    async fn is_manifest_path_authoritative(
        &self,
        base: &Path,
        version: u64,
        path: &Path,
        _: &dyn ObjectStore,
    ) -> Result<bool> {
        self.require_base(base)?;
        Ok(version == self.accepted.version && path == &self.accepted.manifest_path())
    }
    fn list_detached_manifest_locations<'a>(
        &self,
        base: &Path,
        _: &'a LanceStore,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        match self.require_base(base) {
            Ok(()) => stream::empty().boxed(),
            Err(error) => stream::once(async move { Err(error) }).boxed(),
        }
    }
    fn list_manifest_locations<'a>(
        &self,
        base: &Path,
        _: &'a LanceStore,
        _: bool,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        self.manifest_stream(base, None)
    }
    fn list_manifest_locations_since<'a>(
        &self,
        base: &Path,
        _: &'a LanceStore,
        since: u64,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        self.manifest_stream(base, Some(since))
    }
    async fn resolve_latest_identity(
        &self,
        base: &Path,
        _: &LanceStore,
    ) -> Result<Option<PredecessorIdentity>> {
        self.require_base(base)?;
        Ok(Some(self.accepted.identity()))
    }
    async fn resolve_identity(
        &self,
        base: &Path,
        _: &LanceStore,
        version: u64,
    ) -> Result<Option<PredecessorIdentity>> {
        self.require_base(base)?;
        Ok((version == self.accepted.version).then(|| self.accepted.identity()))
    }
    async fn commit(
        &self,
        _: &mut Manifest,
        _: Option<Vec<IndexMetadata>>,
        _: &Path,
        _: &LanceStore,
        _: ManifestWriter,
        _: ManifestNamingScheme,
        _: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        Err(CommitError::OtherError(authority_error()))
    }
    async fn commit_after(
        &self,
        _: &mut Manifest,
        _: Option<Vec<IndexMetadata>>,
        _: &Path,
        _: &LanceStore,
        _: ManifestWriter,
        _: ManifestNamingScheme,
        _: Option<Transaction>,
        _: &PredecessorIdentity,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        Err(CommitError::OtherError(authority_error()))
    }
    async fn forget_version(&self, _: &Path, _: u64, _: &str) -> Result<()> {
        Err(authority_error())
    }
    async fn delete(&self, _: &Path) -> Result<()> {
        Err(authority_error())
    }
    // Stay conservative: one accepted reference cannot prove global
    // nonexistence, successful predecessor CAS or permission to auto-clean.
    fn is_version_not_found_definitive(&self) -> bool {
        false
    }
    fn supports_predecessor_condition(&self) -> bool {
        false
    }
    fn propagate_commit_error_after_success(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct FrozenManifestStore {
    reference: AcceptedManifest,
    path: Path,
    bytes: InMemory,
}

impl std::fmt::Display for FrozenManifestStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FrozenAcceptedManifestStore")
    }
}

#[async_trait]
impl ObjectStore for FrozenManifestStore {
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(frozen_error())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(frozen_error())
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if path != &self.path || options.version.is_some() {
            return Err(frozen_error());
        }
        crate::table::control_metadata::sdk_get(&self.bytes, path, options, MAX_MANIFEST_BYTES).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations
            .map(|location| location.and_then(|_| Err(frozen_error())))
            .boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::once(async { Err(frozen_error()) }).boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(frozen_error())
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(frozen_error())
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> object_store::Result<()> {
        Err(frozen_error())
    }
}

/// Verify the actual accepted bytes before an SDK can parse them. The SDK's
/// footer decoder assumes these positions are within the file; do not expose
/// a malformed accepted payload to unchecked arithmetic.
fn validate_manifest_extent(bytes: &[u8]) -> Result<()> {
    if bytes.len() < 20 || !bytes.ends_with(lance_table::format::MAGIC) {
        return Err(Error::invalid_input("Invalid accepted manifest footer"));
    }
    let footer = bytes.len() - 16;
    let position = i64::from_le_bytes(bytes[footer..footer + 8].try_into().unwrap());
    let position = usize::try_from(position)
        .map_err(|_| Error::invalid_input("Negative accepted manifest position"))?;
    if position > footer - 4 {
        return Err(Error::invalid_input(
            "Accepted manifest position exceeds its envelope",
        ));
    }
    let length = u32::from_le_bytes(bytes[position..position + 4].try_into().unwrap()) as usize;
    if length != footer - position - 4 {
        return Err(Error::invalid_input(
            "Accepted manifest body length differs from its envelope",
        ));
    }
    Ok(())
}

async fn freeze(
    physical: &dyn ObjectStore,
    reference: &AcceptedManifest,
) -> Result<FrozenManifestStore> {
    reference.validate()?;
    let path = reference.manifest_path();
    let bytes = crate::table::control_metadata::read(
        physical,
        &path,
        Some(reference.size),
        MAX_MANIFEST_BYTES,
        reference.storage_version.as_deref(),
    )
    .await?;
    if <[u8; 32]>::from(Sha256::digest(&bytes)) != reference.digest {
        return Err(Error::invalid_input(
            "Physical manifest bytes differ from accepted membership",
        ));
    }
    validate_manifest_extent(&bytes)?;
    let frozen = InMemory::new();
    frozen
        .put_opts(&path, bytes.into(), PutOptions::from(PutMode::Create))
        .await?;
    Ok(FrozenManifestStore {
        reference: reference.clone(),
        path,
        bytes: frozen,
    })
}

/// A feature flag is not positive proof of the absence of newer object
/// classes: inspect the actual fragment references independently.
fn require_legacy_fragments(manifest: &Manifest) -> Result<()> {
    use lance_file::version::ConcreteFileVersion;
    for fragment in manifest.fragments.iter() {
        if fragment.deletion_file.is_some()
            || fragment.row_id_meta.is_some()
            || fragment.created_at_version_meta.is_some()
            || fragment.last_updated_at_version_meta.is_some()
            || !fragment.overlays.is_empty()
        {
            return Err(Error::invalid_input(
                "Accepted legacy manifest has unqualified fragment references",
            ));
        }
        for file in &fragment.files {
            if file.base_id.is_some()
                || !matches!(
                    file.file_version()?,
                    ConcreteFileVersion::V1 | ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1
                )
            {
                return Err(Error::invalid_input(
                    "Accepted legacy manifest has unqualified data-file format or base",
                ));
            }
        }
    }
    Ok(())
}

/// Actual modern SDK manifest parser over the frozen authority. This
/// qualification only admits the existing legacy-compatible shape; it is not
/// authorization for modern fields, row mutation, data IO or reclamation.
async fn read_accepted_manifest(
    frozen: FrozenManifestStore,
    resolver: &AcceptedCatalogResolver,
) -> Result<Manifest> {
    if frozen.reference != resolver.accepted {
        return Err(Error::invalid_input(
            "Frozen bytes and catalog resolver identify different memberships",
        ));
    }
    // The official reader wraps only the already-frozen accepted manifest.
    // No provider client is constructed in this format layer.
    let sdk = crate::storage::sdk::scoped_lance_store(Arc::new(frozen));
    let location = resolver
        .resolve_latest_location(&resolver.accepted.base, &sdk)
        .await?;
    let manifest = std::panic::AssertUnwindSafe(lance_table::io::manifest::read_manifest(
        &sdk,
        &location.path,
        location.size,
    ))
    .catch_unwind()
    .await
    .map_err(|_| Error::invalid_input("SDK rejected invalid accepted manifest structure"))??;
    if manifest.version != resolver.accepted.version
        || manifest.tag.as_deref() != Some(resolver.accepted.membership_id.as_str())
        || manifest.branch.is_some()
        || manifest.index_section.is_some()
        || manifest.transaction_section.is_some()
        || manifest.max_allocated_field_id.is_some()
        || manifest.next_row_id != 0
        || manifest.data_storage_format.file_format != "lance"
        || !manifest.base_paths.is_empty()
        || manifest.reader_feature_flags & !LEGACY_FLAGS != 0
        || manifest.writer_feature_flags & !LEGACY_FLAGS != 0
        || !matches!(
            manifest.data_storage_format.version,
            lance_file::version::ConcreteFileVersion::V1
                | lance_file::version::ConcreteFileVersion::V2_0
                | lance_file::version::ConcreteFileVersion::V2_1
        )
    {
        return Err(Error::invalid_input(
            "Manifest does not match the legacy accepted catalog shape",
        ));
    }
    require_legacy_fragments(&manifest)?;
    let schema: arrow_schema::Schema = (&manifest.schema).into();
    crate::blob::contract::require_managed_dataset_schema(&schema).map_err(Error::invalid_input)?;
    let c_schema = arrow_schema::ffi::FFI_ArrowSchema::try_from(&schema)?;
    let legacy = unsafe {
        crate::schema::physical_schema_identity::import_c_schema(std::ptr::from_ref(&c_schema).cast())
    }
    .map_err(|error| Error::invalid_input(error.to_string()))?;
    if crate::schema::physical_schema_identity::try_fingerprint(&legacy)
        .map_err(|error| Error::invalid_input(error.to_string()))?
        != resolver.accepted.schema_digest
    {
        return Err(Error::invalid_input(
            "Manifest schema differs from the durable legacy fence",
        ));
    }
    Ok(manifest)
}

#[cfg(test)]
#[path = "catalog/tests.rs"]
mod tests;
