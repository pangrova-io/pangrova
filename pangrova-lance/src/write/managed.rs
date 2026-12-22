//! Publishing catalog commit handler and immutable accepted-manifest store on
//! the one modern SDK graph. The accepted membership remains the only source of
//! logical version identity, and this handler is the sole publication point.
use std::sync::Arc;

use async_trait::async_trait;
use futures::{stream, stream::BoxStream, StreamExt};
use lance::dataset::builder::DatasetBuilder;
use lance::Dataset;
use lance_core::{Error, Result};
use lance_io::object_store::{ObjectStore as LanceStore, ObjectStoreRegistry};
use lance_file::version::ConcreteFileVersion;
use lance_table::format::{DataStorageFormat, IndexMetadata, Manifest, Transaction};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
    PredecessorIdentity,
};
use object_store::{
    memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions,
};
use sha2::Digest;

use crate::canonical::pangrova::protocol::v2::AcceptedSourceSnapshotRef;
use crate::table::managed_reference::{validate, MAX_MANIFEST_BYTES};
use crate::ffi::dataset_writer::{object_path, sha256};
use crate::storage::execution_context::StorageContext;
use crate::{blob::contract, table::control_metadata, schema::physical_schema_identity};

const MAX_AGGREGATE_TRANSACTION_BYTES: usize = 256 * 1024 * 1024;

fn authority_error(message: &'static str) -> Error {
    Error::not_supported(message)
}

fn frozen_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "managed source",
        source: std::io::Error::other("Accepted source manifest is immutable").into(),
    }
}

fn naming_scheme(reference: &AcceptedSourceSnapshotRef) -> ManifestNamingScheme {
    if reference.naming_scheme == "V1" {
        ManifestNamingScheme::V1
    } else {
        ManifestNamingScheme::V2
    }
}

/// Object-safe deletion: the unversioned `delete` needs a sized receiver.
async fn delete_path(store: &dyn ObjectStore, path: &Path) -> object_store::Result<()> {
    let owned = path.clone();
    let mut deletions = store.delete_stream(stream::once(async move { Ok(owned) }).boxed());
    while let Some(deleted) = deletions.next().await {
        deleted?;
    }
    Ok(())
}

async fn verify_conditional_create(
    store: &LanceStore,
    base_path: &Path,
) -> std::result::Result<(), CommitError> {
    let probe_path = Path::from(format!(
        "{base_path}/_pangrova/prepared/.conditional-put-probe-{}",
        uuid::Uuid::new_v4()
    ));
    let first_payload = b"pangrova-cas-probe-first";
    let second_payload = b"pangrova-cas-probe-second";
    let verified = async {
        store
            .inner
            .put_opts(
                &probe_path,
                PutPayload::from(first_payload.as_slice()),
                PutOptions::from(PutMode::Create),
            )
            .await
            .map_err(|error| CommitError::OtherError(error.into()))?;
        match store
            .inner
            .put_opts(
                &probe_path,
                PutPayload::from(second_payload.as_slice()),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Err(object_store::Error::AlreadyExists { .. }) => {}
            Ok(_) => {
                return Err(CommitError::OtherError(
                    std::io::Error::other(
                        "S3 backend ignored conditional create; Lance commit is unsafe",
                    )
                    .into(),
                ))
            }
            Err(error) => return Err(CommitError::OtherError(error.into())),
        }
        let payload = control_metadata::read(
            store.inner.as_ref(),
            &probe_path,
            Some(first_payload.len()),
            first_payload.len(),
            None,
        )
        .await
        .map_err(|error| CommitError::OtherError(error.into()))?;
        if payload.as_slice() != first_payload {
            return Err(CommitError::OtherError(
                std::io::Error::other(
                    "S3 backend changed the object after rejecting conditional create",
                )
                .into(),
            ));
        }
        Ok(())
    }
    .await;
    let _ = delete_path(store.inner.as_ref(), &probe_path).await;
    verified
}

#[derive(Debug)]
pub(crate) struct CatalogCommitHandler {
    pub(crate) accepted: Option<AcceptedSourceSnapshotRef>,
    pub(crate) candidate: Option<(String, u64, String)>,
}

impl CatalogCommitHandler {
    fn location(&self, base: &Path, version: Option<u64>) -> Result<ManifestLocation> {
        let reference = self
            .accepted
            .as_ref()
            .filter(|reference| version.is_none_or(|value| reference.version == value))
            .ok_or_else(|| {
                Error::dataset_not_found(
                    base.to_string(),
                    std::io::Error::other("No accepted source membership for this exact version")
                        .into(),
                )
            })?;
        let path = object_path(base, &reference.manifest_relative_path)
            .map_err(|error| Error::invalid_input(error))?;
        Ok(ManifestLocation {
            version: reference.version,
            path,
            size: Some(reference.size_bytes),
            naming_scheme: naming_scheme(reference),
            e_tag: None,
            identity: Some(reference.membership_id.clone()),
            last_modified: None,
        })
    }

    fn identity(&self, version: Option<u64>) -> Option<PredecessorIdentity> {
        self.accepted
            .as_ref()
            .filter(|reference| version.is_none_or(|value| reference.version == value))
            .map(|reference| PredecessorIdentity {
                version: reference.version,
                identity: reference.membership_id.clone(),
            })
    }

    fn manifest_stream<'a>(
        &self,
        base: &Path,
        since: Option<u64>,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        match self.location(base, None) {
            Err(error) => stream::once(async move { Err(error) }).boxed(),
            Ok(location) if since.is_none_or(|version| location.version > version) => {
                stream::once(async move { Ok(location) }).boxed()
            }
            Ok(_) => stream::empty().boxed(),
        }
    }

    async fn publish(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        store: &LanceStore,
        writer: ManifestWriter,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        // The ordinary staged writer encodes every data file with the V2_0 grammar, so the
        // published manifest must declare that same format instead of the SDK default.
        manifest.data_storage_format = DataStorageFormat::new(ConcreteFileVersion::V2_0);
        let (relative, version, fingerprint) = self.candidate.as_ref().ok_or_else(|| {
            CommitError::OtherError(
                std::io::Error::other("Frozen accepted source resolver cannot publish manifests")
                    .into(),
            )
        })?;
        if fingerprint.len() != 64
            || !fingerprint
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || relative != &format!("_pangrova/prepared/{fingerprint}.manifest")
            || *version == 0
            || manifest.version != *version
            || manifest.tag.as_ref() != Some(fingerprint)
            || manifest.has_managed_blobs()
        {
            return Err(CommitError::CommitConflict);
        }
        let schema: arrow_schema::Schema = (&manifest.schema).into();
        contract::require_managed_dataset_schema(&schema)
            .map_err(|error| CommitError::OtherError(std::io::Error::other(error).into()))?;
        verify_conditional_create(store, base).await?;
        let final_path = object_path(base, relative)
            .map_err(|error| CommitError::OtherError(std::io::Error::other(error).into()))?;
        let temp_path = object_path(
            base,
            &format!(
                "_pangrova/prepared/.{}-{}.tmp",
                fingerprint,
                uuid::Uuid::new_v4()
            ),
        )
        .map_err(|error| CommitError::OtherError(std::io::Error::other(error).into()))?;
        let result = async {
            writer(store, manifest, indices, &temp_path, transaction)
                .await
                .map_err(|error| CommitError::OtherError(error.into()))?;
            let bytes = control_metadata::read(
                store.inner.as_ref(),
                &temp_path,
                None,
                MAX_MANIFEST_BYTES,
                None,
            )
            .await
            .map_err(|error| CommitError::OtherError(error.into()))?;
            let size = bytes.len() as u64;
            store
                .inner
                .put_opts(
                    &final_path,
                    PutPayload::from(bytes::Bytes::from(bytes)),
                    PutOptions::from(PutMode::Create),
                )
                .await
                .map_err(|error| match error {
                    object_store::Error::AlreadyExists { .. } => CommitError::CommitConflict,
                    other => CommitError::OtherError(other.into()),
                })?;
            Ok((final_path, size))
        }
        .await;
        let cleanup = delete_path(store.inner.as_ref(), &temp_path).await;
        match (result, cleanup) {
            (Ok((path, size)), Ok(_)) => Ok(ManifestLocation {
                version: *version,
                path,
                size: Some(size),
                naming_scheme: ManifestNamingScheme::V2,
                e_tag: None,
                identity: Some(fingerprint.clone()),
                last_modified: None,
            }),
            (Ok(_), Err(error)) => Err(CommitError::OtherError(error.into())),
            (Err(error), _) => Err(error),
        }
    }
}

#[async_trait]
impl CommitHandler for CatalogCommitHandler {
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
        Ok(self
            .location(base, Some(version))
            .is_ok_and(|location| location.naming_scheme == naming))
    }

    async fn is_manifest_path_authoritative(
        &self,
        base: &Path,
        version: u64,
        path: &Path,
        _: &dyn ObjectStore,
    ) -> Result<bool> {
        Ok(self
            .location(base, Some(version))
            .is_ok_and(|location| &location.path == path))
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        _: &Path,
        _: &'a LanceStore,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        stream::empty().boxed()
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
        _: &Path,
        _: &LanceStore,
    ) -> Result<Option<PredecessorIdentity>> {
        Ok(self.identity(None))
    }

    async fn resolve_identity(
        &self,
        _: &Path,
        _: &LanceStore,
        version: u64,
    ) -> Result<Option<PredecessorIdentity>> {
        Ok(self.identity(Some(version)))
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        store: &LanceStore,
        writer: ManifestWriter,
        _: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.publish(manifest, indices, base, store, writer, transaction)
            .await
    }

    async fn commit_after(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        store: &LanceStore,
        writer: ManifestWriter,
        _: ManifestNamingScheme,
        transaction: Option<Transaction>,
        predecessor: &PredecessorIdentity,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        if self.identity(Some(predecessor.version)).as_ref() != Some(predecessor) {
            return Err(CommitError::CommitConflict);
        }
        self.publish(manifest, indices, base, store, writer, transaction)
            .await
    }

    async fn forget_version(&self, _: &Path, _: u64, _: &str) -> Result<()> {
        Err(authority_error(
            "Managed source membership is removed only by metadata authority",
        ))
    }

    async fn delete(&self, _: &Path) -> Result<()> {
        Err(authority_error(
            "Managed source membership is removed only by metadata authority",
        ))
    }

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

/// The original joined read task owns both immutable objects until every
/// SDK reopen has completed. A live MemWAL remains external to these files.
pub(crate) struct PinnedBase {
    pub(crate) manifest: bytes::Bytes,
    pub(crate) data_path: Path,
    pub(crate) data_bytes: u64,
    pub(crate) data: Arc<dyn ObjectStore>,
}

/// Serves the verified manifest and, for a pinned base, only the original
/// data receipt below its data directory. SDK aggregate transactions become
/// exact immutable creates; the accepted manifest itself can never be rewritten.
#[derive(Debug)]
struct FrozenManifestStore {
    physical: Arc<dyn ObjectStore>,
    frozen: InMemory,
    data: Option<(Path, Arc<dyn ObjectStore>)>,
    path: Option<Path>,
    transactions: Path,
}

impl std::fmt::Display for FrozenManifestStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ManagedManifestStore")
    }
}

impl FrozenManifestStore {
    fn pinned_data(&self, path: &Path) -> Option<&Arc<dyn ObjectStore>> {
        self.data.as_ref().filter(|(root, _)| path.prefix_matches(root)).map(|(_, store)| store)
    }
    fn require_mutable(&self, path: &Path) -> object_store::Result<()> {
        if self.path.as_ref() == Some(path) || path.prefix_matches(&self.transactions)
            || self.pinned_data(path).is_some() {
            Err(frozen_error())
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl ObjectStore for FrozenManifestStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if path.prefix_matches(&self.transactions) {
            if payload.content_length() == 0
                || payload.content_length() > MAX_AGGREGATE_TRANSACTION_BYTES
            {
                return Err(object_store::Error::Generic {
                    store: "managed source",
                    source: std::io::Error::other(
                        "SDK aggregate transaction violates its immutable metadata bound",
                    )
                    .into(),
                });
            }
            // The SDK writes aggregate transactions with an unconditional put.
            // Turn that write into an exact immutable create without copying
            // the SDK serialization.
            match self
                .physical
                .put_opts(
                    path,
                    payload.clone(),
                    PutOptions {
                        mode: PutMode::Create,
                        ..options
                    },
                )
                .await
            {
                Ok(result) => Ok(result),
                Err(object_store::Error::AlreadyExists { .. }) => {
                    let metadata =
                        control_metadata::observe(self.physical.as_ref(), path, None).await?;
                    let actual = control_metadata::read_observed(
                        self.physical.as_ref(),
                        &metadata,
                        Some(payload.content_length()),
                        MAX_AGGREGATE_TRANSACTION_BYTES,
                    )
                    .await?;
                    let mut expected = sha2::Sha256::new();
                    for chunk in &payload {
                        Digest::update(&mut expected, chunk);
                    }
                    if actual.len() != payload.content_length()
                        || sha256(&actual) != expected.finalize().as_slice()
                    {
                        return Err(object_store::Error::Generic {
                            store: "managed source",
                            source: std::io::Error::other(
                                "Existing SDK aggregate transaction has different bytes",
                            )
                            .into(),
                        });
                    }
                    Ok(PutResult {
                        e_tag: metadata.e_tag.clone(),
                        version: metadata.version.clone(),
                        extensions: Default::default(),
                    })
                }
                Err(error) => Err(error),
            }
        } else {
            self.require_mutable(path)?;
            self.physical.put_opts(path, payload, options).await
        }
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.require_mutable(path)?;
        self.physical.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if self.path.as_ref() == Some(path) {
            self.frozen.get_opts(path, options).await
        } else if let Some(store) = self.pinned_data(path) {
            store.get_opts(path, options).await
        } else if path.prefix_matches(&self.transactions) {
            if self.data.is_some() { return Err(frozen_error()); }
            control_metadata::sdk_get(
                self.physical.as_ref(),
                path,
                options,
                MAX_AGGREGATE_TRANSACTION_BYTES,
            )
            .await
        } else {
            self.physical.get_opts(path, options).await
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let frozen_path = self.path.clone();
        let pinned = self.data.as_ref().map(|(root, _)| root.clone());
        let guarded = locations.map(move |location| match location {
            Ok(path) if frozen_path.as_ref() == Some(&path)
                || pinned.as_ref().is_some_and(|root| path.prefix_matches(root)) => Err(frozen_error()),
            other => other,
        });
        self.physical.delete_stream(guarded.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.physical.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        self.physical.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        if self.pinned_data(from).is_some() { return Err(frozen_error()); }
        self.require_mutable(to)?;
        self.physical.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        if self.pinned_data(from).is_some() { return Err(frozen_error()); }
        self.require_mutable(to)?;
        self.physical.rename_opts(from, to, options).await
    }
}

pub(crate) async fn open(
    storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef,
) -> std::result::Result<Dataset, String> {
    open_with_handler(
        storage,
        reference,
        Arc::new(CatalogCommitHandler {
            accepted: Some(reference.clone()),
            candidate: None,
        }),
    )
    .await
}

/// An uncommitted data write keeps the accepted manifest frozen and read-admitted while
/// new data objects go to the physical store. It can never publish a version: the
/// connector's prepared write owns the only commit.
#[allow(deprecated)]
pub(crate) async fn open_for_uncommitted_write(
    storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef,
) -> std::result::Result<Dataset, String> {
    open_for_pinned_write(storage, reference, None).await
}

pub(crate) async fn open_for_pinned_write(
    storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef,
    pinned: Option<&PinnedBase>,
) -> std::result::Result<Dataset, String> {
    open_admitted(storage, reference, pinned, |base, location| {
        Arc::new(RefusingCommitHandler { base, location })
    })
    .await
}

// SDK 15 offers no non-deprecated DatasetBuilder store injection; the frozen-manifest
// store plus its catalog commit handler remain the only way to bind this
// admitted manifest, so the deprecated builder injection is retained deliberately.
#[allow(deprecated)]
pub(crate) async fn open_with_handler(
    storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef,
    handler: Arc<dyn CommitHandler>,
) -> std::result::Result<Dataset, String> {
    open_admitted(storage, reference, None, |_base, _location| handler).await
}

#[allow(deprecated)]
async fn open_admitted<F>(
    storage: &StorageContext,
    reference: &AcceptedSourceSnapshotRef,
    pinned: Option<&PinnedBase>,
    handler_for: F,
) -> std::result::Result<Dataset, String>
where
    F: FnOnce(Path, ManifestLocation) -> Arc<dyn CommitHandler>,
{
    validate(reference, &reference.dataset_uri, reference.version)?;
    storage.require_binding(reference.catalog.as_ref().unwrap(), &reference.tenant_id)?;
    storage.require_uri(&reference.dataset_uri, None)?;
    storage.require_source_revision_scope(
        &reference.dataset_uri,
        &reference.exact_revision_scope_sha256,
    )?;
    let (store, base) = LanceStore::from_uri_and_params(
        Arc::new(ObjectStoreRegistry::default()),
        &reference.dataset_uri,
        &storage.static_params(),
    )
    .await
    .map_err(|error| error.to_string())?;
    let path = object_path(&base, &reference.manifest_relative_path)?;
    let bytes = match pinned {
        Some(source) if source.manifest.len() as u64 == reference.size_bytes => source.manifest.clone(),
        Some(_) => return Err("Pinned manifest length differs from its accepted membership".into()),
        None => control_metadata::read(store.inner.as_ref(), &path, Some(reference.size_bytes as usize),
            MAX_MANIFEST_BYTES, None).await.map_err(|error| error.to_string())?.into(),
    };
    let accepted_digest = reference
        .manifest_sha256
        .as_ref()
        .ok_or("Accepted source membership has no manifest digest")?
        .digest
        .clone();
    if sha256(&bytes) != accepted_digest {
        return Err("Accepted source manifest bytes differ from its frozen membership".into());
    }
    let manifest_path = path.clone();
    let frozen = InMemory::new();
    frozen
        .put(&path, PutPayload::from(bytes))
        .await
        .map_err(|error| error.to_string())?;
    let cache = Arc::new(FrozenManifestStore {
        physical: store.inner.clone(),
        frozen,
        data: pinned.map(|source| (base.clone().join("data"), source.data.clone())),
        path: Some(path),
        transactions: base.clone().join("_transactions"),
    });
    // This object-store location keeps the exact original base path and
    // explicitly uses the SDK object reader; it cannot take the local-file
    // fast path around the frozen bytes.
    let location = url::Url::parse(&format!("pangrova-managed:///{}", base))
        .map_err(|error| error.to_string())?;
    let manifest_location = ManifestLocation {
        version: reference.version,
        path: manifest_path,
        size: Some(reference.size_bytes),
        naming_scheme: if reference.naming_scheme == "V1" {
            ManifestNamingScheme::V1
        } else {
            ManifestNamingScheme::V2
        },
        e_tag: None,
        identity: Some(reference.membership_id.clone()),
        last_modified: None,
    };
    let handler = handler_for(base.clone(), manifest_location);
    let dataset = DatasetBuilder::from_uri(&reference.dataset_uri)
        .with_version(reference.version)
        // Lance derives MemWAL generation stores by dropping the injected base
        // store. Keep the same admitted endpoint and credentials on those opens.
        .with_store_params(storage.static_params())
        .with_object_store(cache, location, handler)
        .load()
        .await
        .map_err(|error| error.to_string())?;
    if dataset.version().version != reference.version
        || dataset.manifest().tag.as_ref() != Some(&reference.membership_id)
    {
        return Err("SDK manifest version or intent tag differs from accepted membership".into());
    }
    let schema: arrow_schema::Schema = dataset.schema().into();
    contract::require_managed_dataset_schema(&schema)?;
    let expected_schema = reference
        .physical_schema_sha256
        .as_ref()
        .ok_or("Accepted source membership has no physical schema digest")?
        .digest
        .clone();
    if physical_schema_identity::try_fingerprint(&schema)
        .map_err(|error| error.to_string())?
        .as_slice()
        != expected_schema
    {
        return Err("Accepted source physical schema differs from its frozen membership".into());
    }
    if let Some(source) = pinned {
        let manifest = dataset.manifest();
        let [fragment] = manifest.fragments.as_slice() else {
            return Err("Pinned base requires one original fragment".into());
        };
        if !manifest.base_paths.is_empty() || !fragment.overlays.is_empty()
            || fragment.deletion_file.is_some() || fragment.files.len() != 1
            || fragment.files[0].base_id.is_some()
            || fragment.files[0].file_size_bytes.get().map(|size| size.get()) != Some(source.data_bytes)
            || object_path(&base, &format!("data/{}", fragment.files[0].path))? != source.data_path {
            return Err("Pinned base disagrees with its sole original data receipt".into());
        }
    }
    Ok(dataset)
}

/// Resolves only the accepted manifest and refuses every publication, so an uncommitted
/// data write can never create a version.
struct RefusingCommitHandler {
    base: Path,
    location: ManifestLocation,
}

impl std::fmt::Debug for RefusingCommitHandler {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RefusingCommitHandler")
            .field("base", &self.base)
            .finish()
    }
}

impl RefusingCommitHandler {
    fn location(&self, base: &Path, version: u64) -> Result<ManifestLocation> {
        if base != &self.base || version != self.location.version {
            return Err(Error::invalid_input(
                "Uncommitted write does not match its accepted catalog manifest",
            ));
        }
        Ok(self.location.clone())
    }
}

#[async_trait]
impl CommitHandler for RefusingCommitHandler {
    async fn resolve_latest_location(&self, base: &Path, _: &LanceStore) -> Result<ManifestLocation> {
        self.location(base, self.location.version)
    }
    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        _: &dyn ObjectStore,
    ) -> Result<ManifestLocation> {
        self.location(base, version)
    }
    async fn version_exists(
        &self,
        base: &Path,
        version: u64,
        _: &dyn ObjectStore,
        _: ManifestNamingScheme,
    ) -> Result<bool> {
        Ok(base == &self.base && version == self.location.version)
    }
    fn list_detached_manifest_locations<'a>(
        &self,
        _: &Path,
        _: &'a LanceStore,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        stream::empty().boxed()
    }
    fn list_manifest_locations<'a>(
        &self,
        base: &Path,
        _: &'a LanceStore,
        _: bool,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        stream::iter([self.location(base, self.location.version)]).boxed()
    }
    fn list_manifest_locations_since<'a>(
        &self,
        base: &Path,
        _: &'a LanceStore,
        since: u64,
    ) -> BoxStream<'a, Result<ManifestLocation>> {
        if since >= self.location.version {
            stream::empty().boxed()
        } else {
            stream::iter([self.location(base, self.location.version)]).boxed()
        }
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
        Err(CommitError::OtherError(Error::invalid_input(
            "An uncommitted data write cannot publish",
        )))
    }
    async fn delete(&self, _: &Path) -> Result<()> {
        Err(Error::invalid_input("An uncommitted data write cannot delete"))
    }
}

/// Uses the same immutable physical-store adapter when preparing the first SDK version.
pub(crate) fn preparation_store(
    store: &LanceStore,
    base: &Path,
) -> std::result::Result<(Arc<dyn ObjectStore>, url::Url), String> {
    let cache = Arc::new(FrozenManifestStore {
        physical: store.inner.clone(),
        frozen: InMemory::new(),
        data: None,
        path: None,
        transactions: base.clone().join("_transactions"),
    });
    let location = url::Url::parse(&format!("pangrova-managed:///{}", base))
        .map_err(|error| error.to_string())?;
    Ok((cache, location))
}
