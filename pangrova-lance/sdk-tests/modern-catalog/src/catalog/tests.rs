use super::*;
use arrow_schema::{DataType, Field, Schema};
use lance_file::version::ConcreteFileVersion;
use lance_table::format::DataStorageFormat;
use lance_table::io::commit::write_manifest_file_to_path;
use object_store::ObjectStoreExt;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn membership() -> AcceptedManifest {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let c_schema = arrow_schema::ffi::FFI_ArrowSchema::try_from(&schema).unwrap();
    let legacy = unsafe {
        crate::schema::physical_schema_identity::import_c_schema(std::ptr::from_ref(&c_schema).cast())
    }
    .unwrap();
    AcceptedManifest {
        base: Path::from("tenant/table"),
        version: 7,
        membership_id: "a".repeat(64),
        size: 1,
        digest: [0; 32],
        schema_digest: crate::schema::physical_schema_identity::fingerprint(&legacy),
        storage_version: None,
        naming: ManifestNamingScheme::V2,
    }
}

fn manifest(reference: &AcceptedManifest) -> Manifest {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let schema = lance_core::datatypes::Schema::try_from(&schema).unwrap();
    let mut manifest = Manifest::new(
        schema,
        Arc::new(vec![]),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        Default::default(),
    );
    manifest.version = reference.version;
    manifest.tag = Some(reference.membership_id.clone());
    manifest
}

async fn fixture() -> (LanceStore, AcceptedManifest, Manifest) {
    let sdk = LanceStore::memory();
    let mut reference = membership();
    let mut manifest = manifest(&reference);
    write_manifest_file_to_path(&sdk, &mut manifest, None, &reference.manifest_path(), None)
        .await
        .unwrap();
    let bytes = sdk
        .inner
        .get(&reference.manifest_path())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    reference.size = bytes.len();
    reference.digest = Sha256::digest(&bytes).into();
    (sdk, reference, manifest)
}

#[test]
fn catalog_resolver_never_discovers_a_physical_newer_or_detached_manifest() {
    runtime().block_on(async {
        let (sdk, reference, mut manifest) = fixture().await;
        let base = &reference.base;
        let handler = AcceptedCatalogResolver::new(reference.clone()).unwrap();
        let future = reference.naming.manifest_path(base, reference.version + 1);
        sdk.inner
            .put(&future, "unaccepted newer object".into())
            .await
            .unwrap();
        let location = handler.resolve_latest_location(base, &sdk).await.unwrap();
        assert_eq!(location.path, reference.manifest_path());
        assert!(location.last_modified.is_none());
        assert!(handler
            .is_manifest_path_authoritative(
                base,
                reference.version,
                &location.path,
                sdk.inner.as_ref()
            )
            .await
            .unwrap());
        assert!(!handler
            .is_manifest_path_authoritative(
                base,
                reference.version + 1,
                &future,
                sdk.inner.as_ref()
            )
            .await
            .unwrap());
        assert_eq!(
            location.identity.as_deref(),
            Some(reference.membership_id.as_str())
        );
        assert_eq!(location.size, Some(reference.size as u64));
        assert!(location.e_tag.is_none());
        assert_eq!(
            handler
                .resolve_identity(base, &sdk, reference.version)
                .await
                .unwrap(),
            Some(reference.identity())
        );
        assert!(handler
            .resolve_version_location(base, reference.version + 1, sdk.inner.as_ref())
            .await
            .is_err());
        assert!(!handler
            .version_exists(
                base,
                reference.version + 1,
                sdk.inner.as_ref(),
                reference.naming
            )
            .await
            .unwrap());
        assert!(!handler
            .version_exists(
                base,
                reference.version,
                sdk.inner.as_ref(),
                ManifestNamingScheme::V1
            )
            .await
            .unwrap());
        assert!(handler
            .version_exists(
                base,
                reference.version,
                sdk.inner.as_ref(),
                reference.naming
            )
            .await
            .unwrap());
        assert!(handler
            .list_detached_manifest_locations(base, &sdk)
            .next()
            .await
            .is_none());
        assert!(handler
            .list_manifest_locations_since(base, &sdk, reference.version)
            .next()
            .await
            .is_none());
        let listed = handler
            .list_manifest_locations_since(base, &sdk, reference.version - 1)
            .collect::<Vec<_>>()
            .await;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].as_ref().unwrap().path, reference.manifest_path());
        assert!(handler
            .resolve_latest_location(&Path::from("other/table"), &sdk)
            .await
            .is_err());
        assert!(handler
            .list_manifest_locations(&Path::from("other/table"), &sdk, true)
            .next()
            .await
            .unwrap()
            .is_err());
        assert!(!handler.is_version_not_found_definitive());
        assert!(!handler.supports_predecessor_condition());
        assert!(handler
            .commit(
                &mut manifest,
                None,
                base,
                &sdk,
                write_manifest_file_to_path,
                reference.naming,
                None
            )
            .await
            .is_err());
        assert!(handler
            .commit_after(
                &mut manifest,
                None,
                base,
                &sdk,
                write_manifest_file_to_path,
                reference.naming,
                None,
                &reference.identity()
            )
            .await
            .is_err());
        assert!(handler
            .forget_version(base, reference.version, &reference.membership_id)
            .await
            .is_err());
        assert!(handler.delete(base).await.is_err());
        assert!(sdk.inner.head(&future).await.is_ok());
    });
}

#[test]
fn actual_modern_sdk_reads_frozen_verified_membership_not_replaced_bytes() {
    runtime().block_on(async {
        let (sdk, reference, expected) = fixture().await;
        let handler = AcceptedCatalogResolver::new(reference.clone()).unwrap();
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        // Provider replacement cannot change the exact bytes already frozen.
        sdk.inner
            .put(&reference.manifest_path(), "replacement".into())
            .await
            .unwrap();
        assert!(freeze(sdk.inner.as_ref(), &reference).await.is_err());
        let actual = read_accepted_manifest(frozen, &handler).await.unwrap();
        assert_eq!(actual, expected);
    });
}

#[test]
fn immutable_wrapper_denies_every_mutating_and_discovery_entry() {
    runtime().block_on(async {
        let (sdk, reference, _) = fixture().await;
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        let path = reference.manifest_path();
        let outside = reference.base.clone().join("other");
        assert!(frozen.put(&path, "new".into()).await.is_err());
        assert!(frozen.put_multipart(&path).await.is_err());
        assert!(frozen.delete(&path).await.is_err());
        assert!(frozen.copy(&path, &outside).await.is_err());
        assert!(frozen.rename(&path, &outside).await.is_err());
        assert!(frozen
            .list(Some(&reference.base))
            .next()
            .await
            .unwrap()
            .is_err());
        assert!(frozen
            .list_with_delimiter(Some(&reference.base))
            .await
            .is_err());
        assert!(frozen.get(&outside).await.is_err());
        assert_eq!(
            frozen
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .len(),
            reference.size
        );
    });
}

#[test]
fn actual_modern_manifest_must_match_legacy_schema_and_intent() {
    runtime().block_on(async {
        let (sdk, mut reference, _) = fixture().await;
        reference.schema_digest[0] ^= 1;
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        let handler = AcceptedCatalogResolver::new(reference.clone()).unwrap();
        assert!(read_accepted_manifest(frozen, &handler).await.is_err());
        let mut bad = manifest(&reference);
        bad.tag = Some("b".repeat(64));
        write_manifest_file_to_path(&sdk, &mut bad, None, &reference.manifest_path(), None)
            .await
            .unwrap();
        let body = sdk
            .inner
            .get(&reference.manifest_path())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        reference.size = body.len();
        reference.digest = Sha256::digest(&body).into();
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        let handler = AcceptedCatalogResolver::new(reference).unwrap();
        assert!(read_accepted_manifest(frozen, &handler).await.is_err());
    });
}

#[test]
fn accepted_digest_does_not_authorize_malformed_manifest_offsets_or_modern_feature_shape() {
    runtime().block_on(async {
        let (sdk, mut reference, _) = fixture().await;
        let mut bytes = sdk
            .inner
            .get(&reference.manifest_path())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let footer = bytes.len() - 16;
        bytes[footer..footer + 8].copy_from_slice(&i64::MAX.to_le_bytes());
        reference.digest = Sha256::digest(&bytes).into();
        sdk.inner
            .put(&reference.manifest_path(), bytes.into())
            .await
            .unwrap();
        assert!(freeze(sdk.inner.as_ref(), &reference).await.is_err());

        let mut modern = manifest(&reference);
        modern.data_storage_format = DataStorageFormat::new(ConcreteFileVersion::V2_2);
        modern.reader_feature_flags = lance_table::feature_flags::FLAG_MANAGED_BLOBS;
        write_manifest_file_to_path(&sdk, &mut modern, None, &reference.manifest_path(), None)
            .await
            .unwrap();
        let bytes = sdk
            .inner
            .get(&reference.manifest_path())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        reference.size = bytes.len();
        reference.digest = Sha256::digest(&bytes).into();
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        let resolver = AcceptedCatalogResolver::new(reference).unwrap();
        assert!(read_accepted_manifest(frozen, &resolver).await.is_err());
    });
}

#[test]
fn exact_frozen_bytes_cannot_be_reused_with_a_different_catalog_receipt() {
    runtime().block_on(async {
        let (sdk, mut reference, _) = fixture().await;
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        reference.digest[0] ^= 1;
        let resolver = AcceptedCatalogResolver::new(reference).unwrap();
        assert!(read_accepted_manifest(frozen, &resolver).await.is_err());
    });
}

#[test]
fn actual_hidden_modern_fragment_references_are_rejected_even_without_flags() {
    runtime().block_on(async {
        use lance_table::format::{DataFile, DeletionFile, DeletionFileType, Fragment};
        let (sdk, mut reference, _) = fixture().await;
        let mut modern = manifest(&reference);
        let mut fragment = Fragment::new(1);
        fragment.physical_rows = Some(10);
        fragment.deletion_file = Some(DeletionFile {
            read_version: 6,
            id: 1,
            file_type: DeletionFileType::Array,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: None,
        });
        modern.fragments = Arc::new(vec![fragment]);
        // Intentionally no new manifest flag: positive fragment inventory is
        // separately required even when a damaged producer omitted the flag.
        write_manifest_file_to_path(&sdk, &mut modern, None, &reference.manifest_path(), None)
            .await
            .unwrap();
        let bytes = sdk
            .inner
            .get(&reference.manifest_path())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        reference.size = bytes.len();
        reference.digest = Sha256::digest(&bytes).into();
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        assert!(read_accepted_manifest(
            frozen,
            &AcceptedCatalogResolver::new(reference.clone()).unwrap()
        )
        .await
        .is_err());

        let mut mixed = manifest(&reference);
        let mut fragment = Fragment::new(2);
        fragment.physical_rows = Some(1);
        fragment.files = vec![DataFile::new_unstarted(
            "newer.lance",
            ConcreteFileVersion::V2_2,
        )];
        mixed.fragments = Arc::new(vec![fragment]);
        write_manifest_file_to_path(&sdk, &mut mixed, None, &reference.manifest_path(), None)
            .await
            .unwrap();
        let bytes = sdk
            .inner
            .get(&reference.manifest_path())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        reference.size = bytes.len();
        reference.digest = Sha256::digest(&bytes).into();
        let frozen = freeze(sdk.inner.as_ref(), &reference).await.unwrap();
        assert!(
            read_accepted_manifest(frozen, &AcceptedCatalogResolver::new(reference).unwrap())
                .await
                .is_err()
        );
    });
}
