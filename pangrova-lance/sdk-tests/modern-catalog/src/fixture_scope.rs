//! Independent real-SDK fixture authority. Local observations are not a
//! production manifest producer, storage provider selector or GC proof.
use crate::{
    table::accepted_objects::{AcceptedObjects, SnapshotAuthority},
    table::control_metadata::observe,
    storage::exact_object::{ExactObject, ExactReadOnlyStore},
    read::physical_file::METADATA_BUDGET,
};
use futures::TryStreamExt;
use lance_table::{format::Manifest, io::manifest::read_manifest};
use object_store::{path::Path, ObjectStore};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
};

pub(crate) fn number(value: &Value) -> u64 {
    value.as_u64().unwrap()
}
pub(crate) fn base(value: &Value) -> Option<u32> {
    value.as_u64().map(|number| u32::try_from(number).unwrap())
}

async fn exact_fixture_object(
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    entry: &Value,
) -> ExactObject {
    let receipt = observe(store.as_ref(), path, None).await.unwrap();
    assert_eq!(receipt.size, number(&entry["size"]));
    let object = ExactObject::new(store.clone(), receipt, METADATA_BUDGET as usize).unwrap();
    if let Some(expected) = entry["sha256"].as_str() {
        let mut chunks = object.stream_range(0..object.size(), 65_536).await.unwrap();
        let mut digest = Sha256::new();
        while let Some(chunk) = chunks.try_next().await.unwrap() {
            digest.update(chunk);
        }
        assert_eq!(crate::write::write_identity::hex_digest(&digest.finalize()), expected);
    }
    object
}

pub(crate) async fn load_fixture_scope(
    root: &FsPath,
    snapshot: &Value,
    store: &Arc<dyn ObjectStore>,
) -> (Manifest, AcceptedObjects, HashMap<Option<u32>, PathBuf>) {
    let mut directories = HashMap::from([(None, root.join(snapshot["root"].as_str().unwrap()))]);
    let mut dataset_roots = HashMap::new();
    for item in snapshot["bases"].as_array().unwrap() {
        let id = u32::try_from(number(&item["id"])).unwrap();
        assert!(directories
            .insert(Some(id), root.join(item["root"].as_str().unwrap()))
            .is_none());
        dataset_roots.insert(id, item["is_dataset_root"].as_bool().unwrap_or(true));
    }
    let base_roots = directories
        .iter()
        .map(|(base, directory)| (*base, Path::from_absolute_path(directory).unwrap()))
        .collect();
    let manifest_entry = &snapshot["manifest"];
    assert!(manifest_entry["sha256"].is_string());
    let manifest_path =
        Path::from_absolute_path(directories[&None].join(manifest_entry["path"].as_str().unwrap()))
            .unwrap();
    let exact = exact_fixture_object(store, &manifest_path, manifest_entry).await;
    let sdk = crate::storage::sdk::scoped_lance_store(Arc::new(ExactReadOnlyStore::new(
        exact,
        METADATA_BUDGET,
    )));
    let manifest = read_manifest(&sdk, &manifest_path, Some(number(&manifest_entry["size"])))
        .await
        .unwrap();
    assert_eq!(manifest.version, number(&snapshot["version"]));
    assert_eq!(manifest.base_paths.len(), dataset_roots.len());
    for (&base, definition) in &manifest.base_paths {
        assert_eq!(definition.is_dataset_root, dataset_roots[&base]);
        assert_eq!(
            definition
                .path
                .strip_prefix("file://")
                .unwrap_or(&definition.path),
            directories[&Some(base)].to_str().unwrap()
        );
    }
    let mut receipts = HashMap::new();
    for entry in snapshot["objects"].as_array().unwrap() {
        let base = base(&entry["base"]);
        let path =
            Path::from_absolute_path(directories[&base].join(entry["path"].as_str().unwrap()))
                .unwrap();
        let exact = exact_fixture_object(store, &path, entry).await;
        assert!(receipts.insert((base, path), exact).is_none());
    }
    let authority = SnapshotAuthority::verified(
        manifest_path,
        manifest.version,
        manifest_entry["sha256"].as_str().unwrap().to_owned(),
    );
    (
        manifest,
        AcceptedObjects {
            authority,
            base_roots,
            receipts,
        },
        directories,
    )
}

#[cfg(feature = "schema-fixtures")]
pub(crate) async fn snapshot_input(
    root: &FsPath,
    fixture: &Value,
    store: &Arc<dyn ObjectStore>,
) -> crate::table::snapshot::SnapshotReadInput {
    use crate::table::snapshot::{AuthorizedBase, ReadMembership, SnapshotReadInput};
    let (manifest, objects, directories) = load_fixture_scope(root, fixture, store).await;
    let entry = &fixture["manifest"];
    let location =
        Path::from_absolute_path(directories[&None].join(entry["path"].as_str().unwrap())).unwrap();
    let receipt = observe(store.as_ref(), &location, None).await.unwrap();
    assert_eq!(receipt.size, number(&entry["size"]));
    let hash = entry["sha256"].as_str().unwrap();
    assert_eq!(hash.len(), 64);
    SnapshotReadInput {
        membership: ReadMembership::SdkFixture(fixture["label"].as_str().unwrap().to_owned()),
        version: number(&fixture["version"]),
        manifest_sha256: std::array::from_fn(|i| {
            u8::from_str_radix(&hash[i * 2..i * 2 + 2], 16).unwrap()
        }),
        manifest: ExactObject::new(store.clone(), receipt, METADATA_BUDGET as usize).unwrap(),
        dataset_root: objects.base_roots[&None].clone(),
        bases: manifest
            .base_paths
            .iter()
            .map(|(&id, base)| {
                (
                    id,
                    AuthorizedBase {
                        recorded_uri: base.path.clone(),
                        path: objects.base_roots[&Some(id)].clone(),
                        is_dataset_root: base.is_dataset_root,
                    },
                )
            })
            .collect(),
        objects: objects.receipts,
    }
}
