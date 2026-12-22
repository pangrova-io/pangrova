//! Exact official Lance15 Arrow59 semantic identity and C Data tests.
use std::{collections::HashMap, sync::Arc};

use arrow_array::{ffi, Array, Int64Array, RecordBatch, StructArray};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::{ffi::FFI_ArrowSchema, DataType, Field, Schema};
use crate::schema::physical_schema_identity::{fingerprint, import_c_schema};
use sha2::{Digest, Sha256};

use crate::schema::semantic_schema_v3::SemanticSchemaIdentityV3;

#[test]
fn actual_modern_ipc_sequential_dictionary_assignment_is_not_legacy_identity() {
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let schema = Schema::new(vec![
        Field::new("a", dictionary.clone(), false),
        Field::new("b", dictionary, false),
    ]);
    let modern_ipc = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        &schema,
        &mut DictionaryTracker::new(false),
        &IpcWriteOptions::default(),
    );
    let modern_digest: [u8; 32] = Sha256::digest(&modern_ipc.ipc_message).into();

    let exported = FFI_ArrowSchema::try_from(&schema).unwrap();
    let legacy_schema = unsafe { import_c_schema(std::ptr::from_ref(&exported).cast()) }.unwrap();
    let legacy_digest = fingerprint(&legacy_schema);
    assert_ne!(legacy_digest, modern_digest);
    assert_eq!(Schema::try_from(&exported).unwrap(), schema);
    let hex = |digest: &[u8; 32]| {
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    assert_eq!(
        hex(&legacy_digest),
        "7bbf5fe9fc5532327ed61a40b5a31d4e72272f4fe5e4ed55287cff56114df235"
    );
    assert_eq!(
        hex(&modern_digest),
        "5e436a4448bfc854ae02093d41d636529ff7810b32bed6ee94583b61732040ae"
    );
}

#[test]
fn modern_arrow_batch_c_data_keeps_ownership_and_legacy_id_fence() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(vec![i64::MIN, 7, i64::MAX]))],
    )
    .unwrap();
    let data = StructArray::from(batch.clone()).to_data();
    let (exported_array, exported_schema) = ffi::to_ffi(&data).unwrap();
    let wire = std::ptr::from_ref(&exported_schema).cast();
    let legacy = unsafe { import_c_schema(wire) }.unwrap();
    let expected = "f5ec7d1b9450836a07119c2c1e6735acc873588ad38278d38a8a9a8d02efa3a1";
    let actual: String = fingerprint(&legacy)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(unsafe { import_c_schema(wire) }.unwrap(), legacy);
    let imported = unsafe { ffi::from_ffi(exported_array, &exported_schema) }.unwrap();
    let imported = RecordBatch::from(StructArray::from(imported));
    assert_eq!(imported, batch);
}

#[cfg(feature = "native-read-abi")]
#[test]
fn modern_native_v1_schema_abi_preserves_existing_real_c_data_identity() {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let exported = FFI_ArrowSchema::try_from(&schema).unwrap();
    let mut digest = [0u8; 32];
    assert_eq!(unsafe { crate::ffi::reader::lance_ffi_schema_fingerprint(
        &exported, digest.as_mut_ptr(), digest.len()) }, 0);
    assert_eq!(hex_digest(digest),
        "f5ec7d1b9450836a07119c2c1e6735acc873588ad38278d38a8a9a8d02efa3a1");
    // Original C schema is still owned by the caller and independently usable.
    assert_eq!(Schema::try_from(&exported).unwrap(), schema);
}

fn hex_digest(digest: [u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn blob_schema(extension: bool, managed: bool, reverse_metadata: bool) -> Schema {
    let data = Field::new("data", DataType::LargeBinary, true);
    let uri = Field::new("uri", DataType::Utf8, true);
    let mut field_metadata = HashMap::new();
    if reverse_metadata {
        field_metadata.insert("description".to_owned(), "asset".to_owned());
    }
    if extension {
        field_metadata.insert(
            "ARROW:extension:name".to_owned(),
            "lance.blob.v2".to_owned(),
        );
    }
    if !reverse_metadata {
        field_metadata.insert("description".to_owned(), "asset".to_owned());
    }
    let field = Field::new("payload", DataType::Struct(vec![data, uri].into()), true)
        .with_metadata(field_metadata);
    let mut table_metadata = HashMap::new();
    if reverse_metadata {
        table_metadata.insert("description".to_owned(), "dataset".to_owned());
    }
    table_metadata.insert("lance.blob.managed".to_owned(), managed.to_string());
    if !reverse_metadata {
        table_metadata.insert("description".to_owned(), "dataset".to_owned());
    }
    Schema::new_with_metadata(vec![field], table_metadata)
}

#[test]
fn semantic_schema_identity_preserves_blob_extension_and_table_policy() {
    let blob = blob_schema(true, true, false);
    let plain = blob_schema(false, true, false);
    let external = blob_schema(true, false, false);
    let expected = SemanticSchemaIdentityV3::from_arrow(&blob);
    let historical_v2 = "acdfb6905dff32075a6470a31a1e9c5f56c06be41b5116d4a4703db88f7e702d";
    let old_digest =
        std::array::from_fn(|i| u8::from_str_radix(&historical_v2[i * 2..i * 2 + 2], 16).unwrap());
    assert!(!SemanticSchemaIdentityV3::from_digest(old_digest).matches(&blob));
    assert_eq!(
        hex_digest(expected.digest()),
        "179d2d705132129a5dda29abc4faf709ea315f590c567eb2a1fcc7b20e3a64be"
    );
    assert!(expected.matches(&blob));
    assert!(!expected.matches(&plain));
    assert!(!expected.matches(&external));
    assert_eq!(
        expected,
        SemanticSchemaIdentityV3::from_arrow(&blob_schema(true, true, true))
    );
    assert_eq!(
        expected,
        SemanticSchemaIdentityV3::from_digest(expected.digest())
    );

    // The official Arrow C interface keeps supported extension metadata. V2
    // is independent from the source language of that schema handle.
    let exported = FFI_ArrowSchema::try_from(&blob).unwrap();
    assert_eq!(Schema::try_from(&exported).unwrap(), blob);
    assert!(expected.matches(&Schema::try_from(&exported).unwrap()));

    // The established metadata-free V1 codec remains unchanged. It must not
    // be used as identity for these modern semantic schemas.
    let legacy_blob = unsafe { import_c_schema(std::ptr::from_ref(&exported).cast()) }.unwrap();
    let plain_ffi = FFI_ArrowSchema::try_from(&plain).unwrap();
    let legacy_plain = unsafe { import_c_schema(std::ptr::from_ref(&plain_ffi).cast()) }.unwrap();
    assert_eq!(fingerprint(&legacy_blob), fingerprint(&legacy_plain));
    assert_ne!(fingerprint(&legacy_blob), expected.digest());
}

#[test]
fn semantic_schema_identity_freezes_nested_metadata_and_modern_types() {
    let nested = |value| {
        let child = Field::new("value", DataType::Int64, true)
            .with_metadata(HashMap::from([("description".to_owned(), value)]));
        Schema::new(vec![Field::new(
            "nested",
            DataType::Struct(vec![child].into()),
            false,
        )])
    };
    assert_ne!(
        SemanticSchemaIdentityV3::from_arrow(&nested("one".to_owned())),
        SemanticSchemaIdentityV3::from_arrow(&nested("two".to_owned()))
    );
    let child = Arc::new(Field::new("item", DataType::Int64, false));
    let list = Schema::new(vec![Field::new(
        "values",
        DataType::List(child.clone()),
        false,
    )]);
    let list_view = Schema::new(vec![Field::new("values", DataType::ListView(child), false)]);
    assert_ne!(
        SemanticSchemaIdentityV3::from_arrow(&list),
        SemanticSchemaIdentityV3::from_arrow(&list_view)
    );

    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let schema = Schema::new(vec![
        Field::new("a", dictionary.clone(), false),
        Field::new("b", dictionary, false),
    ]);
    let ipc = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        &schema,
        &mut DictionaryTracker::new(false),
        &IpcWriteOptions::default(),
    );
    let identity = SemanticSchemaIdentityV3::from_arrow(&schema);
    let independent: [u8; 32] = Sha256::digest(
        [
            b"pangrova.lance.semantic-schema.v3\0".as_slice(),
            ipc.ipc_message.as_slice(),
        ]
        .concat(),
    )
    .into();
    assert_eq!(identity.digest(), independent);
    assert_eq!(
        hex_digest(identity.digest()),
        "ff5eaba898366115734f6f325d49a43e4529de9dceaae2de4527568c11a40725"
    );
}


#[test]
fn current_official_arrow_has_the_original_persisted_v1_schema_identities() {
    use crate::qualification::schema_identity_corpus::{corpus, EXPECTED_SHA256};
    for ((name, schema), (expected_name, expected)) in corpus().into_iter().zip(EXPECTED_SHA256) {
        assert_eq!(name, expected_name);
        let actual = crate::schema::physical_schema_identity::try_fingerprint(&schema).unwrap();
        assert_eq!(hex_digest(actual), expected, "{name}");
    }
}
