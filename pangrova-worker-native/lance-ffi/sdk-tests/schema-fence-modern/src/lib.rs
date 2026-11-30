//! Modern SDK qualification only. The production Lance cohort remains unchanged.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ffi, Array, Int64Array, RecordBatch, StructArray};
    use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
    use arrow_schema::{ffi::FFI_ArrowSchema, DataType, Field, Schema};
    use pangrova_lance_schema_fence::{fingerprint, import_c_schema};
    use sha2::{Digest, Sha256};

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
        let legacy_schema =
            unsafe { import_c_schema(std::ptr::from_ref(&exported).cast()) }.unwrap();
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
}

// Same production source tested against the exact modern Arrow family,
// independently of the incompatible legacy Dataset/Cargo graph.
#[cfg(test)]
#[path = "../../../src/reader_output.rs"]
mod reader_output;
