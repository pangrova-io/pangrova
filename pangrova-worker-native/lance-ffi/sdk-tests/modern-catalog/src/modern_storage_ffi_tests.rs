//! Ordinary real official SDK local-file range and canonical storage ABI.
use pangrova_native_filesystem::ffi::{
    pangrova_fs_ordinary_reader_open, pangrova_fs_ordinary_reader_read, pangrova_fs_ordinary_reader_close,
};
use crate::canonical::pangrova::protocol::v2::{CatalogExecutionBinding, ObjectStoreExecutionBinding};
use prost::Message;
use std::{ffi::CString, fs};

#[test]
fn canonical_local_storage_reads_one_file_handle_and_checks_every_range() {
    let root = std::env::temp_dir().join(format!("pangrova-modern-storage-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let object = root.join("ordinary-paimon-auxiliary.bin");
    fs::write(&object, [1u8, 2, 3, 4, 5]).unwrap();
    let wire = ObjectStoreExecutionBinding {
        catalog: Some(CatalogExecutionBinding {
            catalog_name: "lake".into(), connector_provider: "paimon".into(),
            catalog_incarnation_id: "fixture".into(), catalog_revision: 1, ..Default::default()
        }),
        tenant_id: "fixture-tenant".into(),
        warehouse_uri: root.to_str().unwrap().into(),
        ..Default::default()
    }.encode_to_vec();
    let uri = CString::new(object.to_str().unwrap()).unwrap();
    let outside = CString::new(root.with_extension("outside").to_str().unwrap()).unwrap();
    let mut result = [0u8; 3];
    unsafe {
        let open = |uri: &CString| pangrova_fs_ordinary_reader_open(wire.as_ptr(), wire.len(), uri.as_ptr(), 5000);
        assert!(open(&outside).is_null());
        let reader = open(&uri);
        assert!(!reader.is_null());
        let read = |destination: &mut [u8], offset, timeout_ms|
            pangrova_fs_ordinary_reader_read(reader, offset, destination.as_mut_ptr(), destination.len(), timeout_ms);
        assert_eq!(read(&mut result, 1, 0), -2);
        assert_eq!(read(&mut result, u64::MAX, 5000), -1);
        assert_eq!(read(&mut result, 3, 5000), -1);
        assert_eq!(read(&mut result, 1, 5000), 0);
        assert_eq!(result, [2, 3, 4]);
        let changed = root.join("changed.bin");
        fs::write(&changed, [6u8, 7, 8, 9, 10]).unwrap();
        fs::rename(changed, &object).unwrap();
        assert_eq!(read(&mut result, 0, 5000), 0);
        pangrova_fs_ordinary_reader_close(reader);
        assert_eq!(result, [1, 2, 3]);
    }
    fs::remove_file(object).unwrap();
    fs::remove_dir(root).unwrap();
}
