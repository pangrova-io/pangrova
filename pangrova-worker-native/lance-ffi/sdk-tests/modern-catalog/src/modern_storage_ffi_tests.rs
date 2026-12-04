//! Ordinary real official SDK local-file range and canonical storage ABI.
use super::*;
use crate::canonical::pangrova::protocol::v2::{CatalogExecutionBinding, ObjectStoreExecutionBinding};
use prost::Message;
use std::{ffi::CString, fs};

#[test]
fn canonical_local_storage_reads_exact_positive_range_and_releases_owned_buffer() {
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
    let storage = unsafe { lance_ffi_storage_open(wire.as_ptr(), wire.len()) };
    assert!(!storage.is_null());
    let uri = CString::new(object.to_str().unwrap()).unwrap();
    let mut result = LanceCBuffer::empty();
    assert_eq!(unsafe { lance_ffi_storage_read_range(storage, uri.as_ptr(), 1, 3, &mut result) }, 0);
    assert_eq!(unsafe { std::slice::from_raw_parts(result.data, result.len) }, [2, 3, 4]);
    unsafe {
        // Returned allocation does not depend on the opaque storage lifetime.
        lance_ffi_storage_close(storage);
        assert_eq!(std::slice::from_raw_parts(result.data, result.len), [2, 3, 4]);
        lance_ffi_buffer_free(result);
    }
    fs::remove_file(object).unwrap();
    fs::remove_dir(root).unwrap();
}
