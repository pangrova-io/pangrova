//! Independent modern SDK qualification; this is not a second production path.
//! Include the exact current owned control metadata policy and isolate only the
//! Object Store representation/API differences at its adapter seam.
//! The private snapshot-reader and staged-writer features compile the same
//! reader and ordinary local writer core without test authority or fixture
//! publication. Neither is linked into ABI17 yet.
#![cfg(any(test, feature = "snapshot-reader", feature = "staged-writer"))]

#[cfg(feature = "native-read-abi")]
#[macro_use]
#[path = "../../../src/ffi_guard.rs"]
mod ffi_guard;
#[cfg(feature = "native-read-abi")]
fn set_last_error(error: &str) { modern_read_ffi::set_error(error.to_owned()); }
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
fn physical_writer_runtime() -> Result<std::sync::Arc<tokio::runtime::Runtime>, String> {
    modern_read_ffi::runtime()
}
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
use modern_storage_ffi::{LanceCStorage, LanceCBuffer, into_c_buffer};
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
use write_identity::{parse_required_string, parse_task_attempt};

#[cfg(feature = "transport")]
#[path = "../../../src/control_metadata.rs"]
mod control_metadata;
#[cfg(feature = "transport")]
#[path = "../../../src/modern/storage_sdk.rs"]
mod storage_sdk;

#[cfg(feature = "catalog")]
#[path = "../../../src/blob_contract.rs"]
mod blob_contract;
#[cfg(all(test, feature = "catalog"))]
mod catalog;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[path = "../../../src/modern/blob_descriptor.rs"]
mod blob_descriptor;
#[cfg(feature = "catalog")]
#[path = "../../../src/modern/exact_object.rs"]
mod exact_object;
#[cfg(feature = "catalog")]
#[path = "../../../src/modern/joined_owner.rs"]
mod joined_owner;
#[cfg(feature = "staged-writer")]
#[path = "../../../src/physical_schema.rs"]
mod physical_schema;
#[cfg(feature = "staged-writer")]
#[path = "../../../src/physical_write_metrics.rs"]
mod physical_write_metrics;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "../../../src/physical_write_plan.rs"]
mod physical_write_plan;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "../../../src/modern_physical_write.rs"]
mod modern_physical_write;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "../../../src/write_drain.rs"]
mod write_drain;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "../../../src/physical_write_ffi.rs"]
mod physical_write_ffi;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "../../../src/write_identity.rs"]
mod write_identity;
#[cfg(feature = "staged-writer")]
#[path = "../../../src/modern_staged_writer.rs"]
mod modern_staged_writer;
#[cfg(feature = "ordinary-create")]
#[path = "../../../src/modern_dataset_stage.rs"]
mod modern_dataset_stage;
#[cfg(any(feature = "schema-project", feature = "ordinary-append", feature = "ordinary-create", feature = "ordinary-row-delete"))]
#[path = "../../../src/modern_snapshot_change.rs"]
mod modern_snapshot_change;
#[cfg(feature = "catalog")]
#[path = "../../../src/modern/physical_file.rs"]
mod physical_file;
#[cfg(any(all(test, feature = "catalog"), feature = "staged-writer"))]
#[path = "../../../src/physical_stage.rs"]
mod physical_stage;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[path = "../../../src/modern/accepted_objects.rs"]
mod accepted_objects;
#[cfg(all(test, feature = "physical-fixtures"))]
mod fixture_scope;
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[path = "../../../src/modern/row_lineage.rs"]
mod row_lineage;
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[path = "../../../src/fragment_page.rs"]
mod fragment_page;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[path = "../../../src/modern/row_visibility.rs"]
mod row_visibility;

#[cfg(feature = "snapshot-reader")]
#[path = "../../../src/modern/schema_projection.rs"]
mod schema_projection;

#[cfg(any(feature = "catalog", feature = "arrow-fence"))]
#[path = "../../../src/physical_schema_identity.rs"]
mod physical_schema_identity;
#[cfg(all(test, feature = "arrow-fence"))]
#[path = "../../../schema-fence/src/corpus.rs"]
mod schema_identity_corpus;
#[cfg(all(test, feature = "arrow-fence"))]
mod arrow_fence_v3_tests;
#[cfg(feature = "snapshot-reader")]
#[path = "../../../src/modern_read.rs"]
mod modern_read;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/modern_read_ffi.rs"]
mod modern_read_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/exact_range_policy.rs"]
mod exact_range_policy;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/exact_s3_transport.rs"]
mod exact_s3_transport;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/modern/exact_version_range.rs"]
mod exact_version_range;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/modern_s3_read_ffi.rs"]
mod modern_s3_read_ffi;
#[cfg(feature = "native-read-abi")]
pub mod canonical {
    include!(concat!(env!("OUT_DIR"), "/canonical.rs"));
}
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/storage.rs"]
mod storage;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/modern_storage_ffi.rs"]
mod modern_storage_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/modern_ordinary_read_ffi.rs"]
mod modern_ordinary_read_ffi;
#[cfg(feature = "managed-dataset-abi")]
#[path = "../../../src/managed_reference.rs"]
mod managed_reference;
#[cfg(feature = "managed-dataset-abi")]
#[path = "../../../src/scan.rs"]
mod scan;
#[cfg(feature = "managed-dataset-abi")]
#[path = "../../../src/scan_identity.rs"]
mod scan_identity;
#[cfg(feature = "managed-dataset-abi")]
#[path = "../../../src/modern_managed_read.rs"]
mod modern_managed_read;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "../../../src/modern_dataset_write_ffi.rs"]
mod modern_dataset_write_ffi;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "../../../src/modern_managed.rs"]
mod modern_managed;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "../../../src/modern_preparation.rs"]
mod modern_preparation;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "../../../src/modern_source_cleanup_ffi.rs"]
mod modern_source_cleanup_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/physical_payload.rs"]
mod physical_payload;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/modern_artifact_storage_ffi.rs"]
mod modern_artifact_storage_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "../../../src/source_version_ffi.rs"]
mod source_version_ffi;

#[cfg(any(feature = "arrow-fence", feature = "staged-writer"))]
#[path = "../../../src/reader_output.rs"]
mod reader_output;
#[cfg(feature = "arrow-fence")]
#[path = "../../../src/semantic_schema_digest.rs"]
mod semantic_schema_digest;
#[cfg(feature = "arrow-fence")]
#[path = "../../../src/semantic_schema_v3.rs"]
mod semantic_schema_v3;

#[cfg(all(test, feature = "transaction-compatibility"))]
mod transaction_compatibility;
