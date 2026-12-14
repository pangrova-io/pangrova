//! Independent modern SDK qualification; this is not a second production path.
//! Include the exact current owned control metadata policy and isolate only the
//! Object Store representation/API differences at its adapter seam.
//! The private snapshot-reader and staged-writer features compile the same
//! reader and ordinary local writer core without test authority or fixture
//! publication. Neither is linked into ABI17 yet.
#![cfg(any(test, feature = "snapshot-reader", feature = "staged-writer"))]

#[cfg(feature = "native-read-abi")]
#[macro_use]
#[path = "ffi_guard.rs"]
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
#[path = "control_metadata.rs"]
mod control_metadata;
#[cfg(feature = "transport")]
#[path = "modern/storage_sdk.rs"]
mod storage_sdk;

#[cfg(feature = "catalog")]
#[path = "blob_contract.rs"]
mod blob_contract;
#[cfg(feature = "qualification")]
#[path = "../sdk-tests/modern-catalog/src/catalog.rs"]
mod catalog;

#[cfg(feature = "snapshot-reader")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/blob_descriptor.rs"]
mod blob_descriptor;
#[cfg(feature = "catalog")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/exact_object.rs"]
mod exact_object;
#[cfg(feature = "catalog")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/joined_owner.rs"]
mod joined_owner;
#[cfg(feature = "staged-writer")]
#[path = "physical_schema.rs"]
mod physical_schema;
#[cfg(feature = "staged-writer")]
#[path = "physical_write_metrics.rs"]
mod physical_write_metrics;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "physical_write_plan.rs"]
mod physical_write_plan;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "modern_physical_write.rs"]
mod modern_physical_write;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "write_drain.rs"]
mod write_drain;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "physical_write_ffi.rs"]
mod physical_write_ffi;
#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
#[path = "write_identity.rs"]
mod write_identity;
#[cfg(feature = "staged-writer")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern_staged_writer.rs"]
mod modern_staged_writer;
#[cfg(feature = "official-candidate")]
mod private_generated_stage;
#[cfg(feature = "official-candidate")]
mod realtime_event_memwal;
#[cfg(feature = "official-candidate")]
mod realtime_event_memwal_ffi;
#[cfg(feature = "official-candidate")]
mod realtime_event_initialization_ffi;
#[cfg(feature = "official-candidate")]
#[path = "managed_blob_stage_store.rs"]
mod managed_blob_stage_store;
#[cfg(feature = "official-candidate")]
#[path = "managed_blob_write.rs"]
mod managed_blob_write;
#[cfg(feature = "official-candidate")]
mod managed_blob_lease;
#[cfg(feature = "official-candidate")]
mod managed_blob_lease_ffi;
#[cfg(feature = "qualification")]
#[path = "modern_dataset_stage.rs"]
mod modern_dataset_stage;
#[cfg(any(feature = "qualification", feature = "official-candidate"))]
#[path = "modern_snapshot_change.rs"]
mod modern_snapshot_change;
#[cfg(feature = "official-candidate")]
#[path = "frozen_stage_rows.rs"]
mod frozen_stage_rows;
#[cfg(feature = "official-candidate")]
mod frozen_stage_timestamp;
#[cfg(feature = "catalog")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/physical_file.rs"]
mod physical_file;
#[cfg(any(all(test, feature = "catalog"), feature = "staged-writer"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "physical_stage.rs"]
mod physical_stage;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/accepted_objects.rs"]
mod accepted_objects;
#[cfg(feature = "qualification")]
#[path = "../sdk-tests/modern-catalog/src/fixture_scope.rs"]
mod fixture_scope;
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/row_lineage.rs"]
mod row_lineage;
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[path = "fragment_page.rs"]
mod fragment_page;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/row_visibility.rs"]
mod row_visibility;

#[cfg(feature = "snapshot-reader")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern/schema_projection.rs"]
mod schema_projection;

#[cfg(any(feature = "catalog", feature = "arrow-fence"))]
#[path = "physical_schema_identity.rs"]
mod physical_schema_identity;
#[cfg(feature = "qualification")]
#[path = "../schema-fence/src/corpus.rs"]
mod schema_identity_corpus;
#[cfg(feature = "qualification")]
#[path = "../sdk-tests/modern-catalog/src/arrow_fence_v3_tests.rs"]
mod arrow_fence_v3_tests;
#[cfg(feature = "snapshot-reader")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern_read.rs"]
mod modern_read;
#[cfg(feature = "native-read-abi")]
#[path = "modern_read_ffi.rs"]
mod modern_read_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "modern_plan_partition_read_ffi.rs"]
mod modern_plan_partition_read_ffi;
#[cfg(feature = "official-candidate")]
#[path = "modern_selected_read_ffi.rs"]
mod modern_selected_read_ffi;
#[cfg(feature = "official-candidate")]
#[path = "modern_ordinary_compaction_ffi.rs"]
mod modern_ordinary_compaction_ffi;
#[cfg(feature = "official-candidate")]
mod modern_ordinary_file_ffi;
#[cfg(all(test, feature = "official-candidate"))]
#[path = "../sdk-tests/modern-catalog/src/ordinary_file_skew_tests.rs"]
mod ordinary_file_skew_tests;
#[cfg(feature = "official-candidate")]
mod modern_initial_publication_ffi;
#[cfg(feature = "official-candidate")]
mod external_manifest_observation;
#[cfg(feature = "native-read-abi")]
#[path = "exact_s3_transport.rs"]
mod exact_s3_transport;
#[cfg(feature = "native-read-abi")]
#[path = "modern/exact_version_range.rs"]
mod exact_version_range;
#[cfg(feature = "native-read-abi")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "modern_s3_read_ffi.rs"]
mod modern_s3_read_ffi;
#[cfg(feature = "native-read-abi")]
pub mod canonical {
    include!(concat!(env!("OUT_DIR"), "/canonical.rs"));
}
#[cfg(feature = "native-read-abi")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "storage.rs"]
mod storage;
#[cfg(feature = "native-read-abi")]
#[path = "modern_storage_ffi.rs"]
mod modern_storage_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "modern_ordinary_read_ffi.rs"]
mod modern_ordinary_read_ffi;
#[cfg(feature = "managed-dataset-abi")]
#[path = "managed_reference.rs"]
mod managed_reference;
#[cfg(feature = "managed-dataset-abi")]
#[path = "scan.rs"]
mod scan;
#[cfg(feature = "managed-dataset-abi")]
#[path = "scan_identity.rs"]
mod scan_identity;
#[cfg(feature = "managed-dataset-abi")]
#[path = "modern_managed_read.rs"]
mod modern_managed_read;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "modern_dataset_write_ffi.rs"]
mod modern_dataset_write_ffi;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "modern_managed.rs"]
mod modern_managed;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "modern_preparation.rs"]
mod modern_preparation;
#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
#[path = "modern_source_cleanup_ffi.rs"]
mod modern_source_cleanup_ffi;
#[cfg(feature = "official-candidate")]
#[path = "modern_mutation_source.rs"]
mod modern_mutation_source;
#[cfg(feature = "official-candidate")]
#[path = "modern_row_delete_ffi.rs"]
mod modern_row_delete_ffi;
#[cfg(feature = "official-candidate")]
#[path = "modern_schema_evolution_ffi.rs"]
mod modern_schema_evolution_ffi;
#[cfg(feature = "official-candidate")]
#[path = "modern_retained_source.rs"]
mod modern_retained_source;
#[cfg(feature = "official-candidate")]
#[path = "modern_blob_ffi.rs"]
mod modern_blob_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "physical_payload.rs"]
mod physical_payload;
#[cfg(feature = "native-read-abi")]
#[path = "modern_artifact_storage_ffi.rs"]
mod modern_artifact_storage_ffi;
#[cfg(feature = "native-read-abi")]
mod filesystem_source_context;
#[cfg(feature = "native-read-abi")]
mod filesystem_source_ffi;
#[cfg(feature = "native-read-abi")]
#[path = "source_version_ffi.rs"]
mod source_version_ffi;

#[cfg(any(feature = "arrow-fence", feature = "staged-writer"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "reader_output.rs"]
mod reader_output;
#[cfg(feature = "arrow-fence")]
#[path = "semantic_schema_digest.rs"]
mod semantic_schema_digest;
#[cfg(feature = "arrow-fence")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
#[path = "semantic_schema_v3.rs"]
mod semantic_schema_v3;

#[cfg(feature = "qualification")]
#[path = "../sdk-tests/modern-catalog/src/transaction_compatibility.rs"]
mod transaction_compatibility;
