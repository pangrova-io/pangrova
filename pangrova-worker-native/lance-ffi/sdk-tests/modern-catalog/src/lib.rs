//! Independent modern SDK qualification; this is not a second production path.
//! Include the exact current owned control metadata policy and isolate only the
//! Object Store representation/API differences at its adapter seam.
//! The private snapshot-reader feature compiles this same reader core without
//! test authority or fixture writers. It is not linked into ABI17 yet.
#![cfg(any(test, feature = "snapshot-reader"))]

#[cfg(feature = "transport")]
#[path = "../../../src/control_metadata.rs"]
mod control_metadata;
#[cfg(feature = "transport")]
mod storage_sdk;

#[cfg(feature = "catalog")]
#[path = "../../../src/blob_contract.rs"]
mod blob_contract;
#[cfg(all(test, feature = "catalog"))]
mod catalog;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
mod blob_descriptor;
#[cfg(feature = "catalog")]
mod exact_object;
#[cfg(feature = "catalog")]
mod joined_owner;
#[cfg(feature = "catalog")]
mod physical_file;
#[cfg(all(test, feature = "catalog"))]
#[path = "../../../src/physical_stage.rs"]
mod physical_stage;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
mod accepted_objects;
#[cfg(all(test, feature = "physical-fixtures"))]
mod fixture_scope;
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
mod row_lineage;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
mod row_visibility;

#[cfg(feature = "snapshot-reader")]
mod schema_projection;

#[cfg(all(test, feature = "arrow-fence"))]
mod arrow_fence_v3_tests;
#[cfg(feature = "snapshot-reader")]
#[path = "../../../src/modern_read.rs"]
mod modern_read;
#[cfg(feature = "arrow-fence")]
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
