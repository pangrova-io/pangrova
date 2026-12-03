//! Independent modern SDK qualification; this is not a second production path.
//! Include the exact current owned control metadata policy and isolate only the
//! Object Store representation/API differences at its adapter seam.
#![cfg(test)]

#[cfg(feature = "transport")]
#[path = "../../../src/control_metadata.rs"]
mod control_metadata;
#[cfg(feature = "transport")]
mod storage_sdk;

#[cfg(feature = "catalog")]
#[path = "../../../src/blob_contract.rs"]
mod blob_contract;
#[cfg(feature = "catalog")]
mod catalog;

#[cfg(feature = "physical-fixtures")]
mod blob_descriptor;
#[cfg(feature = "catalog")]
mod exact_object;
#[cfg(feature = "catalog")]
mod joined_owner;
#[cfg(feature = "catalog")]
mod physical_file;
#[cfg(feature = "catalog")]
#[path = "../../../src/physical_stage.rs"]
mod physical_stage;

#[cfg(feature = "physical-fixtures")]
mod accepted_objects;
#[cfg(feature = "physical-fixtures")]
mod fixture_scope;
#[cfg(feature = "physical-fixtures")]
mod row_lineage;

#[cfg(feature = "physical-fixtures")]
mod row_visibility;

#[cfg(feature = "schema-fixtures")]
mod schema_projection;

#[cfg(feature = "arrow-fence")]
#[path = "../../../src/semantic_schema_digest.rs"]
mod semantic_schema_digest;
#[cfg(feature = "arrow-fence")]
#[path = "../../../src/semantic_schema_v3.rs"]
mod semantic_schema_v3;
#[cfg(feature = "arrow-fence")]
mod arrow_fence_v3_tests;
#[cfg(feature = "arrow-fence")]
#[path = "../../../src/reader_output.rs"]
mod reader_output;
#[cfg(feature = "schema-fixtures")]
#[path = "../../../src/modern_read.rs"]
mod modern_read;

#[cfg(feature = "transaction-compatibility")]
mod transaction_compatibility;
