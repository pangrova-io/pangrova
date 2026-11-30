//! Independent modern SDK qualification; this is not a second production path.
//! Include the exact current owned control metadata policy and isolate only the
//! Object Store representation/API differences at its adapter seam.
#![cfg(test)]

#[path = "../../../src/control_metadata.rs"]
mod control_metadata;
mod storage_sdk;

#[cfg(feature = "catalog")]
#[path = "../../../src/blob_contract.rs"]
mod blob_contract;
#[cfg(feature = "catalog")]
mod catalog;
