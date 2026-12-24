//! Blob descriptor, source range, staging and retention contracts.

#[cfg(feature = "catalog")]
pub(crate) mod contract;

#[cfg(feature = "snapshot-reader")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod descriptor;

#[cfg(feature = "official-candidate")]
pub(crate) mod stage_store;

#[cfg(feature = "official-candidate")]
pub(crate) mod managed_write;

#[cfg(feature = "official-candidate")]
mod row_segment_seal;

#[cfg(feature = "official-candidate")]
mod segment_manifest;

// Future version's independent proof is qualification-only until the
// original producer/reader/receipt/retention profile is jointly authorized.
#[cfg(all(feature = "official-candidate", test))]
mod segment_tree_seal;

#[cfg(feature = "official-candidate")]
pub(crate) mod stage_lease;

#[cfg(feature = "official-candidate")]
pub(crate) mod retained_source;
