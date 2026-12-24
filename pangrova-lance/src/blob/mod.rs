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

// Root-only corroboration of the original bounded authenticated population;
// hierarchical storage and any larger-row profile are not admitted.
#[cfg(feature = "official-candidate")]
mod segment_tree_seal;

#[cfg(feature = "official-candidate")]
mod hierarchical_extent;

#[cfg(all(feature = "official-candidate", test))]
mod extent_pack;

#[cfg(feature = "official-candidate")]
mod member_root;

#[cfg(feature = "official-candidate")]
mod member_page;

#[cfg(feature = "official-candidate")]
mod extent_directory;

// Bounded retention evidence oracle; never an accepted-object deletion authority.
#[cfg(all(feature = "official-candidate", test))]
mod extent_dependencies;

#[cfg(feature = "official-candidate")]
pub(crate) mod stage_lease;

#[cfg(feature = "official-candidate")]
pub(crate) mod retained_source;

#[cfg(feature = "official-candidate")]
pub(crate) mod extent_stage;

#[cfg(feature = "official-candidate")]
mod extent_successor_rows;
#[cfg(feature = "official-candidate")]
pub(crate) mod extent_pack_read;
