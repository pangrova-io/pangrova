//! Immutable data staging, write identity, and candidate preparation.

#[cfg(feature = "staged-writer")]
pub(crate) mod physical_schema;

#[cfg(feature = "staged-writer")]
pub(crate) mod physical_write_metrics;

#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) mod physical_write_plan;

#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) mod physical_writer;

#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) mod write_drain;

#[cfg(all(feature = "native-read-abi", feature = "staged-writer"))]
pub(crate) mod write_identity;

#[cfg(feature = "staged-writer")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod staged_writer;

#[cfg(feature = "official-candidate")]
pub(crate) mod private_generated_stage;

#[cfg(any(feature = "qualification", feature = "official-candidate"))]
pub(crate) mod snapshot_change;

#[cfg(feature = "official-candidate")]
pub(crate) mod frozen_stage_rows;

#[cfg(feature = "official-candidate")]
pub(crate) mod frozen_stage_timestamp;

#[cfg(any(all(test, feature = "catalog"), feature = "staged-writer"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod physical_stage;

#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
pub(crate) mod managed;

#[cfg(all(feature = "managed-dataset-abi", feature = "staged-writer"))]
pub(crate) mod preparation;

#[cfg(feature = "official-candidate")]
pub(crate) mod mutation_source;
