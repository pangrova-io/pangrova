//! Bounded physical scans, row identity, projection and columnar output.

#[cfg(feature = "catalog")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod physical_file;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod row_lineage;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
pub(crate) mod fragment_page;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod row_visibility;

#[cfg(feature = "snapshot-reader")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod schema_projection;

#[cfg(feature = "managed-dataset-abi")]
pub(crate) mod scan;

#[cfg(feature = "managed-dataset-abi")]
pub(crate) mod scan_identity;

#[cfg(feature = "managed-dataset-abi")]
pub(crate) mod managed;

#[cfg(any(feature = "arrow-fence", feature = "staged-writer"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod reader_output;

#[cfg(feature = "official-candidate")]
pub(crate) mod protected_manifest;
