//! Frozen table identity, source membership and exact snapshot session.

#[cfg(feature = "transport")]
pub(crate) mod control_metadata;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod accepted_objects;

#[cfg(feature = "snapshot-reader")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod snapshot;

#[cfg(feature = "official-candidate")]
pub(crate) mod external_manifest_observation;

#[cfg(feature = "managed-dataset-abi")]
pub(crate) mod managed_reference;
