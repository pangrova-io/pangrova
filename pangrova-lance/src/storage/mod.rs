//! Lance-facing storage adapters and the existing host-owned exact I/O contracts.

#[cfg(feature = "transport")]
pub(crate) mod sdk;

#[cfg(feature = "catalog")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod exact_object;

#[cfg(feature = "catalog")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod joined_owner;

#[cfg(feature = "native-read-abi")]
pub(crate) mod exact_s3_transport;

#[cfg(feature = "native-read-abi")]
pub(crate) mod exact_version_range;

#[cfg(feature = "native-read-abi")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod execution_context;

#[cfg(feature = "native-read-abi")]
pub(crate) mod payload;
