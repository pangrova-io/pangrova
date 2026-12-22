//! Physical and semantic Arrow schema identity.

#[cfg(any(feature = "catalog", feature = "arrow-fence"))]
pub(crate) mod physical_schema_identity;

#[cfg(feature = "arrow-fence")]
pub(crate) mod semantic_schema_digest;

#[cfg(feature = "arrow-fence")]
#[cfg_attr(not(any(test, feature = "qualification")), allow(dead_code))]
pub(crate) mod semantic_schema_v3;
