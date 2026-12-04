//! The original Arrow 53 build and independent oracle compile the same
//! physical identity source. The new official SDK includes that source
//! directly, without linking a second schema library.
#[path = "../../src/physical_schema_identity.rs"]
mod physical_schema_identity;
pub use physical_schema_identity::{fingerprint, import_c_schema, try_fingerprint};

#[cfg(test)]
use physical_schema_identity::encode;
#[cfg(test)]
mod corpus;
#[cfg(test)]
mod tests;
