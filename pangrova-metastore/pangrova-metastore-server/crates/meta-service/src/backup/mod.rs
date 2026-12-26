//! Root backup operations share one typed boundary for immutable references,
//! admission proofs and coverage claims. Only the provider performs object I/O.
pub mod archive;
pub mod authority;
pub(crate) mod codec;
pub mod provider;
pub mod spool;
pub mod supervisor;
