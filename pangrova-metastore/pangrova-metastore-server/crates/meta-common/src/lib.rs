//! Stateless byte operations shared by storage and protocol consumers.
//! The caller owns canonicalization, length limits and domain separation.
#![forbid(unsafe_code)]

pub mod digest;
pub mod hex;
