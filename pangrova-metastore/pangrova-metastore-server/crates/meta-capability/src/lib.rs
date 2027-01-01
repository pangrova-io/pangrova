//! Versioned original Pangrova v2 capability contract.
//!
//! This crate owns the crate-local, version-pinned v2 descriptor and
//! function-contract artifacts, the generated v2 protobuf message bindings and
//! the exact capability inventory validator. Cargo builds read only files in
//! this crate; no Java sources or monorepo-root paths participate in a build.

mod capability;
pub mod original_v2 {
    //! Generated protobuf messages for the versioned original v2 contract.
    include!(concat!(env!("OUT_DIR"), "/original_v2.rs"));
}

pub use capability::{
    OriginalInventoryValidator, ValidatedCapabilityInventory, MAX_INVENTORY_BYTES,
};

fn local_validator() -> Result<&'static OriginalInventoryValidator, &'static str> {
    use std::sync::OnceLock;
    static VALIDATOR: OnceLock<Result<OriginalInventoryValidator, &'static str>> = OnceLock::new();
    VALIDATOR
        .get_or_init(OriginalInventoryValidator::from_pinned_source)
        .as_ref()
        .map_err(|reason| *reason)
}

/// Runtime protocol identity uses the normalized runtime.proto dependency
/// closure shared with the JVM, not the raw build input's provenance digest.
pub fn runtime_descriptor_sha256() -> Result<[u8; 32], &'static str> {
    Ok(local_validator()?.local_identities().0)
}

/// Validate one exact original v2 capability inventory against the pinned local
/// carrier contract. The validator is cached behind a process-local lock.
pub fn validate_capability(bytes: &[u8]) -> Result<ValidatedCapabilityInventory, &'static str> {
    local_validator()?.validate(bytes)
}
