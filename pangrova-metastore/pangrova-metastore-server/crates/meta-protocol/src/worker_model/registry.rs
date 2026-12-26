//! Canonical key space of the Worker registry, including exact point and range lookups.
use super::identity::{validate_worker_id, WorkerIdentity};
use super::require_worker_registry_scope;
use crate::codec::CodecError;
use crate::command_model::framed;
use crate::state_model;

pub(super) const REGISTRATION_TAG: u8 = 7;
pub(super) const LEASE_TAG: u8 = 8;
pub(super) const RETIRED_TAG: u8 = 9;
pub(super) const BUDGET_TAG: u8 = 10;

fn worker_key(g: u64, tag: u8, scope: &[u8], parts: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    require_worker_registry_scope(scope)?;
    let mut k = state_model::generation_prefix(g)?;
    k.extend([tag, 1]);
    framed(&mut k, scope)?;
    for p in parts {
        framed(&mut k, p)?;
    }
    Ok(k)
}
pub fn registration_key(
    g: u64,
    scope: &[u8],
    identity: &WorkerIdentity,
) -> Result<Vec<u8>, CodecError> {
    identity.validate()?;
    worker_key(g, REGISTRATION_TAG, scope, &[identity.worker_id.as_bytes()])
}
pub fn registration_key_by_id(
    g: u64,
    scope: &[u8],
    worker_id: &str,
) -> Result<Vec<u8>, CodecError> {
    validate_worker_id(worker_id)?;
    worker_key(g, REGISTRATION_TAG, scope, &[worker_id.as_bytes()])
}
pub fn lease_key(g: u64, scope: &[u8], identity: &WorkerIdentity) -> Result<Vec<u8>, CodecError> {
    identity.validate()?;
    worker_key(g, LEASE_TAG, scope, &[identity.worker_id.as_bytes()])
}
pub fn lease_key_by_id(g: u64, scope: &[u8], worker_id: &str) -> Result<Vec<u8>, CodecError> {
    validate_worker_id(worker_id)?;
    worker_key(g, LEASE_TAG, scope, &[worker_id.as_bytes()])
}
/// Exact canonical registration key interval, not a separate logical index.
/// Ordering is the existing generation/scope/length-framed key bytes.
pub fn registration_range(g: u64, scope: &[u8]) -> Result<(Vec<u8>, Vec<u8>), CodecError> {
    let start = worker_key(g, REGISTRATION_TAG, scope, &[])?;
    let end = crate::state_model::prefix_upper_bound(&start)?;
    Ok((start, end))
}
pub fn retired_identity_key(
    g: u64,
    scope: &[u8],
    identity: &WorkerIdentity,
) -> Result<Vec<u8>, CodecError> {
    identity.validate()?;
    worker_key(
        g,
        RETIRED_TAG,
        scope,
        &[
            identity.worker_id.as_bytes(),
            identity.admission_domain_id.as_bytes(),
            identity.incarnation_id.as_bytes(),
        ],
    )
}
pub fn worker_budget_key(g: u64, scope: &[u8]) -> Result<Vec<u8>, CodecError> {
    worker_key(g, BUDGET_TAG, scope, &[])
}
pub fn actual_record_bytes(key: &[u8], value: &[u8]) -> Result<u64, CodecError> {
    u64::try_from(
        key.len()
            .checked_add(value.len())
            .ok_or(CodecError::Bounds)?,
    )
    .map_err(|_| CodecError::Bounds)
}
pub const fn max_worker_key_bytes() -> usize {
    9 + 2 + 2 + 128 + 2 + 128 * 4 + 2 + 36 + 2 + 36
}
