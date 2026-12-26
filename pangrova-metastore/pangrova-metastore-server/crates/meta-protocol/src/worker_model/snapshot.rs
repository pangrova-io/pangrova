//! Family, key and revision checks for generation-relative Worker records.
use super::budget::WorkerRegistryBudget;
use super::identity::read_identity;
use super::lease::{WorkerLeaseRecord, WorkerRetiredIdentity};
use super::member::WorkerRegistrationRecord;
use super::registry::{
    actual_record_bytes, lease_key, registration_key, retired_identity_key, worker_budget_key,
    BUDGET_TAG, LEASE_TAG, REGISTRATION_TAG, RETIRED_TAG,
};
use super::require_worker_registry_scope;
use crate::codec::{CodecError, Cursor};
use crate::command_model::{read_frame, read_text};
use crate::state_model;

#[derive(Debug)]
pub enum WorkerRelativeValue {
    Registration(WorkerRegistrationRecord),
    Lease(WorkerLeaseRecord),
    Retired(WorkerRetiredIdentity),
    Budget(WorkerRegistryBudget),
}
#[derive(Debug)]
pub struct WorkerRelativeRecord {
    pub scope_id: Vec<u8>,
    pub revision: u64,
    pub value: WorkerRelativeValue,
    pub storage_bytes: u64,
}
/// Validate one canonical worker record from the selected generation-relative
/// snapshot. Family is part of its ownership: static/lease/policy in State,
/// retired identity in Auxiliary. Receipt remains the shared exact receipt key.
pub fn validate_worker_relative_record(
    auxiliary: bool,
    key: &[u8],
    value: &[u8],
) -> Result<WorkerRelativeRecord, CodecError> {
    let mut c = Cursor::new(key);
    let kind = c.u8()?;
    if c.u8()? != 1 {
        return Err(CodecError::NonCanonical);
    }
    let scope_id = read_frame(&mut c, 128)?;
    require_worker_registry_scope(&scope_id)?;
    let (canonical, revision, value_type) = match (kind, auxiliary) {
        (REGISTRATION_TAG, false) => {
            let id = read_text(&mut c)?;
            let v = WorkerRegistrationRecord::decode(value)?;
            if id != v.fence.identity.worker_id {
                return Err(CodecError::Inconsistent);
            }
            (
                registration_key(1, &scope_id, &v.fence.identity)?,
                v.revision,
                WorkerRelativeValue::Registration(v),
            )
        }
        (LEASE_TAG, false) => {
            let id = read_text(&mut c)?;
            let v = WorkerLeaseRecord::decode(value)?;
            if id != v.fence.identity.worker_id {
                return Err(CodecError::Inconsistent);
            }
            (
                lease_key(1, &scope_id, &v.fence.identity)?,
                v.revision,
                WorkerRelativeValue::Lease(v),
            )
        }
        (RETIRED_TAG, true) => {
            let id = read_identity(&mut c)?;
            let v = WorkerRetiredIdentity::decode(value)?;
            if id != v.fence.identity {
                return Err(CodecError::Inconsistent);
            }
            (
                retired_identity_key(1, &scope_id, &id)?,
                v.retired_revision,
                WorkerRelativeValue::Retired(v),
            )
        }
        (BUDGET_TAG, false) => {
            let (rev, v) = WorkerRegistryBudget::decode(value)?;
            (
                worker_budget_key(1, &scope_id)?,
                rev,
                WorkerRelativeValue::Budget(v),
            )
        }
        _ => return Err(CodecError::Kind),
    };
    c.finish()?;
    if canonical
        .strip_prefix(state_model::generation_prefix(1)?.as_slice())
        .ok_or(CodecError::Inconsistent)?
        != key
    {
        return Err(CodecError::NonCanonical);
    }
    let storage_bytes = actual_record_bytes(&canonical, value)?;
    Ok(WorkerRelativeRecord {
        scope_id,
        revision,
        value: value_type,
        storage_bytes,
    })
}
