//! Typed hard Worker membership transition for the selected Meta scope.
//! The service must authenticate the process and validate the actual canonical
//! capability inventory before proposing a command. This module grants no
//! credentials, makes no local clock reads, and contains no soft telemetry.

pub mod telemetry;

use crate::codec::CodecError;

mod authority;
mod budget;
mod codec;
mod command;
mod identity;
mod intent;
mod lease;
mod member;
mod receipt;
mod registration;
mod registry;
mod snapshot;
mod transition;

pub use authority::WorkerAdmissionAuthority;
pub use budget::WorkerRegistryBudget;
pub use command::WorkerCommand;
pub(crate) use identity::canonical_uuid;
pub use identity::{WorkerFence, WorkerIdentity};
pub use intent::{RegisterMode, WorkerAction, WorkerIntent};
pub use lease::{WorkerLeaseRecord, WorkerLifecycle, WorkerRetiredIdentity};
pub use member::{WorkerMember, WorkerRegistrationRecord};
pub use receipt::{
    require_full_worker_receipt_policy, WorkerOutcome, WorkerReceipt, WorkerRejection,
    MAX_WORKER_MEMBER_RECEIPT_PAYLOAD, MAX_WORKER_MEMBER_RECEIPT_STORAGE,
    MIN_WORKER_RECEIPT_PAYLOAD,
};
pub use registration::{StageMode, StagePreparation, WorkerRegistration, WorkerShuffle};
pub use registry::{
    actual_record_bytes, lease_key, lease_key_by_id, max_worker_key_bytes, registration_key,
    registration_key_by_id, registration_range, retired_identity_key, worker_budget_key,
};
pub use snapshot::{validate_worker_relative_record, WorkerRelativeRecord, WorkerRelativeValue};
pub use transition::{plan_worker_mutation, WorkerInput, WorkerPlan};

const MAX_METADATA: usize = 1_048_576;
const MAX_INVENTORY: usize = 3_145_728;
/// Existing canonical Worker intent decoder ceiling, also the sealed cold intent cap.
pub const MAX_WORKER_INTENT_BYTES: usize = MAX_METADATA + MAX_INVENTORY + 32_768;
pub const FEATURE_WORKER_REGISTRY: u64 = 2;

/// One initial system registry owner per cluster. The trusted directory
/// must bind this scope to exactly one actual group; no arbitrary sharding.
pub const WORKER_REGISTRY_SCOPE: &[u8] = b"system/worker-registry/v1";
pub fn require_worker_registry_scope(scope: &[u8]) -> Result<(), CodecError> {
    if scope != WORKER_REGISTRY_SCOPE {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

pub const MAX_WORKER_STATIC_PAYLOAD: usize = MAX_METADATA + MAX_INVENTORY + 32_768;
pub const MAX_WORKER_SMALL_PAYLOAD: usize = 8192;

#[cfg(test)]
mod tests;
