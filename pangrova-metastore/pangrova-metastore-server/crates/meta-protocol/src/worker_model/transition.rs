//! One pinned membership transition. Check replay and fencing before selecting a change.
use super::budget::{retired_storage_bytes, WorkerRegistryBudget};
use super::command::WorkerCommand;
use super::lease::{WorkerLifecycle, WorkerRetiredIdentity};
use super::member::WorkerMember;
use super::receipt::{WorkerReceipt, WorkerRejection, MIN_WORKER_RECEIPT_PAYLOAD};
use crate::codec::{CodecError, InstantValue};
use crate::command_model::MetaScopeRoute;
use crate::state_model::ReceiptBudget;

mod admission;
mod selection;
use admission::admit_plan;
use selection::select_change;

pub struct WorkerPlan {
    pub changed: Option<WorkerMember>,
    pub retired: Option<WorkerRetiredIdentity>,
    pub registration_changed: bool,
    pub receipt: WorkerReceipt,
    // Only a newly applied accepted or deterministic rejection for this exact
    // route can store its receipt. Replay, conflict, stale route do not replace.
    pub persist_receipt: bool,
    pub new_clock_floor: Option<InstantValue>,
    pub new_receipt_budget: Option<ReceiptBudget>,
    pub new_worker_budget: Option<WorkerRegistryBudget>,
}
#[derive(Clone, Copy)]
pub struct WorkerInput<'a> {
    // Exact selected root enrollment, never submitted in the Worker intent.
    pub qualified_worker_pool_id: Option<&'a str>,
    pub route: &'a MetaScopeRoute,
    pub activation_version: u64,
    pub clock_floor: InstantValue,
    pub current: Option<&'a WorkerMember>,
    pub receipt: Option<&'a WorkerReceipt>,
    // Exact point-read by full incoming identity from the same authoritative view.
    pub prior_retired_identity: Option<&'a WorkerRetiredIdentity>,
    // Existing tombstone for a distinct current predecessor (if already retired).
    pub displaced_retired_identity: Option<&'a WorkerRetiredIdentity>,
    pub receipt_budget: &'a ReceiptBudget,
    pub worker_budget: &'a WorkerRegistryBudget,
}

/// One exact worker row and its operation receipt from the same pinned group
/// view. The caller commits the change, clock and receipt in one original
/// revision batch. Expired rows are retained as high-water fences. Historical
/// receipt replay does not make an expired member current.
pub fn plan_worker_mutation(
    input: WorkerInput<'_>,
    cmd: &WorkerCommand,
    revision: u64,
) -> Result<WorkerPlan, CodecError> {
    cmd.validate()?;
    input.route.validate()?;
    input.clock_floor.validate()?;
    crate::root_directory_model::validate_qualified_worker_pool_id(input.qualified_worker_pool_id)?;
    if input.clock_floor.nano % 1000 != 0 {
        return Err(CodecError::Bounds);
    }
    input.worker_budget.validate()?;
    input.receipt_budget.validate()?;
    let max_receipt_bytes = input.receipt_budget.max_receipt_payload as usize;
    if revision == 0 || max_receipt_bytes < MIN_WORKER_RECEIPT_PAYLOAD {
        return Err(CodecError::Bounds);
    }
    let reject = |reason, persist| WorkerPlan::rejection(cmd, revision, reason, persist);
    if *input.route != cmd.route || input.activation_version != cmd.activation_version {
        return Ok(reject(WorkerRejection::StaleRoute, false));
    }
    if let Some(r) = input.receipt {
        r.canonical_bytes(max_receipt_bytes)?;
        if r.operation_id != cmd.intent.operation_id || r.applied_revision >= revision {
            return Err(CodecError::Inconsistent);
        }

        if r.intent_sha256 != cmd.intent_sha256 {
            return Ok(reject(WorkerRejection::Conflict, false));
        }
        if r.absolute_deadline != cmd.intent.absolute_deadline || r.identity != cmd.intent.identity
        {
            return Err(CodecError::Inconsistent);
        }
        r.require_qualified_pool(input.qualified_worker_pool_id)?;
        return Ok(WorkerPlan {
            changed: None,
            retired: None,
            registration_changed: false,
            receipt: r.clone(),
            persist_receipt: false,
            new_clock_floor: None,
            new_receipt_budget: None,
            new_worker_budget: None,
        });
    }
    if cmd.observed_at < input.clock_floor {
        return Err(CodecError::Inconsistent);
    }
    let current = input.current;
    if let Some(previous) = input.prior_retired_identity {
        if input.worker_budget.used_retired_identities == 0
            || input.worker_budget.used_bytes
                < retired_storage_bytes(&cmd.intent.scope_id, previous)?
        {
            return Err(CodecError::Inconsistent);
        }
        if previous.fence.identity != cmd.intent.identity || previous.retired_revision >= revision {
            return Err(CodecError::Inconsistent);
        }
        if current.is_some_and(|m| {
            m.fence.identity == previous.fence.identity && m.lifecycle != WorkerLifecycle::Retired
        }) {
            return Err(CodecError::Inconsistent);
        }
        return admit_plan(input, cmd, reject(WorkerRejection::Fenced, true));
    }
    if let Some(m) = current {
        m.fence.validate()?;
        m.registration.validate()?;
        m.registered_at.validate()?;
        m.expires_at.validate()?;
        if m.registration.identity != m.fence.identity
            || m.fence.identity.worker_id != cmd.intent.identity.worker_id
            || m.registered_at >= m.expires_at
            || m.registered_at.nano % 1000 != 0
            || m.expires_at.nano % 1000 != 0
            || m.revision == 0
            || m.revision >= revision
            || m.registration_revision == 0
            || m.registration_revision > m.revision
        {
            return Err(CodecError::Inconsistent);
        }
    }
    if current.is_some_and(|m| {
        m.fence.identity == cmd.intent.identity
            && m.qualified_worker_pool_id.as_deref() != input.qualified_worker_pool_id
    }) {
        // An enrolled process is immutable even for static refresh. The root
        // actor authority requires a new process to change pool qualification.
        return admit_plan(
            input,
            cmd,
            reject(WorkerRejection::QualificationMismatch, true),
        );
    }
    if let Some(old) = input.displaced_retired_identity {
        if input.worker_budget.used_retired_identities == 0
            || input.worker_budget.used_bytes < retired_storage_bytes(&cmd.intent.scope_id, old)?
        {
            return Err(CodecError::Inconsistent);
        }
        if old.retired_revision >= revision
            || !current
                .is_some_and(|m| m.fence == old.fence && m.lifecycle == WorkerLifecycle::Retired)
            || old.fence.identity == cmd.intent.identity
        {
            return Err(CodecError::Inconsistent);
        }
    }
    if current.is_some_and(|m| m.lifecycle == WorkerLifecycle::Retired)
        && input.displaced_retired_identity.is_none()
    {
        return Err(CodecError::Inconsistent);
    }

    select_change(input, cmd, revision)
}
