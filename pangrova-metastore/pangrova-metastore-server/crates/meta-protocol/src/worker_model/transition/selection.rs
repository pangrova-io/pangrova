//! Lifecycle changes and the exact registration commitment for a successful transition.
use super::super::command::WorkerCommand;
use super::super::identity::WorkerFence;
use super::super::intent::{RegisterMode, WorkerAction};
use super::super::lease::{WorkerLifecycle, WorkerRetiredIdentity};
use super::super::member::{MemberEncoding, WorkerMember};
use super::super::receipt::{WorkerOutcome, WorkerReceipt, WorkerRejection};
use super::{WorkerInput, WorkerPlan};
use crate::codec::CodecError;

use super::admission::{admit_encoded, admit_plan};

fn member_outcome(m: &WorkerMember, encoding: &MemberEncoding) -> WorkerOutcome {
    WorkerOutcome::Member {
        fence: m.fence.clone(),
        lifecycle: m.lifecycle.clone(),
        registered_at: m.registered_at,
        expires_at: m.expires_at,
        registration_payload_sha256: encoding.registration_payload_sha256,
        registration_revision: m.registration_revision,
        registration_record_sha256: encoding.lease.registration_record_sha256,
        qualified_worker_pool_id: m.qualified_worker_pool_id.clone(),
    }
}

pub(super) fn select_change(
    input: WorkerInput<'_>,
    cmd: &WorkerCommand,
    revision: u64,
) -> Result<WorkerPlan, CodecError> {
    let current = input.current;
    let reject = |reason| {
        admit_plan(
            input,
            cmd,
            WorkerPlan::rejection(cmd, revision, reason, true),
        )
    };
    let live = current
        .is_some_and(|m| cmd.observed_at < m.expires_at && m.lifecycle != WorkerLifecycle::Retired);
    let (registration, fence, registered, lease, lifecycle, retired) = match &cmd.intent.action {
        WorkerAction::Register {
            mode,
            expected,
            registration,
            lease_millis,
        } => {
            if current.map(|m| &m.fence) != expected.as_ref() {
                return reject(if current.is_none() {
                    WorkerRejection::Absent
                } else {
                    WorkerRejection::Fenced
                });
            }
            match current {
                None => (
                    registration,
                    WorkerFence {
                        identity: cmd.intent.identity.clone(),
                        generation: 1,
                        token: 1,
                    },
                    cmd.observed_at,
                    *lease_millis,
                    WorkerLifecycle::Registered,
                    None,
                ),
                Some(old) if matches!(mode, RegisterMode::Refresh) => {
                    if !live
                        || old.fence.identity != cmd.intent.identity
                        || old.registration.stage != registration.stage
                    {
                        return reject(WorkerRejection::Fenced);
                    }
                    {
                        let next_lifecycle = if old.lifecycle == WorkerLifecycle::Ready
                            && old.registration != *registration
                        {
                            WorkerLifecycle::Registered
                        } else {
                            old.lifecycle.clone()
                        };
                        (
                            registration,
                            old.fence.clone(),
                            old.registered_at,
                            *lease_millis,
                            next_lifecycle,
                            None,
                        )
                    }
                }
                Some(old) => {
                    if !matches!(mode, RegisterMode::Replace)
                        || old.fence.identity == cmd.intent.identity
                    {
                        return reject(WorkerRejection::Fenced);
                    }
                    let (Some(generation), Some(token)) = (
                        old.fence.generation.checked_add(1),
                        old.fence.token.checked_add(1),
                    ) else {
                        return reject(WorkerRejection::Capacity);
                    };
                    (
                        registration,
                        WorkerFence {
                            identity: cmd.intent.identity.clone(),
                            generation,
                            token,
                        },
                        cmd.observed_at,
                        *lease_millis,
                        WorkerLifecycle::Registered,
                        if input.displaced_retired_identity.is_some() {
                            None
                        } else {
                            Some(WorkerRetiredIdentity {
                                fence: old.fence.clone(),
                                retired_revision: revision,
                            })
                        },
                    )
                }
            }
        }
        WorkerAction::Renew {
            expected,
            lease_millis,
        } => {
            let Some(old) = current else {
                return reject(WorkerRejection::Absent);
            };
            if !live || &old.fence != expected {
                return reject(WorkerRejection::Fenced);
            }
            (
                &old.registration,
                old.fence.clone(),
                old.registered_at,
                *lease_millis,
                old.lifecycle.clone(),
                None,
            )
        }
        WorkerAction::MarkReady {
            expected,
            registration_revision,
            registration_record_sha256,
        } => {
            let Some(old) = current else {
                return reject(WorkerRejection::Absent);
            };
            if !live || &old.fence != expected {
                return reject(WorkerRejection::Fenced);
            }
            if old.lifecycle == WorkerLifecycle::Draining {
                return reject(WorkerRejection::InvalidTransition);
            }
            let lease = old.lease_record()?;
            if old.registration_revision != *registration_revision
                || &lease.registration_record_sha256 != registration_record_sha256
            {
                return reject(WorkerRejection::QualificationMismatch);
            }
            (
                &old.registration,
                old.fence.clone(),
                old.registered_at,
                0,
                WorkerLifecycle::Ready,
                None,
            )
        }
        WorkerAction::BeginDrain { expected } => {
            let Some(old) = current else {
                return reject(WorkerRejection::Absent);
            };
            if &old.fence != expected {
                return reject(WorkerRejection::Fenced);
            }
            // Exact self drain may close an already expired lease, never extend it.
            (
                &old.registration,
                old.fence.clone(),
                old.registered_at,
                0,
                WorkerLifecycle::Draining,
                None,
            )
        }
        WorkerAction::Unregister { expected } => {
            let Some(old) = current else {
                return reject(WorkerRejection::Absent);
            };
            if &old.fence != expected {
                return reject(WorkerRejection::Fenced);
            }
            // Administrative membership retirement only. Original task/resource
            // physical drain proof belongs to its exact task/owner lifecycle.
            (
                &old.registration,
                old.fence.clone(),
                old.registered_at,
                0,
                WorkerLifecycle::Retired,
                Some(WorkerRetiredIdentity {
                    fence: old.fence.clone(),
                    retired_revision: revision,
                }),
            )
        }
    };
    if lease > input.worker_budget.max_lease_millis {
        return reject(WorkerRejection::Capacity);
    }
    let expires = if lease == 0 {
        current.ok_or(CodecError::Inconsistent)?.expires_at
    } else {
        cmd.observed_at
            .checked_add_millis(u64::try_from(lease).map_err(|_| CodecError::Bounds)?)?
    };
    // Live refresh and renewal never shorten an already committed deadline.
    let expires_at = if live && current.is_some_and(|m| m.fence == fence) {
        expires.max(current.unwrap().expires_at)
    } else {
        expires
    };
    let registration_changed =
        current.is_none_or(|old| &old.registration != registration || old.fence != fence);
    let registration_revision = if registration_changed {
        revision
    } else {
        current.unwrap().registration_revision
    };
    let member = WorkerMember {
        registration: registration.clone(),
        fence,
        lifecycle,
        registered_at: registered,
        expires_at,
        revision,
        registration_revision,
        qualified_worker_pool_id: input.qualified_worker_pool_id.map(str::to_owned),
    };

    let encoding = member.encoding()?;
    let outcome = member_outcome(&member, &encoding);
    let receipt = WorkerReceipt {
        identity: cmd.intent.identity.clone(),
        operation_id: cmd.intent.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
        absolute_deadline: cmd.intent.absolute_deadline,
        outcome,
    };

    let encoded_receipt = match receipt.encode(input.receipt_budget.max_receipt_payload as usize) {
        Ok(encoded) => encoded,
        Err(CodecError::Bounds) => return reject(WorkerRejection::Capacity),
        Err(other) => return Err(other),
    };
    let Some(budget) = input.worker_budget.admit(
        &cmd.intent.scope_id,
        current,
        &encoding,
        registration_changed,
        retired.as_ref(),
    )?
    else {
        return reject(WorkerRejection::Capacity);
    };
    let plan = WorkerPlan {
        changed: Some(member),
        retired,
        registration_changed,
        persist_receipt: true,
        new_clock_floor: Some(cmd.observed_at),
        new_receipt_budget: None,
        new_worker_budget: (budget != *input.worker_budget).then_some(budget),
        receipt,
    };
    admit_encoded(input, cmd, plan, &encoded_receipt)
}
