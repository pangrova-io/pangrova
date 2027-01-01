// SPDX-License-Identifier: Apache-2.0
//! Select the committed planning seal or one outstanding group. The run ID
//! locates state, but only the table term, owner, dispatch and Worker can admit it.
use super::{
    err, io, prior, InstantValue, MetaScopeRoute, Selected, SelectedWorkerExecutionProof,
    SourceTransportActor, WorkerExecutionProofIntent,
};
use crate::source::{journal, maintenance};
use meta_capability::original_v2::pangrova::protocol::v2::{Checksum, ProtocolVersion};
use meta_common::digest::sha256;
use meta_protocol::{
    source::{
        compaction::{uuid, PageId},
        maintenance::{run_key, Cell, Run},
        task::{
            decode_canonical_attempt,
            frames::{encode_task_admission_seal, TaskAdmissionSealRequest},
        },
    },
    task::window::{
        task_window_root_key, task_window_slot_key, TaskWindowAttemptState, TaskWindowIdentity,
        TaskWindowRoot, TaskWindowSinkContract, TaskWindowSlot, TaskWindowState,
    },
};

pub(super) fn run_id(intent: &WorkerExecutionProofIntent) -> Option<[u8; 16]> {
    if !intent.task_id.starts_with("compact-")
        && !intent.task_id.starts_with("lance-recorded-planning-")
        && !intent.task_id.starts_with("lance-finalization-")
    {
        return None;
    }
    maintenance::run_id(&intent.execution)
}

fn window(
    s: &mut Selected<'_, '_>,
    run: &Run,
    task: &str,
) -> io::Result<Option<TaskWindowIdentity>> {
    if let Some(suffix) = task.strip_prefix(&format!("lance-finalization-{}-", uuid(&run.run))) {
        let role = match suffix.split_once('-') {
            Some(("1", _)) => 1,
            Some(("2", _)) => 2,
            _ => return Ok(None),
        };
        let id = PageId {
            table: run.table,
            run: run.run,
            epoch: run.epoch,
            ordinal: 0,
        };
        return id.finalization_window(role).map(Some).map_err(err);
    }
    let page = maintenance::latest_compaction_page(s, run)?;
    if task == format!("lance-recorded-planning-{}", uuid(&run.run)) {
        if page.is_some() {
            return Ok(None);
        }
        let id = PageId {
            table: run.table,
            run: run.run,
            epoch: run.epoch,
            ordinal: 0,
        };
        return id.planning_window().map(Some).map_err(err);
    }
    let Some(page) = page.filter(|v| v.settled.is_none()) else {
        return Ok(None);
    };
    let Some(offset) = page
        .attempts
        .iter()
        .position(|id| task == format!("compact-{}", uuid(id)))
    else {
        return Ok(None);
    };
    page.id
        .window(page.id.ordinal + offset as u64)
        .map(Some)
        .map_err(err)
}

// The planner stores the seal as its whole roster. A group stores the complete
// task and journal time instead, so reconstruct its canonical v2 seal from
// the committed expiry, request digest and exact, independently verified attempt.
fn matches_seal(intent: &WorkerExecutionProofIntent, expiry: InstantValue) -> io::Result<bool> {
    if expiry.epoch_second < 0 || expiry.nano % 1_000_000 != 0 {
        return Ok(false);
    }
    let Some(ms) = (expiry.epoch_second as u64)
        .checked_mul(1000)
        .and_then(|ms| ms.checked_add(u64::from(expiry.nano / 1_000_000)))
    else {
        return Ok(false);
    };
    let Ok(attempt) =
        decode_canonical_attempt(&intent.canonical_attempt_body, &intent.attempt_sha256)
    else {
        return Ok(false);
    };
    let seal = TaskAdmissionSealRequest {
        protocol: Some(ProtocolVersion {
            major: 2,
            minor: 0,
            rollout_epoch: "ai-native-function-resource-r3".into(),
            descriptor_set_sha256: meta_capability::runtime_descriptor_sha256()
                .map_err(err)?
                .to_vec(),
        }),
        attempt: Some(attempt),
        canonical_request_checksum: Some(Checksum {
            algorithm: 1,
            digest: intent.request_sha256.to_vec(),
        }),
        deadline_epoch_ms: ms,
    };
    Ok(sha256(&encode_task_admission_seal(&seal)) == intent.seal_sha256)
}

pub(super) fn read(
    s: &mut Selected<'_, '_>,
    id: [u8; 16],
    source: &MetaScopeRoute,
    execution: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    transport: &SourceTransportActor,
    now: InstantValue,
    seal_only: bool,
) -> io::Result<Option<SelectedWorkerExecutionProof>> {
    let g = s.generation;
    let Some(Cell::Run(run)) = s.maintenance_cell(run_key(g, &id).map_err(err)?)? else {
        return Ok(None);
    };
    if !run.worker
        || run.run != id
        || run.terminal.is_some()
        || run.fence() != intent.fencing_token
        || run.detail("compaction_owner_id") != intent.owner_id
        || run.detail("compaction_owner_incarnation") != intent.owner_incarnation
        || !s.current_scope_clock(&source.scope_id, now)?
    {
        return Ok(None);
    }
    let Some((_, anchor)) = s.execution_anchor(&intent.execution, |_| true)? else {
        return Ok(None);
    };
    if anchor.query_tenant.as_deref() != Some(run.tenant.as_str())
        || anchor.quality_parent.is_some()
        || anchor.retired
        || anchor.coordinator_work_pending()
        || anchor.anchor.acquired_at > now
        || anchor.anchor.expires_at <= now
        || !s.current_scope_clock(&execution.scope_id, now)?
    {
        return Ok(None);
    }
    let Some(run_deadline) = run
        .detail("compaction_deadline_ms")
        .parse::<i64>()
        .ok()
        .filter(|ms| *ms > 0)
    else {
        return Ok(None);
    };
    let deadline = InstantValue {
        epoch_second: run_deadline / 1000,
        nano: (run_deadline % 1000) as u32 * 1_000_000,
    };
    let Some(identity) = window(s, &run, &intent.task_id)? else {
        return Ok(None);
    };
    let Some((page, group)) = PageId::from_window(&identity).map_err(err)? else {
        return Ok(None);
    };
    let successor =
        seal_only && anchor.recovery_drain_state == 1 && anchor.anchor.fencing_token > run.fence();
    let until = if successor {
        if !s.table_term_ended(page.term(), run.epoch, now)? {
            return Ok(None);
        }
        anchor.anchor.expires_at
    } else {
        if anchor.recovery_drain_state != 0
            || anchor.anchor.fencing_token != run.fence()
            || anchor.anchor.owner_id != intent.owner_id
            || anchor.anchor.owner_incarnation != intent.owner_incarnation
        {
            return Ok(None);
        }
        let Some(term) = s.leadership(source, page.term(), run.epoch, now)? else {
            return Ok(None);
        };
        if term.holder.identity.coordinator_id != intent.owner_id
            || term.holder.identity.incarnation != intent.owner_incarnation
        {
            return Ok(None);
        }
        term.valid_through
    };
    let Some(raw) = s.get(task_window_root_key(g, &identity).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(revision, s.previous)?;
    if root.identity != identity
        || root.owner_fence.owner_id != intent.owner_id
        || root.owner_fence.owner_incarnation != intent.owner_incarnation
        || root.owner_fence.fencing_token != intent.fencing_token
        || root.quota.scope_fence.require_route(execution).is_err()
        || root.state != TaskWindowState::Open
        || !seal_only && root.expiry <= now
        || root.expiry > deadline
        || root.released
        || root.quota.slot_count != 1
        || root.quota.reserved_credits != 1
        || root.roster.expected_slots != 1
        || root.slots_reserved != 1
        || root.credits_used != 1
        || root.roster.manifest.content_sha256 != root.roster.plan_roster_sha256
        || (PageId::is_planning(&identity) || PageId::is_finalization(&identity))
            && root.roster.plan_roster_sha256 != intent.seal_sha256
        || !matches_seal(intent, root.expiry)?
    {
        return Ok(None);
    }
    let raw = s
        .get(task_window_slot_key(g, &identity, 0).map_err(err)?)?
        .ok_or_else(|| err("missing compaction dispatch slot"))?;
    let (slot_revision, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
    if slot_revision != revision || slot.identity != identity || slot.slot_index != 0 {
        return Err(err("inconsistent compaction dispatch slot"));
    }
    root.validate_with_slots(std::slice::from_ref(&slot))
        .map_err(err)?;
    let [attempt] = slot.attempts.as_slice() else {
        return Ok(None);
    };
    let Some(dispatch) = &attempt.dispatch else {
        return Ok(None);
    };
    let Some(endpoint) = &dispatch.worker else {
        return Ok(None);
    };
    if slot.sink != TaskWindowSinkContract::ExternalWrites
        || slot.task_id != intent.task_id
        || slot.roster_entry_sha256 != intent.attempt_sha256
        || attempt.state != TaskWindowAttemptState::Dispatched
        || attempt.attempt_id != intent.attempt_sha256[..16]
        || dispatch.request_checksum != intent.request_sha256
        || dispatch.worker_incarnation_sha256 != root.roster.participant_set_sha256
    {
        return Ok(None);
    }
    if PageId::is_finalization(&identity) {
        let role = u8::try_from(group).map_err(err)?;
        let Some(assignment) = crate::source::apply::compaction::lance::active(s, &page, role)?
        else {
            return Ok(None);
        };
        if assignment.task_id != intent.task_id
            || assignment.deadline != root.expiry
            || assignment.seal_sha256 != intent.seal_sha256
            || assignment.worker_id != endpoint.worker_id
            || assignment.worker_incarnation_sha256 != dispatch.worker_incarnation_sha256
        {
            return Ok(None);
        }
    }
    let Some((worker, participant)) =
        journal::ready_worker(s, transport, source, intent, &endpoint.worker_id, now)?
    else {
        return Ok(None);
    };
    if participant != dispatch.worker_incarnation_sha256
        || !s.ready_target(execution, now, endpoint, participant)?
        || s.exhausted
    {
        return Ok(None);
    }
    let expiry = if seal_only {
        until
    } else {
        until.min(root.expiry)
    };
    if successor
        && !crate::task::window::compaction_successor(
            &meta_protocol::task::window::TaskWindowSnapshot {
                root,
                slots: vec![slot],
                root_revision: revision,
            },
            &anchor,
        )
    {
        return Ok(None);
    }
    Ok(Some(SelectedWorkerExecutionProof {
        original_frame_policy: None,
        write_head: None,
        ordinary_scalar_input: None,
        lance_quality_input: None,
        protected_lance_input: None,
        materialization_reader: None,
        materialization_empty_declaration: None,
        materialization_native_input:None, shuffle_iceberg_native_input:None,
        expires_at: expiry.min(anchor.anchor.expires_at).min(worker.expires_at),
        task_revision: revision,
        worker_enrollment_revision: transport.enrollment_revision,
        worker_registration_revision: worker.registration_revision,
        execution_route: execution.clone(),
        worker_fence: worker.fence,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_capability::original_v2::pangrova::protocol::v2::{
        ExecutionOwnerIdentity, WorkerExecutionIdentity,
    };
    use meta_protocol::source::task::{canonical_attempt, frames::TaskAttemptId};

    #[test]
    fn only_same_original_compaction_seal_and_expiry_are_valid() {
        let execution = uuid(&[11; 16]);
        let task_id = format!("compact-{}", uuid(&[19; 16]));
        let attempt = TaskAttemptId {
            query_or_job_id: execution.clone(),
            task_id: task_id.clone(),
            control_epoch: 7,
            plan_epoch: 1,
            fencing_token: 11,
            execution_owner: Some(ExecutionOwnerIdentity {
                owner_id: "owner".into(),
                owner_incarnation: "process".into(),
                fencing_token: 3,
            }),
            worker_execution_identity: Some(WorkerExecutionIdentity {
                admission_domain_id: uuid(&[12; 16]),
                incarnation_id: uuid(&[13; 16]),
            }),
            ..Default::default()
        };
        let original = canonical_attempt(&attempt);
        let seal = TaskAdmissionSealRequest {
            protocol: Some(ProtocolVersion {
                major: 2,
                minor: 0,
                rollout_epoch: "ai-native-function-resource-r3".into(),
                descriptor_set_sha256: meta_capability::runtime_descriptor_sha256()
                    .unwrap()
                    .to_vec(),
            }),
            attempt: Some(attempt),
            canonical_request_checksum: Some(Checksum {
                algorithm: 1,
                digest: vec![5; 32],
            }),
            deadline_epoch_ms: 12345,
        };
        let expiry = InstantValue {
            epoch_second: 12,
            nano: 345_000_000,
        };
        let mut intent = WorkerExecutionProofIntent {
            execution,
            task_id,
            owner_id: "owner".into(),
            owner_incarnation: "process".into(),
            fencing_token: 3,
            attempt_sha256: sha256(&original),
            canonical_attempt_body: original,
            request_sha256: [5; 32],
            seal_sha256: sha256(&encode_task_admission_seal(&seal)),
            original_control_epoch: 7,
        };
        assert_eq!(run_id(&intent), Some([11; 16]));
        assert!(matches_seal(&intent, expiry).unwrap());
        assert!(!matches_seal(
            &intent,
            InstantValue {
                nano: 344_000_000,
                ..expiry
            }
        )
        .unwrap());
        assert!(!matches_seal(
            &intent,
            InstantValue {
                nano: 345_001_000,
                ..expiry
            }
        )
        .unwrap());
        intent.request_sha256[0] ^= 1;
        assert!(!matches_seal(&intent, expiry).unwrap());
        intent.request_sha256[0] ^= 1;
        intent.canonical_attempt_body[0] ^= 1;
        assert!(!matches_seal(&intent, expiry).unwrap());
        intent.task_id = "unrelated".into();
        assert!(run_id(&intent).is_none());
    }

    #[test]
    fn planning_and_group_zero_cannot_share_the_same_dispatch() {
        let mut page = PageId {
            run: [4; 16],
            table: [8; 16],
            epoch: 5,
            ordinal: 0,
        };
        let planning = page.planning_window().unwrap();
        let group = page.window(0).unwrap();
        assert_ne!(planning, group);
        assert_eq!(
            PageId::from_window(&planning).unwrap(),
            Some((page.clone(), 0))
        );
        assert!(PageId::is_planning(&planning));
        assert!(!PageId::is_planning(&group));
        assert!(page.finalization_window(0).is_err());
        assert!(page.finalization_window(3).is_err());
        for role in [1, 2] {
            let id = page.finalization_window(role).unwrap();
            assert!(PageId::is_finalization(&id));
            assert!(!PageId::is_planning(&id));
            assert_ne!(id, page.window(u64::from(role)).unwrap());
            assert_eq!(
                PageId::from_window(&id).unwrap(),
                Some((page.clone(), u64::from(role)))
            );
        }
        page.ordinal = 1;
        assert!(page.planning_window().is_err());
        assert!(page.finalization_window(1).is_err());
    }
}
