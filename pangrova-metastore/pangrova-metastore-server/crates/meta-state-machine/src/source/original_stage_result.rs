//! Derive the existing Stage intent from the original elected execution and a live Worker's native result.
//! This is not a separate ledger. The ordinary stage apply rechecks the complete proof after replication.
use super::*;
use meta_protocol::source::{
    prepare::{SourcePrepareAction, SourcePrepareIntent},
    stage::{
        inventory::SlotState,
        result::OriginalStageResult,
        state::{SourceStageAction as A, SourceStageIntent},
    },
    task::OriginalTaskSource,
};
pub fn prepare_original_stage_result(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    r: &OriginalStageResult,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<SourceStageIntent>> {
    if r.validate().is_err() || now >= r.absolute_deadline {
        return Ok(None);
    }
    let mut s = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    let Some(SourceCell::TaskPlan(plan)) =
        s.source(published::original_task_plan_key(g, &r.execution_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Allocated(a)) =
        s.source(published::original_reservation_key(g, &r.fingerprint).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Stage(stage)) =
        s.source(published::original_stage_key(g, &r.fingerprint).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Journal(j)) =
        s.source(published::original_journal_key(g, &r.execution_id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Head(head))=s.source(published::source_head_key(g,&a.source).map_err(err)?)? else{return Ok(None);};
    let sql_parent=if a.base_version==0 {
        matches!(&plan.source,OriginalTaskSource::LanceGenesis(id) if id==&a.source) && s.original_lance_genesis(&head)?.is_some()
    } else {
        plan.source.lance().ok()==Some(&a.source) && !matches!(&plan.source,OriginalTaskSource::LanceGenesis(_))
            && s.original_retained_task(&plan.authority,&head,now)? && s.positive_sql_blob(&head,now)?
    };
    if !sql_parent || head.version!=a.base_version || head.head_revision!=a.base_head_revision
        || a.execution_id != r.execution_id
        || plan.execution != r.execution_id
        || j.fingerprint != r.fingerprint
        || j.commitment().map_err(err)? != a.exact_elected_journal_sha256
        || stage.issue.allocation_sha256 != a.commitment().map_err(err)?
        || stage.fingerprint != r.fingerprint
    {
        return Ok(None);
    }
    let verifier = if r.action == 5 {
        let Some(ordinal) = r.ordinal else {
            return Ok(None);
        };
        let Some(SourceCell::StageSlot(slot)) =
            s.source(published::original_stage_slot_key(g, &r.fingerprint, ordinal).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Some(v) = slot.verifier else {
            return Ok(None);
        };
        if v.certificate_sha256 == stage.issue.producer.certificate_sha256
            || v.fence.identity == stage.issue.producer.fence.identity
        {
            return Ok(None);
        }
        Some(v)
    } else {
        None
    };
    let (worker, invocation) = if let Some(v) = verifier.as_deref() {
        (v, &stage.issue.invocation_id)
    } else if r.action == 9 {
        let Some(o) = stage.observer.as_ref() else {
            return Ok(None);
        };
        (&o.observer, &o.invocation_id)
    } else {
        (&stage.issue.producer, &stage.issue.invocation_id)
    };
    if invocation != &r.invocation
        || worker.certificate_sha256 != transport.certificate_sha256
        || worker.enrollment_revision != transport.enrollment_revision
    {
        return Ok(None);
    }
    // Use the original elected cohort's earliest hard deadline, never a newer lease/timeout.
    let mut deadline = None;
    for &(st, p) in &plan.partitions {
        let Some(SourceCell::TaskPartition(part)) = s.source(
            published::original_task_partition_key(g, &r.execution_id, st, p).map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let Some(SourceCell::Task(task)) = s.source(
            published::original_task_key(g, &r.execution_id, &part.task_id).map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        if !part.issued
            || part.require_task(&task).is_err()
            || task.require_plan(&plan).is_err()
            || task.terminal.is_none()
        {
            return Ok(None);
        }
        deadline = Some(deadline.map_or(task.deadline_epoch_ms, |d: u64| {
            d.min(task.deadline_epoch_ms)
        }));
    }
    let deadline_ms = i128::from(r.absolute_deadline.epoch_second) * 1000
        + i128::from(r.absolute_deadline.nano / 1_000_000);
    if deadline.map(i128::from) != Some(deadline_ms)
        || r.absolute_deadline.nano % 1_000_000 != 0
        || s.exhausted
    {
        return Ok(None);
    }
    let original_response = r.response.clone();
    let action = match r.action {
        2 => A::Initial { original_response },
        6 => A::Finalize { original_response },
        7 => A::Retire { original_response },
        9 => A::ObserveCandidate { original_response },
        4 | 5 => {
            let Some(ordinal) = r.ordinal else {
                return Ok(None);
            };
            let Some(SourceCell::StageSlot(slot)) = s.source(
                published::original_stage_slot_key(g, &r.fingerprint, ordinal).map_err(err)?,
            )?
            else {
                return Ok(None);
            };
            if slot.ordinal != ordinal || slot.fingerprint != r.fingerprint {
                return Ok(None);
            }
            let original_start_sha256 = match slot.state {
                SlotState::Started {
                    original_start_sha256,
                }
                | SlotState::Acknowledged {
                    original_start_sha256,
                    ..
                }
                | SlotState::Verified {
                    original_start_sha256,
                    ..
                } => original_start_sha256,
                SlotState::Reserved => return Ok(None),
            };
            if r.action == 4 {
                A::Ack {
                    ordinal,
                    original_start_sha256,
                    original_response,
                }
            } else {
                A::Verify {
                    ordinal,
                    original_start_sha256,
                    original_response,
                }
            }
        }
        _ => return Ok(None),
    };
    let write = SourcePrepareIntent {
        source: a.source,
        execution_scope_id: plan.execution_scope.clone(),
        execution_id: r.execution_id.clone(),
        principal: plan.principal.clone(),
        owner_id: plan.owner.clone(),
        owner_incarnation: plan.owner_incarnation.clone(),
        fence: plan.fence,
        coordinator_certificate_sha256: plan.coordinator_certificate_sha256,
        coordinator_enrollment_revision: plan.coordinator_enrollment_revision,
        fingerprint: r.fingerprint,
        expected_base_head_revision: a.base_head_revision,
        expected_base_version: a.base_version,
        exact_elected_journal_sha256: a.exact_elected_journal_sha256,
        action: SourcePrepareAction::Allocate,
    };
    Ok((!s.exhausted).then_some(SourceStageIntent {
        write,
        accepted_actor_certificate_sha256: worker.certificate_sha256,
        action,
    }))
}

impl Selected<'_, '_> {
    pub(super) fn original_stage_verifier(
        &mut self,
        fingerprint: &meta_protocol::index::Hash,
        action: &A,
    ) -> io::Result<Option<Box<meta_protocol::source::stage::StageWorker>>> {
        match action {
            A::Start { verifier, .. } => Ok(verifier.clone()),
            A::Verify { ordinal, .. } => match self.source(
                published::original_stage_slot_key(self.generation, fingerprint, *ordinal)
                    .map_err(err)?,
            )? {
                Some(SourceCell::StageSlot(slot)) => Ok(slot.verifier),
                _ => Ok(None),
            },
            _ => Ok(None),
        }
    }
}
