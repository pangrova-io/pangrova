//! Network tasks require a live admission and a purpose-specific signed selection.
//! The transport verifies the Coordinator signature over the complete task and approval.
//! A Worker independently checks its exact request before executing the allowed plan.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::{
        query::QueryOrigin,
        task::{decode_canonical_attempt, TaskFrameRole},
        transport::SourceTransportActor,
    },
    worker::{WorkerIdentity, WorkerLifecycle},
};

mod iceberg;
mod paimon;
mod quality;
mod window;
pub(in crate::source) use quality::quality_expiry;

/// Additional signed fields. The same signature must cover every field of
/// WorkerExecutionProofIntent and the selected purpose, including all three digests.
#[derive(Clone, Debug)]
pub struct ReadTaskApproval {
    /// Name plus digest of the exact deployment, incarnation and configuration version.
    pub embedding: Option<(String, [u8; 32])>,
    pub tenant: String,
    pub principal: String,
    pub acceptance_sha256: [u8; 32],
    pub coordinator_certificate_sha256: [u8; 32],
    pub coordinator_enrollment_revision: u64,
    pub worker_id: String,
    pub expires_at: InstantValue,
    pub external_lance: Option<meta_protocol::source::external::TaskSelection>,
    pub iceberg: Option<Box<meta_protocol::managed::iceberg::IcebergTaskSelection>>,
    pub paimon: Option<Box<meta_protocol::source::paimon::PaimonAppendTarget>>,
    /// Digest of the exact output binding and of the original INSERT authorization.
    pub materialization: Option<meta_protocol::source::materialization::TaskSelection>,
    pub insert: Option<[[u8; 32]; 2]>,
    pub quality: Option<meta_protocol::managed::iceberg::QualityTaskApproval>,
}

impl ReadTaskApproval {
    fn matches(
        &self,
        intent: &WorkerExecutionProofIntent,
        accepted: &journal::QueryJournalAcceptance,
    ) -> bool {
        if self.external_lance.is_some()
            && (self.insert.is_some() || self.quality.is_some() || self.iceberg.is_some())
        {
            return false;
        }
        let owner = &accepted.original_owner;
        if self.embedding.is_some()
            && (self.iceberg.is_some()
                || self.quality.is_some()
                || self.insert.is_some()
                || self.external_lance.is_some())
            || self.paimon.is_some()
                && (self.iceberg.is_some()
                    || self.quality.is_some()
                    || self.insert.is_some()
                    || self.external_lance.is_some()
                    || self.embedding.is_some())
        {
            return false;
        }
        if let Some(m) = &self.materialization {
            if self.iceberg.is_none()
                || self.quality.is_some()
                || self.insert.is_some()
                || m.table_uuid == [0; 16]
                || [m.output, m.reservation, m.authorization].contains(&[0; 32])
            {
                return false;
            }
        }
        if let Some(digests) = self.insert {
            if self.iceberg.is_none() || self.quality.is_some() || digests.contains(&[0; 32]) {
                return false;
            }
        }
        let valid_execution = match &self.quality {
            None => owner.execution_id == intent.execution && owner.fence == intent.fencing_token,
            Some(q) => {
                self.iceberg.is_some()
                    && owner.execution_id == q.parent
                    && owner.fence == q.parent_token
                    && q.parent != intent.execution
                    && q.parent_token < intent.fencing_token
            }
        };
        valid_execution
            && accepted.terminal.is_none()
            && accepted.assignment_statement_sha256.is_none()
            && accepted.accepted.acceptance_sha256 == self.acceptance_sha256
            && accepted.subject.tenant == self.tenant
            && (accepted.subject.principal == self.principal
                || self
                    .quality
                    .as_ref()
                    .is_some_and(|q| q.write_commit_fingerprint.is_some()))
            && owner.owner_id == intent.owner_id
            && owner.owner_incarnation == intent.owner_incarnation
            && owner.coordinator_certificate_sha256 == self.coordinator_certificate_sha256
            && owner.coordinator_enrollment_revision == self.coordinator_enrollment_revision
    }
}

fn participant(intent: &WorkerExecutionProofIntent, identity: &WorkerIdentity) -> Option<[u8; 32]> {
    let Ok(attempt) =
        decode_canonical_attempt(&intent.canonical_attempt_body, &intent.attempt_sha256)
    else {
        return None;
    };
    let (Some(worker), Some(owner)) = (attempt.worker_execution_identity, attempt.execution_owner)
    else {
        return None;
    };
    (attempt.query_or_job_id == intent.execution
        && attempt.task_id == intent.task_id
        && attempt.control_epoch == intent.original_control_epoch
        && attempt.stage_id >= 0
        && attempt.partition_id >= 0
        && attempt.plan_epoch != 0
        && attempt.fencing_token != 0
        && owner.owner_id == intent.owner_id
        && owner.owner_incarnation == intent.owner_incarnation
        && owner.fencing_token == intent.fencing_token as u64
        && worker.admission_domain_id == identity.admission_domain_id
        && worker.incarnation_id == identity.incarnation_id)
        .then(|| meta_protocol::source::task::frames::worker_execution_sha256(&worker))
}

fn ready_worker(
    selected: &mut Selected<'_, '_>,
    transport: &SourceTransportActor,
    source: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    worker_id: &str,
    now: InstantValue,
) -> io::Result<Option<(WorkerMember, [u8; 32])>> {
    let cert = transport.certificate_sha256;
    if !selected.require_transport_subject(
        &RootActorRole::Worker,
        cert,
        None,
        transport,
        source,
        selected.applied,
    )? {
        return Ok(None);
    }
    let Some(raw) =
        selected.get(directory::actor_enrollment_key(selected.generation, cert).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (revision, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let identity = actor.worker_identity().map_err(err)?;
    if revision != transport.enrollment_revision || identity.worker_id != worker_id {
        return Ok(None);
    }
    let Some(worker_sha256) = participant(intent, &identity) else {
        return Ok(None);
    };
    let Some(member) = selected.registered_worker(&identity, now)? else {
        return Ok(None);
    };
    if member.fence.identity != identity
        || member.registration.identity != identity
        || member.qualified_worker_pool_id != actor.qualified_worker_pool_id
        || revision > member.registration_revision
        || member.lifecycle != WorkerLifecycle::Ready
        || member.expires_at <= now
    {
        return Ok(None);
    }
    Ok(Some((member, worker_sha256)))
}

/// A refresh is the Worker phase of the same foreground statement. It must still
/// own the original Coordinator reservation and subject. iceberg::authorized
/// rechecks that subject against the exact frozen reservation and both heads.
/// Every other purpose remains exclusive of all local work and source writes.
fn no_other_work(
    selected: &mut Selected<'_, '_>,
    anchor: &AnchorState,
    intent: &WorkerExecutionProofIntent,
    issued: &window::Issued,
) -> io::Result<bool> {
    let g = selected.generation;
    let query = &intent.execution;
    let refresh = matches!(issued, window::Issued::Materialization(_));
    let local = match &anchor.coordinator_work {
        Some(work) => {
            refresh
                && !work.exited
                && work.token == intent.fencing_token
                && work.incarnation_id == intent.owner_incarnation
        }
        None => !refresh,
    };
    if anchor.retired
        || anchor.recovery_drain_state != 0
        || !local
        || anchor.quality_parent.is_some() != matches!(issued, window::Issued::Quality(..))
        || selected.subject(query.as_bytes())?.is_some() != refresh
        || selected
            .get(published::original_journal_key(g, query).map_err(err)?)?
            .is_some()
        || selected
            .get(published::original_task_plan_key(g, query).map_err(err)?)?
            .is_some()
        || selected
            .get(published::original_task_key(g, query, &intent.task_id).map_err(err)?)?
            .is_some()
        || selected
            .get(
                published::original_task_frame_key(g, query, &TaskFrameRole::Logical)
                    .map_err(err)?,
            )?
            .is_some()
        || !selected.has_record_capacity()
    {
        return Ok(false);
    }
    Ok(true)
}

/// Check an already authenticated read approval against one applied view.
/// This is never a fallback when a write selection or its signature failed.
pub fn read_accepted_task_authority(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    source_route: &MetaScopeRoute,
    execution_route: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    approval: &ReadTaskApproval,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SelectedWorkerExecutionProof>> {
    if !intent.validate()
        || state::execution_owner_scope(&intent.execution).ok() != Some(EXECUTION_OWNER_SCOPE)
        || approval.expires_at.validate().is_err()
        || approval.expires_at <= now
        || execution_route.authority_epoch != intent.original_control_epoch
    {
        return Ok(None);
    }
    let mut selected = selected_for_read(view, g, applied, membership, limits);
    let Some((source, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    let Some((execution, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    if source != *source_route
        || execution != *execution_route
        || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
    {
        return Ok(None);
    }
    let Some(floor) = selected_floor_deadline(&mut selected, &execution, now, applied)? else {
        return Ok(None);
    };
    let Some((worker, worker_sha256)) = ready_worker(
        &mut selected,
        transport,
        &source,
        intent,
        &approval.worker_id,
        now,
    )?
    else {
        return Ok(None);
    };
    let Some((policy, _)) = selected_journal_policy(&mut selected, provider)? else {
        return Ok(None);
    };
    let max = policy.policy.maximum_event_bytes;
    let query = approval
        .quality
        .as_ref()
        .map_or(&intent.execution, |q| &q.parent);
    let Some((revision, record)) = selected_record(&mut selected, query, max)? else {
        return Ok(None);
    };
    let Some(accepted) = record.active_accepted() else {
        return Ok(None);
    };
    if !approval.matches(intent, accepted) {
        return Ok(None);
    }
    let expected = QueryJournalIdempotency::for_record(&record, max).map_err(err)?;
    let index = selected_index(
        &mut selected,
        &expected.principal,
        expected.idempotency_key_sha256,
    )?;
    if selected.exhausted {
        return Ok(None);
    }
    if index != Some((revision, expected)) {
        return Err(err("read task journal primary/index mismatch"));
    }
    let Some(owner) = selected.ddl_owner_purpose(
        &accepted.original_owner,
        &execution,
        now,
        CoordinatorPurpose::ExistingExecutionRead,
    )?
    else {
        return Ok(None);
    };
    let borrowed = if approval.quality.is_some() {
        if !quality::live_work(&owner.anchor, &approval.tenant, now)
            || selected_record(&mut selected, &intent.execution, max)?.is_some()
        {
            return Ok(None);
        }
        let Some(child) = quality::borrowed(
            &mut selected,
            &owner.anchor,
            &intent.execution,
            intent.fencing_token,
            now,
        )?
        else {
            return Ok(None);
        };
        Some(child)
    } else {
        None
    };
    let task_anchor = borrowed.as_ref().unwrap_or(&owner.anchor);
    let issued = window::Issued::new(revision, approval);
    if task_anchor.query_tenant.as_deref() != Some(&accepted.subject.tenant)
        || !no_other_work(&mut selected, task_anchor, intent, &issued)?
    {
        return Ok(None);
    }
    let Some(dispatch) = window::select(
        &mut selected,
        task_anchor,
        &execution,
        intent,
        (
            worker_sha256,
            &meta_protocol::worker::WorkerEndpoint::from(&worker.registration),
        ),
        issued,
        now,
    )?
    else {
        return Ok(None);
    };
    let Some(source_policy) = selected.source_policy()? else {
        return Ok(None);
    };
    if source_policy
        .frame_provider
        .require_task_roster(
            &accepted.subject.tenant,
            &intent.execution,
            &dispatch.roster,
        )
        .is_err()
    {
        return Ok(None);
    }
    let Some(admission) = current_admission(
        &mut selected,
        &execution,
        query,
        &accepted.subject,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let mut expires_at = owner_expiry(&owner, Some(&admission))
        .min(task_anchor.anchor.expires_at)
        .min(dispatch.expiry)
        .min(worker.expires_at)
        .min(approval.expires_at)
        .min(floor);
    if let QueryOrigin::ScheduledRun(run) = admission.origin {
        let (Some(q), Some(input)) = (&approval.quality, &approval.iceberg) else {
            return Ok(None);
        };
        if q.rule_id != run.rule_id
            || q.rule_revision != run.rule_revision
            || input.authorization_revision != run.authorization_revision
        {
            return Ok(None);
        }
        let Some(until) = selected.scheduled_run_until(
            run,
            &admission.owner,
            Some(&accepted.original_owner),
            now,
        )?
        else {
            return Ok(None);
        };
        expires_at = expires_at.min(until);
    } else if !foreground_origin(
        admission.origin,
        approval.iceberg.is_some()
            || approval.external_lance.is_some()
            || approval.paimon.is_some(),
    ) {
        return Ok(None);
    }
    if selected.exhausted
        || expires_at <= now
        || record.require_original_admission(&admission).is_err()
    {
        return Ok(None);
    }
    if let Some(input) = &approval.external_lance {
        if !crate::source::external::authorized_task(
            &mut selected,
            &approval.tenant,
            &approval.principal,
            input,
        )? {
            return Ok(None);
        }
    }
    if let Some(target) = &approval.paimon {
        if !paimon::authorized(&mut selected, approval, target)? {
            return Ok(None);
        }
    }
    let mut write_head = None;
    if let Some((name, digest)) = &approval.embedding {
        if !crate::source::embedding::require_current(
            &mut selected,
            &approval.tenant,
            &approval.principal,
            name,
            digest,
        )? {
            return Ok(None);
        }
    }
    if let Some(input) = &approval.iceberg {
        let Some((until, head)) = iceberg::authorized(
            &mut selected,
            approval,
            input,
            &accepted.original_owner,
            task_anchor,
            now,
            expires_at,
            source_route,
            provider,
        )?
        else {
            return Ok(None);
        };
        expires_at = expires_at.min(until);
        write_head = head;
    }
    if write_head.is_some() != (approval.insert.is_some() || approval.materialization.is_some())
        || expires_at <= now
    {
        return Ok(None);
    }
    Ok(Some(SelectedWorkerExecutionProof {
        write_head,
        expires_at,
        task_revision: dispatch.revision,
        worker_enrollment_revision: transport.enrollment_revision,
        worker_registration_revision: worker.registration_revision,
        execution_route: execution,
        worker_fence: worker.fence,
    }))
}

// The signed approval covers the exact original acceptance. Only a signed physical
// scan can bind a frozen SQL session revision in addition to an ordinary read.
fn foreground_origin(origin: QueryOrigin, managed: bool) -> bool {
    match origin {
        QueryOrigin::Ordinary => true,
        QueryOrigin::Session { .. } => managed,
        QueryOrigin::ScheduledQuality { .. } | QueryOrigin::ScheduledRun(_) => false,
    }
}

#[cfg(test)]
mod tests;
