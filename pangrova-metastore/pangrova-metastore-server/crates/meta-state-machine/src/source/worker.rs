//! Exact selected original source task admission, for the existing Worker role2
//! execution authority read. No generic anchor lookup or new dispatch grant.
use super::*;
mod compaction;
mod dispatch;
pub(crate) use dispatch::require_window_authority;
use meta_protocol::{
    command::InstantValue,
    source::task::CurrentSourceTask,
    source::transport::SourceTransportActor,
    storage::{PersistedLogId, PersistedStoredMembership},
};

#[derive(Clone, Debug)]
pub struct WorkerExecutionProofIntent {
    pub execution: String,
    pub task_id: String,
    pub owner_id: String,
    pub owner_incarnation: String,
    pub fencing_token: i64,
    pub canonical_attempt_body: Vec<u8>,
    pub attempt_sha256: [u8; 32],
    pub request_sha256: [u8; 32],
    pub seal_sha256: [u8; 32],
    pub original_control_epoch: u64,
}
impl WorkerExecutionProofIntent {
    pub fn validate(&self) -> bool {
        [
            &self.execution,
            &self.task_id,
            &self.owner_id,
            &self.owner_incarnation,
        ]
        .iter()
        .all(|v| !v.is_empty() && v.len() <= 128)
            && self.fencing_token > 0
            && self.original_control_epoch > 0
            && !self.canonical_attempt_body.is_empty()
            && self.canonical_attempt_body.len() <= 2048
            && [self.attempt_sha256, self.request_sha256, self.seal_sha256]
                .iter()
                .all(|v| *v != [0; 32])
    }
}
#[derive(Clone, Debug)]
pub struct IcebergWriteHead {
    pub canonical_metadata_ref: Vec<u8>,
    pub table_location: String,
    pub metadata_location: String,
    pub format_version: u8,
}

#[derive(Clone, Debug)]
pub struct MaterializationReaderProof {
    pub canonical_membership: Vec<u8>,
    pub canonical_generation: Vec<u8>,
}
#[derive(Clone, Debug)]
pub struct SelectedWorkerExecutionProof {
    pub original_frame_policy:Option<[u8;32]>,
    pub write_head: Option<Box<IcebergWriteHead>>,
    pub ordinary_scalar_input:Option<Vec<u8>>,
    pub lance_quality_input:Option<Vec<u8>>,
    pub protected_lance_input:Option<Vec<u8>>,
    pub materialization_reader: Option<MaterializationReaderProof>,
    pub materialization_empty_declaration:Option<Vec<u8>>,
    pub materialization_native_input:Option<Vec<u8>>,
    pub shuffle_iceberg_native_input: Option<Vec<u8>>,
    pub expires_at: InstantValue,
    pub task_revision: u64,
    pub worker_enrollment_revision: u64,
    pub worker_registration_revision: u64,
    pub execution_route: MetaScopeRoute,
    pub worker_fence: registry::WorkerFence,
}
pub fn read_worker_execution_authority(
    view: &ReadView<'_>,
    g: u64,
    applied: PersistedLogId,
    source_route: &MetaScopeRoute,
    execution_route: &MetaScopeRoute,
    intent: &WorkerExecutionProofIntent,
    compaction_seal_only: bool,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<SelectedWorkerExecutionProof>> {
    if !intent.validate() {
        return Ok(None);
    }
    let mut s = Selected::at_prior(view, g, applied, membership, limits);
    let Some((source, _)) = s.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    if &source != source_route
        || !s.require_transport_subject(
            &RootActorRole::Worker,
            transport.certificate_sha256,
            None,
            transport,
            source_route,
            applied,
        )?
    {
        return Ok(None);
    }
    let Some((actual_execution, _)) =
        s.active_route(meta_protocol::root::directory::EXECUTION_OWNER_SCOPE)?
    else {
        return Ok(None);
    };
    if &actual_execution != execution_route
        || actual_execution.authority_epoch != intent.original_control_epoch
    {
        return Ok(None);
    }
    if let Some(run) = compaction::run_id(intent) {
        return compaction::read(&mut s, run, source_route, execution_route, intent, transport, now, compaction_seal_only);
    }
    if compaction_seal_only {
        return Ok(None);
    }
    let Some(SourceCell::TaskPlan(plan)) =
        s.source(published::original_task_plan_key(g, &intent.execution).map_err(err)?)?
    else {
        return Ok(None);
    };
    let p = &plan.authority;
    let Ok(lance) = p.source.lance() else {
        return Ok(None);
    };
    if p.execution != intent.execution
        || p.owner != intent.owner_id
        || p.owner_incarnation != intent.owner_incarnation
        || p.fence != intent.fencing_token
    {
        return Ok(None);
    }
    let key = published::original_task_key(g, &intent.execution, &intent.task_id).map_err(err)?;
    let Some(raw) = s.get(key.clone())? else {
        return Ok(None);
    };
    let (task_revision, cell) = SourceCell::decode(&raw).map_err(err)?;
    prior(task_revision, applied.index)?;
    if cell.key(g).map_err(err)? != key {
        return Err(err("original Worker execution task key mismatch"));
    }
    let SourceCell::Task(task) = cell else {
        return Err(err("original Worker execution task kind mismatch"));
    };
    if task.require_plan(&plan).is_err()
        || task.execution != intent.execution
        || task.task_id != intent.task_id
        || task.terminal.is_some()
        || task.attempt_sha256 != intent.attempt_sha256
        || task.exact_request.content_sha256 != intent.request_sha256
        || task.admission_seal_sha256 != intent.seal_sha256
        || task.worker.certificate_sha256 != transport.certificate_sha256
        || task.worker.enrollment_revision != transport.enrollment_revision
    {
        return Ok(None);
    }
    if meta_protocol::source::task::require_selected_worker_attempt(
        &intent.canonical_attempt_body,
        &task,
        &plan,
        actual_execution.authority_epoch,
    )
    .is_err()
    {
        return Ok(None);
    }
    let Some(SourceCell::TaskPartition(partition)) = s.source(
        published::original_task_partition_key(g, &intent.execution, task.stage, task.partition)
            .map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if partition.require_task(&task).is_err() {
        return Ok(None);
    }
    let Some(acl) = load_acl(&mut s, &lance.table.tenant, &p.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let actual_acl = acl.view(&refs);
    let Some(coordinator_expires) = s.coordinator_owner_purpose(
        p.coordinator_certificate_sha256,
        p.coordinator_enrollment_revision,
        &p.owner,
        &p.owner_incarnation,
        source_route,
        now,
        CoordinatorPurpose::ExistingExecutionRead,
    )?
    else {
        return Ok(None);
    };
    let Some(anchor) =
        s.original_execution_anchor(&p.execution, &p.owner, &p.owner_incarnation, p.fence)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Head(head)) =
        s.source(published::source_head_key(g, lance).map_err(err)?)?
    else {
        return Ok(None);
    };
    if !s.original_retained_task(p,&head,now)? {return Ok(None);}
    if matches!(p.source, meta_protocol::source::task::OriginalTaskSource::LanceGenesis(_))
        && s.original_lance_genesis(&head)?.is_none() {return Ok(None);}
    let Some(CatalogCell::Current(catalog)) =
        s.catalog(catalog::catalog_current_key(g, &lance.table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(subject) = load_subject(&mut s, p.execution.as_bytes())? else {
        return Ok(None);
    };
    let issuer = subject.current(source_route, now)?;
    if issuer.require(source_route, &subject.subject).is_err()
        || subject.subject.tenant != lance.table.tenant
        || subject.subject.principal != p.principal
    {
        return Ok(None);
    }
    let stable = lance.stable_scope(&p.base_schema_sha256).map_err(err)?;
    let Some(worker) = s.stage_worker(&task.worker, stable, source_route, now, provider)? else {
        return Ok(None);
    };
    let current = CurrentSourceTask {
        head: &head,
        route: source_route,
        execution_route,
        acl: actual_acl,
        catalog: &catalog,
        anchor: &anchor,
        admission: &subject.admission,
        current_at: now,
        coordinator_certificate_sha256: p.coordinator_certificate_sha256,
        coordinator_enrollment_revision: p.coordinator_enrollment_revision,
    };
    if current
        .require_worker(
            &plan,
            &task.worker,
            &worker.current(source_route, now),
            true,
        )
        .is_err()
        || s.exhausted
    {
        return Ok(None);
    }
    let expires = InstantValue {
        epoch_second: i64::try_from(task.deadline_epoch_ms / 1000).map_err(err)?,
        nano: (task.deadline_epoch_ms % 1000) as u32 * 1_000_000,
    };
    expires.validate().map_err(err)?;
    let Some(expires_at) = live_worker_read_expiry(
        now,
        expires,
        anchor.anchor.expires_at,
        coordinator_expires,
        worker.member.expires_at,
        subject.admission.expires_at,
        subject.subject.expires_at,
    ) else {
        return Ok(None);
    };
    Ok(Some(SelectedWorkerExecutionProof {
        original_frame_policy:Some(meta_protocol::source::policy::frame_policy_sha256(&worker.qualification.frame_provider).map_err(err)?),
        write_head: None,
        materialization_reader: None,
        ordinary_scalar_input:None,protected_lance_input:None,lance_quality_input:None,
        materialization_empty_declaration:None,
        materialization_native_input:None, shuffle_iceberg_native_input:None,
        expires_at,
        task_revision,
        worker_enrollment_revision: worker.enrollment_revision,
        worker_registration_revision: worker.member.registration_revision,
        execution_route: actual_execution,
        worker_fence: worker.member.fence,
    }))
}

// A current role4 Subject may deliberately expire earlier than the original admitted query.
fn live_worker_read_expiry(
    now: InstantValue,
    task: InstantValue,
    anchor: InstantValue,
    coordinator: InstantValue,
    worker: InstantValue,
    admission: InstantValue,
    subject: InstantValue,
) -> Option<InstantValue> {
    let expires = task
        .min(anchor)
        .min(coordinator)
        .min(worker)
        .min(admission)
        .min(subject);
    (now < expires).then_some(expires)
}

#[cfg(test)]
mod worker_read_expiry_tests {
    use super::{live_worker_read_expiry, InstantValue};
    fn t(nano: u32) -> InstantValue {
        InstantValue {
            epoch_second: 123,
            nano,
        }
    }
    #[test]
    fn original_subject_deadline_bounds_reply_even_while_admission_lives() {
        assert_eq!(
            live_worker_read_expiry(t(3), t(90), t(70), t(80), t(60), t(50), t(12)),
            Some(t(12))
        );
        assert_eq!(
            live_worker_read_expiry(t(12), t(90), t(70), t(80), t(60), t(50), t(12)),
            None
        );
        assert_eq!(
            live_worker_read_expiry(t(13), t(90), t(70), t(80), t(60), t(50), t(12)),
            None
        );
    }
    #[test]
    fn new_subject_bound_never_widens_shorter_existing_owner() {
        for i in 0..6 {
            let mut values = [t(90); 6];
            values[i] = t(7);
            let [a, b, c, d, e, f] = values;
            assert_eq!(live_worker_read_expiry(t(6), a, b, c, d, e, f), Some(t(7)));
            assert_eq!(live_worker_read_expiry(t(7), a, b, c, d, e, f), None);
        }
    }
}
