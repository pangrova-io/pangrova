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
mod scalar;
mod native_ann;
mod projected;
mod quality;
mod window;
pub(in crate::source) use quality::quality_expiry;
pub(in crate::source) use quality::{original_child_expiry, write_source_expiry, OriginalQualityChild, WriteSourceQualityCut};

/// Additional signed fields. The same signature must cover every field of
/// WorkerExecutionProofIntent and the selected purpose, including all three digests.
#[derive(Clone, Debug)]
pub struct ReadTaskApproval {
    /// Original submission job, issued ordinal and page ID. Its durable issue is the dispatch.
    pub generation: Option<(String, u16, String)>,
    /// Signed stage/partition coordinates, receiver port and exchange-only purpose.
    pub remote_shuffle: Option<([u8; 8], u16, bool)>,
    pub shuffle_native: bool,
    /// Only exchange-only kind 5 carries additional inputs after the first iceberg selection.
    pub shuffle_additional_inputs: Vec<meta_protocol::managed::iceberg::IcebergTaskSelection>,
    pub realtime_event: Option<i64>,
    pub iceberg_cdc: bool,
    pub native_ann: Option<meta_protocol::source::generation::ann_task::Task>,
    pub indexed: Option<scalar::ScalarSelection>,
    pub projected: Option<projected::Projected>,
    pub lance_ordinary: Option<Box<meta_protocol::source::ordinary::Allocation>>,
    /// Name plus digest of the exact deployment, incarnation and configuration version.
    pub embedding: Option<(String, [u8; 32])>,
    pub tenant: String,
    pub principal: String,
    pub acceptance_sha256: [u8; 32],
    pub coordinator_certificate_sha256: [u8; 32],
    pub coordinator_enrollment_revision: u64,
    pub worker_id: String,
    pub expires_at: InstantValue,
    pub ordinary_scalar: Option<meta_protocol::source::lance::scalar_read::Task>,
    pub lance_quality:Option<meta_protocol::source::lance::quality_read::Task>,
    pub dataset_flight:Option<Box<meta_protocol::source::lance::dataset_flight::Selection>>,
    pub dataset_snapshot:Option<Box<meta_protocol::source::training::ordinary::scan::Task>>,
    pub protected_lance: Option<meta_protocol::source::lance::protected_task::Selection>,
    pub external_lance: Option<meta_protocol::source::external::TaskSelection>,
    pub iceberg: Option<Box<meta_protocol::managed::iceberg::IcebergTaskSelection>>,
    pub paimon_read: Option<Box<meta_protocol::source::paimon::PaimonReadTarget>>,
    pub paimon: Option<Box<meta_protocol::source::paimon::PaimonAppendTarget>>,
    /// Digest of the exact output binding and of the original INSERT authorization.
    pub materialization: Option<meta_protocol::source::materialization::TaskSelection>,
    pub materialization_empty:Option<Box<meta_protocol::source::materialization::EmptyTaskSelection>>,
    pub materialization_native:bool,
    pub materialization_full:Option<meta_protocol::source::materialization::FullTaskWindowSelection>,
    pub materialization_reader: Option<meta_protocol::source::materialization::ReaderTaskSelection>,
    /// Exact output and authorization; partitioned foreground INSERT additionally signs its immutable PIPW inventory.
    pub insert: Option<([[u8; 32]; 2], Option<[u8; 32]>)>,
    pub quality: Option<meta_protocol::managed::iceberg::QualityTaskApproval>,
}

impl ReadTaskApproval {
    fn valid_shuffle_inputs(&self) -> bool {
        let rest = &self.shuffle_additional_inputs;
        if rest.is_empty() {
            return !self.shuffle_native || self.iceberg.as_ref().is_some_and(|i| i.data_sha256 != [0; 32]);
        }
        let Some(first) = self.iceberg.as_deref() else { return false; };
        if !self.shuffle_native || !matches!(self.remote_shuffle, Some((_, _, true))) || rest.len() > 15 {
            return false;
        }
        let mut prior = [0; 16];
        for selection in std::iter::once(first).chain(rest) {
            if selection.data_sha256 != [0; 32] || selection.table_uuid <= prior
                || selection.authorization_revision != first.authorization_revision {
                return false;
            }
            prior = selection.table_uuid;
        }
        true
    }

    pub fn projected_selection(ice:&meta_protocol::managed::iceberg::IcebergTaskSelection, spatial:bool,
            value:i64,sql:String, index:Option<([u8;16],u32,u64,[u8;32])>)->Option<projected::Projected>{
        let s=projected::Projected{spatial,value,sql,index:index.map(|(index,generation,epoch,ack)|
            (meta_protocol::source::indexing::build::Id{index,generation},epoch,ack))};
        s.valid(ice).then_some(s)
    }
    /// The transport parser must consume the complete independent purpose before reading the issuing subject.
    pub fn scalar_selection(index:[u8;16], generation:u32, epoch:u64,artifact:[u8;32],field:String,value:i64)
            ->Option<scalar::ScalarSelection> {
        let s=scalar::ScalarSelection{id:meta_protocol::source::indexing::build::Id{index,generation},epoch,artifact,field,value};
        s.valid().then_some(s)
    }

    /// Only an exchange consumer can request a successor fence. The admission
    /// and principal stay with the original read. The replacement certificate
    /// is checked against its selected enrollment and live anchor below.
    fn exchange_successor(
        &self,
        intent: &WorkerExecutionProofIntent,
        accepted: &journal::QueryJournalAcceptance,
    ) -> Option<published::DdlExecutionOwner> {
        let old = &accepted.original_owner;
        if !self.valid_shuffle_inputs() || !matches!(self.remote_shuffle, Some((_, _, true)))
            || self.iceberg.is_none()
            || self.generation.is_some() || self.iceberg_cdc || self.realtime_event.is_some()
            || self.native_ann.is_some() || self.indexed.is_some() || self.projected.is_some()
            || self.lance_ordinary.is_some() || self.embedding.is_some()
            || self.ordinary_scalar.is_some() || self.lance_quality.is_some()
            || self.dataset_snapshot.is_some() || self.dataset_flight.is_some()
            || self.protected_lance.is_some() || self.external_lance.is_some()
            || self.paimon_read.is_some() || self.paimon.is_some()
            || self.materialization.is_some() || self.materialization_empty.is_some()
            || self.materialization_native || self.materialization_full.is_some()
            || self.materialization_reader.is_some() || self.insert.is_some() || self.quality.is_some()
            || !accepted.explicit_key || accepted.terminal.is_some()
            || accepted.assignment_statement_sha256.is_some()
            || accepted.accepted.acceptance_sha256 != self.acceptance_sha256
            || accepted.subject.tenant != self.tenant || accepted.subject.principal != self.principal
            || old.execution_id != intent.execution || old.fence >= intent.fencing_token
        {
            return None;
        }
        Some(published::DdlExecutionOwner {
            execution_id: intent.execution.clone(),
            owner_id: intent.owner_id.clone(),
            owner_incarnation: intent.owner_incarnation.clone(),
            fence: intent.fencing_token,
            coordinator_certificate_sha256: self.coordinator_certificate_sha256,
            coordinator_enrollment_revision: self.coordinator_enrollment_revision,
        })
    }

    fn matches(
        &self,
        intent: &WorkerExecutionProofIntent,
        accepted: &journal::QueryJournalAcceptance,
    ) -> bool {
        if !self.valid_shuffle_inputs() { return false; }
        if self.shuffle_native && (self.remote_shuffle.is_none() || self.iceberg.is_none()
            || self.materialization_native || self.materialization.is_some() || self.materialization_full.is_some()
            || self.materialization_empty.is_some() || self.materialization_reader.is_some()) {
            return false;
        }
        if let Some(p)=&self.lance_quality{
            let i=&p.intent;
            if p.canonical().is_err() || i.actor.tenant!=self.tenant || i.actor.principal!=self.principal
                || i.acceptance!=self.acceptance_sha256 || i.child_execution!=intent.execution || i.child_token!=intent.fencing_token
                || !self.quality.as_ref().is_some_and(|q|q.parent==i.parent.execution_id && q.parent_token==i.parent.fence
                    && q.rule_id==i.rule_id && q.rule_revision==i.rule_revision && q.stage==i.stage && q.expression_sha256==i.expression_sha256
                    && q.write_commit_fingerprint==i.write_commit_fingerprint)
                || self.dataset_snapshot.is_some() || self.dataset_flight.is_some() || self.ordinary_scalar.is_some() || self.protected_lance.is_some() || self.iceberg.is_some()
                || self.projected.is_some() || self.indexed.is_some() || self.native_ann.is_some() || self.remote_shuffle.is_some()
                || self.paimon.is_some() || self.paimon_read.is_some() || self.external_lance.is_some() || self.embedding.is_some()
                || self.realtime_event.is_some() || self.iceberg_cdc || self.lance_ordinary.is_some() || self.insert.is_some()
                || self.materialization.is_some() || self.materialization_empty.is_some() || self.materialization_native
                || self.materialization_reader.is_some() {return false;}
        }
        if let Some(p)=&self.dataset_snapshot {
            if p.canonical().is_err() || p.dataset.tenant!=self.tenant || self.lance_quality.is_some() || self.dataset_flight.is_some() || self.ordinary_scalar.is_some()
                || self.protected_lance.is_some() || self.iceberg.is_some() || self.quality.is_some() || self.projected.is_some()
                || self.indexed.is_some() || self.native_ann.is_some() || self.remote_shuffle.is_some() || self.paimon.is_some()
                || self.paimon_read.is_some() || self.external_lance.is_some() || self.embedding.is_some() || self.realtime_event.is_some()
                || self.iceberg_cdc || self.lance_ordinary.is_some() || self.insert.is_some() || self.materialization.is_some()
                || self.materialization_empty.is_some() || self.materialization_native || self.materialization_reader.is_some(){return false;}
        }
        if let Some(p)=&self.ordinary_scalar {
            if self.dataset_flight.is_some() || self.protected_lance.is_some() || p.canonical().is_err() || p.source.table.tenant!=self.tenant || self.iceberg.is_some() || self.quality.is_some()
                || self.projected.is_some() || self.indexed.is_some() || self.native_ann.is_some() || self.remote_shuffle.is_some()
                || self.paimon.is_some() || self.paimon_read.is_some() || self.external_lance.is_some() || self.embedding.is_some()
                || self.realtime_event.is_some() || self.iceberg_cdc || self.lance_ordinary.is_some() || self.insert.is_some()
                || self.materialization.is_some() || self.materialization_empty.is_some() || self.materialization_native
                || self.materialization_reader.is_some() { return false; }
        }
        if let Some(p) = &self.dataset_flight {
            if p.canonical().is_err() || p.dataset.tenant != self.tenant || self.protected_lance.is_some()
                || self.iceberg.is_some() || self.quality.is_some() || self.projected.is_some() || self.indexed.is_some()
                || self.native_ann.is_some() || self.remote_shuffle.is_some() || self.paimon.is_some() || self.paimon_read.is_some()
                || self.external_lance.is_some() || self.embedding.is_some() || self.realtime_event.is_some() || self.iceberg_cdc
                || self.lance_ordinary.is_some() || self.insert.is_some() || self.materialization.is_some()
                || self.materialization_empty.is_some() || self.materialization_native || self.materialization_reader.is_some() {
                return false;
            }
        }
        if let Some(p)=&self.protected_lance {
            if p.canonical().is_err() || p.source.table.tenant!=self.tenant || self.iceberg.is_some() || self.quality.is_some()
                || self.projected.is_some() || self.indexed.is_some() || self.native_ann.is_some() || self.remote_shuffle.is_some()
                || self.paimon.is_some() || self.paimon_read.is_some() || self.external_lance.is_some() || self.embedding.is_some()
                || self.realtime_event.is_some() || self.iceberg_cdc || self.lance_ordinary.is_some() || self.insert.is_some()
                || self.materialization.is_some() || self.materialization_empty.is_some() || self.materialization_native
                || self.materialization_reader.is_some() { return false; }
        }
        if let Some(p)=&self.projected {
            if !self.iceberg.as_ref().is_some_and(|r|p.valid(r))||self.indexed.is_some()||self.native_ann.is_some()
                ||self.remote_shuffle.is_some()||self.quality.is_some()||self.paimon.is_some()||self.paimon_read.is_some()
                ||self.external_lance.is_some()||self.embedding.is_some()||self.realtime_event.is_some()||self.iceberg_cdc
                ||self.lance_ordinary.is_some()||self.insert.is_some()||self.materialization.is_some()||self.materialization_empty.is_some()
                ||self.materialization_reader.is_some(){return false}
        }
        let full_native=self.materialization_native&&self.materialization.as_ref().is_some_and(|m|m.dependency.is_none()&&m.interval.is_none());
        let full_empty=self.materialization_empty.is_some();
        if (full_native||full_empty)!=self.materialization_full.is_some()
            ||self.materialization_full.as_ref().is_some_and(|f| !f.valid()||f.empty!=full_empty) {
            return false;
        }
        if self.materialization_native && (self.materialization.is_none() || self.iceberg.is_none()
                || self.materialization_empty.is_some() || self.materialization_reader.is_some()) {
            return false;
        }
        if let Some(empty)=&self.materialization_empty {
            if self.iceberg.is_some() || self.indexed.is_some() || self.remote_shuffle.is_some()
                || self.quality.is_some() || self.paimon.is_some() || self.paimon_read.is_some()
                || self.external_lance.is_some() || self.embedding.is_some() || self.realtime_event.is_some()
                || self.lance_ordinary.is_some() || self.iceberg_cdc || self.insert.is_some()
                || self.materialization.is_some() || self.materialization_reader.is_some() || self.native_ann.is_some()
                || empty.request(&self.tenant,&self.principal,accepted.original_owner.clone(),self.acceptance_sha256).is_err() {
                return false;
            }
        }
        if let Some(a) = &self.native_ann {
            if !a.valid() || self.iceberg.is_some() || self.indexed.is_some() || self.remote_shuffle.is_some()
                || self.quality.is_some() || self.paimon.is_some() || self.paimon_read.is_some()
                || self.external_lance.is_some() || self.embedding.is_some() || self.realtime_event.is_some()
                || self.lance_ordinary.is_some() || self.iceberg_cdc || self.insert.is_some()
                || self.materialization.is_some() || self.materialization_reader.is_some() {
                return false;
            }
        }
        if let Some(reader) = &self.materialization_reader {
            if self.iceberg.is_some() || self.indexed.is_some() || self.remote_shuffle.is_some()
                || self.quality.is_some() || self.paimon.is_some() || self.paimon_read.is_some()
                || self.external_lance.is_some() || self.embedding.is_some() || self.realtime_event.is_some()
                || self.lance_ordinary.is_some() || self.iceberg_cdc || self.insert.is_some()
                || self.materialization.is_some()
                || reader.intent.dependency.is_some()
                || reader.intent.owner != accepted.original_owner || reader.intent.subject != accepted.subject
                || reader.intent.acceptance != self.acceptance_sha256
                || reader.pin_revision <= reader.intent.publication_revision
            {
                return false;
            }
        }
        if self.indexed.is_some() && (self.iceberg.is_none() || self.remote_shuffle.is_some()
                || self.iceberg_cdc || self.realtime_event.is_some() || self.lance_ordinary.is_some()
                || self.quality.is_some() || self.paimon.is_some() || self.external_lance.is_some()
                || self.embedding.is_some() || self.insert.is_some() || self.materialization.is_some() || self.paimon_read.is_some()) {
            return false;
        }
        if self.paimon_read.is_some()
            && (self.iceberg.is_some()
                || self.remote_shuffle.is_some()
                || self.iceberg_cdc
                || self.realtime_event.is_some()
                || self.lance_ordinary.is_some()
                || self.quality.is_some() != self.paimon_read.as_ref().is_some_and(|r|r.quality.is_some())
                || self.paimon.is_some()
                || self.external_lance.is_some()
                || self.embedding.is_some()
                || self.insert.is_some()
                || self.materialization.is_some())
        {
            return false;
        }
        if (self.remote_shuffle.is_some() || self.iceberg_cdc)
            && (self.iceberg.is_none()
                || self.remote_shuffle.is_some() && self.iceberg_cdc
                || self.realtime_event.is_some()
                || self.lance_ordinary.is_some()
                || self.quality.is_some()
                || self.paimon.is_some()
                || self.external_lance.is_some()
                || self.embedding.is_some()
                || self.insert.is_some()
                || self.materialization.is_some())
        {
            return false;
        }
        if self.lance_ordinary.is_some()
            && (self.realtime_event.is_some()
                || self.embedding.is_some()
                || self.iceberg.is_some()
                || self.external_lance.is_some()
                || self.paimon.is_some()
                || self.insert.is_some()
                || self.materialization.is_some()
                || self.quality.is_some())
        {
            return false;
        }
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
                ||m.interval.as_ref().is_some_and(|v|!v.valid()||!self.materialization_native||m.dependency.is_some()
                    ||self.indexed.is_some()||self.projected.is_some()||self.native_ann.is_some()||self.remote_shuffle.is_some()
                    ||self.materialization_reader.is_some()||self.paimon.is_some()||self.paimon_read.is_some()||self.external_lance.is_some()
                    ||self.embedding.is_some()||self.realtime_event.is_some()||self.iceberg_cdc||self.lance_ordinary.is_some())
                ||m.dependency.as_ref().is_some_and(|d|!self.materialization_native||d.reader_intent_sha256==[0;32]
                    ||d.fields_sha256==[0;32]||d.publication_revision==0||d.pin_revision<=d.publication_revision
                    ||self.indexed.is_some()||self.projected.is_some()||self.native_ann.is_some()||self.remote_shuffle.is_some()
                    ||self.materialization_reader.is_some()||self.paimon.is_some()||self.paimon_read.is_some()||self.external_lance.is_some()
                    ||self.embedding.is_some()||self.realtime_event.is_some()||self.iceberg_cdc||self.lance_ordinary.is_some())
            {
                return false;
            }
        }
        if let Some((digests, partitions)) = self.insert {
            if self.iceberg.is_none() || self.quality.is_some() || digests.contains(&[0; 32])
                || partitions == Some([0; 32]) {
                return false;
            }
        }
        let valid_execution = match &self.quality {
            None => owner.execution_id == intent.execution && owner.fence == intent.fencing_token,
            Some(q) => {
                (self.iceberg.is_some() || self.lance_quality.is_some() || self.paimon_read.as_ref().is_some_and(|r|r.quality.is_some()))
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

pub(in crate::source) fn ready_worker(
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
    let refresh = matches!(issued,window::Issued::Materialization(_)|window::Issued::MaterializationEmpty(_)
        |window::Issued::MaterializationDependency(..)|window::Issued::MaterializationInterval(..)|window::Issued::MaterializationFull(..));
    let needs_work = refresh
        || matches!(
            issued,
            window::Issued::RealtimeEvent(_) | window::Issued::IcebergCdc(_)
        );
    let exchange = matches!(issued, window::Issued::RemoteShuffle(..));
    let resumed = exchange && anchor.recovery_drain_state == 1;
    let local = match &anchor.coordinator_work {
        Some(work) if resumed => work.exited,
        Some(work) => {
            needs_work
                && !work.exited
                && work.token == intent.fencing_token
                && work.incarnation_id == intent.owner_incarnation
        }
        None => !needs_work,
    };
    if anchor.retired
        || anchor.recovery_drain_state != 0 && !resumed
        || exchange && anchor.shuffle_sealed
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
    if approval.generation.is_some() {
        if approval.remote_shuffle.is_some() || approval.realtime_event.is_some()
            || approval.iceberg_cdc || approval.native_ann.is_some() || approval.indexed.is_some()
            || approval.projected.is_some() || approval.lance_ordinary.is_some() || approval.embedding.is_some()
            || approval.ordinary_scalar.is_some() || approval.lance_quality.is_some()
            || approval.dataset_flight.is_some() || approval.dataset_snapshot.is_some()
            || approval.protected_lance.is_some() || approval.external_lance.is_some()
            || approval.iceberg.is_some() || approval.paimon_read.is_some() || approval.paimon.is_some()
            || approval.materialization.is_some() || approval.materialization_empty.is_some()
            || approval.materialization_native || approval.materialization_full.is_some()
            || approval.materialization_reader.is_some() || approval.insert.is_some() || approval.quality.is_some()
            || selected_source_policy(&mut selected, &source, now, provider)?.is_none() {
            return Ok(None);
        }
        let Some((task_revision,until))=crate::source::apply::generation::issued_task(
            &mut selected,&source,approval,intent,
            &meta_protocol::worker::WorkerEndpoint::from(&worker.registration),now,
        )? else { return Ok(None); };
        let expires_at=until.min(worker.expires_at).min(floor).min(approval.expires_at);
        if selected.exhausted || expires_at<=now || task_revision<worker.registration_revision {
            return Ok(None);
        }
        return Ok(Some(SelectedWorkerExecutionProof{
            original_frame_policy:None,write_head:None,ordinary_scalar_input:None,
            lance_quality_input:None,protected_lance_input:None,materialization_reader:None,
            materialization_empty_declaration:None,materialization_native_input:None, shuffle_iceberg_native_input:None,
            expires_at,task_revision,worker_enrollment_revision:transport.enrollment_revision,
            worker_registration_revision:worker.registration_revision,execution_route:execution,
            worker_fence:worker.fence,
        }));
    }
    if let Some((coordinates, port, _)) = approval.remote_shuffle {
        use meta_protocol::root::directory::SHUFFLE_CUSTODY_SCOPE;
        let Ok(attempt) =
            decode_canonical_attempt(&intent.canonical_attempt_body, &intent.attempt_sha256)
        else {
            return Ok(None);
        };
        let issued = meta_protocol::shuffle::proof::Issuance {
            stage: attempt.stage_id as u32,
            partition: attempt.partition_id as u32,
            seal: intent.seal_sha256,
            owner_token: intent.fencing_token as u64,
            exited: false,
        };
        if coordinates[..4] != attempt.stage_id.to_be_bytes()
            || coordinates[4..] != attempt.partition_id.to_be_bytes()
            || port == 0
            || worker.registration.copy_tls_port != port
            || !matches!(
                &worker.registration.shuffle,
                Some(meta_protocol::worker::WorkerShuffle::Remote(provider)) if provider == "pangrova"
            )
            || selected.active_route(SHUFFLE_CUSTODY_SCOPE)?.is_none()
            || !selected.current_scope_clock(SHUFFLE_CUSTODY_SCOPE, now)?
            || !crate::shuffle::dispatched(view, g, selected.previous, &intent.execution, &issued)?
        {
            return Ok(None);
        }
    }
    if let Some(term) = approval.realtime_event {
        if approval.remote_shuffle.is_some()
            || approval.lance_ordinary.is_some()
            || approval.insert.is_some()
            || approval.paimon.is_some()
            || approval.iceberg.is_some()
            || approval.materialization.is_some()
            || approval.quality.is_some()
            || approval.embedding.is_some()
            || approval.paimon_read.is_some()
            || approval.external_lance.is_some()
        {
            return Ok(None);
        }
        let key = meta_protocol::source::event::dispatch::key(g, &intent.execution).map_err(err)?;
        let Some((revision, SourceCell::EventDispatch(task))) = selected.table_cell(key)? else {
            return Ok(None);
        };
        let seal = task.original().map_err(err)?;
        let Some(attempt) = seal.attempt else {
            return Ok(None);
        };
        let Some(owner) = attempt.execution_owner else {
            return Ok(None);
        };
        if term != task.term
            || task.principal != approval.principal
            || task.tenant != approval.tenant
            || task.seal_hash() != intent.seal_sha256
            || task.commitment().map_err(err)? != approval.acceptance_sha256
            || attempt.task_id != intent.task_id
            || owner.owner_id != intent.owner_id
            || owner.owner_incarnation != intent.owner_incarnation
            || owner.fencing_token as i64 != intent.fencing_token
            || !seal
                .canonical_request_checksum
                .is_some_and(|v| v.digest == intent.request_sha256)
        {
            return Ok(None);
        }
        let Some(lease) = selected.coordinator_owner_purpose(
            approval.coordinator_certificate_sha256,
            approval.coordinator_enrollment_revision,
            &intent.owner_id,
            &intent.owner_incarnation,
            &source,
            now,
            CoordinatorPurpose::NewQuery,
        )?
        else {
            return Ok(None);
        };
        let Some((until, anchor)) =
            crate::source::apply::event_dispatch::live(&mut selected, &task, &source, now)?
        else {
            return Ok(None);
        };
        let issued = window::Issued::RealtimeEvent(revision);
        if !no_other_work(&mut selected, &anchor, intent, &issued)? {
            return Ok(None);
        }
        let Some(dispatch) = window::select(
            &mut selected,
            &anchor,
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
        let Some(policy) = selected.source_policy()? else {
            return Ok(None);
        };
        let expires_at = lease
            .min(until)
            .min(floor)
            .min(worker.expires_at)
            .min(dispatch.expiry)
            .min(approval.expires_at);
        if selected.exhausted
            || expires_at <= now
            || policy
                .frame_provider
                .require_task_roster(&task.tenant, &intent.execution, &dispatch.roster)
                .is_err()
        {
            return Ok(None);
        }
        return Ok(Some(SelectedWorkerExecutionProof {
            original_frame_policy: None,
            write_head: None,
            ordinary_scalar_input:None,protected_lance_input:None,lance_quality_input:None,
            materialization_reader: None,
            materialization_empty_declaration:None,
            materialization_native_input:None, shuffle_iceberg_native_input:None,
            expires_at,
            task_revision: dispatch.revision,
            worker_enrollment_revision: transport.enrollment_revision,
            worker_registration_revision: worker.registration_revision,
            execution_route: execution,
            worker_fence: worker.fence,
        }));
    }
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
    let successor = approval.exchange_successor(intent, accepted);
    if successor.is_none() && !approval.matches(intent, accepted) {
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
    let owner = if let Some(expected) = successor {
        let Some(current) = shuffle_successor(&mut selected, &execution, &expected, now)? else {
            return Ok(None);
        };
        if !crate::shuffle::continuation(
            view, g, applied, &current.anchor, &record, |key| selected.get(key),
        )? || selected.exhausted {
            return Ok(None);
        }
        current
    } else {
        let Some(current) = selected.ddl_owner_purpose(
            &accepted.original_owner,
            &execution,
            now,
            CoordinatorPurpose::ExistingExecutionRead,
        )? else {
            return Ok(None);
        };
        current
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
    let issued = if let Some(plan) = &approval.lance_ordinary {
        if plan.fingerprint() != intent.seal_sha256
            || plan.principal != approval.principal
            || plan.source.table.tenant != approval.tenant
            || !crate::source::apply::lance_ordinary_slot::current(&mut selected, plan)?
            || !crate::source::apply::lance_ordinary_slot::parent(
                &mut selected,
                plan,
                &source,
                now,
            )?
        {
            return Ok(None);
        }
        window::Issued::LanceOrdinary(revision, plan.commitment().map_err(err)?)
    } else {
        window::Issued::new(revision, approval)
    };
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
    if let Some(p)=&approval.projected {
        if !matches!(admission.origin, QueryOrigin::Ordinary | QueryOrigin::Session{..})||p.fingerprint()!=admission.raw_request_fingerprint{
            return Ok(None);
        }
    }
    let mut expires_at = owner_expiry(&owner, Some(&admission))
        .min(task_anchor.anchor.expires_at)
        .min(dispatch.expiry)
        .min(worker.expires_at)
        .min(approval.expires_at)
        .min(floor);
    if approval.iceberg_cdc {
        let Some(input) = approval.iceberg.as_ref() else {
            return Ok(None);
        };
        let Some(until) = iceberg::cdc(&mut selected, approval, input, query, now)? else {
            return Ok(None);
        };
        expires_at = expires_at.min(until);
    } else if let QueryOrigin::ScheduledRun(run) = admission.origin {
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
    } else if let QueryOrigin::ScheduledMaterialization(run) = admission.origin {
        let Some(selection) = selected.scheduled_materialization(
            run, &admission.owner, Some(&accepted.original_owner), now,
        )? else { return Ok(None); };
        if selection.schedule.lease.is_none()
            || approval.quality.is_some() || approval.iceberg_cdc
            || approval.materialization_reader.is_some() || approval.indexed.is_some()
            || approval.paimon.is_some() || approval.paimon_read.is_some()
            || approval.external_lance.is_some() || approval.lance_ordinary.is_some()
            || approval.insert.is_some() || approval.embedding.is_some()
        {
            return Ok(None);
        }
        let Some(first) = approval.iceberg.as_deref() else { return Ok(None); };
        // The dedicated refresh writer is revalidated by iceberg::authorized
        // against its exact private candidate and original SQL intent below.
        for input in std::iter::once(first).chain(&approval.shuffle_additional_inputs) {
            if input.authorization_revision != run.authorization_revision
                || approval.materialization.is_none()
                    && !selection.declaration.identity.sources.iter().filter_map(|source|source.ordinary()).any(|source|
                        source.catalog == input.catalog && source.catalog_incarnation == input.catalog_incarnation
                        && source.schema == input.schema && source.table == input.table
                        && source.table_uuid == input.table_uuid && source.tenant == approval.tenant)
            {
                return Ok(None);
            }
        }
        expires_at = expires_at.min(selection.until);
    } else if !foreground_origin(
        admission.origin,
        approval.dataset_snapshot.is_some() || approval.dataset_flight.is_some() || approval.ordinary_scalar.is_some() || approval.lance_quality.is_some() || approval.protected_lance.is_some() || approval.iceberg.is_some() || approval.native_ann.is_some() || approval.materialization_empty.is_some()
            || approval.materialization_reader.is_some()
            || approval.paimon_read.is_some()
            || approval.external_lance.is_some()
            || approval.lance_ordinary.is_some()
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
    if let Some(a) = &approval.native_ann {
        let Some(until) = native_ann::current(&mut selected, a, approval, accepted, source_route, now, provider)? else {return Ok(None)};
        expires_at=expires_at.min(until);
    }
    let mut materialization_reader = None;
    if let Some(reader) = &approval.materialization_reader {
        if reader.intent.dependency.is_some(){return Ok(None)}
        let publication = selected.original_publication_revision(&reader.intent.owner)?;
        if crate::source::apply::materialization_reader::authorize(
            &mut selected, &reader.intent, publication, source_route, now, provider,
        )?.is_none() {
            return Ok(None);
        }
        let Some((revision, row)) = crate::source::apply::materialization_reader::current(
            &mut selected, &reader.intent, now,
        )? else { return Ok(None); };
        let meta_protocol::source::materialization::ReaderSelection::Pinned(generation) = &row.selection
            else { return Ok(None); };
        if revision != reader.pin_revision || generation.native_snapshot != reader.snapshot
            || generation.native_head_sha256 != reader.native_head_sha256
            || generation.metadata.content_sha256 != reader.metadata_sha256
        {
            return Ok(None);
        }
        let logical = &reader.intent.logical;
        let physical = meta_protocol::source::acl::TableIdentity {
            tenant: logical.tenant.clone(), catalog: logical.catalog.clone(),
            schema: meta_protocol::source::materialization::CANDIDATE_SCHEMA.into(),
            table: generation.physical.clone(),
        };
        let key = published::source_head_identity_key(selected.generation, &physical, &generation.catalog_incarnation)
            .map_err(err)?;
        let Some(SourceCell::IcebergHead(head)) = selected.source(key)? else { return Ok(None); };
        // The exact original native head is selected by the same persisted
        // query pin above. Return the independent external proof root, never
        // infer a member from the request's path or membership commitment.
        let exact = meta_protocol::managed::iceberg::IcebergInputProvenance::selected_native(&head, true).map_err(err)?;
        let meta_protocol::managed::iceberg::IcebergInputProvenance::NativeMembershipEvidence { digest, canonical, namespace } = exact
            else { return Ok(None); };
        let Some(policy) = crate::source::apply::native_origin::current_for_identity(
            &mut selected, source_route, now, provider,&head.identity,
        )? else { return Ok(None); };
        if !crate::source::apply::native_origin::historical::matches(&mut selected, &policy, &namespace)? {
            return Ok(None);
        }
        if digest != reader.membership_sha256 || head.commitment().map_err(err)? != generation.native_head_sha256
            || selected.exhausted { return Ok(None); }
        expires_at = expires_at.min(row.valid_through);
        materialization_reader = Some(crate::source::worker::MaterializationReaderProof {
            canonical_membership: canonical,
            canonical_generation: row.wire_bytes().map_err(err)?,
        });
        // This is only the original root/row observation. The accepting
        // Worker's independent verified provider-stream check is the final
        // member/version/metadata-schema gate before any physical I/O.
    }
    if let Some(target) = &approval.paimon_read {
        if target.quality.is_none() && accepted.original_owner.execution_id != intent.execution
            || !paimon::read_allowed(&mut selected, approval, target, &accepted.original_owner, intent, source_route, now, provider)? {
            return Ok(None);
        }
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
        let allowed=if target.mutation_read.is_some() {
            accepted.original_owner.execution_id==intent.execution &&
                paimon::matched_delete(&mut selected,approval,target,&accepted.original_owner,intent,source_route,now,provider)?
        } else {paimon::authorized(&mut selected, approval, target, &accepted.original_owner, source_route, now)?};
        if !allowed {
            return Ok(None);
        }
    }
    if let Some(plan)=&approval.dataset_snapshot {
        let Some(until)=crate::source::apply::training::ordinary_iceberg::worker(&mut selected,plan,&accepted.original_owner,
            &admission,&approval.principal,approval.acceptance_sha256,&worker.registration.capability_inventory,
            source_route,now,provider)? else{return Ok(None)};
        expires_at=expires_at.min(until);
    }
    if let Some(plan) = &approval.dataset_flight {
        let Some(until) = crate::source::apply::dataset_flight::select(&mut selected, plan,
            &accepted.original_owner, &admission, &approval.principal, approval.acceptance_sha256,
            &worker.registration.capability_inventory, now, provider)? else { return Ok(None); };
        expires_at = expires_at.min(until);
    }
    let ordinary_scalar_input=if let Some(p)=&approval.ordinary_scalar {
        let Some(value)=crate::source::apply::lance_declaration::scalar_read::worker(&mut selected,p,&accepted.original_owner,&admission,
            &approval.principal,approval.acceptance_sha256,source_route,now,provider)? else{return Ok(None);};
        Some(value)
    }else{None};
    let lance_quality_input=if let Some(p)=&approval.lance_quality{
        let Some(evidence)=crate::source::apply::lance_quality_reader::worker(&mut selected,p,source_route,now,provider)? else{return Ok(None);};
        Some(evidence)
    }else{None};
    let protected_lance_input=if let Some(p)=&approval.protected_lance {
        let Some(evidence)=crate::source::apply::protected_lance_task::select(&mut selected,p,
            &accepted.original_owner,&admission,&approval.principal,approval.acceptance_sha256,source_route,now,provider)? else{return Ok(None);};
        Some(evidence)
    }else{None};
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
    let mut materialization_native_input=None;
    let mut shuffle_iceberg_native_input = None;
    // Do not expose a partial exchange proof. Every input uses this dispatch's
    // original owner, subject, authorization revision and the same selected view.
    let more = &approval.shuffle_additional_inputs;
    let mut exchange = Vec::new();
    if !more.is_empty() {
        exchange.extend(b"PSM1");
        exchange.push((more.len() + 1) as u8);
    }
    for input in approval.iceberg.as_deref().into_iter().chain(more) {
        let Some((until, head, native_input)) = iceberg::authorized(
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
        if approval.shuffle_native {
            if approval.remote_shuffle.is_none() || write_head.is_some() { return Ok(None); }
            if more.is_empty() {
                shuffle_iceberg_native_input = native_input;
            } else {
                let Some(proof) = native_input else { return Ok(None); };
                if proof.is_empty() || exchange.len() + 4 + proof.len() > 64 * 1024 {
                    return Ok(None);
                }
                exchange.extend((proof.len() as u32).to_be_bytes());
                exchange.extend(proof);
            }
        } else {
            materialization_native_input=native_input;
        }
    }
    if !more.is_empty() {
        shuffle_iceberg_native_input = Some(exchange);
    }
    if materialization_native_input.is_some()!=approval.materialization_native
        || shuffle_iceberg_native_input.is_some() != approval.shuffle_native {
        return Ok(None);
    }
    let mut materialization_empty_declaration=None;
    if let Some(empty)=&approval.materialization_empty {
        let Some((until,head,evidence))=crate::source::apply::refresh::empty_task_authority(
            &mut selected,&accepted.original_owner,&approval.tenant,&approval.principal,
            approval.acceptance_sha256,empty,source_route,now,provider)? else {return Ok(None);};
        expires_at=expires_at.min(until);
        write_head=Some(head);
        materialization_empty_declaration=Some(evidence);
    }
    if write_head.is_some()
        != (approval.insert.is_some() || approval.materialization.is_some() || approval.materialization_empty.is_some() || approval.iceberg_cdc)
        || expires_at <= now || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(SelectedWorkerExecutionProof {
            original_frame_policy: None,
        write_head,
        ordinary_scalar_input,protected_lance_input,lance_quality_input,
        materialization_reader,
        materialization_empty_declaration,
        materialization_native_input,
        shuffle_iceberg_native_input,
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
        QueryOrigin::ScheduledQuality { .. }
        | QueryOrigin::ScheduledRun(_)
        | QueryOrigin::ScheduledCdc(_)
        | QueryOrigin::ScheduledMaterialization(_) => false,
    }
}

#[cfg(test)]
mod tests;
