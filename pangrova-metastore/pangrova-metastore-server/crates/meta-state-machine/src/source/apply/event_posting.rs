// SPDX-License-Identifier: Apache-2.0
//! The completed source task and the independent publisher are different
//! Workers. The first is checked historically, the second against its live lease.
use super::*;
use meta_protocol::{
    command::InstantValue,
    source::event::{dispatch::{self, Dispatch}, posting::{Observation, Permit, Publication, Query}, slot::{self, Phase}},
    task::window::TaskWindowIdentity,
    worker::WorkerLifecycle,
};

pub(super) fn joined(
    selected: &mut Selected<'_, '_>,
    plan: &Dispatch,
    fingerprint: Option<[u8;32]>,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some((expires, _)) = super::event_dispatch::completed(selected, plan, target, now)? else {
        return Ok(None);
    };
    let seal = plan.original().map_err(err)?;
    let Some(attempt) = &seal.attempt else {return Ok(None)};
    let execution = &attempt.query_or_job_id;
    if let Some(hash) = fingerprint {
        if !crate::source::journal::write::pending_event(selected, execution, hash)? {
            return Ok(None);
        }
    }
    let window = TaskWindowIdentity {
        execution_id: execution.clone(),
        window_id: [b"realtime-event/v1/".as_slice(), &plan.seal_hash()].concat(),
        attempt_number: 1,
    };
    let Some(until) = super::external_window::joined(
        selected, seal, window, plan.seal_hash(), target, now,
    )? else {return Ok(None)};
    Ok((!selected.exhausted).then_some(expires.min(until)))
}

pub(super) fn publisher(
    selected: &mut Selected<'_, '_>,
    plan: &Dispatch,
    permit: &Permit,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some(cut) = joined(selected, plan, Some(permit.commit), target, now)? else {return Ok(None)};
    let worker = &permit.issuer.worker;
    let Some(member) = selected.registered_worker_by_id(&worker.worker_id, now)? else {
        return Ok(None);
    };
    let deadline = InstantValue {
        epoch_second: (permit.deadline_ms / 1000) as i64,
        nano: (permit.deadline_ms % 1000) as u32 * 1_000_000,
    };
    if member.lifecycle != WorkerLifecycle::Ready || member.fence.identity != *worker
        || member.registration.identity != *worker || member.expires_at <= now
        || deadline <= now || selected.exhausted {
        return Ok(None);
    }
    Ok(Some(cut.min(member.expires_at).min(deadline)))
}

#[allow(clippy::too_many_arguments)]
pub fn read_realtime_event_publication(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    query: &Query,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    provider: &rustls::crypto::CryptoProvider,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Observation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = selected.coordinator_owner_purpose(
        transport.certificate_sha256, transport.enrollment_revision, &query.actor,
        &query.incarnation, target, now, CoordinatorPurpose::NewQuery,
    )? else {return Ok(None)};
    if query.history.is_some() {
        return training::history_metadata(&mut selected, query, target, transport, now, valid_through, provider);
    }
    if let Some(request)=&query.retained {
        let q=&request.selection;
        if query.original_step.is_some() || query.commit.is_some() || query.resolve_revision.is_some()
            || query.membership!=[0;32] || query.manifest!=[0;32] || query.table!=q.source.table
            || query.table_id!=q.source.table_id || query.catalog_revision!=q.source.deployment_revision
            || query.catalog_incarnation!=q.source.deployment_incarnation || query.principal!=q.principal
            || query.actor!=q.owner.owner_id || query.incarnation!=q.owner.owner_incarnation
            || q.owner.coordinator_certificate_sha256!=transport.certificate_sha256
            || q.owner.coordinator_enrollment_revision!=transport.enrollment_revision
        {return Ok(None)}
        let Some(auth)=training::retained_event(&mut selected,q,target,now,provider,false)?
            else {return Ok(None)};
        let Some((base,frame))=event_merge::history(&mut selected,request)? else {return Ok(None)};
        let until=auth.expires_at.map_or(valid_through,|cut| valid_through.min(cut));
        return Ok((!selected.exhausted && now<until).then_some(Observation{
            valid_through:until,state:Publication::Retained(base,frame),
            assignment:None,slots:Vec::new(),
        }));
    }
    if let Some(original) = &query.original_step {
        let scope = original.authority();
        let source = scope.source;
        if query.commit.is_some() || query.resolve_revision.is_some()
            || query.membership != [0;32] || query.manifest != [0;32]
            || query.table != source.table || query.table_id != source.table_id
            || query.catalog_revision != source.deployment_revision
            || query.catalog_incarnation != source.deployment_incarnation
            || query.principal != scope.principal || query.actor != scope.owner.owner_id
            || query.incarnation != scope.owner.owner_incarnation
            || scope.owner.coordinator_certificate_sha256 != transport.certificate_sha256
            || scope.owner.coordinator_enrollment_revision != transport.enrollment_revision
        {
            return Ok(None);
        }
        use meta_protocol::source::event::publication::{Command,Row};
        let row = match selected.source(original.key(generation).map_err(err)?)? {
            Some(SourceCell::EventPublication(Row::Merge(step)))=> Command::Merge(step.command),
            Some(SourceCell::EventPublication(Row::Genesis(step)))=> Command::Genesis(step),
            Some(SourceCell::EventPublication(Row::Creation(step)))=> Command::Initialize(step),
            Some(SourceCell::EventPublication(Row::Objects(step)))=> Command::Objects(step),
            _=>return Ok(None),
        };
        if !row.contains(original) || selected.exhausted { return Ok(None); }
        let Some(auth) = event_publication::proof(&mut selected, &row, target, now, provider)? else {
            return Ok(None);
        };
        let until = auth.expires_at.map_or(valid_through, |until| valid_through.min(until));
        let state=match &row {
            Command::Merge(m) if m.adopted()=>{
                let Some(proof)=event_merge::retained(&mut selected,m.selection(),false)? else {return Ok(None)};
                let head=m.head(&proof.base,proof.rows).map_err(err)?;
                let current=selected.source(published::source_head_key(generation,source).map_err(err)?)?;
                if !matches!(current,Some(SourceCell::EventHead(h)) if *h==head) || m.stage()!=proof.stage {
                    return Ok(None)
                }
                Publication::Retained(Box::new(head),row.canonical().map_err(err)?)
            }
            _=>Publication::Step(Box::new(row)),
        };
        return Ok((!selected.exhausted && now < until).then_some(Observation {
            valid_through: until, state, assignment: None, slots: Vec::new(),
        }));
    }
    let t = &query.table;
    let Some(acl) = load_acl(&mut selected, &t.tenant, &query.principal)? else {return Ok(None)};
    let refs = acl.refs();
    let rights = acl.view(&refs);
    if rights.require_active(&query.principal,&t.tenant).is_err()
        || rights.require_insert(&query.principal,t).is_err()
        || !read::semantic::visible_catalog(&mut selected,&t.tenant,&t.catalog)?
    {
        return Ok(None);
    }
    let key = catalog::catalog_current_key(generation,&t.catalog).map_err(err)?;
    let Some(CatalogCell::Current(catalog)) = selected.catalog(key)? else {return Ok(None)};
    let key = published::source_head_identity_key(generation,t,&query.catalog_incarnation).map_err(err)?;
    let Some(SourceCell::EventHead(head)) = selected.source(key)? else {return Ok(None)};
    let s = &head.source;
    let matches = match query.resolve_revision {
        Some(revision) => query.commit.is_none()
            && query.table_id.is_empty() && query.membership == [0;32] && query.manifest == [0;32]
            && matches!(selected.acl(AclIdentity::AuthorizationRevision)?,
                        Some(AclCell::AuthorizationRevision(current)) if current == revision && revision != 0),
        None => s.table_id == query.table_id && head.membership == query.membership
            && head.manifest.content_sha256 == query.manifest,
    };
    if !matches || s.table != *t || s.deployment_revision != query.catalog_revision
        || s.deployment_incarnation != query.catalog_incarnation || selected.exhausted
        || catalog.require_lance_source(t,&s.deployment_incarnation,s.deployment_revision,&s.dataset_uri).is_err() {
        return Ok(None);
    }
    let mut observation = Observation {state: Publication::Head(head), valid_through, assignment: None, slots: Vec::new()};
    let Some((execution,fingerprint)) = &query.commit else {return Ok(Some(observation))};
    let key = dispatch::key(generation,execution).map_err(err)?;
    let Some(SourceCell::EventDispatch(plan)) = selected.source(key)? else {return Ok(None)};
    let Some(owner) = plan.original().map_err(err)?.attempt.and_then(|a| a.execution_owner) else {
        return Ok(None);
    };
    if owner.owner_id != query.actor || owner.owner_incarnation != query.incarnation
        || plan.tenant != t.tenant || plan.principal != query.principal
        || plan.table_id != query.table_id || plan.catalog_incarnation != query.catalog_incarnation
        || plan.target != format!("{}.{}.{}",t.catalog,t.schema,t.table)
        || plan.revision != query.catalog_revision || plan.membership != query.membership
        || plan.manifest != query.manifest {
        return Ok(None);
    }
    let Some(until) = joined(&mut selected,&plan,Some(*fingerprint),target,now)? else {return Ok(None)};
    observation.valid_through = valid_through.min(until);
    let prefix = slot::prefix(generation,&plan.seal_hash()).map_err(err)?;
    let mut inventory = slot::Inventory::default();
    let mut ready = true;
    let complete = selected.table_range::<SourceCell>(&prefix,slot::Inventory::LIMIT,|_,page|{
        for (_,row) in page.rows {
            let SourceCell::EventSlot(v) = row else {return Err(err("invalid event stage row"))};
            inventory.include(&v.issue).map_err(err)?;
            plan.owns(&v.issue).map_err(err)?;
            match &v.phase {
                Phase::Verified(_) => {}
                Phase::Publishing(_,permit) if permit.commit == *fingerprint => {}
                Phase::Published(_,result) if result.permit.commit == *fingerprint => {}
                _ => ready = false,
            }
            observation.slots.push(*v);
        }
        Ok(())
    })?;
    observation.assignment = Some(plan);
    Ok((complete && ready && !selected.exhausted).then_some(observation))
}

pub(super) fn assignment(
    selected: &mut Selected<'_, '_>,
    command: &slot::Command,
    value: &meta_protocol::source::event::posting::Commit,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, Box<Dispatch>)>> {
    let query = &value.query;
    let execution = &query.owner.execution_id;
    let key = dispatch::key(selected.generation,execution).map_err(err)?;
    let Some(SourceCell::EventDispatch(plan)) = selected.source(key)? else {return Ok(None)};
    let Some(owner) = plan.original().map_err(err)?.attempt.and_then(|a|a.execution_owner) else {
        return Ok(None);
    };
    let t = &query.scope.target;
    if plan.seal_hash()!=command.fingerprint || owner.owner_id != command.actor
        || owner.owner_incarnation != command.incarnation || owner.fencing_token as i64 != query.owner.fence
        || plan.tenant != t.tenant || plan.principal != query.scope.principal
        || plan.catalog_incarnation != t.catalog_incarnation || plan.revision != query.scope.catalog_revision
        || plan.version != query.expected_head_revision || plan.target != format!("{}.{}.{}",t.catalog,t.schema,t.table)
        || plan.epoch != value.stream.stream_epoch || plan.term != value.stream.maintenance_term {
        return Ok(None);
    }
    let Some(until)=joined(selected,&plan,None,route,now)? else {return Ok(None)};
    Ok(Some((until,plan)))
}

impl Transition<'_> {
    pub(super) fn event_checkpoint(&mut self, selected: &mut Selected<'_, '_>, intent:&slot::Command,
        value:&meta_protocol::source::event::posting::Commit) -> Result<Vec<Change>,PlanError> {
        use meta_protocol::source::{acl::TableIdentity, stream::history::Publication};
        let cmd=self.cmd;
        let Some((_,plan))=assignment(selected,intent,value,&cmd.route,cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        let query = &value.query;
        if !selected.permits_quality_commit(&cmd.route,query,value.rule_revision,None,cmd.observed_at,self.provider)? {
            return Err(PlanError::Denied);
        }
        let t=&query.scope.target;
        let table=TableIdentity {tenant:t.tenant.clone(),catalog:t.catalog.clone(),schema:t.schema.clone(),table:t.table.clone()};
        let key=published::source_head_identity_key(selected.generation,&table,&t.catalog_incarnation).map_err(err)?;
        let Some(SourceCell::EventHead(head))=selected.source(key)? else {return Err(PlanError::Denied)};
        if head.source.table_uuid().map_err(err)?!=t.table_uuid || head.source.table_id!=plan.table_id {
            return Err(PlanError::Denied);
        }
        let Some(proof) = published_slots(selected, &plan, &value.stream, query.commit_fingerprint)? else {
            return Err(PlanError::Denied);
        };
        let rows = proof.rows;
        let bytes = proof.bytes;
        let stages = proof.terminals.len() as u64;
        let source_digest = proof.digest;
        if source_digest!=intent.template_sha256 {return Err(PlanError::Denied)}
        super::stream_commit::append(selected,super::stream_commit::Original {
            target:&table,principal:&query.scope.principal,query_id:&query.owner.execution_id,
            table_uuid:t.table_uuid,fingerprint:query.commit_fingerprint,commit:&value.stream,
        },Publication::Event {
            source_version:plan.version,committed_rows:rows,committed_stages:stages,committed_bytes:bytes,source_digest,
        },self.applied.index)
    }
}

struct PublishedSlots {
    rows: u64,
    bytes: u64,
    digest: [u8; 32],
    terminals: Vec<meta_protocol::source::stream::history::Terminal>,
}

// Commit and exact historical reads must bind every slot in template order.
// A partial result is never interpreted as a successful empty publication.
fn published_slots(
    selected: &mut Selected<'_, '_>,
    plan: &Dispatch,
    commit: &meta_protocol::source::stream::commit::Commit,
    fingerprint: [u8; 32],
) -> io::Result<Option<PublishedSlots>> {
    use meta_protocol::source::stream::history::Terminal;
    let Ok(proof) = commit.selection(fingerprint) else { return Ok(None) };
    let [range] = proof.ranges.as_slice() else { return Ok(None) };
    if proof.stream != plan.stream || proof.checkpoint != plan.checkpoint || proof.provider != plan.provider
        || proof.incarnation != plan.incarnation || range.topic != plan.topic || range.partition != plan.partition
        || range.start != plan.start || range.end != plan.end
        || plan.epoch != commit.stream_epoch || plan.term != commit.maintenance_term {
        return Ok(None);
    }
    let seal = plan.seal_hash();
    let prefix = slot::prefix(selected.generation, &seal).map_err(err)?;
    let mut inventory = slot::Inventory::default();
    let mut records = std::collections::BTreeMap::new();
    let mut rows = 0;
    let mut bytes = 0;
    let mut ready = true;
    let complete = selected.table_range::<SourceCell>(&prefix, slot::Inventory::LIMIT, |_, page| {
        for (_, cell) in page.rows {
            let SourceCell::EventSlot(v) = cell else { return Err(err("invalid publication inventory")) };
            inventory.include(&v.issue).map_err(err)?;
            plan.owns(&v.issue).map_err(err)?;
            let Phase::Published(original, result) = v.phase else { ready = false; continue };
            if result.permit.commit != fingerprint { ready = false; continue }
            let (_, fragment) = v.issue.originals().map_err(err)?;
            let template = v.issue.template().map_err(err)?;
            rows += fragment.rows as u64;
            bytes += original.size_bytes as u64;
            let terminal = Terminal {
                template,
                stage: result.permit.stage,
                request: result.permit.issuer.request,
                shard: fragment.shard_id.as_slice().try_into().map_err(err)?,
                version: result.version,
                epoch: result.epoch,
                inserted: result.inserted,
                rows: fragment.rows as u64,
            };
            if records.insert(template, terminal).is_some() { ready = false; }
        }
        Ok(())
    })?;
    if !ready || !complete || selected.exhausted || range.decoded != rows {
        return Ok(None);
    }
    Ok(Some(PublishedSlots {
        rows, bytes, digest:terminal_digest(seal,fingerprint,records.values()),
        terminals: records.into_values().collect(),
    }))
}

pub(in crate::source) fn terminal_digest<'a>(
    seal:[u8;32],fingerprint:[u8;32],
    records:impl IntoIterator<Item=&'a meta_protocol::source::stream::history::Terminal>
)->[u8;32]{
    use sha2::{Digest,Sha256};
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-EVENT-TERMINALS-V17\0");
    digest.update(seal);
    digest.update(fingerprint);
    for receipt in records {
        digest.update(receipt.template);
        digest.update(receipt.stage);
        digest.update(receipt.request);
        digest.update(receipt.version.to_be_bytes());
        digest.update(receipt.epoch.to_be_bytes());
        digest.update(receipt.inserted.to_be_bytes());
    }
    digest.finalize().into()
}

// Caller already checked the live stream owner, target UUID and read/write
// privileges. No live publisher or active execution is required for history.
pub(in crate::source) fn committed_terminals(
    selected: &mut Selected<'_, '_>,
    enrollment: &meta_protocol::source::stream::checkpoint::Enrollment,
    receipt: &meta_protocol::source::stream::history::Receipt,
) -> io::Result<Option<Vec<meta_protocol::source::stream::history::Terminal>>> {
    use meta_protocol::source::stream::history::Publication;
    let Publication::Event {
        source_version, committed_rows, committed_bytes, committed_stages, source_digest,
    } = receipt.publication else { return Ok(None) };
    let key = dispatch::key(selected.generation, &receipt.position.query_id).map_err(err)?;
    let Some(SourceCell::EventDispatch(plan)) = selected.source(key)? else { return Ok(None) };
    if !plan.enrolled(enrollment) || plan.version != source_version {
        return Ok(None);
    }
    let Some(proof) = published_slots(selected, &plan, &receipt.commit, receipt.fingerprint)? else { return Ok(None) };
    if proof.rows != committed_rows || proof.bytes != committed_bytes
        || proof.terminals.len() as u64 != committed_stages || proof.digest != source_digest {
        return Ok(None);
    }
    Ok(Some(proof.terminals))
}
