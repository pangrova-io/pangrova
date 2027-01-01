// SPDX-License-Identifier: Apache-2.0
//! Select one original publication. Its verified files remain distinct from
//! its SDK metadata receipt and the final atomic source head change.
use super::*;
use crate::source::apply::lance_namespace::binding::{self as names, SelectedHead};
use ordinary::{Finish, Publication, PublicationState};

fn retained(
    selected: &mut Selected<'_, '_>,
    v: &Publication,
) -> io::Result<Option<Box<PublicationState>>> {
    match selected.source(v.key(selected.generation).map_err(err)?)? {
        Some(SourceCell::LancePublication(row)) => Ok(Some(row)),
        None => Ok(None),
        _ => Err(err("foreign ordinary publication")),
    }
}

pub(super) fn authorized(
    selected: &mut Selected<'_, '_>,
    v: &Publication,
    step: &Finish,
    route: &MetaScopeRoute,
    now: InstantValue,
    lease: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let old = retained(selected, v)?;
    match old.as_deref() {
        Some(r) if matches!(step, Finish::Reserve) && r.original == v.issued() => {}
        Some(r) if &r.original == v => {
            // A delayed ACK can retain only the pre-authorized immutable object;
            // it cannot start IO, observe a version or advance the head.
            if matches!(step, Finish::Ack(_)) {
                return Ok((!selected.exhausted).then_some(lease));
            }
        }
        None if matches!(step, Finish::Issue) => {}
        _ => return Ok(None),
    }
    let Some(owner) = selected.ddl_owner(&v.query.owner, route, now)? else {
        return Ok(None);
    };
    let Some((worker_route, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(None);
    };
    if worker_route.group_id != route.group_id
        || worker_route.cluster_incarnation != route.cluster_incarnation
    {
        return Ok(None);
    }
    let Some(worker) = selected.registered_worker_by_id(&v.worker, now)? else {
        return Ok(None);
    };
    let id = &worker.fence.identity;
    let registration = &worker.registration;
    let host = if registration.host.contains(':') && !registration.host.starts_with('[') {
        format!("[{}]", registration.host)
    } else {
        registration.host.clone()
    };
    let endpoint = format!(
        "http://{host}:{}/v1/native-dataset/control",
        registration.http_port
    );
    if id.admission_domain_id != v.domain
        || id.incarnation_id != v.incarnation
        || endpoint != v.endpoint
        || worker.lifecycle != registry::WorkerLifecycle::Ready
        || worker.expires_at <= now
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(
        lease
            .min(worker.expires_at)
            .min(owner.member_expires_at)
            .min(owner.anchor.anchor.expires_at),
    ))
}

/// Election is immutable. Historical reads never require a fresh grant to
/// execute the old task, and cannot manufacture one from these receipts.
pub(in crate::source) fn retained_winners(
    selected: &mut Selected<'_, '_>,
    row: &PublicationState,
) -> io::Result<bool> {
    match winners(selected, &row.original, None) {
        Ok((plan, _)) => Ok(plan.source == row.logical_source() && !selected.exhausted),
        Err(PlanError::Storage(e)) => Err(e),
        Err(_) => Ok(false),
    }
}

pub(super) fn winners(
    selected: &mut Selected<'_, '_>,
    v: &Publication,
    mut members: Option<&mut Vec<meta_protocol::object::ImmutableObjectRef>>,
) -> Result<(ordinary::Allocation, u64), PlanError> {
    let q = &v.query;
    let mut elected_worker = false;
    let mut rows = 0_u64;
    let mut files = 0_usize;
    let mut reference: Option<ordinary::Allocation> = None;
    let mut previous = None;
    for w in &v.winners {
        let slot = get(selected, &w.seal, 0)?.ok_or(PlanError::Denied)?;
        let Phase::Verified(transaction) = &slot.phase else {
            return Err(PlanError::Denied);
        };
        let plan = &slot.issue.allocation;
        let identity = plan
            .original()
            .map_err(err)?
            .attempt
            .ok_or(PlanError::Denied)?;
        let peer = identity
            .worker_execution_identity
            .ok_or(PlanError::Denied)?;
        elected_worker |=
            peer.admission_domain_id == v.domain && peer.incarnation_id == v.incarnation;
        if v.stage_projection.is_some()
            && (peer.admission_domain_id != v.domain || peer.incarnation_id != v.incarnation)
        {
            return Err(PlanError::Denied);
        }
        let owner = identity.execution_owner.ok_or(PlanError::Denied)?;
        let key = (identity.stage_id, identity.partition_id);
        if previous.is_some_and(|k| k >= key)
            || slot.issue.empty != (w.rows == 0)
            || transaction.content_sha256 != w.transaction
            || slot.certificate != q.owner.coordinator_certificate_sha256
            || slot.enrollment != q.owner.coordinator_enrollment_revision
            || identity.query_or_job_id != q.owner.execution_id
            || owner.owner_id != q.owner.owner_id
            || owner.owner_incarnation != q.owner.owner_incarnation
            || owner.fencing_token != q.owner.fence as u64
            || !v.source_matches(plan).map_err(err)?
        {
            return Err(PlanError::Denied);
        }
        previous = Some(key);
        if let Some(base) = &reference {
            if base.source != plan.source
                || base.manifest != plan.manifest
                || base.authorization != plan.authorization
                || base.source_digest != plan.source_digest
                || base.write_id != plan.write_id
                || base.schema != plan.schema
            {
                return Err(PlanError::Denied);
            }
        } else {
            reference = Some(plan.clone());
        }
        let data = verified_data(selected, &slot)?.ok_or(PlanError::Denied)?;
        files += data.len();
        if let Some(captured) = members.as_mut() {
            if captured.len() + data.len() > 256 {
                return Err(PlanError::Denied);
            }
            captured.extend(data);
        }
        rows = rows.checked_add(w.rows).ok_or(PlanError::Denied)?;
    }
    let plan = reference.ok_or(PlanError::Denied)?;
    if !elected_worker || files > 256 || selected.exhausted {
        return Err(PlanError::Denied);
    }
    Ok((plan, rows))
}

fn binding(
    selected: &mut Selected<'_, '_>,
    v: &Publication,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<(SelectedHead, u64), PlanError> {
    let q = &v.query;
    let (plan, rows) = winners(selected, v, None)?;
    if !current(selected, &plan)?
        || !parent(selected, &plan, route, now)?
        || !journal::ordinary_owner(selected, &plan, route, now, provider)?
    {
        return Err(PlanError::Denied);
    }
    let g = selected.generation;
    let lookup = names::select(
        selected,
        &plan.source.table,
        &plan.source.deployment_incarnation,
    )?
    .ok_or(PlanError::Denied)?;
    let head = &lookup.current.head;
    if head.rows.checked_add(rows) != Some(v.rows)
        || lookup.logical_source() != plan.source
        || head.version != v.version
        || head.head_revision != q.expected_head_revision
        || head.accepted.is_some()
        || selected.exhausted
    {
        return Err(PlanError::Denied);
    }
    let mut requires_stage_projection = false;
    if let Some(key) = meta_protocol::source::file::import::possible_child(g, &q.owner.execution_id)
        .map_err(err)?
    {
        if let Some(SourceCell::StageChild(edge)) = selected.source(key)? {
            let key = meta_protocol::source::file::import::key(g, &edge.import_id).map_err(err)?;
            let Some(SourceCell::StageImport(job)) = selected.source(key)? else {
                return Err(PlanError::Denied);
            };
            if rows != job.original.paths.len() as u64 {
                return Err(PlanError::Denied);
            }
            if job.original.exact {
                requires_stage_projection = true;
                let claim = job.progress.native.as_ref().ok_or(PlanError::Denied)?;
                claim
                    .require_original(&job)
                    .map_err(|_| PlanError::Denied)?;
                let (expected, observed) = v.stage_projection.ok_or(PlanError::Denied)?;
                let identity = claim.identity();
                if v.version == 0
                    || claim.projection != expected
                    || (v.joined != [0; 32] && observed != expected)
                    || v.worker != identity.worker_id
                    || v.domain != identity.admission_domain_id
                    || v.incarnation != identity.incarnation_id
                {
                    return Err(PlanError::Denied);
                }
                let member = selected
                    .registered_worker(&identity, now)?
                    .ok_or(PlanError::Denied)?;
                if !claim.matches_worker(&member.registration)
                    || member.lifecycle != registry::WorkerLifecycle::Ready
                    || member.expires_at <= now
                {
                    return Err(PlanError::Denied);
                }
            }
        }
    }
    if requires_stage_projection != v.stage_projection.is_some() || selected.exhausted {
        return Err(PlanError::Denied);
    }
    Ok((lookup, rows))
}

impl Transition<'_> {
    pub(super) fn ordinary_publication(
        &mut self,
        selected: &mut Selected<'_, '_>,
        v: &Publication,
        step: &Finish,
        index: u32,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let old = retained(selected, v)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let revision = self.applied.index;
        let mut cells = vec![];
        let mut head = None;
        if !matches!(step, Finish::Ack(_)) {
            let (current, _) = binding(selected, v, &cmd.route, cmd.observed_at, self.provider)?;
            if !selected.permits_quality_commit(
                &cmd.route,
                &v.query,
                v.rule_revision,
                v.proof.as_ref(),
                cmd.observed_at,
                self.provider,
            )? {
                return Err(PlanError::Denied);
            }
            Self::transfer_receipt_budget(selected)?;
            head = Some(current);
        }
        let record = match (old, step) {
            (None, Finish::Issue) => {
                let lookup = head.ok_or(PlanError::Denied)?;
                PublicationState {
                    original: v.clone(),
                    source: lookup.current.head.source,
                    name_revision: lookup.revision,
                    phases: [Phase::Reserved, Phase::Reserved],
                    sealed: false,
                    published: false,
                }
            }
            (Some(row), _) => {
                if head.as_ref().is_some_and(|h| {
                    h.current.head.source != row.source || h.revision != row.name_revision
                }) {
                    return Err(PlanError::Denied);
                }
                let next = (*row)
                    .advance(v, index, step)
                    .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
                if matches!(step, Finish::Publish(_)) {
                    let lookup = head.ok_or(PlanError::Denied)?;
                    let mut h = lookup.current.head;
                    h.head_revision = h.head_revision.checked_add(1).ok_or(PlanError::Denied)?;
                    h.version = h.version.checked_add(1).ok_or(PlanError::Denied)?;
                    h.rows = v.rows;
                    h.ordinary = Some(Box::new(next.root().map_err(err)?));
                    let version = ordinary::Version::accepted(&next).map_err(err)?;
                    if selected
                        .source(version.key(selected.generation).map_err(err)?)?
                        .is_some()
                    {
                        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
                    }
                    cells.push(SourceCell::LanceVersion(version));
                    if lookup.revision.is_some() {
                        let current = meta_protocol::source::lance::binding::Current {
                            name: lookup.current.name,
                            published: revision,
                            head: h,
                        };
                        let slot = meta_protocol::source::lance::Slot::Bound(Box::new(current));
                        cells.push(SourceCell::LanceDeclaration(Box::new(slot)));
                    } else {
                        cells.push(SourceCell::Head(h));
                    }
                }
                next
            }
            _ => return Err(PlanError::Denied),
        };
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        cells.push(SourceCell::LancePublication(Box::new(record)));
        Ok(Mutation {
            changes: source_rows(selected.generation, revision, cells)?,
            entered_now: step.entered(),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::LanceOrdinarySlot(
                    cmd.operation_id
                        .as_slice()
                        .try_into()
                        .map_err(|_| err("invalid ordinary publication id"))?,
                ),
            },
        })
    }
}
