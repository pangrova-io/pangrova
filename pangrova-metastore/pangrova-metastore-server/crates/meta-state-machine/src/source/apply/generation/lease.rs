// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::generation::{dataset::LanceInput, Observation};
use meta_protocol::{
    coordinator::CoordinatorPurpose,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::generation::{
        lease::{lease_key, progress_key, Request},
        Binding, Record,
    },
};

pub(super) fn authorize(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(SourceAuthorization, Submission, Binding, InstantValue)>> {
    Ok(check(selected, &request.tenant, &request.job, request.original, &request.lease, route, now)?
        .map(|(auth, job, binding, at, _)| (auth, job, binding, at)))
}

type Checked = (SourceAuthorization, Submission, Binding, InstantValue, Vec<Cell>);

fn check(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    job: &str,
    original: [u8; 32],
    lease: &meta_protocol::source::generation::lease::Lease,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<Checked>> {
    check_input(selected, tenant, job, original, lease, route, now, None)
}

#[allow(clippy::too_many_arguments)]
fn check_input(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    job: &str,
    original: [u8; 32],
    lease: &meta_protocol::source::generation::lease::Lease,
    route: &MetaScopeRoute,
    now: InstantValue,
    candidate: Option<&mut grant::Candidate<'_>>,
) -> io::Result<Option<Checked>> {
    if lease.until <= now || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)? {
        return Ok(None);
    }
    let Some(current) =
        selected.ddl_owner_purpose(&lease.owner, route, now, CoordinatorPurpose::NewQuery)?
    else {
        return Ok(None);
    };
    let valid = current
        .member_expires_at
        .min(current.anchor.anchor.expires_at);
    if lease.until > current.anchor.anchor.expires_at {
        return Ok(None);
    }
    let Some(bytes) = crate::source::generation::original(selected, tenant, job)?
    else {
        return Ok(None);
    };
    let binding = Binding {
        tenant: tenant.to_owned(),
        job: job.to_owned(),
        digest: original,
        total: bytes.len() as u32,
    };
    let Ok(input) = binding.decode(&bytes) else {
        return Ok(None);
    };
    if input
        .initial_pages()
        .get(usize::from(lease.position))
        .is_none_or(|page| page.id != lease.id)
        || !super::super::training::generated::export_dispatch(selected, &input, now, lease.until)?
    {
        return Ok(None);
    }
    let inputs = if meta_protocol::source::indexing::native::is_index(&input) {
        let Some(rows) = super::super::indexing::native::current_inputs(selected, &input, Some(lease.until))? else {
            return Ok(None);
        };
        if !permits(selected, &input)? {
            return Ok(None);
        }
        rows
    } else {
        if !authorized(selected, &input)? {
            return Ok(None);
        }
        Vec::new()
    };
    if let Some(state) =
        crate::source::generation::control(selected, &binding.tenant, &binding.job, binding.digest)?
    {
        if state
            .after
            .is_none_or(|after| lease.fence == 0 && after > now)
        {
            return Ok(None);
        }
    }
    let Some(grant) = grant::with_candidate(selected, &input, now, candidate)? else {
        return Ok(None);
    };
    if grant.digest().map_err(err)? != lease.grant {
        return Ok(None);
    }
    if input.artifact_type=="TEXT_INDEX" && !text_dependencies(selected,&binding,&input,lease.position,lease.grant)? {return Ok(None)}
    Ok(Some((
        SourceAuthorization {
            expires_at: Some(valid),
        },
        input,
        binding,
        current.anchor.anchor.acquired_at,
        inputs,
    )))
}

/// Attest the SDK's selection only before the unique issue, under the same
/// coordinator lease and full grant that will authorize the actual task.
pub(in crate::source) fn dataset_input(
    selected: &mut Selected<'_, '_>,
    request: &LanceInput,
    certificate: [u8; 32],
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<Observation>> {
    use meta_protocol::source::generation::evidence::{evidence_key, publication_key};
    let page = &request.page;
    if page.owner.coordinator_certificate_sha256 != certificate || page.rank.is_some() {
        return Ok(None);
    }
    let g = selected.generation;
    let key = lease_key(g, &page.tenant, &page.job, page.position).map_err(err)?;
    let Some(SourceCell::Generation(row)) = selected.source(key)? else { return Ok(None) };
    let Record::Leased(lease) = &row.record else { return Ok(None) };
    if lease.owner != page.owner || lease.position != page.position
        || lease.fence != page.fence || lease.grant != page.grant
        || row.binding.digest != page.original
        || selected.source(evidence_key(g, &page.tenant, &page.job, page.position).map_err(err)?)?.is_some()
        || selected.source(publication_key(g, &page.tenant, &page.job).map_err(err)?)?.is_some()
    {
        return Ok(None);
    }
    let mut candidate = grant::Candidate { request, response: None };
    let Some((_, input, binding, _, _)) = check_input(
        selected, &page.tenant, &page.job, page.original, lease, route, now, Some(&mut candidate),
    )? else { return Ok(None) };
    if selected.exhausted || binding != row.binding || input.execution_kind != "EXPORT" || candidate.response.is_none() {
        return Ok(None);
    }
    Ok(Some(Observation {
        dataset_publication: candidate.response,
        ..Default::default()
    }))
}

/// Only the live, unissued page may hydrate its immutable producer. Never grant
/// access from a submission id, a completed lease or a previous coordinator term.
pub(super) fn index_input(
    selected: &mut Selected<'_, '_>,
    request: &meta_protocol::source::generation::reader::IndexInput,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(Binding, Box<meta_protocol::source::generation::reader::Hold>)>> {
    use meta_protocol::source::generation::evidence::evidence_key;
    let g = selected.generation;
    let key = lease_key(g, &request.tenant, &request.job, request.position).map_err(err)?;
    let Some(SourceCell::Generation(row)) = selected.source(key)? else {
        return Ok(None);
    };
    let Record::Leased(lease) = &row.record else {
        return Ok(None);
    };
    if lease.owner != request.owner || lease.position != request.position
        || lease.fence != request.fence || lease.grant != request.grant
        || selected.source(evidence_key(g, &request.tenant, &request.job, request.position).map_err(err)?)?.is_some()
    {
        return Ok(None);
    }
    let Some((_, job, binding, _, rows)) = check(
        selected, &request.tenant, &request.job, request.original, lease, route, now,
    )? else {
        return Ok(None);
    };
    if row.binding != binding || job.artifact_type != "VECTOR_INDEX" || selected.exhausted {
        return Ok(None);
    }
    let [primary, secondary] = rows.as_slice() else {return Ok(None);};
    let Record::Reader(false, held) = &primary.record else {return Ok(None);};
    if primary.binding != secondary.binding || !matches!(&secondary.record, Record::Reader(true, peer) if peer == held) {
        return Ok(None);
    }
    Ok(Some((primary.binding.clone(), held.clone())))
}

// Every downstream lease, issue and renewal re-selects the same committed
// immutable predecessor leases, receipts and complete BM25 output roles.
fn text_dependencies(selected:&mut Selected<'_,'_>,binding:&Binding,input:&Submission,rank:u16,grant:[u8;32])->io::Result<bool>{
    use meta_protocol::source::{generation::evidence::evidence_key,indexing::native::bm25::Graph};
    let Some(graph)=Graph::parse(input)else{return Ok(false)};
    let Some(parents)=graph.dependencies(rank)else{return Ok(false)};
    let g=selected.generation;let mut ids=std::collections::BTreeSet::new();
    for n in parents {
        let Some(SourceCell::Generation(l))=selected.source(lease_key(g,&binding.tenant,&binding.job,*n).map_err(err)?)?else{return Ok(false)};
        let Some(SourceCell::Generation(e))=selected.source(evidence_key(g,&binding.tenant,&binding.job,*n).map_err(err)?)?else{return Ok(false)};
        let (Record::Leased(lease),Record::Evidence(w))=(&l.record,&e.record)else{return Ok(false)};
        if l.binding!=*binding||e.binding!=*binding||lease.grant!=grant||w.verify(lease,input).is_err(){return Ok(false)}
        let Some(outputs)=graph.outputs(input,*n,w)else{return Ok(false)};
        let shards:Vec<_>=outputs.iter().filter(|o|o.object_role=="BM25_STATS_SHARD"&&o.scope==2).collect();
        if shards.len()!=1||!ids.insert(shards[0].opaque_uri.clone()){return Ok(false)}
    }
    Ok(!selected.exhausted)
}
pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    original: &Submission,
    binding: Binding,
    now: InstantValue,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let unavailable = || PlanError::Rejected(SourceAuthorityRejection::Capacity);
    let mut lease = request.lease.clone();
    let g = selected.generation;
    let key = lease_key(g, &binding.tenant, &binding.job, lease.position).map_err(err)?;
    let before = selected.source(key)?;
    if selected.exhausted {
        return Err(unavailable());
    }
    let mut old = Vec::new();
    let mut next = Vec::new();
    if lease.fence == 0 {
        if before.is_some() {
            return Err(conflict());
        }
        let total = original.initial_pages().len() as u16;
        let marker =
            selected.source(progress_key(g, &binding.tenant, &binding.job).map_err(err)?)?;
        if selected.exhausted {
            return Err(unavailable());
        }
        match marker {
            None if lease.position == 0 => {}
            Some(SourceCell::Generation(row))
                if row.binding == binding
                    && row.record
                        == (Record::Progress {
                            claimed: lease.position,
                            total,
                        }) =>
            {
                old.push(*row)
            }
            _ => return Err(conflict()),
        }
        next.push(Cell {
            binding: binding.clone(),
            record: Record::Progress {
                claimed: lease.position + 1,
                total,
            },
        });
        lease.fence = revision;
    } else {
        let Some(SourceCell::Generation(row)) = before else {
            return Err(conflict());
        };
        let proof = selected.source(
            meta_protocol::source::generation::evidence::evidence_key(
                g,
                &binding.tenant,
                &binding.job,
                lease.position,
            )
            .map_err(err)?,
        )?;
        if selected.exhausted {
            return Err(unavailable());
        }
        if let Some(proof) = proof {
            if !matches!(proof, SourceCell::Generation(c) if c.binding==binding && matches!(&c.record, Record::Evidence(v) if v.completed.is_none()))
            {
                return Err(conflict());
            }
        }
        let Record::Leased(prior) = &row.record else {
            return Err(conflict());
        };
        if row.binding != binding
            || !lease.same_attempt(prior)
            || now >= prior.until
            || lease.until < prior.until
        {
            return Err(conflict());
        }
        if lease.until == prior.until {
            return Ok(Vec::new());
        }
        old.push(*row)
    }
    next.push(Cell {
        binding,
        record: Record::Leased(Box::new(lease)),
    });
    let before = (!old.is_empty()).then_some(Original(old));
    let changes = selected.plan_row(before.as_ref(), Some(&Original(next)), revision)?;
    if selected.exhausted {
        return Err(unavailable());
    }
    changes.ok_or_else(conflict)
}

/// A generation page is dispatched by its durable Issue, never by a SQL query
/// window. Re-evaluate the original owner, grant and inputs at Worker admission.
pub(in crate::source) fn issued_task(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    approval: &ReadTaskApproval,
    intent: &WorkerExecutionProofIntent,
    worker: &meta_protocol::worker::WorkerEndpoint,
    now: InstantValue,
) -> io::Result<Option<(u64, InstantValue)>> {
    use meta_protocol::source::generation::{evidence::{evidence_key,publication_key}, execution_digest, execution_selector};
    let Some((job, position, page)) = &approval.generation else { return Ok(None); };
    let tenant = &approval.tenant;
    let g = selected.generation;
    if execution_selector(&intent.execution) != Some(execution_digest(tenant, job)) ||
        selected.source(publication_key(g,tenant,job).map_err(err)?)?.is_some() {
        return Ok(None);
    }
    let Some(SourceCell::Generation(primary)) =
        selected.source(lease_key(g, tenant, job, *position).map_err(err)?)? else {
            return Ok(None);
        };
    let Record::Leased(lease) = &primary.record else { return Ok(None); };
    let owner = &lease.owner;
    if lease.position != *position || lease.id != *page || lease.epoch != intent.original_control_epoch
        || owner.execution_id != intent.execution || owner.owner_id != intent.owner_id
        || owner.owner_incarnation != intent.owner_incarnation || owner.fence != intent.fencing_token
        || owner.coordinator_certificate_sha256 != approval.coordinator_certificate_sha256
        || owner.coordinator_enrollment_revision != approval.coordinator_enrollment_revision
        || primary.binding.digest != approval.acceptance_sha256 {
        return Ok(None);
    }
    let Some((revision, SourceCell::Generation(issued))) = selected.table_cell::<SourceCell>(
        evidence_key(g, tenant, job, *position).map_err(err)?)? else {return Ok(None);};
    let Record::Evidence(proof) = &issued.record else { return Ok(None); };
    let issue = &proof.issue;
    if issued.binding != primary.binding || proof.completed.is_some() || proof.issued > now
        || revision <= lease.fence || issue.worker != *worker || issue.attempt != intent.canonical_attempt_body
        || issue.request_sha256 != intent.request_sha256 || issue.seal_sha256 != intent.seal_sha256
        || issue.deadline().map_err(err)? != approval.expires_at {
        return Ok(None);
    }
    let Some((auth, submission, binding, acquired, _)) = check(
        selected, tenant, job, approval.acceptance_sha256, lease, route, now,
    )? else {return Ok(None);};
    if binding != primary.binding || acquired != proof.acquired
        || submission.principal != approval.principal || submission.tenant != *tenant
        || proof.verify(lease,&submission).is_err() || selected.exhausted {
        return Ok(None);
    }
    Ok(auth.expires_at.map(|until|(revision,until.min(lease.until))))
}
