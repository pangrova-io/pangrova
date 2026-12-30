// SPDX-License-Identifier: Apache-2.0
use super::*;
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
    let lease = &request.lease;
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
    let Some(bytes) = crate::source::generation::original(selected, &request.tenant, &request.job)?
    else {
        return Ok(None);
    };
    let binding = Binding {
        tenant: request.tenant.clone(),
        job: request.job.clone(),
        digest: request.original,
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
        || !(if meta_protocol::source::indexing::native::is_index(&input){
              super::super::indexing::native::current(selected,&input,Some(lease.until))? && permits(selected,&input)?
           }else{authorized(selected,&input)?})
    {
        return Ok(None);
    }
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
    let Some(grant) = grant::current(selected, &input, now)? else {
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
    )))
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
