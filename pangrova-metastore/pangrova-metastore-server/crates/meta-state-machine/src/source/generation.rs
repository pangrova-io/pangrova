// SPDX-License-Identifier: Apache-2.0
//! One ordered candidate sweep or exact reassembly. A partial cut is never
//! reported as absence. Candidates are hints, not grants or dispatch leases.
use super::*;
use meta_protocol::{
    source::generation::{
        queue_prefix, row_key, Binding, Cell, Observation, Position, Query, Record,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub(super) fn verify(
    generation: u64,
    revision: u64,
    row: &Cell,
    mut read: impl FnMut(Vec<u8>) -> io::Result<Option<(u64, Cell)>>,
) -> io::Result<Option<Vec<u8>>> {
    let b = &row.binding;
    let mut bytes = Vec::with_capacity(b.total as usize);
    for n in 0..b.chunks() {
        let Some((at, c)) = read(row_key(generation, &b.tenant, &b.job, n).map_err(err)?)? else {
            return Ok(None);
        };
        if at != revision || &c.binding != b {
            return Err(err("generation segment mismatch"));
        }
        let Record::Part(index, part) = c.record else {
            return Err(err("invalid generation segment"));
        };
        if index != n {
            return Err(err("misordered generation segment"));
        }
        bytes.extend(part);
    }
    let expected = b.decode(&bytes).map_err(err)?.records().map_err(err)?;
    if !expected.contains(row) {
        return Err(err("orphan generation index"));
    }
    for index in expected.into_iter().skip(b.chunks() as usize) {
        let Some((at, actual)) = read(index.key(generation).map_err(err)?)? else {
            return Ok(None);
        };
        if at != revision || actual != index {
            return Err(err("wrong generation index"));
        }
    }
    Ok(Some(bytes))
}

pub(super) fn original(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    job: &str,
) -> io::Result<Option<Vec<u8>>> {
    let g = selected.generation;
    let key = row_key(g, tenant, job, 0).map_err(err)?;
    let Some((revision, cell)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let SourceCell::Generation(head) = cell else {
        return Err(err("wrong generation header"));
    };
    let result = verify(g, revision, &head, |key| {
        match selected.table_cell::<SourceCell>(key)? {
            Some((v, SourceCell::Generation(row))) => Ok(Some((v, *row))),
            _ if selected.exhausted => Ok(None),
            _ => Err(err("generation lacks required segment or index")),
        }
    })?;
    Ok(result)
}

fn progress(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    job: &str,
    digest: [u8; 32],
) -> io::Result<Option<(u16, u16)>> {
    let key =
        meta_protocol::source::generation::lease::progress_key(selected.generation, tenant, job)
            .map_err(err)?;
    match selected.source(key)? {
        None => Ok(None),
        Some(SourceCell::Generation(row)) if row.binding.digest == digest => {
            let Record::Progress { claimed, total } = row.record else {
                return Err(err("wrong generation progress record"));
            };
            Ok(Some((claimed, total)))
        }
        _ => Err(err("foreign generation progress")),
    }
}

/// Reported progress is an observation of an accepted cohort, not published output.
pub(in crate::source) fn reported_progress(
    selected: &mut Selected<'_, '_>, binding: &Binding,
    input: &meta_protocol::source::generation::Submission, claimed: u16,
) -> io::Result<Option<(u32, u32, u64, meta_protocol::command::InstantValue)>> {
    use meta_protocol::source::generation::{evidence::{evidence_key, Reported}, lease::lease_key};
    let g = selected.generation;
    let key = Reported::key(g, binding, input.created).map_err(err)?;
    let Some((revision, cell)) = selected.table_cell::<SourceCell>(key)? else {return Ok(None)};
    let SourceCell::Generation(index) = cell else {return Err(err("wrong cohort cell"))};
    let Record::Reported(indexed) = index.record else {return Err(err("wrong cohort index"))};
    if index.binding != *binding || indexed.created != input.created || indexed.memory != input.memory
        || usize::from(indexed.total) != input.pages.len() || indexed.positions.is_empty()
        || indexed.positions.len() > usize::from(claimed)
        || indexed.positions.iter().any(|rank| *rank >= claimed) {
        return Err(err("cohort differs from the authorized original"));
    }
    // Post-upgrade O(1). On legacy snapshots find the actual final commit, under the
    // same charged read budget; a higher page rank does not mean a later receipt.
    let ranks: Box<dyn Iterator<Item=u16> + '_> = match indexed.last_position {
        Some(n) => Box::new(std::iter::once(n)), None => Box::new(indexed.positions.iter().rev().copied()),
    };
    for rank in ranks {
        let k = evidence_key(g, &binding.tenant, &binding.job, rank).map_err(err)?;
        let Some((at, cell)) = selected.table_cell::<SourceCell>(k)? else {
            if selected.exhausted {return Ok(None)} return Err(err("missing original report"));
        };
        let SourceCell::Generation(proof) = cell else {return Err(err("wrong original report"))};
        let Record::Evidence(proof_value) = proof.record else {return Err(err("wrong original evidence"))};
        if proof.binding != *binding || proof_value.position != rank || proof_value.completed.is_none() || at > revision {
            return Err(err("foreign original report"));
        }
        if at != revision {continue}
        let k = lease_key(g, &binding.tenant, &binding.job, rank).map_err(err)?;
        let Some(SourceCell::Generation(lease)) = selected.source(k)? else {
            if selected.exhausted {return Ok(None)} return Err(err("missing original report lease"));
        };
        let Record::Leased(l) = lease.record else {return Err(err("wrong report lease"))};
        if lease.binding != *binding || l.position != rank {return Err(err("foreign report lease"))}
        proof_value.verify(&l, input).map_err(err)?;
        let Some((at, _)) = &proof_value.completed else {return Err(err("uncompleted report"))};
        return Ok(Some((indexed.positions.len() as u32, indexed.total.into(), revision, *at)));
    }
    Err(err("no receipt at cohort revision"))
}

pub(in crate::source) fn control(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    job: &str,
    digest: [u8; 32],
) -> io::Result<Option<meta_protocol::source::generation::control::State>> {
    let key = meta_protocol::source::generation::control::key(selected.generation, tenant, job)
        .map_err(err)?;
    match selected.source(key)? {
        None => Ok(None),
        Some(SourceCell::Generation(c)) if c.binding.digest == digest => {
            let Record::Control(state) = c.record else {
                return Err(err("invalid scheduling state"));
            };
            Ok(Some(state))
        }
        _ => Err(err("foreign scheduling marker")),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn read_generation(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    query: &Query,
    now: meta_protocol::command::InstantValue,
    certificate: [u8; 32],
    route: &meta_protocol::command::MetaScopeRoute,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<Observation>> {
    query.validate().map_err(err)?;
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    if let Query::DatasetLance(s) = query {
        return apply::generation::dataset_input(&mut selected, s, certificate, route, now);
    }
    if let Query::Dataset(s)=query {return apply::training::generated::read(&mut selected,s,certificate,route,now);}
    if let Query::NativeIndexReader(s)=query{return apply::generation::native_reader::select(&mut selected,s,certificate,route,now,provider);}
    if let Query::Reader(s)=query {
        return apply::generation::reader::select(&mut selected,s,certificate,route,now,provider);
    }
    let mut result = Observation::default();
    // Resolve the special slot only after the original committed source is authorized. Missing is not denial.
    let exact = matches!(query, Query::Exact { .. });
    let alias;
    let query = if let Query::AppendTarget { tenant, origin } = query {
        use meta_protocol::source::acl::{AclCell, AclIdentity};
        let Some(link) = journal::write::committed(&mut selected, &origin.query)? else {
            return Ok(None);
        };
        let Some(work) = link.generated_work().map_err(err)? else {
            return Ok(None);
        };
        let Some(AclCell::AuthorizationRevision(revision)) =
            selected.acl(AclIdentity::AuthorizationRevision)?
        else {
            return Ok(None);
        };
        if &work.tenant != tenant
            || !origin.matches(&work)
            || !apply::generated::readable(
                &mut selected,
                link.generated_original().map_err(err)?,
                &work,
                revision,
            )?
        {
            return Ok(None);
        }
        let id = origin.slot().map_err(err)?;
        let key = meta_protocol::source::generation::append::slot_key(generation, tenant, &id)
            .map_err(err)?;
        let Some(SourceCell::Generation(row)) = selected.source(key)? else {
            return Ok((!selected.exhausted).then_some(result));
        };
        if !matches!(&row.record,Record::Idempotency(v) if v==&id) || &row.binding.tenant != tenant
        {
            return Err(err("foreign generated target"));
        }
        alias = Query::Exact {
            tenant: tenant.clone(),
            job: row.binding.job.clone(),
        };
        &alias
    } else {
        query
    };
    match query {
        Query::NativeIndexReader(_) | Query::Dataset(_) | Query::DatasetLance(_) | Query::Reader(_) | Query::AppendTarget { .. } => return Err(err("unresolved generated target")),
        Query::Multipart { .. } => {
            return super::apply::generation::multipart::read(
                &mut selected,
                query,
                now,
                certificate,
                route,
            )
        }
        Query::Completion {
            tenant,
            job,
            original: digest,
            position,
        } => {
            use meta_protocol::source::generation::{
                evidence::evidence_key, lease::lease_key, Submission,
            };
            let Some(bytes) = original(&mut selected, tenant, job)? else {
                return Ok(None);
            };
            let input = Submission::decode(&bytes).map_err(err)?;
            if meta_common::digest::sha256(&bytes) != *digest
                || usize::from(*position) >= input.initial_pages().len()
                || !super::apply::generation::authorized(&mut selected, &input)?
            {
                return Ok(None);
            }
            let proof =
                selected.source(evidence_key(generation, tenant, job, *position).map_err(err)?)?;
            if let Some(proof) = proof {
                let SourceCell::Generation(v) = proof else {
                    return Err(err("invalid page evidence"));
                };
                let Record::Evidence(record) = v.record else {
                    return Err(err("invalid generation proof"));
                };
                let lease =
                    selected.source(lease_key(generation, tenant, job, *position).map_err(err)?)?;
                let Some(SourceCell::Generation(l)) = lease else {
                    return Err(err("missing generation lease"));
                };
                let Record::Leased(lease) = l.record else {
                    return Err(err("wrong generation lease"));
                };
                if v.binding.digest != *digest
                    || v.binding != l.binding
                    || lease.position != *position
                {
                    return Err(err("foreign generation evidence"));
                }
                record.verify(&lease, &input).map_err(err)?;
                if record.completed.is_some() {
                    result.completion = Some((*lease, *record));
                }
            }
        }
        Query::Execution(digest) => {
            result.original = execution_original(&mut selected, *digest)?;
            if let Some(bytes) = &result.original {
                let input =
                    meta_protocol::source::generation::Submission::decode(bytes).map_err(err)?;
                if !super::apply::generation::authorized(&mut selected, &input)? {
                    return Ok(None);
                }
            }
        }
        Query::Exact { tenant, job } => {
            result.original = original(&mut selected, tenant, job)?;
            if let Some(bytes) = &result.original {
                let digest = meta_common::digest::sha256(bytes);
                let input =
                    meta_protocol::source::generation::Submission::decode(bytes).map_err(err)?;
                if !super::apply::generation::may_observe(&mut selected, &input)? {
                    return Ok(None);
                }
                let mut dispatchable = true;
                if input
                    .idempotency
                    .starts_with(meta_protocol::source::generation::append::PREFIX)
                {
                    let Some((revision, cell)) =
                        super::apply::generation::append::read(&mut selected, &input)?
                    else {
                        return Ok(None);
                    };
                    let Record::AppendPin(pin) = cell.record else {
                        return Err(err("wrong generated pin"));
                    };
                    if !super::apply::generation::append::readable_origin(
                        &mut selected,
                        &input,
                        &pin,
                    )? {
                        return Ok(None);
                    }
                    dispatchable = pin.phase == 2;
                    let mut wire = pin.canonical().map_err(err)?;
                    wire.extend(revision.to_be_bytes());
                    result.generated_hold = Some(wire);
                }
                let total = input.initial_pages().len() as u16;
                let (claimed, count) =
                    progress(&mut selected, tenant, job, digest)?.unwrap_or((0, total));
                if count != total {
                    return Err(err("generation progress exceeds original"));
                }
                let state = control(&mut selected, tenant, job, digest)?;
                if let Some(decision) = state.as_ref().filter(|s| s.after.is_none()) {
                    if let Some(f)=&decision.failure {
                        if exact {result.failed=Some((f.clone(),decision.reason,decision.at));}
                    } else {result.cancelled = Some(decision.at);}
                }
                if state.is_none_or(|v| v.after.is_some_and(|available| available <= now)) {
                    result.next_page = (claimed < total).then_some(u32::from(claimed));
                }
                if !dispatchable {
                    result.next_page = None;
                }
                if let Some(grant) =
                    super::apply::generation::grant::current(&mut selected, &input, now)?
                        .filter(|_| dispatchable)
                {
                    result.grant = Some((grant.digest().map_err(err)?, grant.roles));
                }
                let key = meta_protocol::source::generation::evidence::publication_key(
                    generation, tenant, job,
                )
                .map_err(err)?;
                if let Some((revision, publication)) = selected.table_cell::<SourceCell>(key)? {
                    let SourceCell::Generation(v) = publication else {
                        return Err(err("wrong generation marker"));
                    };
                    let Record::Published(proof) = v.record else {
                        return Err(err("wrong publication proof"));
                    };
                    if v.binding.digest != digest || claimed != total {
                        return Err(err("foreign generation publication"));
                    }
                    result.publication = Some((revision, proof));
                } else if exact && result.grant.is_some() && result.cancelled.is_none() && result.failed.is_none()
                    && input.execution_kind == "EXPORT" && input.artifact_type == "TABULAR_EXPORT"
                    && input.initial_pages().len() == input.pages.len() {
                    let binding = Binding { tenant: tenant.clone(), job: job.clone(), digest, total: bytes.len() as u32 };
                    result.reported = reported_progress(&mut selected, &binding, &input, claimed)?;
                }
            }
        }
        Query::Queue {
            ready,
            limit,
            memory,
            after,
        } => {
            let prefix = queue_prefix(generation, *ready).map_err(err)?;
            let from = after
                .as_ref()
                .map(|p| p.key(generation, *ready))
                .transpose()
                .map_err(err)?;
            let complete = selected.table_range_after::<SourceCell>(
                &prefix,
                from.as_deref(),
                *limit as usize,
                |cut, page| {
                    for (_, cell) in page.rows {
                        let SourceCell::Generation(row) = cell else {
                            return Err(err("wrong generation candidate"));
                        };
                        let Cell {binding:Binding{job,tenant,digest,..},record}=*row;
                        let (publish,created,required,complete)=match record {
                            Record::Queue{ready,created,memory}=>(ready,created,memory,true),
                            Record::Reported(r)=>(true,r.created,r.memory,r.ready()),
                            _=>return Err(err("wrong generation queue")),
                        };
                        if publish != *ready {
                            return Err(err("generation queue mismatch"));
                        }
                        let position = Position {
                            job,
                            tenant,
                            created,
                        };
                        if complete && required <= *memory
                            && (!publish || cut.source(meta_protocol::source::generation::evidence::publication_key(
                                generation,&position.tenant,&position.job).map_err(err)?)?.is_none())
                            && control(cut, &position.tenant, &position.job, digest)?
                                .is_none_or(|v| v.after.is_some_and(|available| available <= now))
                            && (*ready
                                || progress(cut, &position.tenant, &position.job, digest)?
                                    .is_none_or(|(claimed, total)| claimed < total))
                        {
                            result.candidates.push((position.clone(), digest, required))
                        }
                        result.next = Some(position);
                    }
                    Ok(())
                },
            )?;
            if complete {
                result.next = None
            }
        }
    }
    Ok((!selected.exhausted).then_some(result))
}

fn execution_original(
    selected: &mut Selected<'_, '_>,
    digest: [u8; 32],
) -> io::Result<Option<Vec<u8>>> {
    let key = meta_protocol::source::generation::execution_key(selected.generation, digest)
        .map_err(err)?;
    let Some((_, cell)) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let SourceCell::Generation(row) = cell else {
        return Err(err("invalid execution mapping"));
    };
    if !matches!(row.record, Record::Execution) {
        return Err(err("invalid execution record"));
    }
    let bytes = original(selected, &row.binding.tenant, &row.binding.job)?;
    if !selected.exhausted && bytes.is_none() {
        return Err(err("orphan execution mapping"));
    }
    Ok(bytes)
}

/// The execution owner already holds the directory route and source clock in
/// its CAS. Contribute the immutable job, every index and its effective grants
/// to that same comparison set, never a detached client-side preflight.
pub(crate) fn authorize_generation_execution(
    view: &ReadView<'_>,
    hard: &crate::SelectedHardState,
    applied: PersistedLogId,
    capacity: crate::CommittedCapacity,
    execution: &str,
    batch: &mut AtomicBatch,
) -> io::Result<Option<bool>> {
    let Some(digest) = meta_protocol::source::generation::execution_selector(execution) else {
        return Ok(Some(false));
    };
    let mut selected = Selected::at_prior_committed(
        view,
        hard.generation,
        applied,
        hard.membership.clone(),
        capacity,
    );
    let allowed = if let Some(bytes) = execution_original(&mut selected, digest)? {
        let input = meta_protocol::source::generation::Submission::decode(&bytes).map_err(err)?;
        super::apply::generation::authorized(&mut selected, &input)?
    } else {
        false
    };
    if selected.exhausted {
        return Ok(None);
    }
    if allowed {
        selected.compare(batch)?
    }
    Ok(Some(allowed))
}
