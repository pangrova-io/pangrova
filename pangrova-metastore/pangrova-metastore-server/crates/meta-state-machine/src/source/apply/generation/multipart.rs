// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::generation::{
    evidence::evidence_key,
    lease::{lease_key, Request},
    multipart::{key, Entry, Ledger, Mutation, Phase, PAGE_LEDGER},
    Binding, Observation, Query, Record,
};

pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    m: &Mutation,
    b: Binding,
    now: InstantValue,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let full = || PlanError::Rejected(SourceAuthorityRejection::Capacity);
    let p = request.lease.position;
    let g = selected.generation;
    let n = m.state.ordinal;
    let Some(SourceCell::Generation(l)) =
        selected.source(lease_key(g, &b.tenant, &b.job, p).map_err(err)?)?
    else {
        return Err(conflict());
    };
    let Some(SourceCell::Generation(i)) =
        selected.source(evidence_key(g, &b.tenant, &b.job, p).map_err(err)?)?
    else {
        return Err(conflict());
    };
    if l.binding != b
        || i.binding != b
        || !matches!(&i.record,Record::Evidence(v) if v.completed.is_none()&&v.issued<=now)
        || !matches!(&l.record,Record::Leased(v) if v.until>now && v.same_attempt(&request.lease))
    {
        return Err(conflict());
    }
    let mut writes = Vec::new();
    let mut prior = None;
    let reserved = match selected.source(key(g, &b, p, n, 0).map_err(err)?)? {
        None => {
            if m.before != [0; 32] || m.state.phase != Phase::Reserved || m.part_etag.is_some() {
                return Err(conflict());
            }
            let mut ledger = match selected.source(key(g, &b, p, PAGE_LEDGER, 0).map_err(err)?)? {
                None => Ledger(Vec::new()),
                Some(SourceCell::Generation(c)) if c.binding == b => {
                    let Record::Multipart(pos, Entry::Page(v)) = &c.record else {
                        return Err(conflict());
                    };
                    if *pos != p || v.0.iter().any(|(other, _)| *other == n) {
                        return Err(conflict());
                    }
                    let next = v.clone();
                    prior = Some(Original(vec![*c]));
                    next
                }
                _ => return Err(conflict()),
            };
            if ledger.bytes() != m.expected_reserved {
                return Err(conflict());
            }
            ledger.0.push((n, m.state.size));
            let bytes = ledger.bytes();
            writes.push(Cell {
                binding: b.clone(),
                record: Record::Multipart(p, Entry::Page(ledger)),
            });
            bytes
        }
        Some(SourceCell::Generation(c)) if c.binding == b => {
            let Record::Multipart(pos, Entry::Upload { value, reserved }) = &c.record else {
                return Err(conflict());
            };
            if *pos != p
                || *reserved != m.expected_reserved
                || meta_common::digest::sha256(&value.canonical().map_err(err)?) != m.before
                || !value.accepts(&m.state, m.part_etag.as_deref())
            {
                return Err(conflict());
            }
            let total = *reserved;
            prior = Some(Original(vec![*c]));
            total
        }
        _ => return Err(conflict()),
    };
    if let Some(etag) = &m.part_etag {
        writes.push(Cell {
            binding: b.clone(),
            record: Record::Multipart(
                p,
                Entry::Part {
                    ordinal: n,
                    number: m.state.parts,
                    etag: etag.clone(),
                },
            ),
        });
    }
    writes.push(Cell {
        binding: b,
        record: Record::Multipart(
            p,
            Entry::Upload {
                value: Box::new(m.state.clone()),
                reserved,
            },
        ),
    });
    if selected.exhausted {
        return Err(full());
    }
    let changes = selected.plan_row(prior.as_ref(), Some(&Original(writes)), revision)?;
    if selected.exhausted {
        return Err(full());
    }
    changes.ok_or_else(conflict)
}

pub(in crate::source) fn read(
    selected: &mut Selected<'_, '_>,
    query: &Query,
    now: InstantValue,
    certificate: [u8; 32],
    route: &MetaScopeRoute,
) -> io::Result<Option<Observation>> {
    let Query::Multipart {
        tenant,
        job,
        original,
        position,
        fence,
        epoch,
        ordinal,
        after,
    } = query
    else {
        return Ok(None);
    };
    let g = selected.generation;
    let p = *position;
    let n = *ordinal;
    let Some(bytes) = crate::source::generation::original(selected, tenant, job)? else {
        return Ok(None);
    };
    let b = Binding {
        tenant: tenant.clone(),
        job: job.clone(),
        digest: *original,
        total: bytes.len() as u32,
    };
    let Ok(input) = b.decode(&bytes) else {
        return Ok(None);
    };
    let Some(SourceCell::Generation(c)) =
        selected.source(lease_key(g, tenant, job, p).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Record::Leased(lease) = c.record else {
        return Ok(None);
    };
    if !selected.current_scope_clock(meta_protocol::root::directory::EXECUTION_OWNER_SCOPE, now)?
        || selected
            .ddl_owner_purpose(
                &lease.owner,
                route,
                now,
                meta_protocol::coordinator::CoordinatorPurpose::NewQuery,
            )?
            .is_none_or(|v| v.anchor.anchor.expires_at < lease.until)
        || crate::source::generation::control(selected, tenant, job, *original)?
            .is_some_and(|v| v.after.is_none())
    {
        return Ok(None);
    }
    let Some(grant) = grant::current(selected, &input, now)? else {
        return Ok(None);
    };
    if c.binding != b
        || lease.fence != *fence
        || lease.epoch != *epoch
        || lease.until <= now
        || lease.owner.coordinator_certificate_sha256 != certificate
        || !authorized(selected, &input)?
        || grant.digest().map_err(err)? != lease.grant
    {
        return Ok(None);
    }
    let mut response = Observation::default();
    let value = selected.source(key(g, &b, p, n, 0).map_err(err)?)?;
    let mut tags = vec![];
    response.multipart = Some(match value {
        None => {
            let previous = match selected.source(key(g, &b, p, PAGE_LEDGER, 0).map_err(err)?)? {
                None => 0,
                Some(SourceCell::Generation(c)) if c.binding == b => {
                    let Record::Multipart(pos, Entry::Page(v)) = c.record else {
                        return Ok(None);
                    };
                    if pos != p || v.0.iter().any(|(other, _)| *other == n) {
                        return Ok(None);
                    }
                    v.bytes()
                }
                _ => return Ok(None),
            };
            if *after != 0 {
                return Ok(None);
            }
            (vec![], previous, tags)
        }
        Some(SourceCell::Generation(row)) if row.binding == b => {
            let Record::Multipart(pos, Entry::Upload { value, reserved }) = row.record else {
                return Ok(None);
            };
            if pos != p || value.ordinal != n || *after > value.parts {
                return Ok(None);
            }
            for number in (*after + 1)..=(*after + 8).min(value.parts) {
                let Some(SourceCell::Generation(c)) =
                    selected.source(key(g, &b, p, n, number).map_err(err)?)?
                else {
                    return Ok(None);
                };
                let Record::Multipart(
                    q,
                    Entry::Part {
                        ordinal: o,
                        number: k,
                        etag,
                    },
                ) = c.record
                else {
                    return Ok(None);
                };
                if c.binding != b || q != p || o != n || k != number {
                    return Ok(None);
                }
                tags.push(etag);
            }
            (value.canonical().map_err(err)?, reserved, tags)
        }
        _ => return Ok(None),
    });
    Ok((!selected.exhausted).then_some(response))
}

pub(super) fn verified(
    selected: &mut Selected<'_, '_>,
    b: &Binding,
    p: u16,
    bytes: &[u8],
) -> io::Result<bool> {
    let g = selected.generation;
    let Some(row) = selected.source(key(g, b, p, PAGE_LEDGER, 0).map_err(err)?)? else {
        return Ok(!selected.exhausted);
    };
    let SourceCell::Generation(c) = row else {
        return Ok(false);
    };
    let Record::Multipart(pos, Entry::Page(ledger)) = c.record else {
        return Ok(false);
    };
    if c.binding != *b || pos != p {
        return Ok(false);
    }
    let mut total = 0;
    for (n, size) in ledger.0 {
        total += size;
        let Some(SourceCell::Generation(c)) = selected.source(key(g, b, p, n, 0).map_err(err)?)?
        else {
            return Ok(false);
        };
        let Record::Multipart(pos, Entry::Upload { value, reserved }) = c.record else {
            return Ok(false);
        };
        if pos != p
            || c.binding != *b
            || reserved != total
            || value.ordinal != n
            || value.size != size
            || !value.matches_report(bytes)
        {
            return Ok(false);
        }
    }
    Ok(!selected.exhausted)
}
