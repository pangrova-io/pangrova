// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::generation::{
    evidence::{evidence_key, Evidence},
    lease::{lease_key, Request},
    Binding, Record,
};

#[allow(clippy::too_many_arguments)]
pub(super) fn plan(
    selected: &mut Selected<'_, '_>,
    request: &Request,
    intent: &Intent,
    input: &Submission,
    binding: Binding,
    acquired: InstantValue,
    now: InstantValue,
    route: &MetaScopeRoute,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let unavailable = || PlanError::Rejected(SourceAuthorityRejection::Capacity);
    let position = request.lease.position;
    let g = selected.generation;
    let lease =
        selected.source(lease_key(g, &binding.tenant, &binding.job, position).map_err(err)?)?;
    let prior =
        selected.source(evidence_key(g, &binding.tenant, &binding.job, position).map_err(err)?)?;
    if selected.exhausted {
        return Err(unavailable());
    }
    let Some(SourceCell::Generation(current)) = lease else {
        return Err(conflict());
    };
    let Record::Leased(lease) = &current.record else {
        return Err(conflict());
    };
    // Publishing is an internal CAS over already accepted, drained Native reports. A
    // successor must hold its own current execution anchor and the same complete
    // authorization grant. It cannot change, extend or complete the former lease.
    let publishing = matches!(intent, Intent::Publish(_, _, _));
    if current.binding != binding
        || lease.fence != request.lease.fence
        || lease.epoch != request.lease.epoch
        || lease.grant != request.lease.grant
        || lease.id != request.lease.id
        || lease.position != request.lease.position
        || !publishing && (!lease.same_attempt(&request.lease) || lease.until <= now)
    {
        return Err(conflict());
    }
    if let Intent::Publish(_, manifest, reports) = intent {
        use meta_protocol::source::generation::evidence::{
            publication_key, verify_reports, Publication,
        };
        let receipt = Publication {
            manifest: *manifest,
            reports: *reports,
            at: now,
        };
        let complete = verify_reports(input, &receipt, |n| {
            let selected_lease = lease_key(g, &binding.tenant, &binding.job, n).map_err(err)?;
            let Some(SourceCell::Generation(page)) = selected.source(selected_lease)? else {
                return Ok(None);
            };
            if page.binding != binding
                || !matches!(&page.record,Record::Leased(l) if l.position==n && l.grant==request.lease.grant)
            {
                return Ok(None);
            }
            let key = evidence_key(g, &binding.tenant, &binding.job, n).map_err(err)?;
            let Some(SourceCell::Generation(row)) = selected.source(key)? else {
                return Ok(None);
            };
            let Record::Evidence(value) = row.record else {
                return Ok(None);
            };
            Ok((row.binding == binding).then_some(*value))
        })?;
        if selected.exhausted {
            return Err(unavailable());
        }
        if !complete {
            return Err(conflict());
        }
        let key = publication_key(g, &binding.tenant, &binding.job).map_err(err)?;
        if let Some(SourceCell::Generation(c)) = selected.source(key)? {
            if c.binding == binding
                && matches!(c.record,Record::Published(p) if p.manifest==*manifest && p.reports==*reports)
            {
                return Ok(Vec::new());
            }
            return Err(conflict());
        }
        let after = Original(vec![Cell {
            binding,
            record: Record::Published(receipt),
        }]);
        let changes = selected.plan_row(None, Some(&after), revision)?;
        if selected.exhausted {
            return Err(unavailable());
        }
        return changes.ok_or_else(conflict);
    }
    let (before, value) = match (intent, prior) {
        (Intent::Issue(_, issue), None) => {
            let pages = input.initial_pages();
            let page = pages.get(usize::from(position)).ok_or_else(conflict)?;
            let participant = issue.verify(lease, page).map_err(|_| conflict())?;
            let Some((execution,_)) = selected.active_route(meta_protocol::root::directory::EXECUTION_OWNER_SCOPE)? else {
                return Err(PlanError::Denied);
            };
            if execution.group_id != route.group_id || execution.authority_epoch != lease.epoch
                || !selected.ready_target(route, now, &issue.worker, participant)? {
                return Err(if selected.exhausted {
                    unavailable()
                } else {
                    PlanError::Denied
                });
            }
            (
                None,
                Evidence {
                    position,
                    acquired,
                    issued: now,
                    issue: (**issue).clone(),
                    completed: None,
                },
            )
        }
        (Intent::Complete(_, bytes), Some(SourceCell::Generation(row)))
            if row.binding == binding =>
        {
            let Record::Evidence(previous) = &row.record else {
                return Err(conflict());
            };
            let mut next = (**previous).clone();
            if let Some((_, accepted)) = &next.completed {
                if bytes == accepted {
                    return Ok(Vec::new());
                }
                return Err(conflict());
            }
            next.completed = Some((now, bytes.clone()));
            (Some(Original(vec![*row])), next)
        }
        _ => return Err(conflict()),
    };
    value.verify(lease, input).map_err(|_| conflict())?;
    if let Some((_, bytes)) = &value.completed {
        if !super::append::verify_source_report(selected, input, bytes)?
            || !multipart::verified(selected, &binding, position, bytes)?
        {
            return Err(if selected.exhausted {
                unavailable()
            } else {
                conflict()
            });
        }
    }
    let mut updates = vec![];
    if value.completed.is_some()
        && input.recoverable_publication()
        && input.initial_pages().len() == input.pages.len()
    {
        use meta_protocol::source::generation::evidence::Reported;
        let key = Reported::key(g, &binding, input.created).map_err(err)?;
        let mut indexed = Reported {
            created: input.created,
            memory: input.memory,
            total: input.pages.len() as u16,
            positions: Default::default(),
            last_position: Some(position),
        };
        let mut old = None;
        if let Some(stored) = selected.source(key)? {
            let SourceCell::Generation(v) = stored else {
                return Err(conflict());
            };
            let Record::Reported(r) = &v.record else {
                return Err(conflict());
            };
            if v.binding != binding
                || r.created != indexed.created
                || r.memory != indexed.memory
                || r.total != indexed.total
            {
                return Err(conflict());
            }
            indexed.positions = r.positions.clone();
            old = Some(Original(vec![*v]));
        }
        if !indexed.positions.insert(position) {
            return Err(conflict());
        }
        let new = Original(vec![Cell {
            binding: binding.clone(),
            record: Record::Reported(indexed),
        }]);
        let changes = selected.plan_row(old.as_ref(), Some(&new), revision)?;
        if selected.exhausted {
            return Err(unavailable());
        }
        updates.extend(changes.ok_or_else(conflict)?);
    }
    let after = Original(vec![Cell {
        binding,
        record: Record::Evidence(Box::new(value)),
    }]);
    let changes = selected.plan_row(before.as_ref(), Some(&after), revision)?;
    if selected.exhausted {
        return Err(unavailable());
    }
    updates.extend(changes.ok_or_else(conflict)?);
    Ok(updates)
}
