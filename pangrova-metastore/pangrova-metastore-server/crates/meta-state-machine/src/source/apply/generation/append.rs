// SPDX-License-Identifier: Apache-2.0
//! Keep original source holds in the same durable generation ledger as dispatch and cancellation.
use super::*;
use meta_protocol::source::generation::{
    append::{Advance, Build, Pin},
    Record,
};

pub(super) fn prepare(
    selected: &mut Selected<'_, '_>,
    x: &meta_protocol::source::generation::planning::Prepare,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let link = journal::write::committed(selected, &x.origin.query)?.ok_or(PlanError::Denied)?;
    let work = link
        .generated_work()
        .map_err(err)?
        .ok_or(PlanError::Denied)?;
    let planned = x
        .planned(link.generated_original().map_err(err)?, &work)
        .map_err(|_| PlanError::Denied)?;
    let next = planned.cell().map_err(err)?;
    // Crash after job admission but before its response: only the same still-held physical generation is replayable.
    let adopted = Pin::key(selected.generation, &x.tenant, &planned.job).map_err(err)?;
    if let Some((_, SourceCell::Generation(c))) = selected.table_cell::<SourceCell>(adopted)? {
        let mut wanted = planned.pin.clone();
        wanted.phase = 2;
        if matches!(&c.record,Record::AppendPin(actual) if actual==&wanted) {
            return Ok(Vec::new());
        }
        return Err(PlanError::Denied);
    }
    let current =
        selected.table_cell::<SourceCell>(planned.key(selected.generation).map_err(err)?)?;
    let previous = if let Some((_, SourceCell::Generation(c))) = current {
        let Record::Planning(before) = &c.record else {
            return Err(PlanError::Denied);
        };
        let mut original = planned.clone();
        original.pin.phase = before.pin.phase;
        if original != **before || c.binding != next.binding {
            return Err(PlanError::Denied);
        }
        if before.pin.phase >= planned.pin.phase {
            return Ok(Vec::new());
        }
        Some(Original(vec![*c]))
    } else {
        if planned.pin.phase != 1 {
            return Err(PlanError::Denied);
        }
        None
    };
    let changes = selected.plan_row(previous.as_ref(), Some(&Original(vec![next])), revision)?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    changes.ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))
}

pub(super) fn seed(
    selected: &mut Selected<'_, '_>,
    b: &Build,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let link = journal::write::committed(selected, &b.origin.query)?.ok_or(PlanError::Denied)?;
    let work = link
        .generated_work()
        .map_err(err)?
        .ok_or(PlanError::Denied)?;
    let mut pin = Pin::for_build(b, link.generated_original().map_err(err)?, &work).map_err(err)?;
    pin.phase = 2;
    let planned = meta_protocol::source::generation::planning::Planned {
        work: work.clone(),
        pin: pin.clone(),
        job: b.submission.job.clone(),
    };
    let Some((_, SourceCell::Generation(held))) =
        selected.table_cell::<SourceCell>(planned.key(selected.generation).map_err(err)?)?
    else {
        return Err(PlanError::Denied);
    };
    if *held != planned.cell().map_err(err)? {
        return Err(PlanError::Denied);
    }
    let mut cells = b.submission.records().map_err(err)?;
    let original = cells.first().ok_or(PlanError::Denied)?.binding.clone();
    cells.push(Cell {
        binding: original,
        record: Record::AppendPin(pin),
    });
    let result = selected.plan_row(
        Some(&Original(vec![*held])),
        Some(&Original(cells)),
        revision,
    )?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    result.ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))
}

pub(in crate::source) fn read(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
) -> io::Result<Option<(u64, Cell)>> {
    if !input
        .idempotency
        .starts_with(meta_protocol::source::generation::append::PREFIX)
    {
        return Ok(None);
    }
    let key = Pin::key(selected.generation, &input.tenant, &input.job).map_err(err)?;
    let Some((rev, SourceCell::Generation(c))) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let Record::AppendPin(p) = &c.record else {
        return Err(err("wrong append source hold"));
    };
    if c.binding.digest != meta_common::digest::sha256(&input.canonical().map_err(err)?)
        || p.origin.slot().map_err(err)? != input.idempotency
    {
        return Err(err("foreign generated source hold"));
    }
    Ok(Some((rev, *c)))
}

pub(super) fn authorize_advance(
    selected: &mut Selected<'_, '_>,
    x: &Advance,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<SourceAuthorization>> {
    let Some((auth, work, _)) = super::super::generated::authorize_original(
        selected,
        &x.principal,
        &x.previous.origin.query,
        x.previous.origin.proposal,
        route,
        now,
    )?
    else {
        return Ok(None);
    };
    if work.tenant != x.tenant || work.table_uuid != x.previous.table {
        return Ok(None);
    }
    let key = Pin::key(selected.generation, &x.tenant, &x.job).map_err(err)?;
    let Some((rev, SourceCell::Generation(c))) = selected.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    Ok((rev == x.revision
        && c.binding.digest == x.binding
        && matches!(&c.record,Record::AppendPin(pin) if pin==&x.previous))
    .then_some(auth))
}

pub(super) fn advance(
    selected: &mut Selected<'_, '_>,
    x: &Advance,
    now: InstantValue,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let g = selected.generation;
    let key = Pin::key(g, &x.tenant, &x.job).map_err(err)?;
    let Some((before, SourceCell::Generation(c))) = selected.table_cell::<SourceCell>(key)? else {
        return Err(PlanError::Denied);
    };
    if before != x.revision
        || c.binding.digest != x.binding
        || !matches!(&c.record,Record::AppendPin(pin) if pin==&x.previous)
    {
        return Err(PlanError::Denied);
    }
    if x.previous.phase == 2 {
        use meta_protocol::source::generation::{control, evidence, lease};
        // An active published generation is still a reader/Dataset source. Only a terminal cancellation
        // without a publication may release its tag, and an expired lease alone does not prove a native drain.
        if selected
            .source(evidence::publication_key(g, &x.tenant, &x.job).map_err(err)?)?
            .is_some()
        {
            return Err(PlanError::Denied);
        }
        let Some(SourceCell::Generation(cancelled)) =
            selected.source(control::key(g, &x.tenant, &x.job).map_err(err)?)?
        else {
            return Err(PlanError::Denied);
        };
        let Record::Control(status) = &cancelled.record else {
            return Err(PlanError::Denied);
        };
        let cutoff = InstantValue {
            epoch_second: status
                .at
                .epoch_second
                .checked_add(3600)
                .ok_or(PlanError::Denied)?,
            nano: status.at.nano,
        };
        if cancelled.binding != c.binding || status.after.is_some() || now < cutoff {
            return Err(PlanError::Denied);
        }
        let bytes = crate::source::generation::original(selected, &x.tenant, &x.job)?
            .ok_or(PlanError::Denied)?;
        let input = c.binding.decode(&bytes).map_err(err)?;
        let mut held=false;
        let prefix=meta_protocol::source::generation::reader::prefix_by_job(g,&c.binding).map_err(err)?;
        if !selected.table_range::<SourceCell>(&prefix,1,|_,page|{held|=!page.rows.is_empty();Ok(())})? || held || selected.exhausted {
            return Err(PlanError::Denied)
        }
        let datasets=meta_protocol::source::generation::dataset::Hold::by_job(g,&c.binding).map_err(err)?;
        if !selected.table_range::<SourceCell>(&datasets,1,|_,page|{held|=!page.rows.is_empty();Ok(())})? || held || selected.exhausted {return Err(PlanError::Denied)}
        let progress = selected.source(lease::progress_key(g, &x.tenant, &x.job).map_err(err)?)?;
        let claimed = match progress {
            None => 0,
            Some(SourceCell::Generation(p)) if p.binding == c.binding => match p.record {
                Record::Progress { claimed, total }
                    if usize::from(total) == input.initial_pages().len() =>
                {
                    claimed
                }
                _ => return Err(PlanError::Denied),
            },
            _ => return Err(PlanError::Denied),
        };
        for ordinal in 0..claimed {
            // All authorized dispatches first append their issuance. A claimed but unissued page cannot have a worker.
            if let Some(row) = selected
                .source(evidence::evidence_key(g, &x.tenant, &x.job, ordinal).map_err(err)?)?
            {
                let SourceCell::Generation(proof) = row else {
                    return Err(PlanError::Denied);
                };
                let Record::Evidence(e) = proof.record else {
                    return Err(PlanError::Denied);
                };
                let Some(SourceCell::Generation(lock)) = selected
                    .source(lease::lease_key(g, &x.tenant, &x.job, ordinal).map_err(err)?)?
                else {
                    return Err(PlanError::Denied);
                };
                let Record::Leased(l) = lock.record else {
                    return Err(PlanError::Denied);
                };
                if lock.binding != c.binding
                    || proof.binding != c.binding
                    || e.completed.is_none()
                    || e.verify(&l, &input).is_err()
                {
                    return Err(PlanError::Denied);
                }
            }
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
    }
    let mut next = x.previous.clone();
    next.phase += 1;
    let after = Cell {
        binding: c.binding.clone(),
        record: Record::AppendPin(next),
    };
    let result = selected.plan_row(
        Some(&Original(vec![*c])),
        Some(&Original(vec![after])),
        revision,
    )?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    result.ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))
}

pub(in crate::source) fn readable_origin(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
    pin: &Pin,
) -> io::Result<bool> {
    use meta_protocol::source::acl::{AclCell, AclIdentity};
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(false);
    };
    let Some(link) = journal::write::committed(selected, &pin.origin.query)? else {
        return Ok(false);
    };
    let Some(work) = link.generated_work().map_err(err)? else {
        return Ok(false);
    };
    let original = link.generated_original().map_err(err)?;
    Ok(work.tenant == input.tenant
        && original.principal == input.principal
        && pin.origin.matches(&work)
        && work.table_uuid == pin.table
        && super::super::generated::readable(selected, original, &work, revision)?)
}

/// Selected publication rows already checked every final Native report within their original grant. The
/// complete declared roster is looked up by the INSERT-specific slots, not by caller-supplied job IDs.
pub(in crate::source) fn final_manifest(
    selected: &mut Selected<'_, '_>,
    work: &meta_protocol::managed::iceberg::GeneratedWork,
    link: &meta_protocol::journal::acceptance::JournalWriteCommit,
    defs: &[u8],
) -> io::Result<Option<Vec<u8>>> {
    use meta_protocol::{
        managed::iceberg::ManagedIcebergCatalogAction,
        source::generation::{append as a, evidence::publication_key},
    };
    let original = link.generated_original().map_err(err)?;
    let ManagedIcebergCatalogAction::CommitTable {
        permit: Some(permit),
        ..
    } = &original.action
    else {
        return Ok(None);
    };
    let Some(head) = permit.generated.as_ref().map(|v| &v.head) else {
        return Ok(None);
    };
    let Some((snapshot, _)) = head.snapshot else {
        return Ok(None);
    };
    let Ok(names) = a::roster(defs, head) else {
        return Ok(None);
    };
    let g = selected.generation;
    let mut leaves = Vec::with_capacity(names.len());
    for target in names {
        let origin = a::Origin {
            query: work.owner.execution_id.clone(),
            proposal: work.proposal_sha256,
            target: target.clone(),
        };
        let slot = origin.slot().map_err(err)?;
        let Some(SourceCell::Generation(index)) =
            selected.source(a::slot_key(g, &work.tenant, &slot).map_err(err)?)?
        else {
            return Ok(None);
        };
        if !matches!(&index.record,Record::Idempotency(v) if v==&slot)
            || index.binding.tenant != work.tenant
        {
            return Ok(None);
        }
        let b = &index.binding;
        let Some(SourceCell::Generation(held)) =
            selected.source(Pin::key(g, &b.tenant, &b.job).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Record::AppendPin(pin) = &held.record else {
            return Ok(None);
        };
        if held.binding != *b
            || pin.phase != 2
            || pin.origin != origin
            || pin.snapshot != snapshot
            || pin.table != work.table_uuid
            || pin.metadata != head.metadata.content_sha256
        {
            return Ok(None);
        }
        let Some(SourceCell::Generation(published)) =
            selected.source(publication_key(g, &b.tenant, &b.job).map_err(err)?)?
        else {
            return Ok(None);
        };
        let Record::Published(proof) = published.record else {
            return Ok(None);
        };
        if published.binding != *b {
            return Ok(None);
        }
        leaves.push(a::Leaf {
            target,
            job: b.job.clone(),
            submission: b.digest,
            manifest: proof.manifest,
            reports: proof.reports,
        });
    }
    Ok(Some(
        a::source_manifest(
            work,
            snapshot,
            head.metadata.content_sha256,
            head.declaration,
            &leaves,
        )
        .map_err(err)?,
    ))
}

pub(super) fn verify_source_report(
    selected: &mut Selected<'_, '_>,
    input: &Submission,
    bytes: &[u8],
) -> io::Result<bool> {
    use meta_protocol::managed::iceberg::ManagedIcebergCatalogAction;
    if !input
        .idempotency
        .starts_with(meta_protocol::source::generation::append::PREFIX)
    {
        return Ok(true);
    }
    let Some((_, row)) = read(selected, input)? else {
        return Ok(false);
    };
    let Record::AppendPin(pin) = row.record else {
        return Ok(false);
    };
    let Some(link) = journal::write::committed(selected, &pin.origin.query)? else {
        return Ok(false);
    };
    let original = link.generated_original().map_err(err)?;
    let ManagedIcebergCatalogAction::CommitTable {
        namespace, table, ..
    } = &original.action
    else {
        return Ok(false);
    };
    Ok(meta_protocol::source::generation::append::verify_report(
        bytes,
        &pin,
        &input.generation,
        &format!("{}.{namespace}.{table}", original.catalog),
    ))
}
