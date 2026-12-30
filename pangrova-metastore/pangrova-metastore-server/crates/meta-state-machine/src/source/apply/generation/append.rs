// SPDX-License-Identifier: Apache-2.0
//! Keep original source holds in the same durable generation ledger as dispatch and cancellation.
use super::*;
use meta_protocol::source::generation::{
    append::{Advance, Build, Pin},
    Record,
};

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
    let pin = Pin::for_build(b, link.generated_original().map_err(err)?, &work).map_err(err)?;
    let mut cells = b.submission.records().map_err(err)?;
    let original = cells.first().ok_or(PlanError::Denied)?.binding.clone();
    cells.push(Cell {
        binding: original,
        record: Record::AppendPin(pin),
    });
    let result = selected.plan_row(None, Some(&Original(cells)), revision)?;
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
        // Only an already-sealed cohort may release a physical hold. An undecided or merely
        // cancelled job is not proof all issued Native reads have drained.
        let Some(link) = journal::write::committed(selected, &x.previous.origin.query)? else {
            return Err(PlanError::Denied);
        };
        let work = link
            .generated_work()
            .map_err(err)?
            .ok_or(PlanError::Denied)?;
        let Some(SourceCell::GeneratedPublication(sealed)) =
            selected.source(meta_protocol::source::generated::key(g, &work).map_err(err)?)?
        else {
            return Err(PlanError::Denied);
        };
        if sealed.work != work || sealed.published.is_none() {
            return Err(PlanError::Denied);
        }
        let key =
            meta_protocol::source::generation::evidence::publication_key(g, &x.tenant, &x.job)
                .map_err(err)?;
        if !matches!(selected.source(key)?,Some(SourceCell::Generation(row)) if row.binding==c.binding && matches!(row.record,Record::Published(_)))
        {
            return Err(PlanError::Denied);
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
