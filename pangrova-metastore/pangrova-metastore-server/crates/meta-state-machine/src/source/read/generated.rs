// SPDX-License-Identifier: Apache-2.0
//! The only dispatchable result is a live work item with no publication slot.
//! Reserved or started original effects require reconciliation, never a resend.
use super::*;
use meta_protocol::{
    command::InstantValue,
    journal::acceptance::JournalWriteCommit,
    managed::iceberg::{GeneratedWork, ManagedIcebergCatalogAction},
    source::{
        generated::{self, Page, Query, Selection},
        transport::SourceTransportActor,
    },
    storage::{PersistedLogId, PersistedStoredMembership},
};

fn select(
    selected: &mut Selected<'_, '_>,
    link: &JournalWriteCommit,
    work: GeneratedWork,
    policy: &SourceScopePolicy,
    page: &mut Page,
) -> io::Result<()> {
    let original = link.generated_original().map_err(err)?;
    if !apply::generated::readable(selected, original, &work, page.revision)? {
        return Ok(());
    }
    let ManagedIcebergCatalogAction::CommitTable {
        namespace,
        table,
        permit: Some(permit),
        ..
    } = &original.action
    else {
        return Err(err("invalid ASYNC commit"));
    };
    let head = &permit
        .generated
        .as_ref()
        .ok_or_else(|| err("missing ASYNC declaration"))?
        .head;
    let slot =
        match selected.table_cell(generated::key(selected.generation, &work).map_err(err)?)? {
            None => None,
            Some((_, SourceCell::GeneratedPublication(slot)))
                if slot.work == work
                    && slot.latest().at_or_before(selected.applied)
                    && link.committed_at.index < slot.reserved.index =>
            {
                slot.manifest
                    .require_policy(&policy.frame_provider)
                    .map_err(err)?;
                Some(slot)
            }
            _ => return Err(err("generated publication differs from work")),
        };
    page.rows.push(Selection {
        work,
        principal: original.principal.clone(),
        catalog: original.catalog.clone(),
        incarnation: original.catalog_incarnation.clone(),
        catalog_revision: original.catalog_revision,
        namespace: namespace.clone(),
        table: table.clone(),
        fingerprint: permit.commit_fingerprint,
        declaration: head.declaration,
        metadata: head.metadata.content_sha256,
        snapshot_id: head
            .snapshot
            .ok_or_else(|| err("missing ASYNC snapshot"))?
            .0,
        slot,
    });
    Ok(())
}

pub fn read_generated_work(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &Query,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Page>> {
    if query.validate().is_err() {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = schedule::maintenance_term(
        &mut selected,
        target,
        &query.holder,
        query.term,
        transport,
        now,
    )?
    else {
        return Ok(None);
    };
    let Some(policy) = selected.source_policy()? else {
        return Ok(None);
    };
    if policy.frame_provider.purpose_mask & generated::PURPOSE == 0 {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let mut result = Page {
        valid_through,
        revision,
        rows: Vec::new(),
        next: None,
        tenants: Vec::new(),
        next_tenants: None,
    };
    if let Some(scan) = &query.tenants {
        if scan.after.as_ref().is_some_and(|(cut, _)| *cut != revision) {
            return Ok(None);
        }
        let prefix = GeneratedWork::all_prefix(generation).map_err(err)?;
        let after = scan
            .after
            .as_ref()
            .map(|(_, pos)| pos.key(generation))
            .transpose()
            .map_err(err)?;
        let done = selected.table_range_after::<SourceCell>(
            &prefix,
            after.as_deref(),
            4,
            |sel, page| {
                for (at, item) in page.rows {
                    let SourceCell::GeneratedWork(work) = item else {
                        return Err(err("foreign original in generated namespace"));
                    };
                    result.next_tenants = Some(generated::TenantPosition {
                        tenant: work.tenant.clone(),
                        table: work.table_uuid,
                        head: work.head_revision,
                    });
                    let Some(link) = journal::write::committed(sel, &work.owner.execution_id)?
                    else {
                        return Err(err("generated original receipt missing"));
                    };
                    if link.committed_at.index != at
                        || link.generated_work().map_err(err)?.as_ref() != Some(&*work)
                    {
                        return Err(err("foreign generated receipt"));
                    }
                    if !apply::generated::readable(
                        sel,
                        link.generated_original().map_err(err)?,
                        &work,
                        revision,
                    )? {
                        continue;
                    }
                    match sel.source(generated::key(generation, &work).map_err(err)?)? {
                        Some(SourceCell::GeneratedPublication(slot)) if slot.work == *work => {
                            slot.manifest
                                .require_policy(&policy.frame_provider)
                                .map_err(err)?;
                            if slot.published.is_some() {
                                continue;
                            }
                        }
                        None => {}
                        _ => return Err(err("foreign generated publication")),
                    }
                    if !result.tenants.contains(&work.tenant) {
                        result.tenants.push(work.tenant.clone());
                    }
                }
                Ok(())
            },
        )?;
        if done {
            result.next_tenants = None;
        }
        return Ok((!selected.exhausted).then_some(result));
    }
    if let Some(query_id) = &query.query {
        let Some(link) = journal::write::committed(&mut selected, query_id)? else {
            return Ok(None);
        };
        let Some(work) = link.generated_work().map_err(err)? else {
            return Ok(None);
        };
        if work.tenant != query.tenant {
            return Ok(None);
        }
        let Some((at, SourceCell::GeneratedWork(seed))) =
            selected.table_cell(work.key(generation).map_err(err)?)?
        else {
            return Ok(None);
        };
        if *seed != work || at != link.committed_at.index {
            return Err(err("generated selection has no original work"));
        }
        select(&mut selected, &link, work, &policy, &mut result)?;
        return Ok((!selected.exhausted && !result.rows.is_empty()).then_some(result));
    }
    let prefix = GeneratedWork::prefix(generation, &query.tenant).map_err(err)?;
    let after = query.after.map(|cursor| {
        let mut key = prefix.clone();
        key.extend(cursor);
        key
    });
    let done =
        selected.table_range_after::<SourceCell>(&prefix, after.as_deref(), 4, |sel, rows| {
            for (revision, cell) in rows.rows {
                let SourceCell::GeneratedWork(work) = cell else {
                    return Err(err("invalid generated work index"));
                };
                let mut cursor = [0; 24];
                cursor[..16].copy_from_slice(&work.table_uuid);
                cursor[16..].copy_from_slice(&work.head_revision.to_be_bytes());
                result.next = Some(cursor);
                let Some(link) = journal::write::committed(sel, &work.owner.execution_id)? else {
                    return Err(err("generated work without its verified write receipt"));
                };
                if work.tenant != query.tenant
                    || link.committed_at.index != revision
                    || link.generated_work().map_err(err)?.as_ref() != Some(&*work)
                {
                    return Err(err("generated index differs from original"));
                }
                select(sel, &link, *work, &policy, &mut result)?;
            }
            Ok(())
        })?;
    if done {
        result.next = None;
    }
    Ok((!selected.exhausted).then_some(result))
}
