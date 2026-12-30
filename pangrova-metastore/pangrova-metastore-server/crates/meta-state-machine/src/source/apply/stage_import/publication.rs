// SPDX-License-Identifier: Apache-2.0
//! Publication binds one accepted native Lance journal to the frozen child.
use super::*;
use import::{Action, Child};

pub(super) fn child(
    selected: &mut Selected<'_, '_>,
    job: &Job,
    now: InstantValue,
) -> io::Result<Option<Child>> {
    child_evidence(selected, job, now, &mut None)
}

pub(super) fn child_evidence(
    selected: &mut Selected<'_, '_>,
    job: &Job,
    now: InstantValue,
    observed_native_projection: &mut Option<[u8; 32]>,
) -> io::Result<Option<Child>> {
    *observed_native_projection = None;
    let life = &job.progress.lifecycle;
    let Some(binding) = &life.binding else {
        return Ok(None);
    };
    let g = selected.generation;
    let ordinary =
        meta_protocol::source::ordinary::publication_key(g, &binding.child).map_err(err)?;
    if let Some(record) = selected.source(ordinary)? {
        let SourceCell::LancePublication(row) = record else {
            return Err(err("foreign ordinary Stage publication"));
        };
        let o = &job.original;
        let query = &row.original.query;
        let rows = row
            .original
            .winners
            .iter()
            .try_fold(0_u64, |sum, w| sum.checked_add(w.rows));
        if !life.started
            || query.owner.execution_id != binding.child
            || query.scope.principal != o.principal
            || row.source.table != o.table
            || row.source.table_uuid().map_err(err)? != o.table_id
            || row.source.deployment_incarnation != o.catalog_incarnation
            || row.source.deployment_revision != o.catalog_revision
            || row.source.table_id != o.physical_table_id
            || row.original.version != binding.base
            || rows != Some(o.paths.len() as u64)
        {
            return Err(err("foreign ordinary Stage child"));
        }
        if o.exact {
            let claim = job
                .progress
                .native
                .as_ref()
                .ok_or_else(|| err("missing original exact Stage writer"))?;
            claim.require_original(job).map_err(err)?;
            let (expected, observed) = row
                .original
                .stage_projection
                .ok_or_else(|| err("missing original exact Stage projection"))?;
            let peer = claim.identity();
            if claim.projection != expected
                || row.original.worker != peer.worker_id
                || row.original.domain != peer.admission_domain_id
                || row.original.incarnation != peer.incarnation_id
                || (row.published && observed != expected)
            {
                return Err(err(
                    "Stage ordinary publication differs from its original native claim",
                ));
            }
            if row.published {
                // This is the native response recorded by ordinary publication, not the expected Stage projection.
                *observed_native_projection = Some(observed);
            }
        } else if row.original.stage_projection.is_some() {
            return Err(err("unexpected frozen FILE result"));
        }
        let child = if row.published {
            // Recovery selects the original query proof, not the latest table
            // pointer. Publication and journal commit advance in one batch.
            let Some(link) = journal::write::committed(selected, &binding.child)? else {
                return Ok(None);
            };
            link.require_lance_pair(&row).map_err(err)?;
            let root = row.root().map_err(err)?;
            Child::Accepted(import::Accepted {
                fingerprint: root.fingerprint,
                snapshot: root.manifest.content_sha256,
            })
        } else {
            Child::Pending
        };
        if life
            .published
            .as_ref()
            .is_some_and(|v| child != Child::Accepted(v.clone()))
        {
            return Err(err("Stage ordinary root changed"));
        }
        return Ok(Some(child));
    }
    let row = selected.source(published::original_journal_key(g, &binding.child).map_err(err)?)?;
    let Some(row) = row else {
        return if life.published.is_some() && !selected.exhausted {
            Err(err("lost published Stage child"))
        } else if !life.started {
            Ok(Some(Child::Missing))
        } else {
            let key = import::child_key(g, &binding.child).map_err(err)?;
            let Some(SourceCell::StageChild(edge)) = selected.source(key)? else {
                return Ok(None);
            };
            if import::ChildOwner::selected(job, edge.parent.clone()).map_err(err)? != *edge {
                return Err(err("Stage child acceptance no longer names this binding"));
            }
            let original = &job.original;
            // Placement alone can never reach SQL, storage or a writer. This release proof
            // applies only to an explicit negative dispatch flag and an empty original query.
            if original.exact
                && job.cancelled
                && job.progress.dispatch_authorized == Some(false)
                && journal::stage::never_admitted(selected, &edge, &original.principal)?
            {
                return Ok(Some(Child::Aborted));
            }
            let stopped = journal::stage::retired_prewrite_failure(
                selected,
                &edge,
                &original.table.tenant,
                &original.principal,
                now,
            )?;
            Ok(Some(if stopped {
                Child::Aborted
            } else {
                Child::Missing
            }))
        };
    };
    let SourceCell::Journal(j) = row else {
        return Err(err("unexpected Stage journal"));
    };
    let o = &job.original;
    if o.exact && j.state != published::WriteState::Aborted {
        return Err(err(
            "non-ordinary evidence cannot publish exact FILE output",
        ));
    }
    if !life.started
        || j.execution_id != binding.child
        || j.principal != o.principal
        || j.source.table != o.table
        || j.source.table_uuid().map_err(err)? != o.table_id
        || j.source.deployment_incarnation != o.catalog_incarnation
        || j.source.deployment_revision != o.catalog_revision
        || j.source.table_id != o.physical_table_id
        || j.elected_rows != o.paths.len() as u64
    {
        return Err(err("different original Stage child"));
    }
    let state = match j.state {
        published::WriteState::Pending => Child::Pending,
        published::WriteState::Aborted => Child::Aborted,
        published::WriteState::Accepted => {
            let key = published::original_reservation_key(g, &j.fingerprint).map_err(err)?;
            let Some(SourceCell::Reservation(r)) = selected.source(key)? else {
                if selected.exhausted {
                    return Ok(None);
                }
                return Err(err("missing Stage child reservation"));
            };
            let f = j
                .finalization
                .as_ref()
                .ok_or_else(|| err("missing Stage child finalization"))?;
            if r.source != j.source
                || r.execution_id != binding.child
                || r.base_version != binding.base
                || r.fingerprint != j.fingerprint
                || r.state != j.state
                || r.candidate.version != f.published_version
                || r.candidate.manifest.content_sha256 != f.manifest_sha256
                || f.published_version != binding.base + 1
                || r.source
                    .stable_scope(&r.candidate.schema_sha256)
                    .map_err(err)?
                    != job.stable_scope
            {
                return Err(err("Stage child differs from accepted root"));
            }
            Child::Accepted(import::Accepted {
                fingerprint: j.fingerprint,
                snapshot: f.manifest_sha256,
            })
        }
    };
    if life
        .published
        .as_ref()
        .is_some_and(|v| state != Child::Accepted(v.clone()))
    {
        return Err(err("Stage published root changed"));
    }
    Ok(Some(state))
}

pub(super) fn require_action(
    selected: &mut Selected<'_, '_>,
    job: &Job,
    action: &Action,
    current: u64,
    now: InstantValue,
) -> Result<(), PlanError> {
    let allowed = match action {
        Action::Bind(b) => current == b.base,
        Action::Freeze(f) => current == f.binding.base,
        Action::Start => {
            job.progress
                .lifecycle
                .binding
                .as_ref()
                .is_some_and(|b| b.base == current)
                && child(selected, job, now)? == Some(Child::Missing)
        }
        Action::Publish(receipt) => {
            child(selected, job, now)? == Some(Child::Accepted(receipt.clone()))
        }
        Action::Stop => {
            !job.progress.lifecycle.started || child(selected, job, now)? == Some(Child::Aborted)
        }
        _ => true,
    };
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    if !allowed {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
    }
    Ok(())
}

pub(super) fn roster(
    selected: &mut Selected<'_, '_>,
    job: &Job,
) -> io::Result<Vec<import::CopyEntry>> {
    let mut entries = Vec::new();
    if job.original.exact {
        return Ok(entries);
    }
    for index in job.progress.pages() {
        let key = import::CopyPage::empty(job.original.import_id, index)
            .key(selected.generation)
            .map_err(err)?;
        let row = selected.source(key)?;
        if selected.exhausted {
            return Ok(Vec::new());
        }
        let Some(SourceCell::StageCopyPage(page)) = row else {
            return Err(err("missing Stage copy page"));
        };
        page.require_job(job).map_err(err)?;
        entries.extend(page.entries);
    }
    Ok(entries)
}

pub(super) fn lookup(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
    acl: u64,
    id: &[u8; 16],
) -> io::Result<Option<FileRegistryObservation>> {
    if *id == [0; 16]
        || !active_tenant_member(selected, tenant, principal)?
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(acl))
    {
        return Ok(None);
    }
    use meta_protocol::source::lance::{declaration_key, Slot};
    let g = selected.generation;
    let Some(SourceCell::LanceDeclaration(row)) =
        selected.source(declaration_key(g, *id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Slot::Document(d) = *row else {
        return Ok(None);
    };
    let source = d.source;
    if source.table.tenant != tenant || source.table_uuid().map_err(err)? != *id {
        return Ok(None);
    }
    let Some(SourceCell::Head(head)) =
        selected.source(published::source_head_key(g, &source).map_err(err)?)?
    else {
        return Ok(None);
    };
    if head.source != source || head.schema_sha256 != d.schema_sha256 {
        return Ok(None);
    }
    let capture = import::Capture {
        principal: principal.into(),
        acl,
        dataset_uri: source.dataset_uri,
        target: import::Target {
            table: source.table,
            table_id: *id,
            physical_table_id: source.table_id,
            catalog_incarnation: source.deployment_incarnation,
            catalog_revision: source.deployment_revision,
        },
    };
    work::capture(selected, &capture)
}

/// Both the current Stage grant and its original live parent are required on the same
/// state-machine cut that approves Native work. A query grant alone is insufficient.
pub(in crate::source::apply) fn require_parent(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: InstantValue,
    execution: &str,
    source: &published::SourceIdentity,
    principal: &str,
    base: u64,
) -> Result<(), PlanError> {
    require_parent_for(
        selected, target, now, execution, source, principal, base, false, None,
    )
}

pub(in crate::source::apply) fn require_ordinary_parent(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: InstantValue,
    execution: &str,
    source: &published::SourceIdentity,
    principal: &str,
    base: u64,
    worker: Option<(&str, &str)>,
) -> Result<(), PlanError> {
    require_parent_for(
        selected, target, now, execution, source, principal, base, true, worker,
    )
}

fn require_parent_for(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: InstantValue,
    execution: &str,
    source: &published::SourceIdentity,
    principal: &str,
    base: u64,
    ordinary: bool,
    worker: Option<(&str, &str)>,
) -> Result<(), PlanError> {
    let Some(key) = import::possible_child(selected.generation, execution).map_err(err)? else {
        return Ok(());
    };
    let edge = selected.source(key)?;
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    let Some(edge) = edge else { return Ok(()) };
    let SourceCell::StageChild(edge) = edge else {
        return Err(err("wrong Stage child index kind").into());
    };
    let Some((_, job)) = current(selected, &edge.import_id)? else {
        return Err(PlanError::Denied);
    };
    let grant = selected
        .admission(execution.as_bytes())?
        .ok_or(PlanError::Denied)?;
    let o = &job.original;
    if o.exact {
        let claim = job.progress.native.as_ref().ok_or(PlanError::Denied)?;
        claim
            .require_original(&job)
            .map_err(|_| PlanError::Denied)?;
        let peer = claim.identity();
        if !ordinary
            || job.progress.dispatch_authorized != Some(true)
            || worker
                .is_some_and(|(d, i)| d != peer.admission_domain_id || i != peer.incarnation_id)
            || !super::native_worker(selected, claim, target, now)?
        {
            return Err(PlanError::Denied);
        }
    }
    if edge.child != execution
        || job.cancelled
        || job.progress.lifecycle.terminal()
        || job
            .progress
            .lifecycle
            .binding
            .as_ref()
            .is_none_or(|b| b.base != base)
        || o.principal != principal
        || o.table != source.table
        || o.table_id != source.table_uuid().map_err(err)?
        || o.physical_table_id != source.table_id
        || o.catalog_incarnation != source.deployment_incarnation
        || o.catalog_revision != source.deployment_revision
        || import::ChildOwner::selected(&job, edge.parent.clone()).map_err(err)? != *edge
        || grant.owner.tenant != o.table.tenant
        || grant.owner.principal != principal
        || grant.query_operation_id != execution.as_bytes()
        || grant.origin != meta_protocol::source::query::QueryOrigin::Ordinary
        || grant.raw_request_fingerprint != edge.request
        || selected.ddl_owner(&edge.parent, target, now)?.is_none()
        || !active_tenant_member(selected, &o.table.tenant, principal)?
        || current_scope(selected, o)? != Some((job.stable_scope, base))
        || selected.exhausted
    {
        return Err(PlanError::Denied);
    }
    Ok(())
}
