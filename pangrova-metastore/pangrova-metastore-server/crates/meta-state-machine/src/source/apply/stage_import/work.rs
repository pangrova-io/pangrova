// SPDX-License-Identifier: Apache-2.0
//! Bounded dispatch selection, original parent ownership and ordered HEAD checkpoints.
use super::*;
use meta_protocol::{
    source::file::import::{Action, Page, Pending, Work, MAX_POLL},
    source::transport::SourceTransportActor,
    storage::PersistedStoredMembership,
};

pub(crate) struct Row(pub u64, pub Box<Job>);
impl table::LogicalRow for Row {
    type Cell = SourceCell;
    fn records(&self) -> Vec<SourceCell> {
        let mut cells = vec![SourceCell::StageImport(self.1.clone())];
        if let Some(pending) = self.1.pending(self.0) {
            cells.push(SourceCell::StagePending(pending));
        }
        cells
    }
}

pub(super) fn advance(job: &mut Job, action: &Action, now: InstantValue) -> Result<(), PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let p = &mut job.progress;
    if p.aborted {
        return Err(conflict());
    }
    let n = p.discovered.len();
    match action {
        Action::Defer => {}
        Action::Reserve(task) if (!job.cancelled || task.cleanup) && p.sealed.is_some() => {}
        Action::AbortCancelled if job.cancelled && p.sealed.is_none() => p.aborted = true,
        Action::Observe {
            ordinal,
            head,
            rejected,
        } if !job.cancelled && p.sealed.is_none() && usize::from(*ordinal) == n => {
            let path = job.original.paths.get(n).ok_or_else(conflict)?;
            if head.matches(path) == *rejected {
                return Err(conflict());
            }
            if *rejected {
                p.rejected = Some(head.clone());
                p.aborted = true;
            } else {
                p.discovered.push(head.clone());
            }
        }
        Action::Seal
            if !job.cancelled
                && p.sealed.is_none()
                && n == job.original.paths.len()
                && now >= job.original.stage_revision =>
        {
            p.sealed = Some(now)
        }
        _ => return Err(conflict()),
    }
    Ok(())
}

fn list(
    selected: &mut Selected<'_, '_>,
    exact: bool,
    after: u64,
    limit: usize,
) -> io::Result<Option<FileRegistryObservation>> {
    if !(1..=MAX_POLL).contains(&limit) || after > i64::MAX as u64 {
        return Ok(None);
    }
    let prefix = Pending::prefix(selected.generation, exact).map_err(err)?;
    let mut start = prefix.clone();
    start.extend(after.to_be_bytes());
    let mut result = Page {
        ids: vec![],
        next: 0,
    };
    let done =
        selected.table_range_after::<SourceCell>(&prefix, Some(&start), limit, |s, page| {
            for (revision, cell) in page.rows {
                let SourceCell::StagePending(entry) = cell else {
                    return Err(err("invalid Stage queue entry"));
                };
                let Some((version, job)) = current(s, &entry.id)? else {
                    if s.exhausted {
                        return Ok(());
                    }
                    return Err(err("orphaned Stage queue entry"));
                };
                if version != revision || job.pending(revision).as_ref() != Some(&entry) {
                    return Err(err("changed Stage queue identity"));
                }
                result.next = revision;
                if current_scope(s, &job.original)?
                    .is_some_and(|(scope, _)| scope == job.stable_scope)
                {
                    result.ids.push(entry.id);
                }
            }
            Ok(())
        })?;
    if done {
        result.next = 0;
    }
    Ok((!selected.exhausted).then_some(FileRegistryObservation::StageWork(result)))
}

/// The caller has selected this live Coordinator on the same applied source cut.
pub fn read_stage_work(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &Work,
    actor: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<FileRegistryObservation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    match query {
        Work::Base(c) => capture(&mut selected, c),
        Work::List {
            exact,
            after,
            limit,
        } => list(&mut selected, *exact, *after, *limit),
        Work::Owned {
            id,
            coordinator,
            incarnation,
            fence,
            task,
        } => {
            if *id == [0; 16] || *fence <= 0 {
                return Ok(None);
            }
            let owner = published::DdlExecutionOwner {
                execution_id: import::execution(id),
                owner_id: coordinator.clone(),
                owner_incarnation: incarnation.clone(),
                fence: *fence,
                coordinator_certificate_sha256: actor.certificate_sha256,
                coordinator_enrollment_revision: actor.enrollment_revision,
            };
            if selected.ddl_owner(&owner, target, now)?.is_none() {
                return Ok(None);
            }
            let Some((revision, job)) = current(&mut selected, id)? else {
                return Ok(None);
            };
            if current_scope(&mut selected, &job.original)?
                .is_none_or(|(scope, _)| scope != job.stable_scope)
            {
                return Ok(None);
            }
            if let Some(task) = task {
                let Ok(key) = import::preparation_key(generation, id, task) else {
                    return Ok(None);
                };
                let Some(SourceCell::StagePreparation(original)) = selected.source(key)? else {
                    return Ok(None);
                };
                original.require_manifest(&job).map_err(err)?;
                return Ok((!selected.exhausted).then(|| {
                    FileRegistryObservation::Preparation(revision, job, original.bytes().to_vec())
                }));
            }
            Ok((!selected.exhausted)
                .then_some(FileRegistryObservation::StageImport(Some((revision, job)))))
        }
    }
}

pub(super) fn capture(
    selected: &mut Selected<'_, '_>,
    c: &import::Capture,
) -> io::Result<Option<FileRegistryObservation>> {
    if !c.valid()
        || selected.acl(AclIdentity::AuthorizationRevision)?
            != Some(AclCell::AuthorizationRevision(c.acl))
    {
        return Ok(None);
    }
    let Some(owned) = load_acl(selected, &c.target.table.tenant, &c.principal)? else {
        return Ok(None);
    };
    let refs = owned.refs();
    if owned
        .view(&refs)
        .require_insert(&c.principal, &c.target.table)
        .is_err()
    {
        return Ok(None);
    }
    Ok(lance(selected, &c.target, Some(&c.dataset_uri))?
        .map(|(_, version)| FileRegistryObservation::StageBase(Box::new(c.clone()), version)))
}
