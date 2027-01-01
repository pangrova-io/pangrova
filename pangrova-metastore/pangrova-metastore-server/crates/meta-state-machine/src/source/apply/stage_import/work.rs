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
        if let Some(expiry) = self.1.expiration() {
            cells.push(SourceCell::StageExpiration(expiry));
        }
        if let Some(pending) = self.1.pending(self.0) {
            cells.push(SourceCell::StagePending(pending));
        }
        cells
    }
}

fn frozen_read(job: &mut Job, change: &import::FrozenChange) -> Result<(), PlanError> {
    use import::FrozenChange::*;
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let p = &job.progress;
    if !job.original.exact
        || p.aborted
        || p.lifecycle.terminal()
        || p.lifecycle.started
        || p.open.is_some()
    {
        return Err(conflict());
    }
    if let Issue(issue) = change {
        if job.cancelled || p.frozen_read.is_some() {
            return Err(conflict());
        }
        issue.require_manifest(job).map_err(|_| conflict())?;
        job.progress.frozen_read = Some(import::FrozenRead {
            issue: issue.clone(),
            phase: 1,
            bytes: 0,
        });
        return Ok(());
    }
    let original = p.frozen_read.as_ref().ok_or_else(conflict)?;
    let (key, phase, bytes) = match change {
        Claim(key) if original.phase == 1 && !job.cancelled => (key, 2, 0),
        Join(key, n)
            if original.phase == 2 && original.issue.require_manifest(job).ok() == Some(*n) =>
        {
            (key, 3, *n)
        }
        StopBefore(key) if original.phase == 2 => (key, 4, 0),
        StopAfter(key) if original.phase == 2 => (key, 5, 0),
        _ => return Err(conflict()),
    };
    if *key != original.issue.digest() {
        return Err(conflict());
    }
    let updated = job.progress.frozen_read.as_mut().ok_or_else(conflict)?;
    updated.phase = phase;
    updated.bytes = bytes;
    Ok(())
}

pub(super) fn advance(job: &mut Job, action: &Action, now: InstantValue) -> Result<(), PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let confirmed = match action {
        Action::Finish(task, done) => done.require_source(task, job).map_err(|_| conflict())?,
        _ => false,
    };
    if let Action::FrozenRead(change) = action {
        return frozen_read(job, change);
    }
    if let Action::NativeClaim(claim) = action {
        let p = &job.progress;
        if job.cancelled
            || p.aborted
            || p.open.is_some()
            || p.lifecycle.terminal()
            || p.lifecycle.started
            || p.native.as_ref().is_some_and(|prior| prior != claim)
        {
            return Err(conflict());
        }
        claim.require_original(job).map_err(|_| conflict())?;
        job.progress.native = Some(claim.clone());
        job.progress.dispatch_authorized = Some(false);
        job.progress.lifecycle.started = true;
        return Ok(());
    }
    if let Action::AuthorizeNative(original) = action {
        let p = &job.progress;
        if job.cancelled
            || p.aborted
            || p.open.is_some()
            || p.lifecycle.terminal()
            || !p.lifecycle.started
            || p.dispatch_authorized != Some(false)
        {
            return Err(conflict());
        }
        let claim = p.native.as_ref().ok_or_else(conflict)?;
        claim.require_original(job).map_err(|_| conflict())?;
        if claim.digest().map_err(|_| conflict())? != *original {
            return Err(conflict());
        }
        job.progress.dispatch_authorized = Some(true);
        return Ok(());
    }
    let p = &mut job.progress;
    if matches!(action, Action::Retire(..))
        && job.original.exact
        && p.lifecycle.terminal()
        && p.open.is_none()
        && !p.aborted
    {
        return Ok(());
    }
    if p.aborted || p.lifecycle.terminal() {
        return Err(conflict());
    }
    let n = p.discovered.len();
    match action {
        Action::Defer => {}
        Action::Transfer(task, nonce, u)
            if !job.original.exact && (!job.cancelled || task.cleanup) =>
        {
            let live = p.open.as_ref().ok_or_else(conflict)?;
            if !live.redeemed
                || live.nonce != *nonce
                || live.task != task.task
                || task.ordinal != usize::from(u.ordinal)
                || !p.copied(task.ordinal)
                || p.joined(task.ordinal)
            {
                return Err(conflict());
            }
            if u.status == 0 {
                if task.cleanup
                    || p.lifecycle.pending().is_some()
                    || p.lifecycle
                        .upload
                        .as_ref()
                        .is_some_and(|old| old.id == u.id)
                {
                    return Err(conflict());
                }
            } else {
                let old = p.lifecycle.pending().ok_or_else(conflict)?;
                if old.id != u.id
                    || old.content != u.content
                    || old.ordinal != u.ordinal
                    || task.cleanup && u.status == 1
                {
                    return Err(conflict());
                }
            }
            p.lifecycle.upload = Some(u.clone());
        }
        Action::Bind(b)
            if !job.original.exact
                && !job.cancelled
                && p.sealed.is_some()
                && p.open.is_none()
                && p.lifecycle.pending().is_none()
                && p.lifecycle.binding.is_none()
                && b.base >= job.original.base_version
                && (0..n).all(|i| p.joined(i)) =>
        {
            p.lifecycle.binding = Some(b.clone())
        }
        Action::Freeze(f)
            if job.original.exact
                && !job.cancelled
                && p.sealed.is_some()
                && p.open.is_none()
                && p.lifecycle.binding.is_none()
                && f.job == job.original.import_id
                && f.binding.base >= job.original.base_version
                && f.locators.len() == n
                && (0..n).all(|i| p.joined(i)) =>
        {
            p.lifecycle.binding = Some(f.binding.clone());
        }
        Action::Start
            if !job.original.exact
                && !job.cancelled
                && p.lifecycle.binding.is_some()
                && !p.lifecycle.started =>
        {
            p.lifecycle.started = true
        }
        Action::Publish(a) if p.lifecycle.started => p.lifecycle.published = Some(a.clone()),
        Action::Stop
            if (!job.original.exact || p.frozen_read.as_ref().is_none_or(|r| r.phase >= 3))
                && p.sealed.is_some()
                && p.open.is_none()
                && p.lifecycle.pending().is_none()
                && (job.cancelled || p.lifecycle.started) =>
        {
            p.lifecycle.stopped = true
        }
        Action::Reserve(task, nonce)
            if (!job.cancelled || task.cleanup)
                && p.sealed.is_some()
                && p.open.is_none()
                && p.lifecycle.binding.is_none()
                && p.lifecycle
                    .pending()
                    .is_none_or(|u| usize::from(u.ordinal) == task.ordinal)
                && !p.joined(task.ordinal) =>
        {
            p.open = Some(import::Open {
                task: task.task.clone(),
                nonce: *nonce,
                redeemed: false,
            });
        }
        Action::Redeem(task, nonce) if !job.cancelled || task.cleanup => {
            let live = p.open.as_mut().ok_or_else(conflict)?;
            if live.task != task.task || live.nonce != *nonce || live.redeemed {
                return Err(conflict());
            }
            live.redeemed = true;
        }
        Action::Exact(task, nonce, _) if job.original.exact && !job.cancelled && !task.cleanup => {
            let live = p.open.as_ref().ok_or_else(conflict)?;
            if !live.redeemed
                || live.nonce != *nonce
                || live.task != task.task
                || task.ordinal >= n
                || p.joined(task.ordinal)
            {
                return Err(conflict());
            }
            let byte = task.ordinal / 8;
            if p.copied.len() <= byte {
                p.copied.resize(byte + 1, 0);
            }
            p.copied[byte] |= 1 << (task.ordinal % 8);
        }
        Action::Record(task, nonce, _)
            if !job.original.exact && !job.cancelled && !task.cleanup =>
        {
            let live = p.open.as_ref().ok_or_else(conflict)?;
            let ordinal = task.ordinal;
            if !live.redeemed
                || live.nonce != *nonce
                || live.task != task.task
                || ordinal >= n
                || p.joined(ordinal)
            {
                return Err(conflict());
            }
            let byte = ordinal / 8;
            if p.copied.len() <= byte {
                p.copied.resize(byte + 1, 0);
            }
            p.copied[byte] |= 1 << (ordinal % 8);
        }
        Action::Finish(task, done) => {
            let live = p.open.as_ref().ok_or_else(conflict)?;
            if live.task != task.task
                || matches!(done, import::Completion::Joined(_)) && confirmed && !live.redeemed
            {
                return Err(conflict());
            }
            if confirmed {
                if !p.copied(task.ordinal) || p.lifecycle.pending().is_some() {
                    return Err(conflict());
                }
                p.mark_joined(task.ordinal).map_err(|_| conflict())?;
            }
            p.open = None;
        }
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
    include_frozen_writes: bool,
    after: u64,
    limit: usize,
) -> io::Result<Option<FileRegistryObservation>> {
    if include_frozen_writes && !exact
        || !(1..=MAX_POLL).contains(&limit)
        || after > i64::MAX as u64
    {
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
                if job.pollable(include_frozen_writes)
                    && current_scope(s, &job.original)?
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
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<FileRegistryObservation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    match query {
        Work::Retained(q) => {
            if actor.certificate_sha256 != q.owner.coordinator_certificate_sha256
                || actor.enrollment_revision != q.owner.coordinator_enrollment_revision
            {
                return Ok(None);
            }
            let Some(held) = retained::select(&mut selected, q, target, now, provider)? else {
                return Ok(None);
            };
            if held.changed || !reader::current(&mut selected, target, now, &held)? {
                return Ok(None);
            }
            let digest = import::Request::Retain(q.clone()).digest().map_err(err)?;
            Ok(Some(FileRegistryObservation::RetainedStage(
                Box::new(held.root),
                digest,
            )))
        }
        Work::Directory(q) => directory::read(&mut selected, q),
        Work::CopyRecovery(q) => {
            if actor.certificate_sha256 != q.owner.coordinator_certificate_sha256
                || actor.enrollment_revision != q.owner.coordinator_enrollment_revision
            {
                return Ok(None);
            }
            let Some((row, expiry)) = copy::recover(&mut selected, q, target, now)? else {
                return Ok(None);
            };
            Ok(Some(FileRegistryObservation::CopySource(
                Box::new(row),
                q.recovery_digest().map_err(err)?,
                expiry,
            )))
        }
        Work::Copy(q) => {
            let o = &q.actor.owner;
            if actor.certificate_sha256 != o.coordinator_certificate_sha256
                || actor.enrollment_revision != o.coordinator_enrollment_revision
            {
                return Ok(None);
            }
            let Some(state) = copy::select(&mut selected, q, target, now)? else {
                return Ok(None);
            };
            if state.changed || selected.exhausted {
                return Ok(None);
            }
            let digest = import::Request::Copy(q.clone()).digest().map_err(err)?;
            Ok(Some(FileRegistryObservation::CopySource(
                Box::new(state.row),
                digest,
                state.expiry,
            )))
        }
        Work::Expired(limit) => intake::due(&mut selected, *limit, now),
        Work::Lookup {
            tenant,
            principal,
            acl,
            id,
        } => publication::lookup(&mut selected, tenant, principal, *acl, id),
        Work::Base(c) => capture(&mut selected, c),
        Work::List {
            exact,
            include_frozen_writes,
            after,
            limit,
        } => list(
            &mut selected,
            *exact,
            *include_frozen_writes,
            *after,
            *limit,
        ),
        Work::Owned {
            id,
            coordinator,
            incarnation,
            fence,
            task,
            nonce,
            discovery_only,
            joined_result_only,
            candidate,
            exact,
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
            let Some(owned) = selected.ddl_owner(&owner, target, now)? else {
                return Ok(None);
            };
            if nonce.is_some() && task.is_none()
                || *discovery_only && task.is_some()
                || *joined_result_only && (task.is_none() || nonce.is_some())
            {
                return Ok(None);
            }
            let Some((revision, job)) = current(&mut selected, id)? else {
                return Ok(None);
            };
            let Some((scope, table_version)) = current_scope(&mut selected, &job.original)? else {
                return Ok(None);
            };
            if job.progress.intake.is_some() || scope != job.stable_scope {
                return Ok(None);
            }
            if let Some(candidate) = candidate {
                if *discovery_only
                    || task.is_some()
                    || exact.is_some()
                    || !job.original.exact
                    || *candidate == [0; 16]
                {
                    return Ok(None);
                }
                let n = exact::candidate(&mut selected, &job, *candidate)?;
                return Ok((!selected.exhausted)
                    .then_some(FileRegistryObservation::StageCandidate(revision, n)));
            }
            if let Some((n, after)) = exact {
                if *discovery_only || task.is_some() {
                    return Ok(None);
                }
                return Ok(exact::project(&mut selected, &job, *n, *after)?
                    .map(|body| FileRegistryObservation::StageExact(revision, *n, body)));
            }
            if *discovery_only {
                return Ok((!selected.exhausted)
                    .then_some(FileRegistryObservation::StageDiscovery(revision, job)));
            }
            if let Some(task) = task {
                let Ok(key) = import::preparation_key(generation, id, task) else {
                    return Ok(None);
                };
                let Some(SourceCell::StagePreparation(original)) = selected.source(key)? else {
                    return Ok(None);
                };
                if *joined_result_only {
                    let Some(import::Completion::Joined(raw)) = original.completed.as_ref() else {
                        return Ok(None);
                    };
                    if original.task != *task || selected.exhausted {
                        return Ok(None);
                    }
                    original.require_manifest(&job).map_err(err)?;
                    return Ok(Some(FileRegistryObservation::Preparation(
                        revision,
                        job,
                        original.bytes().to_vec(),
                        raw.clone(),
                    )));
                }
                let Some(active) = job.progress.open.as_ref() else {
                    return Ok(None);
                };
                if active.task != *task || original.completed.is_some() {
                    return Ok(None);
                }
                if let Some(digest) = nonce {
                    if !active.redeemed
                        || *digest != active.nonce
                        || job.cancelled && !original.cleanup
                        || original.coordinator != *coordinator
                        || original.incarnation != *incarnation
                        || original.fence != *fence as u64
                        || original.epoch != owned.execution_route.authority_epoch
                    {
                        return Ok(None);
                    }
                    match require_live(&mut selected, &original, &job, target, now) {
                        Ok(()) => {}
                        Err(PlanError::Storage(cause)) => return Err(cause),
                        Err(_) => return Ok(None),
                    }
                } else {
                    original.require_manifest(&job).map_err(err)?;
                }
                return Ok((!selected.exhausted).then(|| {
                    FileRegistryObservation::Preparation(
                        revision,
                        job,
                        original.bytes().to_vec(),
                        Vec::new(),
                    )
                }));
            }
            let entries = publication::roster(&mut selected, &job)?;
            let mut observed_projection = None;
            let child =
                publication::child_evidence(&mut selected, &job, now, &mut observed_projection)?;
            let frozen = exact::frozen(&mut selected, &job)?;
            let live = if let Some(read) = &job.progress.frozen_read {
                let issue = &read.issue;
                let instant =
                    i128::from(now.epoch_second) * 1000 + i128::from(now.nano / 1_000_000);
                !job.cancelled
                    && read.phase <= 2
                    && issue.coordinator == *coordinator
                    && issue.incarnation == *incarnation
                    && issue.fence == *fence as u64
                    && issue.epoch == owned.execution_route.authority_epoch
                    && instant < i128::from(issue.deadline)
                    && super::frozen_worker(&mut selected, issue, target, now)?
            } else {
                false
            };
            Ok(
                (!selected.exhausted).then_some(FileRegistryObservation::StageOwned(
                    revision,
                    job,
                    entries,
                    child,
                    frozen,
                    live,
                    table_version,
                    observed_projection,
                )),
            )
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
        || !selected.lance_scope(&owned.view(&refs), &c.target.table, &c.principal, &["INSERT"])?
    {
        return Ok(None);
    }
    Ok(lance(selected, &c.target, Some(&c.dataset_uri))?
        .map(|(_, version)| FileRegistryObservation::StageBase(Box::new(c.clone()), version)))
}
