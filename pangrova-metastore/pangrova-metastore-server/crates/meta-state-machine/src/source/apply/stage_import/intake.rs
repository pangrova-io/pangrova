// SPDX-License-Identifier: Apache-2.0
//! One original request row owns the paged prefix. Only activation enters dispatch.
use super::*;
use import::{Action, Request};

pub(super) fn append(
    row: Observation,
    i: &Intent,
    scope: [u8; 32],
    version: u64,
    now: InstantValue,
) -> Result<Box<Job>, PlanError> {
    let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
    let action = &i.change.as_ref().ok_or_else(conflict)?.action;
    let (mut job, prior, first) = match row {
        None if i.expected == 0 && i.original.base_version == version => {
            let Action::Intake(total, digest) = action else {
                return Err(conflict());
            };
            let expires = InstantValue {
                epoch_second: now.epoch_second.checked_add(86400).ok_or_else(conflict)?,
                nano: now.nano,
            };
            let mut job = Box::new(Job {
                original: i.original.clone(),
                stable_scope: scope,
                cancelled: false,
                progress: Default::default(),
            });
            job.progress.intake = Some(import::Intake {
                total: *total,
                digest: *digest,
                expires,
            });
            (job, 0, true)
        }
        Some((revision, job))
            if i.expected == revision
                && job.stable_scope == scope
                && i.original.extends(&job.original) =>
        {
            let prior = job.original.paths.len();
            (job, prior, false)
        }
        _ => return Err(conflict()),
    };
    let draft = job.progress.intake.as_ref().ok_or_else(conflict)?;
    if now >= draft.expires {
        return Err(conflict());
    }
    let n = i.original.paths.len();
    match action {
        Action::Intake(total, digest)
            if *total == draft.total
                && *digest == draft.digest
                && draft.valid(n)
                && n == (prior + import::PAGE).min(usize::from(*total))
                && n > prior =>
        {
            job.original = i.original.clone();
        }
        Action::Activate
            if !first
                && job.original == i.original
                && n == usize::from(draft.total)
                && i.original.selection_digest() == draft.digest =>
        {
            job.progress.intake = None
        }
        _ => return Err(conflict()),
    }
    Ok(job)
}

pub(super) fn expire(
    selected: &mut Selected<'_, '_>,
    cmd: &SourceAuthorityCommand,
    request: &Request,
    revision: u64,
) -> Result<Mutation, PlanError> {
    let Request::Expire { id, .. } = request else {
        return Err(PlanError::Denied);
    };
    Ok(Mutation {
        changes: expired_changes(selected, id, cmd.observed_at, revision)?,
        receipt: SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            absolute_deadline: cmd.absolute_deadline,
            applied_revision: revision,
            outcome: SourceOutcome::StageImport(request.digest().map_err(err)?),
        },
        entered_now: false,
    })
}

pub(super) fn expired_changes(
    selected: &mut Selected<'_, '_>,
    id: &[u8; 16],
    now: InstantValue,
    revision: u64,
) -> Result<Vec<Change>, PlanError> {
    let key = import::key(selected.generation, id).map_err(err)?;
    let Some(SourceCell::StageImport(job)) = selected.source(key.clone())? else {
        return Err(PlanError::Denied);
    };
    let mut expiry = job
        .expiration()
        .filter(|v| v.expires <= now)
        .ok_or(PlanError::Denied)?;
    let index = expiry.key(selected.generation).map_err(err)?;
    if selected.source(index.clone())? != Some(SourceCell::StageExpiration(expiry.clone())) {
        return Err(PlanError::Denied);
    }
    expiry.closed = true;
    Ok(vec![
        Change::Delete(index),
        Change::Put(
            key,
            SourceCell::StageExpiration(expiry)
                .encode(revision)
                .map_err(err)?,
        ),
    ])
}

pub(super) fn due(
    selected: &mut Selected<'_, '_>,
    limit: usize,
    now: InstantValue,
) -> io::Result<Option<FileRegistryObservation>> {
    if !(1..=import::MAX_EXPIRE).contains(&limit) {
        return Ok(None);
    }
    let prefix = import::Expiration::prefix(selected.generation).map_err(err)?;
    let mut page = import::Page {
        ids: Vec::new(),
        next: 0,
    };
    selected.table_range::<SourceCell>(&prefix, limit, |_, rows| {
        for (_, value) in rows.rows {
            let SourceCell::StageExpiration(expiry) = value else {
                return Err(err("invalid Stage expiration"));
            };
            if !expiry.closed && expiry.expires <= now {
                page.ids.push(expiry.id);
            }
        }
        Ok(())
    })?;
    Ok((!selected.exhausted).then_some(FileRegistryObservation::StageWork(page)))
}
