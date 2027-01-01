// SPDX-License-Identifier: Apache-2.0
//! Exact object receipts share the Stage job revision and preparation fence.
//! The reverse publication-ID index and the first verified winner are unique.
use super::*;
use import::exact::{self as x, Cell, Command, Slot, Step, Winner, PART_PAGE};
use import::{Completion, Preparation};

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
fn put(g: u64, rev: u64, c: Cell) -> Result<Change, PlanError> {
    let k = c.key(g).map_err(err)?;
    let v = SourceCell::StageExact(Box::new(c))
        .encode(rev)
        .map_err(err)?;
    Ok(Change::Put(k, v))
}
fn read(s: &mut Selected<'_, '_>, key: Vec<u8>) -> io::Result<Option<Cell>> {
    match s.source(key)? {
        Some(SourceCell::StageExact(v)) => Ok(Some(*v)),
        None => Ok(None),
        _ => Err(err("foreign exact Stage row")),
    }
}
pub(super) fn current_slot(
    s: &mut Selected<'_, '_>,
    job: &Job,
    n: u16,
) -> io::Result<Option<Slot>> {
    let g = s.generation;
    let key = x::slot(g, job.original.import_id, n).map_err(err)?;
    let row = read(s, key)?;
    if s.exhausted {
        return Ok(None);
    }
    let Some(Cell::Slot(slot)) = row else {
        if job.progress.copied(usize::from(n)) {
            return Err(err("missing exact Stage reservation"));
        }
        return Ok(None);
    };
    slot.parts(job).map_err(err)?;
    if slot.ordinal != n || !job.progress.copied(usize::from(n)) {
        return Err(err("wrong Stage reservation ordinal"));
    }
    Ok(Some(slot))
}
pub(super) fn selected(
    s: &mut Selected<'_, '_>,
    job: &Job,
    slot: &Slot,
) -> io::Result<Option<Winner>> {
    let expected = Winner::from_slot(job, slot).map_err(err)?;
    let row = read(s, x::winner(s.generation, expected.scope).map_err(err)?)?;
    if s.exhausted {
        return Ok(None);
    }
    match row {
        Some(Cell::Winner(w)) if w.matches(&expected) => Ok(Some(w)),
        _ => Err(err("missing verified Stage winner")),
    }
}

pub(super) fn candidate(s: &mut Selected<'_, '_>, job: &Job, id: x::Id) -> io::Result<Option<u16>> {
    let key = x::owner(s.generation, id).map_err(err)?;
    let Some(Cell::Owner(_, parent, n)) = read(s, key)? else {
        return Ok(None);
    };
    Ok((parent == job.original.import_id && job.progress.joined(usize::from(n))).then_some(n))
}

pub(super) fn project(
    s: &mut Selected<'_, '_>,
    job: &Job,
    n: u16,
    after: Option<u16>,
) -> io::Result<Option<Vec<u8>>> {
    if !job.original.exact
        || job.progress.sealed.is_none()
        || usize::from(n) >= job.original.paths.len()
    {
        return Ok(None);
    }
    let Some(slot) = current_slot(s, job, n)? else {
        return Ok((after.is_none() && !s.exhausted).then(|| vec![0]));
    };
    let winner = if slot.selected {
        selected(s, job, &slot)?
    } else {
        None
    };
    let tags = if let Some(pos) = after {
        if !slot.frozen || pos >= slot.count {
            return Ok(None);
        }
        let index = pos / PART_PAGE;
        let key = x::parts(s.generation, slot.target.id, index).map_err(err)?;
        let Some(Cell::Parts(_, _, mut tags)) = read(s, key)? else {
            if s.exhausted {
                return Ok(None);
            }
            return Err(err("missing exact completion page"));
        };
        if tags.len() != usize::from((slot.count - index * PART_PAGE).min(PART_PAGE)) {
            return Err(err("truncated exact completion page"));
        }
        tags.split_off(usize::from(pos % PART_PAGE))
    } else {
        vec![]
    };
    if s.exhausted {
        return Ok(None);
    }
    Ok(Some(
        x::projection(&slot, winner.as_ref(), &tags).map_err(err)?,
    ))
}

/// A cleanup intent is admitted only for an immutable non-winner after its task joined.
/// A single Source apply checks foreign holds and publishes the permanent reclamation fence.
pub(super) fn retire(
    s: &mut Selected<'_, '_>,
    job: &Job,
    candidate: x::Id,
    digest: [u8; 32],
    rev: u64,
) -> Result<Option<Change>, PlanError> {
    let g = s.generation;
    let Some(Cell::Owner(_, owner, n)) = read(s, x::owner(g, candidate).map_err(err)?)? else {
        return Err(conflict());
    };
    if owner != job.original.import_id
        || !job.progress.joined(usize::from(n))
        || !job.progress.lifecycle.terminal()
    {
        return Err(conflict());
    }
    let slot = current_slot(s, job, n)?.ok_or_else(conflict)?;
    if slot.target.id != candidate || !slot.selected {
        return Err(conflict());
    }
    let winner = selected(s, job, &slot)?.ok_or_else(conflict)?;
    let loser = Winner::from_slot(job, &slot).map_err(err)?;
    if winner.target.id == candidate
        || winner.target.key == loser.target.key
        || loser.physical(job.original.backend).map_err(err)? != digest
    {
        return Err(conflict());
    }
    let marker = Cell::Retirement(candidate, digest);
    if let Some(existing) = s.source(marker.key(g).map_err(err)?)? {
        if matches!(existing,SourceCell::StageExact(value) if *value==marker) {
            return Ok(None);
        }
        return Err(conflict());
    }
    let prefix = meta_protocol::source::training::pin_prefix(g, &digest).map_err(err)?;
    let mut held = false;
    s.table_range_after::<SourceCell>(&prefix, None, 1, |_, page| {
        held = !page.rows.is_empty();
        Ok(())
    })?;
    if s.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    if held {
        return Err(conflict());
    }
    put(g, rev, marker).map(Some)
}

pub(super) fn require_join(
    s: &mut Selected<'_, '_>,
    job: &Job,
    task: &Preparation,
    done: &Completion,
) -> Result<(), PlanError> {
    let slot = current_slot(s, job, task.ordinal as u16)?.ok_or_else(conflict)?;
    if slot.task != task.task || !slot.selected {
        return Err(conflict());
    }
    selected(s, job, &slot)?
        .ok_or_else(conflict)?
        .require_join(task, done, job)
        .map_err(|_| conflict())
}

pub(super) fn mutate(
    s: &mut Selected<'_, '_>,
    job: &Job,
    task: &Preparation,
    cmd: &Command,
    nonce: [u8; 32],
    rev: u64,
) -> Result<Vec<Change>, PlanError> {
    let mut result = Vec::new();
    let g = s.generation;
    let n = task.ordinal as u16;
    let current = current_slot(s, job, n)?;
    let id = cmd.target.id;
    let slot = if cmd.action == Step::Begin {
        if current.is_some() || read(s, x::owner(g, id).map_err(err)?)?.is_some() {
            return Err(conflict());
        }
        let slot = Slot::first(task, &cmd.target, nonce).map_err(|_| conflict())?;
        slot.parts(job).map_err(|_| conflict())?;
        result.push(put(g, rev, Cell::Owner(id, job.original.import_id, n))?);
        slot
    } else {
        let mut slot = current.ok_or_else(conflict)?;
        if cmd.action == Step::Resume {
            if slot.predecessors.len() >= 32 {
                return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
            }
            let k = import::preparation_key(g, &slot.job, &slot.task).map_err(err)?;
            let Some(SourceCell::StagePreparation(prior)) = s.source(k)? else {
                return Err(conflict());
            };
            if !slot.closed_predecessor(&slot.task, &prior)
                || job.progress.joined(task.ordinal)
                || nonce == slot.nonce
            {
                return Err(conflict());
            }
            if slot.selected {
                // Rebinding custody cannot replace the canonical winner.
                selected(s, job, &slot)?.ok_or_else(conflict)?;
            }
        }
        slot.advance(job, task, cmd).map_err(|_| conflict())?;
        if cmd.action == Step::Resume {
            slot.nonce = nonce;
        }
        if slot.nonce != nonce {
            return Err(conflict());
        }
        if let Step::Part(number, etag) = &cmd.action {
            let index = (number - 1) / PART_PAGE;
            let mut tags = match read(s, x::parts(g, id, index).map_err(err)?)? {
                Some(Cell::Parts(_, _, tags)) => tags,
                None => vec![],
                _ => return Err(err("wrong Stage part page").into()),
            };
            if tags.len() != usize::from((number - 1) % PART_PAGE) {
                return Err(err("missing ordered Stage part receipt").into());
            }
            tags.push(etag.clone());
            result.push(put(g, rev, Cell::Parts(id, index, tags))?);
        } else if let Step::Select(..) = &cmd.action {
            let expected = Winner::from_slot(job, &slot).map_err(err)?;
            match read(s, x::winner(g, expected.scope).map_err(err)?)? {
                Some(Cell::Winner(w)) if w.matches(&expected) => {}
                None => result.push(put(g, rev, Cell::Winner(expected))?),
                _ => return Err(conflict()),
            }
        }
        slot
    };
    result.push(put(g, rev, Cell::Slot(slot))?);
    Ok(result)
}
pub(super) fn freeze(
    s: &mut Selected<'_, '_>,
    job: &Job,
    f: &x::Frozen,
    rev: u64,
) -> Result<Change, PlanError> {
    f.require_job(job).map_err(|_| conflict())?;
    if read(s, f.key(s.generation).map_err(err)?)?.is_some() {
        return Err(conflict());
    }
    for n in 0..f.locators.len() {
        let slot = current_slot(s, job, n as u16)?.ok_or_else(conflict)?;
        let w = selected(s, job, &slot)?.ok_or_else(conflict)?;
        f.require_locator(job, n, &w).map_err(|_| conflict())?;
    }
    put(s.generation, rev, Cell::Frozen(Box::new(f.clone())))
}
pub(super) fn frozen(s: &mut Selected<'_, '_>, job: &Job) -> io::Result<Vec<u8>> {
    if !job.original.exact || job.progress.lifecycle.binding.is_none() {
        return Ok(vec![]);
    }
    let key = x::frozen(s.generation, job.original.import_id).map_err(err)?;
    let Some(Cell::Frozen(f)) = read(s, key)? else {
        if s.exhausted {
            return Ok(vec![]);
        }
        return Err(err("missing exact frozen projection"));
    };
    f.require_job(job).map_err(err)?;
    f.bytes().map_err(err)
}

/// Rebuild the original immutable physical FILE values from the retained version, not the current object.
pub(super) fn native_projection(
    s: &mut Selected<'_, '_>,
    job: &Job,
) -> Result<[u8; 32], PlanError> {
    let key = x::frozen(s.generation, job.original.import_id).map_err(err)?;
    let Some(Cell::Frozen(f)) = read(s, key)? else {
        return Err(conflict());
    };
    f.require_job(job).map_err(|_| conflict())?;
    let at = job.progress.sealed.ok_or_else(conflict)?;
    let mut rows = Vec::with_capacity(f.locators.len());
    for (n, locator) in f.locators.iter().enumerate() {
        let slot = current_slot(s, job, n as u16)?.ok_or_else(conflict)?;
        let winner = selected(s, job, &slot)?.ok_or_else(conflict)?;
        f.require_locator(job, n, &winner).map_err(|_| conflict())?;
        let size = job.progress.discovered.get(n).ok_or_else(conflict)?.size;
        rows.push(import::native_row_digest(
            locator,
            import::mime(&job.original.paths[n].name),
            size,
            winner.target.content,
            at,
        ));
    }
    import::native_projection(rows).map_err(|_| conflict())
}

pub(super) fn progress(
    s: &mut Selected<'_, '_>,
    job: &Job,
) -> io::Result<Vec<(u16, Option<[u8; 32]>)>> {
    let mut result = vec![];
    for n in 0..job.original.paths.len() {
        if job.progress.copied(n) {
            let Some(slot) = current_slot(s, job, n as u16)? else {
                return Ok(vec![]);
            };
            result.push((n as u16, slot.selected.then_some(slot.target.content)));
        }
    }
    Ok(result)
}
