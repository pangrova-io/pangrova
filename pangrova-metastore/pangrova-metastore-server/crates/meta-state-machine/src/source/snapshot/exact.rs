// SPDX-License-Identifier: Apache-2.0
//! Check both directions of all reservation links. Each page proves its
//! immediate predecessor so a large upload never requires a full-page scan.
use super::*;
use meta_protocol::source::file::import::{
    self,
    exact::{self as x, Cell, Slot, Winner, PART_PAGE},
};

impl SourceSnapshotContext<'_, '_> {
    fn exact_slot(&mut self, job: x::Id, n: u16) -> io::Result<Slot> {
        let row = self.source(x::slot(self.generation, job, n).map_err(err)?)?;
        if let SourceCell::StageExact(row) = row {
            if let Cell::Slot(s) = *row {
                return Ok(s);
            }
        }
        Err(err("missing exact Stage reservation"))
    }
    fn exact_owner(&mut self, id: x::Id) -> io::Result<Slot> {
        let row = self.source(x::owner(self.generation, id).map_err(err)?)?;
        if let SourceCell::StageExact(row) = row {
            if let Cell::Owner(_, job, n) = *row {
                let s = self.exact_slot(job, n)?;
                if s.target.id == id {
                    return Ok(s);
                }
            }
        }
        Err(err("exact Stage publication reverse index changed"))
    }
    fn exact_job(&mut self, id: x::Id) -> io::Result<Box<import::Job>> {
        let row = self.source(import::key(self.generation, &id).map_err(err)?)?;
        let SourceCell::StageImport(job) = row else {
            return Err(err("missing exact Stage parent"));
        };
        Ok(job)
    }
    pub(super) fn require_exact_parent(&mut self, job: &import::Job) -> io::Result<()> {
        if job.progress.lifecycle.binding.is_some() {
            self.source(x::frozen(self.generation, job.original.import_id).map_err(err)?)?;
        }
        for n in 0..job.original.paths.len() {
            if job.progress.copied(n) {
                self.exact_slot(job.original.import_id, n as u16)?;
            }
        }
        Ok(())
    }
    fn pinned_stage_file(
        &mut self,
        pin: &import::retained::Pin,
    ) -> io::Result<import::retained::Root> {
        let g = self.generation;
        let job = self.exact_job(pin.job)?;
        let q = &pin.selection;
        let SourceCell::StageExact(f) = self.source(x::frozen(g, pin.job).map_err(err)?)? else {
            return Err(err("missing pinned freeze"));
        };
        let Cell::Frozen(f) = *f else {
            return Err(err("foreign pinned freeze"));
        };
        let slot = self.exact_slot(pin.job, pin.ordinal)?;
        let candidate = Winner::from_slot(&job, &slot).map_err(err)?;
        let SourceCell::StageExact(c) = self.source(x::winner(g, candidate.scope).map_err(err)?)?
        else {
            return Err(err("missing pinned winner"));
        };
        let Cell::Winner(w) = *c else {
            return Err(err("foreign pinned winner"));
        };
        let k = meta_protocol::source::ordinary::version_key(g, job.original.table_id, q.version)
            .map_err(err)?;
        let SourceCell::LanceVersion(version) = self.source(k)? else {
            return Err(err("missing pinned version"));
        };
        let key =
            meta_protocol::source::ordinary::publication_key(g, &version.execution).map_err(err)?;
        let SourceCell::LancePublication(published) = self.source(key)? else {
            return Err(err("missing pinned publication"));
        };
        if published.source != q.source
            || meta_protocol::source::ordinary::Version::accepted(&published).map_err(err)?
                != version
            || published.original.manifest_bytes != q.manifest_bytes
            || published.original.stage_projection.is_none()
            || version.execution != f.binding.child
            || w.physical(job.original.backend).map_err(err)? != pin.physical
            || !w.matches(&candidate)
        {
            return Err(err("changed retained Stage member"));
        }
        q.resolve(&job, &f, pin.ordinal, w)
            .ok_or_else(|| err("changed retained FILE locator"))
    }
    pub(super) fn require_exact(&mut self, row: &Cell) -> io::Result<()> {
        let g = self.generation;
        match row {
            Cell::Pin(pin) => {
                use meta_protocol::{
                    journal::{
                        acceptance::{query_acceptance_key, QueryJournalRecord},
                        provider::MAX_JOURNAL_EVENT_BYTES,
                    },
                    state::{authoritative_anchor_key, AnchorState},
                };
                let owner = &pin.selection.owner;
                let (ar, live) = AnchorState::decode(
                    &self.raw(&authoritative_anchor_key(g, &owner.execution_id).map_err(err)?)?,
                )
                .map_err(err)?;
                let (_, journal) = QueryJournalRecord::decode(
                    &self.raw(&query_acceptance_key(g, &owner.execution_id).map_err(err)?)?,
                    MAX_JOURNAL_EVENT_BYTES,
                )
                .map_err(err)?;
                journal.require_at(self.applied_log).map_err(err)?;
                let accepted = journal
                    .accepted()
                    .ok_or_else(|| err("Stage FILE hold without original SQL"))?;
                if ar > self.applied
                    || live.retired
                    || live.query_tenant.as_deref()
                        != Some(pin.selection.source.table.tenant.as_str())
                    || live.anchor.execution_id != owner.execution_id
                    || live.anchor.owner_id != owner.owner_id
                    || live.anchor.owner_incarnation != owner.owner_incarnation
                    || live.anchor.fencing_token != owner.fence
                    || accepted.original_owner != *owner
                    || accepted.accepted.acceptance_sha256 != pin.acceptance
                    || accepted.subject.tenant != pin.selection.source.table.tenant
                {
                    return Err(err("Stage FILE hold belongs to another execution"));
                }
                if let Some(event) = pin.read {
                    let SourceCell::StageExact(record) =
                        self.source(x::audit(g, event).map_err(err)?)?
                    else {
                        return Err(err("missing Stage FILE issuance"));
                    };
                    if !matches!(*record,Cell::Audit(a) if a.pin==**pin && a.window.event==event) {
                        return Err(err("Stage FILE hold differs from issuance"));
                    }
                }
                self.pinned_stage_file(pin)?;
            }
            Cell::Audit(a) => {
                let root = self.pinned_stage_file(&a.pin)?;
                a.validate(&root).map_err(err)?;
                if a.outstanding() {
                    let key = x::pin(g, &a.pin.selection.owner.execution_id).map_err(err)?;
                    let SourceCell::StageExact(record) = self.source(key)? else {
                        return Err(err("detached Stage FILE read"));
                    };
                    if !matches!(*record,Cell::Pin(pin) if *pin==a.pin) {
                        return Err(err("changed live Stage reader"));
                    }
                }
            }
            Cell::Retirement(id, digest) => {
                let slot = self.exact_owner(*id)?;
                let job = self.exact_job(slot.job)?;
                let candidate = Winner::from_slot(&job, &slot).map_err(err)?;
                let SourceCell::StageExact(row) =
                    self.source(x::winner(g, candidate.scope).map_err(err)?)?
                else {
                    return Err(err("retirement has no Stage winner"));
                };
                if !job.progress.lifecycle.terminal()
                    || !job.progress.joined(usize::from(slot.ordinal))
                    || candidate.physical(job.original.backend).map_err(err)? != *digest
                    || !matches!(row.as_ref(), Cell::Winner(w) if w.matches(&candidate)
                        && w.target.id!=*id && w.target.key!=candidate.target.key)
                {
                    return Err(err("invalid Stage retirement"));
                }
            }
            Cell::Frozen(f) => {
                let job = self.exact_job(f.job)?;
                f.require_job(&job).map_err(err)?;
            }
            Cell::Slot(s) => {
                let job = self.exact_job(s.job)?;
                s.parts(&job).map_err(err)?;
                let n = usize::from(s.ordinal);
                if !job.progress.copied(n) || self.exact_owner(s.target.id)? != *s {
                    return Err(err("unbound exact Stage reservation"));
                }
                let k = import::preparation_key(g, &s.job, &s.task).map_err(err)?;
                let SourceCell::StagePreparation(task) = self.source(k)? else {
                    return Err(err("missing exact Stage task"));
                };
                if task.ordinal != n || task.import_id != s.job || task.task != s.task || task.cleanup
                    || job.progress.joined(n) && !s.selected
                    || job.progress.open.as_ref().is_some_and(|open| open.task == s.task
                        && (!open.redeemed || open.nonce != s.nonce))
                {
                    return Err(err("unconfirmed exact Stage join"));
                }
                for prior in &s.predecessors {
                    let key = import::preparation_key(g, &s.job, prior).map_err(err)?;
                    let SourceCell::StagePreparation(old) = self.source(key)? else {
                        return Err(err("lost exact predecessor"));
                    };
                    if !s.closed_predecessor(prior, &old) {
                        return Err(err("invalid exact custody transfer"));
                    }
                }
                if s.count > 0 {
                    self.source(x::parts(g, s.target.id, (s.count - 1) / PART_PAGE).map_err(err)?)?;
                }
                if s.selected {
                    let expected = Winner::from_slot(&job, s).map_err(err)?;
                    let SourceCell::StageExact(c) =
                        self.source(x::winner(g, expected.scope).map_err(err)?)?
                    else {
                        return Err(err("missing exact Stage selection"));
                    };
                    let Cell::Winner(w) = *c else {
                        return Err(err("invalid exact Stage winner"));
                    };
                    if !w.matches(&expected) {
                        return Err(err("changed exact Stage scope"));
                    }
                    if job.progress.lifecycle.binding.is_some() {
                        let key = x::frozen(g, s.job).map_err(err)?;
                        let SourceCell::StageExact(row) = self.source(key)? else {
                            return Err(err("missing exact Stage freeze"));
                        };
                        let Cell::Frozen(f) = *row else {
                            return Err(err("invalid exact Stage freeze"));
                        };
                        f.require_locator(&job, n, &w).map_err(err)?;
                    }
                    if job.progress.joined(n) {
                        let done = task
                            .completed
                            .as_ref()
                            .ok_or(err("missing exact Stage result"))?;
                        w.require_join(&task, done, &job).map_err(err)?;
                    }
                }
            }
            Cell::Owner(id, _, _) => {
                self.exact_owner(*id)?;
            }
            Cell::Winner(w) => {
                let slot = self.exact_owner(w.target.id)?;
                let job = self.exact_job(slot.job)?;
                if Winner::from_slot(&job, &slot).map_err(err)? != *w {
                    return Err(err("invalid selected Stage content"));
                }
            }
            Cell::Parts(id, index, tags) => {
                let s = self.exact_owner(*id)?;
                let size = s.count.saturating_sub(index * PART_PAGE).min(PART_PAGE);
                if size == 0 || tags.len() != usize::from(size) {
                    return Err(err("invalid exact Stage part count"));
                }
                if *index > 0 {
                    self.source(x::parts(g, *id, index - 1).map_err(err)?)?;
                }
            }
        }
        Ok(())
    }
}
