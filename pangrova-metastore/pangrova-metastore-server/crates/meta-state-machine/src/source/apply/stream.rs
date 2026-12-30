// SPDX-License-Identifier: Apache-2.0
//! Only COMMIT publishes a verified definition. A conflicting statement never overwrites a head.
use super::*;
use crate::source::stream::{all, authorize, head, pending};
use meta_protocol::{
    object::transfer::{OriginalAction, OriginalTransferCuts},
    source::{
        input::FrameTransferPhase,
        stream::{head_key, pending_key, Action, Cell, Head, Intent, Outcome, Pending, MAX_ROWS},
    },
};
fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
fn capacity() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Capacity)
}

fn require_preimage(current: Option<&Head>, intent: &Intent) -> Result<(), PlanError> {
    let r = &intent.request;
    let prior = current.map(|old| (&old.identity, old.epoch));
    if accepts(
        prior,
        &r.identity,
        r.epoch,
        matches!(intent.action, Action::Define(..)),
    ) {
        Ok(())
    } else {
        Err(conflict())
    }
}

fn accepts(
    prior: Option<(&meta_protocol::source::stream::Identity, u64)>,
    candidate: &meta_protocol::source::stream::Identity,
    epoch: u64,
    defining: bool,
) -> bool {
    match prior {
        None => defining && epoch == 0,
        Some((id, old)) => id == candidate && old.checked_add(1) == Some(epoch),
    }
}
impl Transition<'_> {
    pub(super) fn stream_mutation(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let now = cmd.observed_at;
        let r = &intent.request;
        let query = &r.owner.execution_id;
        if authorize(
            selected,
            intent,
            &cmd.route,
            now,
            self.scope_policy,
            self.provider,
        )?
        .is_none()
        {
            return Err(PlanError::Denied);
        }
        if let Some(replayed) = self.admit_ddl(selected)? {
            return Ok(replayed);
        }
        let identity = &r.identity;
        let tenant = &identity.subject.tenant;
        let revision = self.applied.index;
        let g = selected.generation;
        let write = |cell: Cell| -> Result<Change, PlanError> {
            let key = cell.key(g).map_err(err)?;
            let raw = SourceCell::Stream(Box::new(cell))
                .encode(revision)
                .map_err(|_| capacity())?;
            Ok(Change::Put(key, raw))
        };
        let retire = |selected: &mut Selected<'_, '_>, old: Head| -> Result<Change, PlanError> {
            let retired = Cell::Retired(old);
            let key = retired.key(g).map_err(err)?;
            // Pin absence in the very same read view as the replaced head.
            if selected.source(key)?.is_some() {
                return Err(conflict());
            }
            write(retired)
        };
        let mut changes = Vec::new();
        let mut start = None;
        let mut entered_now = false;
        let current = if intent.custody_only() {
            None
        } else {
            let prior = head(selected, tenant, &identity.name)?;
            require_preimage(prior.as_ref(), intent)?;
            if prior.as_ref().is_some_and(|h| h.updated > now) {
                return Err(conflict());
            }
            prior
        };
        // The running index shares the exact head CAS and the durable receipt.
        let running = current.as_ref().is_some_and(|h| !h.suspended);
        let next_running = match &intent.action {
            Action::Define(_, OriginalAction::Commit(_)) => current.is_none() || running,
            Action::Resume => true,
            Action::Suspend | Action::Drop => false,
            _ => running,
        };
        if running != next_running {
            let index = Cell::Running(identity.clone());
            let key = index.key(g).map_err(err)?;
            match (selected.source(key.clone())?, next_running) {
                (None, true) => changes.push(write(index)?),
                (Some(SourceCell::Stream(cell)), false) if *cell == index => {
                    changes.push(Change::Delete(key))
                }
                _ => return Err(conflict()),
            }
        }
        match &intent.action {
            Action::Define(draft, action) => {
                let slot = pending(selected, query)?;
                let exact = |slot: Option<Box<Pending>>| {
                    slot.filter(|s| s.request == *r && s.draft == **draft)
                        .ok_or_else(conflict)
                };
                match action {
                    OriginalAction::Reserve => {
                        if slot.is_some() {
                            return Err(conflict());
                        }
                        if current.is_none()
                            && all(selected, tenant)?.ok_or_else(capacity)?.len() >= MAX_ROWS
                        {
                            return Err(capacity());
                        }
                        changes.push(write(Cell::Pending(Box::new(Pending {
                            request: r.clone(),
                            draft: (**draft).clone(),
                            reserved: self.applied,
                            phase: FrameTransferPhase::Reserved,
                            cuts: OriginalTransferCuts::reserved(),
                        })))?);
                    }
                    OriginalAction::Commit(proof) => {
                        let slot = exact(slot)?;
                        let FrameTransferPhase::Verified {
                            start_sha256,
                            revision: original,
                        } = slot.phase
                        else {
                            return Err(conflict());
                        };
                        if proof.start_sha256 != start_sha256 || proof.revision != original {
                            return Err(conflict());
                        }
                        if current.is_none()
                            && all(selected, tenant)?.ok_or_else(capacity)?.len() >= MAX_ROWS
                        {
                            return Err(capacity());
                        }
                        let row = Head {
                            identity: identity.clone(),
                            epoch: r.epoch,
                            suspended: current.as_ref().is_some_and(|h| h.suspended),
                            created: current.as_ref().map_or(now, |h| h.created),
                            updated: now,
                            original,
                            reserved: slot.reserved,
                            cuts: slot.cuts,
                        };
                        if let Some(old) = current {
                            changes.push(retire(selected, old)?)
                        }
                        changes.push(write(Cell::Head(row))?);
                        changes.push(Change::Delete(pending_key(g, query).map_err(err)?));
                        start = Some(start_sha256);
                    }
                    _ => {
                        let mut slot = exact(slot)?;
                        slot.advance(action, cmd.intent_sha256, self.applied)
                            .map_err(|_| conflict())?;
                        start = Some(action.proof().map_or(cmd.intent_sha256, |p| p.start_sha256));
                        entered_now = matches!(action, OriginalAction::Start);
                        changes.push(write(Cell::Pending(slot))?);
                    }
                }
            }
            Action::SetTargetLag(_) | Action::DropCascade => return Err(PlanError::Denied),
            Action::Drop => {
                changes.push(retire(selected, current.ok_or_else(conflict)?)?);
                changes.push(Change::Delete(
                    head_key(g, tenant, &identity.name).map_err(err)?,
                ));
            }
            Action::Suspend | Action::Resume => {
                let mut row = current.ok_or_else(conflict)?;
                let suspend = matches!(intent.action, Action::Suspend);
                if row.suspended == suspend {
                    return Err(conflict());
                }
                row.suspended = suspend;
                row.updated = now;
                row.epoch = r.epoch;
                changes.push(write(Cell::Head(row))?);
            }
        }
        if selected.exhausted {
            return Err(capacity());
        }
        Ok(Mutation {
            changes,
            entered_now,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::Stream(Outcome {
                    action: intent.number(),
                    checkpoint: identity.checkpoint,
                    epoch: r.epoch,
                    start,
                }),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::accepts;
    use meta_protocol::source::{acl::TableIdentity, session::SqlOwner, stream::Identity};

    #[test]
    fn stale_epoch_and_recreated_stream_never_select_an_old_incarnation() {
        let original = Identity {
            subject: SqlOwner {
                tenant: "a".into(),
                principal: "owner".into(),
            },
            table: TableIdentity {
                tenant: "a".into(),
                catalog: "lake".into(),
                schema: "sales".into(),
                table: "orders".into(),
            },
            name: "capture".into(),
            checkpoint: [1; 16],
        };
        assert!(accepts(None, &original, 0, true));
        assert!(!accepts(None, &original, 0, false));
        let old = Some((&original, 0));
        assert!(!accepts(old, &original, 0, true));
        assert!(accepts(old, &original, 1, false));
        assert!(!accepts(old, &original, 2, false));
        let recreated = Identity {
            checkpoint: [2; 16],
            ..original.clone()
        };
        assert!(!accepts(Some((&recreated, 0)), &original, 1, true));
        let mut unauthorized = original.clone();
        unauthorized.subject.principal = "another".into();
        assert!(!accepts(old, &unauthorized, 1, false));
    }
}
