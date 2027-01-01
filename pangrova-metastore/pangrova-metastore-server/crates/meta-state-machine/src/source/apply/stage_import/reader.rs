// SPDX-License-Identifier: Apache-2.0
//! Independent FILE control channel. It never installs SQL output or a query TaskWindow.
use super::*;
use import::{
    exact as x,
    reader::{Action, Audit, Command, Phase},
};
use rustls::crypto::CryptoProvider;

fn millis(now: InstantValue) -> i128 {
    i128::from(now.epoch_second) * 1000 + i128::from(now.nano / 1_000_000)
}

pub(super) fn authorize(
    s: &mut Selected<'_, '_>,
    q: &Command,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    Ok(plan(s, q, target, now, provider)?.map(|v| v.0))
}

fn plan(
    s: &mut Selected<'_, '_>,
    q: &Command,
    target: &MetaScopeRoute,
    now: InstantValue,
    provider: &CryptoProvider,
) -> io::Result<Option<(InstantValue, Audit, bool)>> {
    let g = s.generation;
    let Some(enrolled) = s.coordinator_owner_purpose(
        q.certificate,
        q.enrollment,
        &q.coordinator,
        &q.incarnation,
        target,
        now,
        if matches!(q.action, Action::Close | Action::StopBeforeGrant) {
            CoordinatorPurpose::ExistingExecutionRead
        } else {
            CoordinatorPurpose::NewQuery
        },
    )?
    else {
        return Ok(None);
    };
    let old = match s.source(x::audit(g, q.window.event).map_err(err)?)? {
        Some(SourceCell::StageExact(v)) => {
            let x::Cell::Audit(a) = *v else {
                return Err(err("wrong retained FILE issuance"));
            };
            if a.window != q.window {
                return Ok(None);
            }
            Some(*a)
        }
        None if !s.exhausted => None,
        _ => return Ok(None),
    };
    // A delivering Coordinator may prove it never returned a grant. A later Coordinator
    // can only relay the original mTLS Worker's close. Neither transition confers read rights.
    if matches!(q.action, Action::Close | Action::StopBeforeGrant) {
        let Some(mut a) = old else { return Ok(None) };
        let Some(exit) = exit_phase(&q.action, a.phase, original_owner(q, &a.pin)) else {
            return Ok(None);
        };
        let changed = a.phase != exit;
        a.phase = exit;
        return Ok(Some((enrolled, a, changed)));
    }
    let Some(worker) = current_worker(s, target, now, &q.window)? else {
        return Ok(None);
    };
    let (mut audit, changed) = match (&q.action, old) {
        (Action::Issue(original), None) => {
            let id = original.execution().map_err(err)?;
            let Some(SourceCell::StageExact(v)) = s.source(x::pin(g, id).map_err(err)?)? else {
                return Ok(None);
            };
            let x::Cell::Pin(pin) = *v else {
                return Ok(None);
            };
            if pin.read.is_some() || pin.selection.owner.execution_id != id {
                return Ok(None);
            }
            (
                Audit {
                    pin: *pin,
                    window: q.window.clone(),
                    original: (**original).clone(),
                    generation: worker.fence.generation,
                    token: worker.fence.token,
                    phase: Phase::Issued,
                },
                true,
            )
        }
        (Action::Issue(original), Some(a)) if a.original == **original => (a, false),
        (Action::Claim, Some(mut a)) if matches!(a.phase, Phase::Issued | Phase::Claimed) => {
            let changed = a.phase == Phase::Issued;
            a.phase = Phase::Claimed;
            (a, changed)
        }
        _ => return Ok(None),
    };
    let pin = &audit.pin;
    if !original_owner(q, pin) {
        return Ok(None);
    }
    let Some(held) = retained::select(s, &pin.selection, target, now, provider)? else {
        return Ok(None);
    };
    if held.changed || held.pin != *pin {
        return Ok(None);
    }
    if !live(&worker, now, &held, &audit) {
        return Ok(None);
    };
    audit.pin.read = Some(q.window.event);
    Ok(Some((
        enrolled.min(held.expiry).min(worker.expires_at),
        audit,
        changed,
    )))
}

// An unresolved CLAIM can commit on either side of the local pre-grant stop. If the
// stop commits first, its terminal phase prevents the late CLAIM from entering.
fn exit_phase(action: &Action, current: Phase, original_owner: bool) -> Option<Phase> {
    match (action, current) {
        (Action::Close, Phase::Claimed | Phase::Closed) => Some(Phase::Closed),
        (Action::StopBeforeGrant, Phase::Issued | Phase::Claimed | Phase::StoppedBeforeGrant)
            if original_owner =>
        {
            Some(Phase::StoppedBeforeGrant)
        }
        _ => None,
    }
}

fn original_owner(q: &Command, pin: &import::retained::Pin) -> bool {
    let o = &pin.selection.owner;
    o.owner_id == q.coordinator
        && o.owner_incarnation == q.incarnation
        && o.coordinator_certificate_sha256 == q.certificate
        && o.coordinator_enrollment_revision == q.enrollment
}

// Each reverse CHECK and the final result gate must see the same live Worker as CLAIM.
pub(super) fn current(
    s: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: InstantValue,
    held: &retained::Held,
) -> io::Result<bool> {
    let Some(event) = held.pin.read else {
        return Ok(true);
    };
    let Some(SourceCell::StageExact(v)) = s.source(x::audit(s.generation, event).map_err(err)?)?
    else {
        return Ok(false);
    };
    let x::Cell::Audit(audit) = *v else {
        return Err(err("wrong retained FILE audit"));
    };
    let Some(worker) = current_worker(s, target, now, &audit.window)? else {
        return Ok(false);
    };
    Ok(audit.pin == held.pin && live(&worker, now, held, &audit))
}

fn current_worker(
    s: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: InstantValue,
    window: &import::reader::Window,
) -> io::Result<Option<WorkerMember>> {
    let Some((registry, _)) = s.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(None);
    };
    let Some(worker) = s.registered_worker(&window.identity, now)? else {
        return Ok(None);
    };
    if registry.group_id != target.group_id
        || registry.cluster_incarnation != target.cluster_incarnation
        || worker.expires_at <= now
        || worker.lifecycle != registry::WorkerLifecycle::Ready
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(worker))
}

fn live(worker: &WorkerMember, now: InstantValue, held: &retained::Held, audit: &Audit) -> bool {
    let seal = &audit.original.seal;
    if worker.fence.generation != audit.generation
        || worker.fence.token != audit.token
        || !audit.original.eligible(&audit.window, &worker.registration)
        || seal
            .attempt
            .as_ref()
            .is_none_or(|a| a.control_epoch != held.control_epoch)
        || i128::from(seal.deadline_epoch_ms) > millis(held.anchor_expiry)
        || i128::from(seal.deadline_epoch_ms) <= millis(now)
        || i128::from(audit.original.timestamp) > millis(now)
    {
        return false;
    }
    audit.validate(&held.root).is_ok()
}

impl Transition<'_> {
    pub(super) fn stage_reader(
        &mut self,
        s: &mut Selected<'_, '_>,
        q: &Command,
        request: &import::Request,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let (_, audit, changed) =
            plan(s, q, &cmd.route, cmd.observed_at, self.provider)?.ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(s)? {
            return Ok(replay);
        }
        // Identical original receipt lookup is safe. A second operation cannot repeat an issue or claim.
        if !changed && !matches!(q.action, Action::Close | Action::StopBeforeGrant) {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
        }
        let applied_revision = self.applied.index;
        let mut cells = vec![];
        if matches!(q.action, Action::Issue(_)) {
            cells.push(SourceCell::StageExact(Box::new(x::Cell::Pin(Box::new(
                audit.pin.clone(),
            )))));
        }
        if changed {
            cells.push(SourceCell::StageExact(Box::new(x::Cell::Audit(Box::new(
                audit,
            )))));
        }
        let changes = if cells.is_empty() {
            vec![]
        } else {
            source_rows(s.generation, applied_revision, cells)?
        };
        Ok(Mutation {
            changes,
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::StageImport(request.digest().map_err(err)?),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_issuing_process_can_stop_on_either_side_of_an_uncertain_claim() {
        for phase in [Phase::Issued, Phase::Claimed, Phase::StoppedBeforeGrant] {
            assert_eq!(
                exit_phase(&Action::StopBeforeGrant, phase, true),
                Some(Phase::StoppedBeforeGrant)
            );
            assert_eq!(exit_phase(&Action::StopBeforeGrant, phase, false), None);
        }
        assert_eq!(exit_phase(&Action::StopBeforeGrant, Phase::Closed, true), None);
        assert_eq!(exit_phase(&Action::Close, Phase::Issued, true), None);
        assert_eq!(exit_phase(&Action::Close, Phase::StoppedBeforeGrant, false), None);
        assert_eq!(exit_phase(&Action::Close, Phase::Claimed, false), Some(Phase::Closed));
    }
}
