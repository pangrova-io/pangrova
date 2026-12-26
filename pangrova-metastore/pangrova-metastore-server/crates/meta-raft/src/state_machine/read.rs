//! Actual strongly consistent typed reads, shared by the real group owner.
//! No cached watch, detached source or public generic KV path.
mod diagnostics;
pub use diagnostics::{install_read_diagnostics, ReadDiagnostic};

use super::{
    apply_core::{Inner, Selected},
    read_deadline::{DeadlineFailure, ReadDeadline},
};
use crate::codec::log_from_library;
use crate::ActualRaft;
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute},
    state_model,
    storage_model::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use openraft::{
    errors::{LinearizableReadError, RaftError},
    ReadPolicy,
};
use std::{io, sync::Arc, time::Duration};

pub trait TrustedReadClock: Send + Sync + 'static {
    fn now(&self) -> io::Result<InstantValue>;
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadFailure {
    PermissionDenied,
    StaleRoute,
    DeadlineExceeded,
    NoQuorum,
    Unavailable,
}
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
pub(super) fn checked_clock(clock: &dyn TrustedReadClock) -> Result<InstantValue, ReadFailure> {
    let now = clock.now().map_err(|_| ReadFailure::Unavailable)?;
    if now.validate().is_err() || now.nano % 1000 != 0 {
        return Err(ReadFailure::Unavailable);
    }
    Ok(now)
}
pub(super) fn checked_at(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: Option<InstantValue>,
) -> Result<InstantValue, ReadFailure> {
    let wall = checked_clock(clock)?;
    match deadline.check(wall, observed) {
        Ok(()) => Ok(wall),
        Err(DeadlineFailure::Exceeded) => Err(ReadFailure::DeadlineExceeded),
        Err(DeadlineFailure::ClockRegressed) => Err(ReadFailure::Unavailable),
    }
}
pub(super) fn deadline_check(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: Option<InstantValue>,
) -> Result<(), ReadFailure> {
    checked_at(deadline, clock, observed).map(|_| ())
}
/// A read can finish after the last ReadIndex observation. Check both
/// bounds at one trusted instant before releasing an authorized result,
/// including after the service waits for a local store lock.
pub fn check_publication(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: InstantValue,
    expires: InstantValue,
) -> Result<(), ReadFailure> {
    if checked_at(deadline, clock, Some(observed))? >= expires {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok(())
}
pub(super) struct PinnedResult<T> {
    pub(super) value: T,
    pub(super) applied: PersistedLogId,
    pub(super) observed: InstantValue,
}
/// Generic only within the state owner; no remote arbitrary read API.
/// Each domain supplies a fixed typed lookup on the same pinned view.
pub(super) async fn with_verified_view<T, F>(
    raft: &ActualRaft,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    f: F,
) -> Result<PinnedResult<T>, ReadFailure>
where
    T: Send + 'static,
    F: FnOnce(
            &Inner,
            &ReadView<'_>,
            &Selected,
            &[u8],
            &[u8],
            PersistedLogId,
            InstantValue,
        ) -> io::Result<Result<T, ReadFailure>>
        + Send
        + 'static,
{
    let check = |observed, barrier| {
        deadline_check(deadline, clock.as_ref(), observed).inspect_err(|failure| {
            if *failure == ReadFailure::Unavailable {
                diagnostics::CLOCK.report(raft, barrier, None);
            }
        })
    };
    check(None, None)?;
    let cap = deadline.end;
    let bound = cap.saturating_duration_since(tokio::time::Instant::now());
    let option = openraft::LinearizerOption::from(ReadPolicy::ReadIndex)
        .with_wait_timeout(bound.min(Duration::from_secs(2)));
    let barrier = match tokio::time::timeout_at(cap, raft.ensure_linearizable(option)).await {
        Ok(Ok(value)) => log_from_library(value.log_id()),
        Ok(Err(error)) => {
            let (stage, failure) = match error {
                RaftError::APIError(LinearizableReadError::QuorumNotEnough(_)) => {
                    (&diagnostics::NO_QUORUM, ReadFailure::NoQuorum)
                }
                RaftError::APIError(LinearizableReadError::ForwardToLeader(_)) => {
                    (&diagnostics::FORWARD, ReadFailure::Unavailable)
                }
                RaftError::Fatal(_) => (&diagnostics::FATAL, ReadFailure::Unavailable),
            };
            let deadline_result = check(None, None);
            stage.report(raft, None, None);
            deadline_result?;
            return Err(failure);
        }
        Err(_) => {
            diagnostics::BARRIER_TIMEOUT.report(raft, None, None);
            return Err(ReadFailure::DeadlineExceeded);
        }
    };
    check(None, Some(barrier))?;
    let view_clock = clock.clone();
    let view = raft.with_state_machine(move |sm| {
        Box::pin(async move {
            let core = sm.current_read_core();
            let (cluster, group) = sm.current_group_identity();
            core.run(move |inner| {
                inner.db.check_healthy().map_err(err)?;
                let view = inner.db.read_view().map_err(err)?;
                let selected = inner.selected(&view)?;
                let Some(applied) = selected.applied.0.as_ref().map(log_from_library) else {
                    return Ok(Err((
                        ReadFailure::Unavailable,
                        &diagnostics::NO_APPLIED,
                        None,
                    )));
                };
                if applied.term != barrier.term
                    || applied.node_id != barrier.node_id
                    || applied.index < barrier.index
                    || applied.index == 0
                {
                    return Ok(Err((
                        ReadFailure::Unavailable,
                        &diagnostics::MISMATCH,
                        Some(applied),
                    )));
                }
                let observed = match checked_clock(view_clock.as_ref()) {
                    Ok(observed) => observed,
                    Err(error) => return Ok(Err((error, &diagnostics::CLOCK, Some(applied)))),
                };
                if let Err(error) = deadline_check(deadline, view_clock.as_ref(), Some(observed)) {
                    return Ok(Err((error, &diagnostics::CLOCK, Some(applied))));
                }
                let value = f(inner, &view, &selected, &cluster, &group, applied, observed)?;
                inner.db.check_healthy().map_err(err)?;
                Ok(value
                    .map(|value| PinnedResult {
                        value,
                        applied,
                        observed,
                    })
                    .map_err(|error| (error, &diagnostics::DOMAIN, Some(applied))))
            })
            .await
        })
    });
    // Report after releasing the physical state gate. Neither storage errors
    // nor application payloads are forwarded to the process diagnostics.
    let observation = match tokio::time::timeout_at(cap, view).await {
        Ok(Ok(Ok(Ok(value)))) => value,
        Ok(Ok(Ok(Err((error, stage, applied))))) => {
            if error == ReadFailure::Unavailable {
                stage.report(raft, Some(barrier), applied);
            }
            return Err(error);
        }
        Ok(Ok(Err(_))) => {
            diagnostics::VIEW_ERROR.report(raft, Some(barrier), None);
            return Err(ReadFailure::Unavailable);
        }
        Ok(Err(_)) => {
            diagnostics::VIEW_STOPPED.report(raft, Some(barrier), None);
            return Err(ReadFailure::Unavailable);
        }
        Err(_) => {
            diagnostics::VIEW_TIMEOUT.report(raft, Some(barrier), None);
            return Err(ReadFailure::DeadlineExceeded);
        }
    };
    check(Some(observation.observed), Some(barrier))?;
    Ok(observation)
}
pub(super) fn exact_scope(
    inner: &Inner,
    view: &ReadView<'_>,
    selected: &Selected,
    cluster: &[u8],
    group: &[u8],
    applied: PersistedLogId,
    observed: InstantValue,
    expected: &MetaScopeRoute,
) -> io::Result<Result<(), ReadFailure>> {
    if expected.cluster_incarnation != cluster || expected.group_id != group {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let scope = &expected.scope_id;
    let Some(route) = view
        .read(
            Family::State,
            &state_model::route_key(selected.generation, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return Ok(Err(ReadFailure::StaleRoute));
    };
    let (rev, binding, _activation) = state_model::decode_route(&route).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if rev > applied.index {
        return inner.corrupt("read route beyond exact applied boundary");
    }
    if &binding != expected {
        return Ok(Err(ReadFailure::StaleRoute));
    }
    let Some(clock) = view
        .read(
            Family::State,
            &state_model::clock_key(selected.generation, scope).map_err(err)?,
        )
        .map_err(err)?
    else {
        return inner.corrupt("read scope missing committed clock");
    };
    let (rev, floor) = state_model::decode_clock(&clock).map_err(|e| {
        inner.db.quarantine();
        err(e)
    })?;
    if rev > applied.index {
        return inner.corrupt("read scope clock exceeds applied");
    }
    if observed < floor {
        return Ok(Err(ReadFailure::Unavailable));
    }
    Ok(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Clock(InstantValue);
    impl TrustedReadClock for Clock {
        fn now(&self) -> io::Result<InstantValue> {
            Ok(self.0)
        }
    }

    #[test]
    fn publication_is_fenced_by_the_latest_authorization_sample() {
        let instant = |us| InstantValue {
            epoch_second: 42,
            nano: us * 1_000u32,
        };
        let deadline = ReadDeadline::start(instant(1), instant(999_999)).unwrap();
        let checked = instant(300);
        let expiry = instant(400);
        assert_eq!(
            check_publication(deadline, &Clock(checked), checked, expiry),
            Ok(())
        );
        assert_eq!(
            deadline_check(deadline, &Clock(instant(299)), Some(checked)),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(
            check_publication(deadline, &Clock(expiry), checked, expiry),
            Err(ReadFailure::PermissionDenied)
        );
    }
}
