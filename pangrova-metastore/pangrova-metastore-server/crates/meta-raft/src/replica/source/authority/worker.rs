//! Single pinned root read for one originally admitted Worker task; the fixed
//! source and execution routes are selected here, never generic caller lookup.
mod approval;
use super::*;
use crate::replica::ReadPublication;
pub use approval::SignedReadTaskApproval;
use meta_state_machine::source::{SelectedWorkerExecutionProof, WorkerExecutionProofIntent};
#[derive(Clone, Debug)]
pub struct WorkerExecutionAuthorityObservation {
    pub root: MetaScopeRoute,
    pub worker_registry: MetaScopeRoute,
    pub source: MetaScopeRoute,
    pub applied: PersistedLogId,
    pub observed: InstantValue,
    pub expires_at: InstantValue,
    pub selected: SelectedWorkerExecutionProof,
    pub publication: ReadPublication,
}
pub(crate) async fn read_worker_execution_authority(
    root: &ActualRaft,
    root_route: MetaScopeRoute,
    registry: MetaScopeRoute,
    intent: WorkerExecutionProofIntent,
    approval: Option<SignedReadTaskApproval>,
    compaction_seal_only: bool,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerExecutionAuthorityObservation, ReadFailure> {
    let initial = clock.now().map_err(|_| ReadFailure::Unavailable)?;
    let clock = crate::replica::OperationClock::new(clock, deadline, initial)
        .map_err(|_| ReadFailure::Unavailable)?;
    let cut = with_verified_view(
        root,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if root_route.scope_id != ROOT_DIRECTORY_SCOPE
                || registry.scope_id != meta_protocol::worker::WORKER_REGISTRY_SCOPE
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let EnrolledActor {
                target: source,
                transport: actor,
                execution,
                ..
            } = match select_enrolled_actor(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                ActorTarget::WorkerExecution,
                &RootActorRole::Worker,
                certificate,
                None,
            )? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            };
            let execution =
                execution.ok_or_else(|| err("missing selected Worker execution route"))?;
            if actor.root_route != root_route || actor.registry_route != registry {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            let (_, floor) =
                match crate::replica::authority::selection::require_live_ordinary_floor(
                    inner, view, observed,
                )? {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
            let membership = crate::codec::stored_from_library(&selected.applied.1);
            let provider = inner.crypto_provider()?;
            if compaction_seal_only && approval.is_some() {
                return Ok(Err(ReadFailure::PermissionDenied));
            }
            let proof = match approval {
                Some(signed) => {
                    // Entry into this domain is explicit. A failed signature or a
                    // rejected approval cannot fall through to INSERT authorization.
                    let Some(approved) = signed.verify(&intent, provider) else {
                        return Ok(Err(ReadFailure::PermissionDenied));
                    };
                    meta_state_machine::source::read_accepted_task_authority(
                        view,
                        selected.generation,
                        applied,
                        &source,
                        &execution,
                        &intent,
                        &approved,
                        &actor,
                        observed,
                        membership,
                        inner.apply_limits,
                        provider,
                    )?
                }
                None => meta_state_machine::source::read_worker_execution_authority(
                    view,
                    selected.generation,
                    applied,
                    &source,
                    &execution,
                    &intent,
                    compaction_seal_only,
                    &actor,
                    observed,
                    membership,
                    inner.apply_limits,
                    provider,
                )?,
            };
            let Some(v) = proof else {
                return Ok(Err(ReadFailure::PermissionDenied));
            };
            let expires_at = deadline
                .absolute
                .min(v.expires_at)
                .min(floor)
                .min(state::plus_millis(deadline.start_wall, 5000).map_err(err)?);
            if expires_at <= observed {
                return Ok(Err(ReadFailure::DeadlineExceeded));
            }
            Ok(Ok((root_route, registry, source, v, expires_at)))
        },
    )
    .await?;
    let (root, worker_registry, source, selected, expires_at) = cut.value;
    let publication = worker_publication(deadline, clock.as_ref(), cut.observed, expires_at)?;
    Ok(WorkerExecutionAuthorityObservation {
        root,
        worker_registry,
        source,
        applied: cut.applied,
        observed: cut.observed,
        expires_at,
        selected,
        publication,
    })
}

/// Keep the original observed_at on the wire. Delivery must also cover the
/// last cumulative sample and the earlier of all selected authority limits.
fn worker_publication(
    deadline: ReadDeadline,
    clock: &dyn TrustedReadClock,
    observed: InstantValue,
    expires_at: InstantValue,
) -> Result<ReadPublication, ReadFailure> {
    let final_wall = clock.now().map_err(|_| ReadFailure::Unavailable)?;
    if final_wall < observed || final_wall >= expires_at {
        return Err(ReadFailure::DeadlineExceeded);
    }
    let narrowed = deadline
        .shorten_to(final_wall, expires_at)
        .map_err(|failure| {
            use crate::replica::read::deadline::DeadlineFailure;
            match failure {
                DeadlineFailure::Exceeded => ReadFailure::DeadlineExceeded,
                DeadlineFailure::ClockRegressed => ReadFailure::Unavailable,
            }
        })?;
    let latest = ReadPublication::new(narrowed, final_wall, expires_at).checked_at(clock)?;
    Ok(ReadPublication::new(narrowed, latest, expires_at))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Samples(Mutex<std::vec::IntoIter<InstantValue>>);
    impl Samples {
        fn at(seconds: &[i64]) -> Self {
            let samples: Vec<_> = seconds.iter().copied().map(time).collect();
            Self(Mutex::new(samples.into_iter()))
        }
    }
    impl TrustedReadClock for Samples {
        fn now(&self) -> io::Result<InstantValue> {
            self.0
                .lock()
                .unwrap()
                .next()
                .ok_or_else(|| err("no trusted sample"))
        }
    }

    fn time(second: i64) -> InstantValue {
        InstantValue {
            epoch_second: second,
            nano: 0,
        }
    }

    #[test]
    fn worker_delivery_keeps_the_final_cumulative_sample_and_the_earliest_limit() {
        let deadline = ReadDeadline::start(time(10), time(15)).unwrap();
        let source = Arc::new(Samples::at(&[10, 11, 12]));
        let cumulative = crate::replica::OperationClock::new(source, deadline, time(10)).unwrap();
        let publication =
            worker_publication(deadline, cumulative.as_ref(), time(10), time(14)).unwrap();
        // At handoff the wire still reports 10, but the owner has checked 12.
        assert_eq!(
            publication.check(&Samples::at(&[11])),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(publication.check(&Samples::at(&[12])), Ok(()));
        assert_eq!(publication.check(&Samples::at(&[13])), Ok(()));
        assert_eq!(
            publication.check(&Samples::at(&[14])),
            Err(ReadFailure::DeadlineExceeded)
        );
        assert_eq!(
            publication.check(&Samples::at(&[15])),
            Err(ReadFailure::DeadlineExceeded)
        );
        assert_eq!(
            publication.check(&Samples::at(&[])),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(
            worker_publication(deadline, &Samples::at(&[11, 14]), time(10), time(14)).unwrap_err(),
            ReadFailure::DeadlineExceeded
        );
    }
}
