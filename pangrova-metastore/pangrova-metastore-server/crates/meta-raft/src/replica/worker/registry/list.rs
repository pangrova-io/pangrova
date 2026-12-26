//! Fixed-revision List cursor. Its blocking owner retains the physical
//! view and its permit only while a continuation can still be delivered.
use super::{map_read, now, WorkerListRequest, WorkerListSession, WorkerRegistryPage};
use crate::replica::{
    read::checked_clock,
    worker::view::{WorkerListLimits, WorkerPage, WorkerReadRevision},
};
use crate::{
    replica::{
        authority::selection::{
            authorize_live as authorize, exact_membership, short_deadline_until,
        },
        read::deadline::ReadDeadline,
        read::{exact_scope, with_verified_view, ReadFailure, TrustedReadClock},
        worker::view::WorkerReadSession,
        ReadPublication,
    },
    ActualRaft,
};
use meta_protocol::worker::WORKER_REGISTRY_SCOPE;
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::GroupDescriptor,
    state::APPLIED_MEMBERSHIP_KEY,
    storage::{MembershipLimits, PersistedLogId, PersistedStoredMembership},
    watch::WatchCursor,
};
use meta_storage::{Family, GroupDb};
use std::sync::mpsc;
use std::sync::Arc;
use tokio::sync::{oneshot, OwnedSemaphorePermit};

// The pinned reader returns data only. It cannot authorize publication.
struct PinnedPage {
    latest: InstantValue,
    page: WorkerPage,
    completed_watch: Option<WatchCursor>,
}
pub(super) struct WorkerListJob {
    verified_at: InstantValue,
    reply: oneshot::Sender<Result<PinnedPage, ReadFailure>>,
}
struct ListSeed {
    db: GroupDb,
    descriptor: GroupDescriptor,
    membership_limits: MembershipLimits,
    minimum: PersistedLogId,
    activation: u64,
    route: MetaScopeRoute,
    observed: InstantValue,
}
fn run_list(
    seed: ListSeed,
    limits: WorkerListLimits,
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    receive: mpsc::Receiver<WorkerListJob>,
    opened: oneshot::Sender<Result<(WorkerReadRevision, InstantValue), ReadFailure>>,
    _permit: OwnedSemaphorePermit,
) {
    let mut opened = Some(opened);
    let mut run = || -> Result<(), ReadFailure> {
        seed.db
            .check_healthy()
            .map_err(|_| ReadFailure::Unavailable)?;
        let view = seed.db.read_view().map_err(|_| ReadFailure::Unavailable)?;
        let membership = view
            .read(Family::HardState, APPLIED_MEMBERSHIP_KEY)
            .map_err(|_| ReadFailure::Unavailable)?
            .ok_or(ReadFailure::Unavailable)?;
        let membership = PersistedStoredMembership::decode(&membership, seed.membership_limits)
            .map_err(|_| {
                seed.db.quarantine();
                ReadFailure::Unavailable
            })?;
        let observed = checked_clock(clock.as_ref())?;
        if observed < seed.observed {
            return Err(ReadFailure::Unavailable);
        }
        let mut latest = observed;
        let mut trusted = || now(clock.as_ref(), &mut latest);
        let session = WorkerReadSession::open_after_shared_read_index(
            &view,
            &seed.route,
            seed.activation,
            seed.minimum,
            observed,
            deadline,
            &mut trusted,
        )
        .map_err(|e| map_read(&seed.db, e))?;
        if seed
            .descriptor
            .require_current_membership(&membership, session.revision().applied)
            .is_err()
        {
            return Err(ReadFailure::StaleRoute);
        }
        let mut cursor = session
            .list(limits, &mut trusted)
            .map_err(|e| map_read(&seed.db, e))?;
        if opened
            .take()
            .ok_or(ReadFailure::Unavailable)?
            .send(Ok((session.revision().clone(), latest)))
            .is_err()
        {
            return Ok(());
        }
        loop {
            let remaining = deadline
                .end
                .saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let job = match receive.recv_timeout(remaining) {
                Ok(j) => j,
                Err(_) => break,
            };
            let mut latest = job.verified_at;
            let mut trusted = || now(clock.as_ref(), &mut latest);
            let page = match cursor.next_page(&mut trusted) {
                Ok(p) => p,
                Err(e) => {
                    let _ = job.reply.send(Err(map_read(&seed.db, e)));
                    break;
                }
            };
            let has_more = page.has_more;
            let completed_watch = if has_more {
                None
            } else {
                match cursor.completed_watch_cursor(&mut trusted) {
                    Ok(v) => Some(v),
                    Err(e) => {
                        let _ = job.reply.send(Err(map_read(&seed.db, e)));
                        break;
                    }
                }
            };
            if seed.db.check_healthy().is_err() {
                let _ = job.reply.send(Err(ReadFailure::Unavailable));
                break;
            }
            if job
                .reply
                .send(Ok(PinnedPage {
                    page,
                    completed_watch,
                    latest,
                }))
                .is_err()
                || !has_more
            {
                break;
            }
        }
        Ok(())
    };
    // Failure before open drops the sender, making the actual caller fail
    // closed. Failure after open drops the cursor/read pin with no extra page.
    if let Err(e) = run() {
        if let Some(sender) = opened.take() {
            let _ = sender.send(Err(e));
        }
    }
}
pub(crate) async fn open_worker_list(
    root: &ActualRaft,
    coordinator: &ActualRaft,
    worker: &ActualRaft,
    request: WorkerListRequest,
    certificate: [u8; 32],
    deadline: ReadDeadline,
    clock: Arc<dyn TrustedReadClock>,
    permit: OwnedSemaphorePermit,
) -> Result<WorkerListSession, ReadFailure> {
    if request.route.scope_id != WORKER_REGISTRY_SCOPE {
        return Err(ReadFailure::StaleRoute);
    }
    let before = authorize(
        root,
        coordinator,
        request.route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    let deadline = short_deadline_until(deadline, before.authority_expires_at(), clock.as_ref())?;
    let lookup = before.clone();
    let limits = request.limits;
    let seed = with_verified_view(
        worker,
        deadline,
        clock.clone(),
        move |inner, view, selected, cluster, group, applied, observed| {
            if observed < lookup.observed {
                return Ok(Err(ReadFailure::Unavailable));
            }
            if let Err(e) =
                exact_membership(selected, &lookup.cut.target_group, cluster, group, applied)
            {
                return Ok(Err(e));
            }
            let activation = match exact_scope(
                inner,
                view,
                selected,
                cluster,
                group,
                applied,
                observed,
                &request.route,
            )? {
                Ok(activation) => activation,
                Err(error) => return Ok(Err(error)),
            };
            if request
                .minimum
                .is_some_and(|min| !min.at_or_before(applied))
            {
                return Ok(Err(ReadFailure::Unavailable));
            }
            Ok(Ok(ListSeed {
                db: inner.db.clone(),
                descriptor: lookup.cut.target_group,
                membership_limits: inner.entry_limits.membership,
                minimum: applied,
                activation,
                route: request.route,
                observed,
            }))
        },
    )
    .await?;
    let (sender, receiver) = mpsc::sync_channel(1);
    let (opened, ready) = oneshot::channel();
    let worker_clock = clock.clone();
    let _task = tokio::task::spawn_blocking(move || {
        run_list(
            seed.value,
            limits,
            deadline,
            worker_clock,
            receiver,
            opened,
            permit,
        )
    });
    let (revision, opened_at) = match tokio::time::timeout_at(deadline.end, ready).await {
        Ok(Ok(Ok(v))) => v,
        Ok(Ok(Err(e))) => return Err(e),
        Ok(Err(_)) => return Err(ReadFailure::Unavailable),
        Err(_) => return Err(ReadFailure::DeadlineExceeded),
    };
    let latest = ReadPublication::new(deadline, opened_at, deadline.absolute_deadline())
        .checked_at(clock.as_ref())?;
    Ok(WorkerListSession {
        sender: Some(sender),
        before,
        deadline,
        revision,
        latest,
    })
}
async fn verify_list_owner(
    worker: &ActualRaft,
    session: &WorkerListSession,
    clock: Arc<dyn TrustedReadClock>,
    minimum: InstantValue,
) -> Result<InstantValue, ReadFailure> {
    let cut = session.revision.clone();
    let descriptor = session.before.cut.target_group.clone();
    let result = with_verified_view(
        worker,
        session.deadline,
        clock,
        move |inner, view, selected, cluster, group, applied, observed| {
            if let Err(e) = exact_membership(selected, &descriptor, cluster, group, applied) {
                return Ok(Err(e));
            }
            let activation = match exact_scope(
                inner, view, selected, cluster, group, applied, observed, &cut.route,
            )? {
                Ok(activation) => activation,
                Err(error) => return Ok(Err(error)),
            };
            if selected.generation != cut.generation
                || applied.term != cut.applied.term
                || applied.node_id != cut.applied.node_id
                || applied.index < cut.applied.index
            {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            if activation != cut.activation_version {
                return Ok(Err(ReadFailure::StaleRoute));
            }
            Ok(Ok(()))
        },
    )
    .await?;
    if result.observed < minimum {
        return Err(ReadFailure::Unavailable);
    }
    Ok(result.observed)
}
pub(crate) async fn next_worker_list(
    root: &ActualRaft,
    coordinator: &ActualRaft,
    worker: &ActualRaft,
    certificate: [u8; 32],
    session: &mut WorkerListSession,
    clock: Arc<dyn TrustedReadClock>,
) -> Result<WorkerRegistryPage, ReadFailure> {
    if session.before.certificate != certificate {
        return Err(ReadFailure::StaleRoute);
    }
    // Move the sole sender into this future *before* the first await.
    // Cancellation and every error close the pin, even if the cursor
    // already advanced. Only a fully verified nonterminal page restores it.
    let sender = session.sender.take().ok_or(ReadFailure::StaleRoute)?;
    let deadline = session.deadline;
    let route = &session.before.cut.target;
    let first = authorize(
        root,
        coordinator,
        route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    if first.observed < session.latest {
        return Err(ReadFailure::Unavailable);
    }
    if !session.before.unchanged_at(&first, session.latest) {
        return Err(ReadFailure::StaleRoute);
    }
    let verified_at = verify_list_owner(worker, session, clock.clone(), first.observed).await?;
    let (reply, rx) = oneshot::channel();
    sender
        .try_send(WorkerListJob { verified_at, reply })
        .map_err(|_| ReadFailure::StaleRoute)?;
    let result = tokio::time::timeout_at(deadline.end, rx)
        .await
        .map_err(|_| ReadFailure::DeadlineExceeded)?
        .map_err(|_| ReadFailure::Unavailable)??;
    let after = authorize(
        root,
        coordinator,
        route.clone(),
        certificate,
        deadline,
        clock.clone(),
    )
    .await?;
    if after.observed < result.latest {
        return Err(ReadFailure::Unavailable);
    }
    if !first.unchanged_at(&after, result.latest) {
        return Err(ReadFailure::StaleRoute);
    }
    let verified_at = verify_list_owner(worker, session, clock.clone(), after.observed).await?;
    let publication = ReadPublication::new(deadline, verified_at, deadline.absolute_deadline());
    session.latest = publication.checked_at(clock.as_ref())?;
    if result.page.has_more {
        session.before = after;
        session.sender = Some(sender);
    }
    Ok(WorkerRegistryPage {
        page: result.page,
        completed_watch: result.completed_watch,
        publication,
    })
}
