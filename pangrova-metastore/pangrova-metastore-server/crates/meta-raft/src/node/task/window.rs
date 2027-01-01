//! Sole TaskWindow user facade. Uses the same actual root proposal gate,
//! cold receipt admission and authenticated current Coordinator authority as
//! the execution owner domain; no generic KV or caller-chosen authority.
use crate::node::{execution::owner::ExecutionResult, RunningGroup};
use crate::replica::{
    execution::owner,
    read::deadline::ReadDeadline,
    task::window::{self, TaskWindowOperationStatus},
    ReadFailure, ReadPublication, TrustedReadClock,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    storage::PersistedLogId,
    task::window::{TaskWindowCommand, TaskWindowIntent, TaskWindowSnapshot},
};
use std::sync::Arc;

impl RunningGroup {
    pub async fn mutate_task_window(
        &self,
        route: MetaScopeRoute,
        intent: TaskWindowIntent,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> ExecutionResult<TypedResponse> {
        if intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest {
            return Err(ReadFailure::PermissionDenied);
        }
        let owner::PreparedExecution {
            enrollment_revision,
            mut observed,
            activation,
            evidence,
            mut publication,
            cold_actor,
        } = owner::prepare(
            &self.raft,
            &route,
            &intent.owner,
            certificate,
            true,
            deadline,
            clock.clone(),
        )
        .await?;
        let mut clock = clock;
        let evidence = if evidence.is_none() {
            use meta_protocol::{
                receipt::admission::ReceiptAdmissionIntent,
                receipt::archive::retention::AdmissionDecision, state::OperationReceipt,
            };
            let request = crate::replica::ReceiptAdmissionRequest {
                route: route.clone(),
                user_certificate: certificate,
                intent: Arc::new(ReceiptAdmissionIntent::TaskWindow {
                    intent: intent.clone(),
                    resolve: false,
                }),
            };
            let deadline =
                publication.continuation_until(clock.as_ref(), intent.absolute_deadline)?;
            let result = self
                .cold_receipt_admission(request, deadline, clock.clone(), &cold_actor, activation)
                .await?;
            let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
            publication = ReadPublication::new(bounded, latest, result.selected.expires_at);
            clock = accumulated;
            if let AdmissionDecision::ExactReplay(OperationReceipt::TaskWindow(receipt)) =
                result.decision
            {
                return Ok((TypedResponse::TaskWindow(receipt), publication, clock));
            }
            if !matches!(result.decision, AdmissionDecision::ProvenNewOperation) {
                return Err(ReadFailure::PermissionDenied);
            }
            observed = latest;
            result.evidence
        } else {
            evidence
        };
        let deadline = publication.proposal_deadline(intent.absolute_deadline)?;
        let command = TaskWindowCommand::from_intent(
            &intent,
            route,
            certificate,
            enrollment_revision,
            observed,
            activation,
            evidence,
        )
        .map_err(|_| ReadFailure::PermissionDenied)?;
        let reply = self
            .submit_root_control_command(TypedCommand::TaskWindow(command), deadline, clock.clone())
            .await?;
        Ok((reply, publication, clock))
    }
    pub async fn resolve_task_window(
        &self,
        route: MetaScopeRoute,
        intent: TaskWindowIntent,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> ExecutionResult<TaskWindowOperationStatus> {
        use meta_protocol::{
            receipt::admission::ReceiptAdmissionIntent,
            receipt::archive::retention::AdmissionDecision, state::OperationReceipt,
        };
        let (result, publication) = window::resolve(
            &self.raft,
            route.clone(),
            intent.clone(),
            digest,
            certificate,
            deadline,
            clock.clone(),
        )
        .await?;
        let (actor, activation) = match result {
            owner::ReceiptResolution::Known(status) => return Ok((status, publication, clock)),
            owner::ReceiptResolution::Archived { actor, activation } => (actor, activation),
        };
        let deadline = publication.continuation(clock.as_ref())?;
        let request = crate::replica::ReceiptAdmissionRequest {
            route,
            user_certificate: certificate,
            intent: Arc::new(ReceiptAdmissionIntent::TaskWindow {
                intent,
                resolve: true,
            }),
        };
        let result = self
            .cold_receipt_admission(request, deadline, clock, &actor, activation)
            .await?;
        let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
        let publication = ReadPublication::new(bounded, latest, result.selected.expires_at);
        let status = match result.decision {
            AdmissionDecision::ExactReplay(OperationReceipt::TaskWindow(receipt)) => {
                TaskWindowOperationStatus::Receipt(receipt)
            }
            AdmissionDecision::ProvenNewOperation => TaskWindowOperationStatus::KnownMissing {
                applied: result.selected.archive.applied,
                observed: result.selected.observed,
            },
            AdmissionDecision::Conflict => return Err(ReadFailure::PermissionDenied),
            _ => TaskWindowOperationStatus::Unavailable,
        };
        Ok((status, publication, accumulated))
    }
    pub async fn read_task_window(
        &self,
        route: MetaScopeRoute,
        identity: meta_protocol::task::window::TaskWindowIdentity,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        (
            Option<(TaskWindowSnapshot, PersistedLogId, InstantValue)>,
            ReadPublication,
        ),
        ReadFailure,
    > {
        window::read(&self.raft, route, identity, certificate, deadline, clock).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replica::OperationClock;
    use std::sync::atomic::{AtomicI64, Ordering};

    fn at(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }

    struct Clock(AtomicI64);
    impl TrustedReadClock for Clock {
        fn now(&self) -> std::io::Result<InstantValue> {
            Ok(at(self.0.load(Ordering::SeqCst)))
        }
    }

    #[test]
    fn cold_task_window_publication_keeps_accumulated_samples_and_the_shorter_deadline() {
        let source = Arc::new(Clock(AtomicI64::new(10)));
        let deadline = ReadDeadline::start(at(10), at(15)).unwrap();
        let clock = OperationClock::new(source.clone(), deadline, at(10)).unwrap();
        source.0.store(11, Ordering::SeqCst);
        let latest = clock.now().unwrap();
        let expiry = at(13);
        let bounded = deadline.shorten_to(latest, expiry).unwrap();
        let publication = ReadPublication::new(bounded, latest, expiry);
        source.0.store(12, Ordering::SeqCst);
        assert_eq!(publication.check(clock.as_ref()), Ok(()));
        source.0.store(13, Ordering::SeqCst);
        assert_eq!(
            publication.check(clock.as_ref()),
            Err(ReadFailure::DeadlineExceeded)
        );

        // Replacing the accumulated source would silently accept this regression.
        source.0.store(12, Ordering::SeqCst);
        assert_eq!(publication.check(source.as_ref()), Ok(()));
        assert_eq!(
            publication.check(clock.as_ref()),
            Err(ReadFailure::Unavailable)
        );
    }
}
