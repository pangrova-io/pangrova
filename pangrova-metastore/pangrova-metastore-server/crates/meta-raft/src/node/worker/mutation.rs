//! Submit a Worker mutation or resolve the original receipt.
use crate::node::RunningGroup;
use crate::replica::{ReadFailure, ReadPublication, TrustedReadClock};
use meta_protocol::command::TypedResponse;
use std::sync::Arc;

impl RunningGroup {
    pub async fn mutate_worker(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        intent: meta_protocol::worker::WorkerIntent,
        intent_sha256: [u8; 32],
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<(TypedResponse, ReadPublication, Arc<dyn TrustedReadClock>), ReadFailure> {
        use crate::replica::worker::mutation::prepare_worker_mutation;
        use meta_protocol::{
            command::TypedCommand,
            worker::{WorkerAction, WorkerCommand},
        };
        if route.group_id != self.placement.group_id
            || route.cluster_incarnation != self.placement.cluster_incarnation
            || intent.scope_id != route.scope_id
            || intent.absolute_deadline != deadline.absolute
            || intent.digest().ok() != Some(intent_sha256)
        {
            return Err(ReadFailure::PermissionDenied);
        }
        let mut prepared = prepare_worker_mutation(
            &self.raft,
            route.clone(),
            certificate,
            deadline,
            clock.clone(),
        )
        .await?;
        if prepared.identity != intent.identity {
            return Err(ReadFailure::PermissionDenied);
        }
        if let WorkerAction::Register { registration, .. } = &intent.action {
            if !meta_state_machine::worker::verify_inventory(&registration.capability_inventory)
                .map_err(|_| ReadFailure::Unavailable)?
            {
                return Err(ReadFailure::PermissionDenied);
            }
        }
        let mut clock = clock;
        let mut publication = prepared.publication;
        let mut deadline = publication.continuation(clock.as_ref())?;
        let evidence = if prepared.evidence.is_none() {
            use meta_protocol::{
                receipt::admission::ReceiptAdmissionIntent,
                receipt::archive::retention::AdmissionDecision, state::OperationReceipt,
            };
            let original = crate::replica::ReceiptAdmissionRequest {
                route: route.clone(),
                user_certificate: certificate,
                intent: Arc::new(ReceiptAdmissionIntent::WorkerMutation(intent.clone())),
            };
            let resolved = self
                .cold_receipt_admission(
                    original,
                    deadline,
                    clock.clone(),
                    &prepared.cold_actor,
                    prepared.activation,
                )
                .await?;
            let (bounded, accumulated, latest) = resolved.finish_timing(deadline)?;
            publication = ReadPublication::new(bounded, latest, resolved.selected.expires_at);
            deadline = bounded;
            clock = accumulated;
            if let AdmissionDecision::ExactReplay(OperationReceipt::Worker(receipt)) =
                resolved.decision
            {
                return Ok((TypedResponse::Worker(receipt), publication, clock));
            }
            if !matches!(resolved.decision, AdmissionDecision::ProvenNewOperation) {
                return Err(ReadFailure::PermissionDenied);
            }
            prepared.observed = latest;
            resolved.evidence
        } else {
            prepared.evidence
        };
        let command = WorkerCommand {
            route,
            intent,
            intent_sha256,
            observed_at: prepared.observed,
            activation_version: prepared.activation,
            archive_evidence: evidence,
            authority: prepared.authority,
        };
        command
            .validate()
            .map_err(|_| ReadFailure::PermissionDenied)?;
        let reply = self
            .submit_root_control_command(TypedCommand::Worker(command), deadline, clock.clone())
            .await?;
        Ok((reply, publication, clock))
    }
    pub async fn resolve_worker_operation(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        operation_id: Vec<u8>,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<
        (
            crate::replica::WorkerOperationStatus,
            crate::replica::ReadPublication,
            Arc<dyn crate::replica::TrustedReadClock>,
        ),
        crate::replica::ReadFailure,
    > {
        if route.group_id != self.placement.group_id
            || route.cluster_incarnation != self.placement.cluster_incarnation
            || digest == [0; 32]
            || meta_protocol::state::receipt_key(1, &route.scope_id, &operation_id).is_err()
        {
            return Err(crate::replica::ReadFailure::PermissionDenied);
        }
        {
            use crate::replica::{ReadFailure, ReadPublication, WorkerOperationStatus};
            use meta_protocol::{
                receipt::admission::ReceiptAdmissionIntent,
                receipt::archive::retention::AdmissionDecision, state::OperationReceipt,
            };
            let hot = crate::replica::worker::mutation::resolve_worker_operation(
                &self.raft,
                route.clone(),
                certificate,
                operation_id.clone(),
                digest,
                deadline,
                clock.clone(),
            )
            .await?;
            if !matches!(hot.status, WorkerOperationStatus::Unavailable) {
                return Ok((hot.status, hot.publication, clock));
            }
            let request = crate::replica::ReceiptAdmissionRequest {
                route: route.clone(),
                user_certificate: certificate,
                intent: Arc::new(ReceiptAdmissionIntent::WorkerResolve {
                    operation_id,
                    intent_sha256: digest,
                }),
            };
            let deadline = hot.publication.continuation(clock.as_ref())?;
            let result = self
                .cold_receipt_admission(
                    request,
                    deadline,
                    clock,
                    &hot.actor,
                    hot.activation_version,
                )
                .await?;
            let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
            let publication = ReadPublication::new(bounded, latest, result.selected.expires_at);
            let status = match result.decision {
                AdmissionDecision::ExactReplay(OperationReceipt::Worker(r)) => {
                    WorkerOperationStatus::Receipt(r)
                }
                AdmissionDecision::ProvenNewOperation => WorkerOperationStatus::KnownMissing {
                    revision: crate::replica::WorkerReadRevision {
                        route,
                        activation_version: result.selected.archive.activation_version,
                        generation: result.selected.archive.generation,
                        applied: result.selected.archive.applied,
                        observed_at: result.selected.observed,
                        expires_at: result.selected.expires_at,
                    },
                },
                AdmissionDecision::Conflict => return Err(ReadFailure::PermissionDenied),
                _ => WorkerOperationStatus::Unavailable,
            };
            Ok((status, publication, accumulated))
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::replica::{
        OperationClock, ReadDeadline, ReadFailure, ReadPublication, TrustedReadClock,
    };
    use meta_protocol::command::InstantValue;
    use std::sync::{atomic::AtomicBool, Arc, Mutex};

    fn at(epoch_second: i64) -> InstantValue {
        InstantValue {
            epoch_second,
            nano: 0,
        }
    }

    struct FrozenClock {
        now: Mutex<InstantValue>,
        regressed: AtomicBool,
    }

    impl crate::replica::TrustedReadClock for FrozenClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            if self.regressed.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(std::io::Error::other("clock regressed"));
            }
            Ok(*self.now.lock().unwrap())
        }
    }

    // The service rechecks publication after constructing the reply.
    // A frozen or expired clock must reject both the
    // replayed receipt and the known-missing proof.
    #[test]
    fn worker_resolve_publication_expires_under_a_frozen_clock() {
        let source = Arc::new(FrozenClock {
            now: Mutex::new(at(10)),
            regressed: AtomicBool::new(false),
        });
        let deadline = ReadDeadline::start(at(10), at(15)).unwrap();
        let clock = OperationClock::new(source.clone(), deadline, at(10)).unwrap();
        *source.now.lock().unwrap() = at(11);
        let latest = clock.now().unwrap();
        let expiry = at(13);
        let bounded = deadline.shorten_to(latest, expiry).unwrap();
        let publication = ReadPublication::new(bounded, latest, expiry);
        // Live sample passes; a frozen clock at the exact expiry fails closed.
        assert_eq!(publication.check(clock.as_ref()), Ok(()));
        *source.now.lock().unwrap() = expiry;
        assert_eq!(
            publication.check(clock.as_ref()),
            Err(ReadFailure::DeadlineExceeded)
        );
        // Replacing the accumulated source would silently accept this
        // regression; the service uses the same accumulated clock for the
        // cold resolve reply.
        *source.now.lock().unwrap() = at(12);
        assert_eq!(publication.check(source.as_ref()), Ok(()));
        assert_eq!(
            publication.check(clock.as_ref()),
            Err(ReadFailure::Unavailable)
        );
    }
}
