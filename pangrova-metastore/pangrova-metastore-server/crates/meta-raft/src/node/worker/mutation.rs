//! Submit a Worker mutation or resolve the original receipt.
use crate::node::RunningGroup;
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
    ) -> Result<meta_protocol::command::TypedResponse, crate::replica::ReadFailure> {
        use crate::replica::{worker::mutation::prepare_worker_mutation, ReadFailure};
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
        let (mut deadline, mut clock) = (deadline, clock);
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
                .cold_receipt_admission(original, deadline, clock.clone())
                .await?;
            let (bounded, accumulated, latest) = resolved.finish_timing(deadline)?;
            deadline = bounded;
            clock = accumulated;
            if let AdmissionDecision::ExactReplay(OperationReceipt::Worker(receipt)) =
                resolved.decision
            {
                return Ok(meta_protocol::command::TypedResponse::Worker(receipt));
            }
            if !matches!(resolved.decision, AdmissionDecision::ProvenNewOperation) {
                return Err(ReadFailure::PermissionDenied);
            }
            if resolved.selected.actor.enrollment_revision != prepared.authority.enrollment_revision
                || resolved.selected.actor.enrollment_sha256 != prepared.authority.enrollment_sha256
                || resolved.selected.actor.permanent_process_sha256
                    != prepared.authority.permanent_process_sha256
                || resolved.selected.archive.activation_version != prepared.activation
            {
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
        self.submit_root_control_command(TypedCommand::Worker(command), deadline, clock)
            .await
    }
    pub async fn resolve_worker_operation(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        operation_id: Vec<u8>,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::WorkerOperationStatus, crate::replica::ReadFailure> {
        if route.group_id != self.placement.group_id
            || route.cluster_incarnation != self.placement.cluster_incarnation
            || digest == [0; 32]
            || meta_protocol::state::receipt_key(1, &route.scope_id, &operation_id).is_err()
        {
            return Err(crate::replica::ReadFailure::PermissionDenied);
        }
        {
            use crate::replica::{ReadFailure, WorkerOperationStatus};
            use meta_protocol::{
                receipt::admission::ReceiptAdmissionIntent,
                receipt::archive::retention::AdmissionDecision, state::OperationReceipt,
            };
            let status = crate::replica::worker::mutation::resolve_worker_operation(
                &self.raft,
                route.clone(),
                certificate,
                operation_id.clone(),
                digest,
                deadline,
                clock.clone(),
            )
            .await?;
            if !matches!(status, WorkerOperationStatus::Unavailable) {
                return Ok(status);
            }
            let request = crate::replica::ReceiptAdmissionRequest {
                route: route.clone(),
                user_certificate: certificate,
                intent: Arc::new(ReceiptAdmissionIntent::WorkerResolve {
                    operation_id,
                    intent_sha256: digest,
                }),
            };
            let result = self
                .cold_receipt_admission(request, deadline, clock)
                .await?;
            result.finish_timing(deadline)?;
            match result.decision {
                AdmissionDecision::ExactReplay(OperationReceipt::Worker(r)) => {
                    Ok(WorkerOperationStatus::Receipt(r))
                }
                AdmissionDecision::ProvenNewOperation => Ok(WorkerOperationStatus::KnownMissing {
                    revision: crate::replica::WorkerReadRevision {
                        route,
                        activation_version: result.selected.archive.activation_version,
                        generation: result.selected.archive.generation,
                        applied: result.selected.archive.applied,
                        observed_at: result.selected.observed,
                        expires_at: result.selected.expires_at,
                    },
                }),
                AdmissionDecision::Conflict => Err(ReadFailure::PermissionDenied),
                _ => Ok(WorkerOperationStatus::Unavailable),
            }
        }
    }
}
