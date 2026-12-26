//! Sole TaskWindow user facade. Uses the same actual root proposal gate,
//! cold receipt admission and authenticated current Coordinator authority as
//! the execution owner domain; no generic KV or caller-chosen authority.
use std::sync::Arc;
use meta_protocol::{
    command_model::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    storage_model::PersistedLogId,
    task_window_model::{
        TaskWindowCommand, TaskWindowIntent, TaskWindowSnapshot,
    },
};
use crate::state_machine::{
    ReadFailure, TrustedReadClock, read_deadline::ReadDeadline,
    execution_owner_read, task_window_read::{self, TaskWindowOperationStatus},
};
use super::RunningGroup;
impl RunningGroup {
    pub async fn mutate_task_window(
        &self, route: MetaScopeRoute, intent: TaskWindowIntent, digest: [u8; 32],
        certificate: [u8; 32], deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TypedResponse, ReadFailure> {
        if intent.digest().map_err(|_| ReadFailure::PermissionDenied)? != digest {
            return Err(ReadFailure::PermissionDenied);
        }
        let (enrollment_revision, mut observed, activation, evidence) =
            execution_owner_read::prepare(&self.raft, &route, &intent.owner, certificate, deadline, clock.clone()).await?;
        let (mut deadline, mut clock) = (deadline, clock);
        let evidence = if evidence.is_none() {
            use meta_protocol::{receipt_admission_intent::ReceiptAdmissionIntent, receipt_archive_model::retention::AdmissionDecision, state_model::OperationReceipt};
            let request = crate::state_machine::ReceiptAdmissionRequest {
                route: route.clone(),
                user_certificate: certificate,
                intent: Arc::new(ReceiptAdmissionIntent::TaskWindow { intent: intent.clone(), resolve: false }),
            };
            let result = self.cold_receipt_admission(request, deadline, clock.clone()).await?;
            let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
            deadline = bounded; clock = accumulated;
            if let AdmissionDecision::ExactReplay(OperationReceipt::TaskWindow(receipt)) = result.decision {
                return Ok(TypedResponse::TaskWindow(receipt));
            }
            if !matches!(result.decision, AdmissionDecision::ProvenNewOperation) {
                return Err(ReadFailure::PermissionDenied);
            }
            if result.selected.actor.enrollment_revision != enrollment_revision
                || result.selected.archive.activation_version != activation
            {
                return Err(ReadFailure::PermissionDenied);
            }
            observed = latest;
            result.evidence
        } else {
            evidence
        };
        let command = TaskWindowCommand::from_intent(
            &intent, route, certificate, enrollment_revision, observed, activation, evidence,
        ).map_err(|_| ReadFailure::PermissionDenied)?;
        self.submit_root_control_command(TypedCommand::TaskWindow(command), deadline, clock).await
    }
    pub async fn resolve_task_window(
        &self, route: MetaScopeRoute, intent: TaskWindowIntent, digest: [u8; 32],
        certificate: [u8; 32], deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TaskWindowOperationStatus, ReadFailure> {
        use meta_protocol::{receipt_admission_intent::ReceiptAdmissionIntent, receipt_archive_model::retention::AdmissionDecision, state_model::OperationReceipt};
        let result = task_window_read::resolve(&self.raft, route.clone(), intent.clone(), digest, certificate, deadline, clock.clone()).await?;
        if !matches!(result, TaskWindowOperationStatus::Unavailable) { return Ok(result); }
        let request = crate::state_machine::ReceiptAdmissionRequest {
            route,
            user_certificate: certificate,
            intent: Arc::new(ReceiptAdmissionIntent::TaskWindow { intent, resolve: true }),
        };
        let result = self.cold_receipt_admission(request, deadline, clock).await?;
        result.finish_timing(deadline)?;
        match result.decision {
            AdmissionDecision::ExactReplay(OperationReceipt::TaskWindow(receipt)) => Ok(TaskWindowOperationStatus::Receipt(receipt)),
            AdmissionDecision::ProvenNewOperation => Ok(TaskWindowOperationStatus::KnownMissing { applied: result.selected.archive.applied, observed: result.selected.observed }),
            AdmissionDecision::Conflict => Err(ReadFailure::PermissionDenied),
            _ => Ok(TaskWindowOperationStatus::Unavailable),
        }
    }
    pub async fn read_task_window(
        &self, route: MetaScopeRoute, identity: meta_protocol::task_window_model::TaskWindowIdentity,
        certificate: [u8; 32], deadline: ReadDeadline, clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Option<(TaskWindowSnapshot, PersistedLogId, InstantValue)>, ReadFailure> {
        task_window_read::read(&self.raft, route, identity, certificate, deadline, clock).await
    }
}
