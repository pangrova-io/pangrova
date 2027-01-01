//! Sole generic original execution owner proposals, on the same actual root
//! group and original proposal capacity gate as every co-located domain.
use crate::node::RunningGroup;
use crate::replica::{
    execution::owner::{self, ExecutionOperationStatus, ExecutionOwnership, LeadershipObservation},
    read::deadline::ReadDeadline,
    ReadFailure, ReadPublication, TrustedReadClock,
};
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand, TypedResponse},
    execution::owner::{ExecutionOwnerCommand, ExecutionOwnerIntent},
};
use std::sync::Arc;

// Mutations and status queries for both execution domains can use the
// provider's accumulated clock. Preserve that exact source through encoding.
pub(in crate::node) type ExecutionResult<T> =
    Result<(T, ReadPublication, Arc<dyn TrustedReadClock>), ReadFailure>;

impl RunningGroup {
    pub async fn mutate_execution_owner(
        &self,
        route: MetaScopeRoute,
        intent: ExecutionOwnerIntent,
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
            false,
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
                intent: Arc::new(ReceiptAdmissionIntent::Execution {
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
            if let AdmissionDecision::ExactReplay(OperationReceipt::ExecutionOwner(r)) =
                result.decision
            {
                return Ok((TypedResponse::ExecutionOwner(r), publication, clock));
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
        let command = ExecutionOwnerCommand::from_intent(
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
            .submit_root_control_command(
                TypedCommand::ExecutionOwner(command),
                deadline,
                clock.clone(),
            )
            .await?;
        Ok((reply, publication, clock))
    }
    pub async fn resolve_execution_owner(
        &self,
        route: MetaScopeRoute,
        intent: ExecutionOwnerIntent,
        digest: [u8; 32],
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> ExecutionResult<ExecutionOperationStatus> {
        use meta_protocol::{
            receipt::admission::ReceiptAdmissionIntent,
            receipt::archive::retention::AdmissionDecision, state::OperationReceipt,
        };
        let (result, publication) = owner::resolve(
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
            intent: Arc::new(ReceiptAdmissionIntent::Execution {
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
            AdmissionDecision::ExactReplay(OperationReceipt::ExecutionOwner(r)) => {
                ExecutionOperationStatus::Receipt(r)
            }
            AdmissionDecision::ProvenNewOperation => ExecutionOperationStatus::KnownMissing {
                applied: result.selected.archive.applied,
                observed: result.selected.observed,
            },
            AdmissionDecision::Conflict => return Err(ReadFailure::PermissionDenied),
            _ => ExecutionOperationStatus::Unavailable,
        };
        Ok((status, publication, accumulated))
    }
    pub async fn read_leadership_term(
        &self,
        route: MetaScopeRoute,
        certificate: [u8; 32],
        purpose: meta_protocol::execution::owner::LeadershipPurpose,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<(LeadershipObservation, ReadPublication), ReadFailure> {
        owner::read_leadership(&self.raft, route, certificate, purpose, deadline, clock).await
    }

    pub async fn read_execution_ownership(
        &self,
        route: MetaScopeRoute,
        execution_id: String,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<(ExecutionOwnership, ReadPublication), ReadFailure> {
        owner::read_ownership(
            &self.raft,
            route,
            execution_id,
            certificate,
            deadline,
            clock,
        )
        .await
    }
}
