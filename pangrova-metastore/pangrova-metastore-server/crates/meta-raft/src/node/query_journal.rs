use super::{execution_owner::ExecutionResult, RunningGroup};
use crate::state_machine::{
    query_journal_read::{
        self, JournalAcceptanceRead, JournalClaimIdentity, JournalReadCut, QueryJournalOriginal,
        QueryJournalPrepared, SelectedJournalClaim,
    },
    read_deadline::ReadDeadline,
    source_authority_read::CurrentSourceActorObservation,
    ReadFailure, TrustedReadClock,
};
use crate::state_machine::{ReadPublication, ReceiptAdmissionRequest};
use meta_protocol::{
    command_model::{MetaScopeRoute, TypedCommand, TypedResponse},
    query_journal_command::QueryJournalReceipt,
};
use meta_protocol::{
    receipt::admission::ReceiptAdmissionIntent, receipt::archive::retention::AdmissionDecision,
    state_model::OperationReceipt,
};
use meta_state_machine::{
    QueryJournalAcceptanceReadIntent, QueryJournalTransferObservation,
    QueryJournalTransferReadIntent,
};
use std::sync::Arc;
impl RunningGroup {
    pub async fn mutate_query_journal(
        &self,
        original: QueryJournalOriginal,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> ExecutionResult<TypedResponse> {
        let (prepared, publication) = query_journal_read::prepare(
            &self.raft,
            original.clone(),
            cert,
            None,
            deadline,
            clock.clone(),
        )
        .await?;
        let QueryJournalPrepared::Cold(command) = prepared else {
            return self
                .finish_journal_mutation(prepared, publication, clock)
                .await;
        };

        let deadline = publication.proposal_deadline(original.absolute_deadline)?;
        let request = ReceiptAdmissionRequest {
            route: original.route.clone(),
            user_certificate: cert,
            intent: Arc::new(ReceiptAdmissionIntent::QueryJournal {
                intent: original.intent.clone(),
                absolute_deadline: original.absolute_deadline,
                resolve: false,
            }),
        };
        let result = self
            .cold_receipt_admission(request, deadline, clock)
            .await?;
        let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
        if let AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(r)) = result.decision {
            let publication = ReadPublication::new(bounded, latest, result.selected.expires_at);
            return Ok((TypedResponse::QueryJournal(r), publication, accumulated));
        }
        let actor = &result.selected.actor;
        if !matches!(result.decision, AdmissionDecision::ProvenNewOperation)
            || actor.enrollment_revision != command.transport.enrollment_revision
            || actor.enrollment_sha256 != command.transport.enrollment_sha256
            || actor.permanent_process_sha256 != command.transport.permanent_process_sha256
            || actor.root_route != command.transport.root_route
            || actor.registry_route != command.transport.registry_route
            || result.selected.archive.activation_version != command.activation_version
        {
            return Err(ReadFailure::PermissionDenied);
        }

        // The archive only proves absence. Re-select the current owner on the
        // same accumulated clock before admitting any new physical work.
        let (prepared, publication) = query_journal_read::prepare(
            &self.raft,
            original,
            cert,
            result.evidence,
            bounded,
            accumulated.clone(),
        )
        .await?;
        self.finish_journal_mutation(prepared, publication, accumulated)
            .await
    }

    async fn finish_journal_mutation(
        &self,
        prepared: QueryJournalPrepared,
        publication: ReadPublication,
        clock: Arc<dyn TrustedReadClock>,
    ) -> ExecutionResult<TypedResponse> {
        let reply = match prepared {
            QueryJournalPrepared::Known(receipt) => TypedResponse::QueryJournal(receipt),
            QueryJournalPrepared::Cold(_) => return Err(ReadFailure::Unavailable),
            QueryJournalPrepared::New(command) => {
                let deadline = publication.proposal_deadline(command.absolute_deadline)?;
                self.submit_root_control_command(
                    TypedCommand::QueryJournal(command),
                    deadline,
                    clock.clone(),
                )
                .await?
            }
        };
        Ok((reply, publication, clock))
    }

    pub async fn resolve_query_journal(
        &self,
        original: QueryJournalOriginal,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> ExecutionResult<QueryJournalReceipt> {
        use query_journal_read::QueryJournalResolve;
        let (status, publication) = query_journal_read::resolve(
            &self.raft,
            original.clone(),
            cert,
            deadline,
            clock.clone(),
        )
        .await?;
        match status {
            QueryJournalResolve::Known(r) => return Ok((r, publication, clock)),
            QueryJournalResolve::Missing => return Err(ReadFailure::Unavailable),
            QueryJournalResolve::Cold => {}
        }
        // Resolution uses its own deadline, even after the original expired.
        let deadline = publication.proposal_deadline(deadline.absolute_deadline())?;
        let request = ReceiptAdmissionRequest {
            route: original.route,
            user_certificate: cert,
            intent: Arc::new(ReceiptAdmissionIntent::QueryJournal {
                intent: original.intent,
                absolute_deadline: original.absolute_deadline,
                resolve: true,
            }),
        };
        let result = self
            .cold_receipt_admission(request, deadline, clock)
            .await?;
        let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
        let publication = ReadPublication::new(bounded, latest, result.selected.expires_at);
        match result.decision {
            AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(r)) => {
                Ok((r, publication, accumulated))
            }
            AdmissionDecision::Conflict => Err(ReadFailure::PermissionDenied),
            _ => Err(ReadFailure::Unavailable),
        }
    }
    pub async fn read_query_journal_acceptance(
        &self,
        intent: QueryJournalAcceptanceReadIntent,
        cert: [u8; 32],
        provider: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalAcceptanceRead, ReadFailure> {
        query_journal_read::read_acceptance(&self.raft, intent, cert, provider, deadline, clock)
            .await
    }
    pub async fn redeem_query_journal_claim(
        &self,
        claim: JournalClaimIdentity,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalReadCut<SelectedJournalClaim>, ReadFailure> {
        query_journal_read::redeem(&self.raft, claim, cert, deadline, clock).await
    }
    pub async fn read_query_journal_transfer(
        &self,
        intent: QueryJournalTransferReadIntent,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalReadCut<QueryJournalTransferObservation>, ReadFailure> {
        query_journal_read::read_transfer(&self.raft, intent, cert, deadline, clock).await
    }
    pub async fn read_current_query_journal_provider_actor(
        &self,
        route: MetaScopeRoute,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CurrentSourceActorObservation, ReadFailure> {
        query_journal_read::read_provider(&self.raft, route, cert, deadline, clock).await
    }
}
