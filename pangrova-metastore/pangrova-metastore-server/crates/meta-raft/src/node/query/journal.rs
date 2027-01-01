use crate::node::{execution::owner::ExecutionResult, RunningGroup};
use crate::replica::{
    query::journal::{
        self, JournalAcceptanceRead, JournalClaimIdentity, JournalReadCut, QueryJournalOriginal,
        QueryJournalPrepared, SelectedJournalClaim,
    },
    read::deadline::ReadDeadline,
    source::authority::CurrentSourceActorObservation,
    ReadFailure, TrustedReadClock,
};
use crate::replica::{ReadPublication, ReceiptAdmissionRequest};
use meta_protocol::{
    command::{MetaScopeRoute, TypedCommand, TypedResponse},
    journal::command::QueryJournalReceipt,
};
use meta_protocol::{
    receipt::admission::ReceiptAdmissionIntent, receipt::archive::retention::AdmissionDecision,
    state::OperationReceipt,
};
use meta_state_machine::source::{
    DeliveryQuery, DeliveryRead, QueryAuditListing, QueryAuditPage,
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
        let (prepared, publication) = journal::prepare(
            &self.raft,
            original.clone(),
            cert,
            None,
            deadline,
            clock.clone(),
        )
        .await?;
        let QueryJournalPrepared::Cold(expected) = prepared else {
            return self
                .finish_journal_mutation(prepared, publication, clock)
                .await;
        };

        let deadline =
            publication.continuation_until(clock.as_ref(), original.absolute_deadline)?;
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
            .cold_receipt_admission(
                request,
                deadline,
                clock,
                &expected.actor,
                expected.activation_version,
            )
            .await?;
        let (bounded, accumulated, latest) = result.finish_timing(deadline)?;
        if let AdmissionDecision::ExactReplay(OperationReceipt::QueryJournal(r)) = result.decision {
            let publication = ReadPublication::new(bounded, latest, result.selected.expires_at);
            return Ok((TypedResponse::QueryJournal(r), publication, accumulated));
        }
        if !matches!(result.decision, AdmissionDecision::ProvenNewOperation) {
            return Err(ReadFailure::PermissionDenied);
        }

        // The archive only proves absence. Re-select the current owner on the
        // same accumulated clock before admitting any new physical work.
        let (prepared, publication) = journal::prepare(
            &self.raft,
            original,
            cert,
            Some((result.evidence.ok_or(ReadFailure::Unavailable)?, expected)),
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
        use journal::QueryJournalResolve;
        let (status, publication) =
            journal::resolve(&self.raft, original.clone(), cert, deadline, clock.clone()).await?;
        let expected = match status {
            QueryJournalResolve::Known(r) => return Ok((r, publication, clock)),
            QueryJournalResolve::Missing => return Err(ReadFailure::Unavailable),
            QueryJournalResolve::Cold(cut) => cut,
        };
        // Resolution uses its own deadline, even after the original expired.
        let deadline = publication.continuation(clock.as_ref())?;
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
            .cold_receipt_admission(
                request,
                deadline,
                clock,
                &expected.actor,
                expected.activation_version,
            )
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
    pub async fn read_lineage_delivery(
        &self,
        intent: DeliveryQuery,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalReadCut<DeliveryRead>, ReadFailure> {
        journal::read_lineage_delivery(&self.raft, intent, cert, deadline, clock).await
    }
    pub async fn list_query_terminal_audits(
        &self,
        intent: QueryAuditListing,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalReadCut<QueryAuditPage>, ReadFailure> {
        journal::list_terminal_audits(&self.raft, intent, cert, deadline, clock).await
    }

    pub async fn read_query_journal_acceptance(
        &self,
        intent: QueryJournalAcceptanceReadIntent,
        cert: [u8; 32],
        provider: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalAcceptanceRead, ReadFailure> {
        journal::read_acceptance(&self.raft, intent, cert, provider, deadline, clock).await
    }
    pub async fn redeem_query_journal_claim(
        &self,
        claim: JournalClaimIdentity,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalReadCut<SelectedJournalClaim>, ReadFailure> {
        journal::redeem(&self.raft, claim, cert, deadline, clock).await
    }
    pub async fn read_query_journal_transfer(
        &self,
        intent: QueryJournalTransferReadIntent,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<JournalReadCut<QueryJournalTransferObservation>, ReadFailure> {
        journal::read_transfer(&self.raft, intent, cert, deadline, clock).await
    }
    pub async fn read_current_query_journal_provider_actor(
        &self,
        route: MetaScopeRoute,
        cert: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CurrentSourceActorObservation, ReadFailure> {
        journal::read_provider(&self.raft, route, cert, deadline, clock).await
    }
}
