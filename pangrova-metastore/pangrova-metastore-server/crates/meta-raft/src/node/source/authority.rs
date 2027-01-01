use crate::node::RunningGroup;
use crate::replica::ReadPublication;
use crate::replica::{
    read::deadline::ReadDeadline,
    source::authority::{
        self, CatalogAclReadObservation, CurrentSourceActorObservation,
        ManagedIcebergCatalogReadObservation, OriginalSqlSessionRead,
        SelectedSqlSessionObservation, SourceAuthorityOriginal, SourceAuthorityPrepared,
        SourceAuthorityResolved, SourceAuthorityStatus, SourceCaller, SourceMutation,
        SourceSelectedObservation, SourceSqlSessionReadOutcome, TenantMembershipRead,
    },
    ReadFailure, ReceiptAdmissionRequest, TrustedReadClock,
};
use meta_protocol::command::{MetaScopeRoute, TypedCommand, TypedResponse};
use meta_protocol::receipt::admission::{ReceiptAdmissionActorCut, ReceiptAdmissionIntent};
use meta_protocol::receipt::archive::retention::{AdmissionDecision, ArchiveAdmissionEvidence};
use meta_protocol::source::bootstrap::command::SourceBootstrapIntent;
use meta_protocol::source::publication::SourceIntentPreimage;
use meta_protocol::source::session::{SqlSessionReadPurpose, SqlSessionReceiptRead};
use std::sync::Arc;

type SourceResult<T> = Result<(T, ReadPublication, Arc<dyn TrustedReadClock>), ReadFailure>;
impl RunningGroup {
    pub(in crate::node) async fn cold_source_evidence(
        &self,
        route: MetaScopeRoute,
        certificate: [u8; 32],
        intent: ReceiptAdmissionIntent,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        expected_actor: &ReceiptAdmissionActorCut,
        expected_activation: u64,
    ) -> Result<
        (
            ReadDeadline,
            Arc<dyn TrustedReadClock>,
            Option<ArchiveAdmissionEvidence>,
        ),
        ReadFailure,
    > {
        let request = ReceiptAdmissionRequest {
            route,
            user_certificate: certificate,
            intent: Arc::new(intent),
        };
        let result = self
            .cold_receipt_admission(
                request,
                deadline,
                clock,
                expected_actor,
                expected_activation,
            )
            .await?;
        let (bounded, accumulated, _) = result.finish_timing(deadline)?;
        if matches!(result.decision, AdmissionDecision::Conflict) {
            return Err(ReadFailure::PermissionDenied);
        }
        Ok((bounded, accumulated, result.evidence))
    }
    pub(in crate::node) async fn cold_source_authority_original(
        &self,
        original: &SourceAuthorityOriginal,
        resolve: bool,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        expected_actor: &ReceiptAdmissionActorCut,
        expected_activation: u64,
    ) -> Result<
        (
            ReadDeadline,
            Arc<dyn TrustedReadClock>,
            Option<ArchiveAdmissionEvidence>,
        ),
        ReadFailure,
    > {
        let preimage = SourceIntentPreimage {
            scope_id: original.route.scope_id.clone(),
            operation_id: original.operation_id.clone(),
            absolute_deadline: original.absolute_deadline,
            intent: original.intent.clone(),
        };
        if preimage
            .digest()
            .map_err(|_| ReadFailure::PermissionDenied)?
            != original.intent_sha256
        {
            return Err(ReadFailure::PermissionDenied);
        }
        self.cold_source_evidence(
            original.route.clone(),
            certificate,
            ReceiptAdmissionIntent::SourceAuthority {
                preimage: Box::new(preimage),
                resolve,
            },
            deadline,
            clock,
            expected_actor,
            expected_activation,
        )
        .await
    }
    pub(in crate::node) async fn cold_source_bootstrap(
        &self,
        route: MetaScopeRoute,
        intent: SourceBootstrapIntent,
        resolve: bool,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        expected_actor: &ReceiptAdmissionActorCut,
        expected_activation: u64,
    ) -> Result<
        (
            ReadDeadline,
            Arc<dyn TrustedReadClock>,
            Option<ArchiveAdmissionEvidence>,
        ),
        ReadFailure,
    > {
        self.cold_source_evidence(
            route,
            certificate,
            ReceiptAdmissionIntent::SourceBootstrap {
                intent: Box::new(intent),
                resolve,
            },
            deadline,
            clock,
            expected_actor,
            expected_activation,
        )
        .await
    }
    async fn cold_source_history(
        &self,
        route: MetaScopeRoute,
        intent: &OriginalSqlSessionRead,
        operation_id: Vec<u8>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        expected_actor: &ReceiptAdmissionActorCut,
        expected_activation: u64,
    ) -> Result<
        (
            ReadDeadline,
            Arc<dyn TrustedReadClock>,
            Option<ArchiveAdmissionEvidence>,
        ),
        ReadFailure,
    > {
        let read = match intent {
            OriginalSqlSessionRead::Known(i) => match &i.purpose {
                SqlSessionReadPurpose::AssignmentReceipt { .. } => {
                    SqlSessionReceiptRead::Assignment(i.clone())
                }
                SqlSessionReadPurpose::ActiveHead | SqlSessionReadPurpose::ClosedHead => {
                    return Err(ReadFailure::PermissionDenied)
                }
            },
            OriginalSqlSessionRead::Open(i) => SqlSessionReceiptRead::Open(i.clone()),
        };
        if read
            .operation_id()
            .map_err(|_| ReadFailure::PermissionDenied)?
            != operation_id
        {
            return Err(ReadFailure::PermissionDenied);
        }
        self.cold_source_evidence(
            route,
            certificate,
            ReceiptAdmissionIntent::SourceAuthorityHistory { read },
            deadline,
            clock,
            expected_actor,
            expected_activation,
        )
        .await
    }
    pub async fn read_embedding_models(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::embedding::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::embedding::SelectedEmbeddingDirectory, ReadFailure> {
        crate::replica::source::embedding::read_embedding_models(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_ai_models(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::ai_model::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::ai_model::SelectedAiModelDirectory, ReadFailure> {
        crate::replica::source::ai_model::read_ai_models(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_stream_definitions(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::stream::StreamQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::stream::SelectedStreams, ReadFailure> {
        crate::replica::source::stream::read_stream_definitions(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_original_dataset_ancestor(&self,route:meta_protocol::command::MetaScopeRoute,
            q:meta_protocol::source::training::ordinary::Ancestor,certificate:[u8;32],deadline:ReadDeadline,
            clock:Arc<dyn TrustedReadClock>)->Result<crate::replica::source::training::SelectedAncestor, ReadFailure>{
        crate::replica::source::training::read_original_dataset_ancestor(&self.raft,route,q,certificate,deadline,clock).await
    }
    pub async fn read_training_dataset(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::training::Selection,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::training::SelectedDataset, ReadFailure> {
        crate::replica::source::training::read_training_dataset(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_feature_catalog(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::feature::Key,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::feature::SelectedFeature, ReadFailure> {
        crate::replica::source::feature::read_feature_catalog(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_security_audit(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::security_audit::AuditQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::security_audit::SelectedAuditPage, ReadFailure> {
        crate::replica::source::security_audit::read_security_audit(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_generation(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::generation::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::generation::SelectedGeneration, ReadFailure> {
        crate::replica::source::generation::read_generation(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_compaction_page(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::compaction::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::compaction::SelectedCompactionPage, ReadFailure> {
        crate::replica::source::compaction::read_compaction_page(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_table_maintenance(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::maintenance::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::maintenance::SelectedTableMaintenance, ReadFailure> {
        crate::replica::source::maintenance::read_table_maintenance(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_file_registry(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        query: meta_protocol::source::file::FileRegistryQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::source::file::SelectedFileRegistryObservation, ReadFailure> {
        crate::replica::source::file::read_file_registry(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn mutate_source_authority(
        &self,
        original: SourceAuthorityOriginal,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<TypedResponse> {
        self.submit_source_mutation(
            SourceMutation::Command(original),
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn register_original_source_task(
        &self,
        route: MetaScopeRoute,
        request: meta_protocol::source::task::OriginalTaskSelectionRequest,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<TypedResponse> {
        let mutation = SourceMutation::Register {
            route,
            request: meta_protocol::source::task::OriginalTaskEvidence::Issued(request),
            original_deadline: deadline.absolute_deadline(),
            archive_evidence,
            expected_digest: None,
            status_only: false,
        };
        self.submit_source_mutation(mutation, certificate, deadline, clock)
            .await
    }

    pub async fn finish_original_source_task(
        &self,
        route: MetaScopeRoute,
        request: meta_protocol::source::task::OriginalTaskFinishRequest,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<TypedResponse> {
        let mutation = SourceMutation::Register {
            route,
            request: meta_protocol::source::task::OriginalTaskEvidence::Finished(request),
            original_deadline: deadline.absolute_deadline(),
            archive_evidence,
            expected_digest: None,
            status_only: false,
        };
        self.submit_source_mutation(mutation, certificate, deadline, clock)
            .await
    }

    pub async fn record_original_stage_result(
        &self,
        route: MetaScopeRoute,
        request: meta_protocol::source::stage::result::OriginalStageResult,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<TypedResponse> {
        let mutation = SourceMutation::Register {
            route,
            request: meta_protocol::source::task::OriginalTaskEvidence::StageResult(request),
            original_deadline: deadline.absolute_deadline(),
            archive_evidence,
            expected_digest: None,
            status_only: false,
        };
        self.submit_source_mutation(mutation, certificate, deadline, clock)
            .await
    }

    pub async fn advance_original_blob_read_control(
        &self,
        route: MetaScopeRoute,
        request: meta_protocol::source::lance::read_control::Advance,
        archive_evidence: Option<ArchiveAdmissionEvidence>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<TypedResponse> {
        let mutation = SourceMutation::Register {
            route,
            request: meta_protocol::source::task::OriginalTaskEvidence::BlobReadControl(request),
            original_deadline: deadline.absolute_deadline(),
            archive_evidence,
            expected_digest: None,
            status_only: false,
        };
        self.submit_source_mutation(mutation, certificate, deadline, clock)
            .await
    }

    async fn prepare_source(
        &self,
        mutation: SourceMutation,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        mut clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<SourceAuthorityPrepared> {
        let status_only = mutation.status_only();
        let (prepared, publication) = authority::prepare(
            &self.raft,
            mutation,
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
        )
        .await?;
        let (prepared, publication) = match prepared {
            SourceAuthorityPrepared::Cold {
                mut original,
                registration,
                actor,
                activation_version,
            } => {
                let limit = if status_only {
                    publication.continuation(clock.as_ref())?
                } else {
                    publication.continuation_until(clock.as_ref(), original.absolute_deadline)?
                };
                let (bounded, accumulated, evidence) = self
                    .cold_source_authority_original(
                        &original,
                        status_only,
                        certificate,
                        limit,
                        clock,
                        &actor,
                        activation_version,
                    )
                    .await?;
                clock = accumulated;
                let next = match registration {
                    Some(request) => SourceMutation::Register {
                        route: original.route,
                        request,
                        archive_evidence: evidence,
                        original_deadline: original.absolute_deadline,
                        expected_digest: Some(original.intent_sha256),
                        status_only,
                    },
                    None => {
                        original.archive_evidence = evidence;
                        SourceMutation::Command(original)
                    }
                };
                authority::prepare(
                    &self.raft,
                    next,
                    SourceCaller::resume(certificate, actor, activation_version),
                    bounded,
                    clock.clone(),
                )
                .await?
            }
            other => (other, publication),
        };
        Ok((prepared, publication, clock))
    }

    /// Rebuild only the exact issued or released task on its original transport.
    /// This entry point does not submit commands, even for a proven absent operation.
    pub async fn resolve_original_source_task(
        &self,
        route: MetaScopeRoute,
        request: meta_protocol::source::task::OriginalTaskEvidence,
        original_deadline: meta_protocol::command::InstantValue,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<(SourceAuthorityStatus, [u8; 32])> {
        use meta_protocol::source::task::OriginalTaskEvidence;
        if !matches!(&request, OriginalTaskEvidence::Issued(_) | OriginalTaskEvidence::Finished(_)) {
            return Err(ReadFailure::PermissionDenied);
        }
        let lookup = SourceMutation::Register {
            route,
            request,
            original_deadline,
            archive_evidence: None,
            expected_digest: None,
            status_only: true,
        };
        let (prepared, publication, clock) = self.prepare_source(lookup, certificate, deadline, clock).await?;
        let result = match prepared {
            SourceAuthorityPrepared::Known(receipt) => {
                let digest = receipt.intent_sha256;
                (SourceAuthorityStatus::Receipt(receipt), digest)
            }
            SourceAuthorityPrepared::Missing { applied, observed, intent_sha256 } => {
                (SourceAuthorityStatus::KnownMissing { applied, observed }, intent_sha256)
            }
            _ => return Err(ReadFailure::Unavailable),
        };
        Ok((result, publication, clock))
    }

    async fn submit_source_mutation(
        &self,
        mutation: SourceMutation,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<TypedResponse> {
        if mutation.status_only() {
            return Err(ReadFailure::PermissionDenied);
        }
        let (prepared, publication, clock) = self.prepare_source(mutation, certificate, deadline, clock).await?;
        let reply = match prepared {
            SourceAuthorityPrepared::Known(receipt) => TypedResponse::SourceAuthority(receipt),
            SourceAuthorityPrepared::New(command) => {
                let limit = publication.proposal_deadline(command.absolute_deadline)?;
                self.submit_root_control_command(
                    TypedCommand::SourceAuthority(command),
                    limit,
                    clock.clone(),
                )
                .await?
            }
            SourceAuthorityPrepared::Cold { .. } | SourceAuthorityPrepared::Missing { .. } => {
                return Err(ReadFailure::Unavailable);
            }
        };
        Ok((reply, publication, clock))
    }

    pub async fn resolve_source_authority(
        &self,
        original: SourceAuthorityOriginal,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> SourceResult<SourceAuthorityStatus> {
        self.resolve_source_request(original, certificate, deadline, clock, None).await
    }

    pub async fn resolve_source_request(
        &self,
        original: SourceAuthorityOriginal,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        mut clock: Arc<dyn TrustedReadClock>,
        cdc_id: Option<[u8; 16]>,
    ) -> SourceResult<SourceAuthorityStatus> {
        let (result, publication) = authority::resolve_request(
            &self.raft,
            original,
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
            cdc_id,
        )
        .await?;
        let (result, publication) = match result {
            SourceAuthorityResolved::Cold {
                original: mut cold,
                actor,
                activation_version,
            } => {
                let limit = publication.continuation(clock.as_ref())?;
                let proof = if let Some(request_id) = cdc_id {
                    self.cold_source_evidence(
                        cold.route.clone(),
                        certificate,
                        cold.cdc_status(request_id)?,
                        limit,
                        clock.clone(),
                        &actor,
                        activation_version,
                    ).await
                } else {
                    self.cold_source_authority_original(
                        &cold, true, certificate, limit, clock.clone(), &actor, activation_version,
                    ).await
                };
                let (bounded, accumulated, evidence) = match proof {
                    Ok(value) => value,
                    Err(ReadFailure::Unavailable | ReadFailure::NoQuorum) => {
                        return Ok((SourceAuthorityStatus::Unavailable, publication, clock));
                    }
                    Err(error) => return Err(error),
                };
                cold.archive_evidence = evidence;
                clock = accumulated;
                authority::resolve_request(
                    &self.raft,
                    cold,
                    SourceCaller::resume(certificate, actor, activation_version),
                    bounded,
                    clock.clone(),
                    cdc_id,
                )
                .await?
            }
            other => (other, publication),
        };
        let status = match result {
            SourceAuthorityResolved::Status(status) => status,
            SourceAuthorityResolved::Cold { .. } => SourceAuthorityStatus::Unavailable,
        };
        Ok((status, publication, clock))
    }
    pub async fn read_catalog_config_transfer(
        &self,
        original: SourceAuthorityOriginal,
        purpose: meta_protocol::source::catalog::CatalogConfigReadPurpose,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        SourceSelectedObservation<meta_protocol::source::catalog::CatalogConfigTransfer>,
        ReadFailure,
    > {
        authority::read_catalog_config_transfer(
            &self.raft,
            original,
            purpose,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_source_query_admission(
        &self,
        original: SourceAuthorityOriginal,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        (
            SourceSelectedObservation<meta_protocol::source::query::OriginalQueryAdmission>,
            crate::replica::ReadPublication,
        ),
        ReadFailure,
    > {
        authority::read_source_query_admission(&self.raft, original, certificate, deadline, clock)
            .await
    }
    pub async fn read_current_source_actor(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        role: meta_protocol::root::directory::RootActorRole,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CurrentSourceActorObservation, ReadFailure> {
        authority::read_current_source_actor(&self.raft, route, role, certificate, deadline, clock)
            .await
    }
    pub async fn read_catalog_acl(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        tenant: Option<String>,
        principal: String,
        check: Option<meta_state_machine::source::CatalogAclCheck>,
        expected_authorization_revision: Option<u64>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CatalogAclReadObservation, ReadFailure> {
        authority::read_catalog_acl(
            &self.raft,
            route,
            tenant,
            principal,
            check,
            expected_authorization_revision,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_tenant_membership(
        &self,
        route: MetaScopeRoute,
        principal: String,
        execution_count_tenant: Option<String>,
        expected_revision: Option<u64>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<TenantMembershipRead, ReadFailure> {
        authority::read_tenant_membership(
            &self.raft,
            route,
            principal,
            execution_count_tenant,
            expected_revision,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_file_acl(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        tenant: Option<String>,
        principal: String,
        check: Option<meta_state_machine::source::FileAclCheck>,
        expected_authorization_revision: Option<u64>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<CatalogAclReadObservation, ReadFailure> {
        authority::read_file_acl(
            &self.raft,
            route,
            tenant,
            principal,
            check,
            expected_authorization_revision,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_realtime_event_publication(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::event::posting::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::event::posting::Observation>,
        ReadFailure,
    > {
        authority::read_realtime_event_publication(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_realtime_event_slot(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::event::slot::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::event::slot::Observation>,
        ReadFailure,
    > {
        authority::read_realtime_event_slot(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_lance_ordinary_slot(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::ordinary::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::ordinary::Observation>,
        ReadFailure,
    > {
        authority::read_lance_ordinary_slot(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_generated_work(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::generated::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::generated::Page>,
        ReadFailure,
    > {
        authority::read_generated_work(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_lance_namespace(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::lance::namespace::Lookup,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::lance::namespace::Observed>,
        ReadFailure,
    > {
        authority::read_lance_namespace(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_lance_blob_acceptance(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::lance::BlobQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::lance::BlobAcceptance>,
        ReadFailure,
    > {
        authority::read_lance_blob_acceptance(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_lance_declaration(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::lance::Query,
        worker: Option<meta_protocol::source::lance::preplan::Worker>,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::lance::Observation>,
        ReadFailure,
    > {
        authority::read_lance_declaration(&self.raft, route, query, worker, certificate, deadline, clock)
            .await
    }

    pub async fn read_running_streams(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::stream::RunningQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::stream::RunningPage>,
        ReadFailure,
    > {
        authority::read_running_streams(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_scheduled_quality_rules(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::quality::QualityScheduleQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::quality::QualityScheduleRead>,
        ReadFailure,
    > {
        authority::read_scheduled_quality_rules(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_iceberg_input(
        &self,
        route: MetaScopeRoute,
        request: meta_protocol::managed::iceberg::IcebergInputRequest,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::managed::iceberg::IcebergInput>,
        ReadFailure,
    > {
        authority::read_iceberg_input(&self.raft, route, request, certificate, deadline, clock)
            .await
    }

    pub async fn read_quality_rules(
        &self,
        route: MetaScopeRoute,
        selector: meta_protocol::source::quality::QualitySelector,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::quality::QualityRead>,
        ReadFailure,
    > {
        authority::read_quality_rules(&self.raft, route, selector, certificate, deadline, clock)
            .await
    }

    /// Current allocation commitment for the original administrator. No observer material.
    pub async fn read_native_renewal(
        &self,
        route: MetaScopeRoute,
        expected_policy: [u8; 32],
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<authority::CoordinatorMetadataRead<[u8; 32]>, ReadFailure> {
        authority::read_native_renewal(&self.raft, route, expected_policy, certificate, deadline, clock)
            .await
    }

    pub async fn read_native_origin_observation(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::managed::origin::observation::ObservationQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::managed::origin::observation::OriginalObservation>,
        ReadFailure,
    > {
        authority::read_native_origin_observation(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_ordinary_iceberg_append(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::managed::iceberg::OrdinaryAppendPage,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>,
        ReadFailure,
    > {
        authority::read_ordinary_iceberg_append(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_ordinary_iceberg_preparation(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::managed::iceberg::OrdinaryAppendPreparation,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>,
        ReadFailure,
    > {
        authority::read_ordinary_iceberg_preparation(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_ordinary_native_original(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::managed::format::OrdinaryNativeQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>,
        ReadFailure,
    > {
        authority::read_ordinary_native_original(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_managed_native_slot(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::managed::format::ManagedNativeSlotQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::managed::iceberg::OrdinaryAppendObservation>,
        ReadFailure,
    > {
        authority::read_managed_native_slot(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_private_native_prepared(&self,route:MetaScopeRoute,
        query:meta_protocol::managed::format::PrivateNativePreparedQuery,tenant:String,principal:String,catalog:String,
        certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
        ->Result<authority::CoordinatorMetadataRead<meta_protocol::managed::format::PrivateNativeObservation>,ReadFailure>{
        authority::read_private_native_prepared(&self.raft,route,query,tenant,principal,catalog,certificate,deadline,clock).await
    }

    pub async fn read_private_native_original(&self,route:MetaScopeRoute,
        query:meta_protocol::managed::format::PrivateNativeQuery,tenant:String,principal:String,catalog:String,
        certificate:[u8;32],deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
        ->Result<authority::CoordinatorMetadataRead<meta_protocol::managed::format::PrivateNativeObservation>,ReadFailure>{
        authority::read_private_native_original(&self.raft,route,query,tenant,principal,catalog,certificate,deadline,clock).await
    }

    pub async fn read_write_quality_rules(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::quality::WriteQualityQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::quality::QualityRead>,
        ReadFailure,
    > {
        authority::read_write_quality_rules(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_quality_result(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::quality::QualityResultQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::quality::QualityResultRead>,
        ReadFailure,
    > {
        authority::read_quality_result(&self.raft, route, query, certificate, deadline, clock).await
    }

    pub async fn read_index_directory(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::indexing::Query,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::indexing::Observation>,
        ReadFailure,
    > {
        authority::read_index_directory(&self.raft, route, query, certificate, deadline, clock)
            .await
    }

    pub async fn read_materialization_schedule_page(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::materialization::MaterializationScheduleQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<authority::CoordinatorMetadataRead<meta_protocol::source::materialization::MaterializationSchedulePage>, ReadFailure> {
        authority::read_materialization_schedule_page(&self.raft, route, query, certificate, deadline, clock).await
    }

    pub async fn read_materialization_pin_state(&self,route:MetaScopeRoute,
        query:meta_protocol::source::materialization::ReaderPinStateQuery,certificate:[u8;32],
        deadline:ReadDeadline,clock:Arc<dyn TrustedReadClock>)
        ->Result<authority::CoordinatorMetadataRead<meta_protocol::source::materialization::ReaderPinStateObservation>,ReadFailure>{
        authority::read_materialization_pin_state(&self.raft,route,query,certificate,deadline,clock).await
    }

    pub async fn read_materialization_publications(
        &self,
        route: MetaScopeRoute,
        query: meta_protocol::source::materialization::PublicationQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::materialization::PublicationRead>,
        ReadFailure,
    > {
        authority::read_materialization_publications(
            &self.raft,
            route,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_semantic_view(
        &self,
        route: MetaScopeRoute,
        scope: meta_protocol::source::semantic::SemanticScope,
        query: meta_protocol::source::semantic::SemanticQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<
        authority::CoordinatorMetadataRead<meta_protocol::source::semantic::SemanticRead>,
        ReadFailure,
    > {
        authority::read_semantic_view(
            &self.raft,
            route,
            scope,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }

    pub async fn read_managed_iceberg_catalog(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        tenant: String,
        principal: String,
        catalog: String,
        query: meta_protocol::managed::iceberg::ManagedIcebergCatalogQuery,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<ManagedIcebergCatalogReadObservation, ReadFailure> {
        authority::read_managed_iceberg_catalog(
            &self.raft,
            route,
            tenant,
            principal,
            catalog,
            query,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_source_sql_session(
        &self,
        route: meta_protocol::command::MetaScopeRoute,
        intent: OriginalSqlSessionRead,
        archive_evidence: Option<
            meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence,
        >,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<SelectedSqlSessionObservation, ReadFailure> {
        match authority::read_source_sql_session(
            &self.raft,
            route,
            intent,
            archive_evidence,
            SourceCaller::initial(certificate),
            deadline,
            clock.clone(),
        )
        .await?
        {
            SourceSqlSessionReadOutcome::Selected(selected) => Ok(selected),
            SourceSqlSessionReadOutcome::Cold {
                route,
                intent,
                operation_id,
                publication,
                actor,
                activation_version,
            } => {
                let deadline = publication.continuation(clock.as_ref())?;
                let (bounded, accumulated, evidence) = self
                    .cold_source_history(
                        route.clone(),
                        &intent,
                        operation_id,
                        certificate,
                        deadline,
                        clock,
                        &actor,
                        activation_version,
                    )
                    .await?;
                match authority::read_source_sql_session(
                    &self.raft,
                    route,
                    intent,
                    evidence,
                    SourceCaller::resume(certificate, actor, activation_version),
                    bounded,
                    accumulated,
                )
                .await?
                {
                    SourceSqlSessionReadOutcome::Selected(selected) => Ok(selected),
                    SourceSqlSessionReadOutcome::Cold { .. } => Err(ReadFailure::Unavailable),
                }
            }
        }
    }
    pub async fn read_worker_execution_authority(
        &self,
        root: meta_protocol::command::MetaScopeRoute,
        registry: meta_protocol::command::MetaScopeRoute,
        intent: meta_state_machine::source::WorkerExecutionProofIntent,
        approval: Option<crate::replica::SignedReadTaskApproval>,
        compaction_seal_only: bool,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<crate::replica::WorkerExecutionAuthorityObservation, ReadFailure> {
        authority::worker::read_worker_execution_authority(
            &self.raft,
            root,
            registry,
            intent,
            approval,
            compaction_seal_only,
            certificate,
            deadline,
            clock,
        )
        .await
    }
}
