//! Sole typed original source RPC. No caller-supplied accepted actor/current
//! clock/activation or archive proof. An entered response is emitted only by
//! the genuinely new original operation; exact receipt replay cannot reenter.

mod acl;
mod ai_model;
mod bootstrap;
mod catalog;
mod codec;
mod command;
mod generation;
mod compaction;
mod maintenance;
mod embedding;
mod event_slot;
mod event_posting;
mod file;
mod generated;
mod generated_cursors;
mod native_origin;
mod iceberg_input;
mod indexing;
mod lance_ordinary_slot;
mod lance_declaration;
mod materialization;
mod quality;
mod security_audit;
mod training;
mod feature;
mod semantic;
mod session;
mod stream;
mod task;
mod transport;

pub use bootstrap::SourceBootstrapService;
pub use transport::{SourceAuthorityTransport, MAX_CATALOG_ACL_RESPONSE_BYTES};

use crate::transport::certificate;
use meta_protocol::rpc as wire;
use meta_raft::{node::RunningGroup, replica::TrustedReadClock};
use std::sync::Arc;
use tokio::sync::{Semaphore, SemaphorePermit};
use tonic::{Request, Response, Status};

pub struct SourceAuthorityService {
    generated_cursors: generated_cursors::Cursors,
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl SourceAuthorityService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        maximum_concurrent: usize,
        cursor: Arc<crate::transport::ReadCursorSeal>,
    ) -> std::io::Result<Self> {
        if maximum_concurrent == 0 || maximum_concurrent > 64 {
            return Err(std::io::Error::other("invalid source authority admission"));
        }
        Ok(Self {
            generated_cursors: generated_cursors::Cursors::new(cursor, maximum_concurrent),
            root,
            clock,
            admission: Arc::new(Semaphore::new(maximum_concurrent)),
        })
    }
    pub fn into_server(self) -> SourceAuthorityTransport<Self> {
        SourceAuthorityTransport::new(self)
    }

    // Authenticate before charging a slot. The dispatch owner holds the
    // borrowed permit until the response is built or the request is dropped.
    fn admit<T>(&self, request: &Request<T>) -> Result<([u8; 32], SemaphorePermit<'_>), Status> {
        let certificate = certificate(request)?;
        let permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("source authority admission"))?;
        Ok((certificate, permit))
    }
}

#[tonic::async_trait]
impl wire::source_authority_service_server::SourceAuthorityService for SourceAuthorityService {
    async fn mutate_source_authority(
        &self,
        request: Request<wire::SourceAuthorityMutationRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        command::mutate(self, certificate, request.into_inner()).await
    }
    async fn resolve_source_authority(
        &self,
        request: Request<wire::ResolveSourceAuthorityRequest>,
    ) -> Result<Response<wire::ResolveSourceAuthorityResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        command::resolve(self, certificate, request.into_inner()).await
    }
    async fn read_catalog_config_transfer(
        &self,
        request: Request<wire::ReadCatalogConfigTransferRequest>,
    ) -> Result<Response<wire::ReadCatalogConfigTransferResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        catalog::read_config_transfer(self, certificate, request.into_inner()).await
    }
    async fn read_source_query_admission(
        &self,
        request: Request<wire::ReadSourceQueryAdmissionRequest>,
    ) -> Result<Response<wire::ReadSourceQueryAdmissionResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        session::read_admission(self, certificate, request.into_inner()).await
    }
    async fn read_current_source_actor(
        &self,
        request: Request<wire::ReadCurrentSourceActorRequest>,
    ) -> Result<Response<wire::ReadCurrentSourceActorResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        session::read_actor(self, certificate, request.into_inner()).await
    }
    async fn read_source_sql_session(
        &self,
        request: Request<wire::ReadSourceSqlSessionRequest>,
    ) -> Result<Response<wire::ReadSourceSqlSessionResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        session::read_sql_session(self, certificate, request.into_inner()).await
    }
    async fn read_source_catalog_acl(
        &self,
        request: Request<wire::ReadSourceCatalogAclRequest>,
    ) -> Result<Response<wire::ReadSourceCatalogAclResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        acl::read(self, certificate, request.into_inner()).await
    }
    async fn read_embedding_models(
        &self,
        request: Request<wire::ReadEmbeddingModelsRequest>,
    ) -> Result<Response<wire::ReadEmbeddingModelsResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        embedding::read(self, certificate, request.into_inner()).await
    }
    async fn read_ai_models(
        &self,
        request: Request<wire::ReadAiModelsRequest>,
    ) -> Result<Response<wire::ReadAiModelsResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        ai_model::read(self, certificate, request.into_inner()).await
    }
    async fn read_realtime_event_publication(
        &self,
        request: Request<wire::ReadRealtimeEventPublicationRequest>,
    ) -> Result<Response<wire::ReadRealtimeEventPublicationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        event_posting::read(self, certificate, request.into_inner()).await
    }

    async fn read_realtime_event_slot(
        &self,
        request: Request<wire::ReadRealtimeEventSlotRequest>,
    ) -> Result<Response<wire::ReadRealtimeEventSlotResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        event_slot::read(self, certificate, request.into_inner()).await
    }

    async fn read_lance_ordinary_slot(
        &self,
        request: Request<wire::ReadLanceOrdinarySlotRequest>,
    ) -> Result<Response<wire::ReadLanceOrdinarySlotResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        lance_ordinary_slot::read(self, certificate, request.into_inner()).await
    }

    async fn read_generated_work(
        &self,
        request: Request<wire::ReadGeneratedWorkRequest>,
    ) -> Result<Response<wire::ReadGeneratedWorkResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        generated::read(self, certificate, request.into_inner()).await
    }

    async fn read_training_dataset(
        &self,
        request: Request<wire::ReadTrainingDatasetRequest>,
    ) -> Result<Response<wire::ReadTrainingDatasetResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        training::read(self, certificate, request.into_inner()).await
    }
    async fn read_feature_catalog(
        &self,
        request: Request<wire::ReadFeatureCatalogRequest>,
    ) -> Result<Response<wire::ReadFeatureCatalogResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        feature::read(self, certificate, request.into_inner()).await
    }

    async fn read_lance_namespace(
        &self,
        request: Request<wire::ReadLanceNamespaceRequest>,
    ) -> Result<Response<wire::ReadLanceNamespaceResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        lance_declaration::namespace(self, certificate, request.into_inner()).await
    }

    async fn read_lance_blob_acceptance(
        &self,
        request: Request<wire::ReadLanceBlobAcceptanceRequest>,
    ) -> Result<Response<wire::ReadLanceBlobAcceptanceResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        lance_declaration::accepted(self, certificate, request.into_inner()).await
    }

    async fn read_lance_declaration(
        &self,
        request: Request<wire::ReadLanceDeclarationRequest>,
    ) -> Result<Response<wire::ReadLanceDeclarationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        lance_declaration::read(self, certificate, request.into_inner(), None).await
    }

    async fn read_lance_maintenance_source(
        &self,
        request: Request<wire::ReadLanceMaintenanceSourceRequest>,
    ) -> Result<Response<wire::ReadLanceDeclarationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        let maintenance = request.into_inner();
        let selection = crate::codec::required(maintenance.selection.clone(), "Lance maintenance target")?;
        lance_declaration::read(self, certificate, selection, Some(maintenance)).await
    }

    async fn read_running_streams(
        &self,
        request: Request<wire::ReadRunningStreamsRequest>,
    ) -> Result<Response<wire::ReadRunningStreamsResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        stream::running(self, certificate, request.into_inner()).await
    }

    async fn read_stream_definitions(
        &self,
        request: Request<wire::ReadStreamDefinitionsRequest>,
    ) -> Result<Response<wire::ReadStreamDefinitionsResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        stream::read(self, certificate, request.into_inner()).await
    }

    async fn read_security_audit(
        &self,
        request: Request<wire::ReadSecurityAuditRequest>,
    ) -> Result<Response<wire::ReadSecurityAuditResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        security_audit::read(self, certificate, request.into_inner()).await
    }
    async fn read_generation(
        &self,
        request: Request<wire::ReadGenerationRequest>,
    ) -> Result<Response<wire::ReadGenerationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        generation::read(self, certificate, request.into_inner()).await
    }
    async fn read_compaction_page(
        &self,
        request: Request<wire::ReadCompactionPageRequest>,
    ) -> Result<Response<wire::ReadCompactionPageResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        compaction::read(self, certificate, request.into_inner()).await
    }
    async fn read_table_maintenance(
        &self,
        request: Request<wire::ReadTableMaintenanceRequest>,
    ) -> Result<Response<wire::ReadTableMaintenanceResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        maintenance::read(self, certificate, request.into_inner()).await
    }
    async fn read_file_registry(
        &self,
        request: Request<wire::ReadFileRegistryRequest>,
    ) -> Result<Response<wire::ReadFileRegistryResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        file::read(self, certificate, request.into_inner()).await
    }
    async fn read_scheduled_quality_rules(
        &self,
        request: Request<wire::ReadScheduledQualityRulesRequest>,
    ) -> Result<Response<wire::ReadScheduledQualityRulesResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        quality::schedule::read(self, certificate, request.into_inner()).await
    }

    async fn read_native_origin_observation(&self, request: Request<wire::ReadNativeOriginObservationRequest>)
        -> Result<Response<wire::ReadNativeOriginObservationResponse>,Status> {
        let (certificate,_permit)=self.admit(&request)?;
        native_origin::read(self,certificate,request.into_inner()).await
    }

    async fn read_iceberg_input(
        &self,
        request: Request<wire::ReadIcebergInputRequest>,
    ) -> Result<Response<wire::ReadIcebergInputResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        iceberg_input::read(self, certificate, request.into_inner()).await
    }

    async fn read_quality_rules(
        &self,
        request: Request<wire::ReadQualityRulesRequest>,
    ) -> Result<Response<wire::ReadQualityRulesResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        quality::read(self, certificate, request.into_inner()).await
    }

    async fn read_write_quality_rules(
        &self,
        request: Request<wire::ReadWriteQualityRulesRequest>,
    ) -> Result<Response<wire::ReadWriteQualityRulesResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        quality::gate::read(self, certificate, request.into_inner()).await
    }

    async fn read_quality_result(
        &self,
        request: Request<wire::ReadQualityResultRequest>,
    ) -> Result<Response<wire::ReadQualityResultResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        quality::result::read(self, certificate, request.into_inner()).await
    }
    async fn read_index_directory(
        &self,
        request: Request<wire::ReadIndexDirectoryRequest>,
    ) -> Result<Response<wire::ReadIndexDirectoryResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        indexing::read(self, certificate, request.into_inner()).await
    }
    async fn read_materialization_publications(
        &self,
        request: Request<wire::ReadMaterializationPublicationsRequest>,
    ) -> Result<Response<wire::ReadMaterializationPublicationsResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        materialization::read(self, certificate, request.into_inner()).await
    }
    async fn read_semantic_view(
        &self,
        request: Request<wire::ReadSemanticViewRequest>,
    ) -> Result<Response<wire::ReadSemanticViewResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        semantic::read(self, certificate, request.into_inner()).await
    }
    async fn read_managed_iceberg_catalog(
        &self,
        request: Request<wire::ReadManagedIcebergCatalogRequest>,
    ) -> Result<Response<wire::ReadManagedIcebergCatalogResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        catalog::read_managed_iceberg(self, certificate, request.into_inner()).await
    }
    async fn register_original_source_task(
        &self,
        request: Request<wire::RegisterOriginalSourceTaskRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        task::register(self, certificate, request.into_inner()).await
    }
    async fn finish_original_source_task(
        &self,
        request: Request<wire::FinishOriginalSourceTaskRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        task::finish(self, certificate, request.into_inner()).await
    }
    async fn advance_original_blob_read_control(&self,request:Request<wire::AdvanceOriginalBlobReadControlRequest>)
        ->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{
        let(certificate,_permit)=self.admit(&request)?;
        task::blob_read_control(self,certificate,request.into_inner()).await
    }
    async fn record_original_stage_result(
        &self,
        request: Request<wire::RecordOriginalStageResultRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        task::stage_result(self, certificate, request.into_inner()).await
    }
}
