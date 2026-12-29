//! Sole typed original source RPC. No caller-supplied accepted actor/current
//! clock/activation or archive proof. An entered response is emitted only by
//! the genuinely new original operation; exact receipt replay cannot reenter.

mod acl;
mod bootstrap;
mod catalog;
mod codec;
mod command;
mod embedding;
mod event_slot;
mod file;
mod iceberg_input;
mod indexing;
mod materialization;
mod quality;
mod security_audit;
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
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl SourceAuthorityService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        maximum_concurrent: usize,
    ) -> std::io::Result<Self> {
        if maximum_concurrent == 0 || maximum_concurrent > 64 {
            return Err(std::io::Error::other("invalid source authority admission"));
        }
        Ok(Self {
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
    async fn read_realtime_event_slot(
        &self,
        request: Request<wire::ReadRealtimeEventSlotRequest>,
    ) -> Result<Response<wire::ReadRealtimeEventSlotResponse>, Status> {
        let (certificate, _permit) = self.admit(&request)?;
        event_slot::read(self, certificate, request.into_inner()).await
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
}
