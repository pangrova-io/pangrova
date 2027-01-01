//! Apply each exact method's request and reply bounds before entering the service.
use meta_protocol::{rpc as wire, source::publication::MAX_SOURCE_COMMAND_BYTES};
use std::sync::Arc;
pub const MAX_CATALOG_ACL_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_REGISTER_ORIGINAL_TASK_BYTES: usize =
    meta_protocol::rpc::protobuf::MAX_WIRE_BYTES;
// The exact original typed source intents may require the existing source body
// limit. TLS self identity is a small ordinary request, and is bounded by the
// generated decoder before message allocation/handler entry instead.
use std::{
    convert::Infallible,
    task::{Context, Poll},
};
use tonic::{
    body::Body as TonicBody,
    codegen::{http, Body, BoxFuture, Service, StdError},
    server::NamedService,
};
use wire::source_authority_service_server::{
    SourceAuthorityService as SourceRpc, SourceAuthorityServiceServer,
};
const MUTATE_PATH: &str = "/pangrova.protocol.meta.v1.SourceAuthorityService/MutateSourceAuthority";
const RESOLVE_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ResolveSourceAuthority";
const SELF_ACTOR_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadCurrentSourceActor";
const EMBEDDING_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadEmbeddingModels";
const AI_MODEL_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadAiModels";
const EVENT_POSTING_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadRealtimeEventPublication";
const EVENT_SLOT_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadRealtimeEventSlot";
const LANCE_ORDINARY_SLOT_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadLanceOrdinarySlot";
const GENERATED_WORK_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadGeneratedWork";
const TRAINING_DATASET_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadTrainingDataset";
const FEATURE_CATALOG_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadFeatureCatalog";
const LANCE_MAINTENANCE_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadLanceMaintenanceSource";
const LANCE_NAMESPACE_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadLanceNamespace";
const LANCE_BLOB_ACCEPTANCE_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadLanceBlobAcceptance";
const LANCE_DECLARATION_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadLanceDeclaration";
const RUNNING_STREAMS_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadRunningStreams";
const STREAM_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadStreamDefinitions";
const SECURITY_AUDIT_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSecurityAudit";
const GENERATION_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadGeneration";
const COMPACTION_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadCompactionPage";
const MAINTENANCE_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadTableMaintenance";
const FILE_REGISTRY_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadFileRegistry";
const SQL_SESSION_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSourceSqlSession";
const CATALOG_ACL_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSourceCatalogAcl";
const ORIGIN_OBSERVER_REQUEST_BYTES: usize = 4096;
const ORIGIN_OBSERVER_REPLY_BYTES: usize = 64 * 1024;
const NATIVE_ORIGIN_OBSERVATION_PATH: &str = "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadNativeOriginObservation";
const MANAGED_ICEBERG_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadManagedIcebergCatalog";
pub(super) const MAX_MANAGED_ICEBERG_RESPONSE_BYTES: usize =
    meta_protocol::managed::iceberg::MAX_MANAGED_ICEBERG_RESPONSE_BYTES;
const SCHEDULED_QUALITY_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadScheduledQualityRules";
const ICEBERG_INPUT_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadIcebergInput";
const QUALITY_RESULT_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadQualityResult";
const WRITE_QUALITY_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadWriteQualityRules";
const QUALITY_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadQualityRules";
pub(super) const QUALITY_RESPONSE_BYTES: usize = 1024 * 1024;
const INDEX_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadIndexDirectory";
const MATERIALIZATION_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadMaterializationPublications";
const SEMANTIC_READ_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/ReadSemanticView";
pub(super) const SEMANTIC_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const STAGE_RESULT_PATH: &str = "/pangrova.protocol.meta.v1.SourceAuthorityService/RecordOriginalStageResult";
const FINISH_TASK_PATH: &str = "/pangrova.protocol.meta.v1.SourceAuthorityService/FinishOriginalSourceTask";
const REGISTER_TASK_PATH: &str =
    "/pangrova.protocol.meta.v1.SourceAuthorityService/RegisterOriginalSourceTask";
pub(super) const ORDINARY_BYTES: usize = 16 * 1024;
pub(super) const SOURCE_REQUEST_BYTES: usize = MAX_SOURCE_COMMAND_BYTES + 4096;
// Mutation and resolution return the same persisted SourceAuthorityReceipt.
// Its codec allows a full source cell. Reserve 4 KiB for protobuf framing,
// including the nested tags and lengths of up to 64 storage profile options.
const RECEIPT_REPLY_BYTES: usize = meta_protocol::source::publication::MAX_SOURCE_CELL_BYTES + 4096;
const FILE_REGISTRY_REPLY_BYTES: usize = 4 * 1024 * 1024 + 64 * 1024;
pub struct SourceAuthorityTransport<T: SourceRpc> {
    ordinary: SourceAuthorityServiceServer<T>,
    stream: SourceAuthorityServiceServer<T>,
    security_audit: SourceAuthorityServiceServer<T>,
    file_registry: SourceAuthorityServiceServer<T>,
    source: SourceAuthorityServiceServer<T>,
    receipt: SourceAuthorityServiceServer<T>,
    status: SourceAuthorityServiceServer<T>,
    catalog_acl: SourceAuthorityServiceServer<T>,
    quality: SourceAuthorityServiceServer<T>,
    semantic: SourceAuthorityServiceServer<T>,
    origin_observer: SourceAuthorityServiceServer<T>,
    managed_iceberg: SourceAuthorityServiceServer<T>,
    register: SourceAuthorityServiceServer<T>,
}
impl<T: SourceRpc> Clone for SourceAuthorityTransport<T> {
    fn clone(&self) -> Self {
        Self {
            ordinary: self.ordinary.clone(),
            file_registry: self.file_registry.clone(),
            stream: self.stream.clone(),
            security_audit: self.security_audit.clone(),
            source: self.source.clone(),
            receipt: self.receipt.clone(),
            status: self.status.clone(),
            catalog_acl: self.catalog_acl.clone(),
            quality: self.quality.clone(),
            semantic: self.semantic.clone(),
            origin_observer: self.origin_observer.clone(),
            managed_iceberg: self.managed_iceberg.clone(),
            register: self.register.clone(),
        }
    }
}
impl<T: SourceRpc> SourceAuthorityTransport<T> {
    pub fn new(service: T) -> Self {
        let inner = Arc::new(service);
        Self {
            ordinary: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
            stream: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(512 * 1024),
            security_audit: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(512 * 1024),
            file_registry: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(FILE_REGISTRY_REPLY_BYTES),
            source: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(SOURCE_REQUEST_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
            // One maximum-size original task, plus its nested protobuf tag and independent deadline.
            status: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(MAX_REGISTER_ORIGINAL_TASK_BYTES + 32)
                .max_encoding_message_size(RECEIPT_REPLY_BYTES),
            receipt: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(SOURCE_REQUEST_BYTES)
                .max_encoding_message_size(RECEIPT_REPLY_BYTES),
            catalog_acl: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(MAX_CATALOG_ACL_RESPONSE_BYTES),
            quality: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(QUALITY_RESPONSE_BYTES),
            semantic: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(SEMANTIC_RESPONSE_BYTES),
            origin_observer: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORIGIN_OBSERVER_REQUEST_BYTES)
                .max_encoding_message_size(ORIGIN_OBSERVER_REPLY_BYTES),
            managed_iceberg: SourceAuthorityServiceServer::from_arc(inner.clone())
                .max_decoding_message_size(ORDINARY_BYTES)
                .max_encoding_message_size(MAX_MANAGED_ICEBERG_RESPONSE_BYTES),
            register: SourceAuthorityServiceServer::from_arc(inner)
                .max_decoding_message_size(MAX_REGISTER_ORIGINAL_TASK_BYTES)
                .max_encoding_message_size(ORDINARY_BYTES),
        }
    }
}
impl<T: SourceRpc> NamedService for SourceAuthorityTransport<T> {
    const NAME: &'static str = <SourceAuthorityServiceServer<T> as NamedService>::NAME;
}
impl<T: SourceRpc, B> Service<http::Request<B>> for SourceAuthorityTransport<T>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<TonicBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let service = match req.uri().path() {
            MUTATE_PATH => &mut self.receipt,
            RESOLVE_PATH => &mut self.status,
            EMBEDDING_READ_PATH | AI_MODEL_READ_PATH | SECURITY_AUDIT_READ_PATH | COMPACTION_READ_PATH | MAINTENANCE_READ_PATH => {
                &mut self.security_audit
            }
            EVENT_SLOT_PATH | EVENT_POSTING_PATH | RUNNING_STREAMS_PATH | STREAM_READ_PATH | GENERATED_WORK_PATH
            | GENERATION_PATH | TRAINING_DATASET_PATH | FEATURE_CATALOG_PATH => {
                &mut self.stream
            }
            FILE_REGISTRY_READ_PATH => &mut self.file_registry,
            SELF_ACTOR_PATH
            | SQL_SESSION_READ_PATH
            | QUALITY_RESULT_PATH
            | LANCE_NAMESPACE_PATH
            | LANCE_BLOB_ACCEPTANCE_PATH
            | LANCE_DECLARATION_PATH
            | LANCE_ORDINARY_SLOT_PATH => &mut self.ordinary,
            CATALOG_ACL_READ_PATH | LANCE_MAINTENANCE_PATH => &mut self.catalog_acl,
            ICEBERG_INPUT_PATH
            | QUALITY_READ_PATH
            | WRITE_QUALITY_READ_PATH
            | SCHEDULED_QUALITY_READ_PATH => &mut self.quality,
            INDEX_READ_PATH | MATERIALIZATION_READ_PATH | SEMANTIC_READ_PATH => &mut self.semantic,
            NATIVE_ORIGIN_OBSERVATION_PATH => &mut self.origin_observer,
            MANAGED_ICEBERG_READ_PATH => &mut self.managed_iceberg,
            REGISTER_TASK_PATH | FINISH_TASK_PATH | STAGE_RESULT_PATH => &mut self.register,
            _ => &mut self.source,
        };
        service.call(req)
    }
}

#[cfg(test)]
mod tests;
