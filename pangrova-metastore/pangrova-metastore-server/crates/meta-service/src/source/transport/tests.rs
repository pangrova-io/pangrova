use super::*;
use crate::source::{acl::file_acl_check, task::registration_operation_id};
use meta_protocol::source::publication::MAX_SOURCE_CELL_BYTES;
use prost::Message;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{net::TcpListener, sync::oneshot};
use tonic::{Request, Response, Status};
struct Probe {
    entered: Arc<AtomicUsize>,
    receipt: wire::SourceAuthorityMutationReceipt,
}
#[tonic::async_trait]
impl SourceRpc for Probe {
    async fn mutate_source_authority(
        &self,
        _: Request<wire::SourceAuthorityMutationRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        use wire::source_authority_mutation_response::Result::Receipt;
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::SourceAuthorityMutationResponse {
            result: Some(Receipt(self.receipt.clone())),
        }))
    }
    async fn resolve_source_authority(
        &self,
        _: Request<wire::ResolveSourceAuthorityRequest>,
    ) -> Result<Response<wire::ResolveSourceAuthorityResponse>, Status> {
        use wire::resolve_source_authority_response::Result::Receipt;
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ResolveSourceAuthorityResponse {
            result: Some(Receipt(self.receipt.clone())),
        }))
    }
    async fn read_catalog_config_transfer(
        &self,
        _: Request<wire::ReadCatalogConfigTransferRequest>,
    ) -> Result<Response<wire::ReadCatalogConfigTransferResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_source_query_admission(
        &self,
        _: Request<wire::ReadSourceQueryAdmissionRequest>,
    ) -> Result<Response<wire::ReadSourceQueryAdmissionResponse>, Status> {
        use wire::read_source_query_admission_response::Result::Observation;
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadSourceQueryAdmissionResponse {
            result: Some(Observation(wire::SourceQueryAdmissionObservation {
                tenant: "a".repeat(ORDINARY_BYTES),
                ..Default::default()
            })),
        }))
    }
    async fn read_source_sql_session(
        &self,
        _: Request<wire::ReadSourceSqlSessionRequest>,
    ) -> Result<Response<wire::ReadSourceSqlSessionResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadSourceSqlSessionResponse {
            result: None,
        }))
    }
    async fn read_current_source_actor(
        &self,
        _: Request<wire::ReadCurrentSourceActorRequest>,
    ) -> Result<Response<wire::ReadCurrentSourceActorResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadCurrentSourceActorResponse {
            result: None,
        }))
    }
    async fn read_source_catalog_acl(
        &self,
        _: Request<wire::ReadSourceCatalogAclRequest>,
    ) -> Result<Response<wire::ReadSourceCatalogAclResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadSourceCatalogAclResponse {
            result: None,
        }))
    }
    async fn read_scheduled_quality_rules(
        &self,
        request: Request<wire::ReadScheduledQualityRulesRequest>,
    ) -> Result<Response<wire::ReadScheduledQualityRulesResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let observation = wire::ScheduledQualityRulesObservation {
            holder: request.into_inner().holder,
            observed_ids: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        };
        Ok(Response::new(wire::ReadScheduledQualityRulesResponse {
            result: Some(
                wire::read_scheduled_quality_rules_response::Result::Observation(observation),
            ),
        }))
    }
    async fn read_native_origin_observation(&self, _: Request<wire::ReadNativeOriginObservationRequest>)
        ->Result<Response<wire::ReadNativeOriginObservationResponse>,Status>{
        self.entered.fetch_add(1,Ordering::SeqCst);
        Ok(Response::new(wire::ReadNativeOriginObservationResponse{result:None}))
    }
    async fn read_iceberg_input(
        &self,
        request: Request<wire::ReadIcebergInputRequest>,
    ) -> Result<Response<wire::ReadIcebergInputResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let observation = wire::IcebergInputObservation {
            selection: Some(request.into_inner()),
            canonical_metadata_ref: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        };
        Ok(Response::new(wire::ReadIcebergInputResponse {
            result: Some(wire::read_iceberg_input_response::Result::Observation(
                observation,
            )),
        }))
    }

    async fn read_quality_rules(
        &self,
        _: Request<wire::ReadQualityRulesRequest>,
    ) -> Result<Response<wire::ReadQualityRulesResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadQualityRulesResponse {
            result: None,
        }))
    }

    async fn read_write_quality_rules(
        &self,
        _: Request<wire::ReadWriteQualityRulesRequest>,
    ) -> Result<Response<wire::ReadWriteQualityRulesResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadWriteQualityRulesResponse {
            result: None,
        }))
    }

    async fn read_quality_result(
        &self,
        _: Request<wire::ReadQualityResultRequest>,
    ) -> Result<Response<wire::ReadQualityResultResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadQualityResultResponse {
            result: None,
        }))
    }
    async fn read_index_directory(
        &self,
        _: Request<wire::ReadIndexDirectoryRequest>,
    ) -> Result<Response<wire::ReadIndexDirectoryResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadIndexDirectoryResponse {
            result: None,
        }))
    }
    async fn read_materialization_publications(
        &self,
        _: Request<wire::ReadMaterializationPublicationsRequest>,
    ) -> Result<Response<wire::ReadMaterializationPublicationsResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(
            wire::ReadMaterializationPublicationsResponse { result: None },
        ))
    }
    async fn read_semantic_view(
        &self,
        _: Request<wire::ReadSemanticViewRequest>,
    ) -> Result<Response<wire::ReadSemanticViewResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadSemanticViewResponse {
            result: None,
        }))
    }
    async fn read_managed_iceberg_catalog(
        &self,
        _: Request<wire::ReadManagedIcebergCatalogRequest>,
    ) -> Result<Response<wire::ReadManagedIcebergCatalogResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadManagedIcebergCatalogResponse {
            result: None,
        }))
    }
    async fn register_original_source_task(
        &self,
        _: Request<wire::RegisterOriginalSourceTaskRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::SourceAuthorityMutationResponse {
            result: None,
        }))
    }
    async fn finish_original_source_task(
        &self,
        _: Request<wire::FinishOriginalSourceTaskRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::SourceAuthorityMutationResponse {
            result: None,
        }))
    }
    async fn advance_original_blob_read_control(&self,_:Request<wire::AdvanceOriginalBlobReadControlRequest>)
        ->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{
        Err(Status::unimplemented("transport only"))
    }
    async fn record_original_stage_result(
        &self,
        _: Request<wire::RecordOriginalStageResultRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::SourceAuthorityMutationResponse {
            result: None,
        }))
    }
    async fn read_embedding_models(
        &self,
        _: Request<wire::ReadEmbeddingModelsRequest>,
    ) -> Result<Response<wire::ReadEmbeddingModelsResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_ai_models(
        &self,
        _: Request<wire::ReadAiModelsRequest>,
    ) -> Result<Response<wire::ReadAiModelsResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_realtime_event_publication(
        &self,
        _: Request<wire::ReadRealtimeEventPublicationRequest>,
    ) -> Result<Response<wire::ReadRealtimeEventPublicationResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_realtime_event_slot(
        &self,
        _: Request<wire::ReadRealtimeEventSlotRequest>,
    ) -> Result<Response<wire::ReadRealtimeEventSlotResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_training_dataset(
        &self,
        _: Request<wire::ReadTrainingDatasetRequest>,
    ) -> Result<Response<wire::ReadTrainingDatasetResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_feature_catalog(
        &self,
        _: Request<wire::ReadFeatureCatalogRequest>,
    ) -> Result<Response<wire::ReadFeatureCatalogResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_lance_maintenance_source(
        &self,
        _: Request<wire::ReadLanceMaintenanceSourceRequest>,
    ) -> Result<Response<wire::ReadLanceDeclarationResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_lance_namespace(
        &self,
        _: Request<wire::ReadLanceNamespaceRequest>,
    ) -> Result<Response<wire::ReadLanceNamespaceResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_lance_blob_acceptance(
        &self,
        _: Request<wire::ReadLanceBlobAcceptanceRequest>,
    ) -> Result<Response<wire::ReadLanceBlobAcceptanceResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_lance_declaration(
        &self,
        _: Request<wire::ReadLanceDeclarationRequest>,
    ) -> Result<Response<wire::ReadLanceDeclarationResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_lance_ordinary_slot(
        &self,
        _: Request<wire::ReadLanceOrdinarySlotRequest>,
    ) -> Result<Response<wire::ReadLanceOrdinarySlotResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_generated_work(
        &self,
        _: Request<wire::ReadGeneratedWorkRequest>,
    ) -> Result<Response<wire::ReadGeneratedWorkResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_running_streams(
        &self,
        _: Request<wire::ReadRunningStreamsRequest>,
    ) -> Result<Response<wire::ReadRunningStreamsResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_stream_definitions(
        &self,
        _: Request<wire::ReadStreamDefinitionsRequest>,
    ) -> Result<Response<wire::ReadStreamDefinitionsResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }

    async fn read_security_audit(
        &self,
        _: Request<wire::ReadSecurityAuditRequest>,
    ) -> Result<Response<wire::ReadSecurityAuditResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_generation(
        &self,
        _: Request<wire::ReadGenerationRequest>,
    ) -> Result<Response<wire::ReadGenerationResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_compaction_page(
        &self,
        _: Request<wire::ReadCompactionPageRequest>,
    ) -> Result<Response<wire::ReadCompactionPageResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_table_maintenance(
        &self,
        _: Request<wire::ReadTableMaintenanceRequest>,
    ) -> Result<Response<wire::ReadTableMaintenanceResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_file_registry(
        &self,
        _: Request<wire::ReadFileRegistryRequest>,
    ) -> Result<Response<wire::ReadFileRegistryResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
}

async fn serve_probe(
    entered: &Arc<AtomicUsize>,
    receipt: wire::SourceAuthorityMutationReceipt,
    max_request: usize,
) -> (
    wire::source_authority_service_client::SourceAuthorityServiceClient<tonic::transport::Channel>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SourceAuthorityTransport::new(Probe {
                entered: entered.clone(),
                receipt,
            }))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            ),
    );
    let client = wire::source_authority_service_client::SourceAuthorityServiceClient::connect(
        format!("http://{address}"),
    )
    .await
    .unwrap()
    .max_encoding_message_size(max_request);
    (client, stop, task)
}

fn large_profile_receipt() -> wire::SourceAuthorityMutationReceipt {
    use meta_protocol::source::file::{
        storage_profile_incarnation, FileStorageType, StorageProfileDefinition,
        StorageProfileState, MAX_PROFILE_OPTION_VALUE_BYTES,
    };
    use meta_protocol::source::publication::{SourceAuthorityReceipt, SourceOutcome};

    let operation_id = b"profile-op";
    let profile = StorageProfileState {
        definition: StorageProfileDefinition {
            name: "media".into(),
            storage_type: FileStorageType::S3,
            bucket: "bucket".into(),
            prefix: "prefix".into(),
            endpoint: "https://s3.example".into(),
            region: "us".into(),
            options: (0..9)
                .map(|i| {
                    (
                        format!("option-{i}"),
                        "a".repeat(MAX_PROFILE_OPTION_VALUE_BYTES),
                    )
                })
                .collect(),
        },
        incarnation_id: storage_profile_incarnation(operation_id),
        revision: 1,
    };
    let receipt = SourceAuthorityReceipt {
        operation_id: operation_id.to_vec(),
        intent_sha256: [1; 32],
        absolute_deadline: meta_protocol::command::InstantValue {
            epoch_second: 100,
            nano: 0,
        },
        applied_revision: 2,
        outcome: SourceOutcome::StorageProfile {
            action: 1,
            changed: true,
            profile: Some(Box::new(profile)),
        },
    };
    // A real profile accepted by the 32 KiB receipt budget can exceed the ordinary reply cap.
    receipt.encode(32 * 1024).unwrap();
    let wire = crate::source::codec::receipt(receipt).unwrap();
    assert!(wire.encoded_len() > ORDINARY_BYTES);
    wire
}

#[tokio::test]
async fn source_mutation_and_resolution_deliver_large_profile_receipt() {
    use wire::resolve_source_authority_response::Result::Receipt as Resolved;
    use wire::source_authority_mutation_response::Result::Receipt as Mutated;

    let entered = Arc::new(AtomicUsize::new(0));
    let receipt = large_profile_receipt();
    let (mut client, stop, task) = serve_probe(&entered, receipt.clone(), ORDINARY_BYTES).await;
    let original = wire::SourceAuthorityMutationRequest {
        operation_id: receipt.operation_id.clone(),
        intent_sha256: receipt.intent_sha256.clone(),
        absolute_deadline: receipt.original_deadline,
        ..Default::default()
    };
    let mutation = client.mutate_source_authority(original.clone()).await;
    let status = client
        .resolve_source_authority(wire::ResolveSourceAuthorityRequest {
            original: Some(original),
            status_deadline: receipt.original_deadline,
            ..Default::default()
        })
        .await;
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    assert_eq!(
        mutation.unwrap().into_inner().result,
        Some(Mutated(receipt.clone()))
    );
    assert_eq!(status.unwrap().into_inner().result, Some(Resolved(receipt)));
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_receipt_and_ordinary_reply_limits_are_distinct() {
    let entered = Arc::new(AtomicUsize::new(0));
    let limit = MAX_SOURCE_CELL_BYTES + 4096;
    for size in [limit, limit + 1] {
        // One tag and a three-byte length for each of the two nested length-delimited fields.
        let receipt = wire::SourceAuthorityMutationReceipt {
            operation_id: vec![1; size - 8],
            ..Default::default()
        };
        let (mut client, stop, task) = serve_probe(&entered, receipt, ORDINARY_BYTES).await;
        let mutation = client
            .mutate_source_authority(wire::SourceAuthorityMutationRequest::default())
            .await;
        let status = client
            .resolve_source_authority(wire::ResolveSourceAuthorityRequest::default())
            .await;
        if size == limit {
            assert_eq!(mutation.unwrap().into_inner().encoded_len(), size);
            assert_eq!(status.unwrap().into_inner().encoded_len(), size);
        } else {
            assert_eq!(mutation.unwrap_err().code(), tonic::Code::OutOfRange);
            assert_eq!(status.unwrap_err().code(), tonic::Code::OutOfRange);
        }
        let ordinary = client
            .read_source_query_admission(wire::ReadSourceQueryAdmissionRequest::default())
            .await;
        assert_eq!(ordinary.unwrap_err().code(), tonic::Code::OutOfRange);
        drop(client);
        let _ = stop.send(());
        task.await.unwrap().unwrap();
    }
    assert_eq!(entered.load(Ordering::SeqCst), 6);
}

#[tokio::test]
async fn source_self_actor_ordinary_limit_precedes_generated_handler() {
    let entered = Arc::new(AtomicUsize::new(0));
    let (mut client, stop, task) = serve_probe(
        &entered,
        Default::default(),
        MAX_SOURCE_COMMAND_BYTES + 4096,
    )
    .await;
    let large = wire::ReadCurrentSourceActorRequest {
        route: Some(wire::ReadRoute {
            scope_id: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        }),
        ..Default::default()
    };
    let status = client.read_current_source_actor(large).await.unwrap_err();
    assert!(matches!(
        status.code(),
        tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
    ));
    assert_eq!(entered.load(Ordering::SeqCst), 0);
    client
        .read_current_source_actor(wire::ReadCurrentSourceActorRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    let oversized = wire::ReadSourceSqlSessionRequest {
        tenant: "a".repeat(ORDINARY_BYTES + 1),
        ..Default::default()
    };
    let status = client.read_source_sql_session(oversized).await.unwrap_err();
    assert!(matches!(
        status.code(),
        tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
    ));
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    client
        .read_source_sql_session(wire::ReadSourceSqlSessionRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    let oversized_catalog = wire::ReadSourceCatalogAclRequest {
        tenant: "a".repeat(ORDINARY_BYTES + 1),
        ..Default::default()
    };
    let status = client
        .read_source_catalog_acl(oversized_catalog)
        .await
        .unwrap_err();
    assert!(matches!(
        status.code(),
        tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
    ));
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    client
        .read_source_catalog_acl(wire::ReadSourceCatalogAclRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 3);
    let oversized_iceberg = wire::ReadManagedIcebergCatalogRequest {
        route: Some(wire::ReadRoute {
            scope_id: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        }),
        ..Default::default()
    };
    let status = client
        .read_managed_iceberg_catalog(oversized_iceberg)
        .await
        .unwrap_err();
    assert!(matches!(
        status.code(),
        tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
    ));
    assert_eq!(entered.load(Ordering::SeqCst), 3);
    client
        .read_managed_iceberg_catalog(wire::ReadManagedIcebergCatalogRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 4);
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}
#[tokio::test]
async fn native_origin_read_is_bounded_before_dispatch_and_is_not_an_installed_receipt() {
    let entered = Arc::new(AtomicUsize::new(0));
    let (mut client, stop, task) = serve_probe(&entered, Default::default(), ORIGIN_OBSERVER_REPLY_BYTES).await;
    let oversized = wire::ReadNativeOriginObservationRequest {
        reserved_observation_sha256: vec![1; ORIGIN_OBSERVER_REQUEST_BYTES + 1],
        ..Default::default()
    };
    let status = client.read_native_origin_observation(oversized).await.unwrap_err();
    assert!(matches!(status.code(), tonic::Code::OutOfRange | tonic::Code::ResourceExhausted));
    assert_eq!(entered.load(Ordering::SeqCst), 0);
    let reply = client.read_native_origin_observation(wire::ReadNativeOriginObservationRequest::default()).await.unwrap().into_inner();
    assert!(reply.result.is_none()); // This probe is not capable of authorizing any observation.
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}
#[test]
fn original_task_operation_id_binds_the_complete_unmodified_request() {
    let mut request = wire::RegisterOriginalSourceTaskRequest {
        execution_id: "execution".into(),
        task_id: "task".into(),
        worker_id: "worker".into(),
        task_request: vec![1, 2, 3],
        admission_seal: vec![4, 5],
        original_write_binding: vec![6, 7],
        authorization_receipt_sha256: vec![8; 32],
        route: Some(wire::ReadRoute {
            scope_id: vec![9; 8],
            directory_revision: Some(4),
            ..Default::default()
        }),
        ..Default::default()
    };
    let expected = {
        let mut digest = Sha256::new();
        digest.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0");
        digest.update(request.encode_to_vec());
        let v: [u8; 32] = digest.finalize().into();
        v
    };
    assert_eq!(registration_operation_id(&request), expected);
    request.execution_id = "other".into();
    assert_ne!(registration_operation_id(&request), expected);
}
#[tokio::test]
async fn original_task_registration_routes_exact_bound_and_rejects_oversize() {
    let entered = Arc::new(AtomicUsize::new(0));
    let (mut client, stop, task) = serve_probe(
        &entered,
        Default::default(),
        MAX_REGISTER_ORIGINAL_TASK_BYTES + 1024 * 1024,
    )
    .await;
    let ordinary = wire::RegisterOriginalSourceTaskRequest {
        task_request: vec![1; 32 * 1024],
        ..Default::default()
    };
    client
        .register_original_source_task(ordinary)
        .await
        .unwrap();
    assert_eq!(
        entered.load(Ordering::SeqCst),
        1,
        "register path accepts its larger exact body"
    );
    let oversized = wire::RegisterOriginalSourceTaskRequest {
        task_request: vec![1; MAX_REGISTER_ORIGINAL_TASK_BYTES],
        ..Default::default()
    };
    let status = client
        .register_original_source_task(oversized)
        .await
        .unwrap_err();
    assert_ne!(status.code(), tonic::Code::Ok);
    assert_eq!(
        entered.load(Ordering::SeqCst),
        1,
        "oversize register body never enters handler"
    );
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}

#[test]
fn file_acl_check_requires_exact_original_target_shapes() {
    let stage = file_acl_check(&wire::SourceFileAclCheck {
        privilege: "READ_STAGE".into(),
        object: 2,
        catalog: Some("lake".into()),
        schema: Some("raw".into()),
        name: Some("events".into()),
    })
    .unwrap();
    assert_eq!(stage.privilege, "READ_STAGE");
    assert_eq!(stage.object, meta_raft::replica::FileAclObject::Stage);
    let create = file_acl_check(&wire::SourceFileAclCheck {
        privilege: "CREATE_STAGE".into(),
        object: 2,
        catalog: Some("lake".into()),
        schema: Some("raw".into()),
        name: None,
    })
    .unwrap();
    assert!(create.name.is_none());
    let profile = file_acl_check(&wire::SourceFileAclCheck {
        privilege: "VIEW_STORAGE_PROFILE".into(),
        object: 3,
        catalog: None,
        schema: None,
        name: Some("media".into()),
    })
    .unwrap();
    assert_eq!(
        profile.object,
        meta_raft::replica::FileAclObject::StorageProfile
    );
    for bad in [
        wire::SourceFileAclCheck {
            privilege: "READ_STAGE".into(),
            object: 2,
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            name: None,
        },
        wire::SourceFileAclCheck {
            privilege: "CREATE_STAGE".into(),
            object: 2,
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            name: Some("events".into()),
        },
        wire::SourceFileAclCheck {
            privilege: "READ_VOLUME".into(),
            object: 1,
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            name: Some("*".into()),
        },
        wire::SourceFileAclCheck {
            privilege: "SELECT".into(),
            object: 2,
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            name: Some("events".into()),
        },
        wire::SourceFileAclCheck {
            privilege: "READ_STORAGE_PROFILE".into(),
            object: 3,
            catalog: Some("media".into()),
            schema: None,
            name: Some("media".into()),
        },
        wire::SourceFileAclCheck {
            privilege: "READ_STORAGE_PROFILE".into(),
            object: 9,
            catalog: None,
            schema: None,
            name: Some("media".into()),
        },
    ] {
        assert!(
            file_acl_check(&bad).is_err(),
            "unexpected accepted file ACL check: {bad:?}"
        );
    }
}

#[tokio::test]
async fn scheduled_quality_uses_bounded_request_and_quality_response_limits() {
    let entered = Arc::new(AtomicUsize::new(0));
    let (mut client, stop, task) =
        serve_probe(&entered, Default::default(), ORDINARY_BYTES * 2).await;
    let oversized_result = wire::ReadQualityResultRequest {
        execution_id: "q".repeat(ORDINARY_BYTES),
        ..Default::default()
    };
    assert_eq!(
        client
            .read_quality_result(oversized_result)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::OutOfRange
    );
    assert_eq!(entered.load(Ordering::SeqCst), 0);
    let request = |size| wire::ReadScheduledQualityRulesRequest {
        route: Some(wire::ReadRoute {
            group_id: vec![1; size],
            ..Default::default()
        }),
        ..Default::default()
    };
    let reply = client
        .read_scheduled_quality_rules(request(1))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.encoded_len() > ORDINARY_BYTES);
    let oversized = client
        .read_scheduled_quality_rules(request(ORDINARY_BYTES))
        .await
        .unwrap_err();
    assert_eq!(oversized.code(), tonic::Code::OutOfRange);
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn iceberg_selection_echoes_the_request_and_rejects_oversize_before_dispatch() {
    let entered = Arc::new(AtomicUsize::new(0));
    let (mut client, stop, task) =
        serve_probe(&entered, Default::default(), ORDINARY_BYTES * 2).await;
    let request = wire::ReadIcebergInputRequest {
        tenant: "tenant".into(),
        table: "table".into(),
        ..Default::default()
    };
    let reply = client
        .read_iceberg_input(request.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(reply.encoded_len() > ORDINARY_BYTES);
    let Some(wire::read_iceberg_input_response::Result::Observation(observation)) = reply.result
    else {
        panic!("missing selection");
    };
    assert_eq!(observation.selection, Some(request));
    let large = wire::ReadIcebergInputRequest {
        tenant: "x".repeat(ORDINARY_BYTES),
        ..Default::default()
    };
    let rejected = client.read_iceberg_input(large).await.unwrap_err();
    assert_eq!(rejected.code(), tonic::Code::OutOfRange);
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}
