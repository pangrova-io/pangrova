use super::*;
use crate::source::{acl::file_acl_check, task::registration_operation_id};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{net::TcpListener, sync::oneshot};
use tonic::{Request, Response, Status};
struct Probe {
    entered: Arc<AtomicUsize>,
}
#[tonic::async_trait]
impl SourceRpc for Probe {
    async fn mutate_source_authority(
        &self,
        _: Request<wire::SourceAuthorityMutationRequest>,
    ) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn resolve_source_authority(
        &self,
        _: Request<wire::ResolveSourceAuthorityRequest>,
    ) -> Result<Response<wire::ResolveSourceAuthorityResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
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
        Err(Status::unimplemented("transport probe only"))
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
    async fn read_file_registry(
        &self,
        _: Request<wire::ReadFileRegistryRequest>,
    ) -> Result<Response<wire::ReadFileRegistryResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
}
#[tokio::test]
async fn source_self_actor_ordinary_limit_precedes_generated_handler() {
    let entered = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SourceAuthorityTransport::new(Probe {
                entered: entered.clone(),
            }))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            ),
    );
    let mut client = wire::source_authority_service_client::SourceAuthorityServiceClient::connect(
        format!("http://{address}"),
    )
    .await
    .unwrap()
    .max_encoding_message_size(MAX_SOURCE_COMMAND_BYTES + 4096);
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
#[test]
fn original_task_operation_id_binds_the_complete_unmodified_request() {
    use prost::Message;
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SourceAuthorityTransport::new(Probe {
                entered: entered.clone(),
            }))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            ),
    );
    let mut client = wire::source_authority_service_client::SourceAuthorityServiceClient::connect(
        format!("http://{address}"),
    )
    .await
    .unwrap()
    .max_encoding_message_size(MAX_REGISTER_ORIGINAL_TASK_BYTES + 1024 * 1024);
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
    assert_eq!(stage.object, meta_raft::state_machine::FileAclObject::Stage);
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
        meta_raft::state_machine::FileAclObject::StorageProfile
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
