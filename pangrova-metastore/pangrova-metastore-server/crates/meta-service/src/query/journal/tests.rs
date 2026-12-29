use super::transport::{COMMAND_BYTES, FRAME_BYTES};
use super::*;
use crate::transport::ORDINARY_WIRE_BYTES as ORDINARY_BYTES;
use meta_protocol::rpc::query_journal_service_server::QueryJournalService as JournalRpc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{net::TcpListener, sync::oneshot};
struct Probe {
    entered: Arc<AtomicUsize>,
}
#[tonic::async_trait]
impl JournalRpc for Probe {
    async fn mutate_query_journal(
        &self,
        _: Request<wire::QueryJournalMutationRequest>,
    ) -> Result<Response<wire::QueryJournalMutationResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::QueryJournalMutationResponse {
            result: None,
        }))
    }
    async fn resolve_query_journal(
        &self,
        _: Request<wire::ResolveQueryJournalRequest>,
    ) -> Result<Response<wire::ResolveQueryJournalResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_lineage_delivery(
        &self,
        _: Request<wire::ReadLineageDeliveryRequest>,
    ) -> Result<Response<wire::ReadLineageDeliveryResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn list_query_terminal_audits(
        &self,
        _: Request<wire::ListQueryTerminalAuditsRequest>,
    ) -> Result<Response<wire::ListQueryTerminalAuditsResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_query_journal_acceptance(
        &self,
        _: Request<wire::ReadQueryJournalAcceptanceRequest>,
    ) -> Result<Response<wire::ReadQueryJournalAcceptanceResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_query_journal_transfer(
        &self,
        _: Request<wire::ReadQueryJournalTransferRequest>,
    ) -> Result<Response<wire::ReadQueryJournalTransferResponse>, Status> {
        Err(Status::unimplemented("transport probe only"))
    }
    async fn read_query_journal_accepted_frame(
        &self,
        _: Request<wire::ReadQueryJournalAcceptedFrameRequest>,
    ) -> Result<Response<wire::ReadQueryJournalAcceptedFrameResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadQueryJournalAcceptedFrameResponse {
            result: None,
        }))
    }
    async fn read_current_journal_provider_actor(
        &self,
        _: Request<wire::ReadCurrentJournalProviderActorRequest>,
    ) -> Result<Response<wire::ReadCurrentSourceActorResponse>, Status> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::ReadCurrentSourceActorResponse {
            result: None,
        }))
    }
}
#[tokio::test]
async fn journal_exact_method_limits_precede_generated_handler() {
    let entered = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(QueryJournalTransport::new(Probe {
                entered: entered.clone(),
            }))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = stopped.await;
                },
            ),
    );
    let mut client = wire::query_journal_service_client::QueryJournalServiceClient::connect(
        format!("http://{address}"),
    )
    .await
    .unwrap()
    .max_encoding_message_size(COMMAND_BYTES + 4096);
    let denied = |status: Status| {
        assert!(matches!(
            status.code(),
            tonic::Code::OutOfRange | tonic::Code::ResourceExhausted
        ))
    };
    let oversized = wire::ReadCurrentJournalProviderActorRequest {
        execution_route: Some(wire::ReadRoute {
            scope_id: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        }),
        ..Default::default()
    };
    denied(
        client
            .read_current_journal_provider_actor(oversized)
            .await
            .unwrap_err(),
    );
    assert_eq!(entered.load(Ordering::SeqCst), 0);
    client.read_current_journal_provider_actor(wire::ReadCurrentJournalProviderActorRequest::default()).await.unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    let oversized = wire::ReadQueryJournalAcceptedFrameRequest {
        original_claim: Some(wire::QueryJournalAcceptedFrameClaim {
            sealed_token: vec![1; FRAME_BYTES + 1],
            ..Default::default()
        }),
        ..Default::default()
    };
    denied(
        client
            .read_query_journal_accepted_frame(oversized)
            .await
            .unwrap_err(),
    );
    assert_eq!(entered.load(Ordering::SeqCst), 1);
    client
        .read_query_journal_accepted_frame(wire::ReadQueryJournalAcceptedFrameRequest::default())
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    let oversized = wire::QueryJournalMutationRequest {
        operation_id: vec![1; COMMAND_BYTES + 1],
        ..Default::default()
    };
    denied(client.mutate_query_journal(oversized).await.unwrap_err());
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    client
        .mutate_query_journal(wire::QueryJournalMutationRequest {
            operation_id: vec![1; ORDINARY_BYTES + 1],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(entered.load(Ordering::SeqCst), 3);
    drop(client);
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}
#[test]
fn journal_claim_seal_cannot_transfer_provider_domain_cut_or_process() {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let seal = ReadCursorSeal::new(provider.clone()).unwrap();
    let now = InstantValue {
        epoch_second: 100,
        nano: 0,
    };
    let expiry = InstantValue {
        epoch_second: 102,
        nano: 0,
    };
    let deadline = ReadDeadline::start(now, expiry).unwrap();
    let caller = [3; 32];
    let original =
        b"exact authenticated issuer, root, execution, tenant, request, ref and selected cut";
    let token = seal
        .issue_bytes(DOMAIN, original, &caller, now, expiry, now, deadline)
        .unwrap();
    assert!(seal.verify_bytes(DOMAIN, original, &caller, &token, now));
    assert!(!seal.verify_bytes(DOMAIN, original, &[4; 32], &token, now));
    assert!(!seal.verify_bytes(b"other owner", original, &caller, &token, now));
    assert!(!seal.verify_bytes(DOMAIN, b"other original cut", &caller, &token, now));
    assert!(!seal.verify_bytes(DOMAIN, original, &caller, &token, expiry));
    assert!(!ReadCursorSeal::new(provider)
        .unwrap()
        .verify_bytes(DOMAIN, original, &caller, &token, now));
}
#[test]
fn journal_redemption_uses_one_start_and_preserves_both_deadlines() {
    use std::sync::atomic::{AtomicU32, Ordering};
    struct Clock(AtomicU32);
    impl TrustedReadClock for Clock {
        fn now(&self) -> std::io::Result<InstantValue> {
            Ok(at(self.0.fetch_add(1, Ordering::Relaxed)))
        }
    }
    fn at(micros: u32) -> InstantValue {
        InstantValue {
            epoch_second: 100,
            nano: micros * 1_000,
        }
    }
    let clock = Clock(AtomicU32::new(1));
    let start = at(0);
    let expiry = InstantValue {
        epoch_second: 102,
        nano: 0,
    };
    let requested = InstantValue {
        epoch_second: 104,
        nano: 0,
    };
    let seal =
        ReadCursorSeal::new(Arc::new(rustls::crypto::aws_lc_rs::default_provider())).unwrap();
    let certificate = [3; 32];
    let canonical = b"original retained issuer acceptance and terminal claim";
    let token = seal
        .issue_bytes(
            DOMAIN,
            canonical,
            &certificate,
            start,
            expiry,
            start,
            ReadDeadline::start(start, expiry).unwrap(),
        )
        .unwrap();
    let proof = FrameProof {
        seal: &seal,
        certificate,
        canonical,
        token: &token,
    };
    let deadline = proof.start(&clock, certificate, requested, expiry).unwrap();
    assert_eq!(clock.0.load(Ordering::Relaxed), 2);
    assert_eq!(deadline.absolute_deadline(), expiry);
    let latest = proof.check(&clock, deadline, at(1), expiry).unwrap();
    assert_eq!(latest, at(2));
    assert_eq!(proof.check(&clock, deadline, latest, expiry), Ok(at(3)));
    // Still inside the original token lifetime, but before the verified cut.
    clock.0.store(1, Ordering::Relaxed);
    assert_eq!(
        proof.check(&clock, deadline, latest, expiry),
        Err(ReadFailure::Unavailable)
    );
    clock.0.store(5, Ordering::Relaxed);
    assert_eq!(
        proof.check(&clock, deadline, latest, at(5)),
        Err(ReadFailure::PermissionDenied)
    );
    let shorter = InstantValue {
        epoch_second: 101,
        nano: 0,
    };
    let limited = proof.start(&clock, certificate, shorter, expiry).unwrap();
    assert_eq!(limited.absolute_deadline(), shorter);
    assert_eq!(
        proof.start(&clock, certificate, start, expiry).unwrap_err(),
        ReadFailure::DeadlineExceeded
    );
    assert_eq!(
        proof.start(&clock, [4; 32], start, expiry).unwrap_err(),
        ReadFailure::PermissionDenied
    );
}

#[test]
fn a_lost_grant_after_commit_is_not_an_original_refusal() {
    use super::{failure, post_commit_failure, ReadFailure};
    let denied = ReadFailure::PermissionDenied;
    assert_eq!(failure(denied).reason, 2);
    assert_eq!(failure(post_commit_failure(denied)).reason, 10);
    assert_eq!(
        failure(post_commit_failure(ReadFailure::DeadlineExceeded)).reason,
        8
    );
}
