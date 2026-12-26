//! Dedicated bounded large-page ingress, same actual root mTLS and proposal
//! owner. No ordinary user endpoints or generic command bytes.
use crate::{
    codec::{invalid, required, route, time, wire_time},
    transport::tls::certificate,
};
use meta_protocol::{
    command_model::{MetaScopeRoute, TypedResponse},
    root_actor_command::RootActorRejection,
    rpc as wire,
    source_bootstrap_command::SourceBootstrapIntent,
    source_bootstrap_import::{
        SourceBootstrapAction, SourceBootstrapImportPage, MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES,
    },
    source_bootstrap_receipt::SourceBootstrapEvidence,
    source_publication_model::{SourceAuthorityReceipt, SourceOutcome},
    source_qualification_model::{InstallCatalogConfigQualification, SignedOriginalReleaseRole},
};
use meta_raft::{
    node::RunningGroup,
    state_machine::{
        read_deadline::ReadDeadline, CatalogConfigQualificationOriginal, ReadFailure,
        SourceBootstrapStatus, TrustedReadClock,
    },
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
fn hash(v: Vec<u8>) -> Result<[u8; 32], Status> {
    let h: [u8; 32] = v
        .try_into()
        .map_err(|_| invalid("exact source bootstrap digest"))?;
    if h == [0; 32] {
        return Err(invalid("zero source bootstrap digest"));
    }
    Ok(h)
}
fn decode(
    w: wire::SourceBootstrapMutationRequest,
) -> Result<(MetaScopeRoute, SourceBootstrapIntent), Status> {
    use wire::source_bootstrap_mutation_request::Action;
    let root_route = route(required(w.root_route, "root route")?)?;
    let target_route = route(required(w.target_route, "pending source route")?)?;
    let action = match required(w.action, "source bootstrap action")? {
        Action::ImportPage(v) => SourceBootstrapAction::ImportPage(
            SourceBootstrapImportPage::decode(&v.signed_canonical_page)
                .map_err(|_| invalid("invalid original signed source page"))?,
        ),
        Action::VerifyComplete(v) => SourceBootstrapAction::VerifyComplete(
            SourceBootstrapEvidence::decode(&v.signed_canonical_evidence)
                .map_err(|_| invalid("invalid original source bootstrap completion"))?,
        ),
    };
    let intent = SourceBootstrapIntent {
        administrator_certificate: hash(w.original_admin_certificate_sha256)?,
        administrator_revision: required(
            w.original_admin_enrollment_revision,
            "original admin revision",
        )?,
        absolute_deadline: time(required(w.absolute_deadline, "original mutation deadline")?)?,
        target_route,
        action,
    };
    if intent
        .digest()
        .map_err(|_| invalid("invalid source bootstrap intent"))?
        != hash(w.intent_sha256)?
    {
        return Err(invalid("source bootstrap intent digest mismatch"));
    }
    Ok((root_route, intent))
}
fn decode_qualification(
    w: wire::InstallCatalogConfigQualificationRequest,
) -> Result<(MetaScopeRoute, CatalogConfigQualificationOriginal), Status> {
    let root = route(required(w.root_route, "root route")?)?;
    let target = route(required(w.target_route, "pending source route")?)?;
    let intent = InstallCatalogConfigQualification {
        scope_policy_sha256: hash(w.scope_policy_sha256)?,
        administrator_certificate_sha256: hash(w.original_admin_certificate_sha256)?,
        administrator_enrollment_revision: required(
            w.original_admin_enrollment_revision,
            "original admin revision",
        )?,
        evidence: SignedOriginalReleaseRole {
            signer_key: hash(w.signer_public_key)?,
            body: w.canonical_original_acceptance,
            signature: w
                .detached_signature
                .try_into()
                .map_err(|_| invalid("exact detached signature"))?,
        },
    };
    let original = CatalogConfigQualificationOriginal {
        route: target,
        operation_id: w.operation_id,
        absolute_deadline: time(required(
            w.absolute_deadline,
            "original qualification deadline",
        )?)?,
        qualification: intent,
        intent_sha256: hash(w.intent_sha256)?,
        archive_evidence: None,
    };
    if meta_protocol::state_model::receipt_key(1, &original.route.scope_id, &original.operation_id)
        .is_err()
    {
        return Err(invalid("invalid qualifier operation identity"));
    }
    Ok((root, original))
}
fn receipt(r: SourceAuthorityReceipt) -> Result<wire::SourceBootstrapMutationReceipt, ReadFailure> {
    use wire::source_bootstrap_mutation_receipt::Outcome;
    let outcome = match r.outcome {
        SourceOutcome::BootstrapPage { progress_sha256 } => {
            Outcome::Page(wire::SourceBootstrapPageReceipt {
                progress_sha256: progress_sha256.to_vec(),
            })
        }
        SourceOutcome::BootstrapComplete { receipt_sha256 } => {
            Outcome::Complete(wire::SourceBootstrapCompleteReceipt {
                receipt_sha256: receipt_sha256.to_vec(),
            })
        }
        SourceOutcome::CatalogConfigQualified {
            policy_sha256,
            acceptance_sha256,
        } => Outcome::CatalogQualification(wire::CatalogConfigQualificationReceipt {
            policy_sha256: policy_sha256.to_vec(),
            acceptance_sha256: acceptance_sha256.to_vec(),
        }),
        _ => return Err(ReadFailure::Unavailable),
    };
    Ok(wire::SourceBootstrapMutationReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        applied_revision: Some(r.applied_revision),
        outcome: Some(outcome),
    })
}
fn unavailable(reason: i32) -> wire::RootRecoveryUnavailable {
    wire::RootRecoveryUnavailable { reason }
}
fn failed(e: ReadFailure) -> wire::RootRecoveryUnavailable {
    unavailable(match e {
        ReadFailure::NoQuorum => 1,
        ReadFailure::StaleRoute => 2,
        ReadFailure::PermissionDenied => 3,
        ReadFailure::DeadlineExceeded => 4,
        ReadFailure::Unavailable => 8,
    })
}
pub struct SourceBootstrapService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl SourceBootstrapService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        maximum_concurrent: usize,
    ) -> std::io::Result<Self> {
        if maximum_concurrent == 0 || maximum_concurrent > 16 {
            return Err(std::io::Error::other(
                "invalid dedicated source bootstrap concurrency",
            ));
        }
        Ok(Self {
            root,
            clock,
            admission: Arc::new(Semaphore::new(maximum_concurrent)),
        })
    }
    pub fn into_server(
        self,
    ) -> wire::source_bootstrap_service_server::SourceBootstrapServiceServer<Self> {
        wire::source_bootstrap_service_server::SourceBootstrapServiceServer::new(self)
            .max_decoding_message_size(MAX_SOURCE_BOOTSTRAP_COMMAND_BYTES)
            .max_encoding_message_size(16384)
    }
}
#[tonic::async_trait]
impl wire::source_bootstrap_service_server::SourceBootstrapService for SourceBootstrapService {
    async fn install_catalog_config_qualification(
        &self,
        request: Request<wire::InstallCatalogConfigQualificationRequest>,
    ) -> Result<Response<wire::SourceBootstrapMutationResponse>, Status> {
        use wire::source_bootstrap_mutation_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("source qualification admission"))?;
        let (root, command) = decode_qualification(request.into_inner())?;
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), command.absolute_deadline)?;
            match self
                .root
                .install_catalog_config_qualification(
                    root,
                    command,
                    certificate,
                    d,
                    self.clock.clone(),
                )
                .await?
            {
                TypedResponse::SourceAuthority(r) => Ok(R::Receipt(receipt(r)?)),
                TypedResponse::RootActorRejected { reason, .. } => {
                    Ok(R::Unavailable(unavailable(match reason {
                        RootActorRejection::PermissionDenied => 3,
                        RootActorRejection::StaleRoute => 2,
                        RootActorRejection::ClockRegression => 8,
                        RootActorRejection::Conflict => 5,
                        RootActorRejection::Capacity => 6,
                    })))
                }
                TypedResponse::NotAdmitted { .. } => Ok(R::Unavailable(unavailable(6))),
                TypedResponse::ArchiveUnavailable { .. } => Ok(R::Unavailable(unavailable(7))),
                _ => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failed(e)));
        Ok(Response::new(wire::SourceBootstrapMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_catalog_config_qualification(
        &self,
        request: Request<wire::ResolveCatalogConfigQualificationRequest>,
    ) -> Result<Response<wire::ResolveSourceBootstrapResponse>, Status> {
        use wire::resolve_source_bootstrap_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("source qualification admission"))?;
        let w = request.into_inner();
        let absolute = time(required(
            w.status_deadline,
            "independent qualifier status deadline",
        )?)?;
        let (root, command) =
            decode_qualification(required(w.original, "exact original qualifier intent")?)?;
        let operation_id = command.operation_id.clone();
        let intent_sha256 = command.intent_sha256.to_vec();
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            match self
                .root
                .resolve_catalog_config_qualification(
                    root,
                    command,
                    certificate,
                    d,
                    self.clock.clone(),
                )
                .await?
            {
                SourceBootstrapStatus::Receipt(r) => Ok(R::Receipt(receipt(r)?)),
                SourceBootstrapStatus::KnownMissing { applied } => {
                    Ok(R::Missing(wire::RootRecoveryOperationMissing {
                        operation_id,
                        intent_sha256,
                        applied: Some(crate::codec::wire_log(applied)),
                    }))
                }
                SourceBootstrapStatus::Unavailable => Ok(R::Unavailable(unavailable(7))),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failed(e)));
        Ok(Response::new(wire::ResolveSourceBootstrapResponse {
            result: Some(result),
        }))
    }
    async fn mutate_source_bootstrap(
        &self,
        request: Request<wire::SourceBootstrapMutationRequest>,
    ) -> Result<Response<wire::SourceBootstrapMutationResponse>, Status> {
        use wire::source_bootstrap_mutation_response::Result as R;
        let certificate = certificate(&request)?;
        let permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("source bootstrap admission"))?;
        let (root, intent) = decode(request.into_inner())?;
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;
            match self
                .root
                .mutate_source_bootstrap(root, intent, None, certificate, d, self.clock.clone())
                .await?
            {
                TypedResponse::SourceAuthority(r) => Ok(R::Receipt(receipt(r)?)),
                TypedResponse::RootActorRejected { reason, .. } => {
                    Ok(R::Unavailable(unavailable(match reason {
                        RootActorRejection::PermissionDenied => 3,
                        RootActorRejection::StaleRoute => 2,
                        RootActorRejection::ClockRegression => 8,
                        RootActorRejection::Conflict => 5,
                        RootActorRejection::Capacity => 6,
                    })))
                }
                TypedResponse::NotAdmitted { .. } => Ok(R::Unavailable(unavailable(6))),
                TypedResponse::ArchiveUnavailable { .. } => Ok(R::Unavailable(unavailable(7))),
                _ => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failed(e)));
        drop(permit);
        Ok(Response::new(wire::SourceBootstrapMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_source_bootstrap(
        &self,
        request: Request<wire::ResolveSourceBootstrapRequest>,
    ) -> Result<Response<wire::ResolveSourceBootstrapResponse>, Status> {
        use wire::resolve_source_bootstrap_response::Result as R;
        let certificate = certificate(&request)?;
        let permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("source bootstrap admission"))?;
        let w = request.into_inner();
        let absolute = time(required(
            w.status_deadline,
            "independent source status deadline",
        )?)?;
        let (root, intent) = decode(required(
            w.original,
            "exact original source bootstrap intent",
        )?)?;
        let operation_id = intent
            .operation_id()
            .map_err(|_| invalid("source operation identity"))?;
        let intent_sha256 = intent
            .digest()
            .map_err(|_| invalid("source operation digest"))?
            .to_vec();
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            match self
                .root
                .resolve_source_bootstrap(root, intent, None, certificate, d, self.clock.clone())
                .await?
            {
                SourceBootstrapStatus::Receipt(r) => Ok(R::Receipt(receipt(r)?)),
                SourceBootstrapStatus::KnownMissing { applied } => {
                    Ok(R::Missing(wire::RootRecoveryOperationMissing {
                        operation_id,
                        intent_sha256,
                        applied: Some(crate::codec::wire_log(applied)),
                    }))
                }
                SourceBootstrapStatus::Unavailable => Ok(R::Unavailable(unavailable(7))),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failed(e)));
        drop(permit);
        Ok(Response::new(wire::ResolveSourceBootstrapResponse {
            result: Some(result),
        }))
    }
}
