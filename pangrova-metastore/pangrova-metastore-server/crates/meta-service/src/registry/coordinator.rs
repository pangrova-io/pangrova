//! Original Coordinator's direct mTLS membership/receipt service. The
//! caller never chooses a role or an authoritative process identity.
use meta_protocol::{
    command::{MetaScopeRoute, TypedResponse},
    coordinator::*,
    rpc as wire,
};
use meta_raft::{
    node::RunningGroup,
    replica::{
        check_publication, CoordinatorOperationStatus, ReadDeadline, ReadFailure, TrustedReadClock,
    },
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
use wire::coordinator_membership_service_server::CoordinatorMembershipServiceServer;
mod baseline;
use crate::{
    codec::{invalid, require_sha256_bytes, required, route, time, wire_route, wire_time},
    transport::{ReadCursorSeal, LARGE_WIRE_BYTES, ORDINARY_WIRE_BYTES},
};
use baseline::CatalogBaselineService;
fn identity(v: wire::CoordinatorProcessIdentity) -> CoordinatorIdentity {
    CoordinatorIdentity {
        coordinator_id: v.coordinator_id,
        incarnation: v.incarnation,
    }
}
fn wire_identity(v: CoordinatorIdentity) -> wire::CoordinatorProcessIdentity {
    wire::CoordinatorProcessIdentity {
        coordinator_id: v.coordinator_id,
        incarnation: v.incarnation,
    }
}
pub(crate) fn fence(v: wire::CoordinatorProcessFence) -> Result<CoordinatorFence, Status> {
    Ok(CoordinatorFence {
        identity: identity(required(v.identity, "coordinator identity")?),
        generation: required(v.generation, "coordinator generation")?,
        token: required(v.token, "coordinator token")?,
    })
}
pub(crate) fn wire_coordinator_fence(v: CoordinatorFence) -> wire::CoordinatorProcessFence {
    wire::CoordinatorProcessFence {
        identity: Some(wire_identity(v.identity)),
        generation: Some(v.generation),
        token: Some(v.token),
    }
}
fn mutation(
    v: wire::CoordinatorMembershipMutationRequest,
) -> Result<
    (
        MetaScopeRoute,
        CoordinatorMembershipIntent,
        [u8; 32],
        Option<Vec<u8>>,
    ),
    Status,
> {
    use wire::coordinator_membership_mutation_request::Action as A;
    let route = route(required(v.route, "coordinator route")?)?;
    let absolute_deadline = time(required(v.absolute_deadline, "coordinator deadline")?)?;
    let mut completed_seal = None;
    let action = match required(v.action, "coordinator membership action")? {
        A::Register(a) => {
            let reg = required(a.registration, "coordinator registration")?;
            CoordinatorMembershipAction::Register {
                registration: CoordinatorRegistration {
                    identity: identity(required(reg.identity, "coordinator identity")?),
                    host: reg.host,
                    http_port: u16::try_from(required(reg.http_port, "coordinator HTTP port")?)
                        .map_err(|_| invalid("coordinator HTTP port bounds"))?,
                    capabilities: reg.capabilities,
                },
                expected: a.expected.map(fence).transpose()?,
                lease_millis: required(a.lease_millis, "coordinator lease")?,
            }
        }
        A::Renew(a) => CoordinatorMembershipAction::Renew {
            expected: fence(required(a.expected, "expected coordinator fence")?)?,
            lease_millis: required(a.lease_millis, "coordinator lease")?,
        },
        A::BeginDrain(a) => CoordinatorMembershipAction::BeginDrain {
            expected: fence(required(a.expected, "expected coordinator fence")?)?,
        },
        A::Retire(a) => CoordinatorMembershipAction::Retire {
            expected: fence(required(a.expected, "expected coordinator fence")?)?,
        },
        A::MarkReady(a) => {
            completed_seal = Some(a.completed_seal);
            CoordinatorMembershipAction::MarkReady {
                expected: fence(required(a.expected, "expected coordinator fence")?)?,
                baseline: baseline::parse_baseline(required(
                    a.baseline,
                    "complete catalog baseline",
                )?)?,
            }
        }
        A::CommitInvalidation(a) => {
            completed_seal = Some(a.completed_seal);
            CoordinatorMembershipAction::CommitInvalidation {
                expected: fence(required(a.expected, "expected coordinator fence")?)?,
                progress: baseline::parse_progress(required(
                    a.progress,
                    "complete catalog progress",
                )?)?,
            }
        }
    };
    if completed_seal.as_ref().is_some_and(|s| s.len() != 65) {
        return Err(invalid("invalid completed catalog seal length"));
    }
    let intent = CoordinatorMembershipIntent {
        operation_id: v.operation_id,
        certificate_sha256: require_sha256_bytes(v.original_certificate_sha256)?,
        enrollment_revision: required(
            v.original_enrollment_revision,
            "original coordinator enrollment",
        )?,
        absolute_deadline,
        action,
    };
    let digest = require_sha256_bytes(v.intent_sha256)?;
    if intent
        .digest()
        .map_err(|_| invalid("invalid exact coordinator membership intent"))?
        != digest
    {
        return Err(invalid("coordinator membership digest mismatch"));
    }
    Ok((route, intent, digest, completed_seal))
}
fn receipt(v: CoordinatorMembershipReceipt) -> wire::CoordinatorMembershipReceipt {
    wire::CoordinatorMembershipReceipt {
        operation_id: v.operation_id,
        intent_sha256: v.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(v.absolute_deadline)),
        applied_revision: Some(v.applied_revision),
        fence: Some(wire_coordinator_fence(v.fence)),
        lifecycle: match v.lifecycle {
            CoordinatorLifecycle::Registered => 1,
            CoordinatorLifecycle::Ready => 2,
            CoordinatorLifecycle::Draining => 3,
            CoordinatorLifecycle::Retired => 4,
        },
        registration_sha256: v.static_sha256.to_vec(),
        registration_revision: Some(v.static_revision),
        expires_at: Some(wire_time(v.expires_at)),
        member_version: Some(v.member_version),
    }
}
fn rejection(v: CoordinatorMembershipRejection) -> wire::CoordinatorMembershipOutcome {
    use wire::coordinator_membership_outcome::Rejection as R;
    wire::CoordinatorMembershipOutcome {
        reason: match v {
            CoordinatorMembershipRejection::PermissionDenied => R::PermissionDenied,
            CoordinatorMembershipRejection::StaleRoute => R::StaleRoute,
            CoordinatorMembershipRejection::ClockRegression => R::ClockRegression,
            CoordinatorMembershipRejection::Conflict => R::Conflict,
            CoordinatorMembershipRejection::Fenced => R::Fenced,
            CoordinatorMembershipRejection::InvalidTransition => R::InvalidTransition,
            CoordinatorMembershipRejection::Capacity => R::Capacity,
            CoordinatorMembershipRejection::BaselineSuperseded => R::BaselineSuperseded,
        } as i32,
    }
}
pub struct CoordinatorMembershipService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
    catalog: CatalogBaselineService,
}
impl CoordinatorMembershipService {
    pub fn into_server(self) -> CoordinatorMembershipServiceServer<Self> {
        CoordinatorMembershipServiceServer::new(self)
            .max_decoding_message_size(ORDINARY_WIRE_BYTES)
            .max_encoding_message_size(LARGE_WIRE_BYTES)
    }

    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        admission: Arc<Semaphore>,
        seal: Arc<ReadCursorSeal>,
        max_sessions: usize,
        max_capture_records: u64,
        max_capture_bytes: u64,
        max_total_bytes: u64,
        workflow_cap_millis: u64,
        tasks: crate::task::TaskGroup,
    ) -> std::io::Result<Self> {
        let catalog = CatalogBaselineService::new(
            root.clone(),
            clock.clone(),
            admission.clone(),
            seal,
            max_sessions,
            max_capture_records,
            max_capture_bytes,
            max_total_bytes,
            workflow_cap_millis,
            tasks,
        )?;
        Ok(Self {
            root,
            clock,
            admission,
            catalog,
        })
    }
}
#[tonic::async_trait]
impl wire::coordinator_membership_service_server::CoordinatorMembershipService
    for CoordinatorMembershipService
{
    async fn read_coordinator_catalog_baseline(
        &self,
        request: Request<wire::ReadCoordinatorCatalogBaselineRequest>,
    ) -> Result<Response<wire::ReadCoordinatorCatalogBaselineResponse>, Status> {
        self.catalog.baseline_page(request).await
    }
    async fn read_coordinator_catalog_invalidation(
        &self,
        request: Request<wire::ReadCoordinatorCatalogInvalidationRequest>,
    ) -> Result<Response<wire::ReadCoordinatorCatalogInvalidationResponse>, Status> {
        self.catalog.invalidation_page(request).await
    }
    async fn read_coordinator_catalog_config_policy(
        &self,
        request: Request<wire::ReadCoordinatorCatalogConfigPolicyRequest>,
    ) -> Result<Response<wire::ReadCoordinatorCatalogConfigPolicyResponse>, Status> {
        use wire::read_coordinator_catalog_config_policy_response::Result as R;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let registry = route(required(w.registry_route, "coordinator registry route")?)?;
        let expected = fence(required(w.expected, "current coordinator fence")?)?;
        let absolute = time(required(
            w.absolute_deadline,
            "catalog config policy deadline",
        )?)?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let (v, publication) = self
                .root
                .read_catalog_config_policy(registry, expected, certificate, d, self.clock.clone())
                .await?;
            let policy = wire::CoordinatorCatalogConfigPolicy {
                provider: v.policy.provider as i32,
                scope_sha256: v.policy.scope_sha256.to_vec(),
                key_prefix: v.policy.key_prefix,
                provider_policy_sha256: v.provider_policy_sha256.to_vec(),
                source_scope_policy_sha256: v.source_scope_policy_sha256.to_vec(),
                qualification_sha256: v.qualification_sha256.to_vec(),
                acceptance_sha256: v.acceptance_sha256.to_vec(),
                cut: Some(wire::WorkerReadCut {
                    route: Some(wire_route(v.route)),
                    generation: Some(v.generation),
                    activation_version: Some(v.activation),
                    applied: Some(crate::codec::wire_log(v.applied)),
                    observed_at: Some(wire_time(v.observed)),
                    expires_at: Some(wire_time(v.expires)),
                }),
            };
            publication.check(self.clock.as_ref())?;
            Ok(R::Policy(policy))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(
            wire::ReadCoordinatorCatalogConfigPolicyResponse {
                result: Some(result),
            },
        ))
    }
    async fn read_coordinator_enrollment(
        &self,
        request: Request<wire::ReadCoordinatorEnrollmentRequest>,
    ) -> Result<Response<wire::ReadCoordinatorEnrollmentResponse>, Status> {
        use wire::current_coordinator_enrollment::Member;
        use wire::read_coordinator_enrollment_response::Result as R;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let route = route(required(w.route, "coordinator route")?)?;
        let absolute = time(required(w.absolute_deadline, "coordinator deadline")?)?;
        let endpoint = w
            .endpoint
            .map(|x| -> Result<_, Status> {
                Ok((
                    fence(required(x.requester, "Coordinator requester")?)?,
                    identity(required(x.target, "Coordinator target")?),
                ))
            })
            .transpose()?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            if let Some((requester, target)) = endpoint {
                let (v, publication) = self
                    .root
                    .read_coordinator_endpoint(
                        route,
                        certificate,
                        requester,
                        target,
                        d,
                        self.clock.clone(),
                    )
                    .await?;
                let member = v.target;
                let endpoint = wire::CurrentCoordinatorEndpoint {
                    cut: Some(wire::WorkerReadCut {
                        route: Some(wire_route(v.route)),
                        generation: Some(v.generation),
                        activation_version: Some(v.activation),
                        applied: Some(crate::codec::wire_log(v.applied)),
                        observed_at: Some(wire_time(v.observed)),
                        expires_at: Some(wire_time(v.expires)),
                    }),
                    requester: Some(wire_coordinator_fence(v.requester)),
                    last_processed_invalidation_id: member.invalidation_watermark(),
                    last_heartbeat_ms: Some(member.last_heartbeat_ms),
                    registered_at_ms: Some(member.registered_at_ms),
                    target: Some(wire_coordinator_fence(member.fence)),
                    target_certificate_sha256: v.target_certificate.to_vec(),
                    target_enrollment_revision: Some(v.target_enrollment_revision),
                    host: member.registration.host,
                    http_port: Some(member.registration.http_port.into()),
                };
                publication.check(self.clock.as_ref())?;
                return Ok(R::Endpoint(endpoint));
            }
            let v = self
                .root
                .read_coordinator_enrollment(route, certificate, d, self.clock.clone())
                .await?;
            let enrollment = wire::CurrentCoordinatorEnrollment {
                route: Some(wire_route(v.route)),
                certificate_sha256: v.certificate.to_vec(),
                enrollment_revision: Some(v.enrollment_revision),
                identity: Some(wire_identity(v.identity)),
                root_applied: Some(crate::codec::wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                member: Some(match v.member_fence {
                    Some(fence) => Member::MemberFence(wire_coordinator_fence(fence)),
                    None => Member::MemberAbsent(wire::CoordinatorMemberAbsent {}),
                }),
            };
            check_publication(d, self.clock.as_ref(), v.observed, absolute)?;
            Ok(R::Enrollment(enrollment))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ReadCoordinatorEnrollmentResponse {
            result: Some(result),
        }))
    }
    async fn mutate_coordinator_membership(
        &self,
        request: Request<wire::CoordinatorMembershipMutationRequest>,
    ) -> Result<Response<wire::CoordinatorMembershipMutationResponse>, Status> {
        use wire::coordinator_membership_mutation_response::Result as R;
        let certificate = crate::transport::certificate(&request)?;
        let (route, intent, digest, completed_seal) = mutation(request.into_inner())?;
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;
            if !self
                .catalog
                .qualify_mutation(
                    route.clone(),
                    certificate,
                    &intent.action,
                    completed_seal.as_deref(),
                    d,
                )
                .await?
            {
                return Ok(R::Rejected(rejection(
                    CoordinatorMembershipRejection::BaselineSuperseded,
                )));
            }
            match self
                .root
                .mutate_coordinator_membership(
                    route,
                    intent,
                    digest,
                    certificate,
                    d,
                    self.clock.clone(),
                )
                .await?
            {
                TypedResponse::CoordinatorMembership(r) => Ok(R::Receipt(receipt(r))),
                TypedResponse::CoordinatorMembershipRejected { reason, .. } => {
                    Ok(R::Rejected(rejection(reason)))
                }
                TypedResponse::NotAdmitted { .. } => Ok(R::Rejected(rejection(
                    CoordinatorMembershipRejection::Capacity,
                ))),
                _ => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::CoordinatorMembershipMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_coordinator_membership(
        &self,
        request: Request<wire::ResolveCoordinatorMembershipRequest>,
    ) -> Result<Response<wire::ResolveCoordinatorMembershipResponse>, Status> {
        use wire::resolve_coordinator_membership_response::Result as R;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let absolute = time(required(w.status_deadline, "status deadline")?)?;
        let (route, intent, digest, _original_seal) =
            mutation(required(w.original, "original mutation")?)?;
        let operation_id = intent.operation_id.clone();
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            match self
                .root
                .resolve_coordinator_membership(
                    route,
                    intent,
                    digest,
                    certificate,
                    d,
                    self.clock.clone(),
                )
                .await?
            {
                CoordinatorOperationStatus::Receipt(r) => Ok(R::Receipt(receipt(r))),
                CoordinatorOperationStatus::KnownMissing { applied, observed } => {
                    Ok(R::Missing(wire::CoordinatorMembershipMissing {
                        operation_id,
                        intent_sha256: digest.to_vec(),
                        applied: Some(crate::codec::wire_log(applied)),
                        observed_at: Some(wire_time(observed)),
                    }))
                }
                CoordinatorOperationStatus::Unavailable => Err(ReadFailure::Unavailable),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(crate::codec::worker_unavailable(e)));
        Ok(Response::new(wire::ResolveCoordinatorMembershipResponse {
            result: Some(result),
        }))
    }
}

pub use baseline::required_catalog_memory;
