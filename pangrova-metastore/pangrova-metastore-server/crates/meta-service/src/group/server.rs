//! Separate bounded typed group admin service, same root listener/authentication.
//! No public activation proof or general directory mutation.
use super::{MAX_RESPONSE_BYTES, hash};
use crate::{
    codec::{invalid, required, route, time, wire_log, wire_time},
    transport::tls::certificate,
};
use meta_protocol::{
    command_model::{MetaScopeRoute, TypedResponse},
    group_provision_model::{
        GroupBootstrapRefresh, GroupProvisionWitness, MAX_ROOT_GROUP_RPC_BYTES, RootGroupAction,
        RootGroupIntent, RootGroupOutcome, RootGroupReceipt, SignedGroupBootstrap,
    },
    root_actor_command::RootActorRejection,
    rpc as wire,
};
use meta_raft::{
    node::RunningGroup,
    state_machine::{ReadFailure, RootGroupStatus, TrustedReadClock, read_deadline::ReadDeadline},
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
fn decode(w: wire::RootGroupMutationRequest) -> Result<(MetaScopeRoute, RootGroupIntent), Status> {
    use wire::root_group_mutation_request::Action;
    let root = route(required(w.root_route, "actual root route")?)?;
    let action = match required(w.action, "root group action")? {
        Action::Provision(v) => RootGroupAction::Provision(
            SignedGroupBootstrap::decode(&v.signed_canonical_manifest)
                .map_err(|_| invalid("invalid signed canonical root group manifest"))?,
        ),
        Action::Refresh(v) => RootGroupAction::Refresh {
            group_id: v.group_id,
            authorization: GroupBootstrapRefresh::decode(&v.signed_canonical_refresh)
                .map_err(|_| invalid("invalid signed canonical root group refresh"))?,
        },
    };
    let intent = RootGroupIntent {
        operation_id: w.operation_id,
        administrator_certificate: hash(w.original_admin_certificate_sha256)?,
        administrator_revision: required(
            w.original_admin_enrollment_revision,
            "original admin revision",
        )?,
        absolute_deadline: time(required(
            w.absolute_deadline,
            "original root group deadline",
        )?)?,
        action,
    };
    if intent
        .digest()
        .map_err(|_| invalid("invalid original root group intent"))?
        != hash(w.intent_sha256)?
    {
        return Err(invalid("root group intent digest mismatch"));
    }
    Ok((root, intent))
}
fn receipt(r: RootGroupReceipt) -> wire::RootGroupMutationReceipt {
    wire::RootGroupMutationReceipt {
        operation_id: r.operation_id,
        intent_sha256: r.intent_sha256.to_vec(),
        original_deadline: Some(wire_time(r.absolute_deadline)),
        group_id: r.group_id,
        created: Some(wire_log(r.created)),
        changed: Some(wire_log(r.changed)),
        commitment_sha256: r.commitment_sha256.to_vec(),
        outcome: match r.outcome {
            RootGroupOutcome::Provisioned => 1,
            RootGroupOutcome::Refreshed => 2,
            RootGroupOutcome::Activated => 3,
        },
    }
}
fn unavailable(reason: i32) -> wire::RootRecoveryUnavailable {
    wire::RootRecoveryUnavailable { reason }
}
fn failure(f: ReadFailure) -> wire::RootRecoveryUnavailable {
    unavailable(match f {
        ReadFailure::NoQuorum => 1,
        ReadFailure::StaleRoute => 2,
        ReadFailure::PermissionDenied => 3,
        ReadFailure::DeadlineExceeded => 4,
        ReadFailure::Unavailable => 8,
    })
}
pub struct RootGroupProvisionService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    admission: Arc<Semaphore>,
}
impl RootGroupProvisionService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        maximum_concurrent: usize,
    ) -> std::io::Result<Self> {
        if maximum_concurrent == 0 || maximum_concurrent > 16 {
            return Err(std::io::Error::other(
                "invalid root group provisioning admission",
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
    ) -> wire::root_group_provision_service_server::RootGroupProvisionServiceServer<Self> {
        wire::root_group_provision_service_server::RootGroupProvisionServiceServer::new(self)
            .max_decoding_message_size(MAX_ROOT_GROUP_RPC_BYTES)
            .max_encoding_message_size(MAX_RESPONSE_BYTES)
    }
}
#[tonic::async_trait]
impl wire::root_group_provision_service_server::RootGroupProvisionService
    for RootGroupProvisionService
{
    async fn mutate_root_group(
        &self,
        request: Request<wire::RootGroupMutationRequest>,
    ) -> Result<Response<wire::RootGroupMutationResponse>, Status> {
        use wire::root_group_mutation_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root group provisioning admission"))?;
        let (root, intent) = decode(request.into_inner())?;
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), intent.absolute_deadline)?;
            match self
                .root
                .mutate_root_group(root, intent, certificate, d, self.clock.clone())
                .await?
            {
                TypedResponse::RootGroup(r) => Ok(R::Receipt(receipt(r))),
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
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::RootGroupMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_root_group(
        &self,
        request: Request<wire::ResolveRootGroupRequest>,
    ) -> Result<Response<wire::ResolveRootGroupResponse>, Status> {
        use wire::resolve_root_group_response::Result as R;
        let certificate = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root group provisioning admission"))?;
        let w = request.into_inner();
        let absolute = time(required(
            w.status_deadline,
            "independent root group status deadline",
        )?)?;
        let (root, intent) = decode(required(w.original, "exact original root group intent")?)?;
        let operation_id = intent.operation_id.clone();
        let intent_sha256 = intent
            .digest()
            .map_err(|_| invalid("original root group digest"))?
            .to_vec();
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            match self
                .root
                .resolve_root_group(root, intent, certificate, d, self.clock.clone())
                .await?
            {
                RootGroupStatus::Receipt(r) => Ok(R::Receipt(receipt(r))),
                RootGroupStatus::KnownMissing { applied } => {
                    Ok(R::Missing(wire::RootRecoveryOperationMissing {
                        operation_id,
                        intent_sha256,
                        applied: Some(wire_log(applied)),
                    }))
                }
                RootGroupStatus::Unavailable => Ok(R::Unavailable(unavailable(7))),
            }
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ResolveRootGroupResponse {
            result: Some(result),
        }))
    }
    async fn read_root_group_status(
        &self,
        request: Request<wire::ReadRootGroupStatusRequest>,
    ) -> Result<Response<wire::ReadRootGroupStatusResponse>, Status> {
        use wire::{read_root_group_status_response::Result as R, root_group_observation::State};
        let certificate = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("root group provisioning admission"))?;
        let w = request.into_inner();
        let root = route(required(w.root_route, "actual root route")?)?;
        let absolute = time(required(w.absolute_deadline, "group status deadline")?)?;
        let group_id = w.group_id;
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let v = self
                .root
                .read_root_group_status(root, group_id.clone(), certificate, d, self.clock.clone())
                .await?;
            let state = match v.witness {
                None => State::Absent(wire::RootGroupKnownAbsent {}),
                Some(GroupProvisionWitness::Pending(p)) => State::Pending(wire::RootGroupPending {
                    created: Some(wire_log(p.created)),
                    changed: Some(wire_log(p.changed_at())),
                    manifest_sha256: p
                        .original
                        .manifest
                        .digest()
                        .map_err(|_| ReadFailure::Unavailable)?
                        .to_vec(),
                    authorization_sha256: p
                        .authorization_sha256()
                        .map_err(|_| ReadFailure::Unavailable)?
                        .to_vec(),
                    expires_at: Some(wire_time(p.expires_at())),
                }),
                Some(GroupProvisionWitness::Qualified(q)) => {
                    State::Qualified(wire::RootGroupQualified {
                        created: Some(wire_log(q.created)),
                        activated: Some(wire_log(q.activated)),
                        initial_membership: Some(wire_log(q.initial_membership)),
                        bootstrap_committed: Some(wire_log(q.bootstrap_committed)),
                        manifest_sha256: q.manifest_sha256.to_vec(),
                        body_sha256: q.body_sha256.to_vec(),
                        descriptor_sha256: q.descriptor_sha256.to_vec(),
                        proof_sha256: q.proof_sha256.to_vec(),
                    })
                }
            };
            Ok(R::Observation(wire::RootGroupObservation {
                group_id,
                applied: Some(wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                state: Some(state),
            }))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadRootGroupStatusResponse {
            result: Some(result),
        }))
    }
}
