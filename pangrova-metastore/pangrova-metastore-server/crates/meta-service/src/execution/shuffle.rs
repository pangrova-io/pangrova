//! A dedicated listener binding on the authenticated Meta user channel.
//! Select the enrolled process from the wire peer, never the supplied actor.
use super::{wire, ExecutionOwnerService, ReadFailure, RunningGroup, TrustedReadClock};
use crate::{
    codec::{
        invalid, require_sha256_bytes, required, route, time, wire_log, wire_route, wire_time,
    },
    transport::certificate,
};
use meta_protocol::shuffle::{
    record::Refusal,
    registration::{valid_id, Authority, Digest, Intent, Owner},
};
use meta_raft::replica::shuffle::{Cut, Observation, Query};
use std::sync::Arc;
use tokio::sync::{Semaphore, SemaphorePermit};
use tonic::{Request, Response, Status};
use wire::shuffle_custody_service_server::{
    ShuffleCustodyService as Rpc, ShuffleCustodyServiceServer,
};

pub struct ShuffleService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    slots: Arc<Semaphore>,
}
impl ShuffleService {
    pub fn new(source: &ExecutionOwnerService) -> Self {
        Self {
            root: source.root.clone(),
            clock: source.clock.clone(),
            slots: source.admission.clone(),
        }
    }
    pub fn into_server(self) -> ShuffleCustodyServiceServer<Self> {
        ShuffleCustodyServiceServer::new(self)
            .max_decoding_message_size(20 * 1024)
            .max_encoding_message_size(32 * 1024)
    }
    fn admit<T>(&self, request: &Request<T>) -> Result<(Digest, SemaphorePermit<'_>), Status> {
        let cert = certificate(request)?;
        let slot = self
            .slots
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("shuffle authority admission"))?;
        Ok((cert, slot))
    }
    fn verified(
        &self,
        result: Result<Cut, ReadFailure>,
        auth: Authority,
    ) -> Result<(wire::ShuffleCustodyCut, Observation), Status> {
        let cut = result.map_err(|failure| match failure {
            ReadFailure::PermissionDenied => Status::permission_denied("shuffle identity"),
            ReadFailure::StaleRoute => Status::failed_precondition("shuffle route"),
            ReadFailure::DeadlineExceeded => {
                Status::deadline_exceeded("shuffle authority deadline")
            }
            _ => Status::unavailable("shuffle authority unavailable"),
        })?;
        let observed = cut.observation.map_err(|reason| match reason {
            Refusal::Permission => Status::permission_denied("shuffle owner or enrollment"),
            Refusal::StaleRoute => Status::failed_precondition("shuffle placement"),
            Refusal::Expired => Status::deadline_exceeded("shuffle authority expired"),
            Refusal::ClockRegression => Status::unavailable("shuffle clock regression"),
            Refusal::Conflict => Status::aborted("shuffle version conflict or missing original"),
            Refusal::Capacity => Status::resource_exhausted("shuffle authority capacity"),
        })?;
        cut.publication
            .check(self.clock.as_ref())
            .map_err(|_| Status::unavailable("shuffle publication expired"))?;
        Ok((
            wire::ShuffleCustodyCut {
                custody: Some(wire_route(auth.custody)),
                execution: Some(wire_route(auth.execution)),
                applied: Some(wire_log(cut.applied)),
                observed_at: Some(wire_time(cut.observed)),
                namespace_sha256: auth.namespace.to_vec(),
            },
            observed,
        ))
    }
}
fn authority(w: Option<wire::ShuffleCustodyRoute>) -> Result<Authority, Status> {
    let w = required(w, "shuffle authority")?;
    let auth = Authority {
        custody: route(required(w.custody, "shuffle route")?)?,
        execution: route(required(w.execution, "execution route")?)?,
        actor: w.actor_id,
        process: w.process_incarnation,
        enrollment: required(w.enrollment_revision, "shuffle enrollment")?,
        namespace: require_sha256_bytes(w.namespace_sha256)?,
        deadline: time(required(w.absolute_deadline, "shuffle deadline")?)?,
    };
    auth.validate().map_err(|_| invalid("shuffle authority"))?;
    Ok(auth)
}
fn receipt(
    value: (wire::ShuffleCustodyCut, Observation),
) -> Result<Response<wire::ShuffleCustodyReceipt>, Status> {
    let (cut, Observation::Original(receipt)) = value else {
        return Err(Status::unavailable("shuffle original unavailable"));
    };
    Ok(Response::new(wire::ShuffleCustodyReceipt {
        cut: Some(cut),
        operation_id: receipt.intent.operation.to_vec(),
        intent_sha256: receipt
            .intent
            .digest()
            .map_err(|_| Status::data_loss("shuffle receipt"))?
            .to_vec(),
        committed_revision: Some(receipt.applied_revision),
    }))
}
fn checked(value: String) -> Result<String, Status> {
    if value.is_empty()
        || value.len() > 512
        || value.trim() != value
        || value.contains('\0')
        || value.chars().count() > 128
    {
        return Err(invalid("shuffle identifier"));
    }
    Ok(value)
}
#[tonic::async_trait]
impl Rpc for ShuffleService {
    async fn apply_shuffle_custody(
        &self,
        request: Request<wire::ApplyShuffleCustodyRequest>,
    ) -> Result<Response<wire::ShuffleCustodyReceipt>, Status> {
        let (cert, _slot) = self.admit(&request)?;
        let v = request.into_inner();
        let intent = Intent::decode(&v.canonical_intent).map_err(|_| invalid("shuffle intent"))?;
        if intent.digest().map_err(|_| invalid("shuffle intent"))?
            != require_sha256_bytes(v.intent_sha256)?
        {
            return Err(invalid("shuffle digest"));
        }
        let auth = intent.authority.clone();
        let result = self
            .root
            .apply_shuffle(intent, cert, self.clock.clone())
            .await;
        receipt(self.verified(result, auth)?)
    }
    async fn read_original_shuffle_custody(
        &self,
        request: Request<wire::ReadOriginalShuffleCustodyRequest>,
    ) -> Result<Response<wire::ShuffleCustodyReceipt>, Status> {
        let (cert, _slot) = self.admit(&request)?;
        let v = request.into_inner();
        let auth = authority(v.authority)?;
        let op = v
            .operation_id
            .try_into()
            .map_err(|_| invalid("shuffle operation"))?;
        if op == [0; 16] {
            return Err(invalid("shuffle operation"));
        }
        let query = Query::Original(op, require_sha256_bytes(v.intent_sha256)?);
        receipt(
            self.verified(
                self.root
                    .read_shuffle(auth.clone(), cert, query, self.clock.clone())
                    .await,
                auth,
            )?,
        )
    }
    async fn read_shuffle_custody(
        &self,
        request: Request<wire::ReadShuffleCustodyRequest>,
    ) -> Result<Response<wire::ShuffleCustodyObservation>, Status> {
        use wire::{
            read_shuffle_custody_request::Query as Q, shuffle_custody_observation::Result as R,
        };
        let (cert, _slot) = self.admit(&request)?;
        let v = request.into_inner();
        let auth = authority(v.authority)?;
        let query = match required(v.query, "shuffle query")? {
            Q::LiveOwner(v) => Query::Live(Owner {
                query: checked(v.query_id)?,
                id: checked(v.owner_id)?,
                incarnation: checked(v.owner_incarnation)?,
                token: required(v.fencing_token, "shuffle token")?,
            }),
            Q::Proof(v) => {
                let p = required(v.owner, "shuffle proof owner")?;
                let owner = Owner {
                    query: checked(p.query_id)?,
                    id: checked(p.owner_id)?,
                    incarnation: checked(p.owner_incarnation)?,
                    token: required(p.fencing_token, "shuffle proof token")?,
                };
                let page = if v.page_sha256.is_empty() {
                    None
                } else {
                    Some(require_sha256_bytes(v.page_sha256)?)
                };
                Query::Proof(owner, v.coordinator, page)
            }
            Q::AllocationId(id) if valid_id(&id) => Query::Allocation(id),
            Q::QueryId(id) => Query::Scope(checked(id)?),
            Q::NextAfter(id) => Query::Next(if id.is_empty() { id } else { checked(id)? }),
            Q::Page(v) => Query::Page(checked(v.query_id)?, require_sha256_bytes(v.sha256)?),
            _ => return Err(invalid("shuffle selection")),
        };
        let result = self
            .root
            .read_shuffle(auth.clone(), cert, query, self.clock.clone())
            .await;
        let (cut, out) = self.verified(result, auth)?;
        let mut recovery_state = None;
        let mut sealed = None;
        let result = match out {
            Observation::Live(t, r, closed) => {
                sealed = Some(closed);
                recovery_state = Some(u32::from(r));
                R::OwnerExpiresAt(wire_time(t))
            }
            Observation::Proof(v) => R::Proof(wire::ShuffleProof {
                event_id: v.event.to_vec(),
                admission_sha256: v.admission.to_vec(),
                revision: v.revision,
                root_sha256: v.root.map_or_else(Vec::new, |r| r.to_vec()),
                page: v.page.unwrap_or_default(),
                expires_at: Some(wire_time(v.expires)),
                recovery_state: u32::from(v.recovery),
                terminal: v.terminal,
                roster_sha256: v.roster.to_vec(),
                recoverable: v.recoverable,
            }),
            Observation::Next(Some(v)) => R::NextQueryId(v),
            Observation::Page(Some(v)) => R::Page(v),
            Observation::Allocation(Some(v)) => R::Binding(
                v.binding
                    .canonical()
                    .map_err(|_| Status::data_loss("shuffle allocation"))?,
            ),
            Observation::Scope(Some(v)) => R::Scope(wire::ShuffleCustodyScope {
                owner: Some(wire::ShuffleCustodyOwner {
                    query_id: v.owner.query,
                    owner_id: v.owner.id,
                    owner_incarnation: v.owner.incarnation,
                    fencing_token: Some(v.owner.token),
                }),
                revision: Some(v.revision),
                expires_ms: Some(v.expires_ms),
                allocation_id: v.book.ids,
                root_sha256: v.book.root.to_vec(),
                phase: i32::from(v.book.phase),
            }),
            Observation::Scope(None)
            | Observation::Allocation(None)
            | Observation::Next(None)
            | Observation::Page(None) => R::Missing(true),
            _ => return Err(Status::data_loss("shuffle selection")),
        };
        Ok(Response::new(wire::ShuffleCustodyObservation {
            cut: Some(cut),
            result: Some(result),
            recovery_state,
            sealed,
        }))
    }
}
