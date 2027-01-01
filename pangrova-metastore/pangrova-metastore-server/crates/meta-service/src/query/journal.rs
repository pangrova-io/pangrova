//! Original authenticated QueryJournal service. The process-local HMAC claim
//! only carries provenance to a separately selected current dedicated actor.
mod claim;
mod codec;
mod transport;
use transport::QueryJournalTransport;
#[cfg(test)]
mod tests;

use crate::{
    codec::{invalid, post_commit_failure, required, route, time, wire_log, wire_route, wire_time},
    transport::{certificate, ReadCursorSeal},
};
use claim::{decode_claim, make_claim, FrameProof, DOMAIN};
use codec::{event, failure, frames, hash, original_request, policy, receipt, wire_actor};
use meta_protocol::{
    command::{InstantValue, TypedResponse},
    journal::command::JournalEventSelector,
    rpc as wire,
    source::session::SqlOwner,
};
use meta_raft::{
    node::RunningGroup,
    replica::{
        check_publication, JournalAcceptanceRead, JournalTransferReadPurpose,
        QueryJournalAcceptanceReadIntent, QueryJournalTransferReadIntent, ReadDeadline,
        ReadFailure, ReadPublication, TrustedReadClock,
    },
};
use prost::Message;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

pub struct QueryJournalService {
    root: Arc<RunningGroup>,
    clock: Arc<dyn TrustedReadClock>,
    seal: Arc<ReadCursorSeal>,
    admission: Arc<Semaphore>,
}
impl QueryJournalService {
    pub fn new(
        root: Arc<RunningGroup>,
        clock: Arc<dyn TrustedReadClock>,
        seal: Arc<ReadCursorSeal>,
        admission: Arc<Semaphore>,
    ) -> Self {
        Self {
            root,
            clock,
            seal,
            admission,
        }
    }
    fn now(&self) -> Result<InstantValue, ReadFailure> {
        self.clock.now().map_err(|_| ReadFailure::Unavailable)
    }
    pub fn into_server(self) -> QueryJournalTransport<Self> {
        QueryJournalTransport::new(self)
    }
}
#[tonic::async_trait]
impl wire::query_journal_service_server::QueryJournalService for QueryJournalService {
    async fn mutate_query_journal(
        &self,
        request: Request<wire::QueryJournalMutationRequest>,
    ) -> Result<Response<wire::QueryJournalMutationResponse>, Status> {
        use wire::query_journal_mutation_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let original = original_request(request.into_inner())?;
        let result = async {
            let deadline =
                ReadDeadline::for_request(self.clock.as_ref(), original.absolute_deadline)?;
            let (reply, publication, clock) = self
                .root
                .mutate_query_journal(original, cert, deadline, self.clock.clone())
                .await?;
            let response = match reply {
                TypedResponse::QueryJournal(r) => R::Receipt(receipt(r)),
                TypedResponse::QueryJournalEntered { receipt: r } => {
                    R::Entered(wire::QueryJournalEntered {
                        receipt: Some(receipt(r)),
                    })
                }
                _ => return Err(ReadFailure::Unavailable),
            };
            publication
                .check(clock.as_ref())
                .map_err(post_commit_failure)?;
            Ok(response)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::QueryJournalMutationResponse {
            result: Some(result),
        }))
    }
    async fn resolve_query_journal(
        &self,
        request: Request<wire::ResolveQueryJournalRequest>,
    ) -> Result<Response<wire::ResolveQueryJournalResponse>, Status> {
        use wire::resolve_query_journal_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let original = original_request(required(w.original, "exact original journal action")?)?;
        let absolute = time(required(
            w.status_deadline,
            "exact independent resolution deadline",
        )?)?;
        let result = async {
            let deadline = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let (r, publication, clock) = self
                .root
                .resolve_query_journal(original, cert, deadline, self.clock.clone())
                .await?;
            let response = R::Receipt(receipt(r));
            publication.check(clock.as_ref())?;
            Ok(response)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ResolveQueryJournalResponse {
            result: Some(result),
        }))
    }
    async fn read_lineage_delivery(
        &self,
        request: Request<wire::ReadLineageDeliveryRequest>,
    ) -> Result<Response<wire::ReadLineageDeliveryResponse>, Status> {
        use wire::read_lineage_delivery_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let absolute = time(required(w.absolute_deadline, "lineage deadline")?)?;
        let intent = meta_raft::replica::DeliveryQuery {
            source_route: route(required(w.source_route, "source route")?)?,
            namespace: w.namespace,
        };
        if meta_protocol::source::lineage::count_key(1, &intent.namespace).is_err() {
            return Err(invalid("invalid lineage deployment"));
        }
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let cut = self
                .root
                .read_lineage_delivery(intent.clone(), cert, d, self.clock.clone())
                .await?;
            let response = wire::LineageDeliveryObservation {
                source_route: Some(wire_route(intent.source_route)),
                applied: Some(wire_log(cut.applied)),
                observed_at: Some(wire_time(cut.observed)),
                observation_expires_at: Some(wire_time(cut.expires)),
                namespace: intent.namespace,
                pending: Some(cut.value.pending),
                candidate: cut
                    .value
                    .candidate
                    .map(|row| wire::LineageDeliveryCandidate {
                        query_id: row.query_id,
                        terminal: row.terminal,
                        payload_sha256: row.digest.to_vec(),
                        frozen_fact: row.payload,
                        event_revision: row.revision,
                    }),
            };
            check_publication(d, self.clock.as_ref(), cut.observed, cut.expires)?;
            Ok(R::Observation(response))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadLineageDeliveryResponse {
            result: Some(result),
        }))
    }

    async fn list_query_terminal_audits(
        &self,
        request: Request<wire::ListQueryTerminalAuditsRequest>,
    ) -> Result<Response<wire::ListQueryTerminalAuditsResponse>, Status> {
        use wire::list_query_terminal_audits_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let absolute = time(required(w.absolute_deadline, "audit page deadline")?)?;
        let intent = meta_raft::replica::QueryAuditListing {
            source_route: route(required(w.source_route, "source route")?)?,
            execution_route: route(required(w.execution_route, "execution route")?)?,
            owner: SqlOwner {
                tenant: w.tenant,
                principal: w.principal,
            },
            authorization_revision: w.authorization_revision,
            limit: w.limit,
            through_revision: w.through_revision,
            after_query_id: w.after_query_id,
        };
        if !intent.valid() {
            return Err(invalid("invalid audit page request"));
        }
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let cut = self
                .root
                .list_query_terminal_audits(intent.clone(), cert, d, self.clock.clone())
                .await?;
            let page = wire::QueryTerminalAuditPage {
                source_route: Some(wire_route(intent.source_route)),
                execution_route: Some(wire_route(intent.execution_route)),
                applied: Some(wire_log(cut.applied)),
                observed_at: Some(wire_time(cut.observed)),
                observation_expires_at: Some(wire_time(cut.expires)),
                tenant: intent.owner.tenant,
                principal: intent.owner.principal,
                authorization_revision: intent.authorization_revision,
                through_revision: cut.value.through_revision,
                after_query_id: intent.after_query_id,
                has_more: Some(cut.value.has_more),
                candidates: cut
                    .value
                    .candidates
                    .into_iter()
                    .map(|item| wire::QueryTerminalAuditCandidate {
                        query_id: item.query_id,
                        primary_revision: item.primary_revision,
                        original_idempotency_key_sha256: item.original_key.to_vec(),
                        terminal_event_id: item.terminal_event_id.to_vec(),
                    })
                    .collect(),
            };
            check_publication(d, self.clock.as_ref(), cut.observed, cut.expires)?;
            Ok(R::Page(page))
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ListQueryTerminalAuditsResponse {
            result: Some(result),
        }))
    }

    async fn read_query_journal_acceptance(
        &self,
        request: Request<wire::ReadQueryJournalAcceptanceRequest>,
    ) -> Result<Response<wire::ReadQueryJournalAcceptanceResponse>, Status> {
        use wire::read_query_journal_acceptance_response::Result as R;
        use wire::QueryJournalRetainedCondition as Condition;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let absolute = time(required(
            w.absolute_deadline,
            "original retained read deadline",
        )?)?;
        let provider = hash(w.expected_journal_provider_certificate_sha256)?;
        let intent = QueryJournalAcceptanceReadIntent {
            source_route: route(required(w.source_route, "source route")?)?,
            execution_route: route(required(w.execution_route, "execution route")?)?,
            owner: SqlOwner {
                tenant: w.tenant,
                principal: w.principal,
            },
            selector: codec::acceptance_selector(
                w.query_id,
                w.audit_query_id,
                w.original_idempotency_key_sha256,
                w.original_scoped_request_sha256,
            )?,
        };
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let condition = |code: Condition, publication: ReadPublication| {
                publication.check(self.clock.as_ref())?;
                Ok(R::Condition(code as i32))
            };
            let (cut, execution_retired) = match self
                .root
                .read_query_journal_acceptance(
                    intent.clone(),
                    cert,
                    provider,
                    d,
                    self.clock.clone(),
                )
                .await?
            {
                JournalAcceptanceRead::Selected {
                    cut,
                    execution_retired,
                } => (cut, execution_retired),
                JournalAcceptanceRead::PendingHeld(publication) => {
                    return condition(Condition::QueryJournalRetainedPendingHeld, publication);
                }
                JournalAcceptanceRead::Conflict(publication) => {
                    return condition(Condition::QueryJournalRetainedConflict, publication);
                }
                JournalAcceptanceRead::ReceiptExpired(publication) => {
                    return condition(Condition::QueryJournalRetainedReceiptExpired, publication);
                }
                JournalAcceptanceRead::Absent(publication) => {
                    return condition(Condition::QueryJournalRetainedAbsent, publication);
                }
                JournalAcceptanceRead::NotAccepted(publication) => {
                    return condition(Condition::QueryJournalRetainedNotAccepted, publication);
                }
            };
            let mut claim = make_claim(&intent, &cut);
            let now = self.now()?;
            let sealed_deadline = d
                .shorten_to(now, cut.expires)
                .map_err(|_| ReadFailure::DeadlineExceeded)?;
            claim.sealed_token = self
                .seal
                .issue_bytes(
                    DOMAIN,
                    &claim.encode_to_vec(),
                    &provider,
                    cut.observed,
                    cut.expires,
                    now,
                    sealed_deadline,
                )
                .map_err(|_| ReadFailure::Unavailable)?;
            let (a, t) = frames(&cut.value)?;
            let v = &cut.value.accepted;
            let original = &v.acceptance;
            let result = R::Observation(wire::QueryJournalAcceptanceObservation {
                source_route: Some(wire_route(intent.source_route)),
                execution_route: Some(wire_route(intent.execution_route)),
                applied: Some(wire_log(cut.applied)),
                observed_at: Some(wire_time(cut.observed)),
                observation_expires_at: Some(wire_time(cut.expires)),
                primary_revision: Some(v.primary_revision),
                tenant: original.subject.tenant.clone(),
                principal: original.subject.principal.clone(),
                query_id: original.original_owner.execution_id.clone(),
                original_idempotency_key_sha256: original.idempotency_key_sha256.to_vec(),
                original_scoped_request_sha256: original.request_fingerprint.to_vec(),
                maximum_event_bytes: Some(v.maximum_event_bytes),
                original_retention_ms: Some(original.retention_ms),
                explicit_key: Some(original.explicit_key),
                canonical_original_accepted_body: cut.value.canonical_body,
                accepted: Some(a),
                terminal: t,
                original_replay_valid_through: v.original_replay_valid_through.map(wire_time),
                frame_claim: Some(claim),
                execution_retired,
                original_write_progress: v.original_write_progress.map(|(phase, fingerprint)|
                    wire::QueryJournalWriteProgress {
                        phase: i32::from(phase),
                        original_commit_fingerprint: fingerprint.map(Vec::from).unwrap_or_default(),
                    }),
                write_commit: v
                    .write_commit
                    .as_ref()
                    .map(|w| wire::QueryJournalWriteCommit {
                        operation_id: w.operation_id.clone(),
                        intent_sha256: w.intent_sha256.to_vec(),
                        absolute_deadline: Some(wire_time(w.absolute_deadline)),
                        committed_at: Some(wire_log(w.committed_at)),
                        acceptance_sha256: w.acceptance_sha256.to_vec(),
                        commit_fingerprint: w.commit_fingerprint.to_vec(),
                        table_uuid: w.table_uuid.to_vec(),
                        expected_head_revision: Some(w.expected_head_revision),
                        committed_head_revision: Some(w.committed_head_revision),
                        namespace_revision: w.namespace_revision,
                        metadata_location_sha256: w.metadata_location_sha256.map(Vec::from).unwrap_or_default(),
                        source_kind: i32::from(w.source_kind),
                        empty_append: w.empty_append,
                        publication_sha256: w.publication_sha256.map(Vec::from).unwrap_or_default(),
                    }),
            });
            check_publication(sealed_deadline, self.clock.as_ref(), now, cut.expires)?;
            Ok(result)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadQueryJournalAcceptanceResponse {
            result: Some(result),
        }))
    }
    async fn read_query_journal_accepted_frame(
        &self,
        request: Request<wire::ReadQueryJournalAcceptedFrameRequest>,
    ) -> Result<Response<wire::ReadQueryJournalAcceptedFrameResponse>, Status> {
        use wire::read_query_journal_accepted_frame_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let absolute = time(required(w.absolute_deadline, "frame read deadline")?)?;
        let mut claim = required(w.original_claim, "exact original claim")?;
        let token = std::mem::take(&mut claim.sealed_token);
        let canonical = claim.encode_to_vec();
        let identity = decode_claim(claim)?;
        let result = async {
            let proof = FrameProof {
                seal: &self.seal,
                certificate: cert,
                canonical: &canonical,
                token: &token,
            };
            let d = proof.start(
                self.clock.as_ref(),
                identity.provider.certificate_sha256,
                absolute,
                identity.expires,
            )?;
            let source = identity.intent.source_route.clone();
            let exec = identity.intent.execution_route.clone();
            let cut = self
                .root
                .redeem_query_journal_claim(identity, cert, d, self.clock.clone())
                .await?;
            let verified = proof.check(self.clock.as_ref(), d, cut.observed, cut.expires)?;
            let (a, t) = frames(&cut.value)?;
            let result = R::Observation(wire::QueryJournalAcceptedFrameObservation {
                source_route: Some(wire_route(source)),
                execution_route: Some(wire_route(exec)),
                applied: Some(wire_log(cut.applied)),
                observed_at: Some(wire_time(cut.observed)),
                observation_expires_at: Some(wire_time(cut.expires)),
                primary_revision: Some(cut.value.accepted.primary_revision),
                accepted: Some(a),
                terminal: t,
                write_frames: cut.value.accepted.write_frames.map(|v| {
                    wire::QueryJournalWriteFrames {
                        redo_event_id: v.redo_event_id.to_vec(),
                        canonical_redo_ref: v.canonical_redo_ref,
                        proposal_event_id: v.proposal_event_id.to_vec(),
                        canonical_proposal_ref: v.canonical_proposal_ref,
                    }
                }),
                provider_policy: Some(policy(
                    cut.value.policy,
                    cut.value.policy_sha256,
                    cut.value.provider_acceptance_sha256,
                )),
                canonical_original_accepted_body: cut.value.canonical_body,
                original_replay_valid_through: cut
                    .value
                    .accepted
                    .original_replay_valid_through
                    .map(wire_time),
            });
            proof.check(self.clock.as_ref(), d, verified, cut.expires)?;
            Ok(result)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadQueryJournalAcceptedFrameResponse {
            result: Some(result),
        }))
    }
    async fn read_query_journal_transfer(
        &self,
        request: Request<wire::ReadQueryJournalTransferRequest>,
    ) -> Result<Response<wire::ReadQueryJournalTransferResponse>, Status> {
        use wire::read_query_journal_transfer_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let absolute = time(required(w.absolute_deadline, "journal transfer deadline")?)?;
        let purpose = match w.purpose {
            1 => JournalTransferReadPurpose::LiveOriginalOwner,
            2 => JournalTransferReadPurpose::OriginalStartedCustody,
            _ => return Err(invalid("exact journal transfer purpose")),
        };
        let intent = QueryJournalTransferReadIntent {
            route: route(required(w.execution_route, "execution route")?)?,
            selector: JournalEventSelector {
                query_id: w.query_id,
                event_id: event(w.event_id)?,
                draft_sha256: hash(w.original_draft_sha256)?,
            },
            terminal: required(w.terminal, "exact original terminal selection")?,
            purpose,
        };
        let route = intent.route.clone();
        let query = intent.selector.query_id.clone();
        let terminal = intent.terminal;
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let cut = self
                .root
                .read_query_journal_transfer(intent, cert, d, self.clock.clone())
                .await?;
            let v = cut.value;
            let t = v.transfer;
            let max = v.policy.maximum_event_bytes;
            let target = t.target_bytes(max).map_err(|_| ReadFailure::Unavailable)?;
            let ack = t
                .acknowledged_ref_bytes(max)
                .map_err(|_| ReadFailure::Unavailable)?;
            let start = t.start_sha256().map(|h| h.to_vec());
            let result = R::Observation(wire::QueryJournalTransferObservation {
                execution_route: Some(wire_route(route)),
                applied: Some(wire_log(cut.applied)),
                observed_at: Some(wire_time(cut.observed)),
                observation_expires_at: Some(wire_time(cut.expires)),
                primary_revision: Some(v.primary_revision),
                purpose: w.purpose,
                phase: t.phase.number().into(),
                query_id: query,
                event_id: t.event_id.to_vec(),
                original_draft_sha256: t.draft_sha256.to_vec(),
                terminal: Some(terminal),
                canonical_original_reserve_body: t.canonical_original_reserve_body,
                canonical_immutable_target: target,
                original_start_sha256: start,
                original_start_certificate_sha256: t
                    .starter
                    .as_ref()
                    .map(|a| a.certificate_sha256.to_vec()),
                original_start_enrollment_revision: t
                    .starter
                    .as_ref()
                    .map(|a| a.enrollment_revision),
                canonical_acknowledged_ref: ack,
                original_event_acceptance_sha256: t.original_event_acceptance_sha256.to_vec(),
                provider_policy: Some(policy(v.policy, v.policy_sha256, v.acceptance_sha256)),
                original_live_valid_through: v.valid_through.map(wire_time),
                original_start_deadline: t.started_deadline.map(wire_time),
            });
            check_publication(d, self.clock.as_ref(), cut.observed, cut.expires)?;
            Ok(result)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadQueryJournalTransferResponse {
            result: Some(result),
        }))
    }
    async fn read_current_journal_provider_actor(
        &self,
        request: Request<wire::ReadCurrentJournalProviderActorRequest>,
    ) -> Result<Response<wire::ReadCurrentSourceActorResponse>, Status> {
        use wire::read_current_source_actor_response::Result as R;
        let cert = certificate(&request)?;
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("journal admission"))?;
        let w = request.into_inner();
        let route = route(required(w.execution_route, "execution route")?)?;
        let absolute = time(required(
            w.absolute_deadline,
            "journal actor read deadline",
        )?)?;
        let result = async {
            let d = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let v = self
                .root
                .read_current_query_journal_provider_actor(route, cert, d, self.clock.clone())
                .await?;
            let result = R::Observation(wire_actor(
                v.route,
                v.actor,
                8,
                v.applied,
                v.observed,
                v.expires_at,
            ));
            check_publication(d, self.clock.as_ref(), v.observed, v.expires_at)?;
            Ok(result)
        }
        .await
        .unwrap_or_else(|e| R::Unavailable(failure(e)));
        Ok(Response::new(wire::ReadCurrentSourceActorResponse {
            result: Some(result),
        }))
    }
}
