// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source::generation::Query;
use meta_raft::replica::ReadDeadline;
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadGenerationRequest,
) -> Result<Response<wire::ReadGenerationResponse>, Status> {
    use wire::read_generation_response::Result as R;
    let target = route(required(request.route.clone(), "generation route")?)?;
    let absolute = time(required(request.absolute_deadline, "generation deadline")?)?;
    use meta_protocol::source::generation::Position;
    use meta_protocol::source::generation::dataset::LanceInput;
    use wire::read_generation_request::Selector;
    let query = match required(request.selector.clone(), "generation selection")? {
        Selector::NativeTextReader(bytes)=>Query::NativeIndexReader(Box::new(meta_protocol::source::generation::native_reader::Selection::decode_for(&bytes,true).map_err(|_|invalid("invalid original text index reader"))?)),
        Selector::NativeIndexReader(bytes)=>Query::NativeIndexReader(Box::new(meta_protocol::source::generation::native_reader::Selection::decode(&bytes).map_err(|_|invalid("invalid Native index reader"))?)),
        Selector::DatasetReader(bytes) if matches!(bytes.first().copied(), Some(LanceInput::ORIGINALS | LanceInput::VERIFY)) =>
            Query::DatasetLance(Box::new(LanceInput::decode(&bytes).map_err(|_|invalid("invalid Dataset export input"))?)),
        Selector::DatasetReader(bytes)=>Query::Dataset(Box::new(meta_protocol::source::generation::dataset::Selection::decode(&bytes).map_err(|_|invalid("invalid retained Dataset source"))?)),
        Selector::GeneratedReader(bytes) => Query::Reader(Box::new(meta_protocol::source::generation::reader::Selection::decode(&bytes)
            .map_err(|_| invalid("invalid foreground generated reader"))?)),
        Selector::AppendTarget(a) => Query::AppendTarget {
            tenant: a.tenant,
            origin: meta_protocol::source::generation::append::Origin {
                query: a.query,
                proposal: a
                    .proposal_sha256
                    .try_into()
                    .map_err(|_| invalid("generated append target"))?,
                target: a.target_column,
            },
        },
        Selector::Multipart(target) => {
            let page = required(target.page, "generation multipart page")?;
            let id = required(page.identity, "multipart identity")?;
            let bounds = || invalid("multipart page selector");
            Query::Multipart {
                tenant: id.tenant,
                job: id.job,
                original: page
                    .original_sha256
                    .as_slice()
                    .try_into()
                    .map_err(|_| bounds())?,
                position: page.position.try_into().map_err(|_| bounds())?,
                fence: target.fence,
                epoch: target.epoch,
                ordinal: target.ordinal.try_into().map_err(|_| bounds())?,
                after: target.after_part.try_into().map_err(|_| bounds())?,
            }
        }
        Selector::Completion(page) => {
            let id = required(page.identity, "generation completion identity")?;
            Query::Completion {
                tenant: id.tenant,
                job: id.job,
                original: page
                    .original_sha256
                    .as_slice()
                    .try_into()
                    .map_err(|_| invalid("generation original digest"))?,
                position: page
                    .position
                    .try_into()
                    .map_err(|_| invalid("generation page position"))?,
            }
        }
        Selector::ExecutionSha256(d) => Query::Execution(
            d.as_slice()
                .try_into()
                .map_err(|_| invalid("generation execution id"))?,
        ),
        Selector::Identity(id) => Query::Exact {
            tenant: id.tenant,
            job: id.job,
        },
        Selector::Schedule(queue) => Query::Queue {
            ready: queue.ready_to_publish,
            limit: queue.limit,
            memory: queue.available_memory,
            after: match queue.after {
                Some(cursor) => {
                    let id = required(cursor.identity, "generation cursor")?;
                    Some(Position {
                        tenant: id.tenant,
                        job: id.job,
                        created: cursor.created_micros,
                    })
                }
                None => None,
            },
        },
    };
    query
        .validate()
        .map_err(|_| invalid("generation selection"))?;
    let position = |v: Position| wire::GenerationCursor {
        identity: Some(wire::GenerationIdentity {
            tenant: v.tenant,
            job: v.job,
        }),
        created_micros: v.created,
    };
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_generation(target, query, certificate, d, service.clock.clone())
            .await?;
        let page = wire::GenerationObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            original: v.value.original,
            generated_source_hold: v.value.generated_hold,
            generated_publication: v.value.generated_publication,
            dataset_publication: v.value.dataset_publication,
            native_index_reader:v.value.native_index_reader.unwrap_or_default(),
            native_text_reader:v.value.native_text_reader.unwrap_or_default(),
            failed_page:v.value.failed.map(|(f,reason,at)| wire::GenerationFailedPage{rank:u32::from(f.position),
                lease_fence:f.fence,reason_sha256:reason.to_vec(),failed_at:Some(wire_time(at)),reported_count:u32::from(f.reported)}),
            reported_progress: v.value.reported.map(|(completed_pages, expected_pages, revision, at)| wire::GenerationReportedProgress {
                completed_pages, expected_pages, revision, last_completed_at: Some(wire_time(at)),
            }),
            multipart: v.value.multipart.map(|(state, reserved_bytes, etags)| {
                wire::GenerationMultipartReceipts {
                    state,
                    reserved_bytes,
                    etags,
                }
            }),
            cancelled_at: v.value.cancelled.map(wire_time),
            grant: v
                .value
                .grant
                .map(|(hash, roles)| wire::GenerationDispatchGrant {
                    authority_sha256: hash.to_vec(),
                    current_direct_roles: roles,
                }),
            completion: v.value.completion.and_then(|(lease, proof)| {
                proof
                    .completed
                    .map(|(at, bytes)| wire::GenerationCompletionEvidence {
                        acquired_at: Some(wire_time(proof.acquired)),
                        issued_at: Some(wire_time(proof.issued)),
                        expires_at: Some(wire_time(lease.until)),
                        completed_at: Some(wire_time(at)),
                        native_report: bytes,
                        issued_attempt: proof.issue.attempt,
                    })
            }),
            publication: v.value.publication.map(|(revision, proof)| {
                wire::GenerationPublicationProof {
                    revision,
                    manifest_sha256: proof.manifest.to_vec(),
                    reports_sha256: proof.reports.to_vec(),
                    published_at: Some(wire_time(proof.at)),
                }
            }),
            next_page: v.value.next_page,
            candidates: v
                .value
                .candidates
                .into_iter()
                .map(|(v, sha, memory)| wire::GenerationCandidate {
                    position: Some(position(v)),
                    sha256: sha.to_vec(),
                    required_memory: memory,
                })
                .collect(),
            next: v.value.next.map(position),
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadGenerationResponse {
        result: Some(result),
    }))
}
