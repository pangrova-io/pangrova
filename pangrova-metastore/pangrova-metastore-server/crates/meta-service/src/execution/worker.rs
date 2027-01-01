//! Exact Worker role2 task proof on the existing ExecutionOwnerService.
use super::*;
use meta_raft::replica::{SignedReadTaskApproval, WorkerExecutionProofIntent};
use prost::Message;
use sha2::{Digest, Sha256};
fn digest(v: Vec<u8>) -> Result<[u8; 32], Status> {
    let parsed: [u8; 32] = v
        .try_into()
        .map_err(|_| invalid("original Worker task digest length"))?;
    if parsed == [0; 32] {
        return Err(invalid("original Worker task digest zero"));
    }
    Ok(parsed)
}

fn task_approval(
    root: &meta_protocol::command::MetaScopeRoute,
    fields: [Vec<u8>; 20],
) -> Result<(Option<SignedReadTaskApproval>, Vec<u8>), ReadFailure> {
    let [table_free, iceberg, quality, write, external, embedding, paimon, materialization, event, ordinary, remote, cdc, paimon_read, materialization_reader, protected_lance, ordinary_scalar, dataset_flight, lance_quality, dataset_snapshot, generation] =
        fields;
    let read = !paimon_read.is_empty();
    let reader = !materialization_reader.is_empty();
    let scalar=!ordinary_scalar.is_empty();
    let snapshot=!dataset_snapshot.is_empty();
    let job=!generation.is_empty();
    let flight = !dataset_flight.is_empty();
    let native_quality = !lance_quality.is_empty();
    let protected = !protected_lance.is_empty();
    let ingestion = !cdc.is_empty();
    let shuffle = !remote.is_empty();
    let lance_ordinary = !ordinary.is_empty();
    let realtime = !event.is_empty();
    let refresh = !materialization.is_empty();
    let append = !paimon.is_empty();
    let managed = !iceberg.is_empty();
    let child = !quality.is_empty();
    let insert = !write.is_empty();
    let lance = !external.is_empty();
    let model = !embedding.is_empty();
    let mut populated = [
        table_free,
        iceberg,
        quality,
        write,
        external,
        embedding,
        paimon,
        materialization,
        event,
        ordinary,
        remote,
        cdc,
        paimon_read,
        materialization_reader,
        protected_lance,
        ordinary_scalar,
        dataset_flight,lance_quality,dataset_snapshot,generation,
    ]
    .into_iter()
    .filter(|v| !v.is_empty());
    let raw = populated.next().unwrap_or_default();
    if populated.next().is_some() {
        return Err(ReadFailure::PermissionDenied);
    }
    if raw.is_empty() {
        return Ok((None, Vec::new()));
    }
    if raw.len() > SignedReadTaskApproval::MAX_BYTES {
        return Err(ReadFailure::PermissionDenied);
    }
    let digest = Sha256::digest(&raw).to_vec();
    let signed = SignedReadTaskApproval {
        canonical_root_route: wire_route(root.clone()).encode_to_vec(),
        raw,
    };
    if signed.is_iceberg() != managed
        || signed.is_quality() != child
        || signed.is_insert() != insert
        || signed.is_iceberg_cdc() != ingestion
        || signed.is_remote_shuffle() != shuffle
        || signed.is_lance_ordinary() != lance_ordinary
        || signed.is_realtime_event() != realtime
        || signed.is_materialization() != refresh
        || signed.is_ordinary_scalar() != scalar
        || signed.is_dataset_snapshot()!=snapshot
        || signed.is_generation()!=job
        || signed.is_dataset_flight() != flight
        || signed.is_lance_quality()!=native_quality
        || signed.is_protected_lance() != protected
        || signed.is_materialization_reader() != reader
        || signed.is_paimon() != append
        || signed.is_paimon_read() != read
        || signed.is_external_lance() != lance
        || signed.is_embedding() != model
    {
        return Err(ReadFailure::PermissionDenied);
    }
    Ok((Some(signed), digest))
}

impl ExecutionOwnerService {
    pub(super) async fn original_worker_execution_authority(
        &self,
        request: Request<wire::ReadWorkerExecutionAuthorityRequest>,
    ) -> Result<Response<wire::ReadWorkerExecutionAuthorityResponse>, Status> {
        use wire::read_worker_execution_authority_response::Result as W;
        let certificate = crate::transport::certificate(&request)?;
        let w = request.into_inner();
        let seal_only = w.compaction_seal_only;
        if seal_only == Some(false) {
            return Err(invalid("compaction seal purpose must be explicit"));
        }
        let materialization_reader = !w.materialization_reader_approval.is_empty();
        let ordinary_scalar=!w.ordinary_lance_scalar_approval.is_empty();
        let protected_lance=!w.protected_lance_read_approval.is_empty();
        let lance_quality=!w.lance_quality_approval.is_empty();
        let materialization_empty=w.materialization_approval.starts_with(b"\xffMAE");
        let materialization_native=w.materialization_approval.starts_with(b"\xffMNF")||w.materialization_approval.starts_with(b"\xffMDW")||w.materialization_approval.starts_with(b"\xffMIV");
        let request_limit = if materialization_reader { transport::WORKER_MRD_REQUEST_BYTES } else { transport::WORKER_PROOF_BYTES };
        if w.encoded_len() > request_limit {
            return Err(invalid("original Worker task proof request bound"));
        }
        let root = route(required(w.root_route, "original Worker root route")?)?;
        let registry = route(required(
            w.worker_registry_route,
            "original Worker registry route",
        )?)?;
        let absolute = time(required(
            w.status_deadline,
            "original Worker task read deadline",
        )?)?;
        let intent = WorkerExecutionProofIntent {
            execution: w.execution_id,
            task_id: w.task_id,
            owner_id: w.owner_id,
            owner_incarnation: w.owner_incarnation,
            canonical_attempt_body: w.canonical_attempt_body,
            fencing_token: required(w.fencing_token, "original execution fencing token")?,
            attempt_sha256: digest(w.attempt_sha256)?,
            request_sha256: digest(w.original_request_sha256)?,
            seal_sha256: digest(w.admission_seal_sha256)?,
            original_control_epoch: required(w.original_control_epoch, "original control epoch")?,
        };
        if !intent.validate() {
            return Err(invalid("original Worker task proof selector"));
        }
        let result = async {
            let _permit = self
                .admission
                .try_acquire()
                .map_err(|_| ReadFailure::Unavailable)?;
            let deadline = ReadDeadline::for_request(self.clock.as_ref(), absolute)?;
            let (approval, approval_digest) = task_approval(
                &root,
                [w.table_free_approval,
                w.iceberg_read_approval,
                w.quality_read_approval,
                w.iceberg_write_approval,
                w.external_lance_read_approval,
                w.embedding_approval, w.paimon_write_approval,w.materialization_approval, w.realtime_event_approval, w.lance_ordinary_approval, w.remote_shuffle_approval,w.iceberg_cdc_approval, w.paimon_read_approval, w.materialization_reader_approval,w.protected_lance_read_approval,w.ordinary_lance_scalar_approval, w.dataset_blob_flight_approval,w.lance_quality_approval,w.dataset_snapshot_scan_approval,w.generation_approval],
            )?;
            if seal_only.is_some() && approval.is_some() {
                return Err(ReadFailure::PermissionDenied);
            }
            let mut digests: [Vec<u8>; 20] = Default::default();
            let slot = match approval.as_ref() {
                Some(a) if a.is_ordinary_scalar() => 15,
                Some(a) if a.is_generation()=>19,
                Some(a) if a.is_dataset_snapshot()=>18,
                Some(a) if a.is_dataset_flight() => 16,
                Some(a) if a.is_lance_quality()=>17,
                Some(a) if a.is_protected_lance() => 14,
                Some(a) if a.is_materialization_reader() => 13,
                Some(a) if a.is_paimon_read() => 12,
                Some(a) if a.is_iceberg_cdc() => 11,
                Some(a) if a.is_remote_shuffle() => 10,
                Some(a) if a.is_lance_ordinary()=>9,
                Some(a) if a.is_realtime_event() => 8,
                Some(a) if a.is_materialization()=>7,
                Some(a) if a.is_paimon() => 6,
                Some(a) if a.is_embedding() => 5,
                Some(a) if a.is_external_lance() => 4,
                Some(a) if a.is_insert() => 3,
                Some(a) if a.is_quality() => 2,
                Some(a) if a.is_iceberg() => 1,
                _ => 0,
            };
            digests[slot] = approval_digest;
            let [table_free_approval_sha256, iceberg_read_approval_sha256, quality_read_approval_sha256,
                iceberg_write_approval_sha256, external_lance_read_approval_sha256,
                embedding_approval_sha256, paimon_write_approval_sha256,materialization_approval_sha256,realtime_event_approval_sha256,lance_ordinary_approval_sha256,
                remote_shuffle_approval_sha256,iceberg_cdc_approval_sha256, paimon_read_approval_sha256, materialization_reader_approval_sha256,protected_lance_read_approval_sha256,ordinary_lance_scalar_approval_sha256, dataset_blob_flight_approval_sha256,lance_quality_approval_sha256,dataset_snapshot_scan_approval_sha256,generation_approval_sha256] = digests;
            // The state machine takes ownership of the task and its canonical
            // attempt body. Only these fixed-width fields are echoed.
            let WorkerExecutionProofIntent {
                attempt_sha256,
                request_sha256,
                seal_sha256,
                original_control_epoch,
                ..
            } = intent;
            let v = self
                .root
                .read_worker_execution_authority(
                    root,
                    registry,
                    intent,
                    approval,
                    seal_only.is_some(),
                    certificate,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            let observation = wire::WorkerExecutionAuthorityObservation {
                compaction_seal_only: seal_only,
                original_source_frame_policy_sha256: v.selected.original_frame_policy.map(|v| v.to_vec()),
                root_route: Some(wire_route(v.root)),
                worker_registry_route: Some(wire_route(v.worker_registry)),
                selected_source_route: Some(wire_route(v.source)),
                selected_execution_route: Some(wire_route(v.selected.execution_route)),
                applied: Some(crate::codec::wire_log(v.applied)),
                observed_at: Some(wire_time(v.observed)),
                expires_at: Some(wire_time(v.expires_at)),
                task_revision: Some(v.selected.task_revision),
                selected_worker: Some(crate::registry::wire_worker_fence(v.selected.worker_fence)),
                worker_enrollment_revision: Some(v.selected.worker_enrollment_revision),
                worker_registration_revision: Some(v.selected.worker_registration_revision),
                attempt_sha256: attempt_sha256.to_vec(),
                original_request_sha256: request_sha256.to_vec(),
                admission_seal_sha256: seal_sha256.to_vec(),
                original_control_epoch: Some(original_control_epoch),
                protected_lance_read_approval_sha256,
                ordinary_lance_scalar_approval_sha256,
                ordinary_lance_scalar_input:v.selected.ordinary_scalar_input.unwrap_or_default(),
                dataset_blob_flight_approval_sha256,
                lance_quality_approval_sha256,lance_quality_input:v.selected.lance_quality_input.unwrap_or_default(),
                dataset_snapshot_scan_approval_sha256,
                generation_approval_sha256,
                protected_lance_input:v.selected.protected_lance_input.unwrap_or_default(),
                table_free_approval_sha256,
                iceberg_read_approval_sha256,
                quality_read_approval_sha256,
                iceberg_write_approval_sha256,
                external_lance_read_approval_sha256,
                embedding_approval_sha256,
                paimon_write_approval_sha256,
                materialization_approval_sha256,
                realtime_event_approval_sha256,
                lance_ordinary_approval_sha256,
                remote_shuffle_approval_sha256,
                iceberg_cdc_approval_sha256,
                paimon_read_approval_sha256,
                materialization_reader_approval_sha256,
                materialization_reader_original_membership: v.selected.materialization_reader.as_ref()
                    .map_or_else(Vec::new, |proof| proof.canonical_membership.clone()),
                materialization_reader_generation: v.selected.materialization_reader.as_ref()
                    .map_or_else(Vec::new, |proof| proof.canonical_generation.clone()),
                materialization_empty_declaration:v.selected.materialization_empty_declaration.unwrap_or_default(),
                materialization_native_input:v.selected.materialization_native_input.unwrap_or_default(),
                shuffle_iceberg_native_input: v.selected.shuffle_iceberg_native_input.unwrap_or_default(),
                iceberg_write_head: v.selected.write_head.map(|h| wire::IcebergWriteHead {
                    canonical_metadata_ref: h.canonical_metadata_ref,
                    table_location: h.table_location,
                    metadata_location: h.metadata_location,
                    format_version: h.format_version.into(),
                }),
            };
            let response_limit = if ordinary_scalar || protected_lance || lance_quality || materialization_reader || materialization_empty || materialization_native || !observation.shuffle_iceberg_native_input.is_empty() { transport::WORKER_MRD_PROOF_BYTES } else { transport::WORKER_PROOF_BYTES };
            if observation.encoded_len() > response_limit {
                return Err(ReadFailure::Unavailable);
            }
            v.publication.check(self.clock.as_ref())?;
            Ok(W::Observation(observation))
        }
        .await
        .unwrap_or_else(|e| W::Unavailable(codec::unavailable(e)));
        Ok(Response::new(wire::ReadWorkerExecutionAuthorityResponse {
            result: Some(result),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{command::MetaScopeRoute, root::directory::ROOT_DIRECTORY_SCOPE};

    #[test]
    fn only_empty_approval_selects_the_original_write_path() {
        let root = MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
            owner_epoch: 1,
            directory_revision: 2,
            authority_epoch: 3,
        };
        // Each marker may occupy just its own field. Cover every pair, including
        // a repeated marker and a different valid marker in the second slot.
        let markers: [&[u8]; 20] = [
            &[1], b"\xffICE", b"\xffQUA", b"\xffIWR", b"\xffLXR", b"\xffEMB",
            b"\xffPWR", b"\xffMAT", b"\xffEVT", b"\xffLOR", b"\xffSHF", b"\xffCDC", b"\xffPRD", b"\xffMRD",b"\xffLPR",b"\xffLSR",b"\xffDBF",b"\xffLQR",b"\xffDSS",b"\xffGEN",
        ];
        let (old, hash) = task_approval(&root, Default::default()).unwrap();
        assert!(old.is_none() && hash.is_empty());
        for (slot, marker) in markers.iter().enumerate() {
            let mut fields: [Vec<u8>; 20] = Default::default();
            fields[slot] = marker.to_vec();
            let (signed, hash) = task_approval(&root, fields.clone()).unwrap();
            let selected = signed.unwrap();
            assert_eq!(hash, Sha256::digest(marker).to_vec());
            assert_eq!(selected.raw.as_slice(), *marker);
            let purposes = [
                selected.is_iceberg(),
                selected.is_quality(),
                selected.is_insert(),
                selected.is_external_lance(),
                selected.is_embedding(),
                selected.is_paimon(),
                selected.is_materialization(),
                selected.is_realtime_event(),
                selected.is_lance_ordinary(),
                selected.is_remote_shuffle(),
                selected.is_iceberg_cdc(),
                selected.is_paimon_read(),
                selected.is_materialization_reader(),
                selected.is_protected_lance(),
                selected.is_ordinary_scalar(),
                selected.is_dataset_flight(),
                selected.is_lance_quality(),
                selected.is_dataset_snapshot(),
                selected.is_generation(),
            ];
            for (index, active) in purposes.into_iter().enumerate() {
                assert_eq!(active, slot == index + 1);
            }
            for (other, second) in markers.iter().enumerate() {
                if other == slot {
                    continue;
                }
                let mut wrong = fields.clone();
                wrong.swap(slot, other);
                assert!(task_approval(&root, wrong.clone()).is_err());
                wrong[slot] = marker.to_vec();
                assert!(task_approval(&root, wrong.clone()).is_err());
                wrong[other] = second.to_vec();
                assert!(task_approval(&root, wrong).is_err());
            }
        }
        for size in [1, SignedReadTaskApproval::MAX_BYTES] {
            let raw = vec![5; size];
            let mut fields: [Vec<u8>; 20] = Default::default();
            fields[0] = raw.clone();
            let (signed, hash) = task_approval(&root, fields).unwrap();
            let signed = signed.unwrap();
            assert_eq!(signed.raw, raw);
            assert_eq!(hash, Sha256::digest(&raw).to_vec());
            assert_eq!(
                route(wire::ReadRoute::decode(&*signed.canonical_root_route).unwrap()).unwrap(),
                root
            );
        }
        let mut oversized: [Vec<u8>; 20] = Default::default();
        oversized[0] = vec![1; SignedReadTaskApproval::MAX_BYTES + 1];
        assert!(matches!(
            task_approval(&root, oversized),
            Err(ReadFailure::PermissionDenied)
        ));
    }
}
