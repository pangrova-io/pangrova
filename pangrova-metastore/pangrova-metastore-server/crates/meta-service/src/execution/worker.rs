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
    fields: [Vec<u8>; 8],
) -> Result<(Option<SignedReadTaskApproval>, Vec<u8>), ReadFailure> {
    let [table_free, iceberg, quality, write, external, embedding, paimon, materialization] =
        fields;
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
        || signed.is_materialization() != refresh
        || signed.is_paimon() != append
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
        if w.encoded_len() > transport::WORKER_PROOF_BYTES {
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
                w.embedding_approval, w.paimon_write_approval,w.materialization_approval],
            )?;
            let mut digests: [Vec<u8>; 8] = Default::default();
            let slot = match approval.as_ref() {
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
                embedding_approval_sha256, paimon_write_approval_sha256,materialization_approval_sha256] = digests;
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
                    certificate,
                    deadline,
                    self.clock.clone(),
                )
                .await?;
            let observation = wire::WorkerExecutionAuthorityObservation {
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
                table_free_approval_sha256,
                iceberg_read_approval_sha256,
                quality_read_approval_sha256,
                iceberg_write_approval_sha256,
                external_lance_read_approval_sha256,
                embedding_approval_sha256,
                paimon_write_approval_sha256,
                materialization_approval_sha256,
                iceberg_write_head: v.selected.write_head.map(|h| wire::IcebergWriteHead {
                    canonical_metadata_ref: h.canonical_metadata_ref,
                    table_location: h.table_location,
                    metadata_location: h.metadata_location,
                    format_version: h.format_version.into(),
                }),
            };
            if observation.encoded_len() > transport::WORKER_PROOF_BYTES {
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
        let mut refresh: [Vec<u8>; 8] = Default::default();
        refresh[7] = b"\xffMAT".to_vec();
        assert!(task_approval(&root, refresh.clone())
            .unwrap()
            .0
            .unwrap()
            .is_materialization());
        for other in 0..7 {
            let mut wrong = refresh.clone();
            wrong.swap(7, other);
            assert!(task_approval(&root, wrong.clone()).is_err());
            wrong[7] = refresh[7].clone();
            assert!(task_approval(&root, wrong).is_err());
        }
        let external = b"\xffLXR".to_vec();
        let paimon = b"\xffPWR".to_vec();
        let mut fields: [Vec<u8>; 8] = Default::default();
        fields[6] = paimon.clone();
        let (signed, hash) = task_approval(&root, fields.clone()).unwrap();
        assert_eq!(hash, Sha256::digest(&paimon).to_vec());
        assert!(signed.unwrap().is_paimon());
        for other in 0..6 {
            let mut wrong = fields.clone();
            wrong[other] = vec![1];
            assert!(task_approval(&root, wrong).is_err());
            let mut moved = fields.clone();
            moved.swap(6, other);
            assert!(task_approval(&root, moved).is_err());
        }
        let model = b"\xffEMB".to_vec();
        let (signed, digest) = task_approval(
            &root,
            [
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                model.clone(),
                vec![],
                vec![],
            ],
        )
        .unwrap();
        assert!(signed.unwrap().is_embedding());
        assert_eq!(digest, Sha256::digest(&model).to_vec());
        for other in [
            vec![1],
            b"\xffIWR".to_vec(),
            b"\xffQUA".to_vec(),
            b"\xffICE".to_vec(),
            external.clone(),
        ] {
            assert!(task_approval(
                &root,
                [
                    vec![],
                    vec![],
                    vec![],
                    vec![],
                    vec![],
                    other,
                    vec![],
                    vec![]
                ]
            )
            .is_err());
        }
        assert!(task_approval(
            &root,
            [
                vec![],
                vec![],
                vec![],
                vec![],
                external.clone(),
                model.clone(),
                vec![],
                vec![]
            ]
        )
        .is_err());
        assert!(task_approval(
            &root,
            [
                vec![],
                vec![],
                vec![],
                vec![],
                model.clone(),
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        assert!(task_approval(
            &root,
            [
                model.clone(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        assert!(task_approval(
            &root,
            [
                vec![1],
                vec![],
                vec![],
                vec![],
                vec![],
                model.clone(),
                vec![],
                vec![]
            ]
        )
        .is_err());
        let (selected, digest) = task_approval(
            &root,
            [
                vec![],
                vec![],
                vec![],
                vec![],
                external.clone(),
                vec![],
                vec![],
                vec![],
            ],
        )
        .unwrap();
        assert!(selected.unwrap().is_external_lance());
        assert_eq!(digest, Sha256::digest(&external).to_vec());
        assert!(task_approval(
            &root,
            [
                external.clone(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        for other in [
            vec![1],
            b"\xffIWR".to_vec(),
            b"\xffQUA".to_vec(),
            b"\xffICE".to_vec(),
        ] {
            assert!(task_approval(
                &root,
                [
                    vec![],
                    vec![],
                    vec![],
                    vec![],
                    other.clone(),
                    vec![],
                    vec![],
                    vec![]
                ]
            )
            .is_err());
            assert!(task_approval(
                &root,
                [
                    other,
                    vec![],
                    vec![],
                    vec![],
                    external.clone(),
                    vec![],
                    vec![],
                    vec![]
                ]
            )
            .is_err());
        }
        let write = b"\xffIWR".to_vec();
        let (proof, digest) = task_approval(
            &root,
            [
                vec![],
                vec![],
                vec![],
                write.clone(),
                vec![],
                vec![],
                vec![],
                vec![],
            ],
        )
        .unwrap();
        assert!(proof.unwrap().is_insert());
        assert_eq!(digest, Sha256::digest(&write).to_vec());
        for other in [vec![1], b"\xffQUA".to_vec(), b"\xffICE".to_vec()] {
            assert!(task_approval(
                &root,
                [
                    vec![],
                    vec![],
                    vec![],
                    other.clone(),
                    vec![],
                    vec![],
                    vec![],
                    vec![]
                ]
            )
            .is_err());
            assert!(task_approval(
                &root,
                [
                    other,
                    vec![],
                    vec![],
                    write.clone(),
                    vec![],
                    vec![],
                    vec![],
                    vec![]
                ]
            )
            .is_err());
        }
        assert!(task_approval(
            &root,
            [
                write,
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        let (old, hash) = task_approval(
            &root,
            [
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
            ],
        )
        .unwrap();
        let marker = b"\xffICE".to_vec();
        assert!(task_approval(
            &root,
            [
                marker.clone(),
                Vec::new(),
                Vec::new(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        assert!(task_approval(
            &root,
            [
                vec![1],
                marker.clone(),
                Vec::new(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        assert!(task_approval(
            &root,
            [
                Vec::new(),
                vec![1],
                Vec::new(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .is_err());
        assert!(task_approval(
            &root,
            [
                Vec::new(),
                marker,
                Vec::new(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![]
            ]
        )
        .unwrap()
        .0
        .unwrap()
        .is_iceberg());
        let quality = b"\xffQUA".to_vec();
        let (signed, hash_quality) = task_approval(
            &root,
            [
                vec![],
                vec![],
                quality.clone(),
                vec![],
                vec![],
                vec![],
                vec![],
                vec![],
            ],
        )
        .unwrap();
        assert!(signed.unwrap().is_quality());
        assert_eq!(hash_quality, Sha256::digest(&quality).to_vec());
        for (plain, ice, child) in [
            (vec![1], vec![], quality.clone()),
            (vec![], b"\xffICE".to_vec(), quality.clone()),
            (vec![], quality.clone(), vec![]),
            (quality, vec![], vec![]),
            (vec![], vec![], b"\xffICE".to_vec()),
            (vec![], vec![], vec![1]),
        ] {
            assert!(task_approval(
                &root,
                [plain, ice, child, vec![], vec![], vec![], vec![], vec![]]
            )
            .is_err());
        }
        assert!(old.is_none() && hash.is_empty());
        for size in [1, SignedReadTaskApproval::MAX_BYTES] {
            let raw = vec![5; size];
            let (signed, hash) = task_approval(
                &root,
                [
                    raw.clone(),
                    Vec::new(),
                    Vec::new(),
                    vec![],
                    vec![],
                    vec![],
                    vec![],
                    vec![],
                ],
            )
            .unwrap();
            let signed = signed.unwrap();
            assert_eq!(signed.raw, raw);
            assert_eq!(hash, Sha256::digest(&raw).to_vec());
            assert_eq!(
                route(wire::ReadRoute::decode(&*signed.canonical_root_route).unwrap()).unwrap(),
                root
            );
        }
        assert!(matches!(
            task_approval(
                &root,
                [
                    vec![1; SignedReadTaskApproval::MAX_BYTES + 1],
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    vec![],
                    vec![],
                    vec![]
                ]
            ),
            Err(ReadFailure::PermissionDenied)
        ));
    }
}
