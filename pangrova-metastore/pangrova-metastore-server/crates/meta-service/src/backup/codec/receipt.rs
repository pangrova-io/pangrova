//! One mapping for cold admission intent and kind in both directions.
//! Persistence tags are independent of the generated transport enums.
use super::*;
use meta_protocol::receipt::{admission::ReceiptAdmissionPurpose as P, archive::ReceiptKind};
use meta_protocol::storage::CodecError;
use wire::{MetaReceiptAdmissionKind as Kind, MetaReceiptAdmissionPurpose as Purpose};

const PURPOSES: [(P, Purpose); 14] = [
    (P::WorkerMutation, Purpose::WorkerMutation),
    (P::WorkerResolve, Purpose::WorkerResolve),
    (P::ExecutionMutation, Purpose::ExecutionMutation),
    (P::ExecutionResolve, Purpose::ExecutionResolve),
    (P::QueryJournalMutation, Purpose::QueryJournalMutation),
    (P::QueryJournalResolve, Purpose::QueryJournalResolve),
    (P::TaskWindowMutation, Purpose::TaskWindowMutation),
    (P::TaskWindowResolve, Purpose::TaskWindowResolve),
    (P::SourceAuthorityMutation, Purpose::SourceAuthorityMutation),
    (P::SourceAuthorityResolve, Purpose::SourceAuthorityResolve),
    (P::SourceBootstrapMutation, Purpose::SourceBootstrapMutation),
    (P::SourceBootstrapResolve, Purpose::SourceBootstrapResolve),
    (
        P::SourceAuthorityHistoryRead,
        Purpose::SourceAuthorityHistoryRead,
    ),
    (P::SourceCdcStatus, Purpose::SourceCdcStatus),
];

pub(in crate::backup) fn wire_purpose(purpose: P) -> Result<(i32, i32), CodecError> {
    let (_, tag) = PURPOSES
        .iter()
        .find(|(p, _)| *p == purpose)
        .ok_or(CodecError::Kind)?;
    Ok((*tag as i32, wire_kind(purpose)? as i32))
}

fn wire_kind(purpose: P) -> Result<Kind, CodecError> {
    Ok(match purpose.kind() {
        ReceiptKind::Worker => Kind::Worker,
        ReceiptKind::SourceAuthority => Kind::SourceAuthority,
        ReceiptKind::ExecutionOwner => Kind::ExecutionOwner,
        ReceiptKind::QueryJournal => Kind::QueryJournal,
        ReceiptKind::TaskWindow => Kind::TaskWindow,
        _ => return Err(CodecError::Kind),
    })
}

fn decode_purpose(raw: i32, kind: i32) -> Result<P, Status> {
    let purpose = Purpose::try_from(raw).map_err(|_| invalid())?;
    let (p, _) = PURPOSES
        .iter()
        .find(|(_, tag)| *tag == purpose)
        .ok_or_else(invalid)?;
    if kind != wire_kind(*p).map_err(|_| invalid())? as i32 {
        return Err(invalid());
    }
    Ok(*p)
}
pub(in crate::backup) fn receipt_admission_claim(
    v: &wire::MetaBackupReadClaim,
    intent_length: u64,
    intent_body_sha256: [u8; 32],
    witness_length: u64,
    witness_sha256: [u8; 32],
) -> Result<meta_raft::replica::ReceiptAdmissionRangeClaim, Status> {
    use wire::meta_backup_read_claim::CapturedArchiveMember as M;

    let Some(M::ReceiptAdmissionWitness(w)) = &v.captured_archive_member else {
        return Err(invalid());
    };
    if !v.canonical_snapshot_manifest_sha256.is_empty()
        || w.archive_operation_id.is_empty()
        || w.archive_operation_id.len() > 128
    {
        return Err(invalid());
    }
    let purpose = decode_purpose(w.purpose, w.receipt_kind)?;
    if purpose.requires_original_deadline() != w.original_absolute_deadline.is_some() {
        return Err(invalid());
    }
    let kind = purpose.kind();
    Ok(meta_raft::replica::ReceiptAdmissionRangeClaim {
        root_route: route(required(v.route.clone(), "root route")?)?,
        scope_route: route(required(
            w.scope_route.clone(),
            "exact original operation scope",
        )?)?,
        purpose,
        kind,
        operation_id: w.archive_operation_id.clone(),
        intent_sha256: hash(w.stable_intent_sha256.clone())?,
        user_certificate: hash(w.original_user_certificate_sha256.clone())?,
        actor_sha256: hash(w.original_user_authority_sha256.clone())?,
        original_deadline: w.original_absolute_deadline.map(time).transpose()?,
        root_commitment: hash(w.root_commitment_sha256.clone())?,
        expected_applied: log(w.expected_applied.clone())?,
        original: reference(v.original.clone())?,
        absolute_deadline: time(required(v.absolute_deadline, "operation read deadline")?)?,
        required_through: time(required(v.required_through, "original retention horizon")?)?,
        offset: required(v.offset, "original range offset")?,
        length: required(v.length, "original range length")?,
        intent_length,
        intent_body_sha256,
        witness_length,
        witness_sha256,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::command::InstantValue;

    fn route(scope: &[u8]) -> wire::ReadRoute {
        wire::ReadRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: scope.to_vec(),
            owner_epoch: Some(1),
            directory_revision: Some(1),
            authority_epoch: Some(1),
        }
    }
    fn source_claim(
        purpose: i32,
        kind: i32,
        deadline: Option<InstantValue>,
    ) -> wire::MetaBackupReadClaim {
        wire::MetaBackupReadClaim {
            route: Some(route(meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE)),
            canonical_snapshot_manifest_sha256: Vec::new(),
            original: Some(wire::MetaBackupObjectRevision {
                target: Some(wire::MetaBackupObjectTarget {
                    provider: 1,
                    provider_scope_sha256: vec![3; 32],
                    object_key: "archive/original".into(),
                    size_bytes: Some(5),
                    content_sha256: vec![4; 32],
                }),
                version_id: "v1".into(),
            }),
            absolute_deadline: Some(wire_time(InstantValue {
                epoch_second: 500,
                nano: 0,
            })),
            offset: Some(0),
            length: Some(5),
            required_through: Some(wire_time(InstantValue {
                epoch_second: 900,
                nano: 0,
            })),
            captured_archive_member: Some(
                wire::meta_backup_read_claim::CapturedArchiveMember::ReceiptAdmissionWitness(
                    wire::MetaReceiptAdmissionWitness {
                        scope_route: Some(route(
                            meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
                        )),
                        purpose,
                        receipt_kind: kind,
                        archive_operation_id: b"original-source-op".to_vec(),
                        stable_intent_sha256: vec![5; 32],
                        original_user_certificate_sha256: vec![6; 32],
                        original_user_authority_sha256: vec![7; 32],
                        original_absolute_deadline: deadline.map(wire_time),
                        root_commitment_sha256: vec![8; 32],
                        expected_applied: Some(wire::RaftLogId {
                            term: Some(1),
                            node_id: Some(1),
                            index: Some(9),
                        }),
                    },
                ),
            ),
        }
    }
    #[test]
    fn receipt_admission_claim_maps_source_and_historical_purposes_exactly() {
        let deadline = InstantValue {
            epoch_second: 400,
            nano: 0,
        };
        let cases = [
            (9, P::SourceAuthorityMutation, ReceiptKind::SourceAuthority),
            (10, P::SourceAuthorityResolve, ReceiptKind::SourceAuthority),
            (11, P::SourceBootstrapMutation, ReceiptKind::SourceAuthority),
            (12, P::SourceBootstrapResolve, ReceiptKind::SourceAuthority),
            (
                13,
                P::SourceAuthorityHistoryRead,
                ReceiptKind::SourceAuthority,
            ),
            (14, P::SourceCdcStatus, ReceiptKind::SourceAuthority),
        ];
        for (wire_purpose, purpose, kind) in cases {
            let claim = source_claim(
                wire_purpose,
                match kind {
                    ReceiptKind::SourceAuthority => 4,
                    _ => unreachable!(),
                },
                if purpose.is_history_read() {
                    None
                } else {
                    Some(deadline)
                },
            );
            let parsed = receipt_admission_claim(&claim, 512, [8; 32], 64, [9; 32]).unwrap();
            assert_eq!(parsed.purpose, purpose);
            assert_eq!(parsed.kind, kind);
            assert_eq!(parsed.operation_id, b"original-source-op");
            assert_eq!(parsed.intent_sha256, [5; 32]);
            assert_eq!(parsed.intent_body_sha256, [8; 32]);
            assert_eq!(parsed.intent_length, 512);
            assert_eq!(parsed.witness_sha256, [9; 32]);
            assert_eq!(parsed.witness_length, 64);
            assert_eq!(
                parsed.scope_route.scope_id,
                meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
            );
            assert_eq!(
                parsed.original_deadline,
                if purpose.is_history_read() {
                    None
                } else {
                    Some(deadline)
                }
            );
            assert_eq!(
                parsed.expected_applied,
                PersistedLogId {
                    term: 1,
                    node_id: 1,
                    index: 9
                }
            );
        }
        // A mismatched receipt kind, unknown purpose and unknown kind stay invalid
        // before any authority/provider I/O.
        assert!(
            receipt_admission_claim(&source_claim(13, 10, None), 512, [8; 32], 64, [9; 32])
                .is_err()
        );
        assert!(
            receipt_admission_claim(&source_claim(15, 4, None), 512, [8; 32], 64, [9; 32]).is_err()
        );
        assert!(receipt_admission_claim(
            &source_claim(9, 5, Some(deadline)),
            512,
            [8; 32],
            64,
            [9; 32]
        )
        .is_err());
    }

    #[test]
    fn receipt_admission_binds_all_purposes_to_exact_kind_and_deadline() {
        let t = InstantValue {
            epoch_second: 400,
            nano: 0,
        };
        for (i, kind) in [2, 2, 10, 10, 13, 13, 14, 14, 4, 4, 4, 4, 4, 4]
            .into_iter()
            .enumerate()
        {
            let raw = (i + 1) as i32;
            let p = decode_purpose(raw, kind).unwrap();
            assert_eq!(wire_purpose(p).unwrap(), (raw, kind));
            assert!(decode_purpose(raw, 0).is_err());
            let must_have = !matches!(raw, 2 | 13 | 14);
            for has in [false, true] {
                let result = receipt_admission_claim(
                    &source_claim(raw, kind, has.then_some(t)),
                    512,
                    [8; 32],
                    64,
                    [9; 32],
                );
                assert_eq!(result.is_ok(), has == must_have);
            }
        }
        for bad in [-1, 0, 15, 257] {
            assert!(decode_purpose(bad, 2).is_err())
        }
    }
}
