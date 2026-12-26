//! Wire-codec tests for generated Meta v1 messages. The transport accepts
//! standard protobuf encodings and still enforces the bounded frame contract.
use super::canonical_codec::{decode_frame, encode_frame, MAX_WIRE_BYTES};
use super::*;
use prost::Message;
use tonic::{Code, Status};

fn route() -> ReadRoute {
    ReadRoute {
        cluster_incarnation: vec![1],
        group_id: vec![2],
        scope_id: vec![3],
        owner_epoch: Some(4),
        directory_revision: Some(5),
        authority_epoch: Some(6),
    }
}

fn anchor() -> AnchorInstant {
    AnchorInstant {
        epoch_second: Some(10),
        nano: Some(20),
    }
}

fn raft_log() -> RaftLogId {
    RaftLogId {
        term: Some(1),
        node_id: Some(2),
        index: Some(3),
    }
}

fn decode<T: Message + Default>(wire: &[u8]) -> T {
    decode_frame::<T>(wire).unwrap_or_else(|status| panic!("decode failed: {status}"))
}

fn decode_status<T: Message + Default>(wire: &[u8]) -> Status {
    match decode_frame::<T>(wire) {
        Ok(_) => panic!("expected decode failure"),
        Err(status) => status,
    }
}

fn read_varint(input: &[u8]) -> Option<(u64, &[u8])> {
    let mut value = 0u64;
    for (index, byte) in input.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            return Some((value, &input[index + 1..]));
        }
    }
    None
}

fn split_fields(wire: &[u8]) -> Vec<(u64, Vec<u8>)> {
    let mut fields = Vec::new();
    let mut rest = wire;
    while !rest.is_empty() {
        let start = rest;
        let (tag, after_tag) = read_varint(rest).expect("valid field tag");
        let after_payload = match tag & 7 {
            0 => read_varint(after_tag).expect("valid varint").1,
            1 => &after_tag[8..],
            2 => {
                let (len, payload) = read_varint(after_tag).expect("valid length");
                &payload[len as usize..]
            }
            5 => &after_tag[4..],
            wire_type => panic!("unexpected wire type {wire_type}"),
        };
        let consumed = start.len() - after_payload.len();
        fields.push((tag >> 3, start[..consumed].to_vec()));
        rest = after_payload;
    }
    fields
}

fn reordered(wire: &[u8], ascending: bool) -> Vec<u8> {
    let mut fields = split_fields(wire);
    if ascending {
        fields.sort_by_key(|(number, _)| *number);
    } else {
        fields.reverse();
    }
    fields
        .into_iter()
        .flat_map(|(_, bytes)| bytes)
        .collect::<Vec<_>>()
}

fn check_interleaved<T>(value: &T)
where
    T: Message + Default + core::fmt::Debug + PartialEq + 'static,
{
    let wire = value.encode_to_vec();
    let decoded = decode::<T>(&wire);
    assert_eq!(&decoded, value);
    for ascending in [true, false] {
        let alternate = reordered(&wire, ascending);
        let decoded = decode::<T>(&alternate);
        assert_eq!(&decoded, value);
    }
}

#[test]
fn unknown_fields_are_accepted_on_requests_and_responses() {
    let request = RootRecoveryMutationRequest {
        route: Some(route()),
        operation_id: Some(vec![7, 8, 9]),
        absolute_deadline: Some(anchor()),
        original_admin_certificate_sha256: Some(vec![0xaa]),
        original_admin_enrollment_revision: Some(11),
        action: Some(root_recovery_mutation_request::Action::Acquire(
            RootAcquireRecoveryAnchor {
                lease_millis: Some(30_000),
            },
        )),
    };
    let mut wire = request.encode_to_vec();
    // Unknown field 100 as a varint and unknown field 99 as a length-delimited value.
    wire.extend_from_slice(&[0xa0, 0x06, 0x01]);
    wire.extend_from_slice(&[0x9a, 0x06, 0x03, b'a', b'b', b'c']);
    assert_eq!(decode::<RootRecoveryMutationRequest>(&wire), request);

    let response = ReadRootSnapshotSlotResponse {
        result: Some(read_root_snapshot_slot_response::Result::Observation(
            RootSnapshotSlotObservation {
                route: Some(route()),
                applied: Some(raft_log()),
                observed_at: Some(anchor()),
                current: Some(RootSnapshotSlotVersion::default()),
                ..Default::default()
            },
        )),
    };
    let mut wire = response.encode_to_vec();
    wire.extend_from_slice(&[0xa0, 0x06, 0x01]);
    wire.extend_from_slice(&[0x9a, 0x06, 0x03, b'x', b'y', b'z']);
    assert_eq!(decode::<ReadRootSnapshotSlotResponse>(&wire), response);
}

#[test]
fn arbitrary_field_order_is_accepted() {
    let request = ReadCurrentExecutionAnchorRequest {
        route: Some(route()),
        execution_id: "exec-1".into(),
        absolute_deadline: Some(anchor()),
        minimum_applied_revision: Some(12),
    };
    let wire = request.encode_to_vec();
    for ascending in [true, false] {
        let alternate = reordered(&wire, ascending);
        assert_eq!(
            decode::<ReadCurrentExecutionAnchorRequest>(&alternate),
            request
        );
    }
}

#[test]
fn java_and_prost_interleaved_layouts_cross_decode() {
    // MetaCoverageExtensionAuthorityObservation:
    // Prost emits selected=7, provider_logical_id=5, provider_process_incarnation=6.
    let prost_order = [0x3a, 0x00, 0x2a, 0x01, b'p', 0x32, 0x01, b'i'];
    // Standard protobuf (Java) field-number order emits 5, 6, then 7.
    let java_order = [0x2a, 0x01, b'p', 0x32, 0x01, b'i', 0x3a, 0x00];
    let from_prost = decode::<MetaCoverageExtensionAuthorityObservation>(&prost_order);
    let from_java = decode::<MetaCoverageExtensionAuthorityObservation>(&java_order);
    assert_eq!(from_prost, from_java);
    assert_eq!(from_prost.provider_logical_id, "p");
    assert_eq!(from_prost.provider_process_incarnation, "i");
    assert_eq!(
        from_prost.selected,
        Some(
            meta_coverage_extension_authority_observation::Selected::CurrentReadOnlyObserver(
                MetaCoverageExtensionObserver::default()
            )
        )
    );
}

#[test]
fn malformed_or_truncated_frames_are_invalid_argument() {
    for wire in [
        &[0x3a, 0x01][..],
        &[0x0e][..],
        &[0x00][..],
        &[0x2a, 0x01, 0xff][..],
    ] {
        let status = decode_status::<MetaCoverageExtensionAuthorityObservation>(wire);
        assert_eq!(status.code(), Code::InvalidArgument, "wire {wire:02x?}");
    }
    let status = decode_status::<ReadCurrentExecutionAnchorRequest>(&[0x0a, 0x05, 0x01]);
    assert_eq!(status.code(), Code::InvalidArgument);
}

#[test]
fn oversized_frames_are_resource_exhausted() {
    let oversized = vec![0u8; MAX_WIRE_BYTES + 1];
    let status = decode_status::<ReadCurrentExecutionAnchorRequest>(&oversized);
    assert_eq!(status.code(), Code::ResourceExhausted);

    let request = ReadCurrentExecutionAnchorRequest {
        execution_id: "x".repeat(MAX_WIRE_BYTES),
        ..Default::default()
    };
    let mut out = Vec::new();
    let status = encode_frame(&request, &mut out).unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
}

// The eight generated messages with interleaved oneof fields still round-trip
// through the standard wire decoder in any field order.
#[test]
fn interleaved_oneofs_round_trip_in_any_layout() {
    let role_actions: Vec<Option<root_snapshot_role_change::Action>> = vec![
        None,
        Some(root_snapshot_role_change::Action::Issue(Default::default())),
        Some(root_snapshot_role_change::Action::Revoke(Default::default())),
        Some(root_snapshot_role_change::Action::IssueRecovery(
            Default::default(),
        )),
        Some(root_snapshot_role_change::Action::IssueScopedArchive(
            Default::default(),
        )),
        Some(root_snapshot_role_change::Action::RevokeScopedArchive(
            Default::default(),
        )),
        Some(root_snapshot_role_change::Action::IssueFloorAdvance(
            Default::default(),
        )),
    ];
    for action in role_actions {
        check_interleaved(&RootSnapshotRoleChange {
            expected_role_sha256: Some(vec![0x11]),
            target_route: Some(route()),
            action,
        });
    }

    let grant_actions: Vec<Option<root_snapshot_grant_change::Action>> = vec![
        None,
        Some(root_snapshot_grant_change::Action::Issue(Default::default())),
        Some(root_snapshot_grant_change::Action::Revoke(
            Default::default(),
        )),
        Some(root_snapshot_grant_change::Action::IssueRecovery(
            Default::default(),
        )),
        Some(root_snapshot_grant_change::Action::IssueScopedArchive(
            Default::default(),
        )),
        Some(root_snapshot_grant_change::Action::RevokeScopedArchive(
            Default::default(),
        )),
        Some(root_snapshot_grant_change::Action::IssueFloorAdvance(
            Default::default(),
        )),
    ];
    for action in grant_actions {
        check_interleaved(&RootSnapshotGrantChange {
            target: Some(RootSnapshotTarget {
                cluster_incarnation: vec![1],
                group_id: vec![2],
                node_id: Some(3),
                storage_generation: Some(4),
            }),
            anchor: Some(RootRecoveryActorFence {
                execution_id: "exec-1".into(),
                owner_id: "owner-1".into(),
                owner_incarnation: "inc-1".into(),
                fencing_token: Some(5),
            }),
            expected_role_sha256: vec![6],
            expected_grant_sha256: Some(vec![7]),
            target_route: Some(route()),
            action,
        });
    }

    let mut recovery_actions: Vec<Option<root_recovery_mutation_request::Action>> = vec![
        None,
        Some(root_recovery_mutation_request::Action::Enroll(
            Default::default(),
        )),
        Some(root_recovery_mutation_request::Action::Revoke(
            Default::default(),
        )),
        Some(root_recovery_mutation_request::Action::Acquire(
            Default::default(),
        )),
        Some(root_recovery_mutation_request::Action::Renew(
            Default::default(),
        )),
        Some(root_recovery_mutation_request::Action::Role(
            RootSnapshotRoleChange {
                expected_role_sha256: Some(vec![8]),
                target_route: Some(route()),
                action: Some(root_snapshot_role_change::Action::Revoke(Default::default())),
            },
        )),
        Some(root_recovery_mutation_request::Action::Grant(
            RootSnapshotGrantChange {
                target: Some(RootSnapshotTarget::default()),
                anchor: None,
                expected_role_sha256: vec![9],
                expected_grant_sha256: Some(vec![10]),
                target_route: Some(route()),
                action: Some(root_snapshot_grant_change::Action::Issue(Default::default())),
            },
        )),
        Some(root_recovery_mutation_request::Action::ProvisionScope(
            Default::default(),
        )),
    ];
    for action in recovery_actions.drain(..) {
        let request = RootRecoveryMutationRequest {
            route: Some(route()),
            operation_id: Some(vec![0x21]),
            absolute_deadline: Some(anchor()),
            original_admin_certificate_sha256: Some(vec![0x22]),
            original_admin_enrollment_revision: Some(9),
            action: action.clone(),
        };
        check_interleaved(&request);
        check_interleaved(&ResolveRootRecoveryOperationRequest {
            original: Some(request),
            status_deadline: Some(anchor()),
        });
    }

    let usages: Vec<Option<root_snapshot_slot_version::Usage>> = vec![
        None,
        Some(root_snapshot_slot_version::Usage::Ordinary(
            Default::default(),
        )),
        Some(root_snapshot_slot_version::Usage::Pending(
            Default::default(),
        )),
        Some(root_snapshot_slot_version::Usage::Qualified(
            Default::default(),
        )),
        Some(root_snapshot_slot_version::Usage::ScopedOrdinary(
            Default::default(),
        )),
        Some(root_snapshot_slot_version::Usage::RootOrdinary(
            Default::default(),
        )),
        Some(root_snapshot_slot_version::Usage::PendingAdvance(
            Default::default(),
        )),
        Some(root_snapshot_slot_version::Usage::QualifiedAdvance(
            Default::default(),
        )),
    ];
    let details: Vec<Option<root_snapshot_slot_version::Details>> = vec![
        None,
        Some(root_snapshot_slot_version::Details::Role(Default::default())),
        Some(root_snapshot_slot_version::Details::Grant(
            Default::default(),
        )),
    ];
    for usage in &usages {
        for detail in &details {
            check_interleaved(&RootSnapshotSlotVersion {
                record_sha256: vec![0x31],
                issued: Some(raft_log()),
                changed: Some(raft_log()),
                expires_at: Some(anchor()),
                active: Some(true),
                certificate_sha256: vec![0x32],
                usage: usage.clone(),
                details: detail.clone(),
            });
        }
    }

    let slots: Vec<Option<root_snapshot_slot_observation::Slot>> = vec![
        None,
        Some(root_snapshot_slot_observation::Slot::Role(
            Default::default(),
        )),
        Some(root_snapshot_slot_observation::Slot::Grant(
            RootSnapshotTarget {
                cluster_incarnation: vec![1],
                group_id: vec![2],
                node_id: Some(3),
                storage_generation: Some(4),
            },
        )),
    ];
    for slot in slots {
        let observation = RootSnapshotSlotObservation {
            route: Some(route()),
            applied: Some(raft_log()),
            observed_at: Some(anchor()),
            current: Some(RootSnapshotSlotVersion::default()),
            pending: Some(RootSnapshotSlotVersion::default()),
            ordinary_scoped: Some(RootSnapshotSlotVersion::default()),
            scoped_archive: Some(RootScopedArchiveAuthority::default()),
            policy_record_sha256: Some(vec![0x41]),
            slot,
        };
        check_interleaved(&observation);
        check_interleaved(&ReadRootSnapshotSlotResponse {
            result: Some(read_root_snapshot_slot_response::Result::Observation(
                observation,
            )),
        });
    }
    check_interleaved(&ReadRootSnapshotSlotResponse {
        result: Some(read_root_snapshot_slot_response::Result::Unavailable(
            RootRecoveryUnavailable { reason: 1 },
        )),
    });

    let selected: Vec<Option<meta_coverage_extension_authority_observation::Selected>> = vec![
        None,
        Some(
            meta_coverage_extension_authority_observation::Selected::PreviewStarted(
                Default::default(),
            ),
        ),
        Some(
            meta_coverage_extension_authority_observation::Selected::CurrentReadOnlyObserver(
                MetaCoverageExtensionObserver {
                    certificate_sha256: vec![0x51],
                    enrollment_revision: Some(2),
                    enrollment_sha256: vec![0x52],
                    permanent_process_sha256: vec![0x53],
                },
            ),
        ),
    ];
    for selected in selected {
        check_interleaved(&MetaCoverageExtensionAuthorityObservation {
            request: Some(MetaCoverageExtensionAuthorityRequest::default()),
            observed_applied: Some(raft_log()),
            expires_at: Some(anchor()),
            provider_logical_id: "provider".into(),
            provider_process_incarnation: "incarnation".into(),
            selected,
        });
    }
}
