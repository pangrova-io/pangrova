use super::{decode_registration, registration_operation_id, wire};
use meta_protocol::{
    original_v2::pangrova::protocol::v2::{
        write_output_binding::Binding, TaskAdmissionSealRequest, TaskAttemptId, TaskRequest,
        WriteOutputBinding,
    },
    source::task::frames::{
        encode_original_task_request, encode_task_admission_seal, encode_write_output_binding,
    },
};
use sha2::{Digest, Sha256};
use tonic::Code;

fn reference(key: &str, bytes: &[u8]) -> wire::OriginalTaskFrameReference {
    wire::OriginalTaskFrameReference {
        provider: 1,
        scope_sha256: vec![1; 32],
        object_key: key.into(),
        version_id: "v1".into(),
        size_bytes: bytes.len() as u64,
        content_sha256: Sha256::digest(bytes).to_vec(),
    }
}

fn attempt(id: u32) -> TaskAttemptId {
    TaskAttemptId {
        query_or_job_id: "execution".into(),
        task_id: "task".into(),
        attempt_id: id,
        ..Default::default()
    }
}

fn seal(id: u32, deadline_epoch_ms: u64) -> Vec<u8> {
    encode_task_admission_seal(&TaskAdmissionSealRequest {
        attempt: Some(attempt(id)),
        deadline_epoch_ms,
        ..Default::default()
    })
}

// The wire boundary verifies exact frames. Live selection still requires
// the actual Worker, catalog and write authorization on the replica.
fn registration() -> wire::RegisterOriginalSourceTaskRequest {
    let task_request = encode_original_task_request(&TaskRequest {
        attempt: Some(attempt(1)),
        deadline_epoch_ms: 1017,
        ..Default::default()
    });
    let original_write_binding = encode_write_output_binding(&WriteOutputBinding {
        binding: Some(Binding::Lance(Default::default())),
    });
    wire::RegisterOriginalSourceTaskRequest {
        route: Some(wire::ReadRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"group".to_vec(),
            scope_id: b"source".to_vec(),
            owner_epoch: Some(1),
            directory_revision: Some(2),
            authority_epoch: Some(3),
        }),
        absolute_deadline: Some(wire::AnchorInstant {
            epoch_second: Some(1),
            nano: Some(17_000_000),
        }),
        execution_id: "execution".into(),
        task_id: "task".into(),
        worker_id: "worker".into(),
        request_frame: Some(reference("request", &task_request)),
        write_binding_frame: Some(reference("binding", &original_write_binding)),
        task_request,
        admission_seal: seal(1, 1017),
        original_write_binding,
        authorization_receipt_sha256: vec![2; 32],
        partitions: vec![wire::OriginalTaskPartition {
            stage: 0,
            partition: 0,
        }],
    }
}

fn invalid(request: wire::RegisterOriginalSourceTaskRequest) {
    assert_eq!(
        decode_registration(request).unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn registration_preserves_wire_identity_and_all_three_frames() {
    let request = registration();
    let (route, deadline, selected) = decode_registration(request.clone()).unwrap();
    assert_eq!(route.directory_revision, 2);
    assert_eq!(deadline.nano, 17_000_000);
    assert_eq!(selected.operation_id, registration_operation_id(&request));
    assert_eq!(selected.raw_request, request.task_request);
    assert_eq!(selected.raw_seal, request.admission_seal);
    assert_eq!(selected.raw_write_binding, request.original_write_binding);
}

#[test]
fn registration_rejects_bad_frames_even_when_references_match_the_bytes() {
    for index in 0..3 {
        let mut request = registration();
        let frame = match index {
            0 => &mut request.task_request,
            1 => &mut request.admission_seal,
            _ => &mut request.original_write_binding,
        };
        // Append an unknown field that a plain protobuf decoder would discard.
        frame.extend_from_slice(&[0xf8, 0x07, 1]);
        request.request_frame = Some(reference("request", &request.task_request));
        request.write_binding_frame = Some(reference("binding", &request.original_write_binding));
        invalid(request);
    }
    let mut malformed = registration();
    malformed.admission_seal = vec![0x80];
    invalid(malformed);
    let mut oversized = registration();
    oversized.admission_seal.resize(64 * 1024 + 1, 0);
    invalid(oversized);
}

#[test]
fn registration_binds_attempt_seal_and_exact_millisecond_deadline() {
    let mut request = registration();
    request.task_request = encode_original_task_request(&TaskRequest {
        deadline_epoch_ms: 1017,
        ..Default::default()
    });
    request.request_frame = Some(reference("request", &request.task_request));
    invalid(request);
    let mut request = registration();
    request.task_id = "other".into();
    invalid(request);
    for other in [seal(2, 1017), seal(1, 1018)] {
        let mut request = registration();
        request.admission_seal = other;
        invalid(request);
    }
    for nano in [17_001_000, 18_000_000] {
        let mut request = registration();
        request.absolute_deadline.as_mut().unwrap().nano = Some(nano);
        invalid(request);
    }
}

#[test]
fn registration_rejects_invalid_selectors_and_mismatched_immutable_references() {
    let mut request = registration();
    request.worker_id.clear();
    invalid(request);
    let mut request = registration();
    request.partitions.push(wire::OriginalTaskPartition {
        stage: 0,
        partition: 0,
    });
    invalid(request);
    let mut request = registration();
    request.authorization_receipt_sha256.fill(0);
    invalid(request);
    for write in [false, true] {
        for change in 0..4 {
            let mut request = registration();
            let frame = if write {
                request.write_binding_frame.as_mut().unwrap()
            } else {
                request.request_frame.as_mut().unwrap()
            };
            match change {
                0 => frame.content_sha256[0] ^= 1,
                1 => frame.size_bytes += 1,
                2 => frame.version_id = "null".into(),
                _ => frame.provider = 99,
            }
            invalid(request);
        }
    }
}
