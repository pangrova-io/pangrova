use super::*;
use meta_capability::original_v2::pangrova::protocol::v2::{
    write_output_binding::Binding, LanceWriteBinding,
};

const REQUEST: &[u8] = &[0x50, 17];
const SEAL: &[u8] = &[0x20, 17];
const WRITE: &[u8] = &[0x0a, 7, 0x6a, 5, 0x0a, 1, b'w', 0x38, 9];

#[test]
fn task_selection_preserves_original_v2_bytes() {
    let request = TaskRequest {
        deadline_epoch_ms: 17,
        ..Default::default()
    };
    let seal = TaskAdmissionSealRequest {
        deadline_epoch_ms: 17,
        ..Default::default()
    };
    let allocation = OriginalArrowInputAllocation {
        write_id: "w".into(),
        maximum_rows: 9,
        ..Default::default()
    };
    assert_eq!(
        encode_original_arrow_input_allocation(&allocation),
        [0x0a, 1, b'w', 0x38, 9]
    );
    let write = WriteOutputBinding {
        binding: Some(Binding::Lance(Box::new(LanceWriteBinding {
            original_input_allocation: Some(allocation),
            ..Default::default()
        }))),
    };
    assert_eq!(encode_original_task_request(&request), REQUEST);
    assert_eq!(encode_task_admission_seal(&seal), SEAL);
    assert_eq!(encode_write_output_binding(&write), WRITE);
    let frames = decode_canonical_original_task_frames(REQUEST, SEAL, WRITE)
        .unwrap()
        .unwrap();
    assert_eq!(frames.messages(), (&request, &seal, &write));
}

#[test]
fn task_selection_rejects_each_malformed_noncanonical_or_unbounded_frame() {
    for index in 0..3 {
        let mut raw = [REQUEST, SEAL, WRITE];
        let duplicate = raw[index].repeat(2);
        raw[index] = &duplicate;
        assert!(
            decode_canonical_original_task_frames(raw[0], raw[1], raw[2])
                .unwrap()
                .is_none()
        );
        raw[index] = &[];
        assert!(
            decode_canonical_original_task_frames(raw[0], raw[1], raw[2])
                .unwrap()
                .is_none()
        );
        raw[index] = &[0x80];
        assert!(matches!(
            decode_canonical_original_task_frames(raw[0], raw[1], raw[2]),
            Err(CodecError::NonCanonical)
        ));
    }
    let oversized_seal = vec![0x80; 64 * 1024 + 1];
    assert!(
        decode_canonical_original_task_frames(REQUEST, &oversized_seal, WRITE)
            .unwrap()
            .is_none()
    );
}

#[test]
fn issuance_rechecks_immutable_references_against_the_same_input_bytes() {
    use crate::object::ObjectProvider;

    let reference = |key: &str, bytes: &[u8]| ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [9; 32],
        object_key: key.into(),
        version_id: "version".into(),
        size_bytes: bytes.len() as i64,
        content_sha256: sha(bytes),
    };
    let request = reference("tasks/request", REQUEST);
    let write = reference("tasks/write", WRITE);
    let raw = [REQUEST.to_vec(), SEAL.to_vec(), WRITE.to_vec()];
    let frames = decode_canonical_original_task_frames(&raw[0], &raw[1], &raw[2])
        .unwrap()
        .unwrap();

    let selected = frames.messages();
    frames.require_exact_inputs(&request, &write).unwrap();
    assert_eq!(frames.seal_sha256(), sha(SEAL));
    let issued = frames.messages();
    assert!(std::ptr::eq(selected.0, issued.0));
    assert!(std::ptr::eq(selected.1, issued.1));
    assert!(std::ptr::eq(selected.2, issued.2));
    assert!(std::ptr::eq(frames.raw_request, raw[0].as_slice()));
    assert!(std::ptr::eq(frames.raw_seal, raw[1].as_slice()));
    assert!(std::ptr::eq(frames.raw_write, raw[2].as_slice()));

    for change_request in [true, false] {
        let (mut changed_request, mut changed_write) = (request.clone(), write.clone());
        let changed = if change_request {
            &mut changed_request
        } else {
            &mut changed_write
        };
        changed.content_sha256[0] ^= 1;
        assert_eq!(
            frames.require_exact_inputs(&changed_request, &changed_write),
            Err(CodecError::Inconsistent)
        );
        let (mut changed_request, mut changed_write) = (request.clone(), write.clone());
        let changed = if change_request {
            &mut changed_request
        } else {
            &mut changed_write
        };
        changed.size_bytes += 1;
        assert_eq!(
            frames.require_exact_inputs(&changed_request, &changed_write),
            Err(CodecError::Inconsistent)
        );
    }
    let invalid = ImmutableObjectRef {
        version_id: "null".into(),
        ..request
    };
    assert_eq!(
        frames.require_exact_inputs(&invalid, &write),
        Err(CodecError::Bounds)
    );
}
