use super::*;
use crate::original_v2::pangrova::protocol::v2::{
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
        binding: Some(Binding::Lance(LanceWriteBinding {
            original_input_allocation: Some(allocation),
            ..Default::default()
        })),
    };
    assert_eq!(encode_original_task_request(&request), REQUEST);
    assert_eq!(encode_task_admission_seal(&seal), SEAL);
    assert_eq!(encode_write_output_binding(&write), WRITE);
    assert_eq!(
        decode_canonical_original_task_frames(REQUEST, SEAL, WRITE).unwrap(),
        Some((request, seal, write))
    );
}

#[test]
fn task_selection_rejects_each_malformed_noncanonical_or_unbounded_frame() {
    for index in 0..3 {
        let mut raw = [REQUEST, SEAL, WRITE];
        let duplicate = raw[index].repeat(2);
        raw[index] = &duplicate;
        assert_eq!(
            decode_canonical_original_task_frames(raw[0], raw[1], raw[2]),
            Ok(None)
        );
        raw[index] = &[];
        assert_eq!(
            decode_canonical_original_task_frames(raw[0], raw[1], raw[2]),
            Ok(None)
        );
        raw[index] = &[0x80];
        assert_eq!(
            decode_canonical_original_task_frames(raw[0], raw[1], raw[2]),
            Err(CodecError::NonCanonical)
        );
    }
    let oversized_seal = vec![0x80; 64 * 1024 + 1];
    assert_eq!(
        decode_canonical_original_task_frames(REQUEST, &oversized_seal, WRITE),
        Ok(None)
    );
}
