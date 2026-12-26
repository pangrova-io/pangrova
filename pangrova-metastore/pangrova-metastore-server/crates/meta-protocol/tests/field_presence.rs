#![cfg(feature = "rpc")]

use meta_protocol::rpc::{WorkerRegistration, WorkerStagePreparation};
use prost::Message;

#[test]
fn worker_registration_preserves_explicit_empty_and_zero_fields() {
    let absent = WorkerRegistration::default();
    let present = WorkerRegistration {
        result_port: Some(0),
        copy_tls_port: Some(0),
        rack_id: Some(String::new()),
        data_locality: vec![String::new()],
        cdc_ingest_supported: Some(false),
        ..absent.clone()
    };

    assert!(absent.encode_to_vec().is_empty());
    let bytes = present.encode_to_vec();
    assert_eq!(bytes, [0x28, 0, 0x30, 0, 0x42, 0, 0x4a, 0, 0x60, 0]);
    let decoded = WorkerRegistration::decode(bytes.as_slice()).unwrap();
    assert_eq!(decoded, present);
    assert_ne!(decoded, absent);
    assert_eq!(decoded.encode_to_vec(), bytes);
}

#[test]
fn stage_max_source_bytes_distinguishes_absent_zero_and_positive() {
    let absent = WorkerStagePreparation::default();
    assert!(absent.encode_to_vec().is_empty());

    let zero = WorkerStagePreparation {
        max_source_bytes: Some(0),
        ..absent.clone()
    };
    assert_eq!(zero.encode_to_vec(), [0x18, 0]);
    assert_eq!(
        WorkerStagePreparation::decode(zero.encode_to_vec().as_slice()).unwrap(),
        zero
    );

    let bounded = WorkerStagePreparation {
        max_source_bytes: Some(4096),
        ..absent.clone()
    };
    assert_eq!(bounded.encode_to_vec(), [0x18, 0x80, 0x20]);
    assert_eq!(
        WorkerStagePreparation::decode(bounded.encode_to_vec().as_slice()).unwrap(),
        bounded
    );
    // Wire presence is a representation contract. The service decides whether a value is admissible.
    assert_ne!(zero, absent);
    assert_ne!(bounded, zero);
}
