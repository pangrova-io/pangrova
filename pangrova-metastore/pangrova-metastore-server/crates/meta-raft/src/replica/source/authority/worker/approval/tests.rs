//! Public Java 17 vectors, in order: generated ReadRoute bytes, then complete
//! ECDSA P-256, RSA-PSS (SHA-256, MGF1 SHA-256, 32-byte salt), Ed25519 approvals.
//! No private material is needed by the verifier.
use super::*;

fn decode(line: &str) -> Vec<u8> {
    assert!(line.len().is_multiple_of(2));
    (0..line.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&line[i..i + 2], 16).unwrap())
        .collect()
}

fn signed() -> Vec<SignedReadTaskApproval> {
    let mut values = include_str!("approvals.hex").lines().map(decode);
    let canonical_root_route = values.next().unwrap();
    values
        .map(|raw| SignedReadTaskApproval {
            canonical_root_route: canonical_root_route.clone(),
            raw,
        })
        .collect()
}

fn task() -> WorkerExecutionProofIntent {
    WorkerExecutionProofIntent {
        execution: "query".into(),
        task_id: "task".into(),
        owner_id: "coord".into(),
        owner_incarnation: "process".into(),
        fencing_token: 4,
        original_control_epoch: 7,
        attempt_sha256: [1; 32],
        request_sha256: [2; 32],
        seal_sha256: [3; 32],
        // The independently selected canonical attempt is checked in the state machine.
        canonical_attempt_body: vec![1],
    }
}

#[test]
fn java_approvals_require_an_exact_task_route_and_enrollment() {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let vectors = signed();
    assert_eq!(vectors.len(), 3);
    let intent = task();
    for mut signed in vectors {
        let approval = signed.verify(&intent, &provider).unwrap();
        assert_eq!(approval.tenant, "tenant");
        assert_eq!(approval.principal, "principal");
        assert_eq!(approval.worker_id, "worker");
        assert_eq!(approval.acceptance_sha256, [4; 32]);
        assert_eq!(approval.coordinator_enrollment_revision, 23);
        assert_eq!(
            approval.expires_at,
            InstantValue {
                epoch_second: 1_700_000_000,
                nano: 321_000_000
            }
        );
        for changed in [
            WorkerExecutionProofIntent {
                task_id: "other".into(),
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                execution: "other".into(),
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                owner_id: "other".into(),
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                owner_incarnation: "other".into(),
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                fencing_token: 99,
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                original_control_epoch: 99,
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                attempt_sha256: [9; 32],
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                request_sha256: [9; 32],
                ..intent.clone()
            },
            WorkerExecutionProofIntent {
                seal_sha256: [9; 32],
                ..intent.clone()
            },
        ] {
            assert!(signed.verify(&changed, &provider).is_none());
        }
        signed.canonical_root_route[3] ^= 1;
        assert!(signed.verify(&intent, &provider).is_none());
    }
}

#[test]
fn altered_approval_truncation_trailing_data_and_unsupported_schemes_are_denied() {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let intent = task();
    for mut signed in signed() {
        let original = signed.raw.clone();
        // Binding, expiry, leaf and exact TLS signature bytes are all covered.
        for index in [4, 14, 23, 60, 72, 80, 110, original.len() - 1] {
            signed.raw[index] ^= 1;
            assert!(signed.verify(&intent, &provider).is_none());
            signed.raw[index] ^= 1;
        }
        let mut input = &original[81..];
        let cert = frame(&mut input).unwrap();
        let approved = signed.verify(&intent, &provider).unwrap();
        assert_eq!(
            &approved.coordinator_certificate_sha256[..],
            &Sha256::digest(cert)[..]
        );
        let scheme_offset = original.len() - input.len();
        signed.raw[scheme_offset..scheme_offset + 2].copy_from_slice(&0x0401u16.to_be_bytes());
        assert!(signed.verify(&intent, &provider).is_none());
        signed.raw.clone_from(&original);
        signed.raw.push(0);
        assert!(signed.verify(&intent, &provider).is_none());
        signed.raw.resize(SignedReadTaskApproval::MAX_BYTES + 1, 0);
        assert!(signed.verify(&intent, &provider).is_none());
        signed.raw.clone_from(&original);
        for len in (0..original.len()).rev() {
            signed.raw.truncate(len);
            assert!(signed.verify(&intent, &provider).is_none());
        }
    }
}
