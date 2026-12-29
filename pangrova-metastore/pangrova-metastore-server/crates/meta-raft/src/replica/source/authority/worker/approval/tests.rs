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

// Public Java 17 ReadTaskApproval.sign vectors: route, child attempt, seal digest,
// and detached P-256 signatures for COUNTS and SAMPLES. No signing key is retained.
#[test]
fn quality_task_approvals_bind_parent_rule_predicate_and_physical_purpose() {
    use meta_protocol::task::window::QualityReadStage;
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut lines = include_str!("quality.hex").lines().map(decode);
    let route = lines.next().unwrap();
    let attempt = lines.next().unwrap();
    let intent = WorkerExecutionProofIntent {
        owner_incarnation: "inc".into(),
        fencing_token: 8,
        original_control_epoch: 1,
        attempt_sha256: Sha256::digest(&attempt).into(),
        canonical_attempt_body: attempt,
        request_sha256: [b'x'; 32],
        seal_sha256: lines.next().unwrap().try_into().unwrap(),
        ..task()
    };
    for stage in [QualityReadStage::Counts, QualityReadStage::Samples] {
        let mut signed = SignedReadTaskApproval {
            canonical_root_route: route.clone(),
            raw: lines.next().unwrap(),
        };
        let verified = signed.verify(&intent, &provider).unwrap();
        let q = verified.quality.unwrap();
        assert_eq!(verified.iceberg.unwrap().snapshot.snapshot_id, 91);
        assert_eq!(verified.acceptance_sha256, [4; 32]);
        assert_eq!(q.parent, "parent");
        assert_eq!((q.parent_token, q.rule_id, q.rule_revision), (7, 12, 13));
        assert_eq!(q.stage, stage);
        assert_eq!(
            q.expression_sha256,
            <[u8; 32]>::from(Sha256::digest(b"id > 0"))
        );
        let pos = signed
            .raw
            .windows(32)
            .position(|b| b == q.expression_sha256)
            .unwrap();
        for i in [pos - 26, pos - 17, pos - 9, pos - 2, pos - 1, pos] {
            signed.raw[i] ^= if i == pos - 1 { 3 } else { 1 };
            assert!(signed.verify(&intent, &provider).is_none());
            signed.raw[i] ^= if i == pos - 1 { 3 } else { 1 };
        }
        signed.raw[..4].copy_from_slice(b"\xffICE");
        assert!(signed.verify(&intent, &provider).is_none());
    }
    assert!(lines.next().is_none());
}

#[test]
fn java_external_registration_approval_pins_attempt_inventory_and_policy() {
    // Java 17 ReadTaskApproval.sign: generated route, attempt, seal and P-256 envelope.
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut lines = include_str!("external_lance.hex").lines().map(decode);
    let canonical_root_route = lines.next().unwrap();
    let attempt = lines.next().unwrap();
    let seal = lines.next().unwrap();
    let mut signed = SignedReadTaskApproval {
        canonical_root_route,
        raw: lines.next().unwrap(),
    };
    assert!(lines.next().is_none());
    let intent = WorkerExecutionProofIntent {
        attempt_sha256: Sha256::digest(&attempt).into(),
        seal_sha256: Sha256::digest(&seal).into(),
        canonical_attempt_body: attempt,
        ..task()
    };
    let approval = signed.verify(&intent, &provider).unwrap();
    assert_eq!(approval.principal, "alice");
    assert_eq!(approval.tenant, "tenant");
    assert!(approval.iceberg.is_none() && approval.quality.is_none() && approval.insert.is_none());
    let selection = approval.external_lance.unwrap();
    assert_eq!(selection.id, [6; 16]);
    assert_eq!(selection.authorization_revision, 5);
    assert_eq!(
        selection.original_sha256.as_slice(),
        decode("ec811a81e1be5ba8361d9309053f82175c343efe85468b9087444b3a0adff2cd")
    );
    // Physical plan, split, registration ID, ACL revision, original digest.
    for offset in [4, 36, 68, 91, 92] {
        signed.raw[offset] ^= 1;
        assert!(signed.verify(&intent, &provider).is_none());
        signed.raw[offset] ^= 1;
    }
    signed.raw[..4].copy_from_slice(SignedReadTaskApproval::ICEBERG);
    assert!(signed.verify(&intent, &provider).is_none());
}
