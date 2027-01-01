//! Public Java 17 vectors, in order: generated ReadRoute bytes, then complete
//! ECDSA P-256, RSA-PSS (SHA-256, MGF1 SHA-256, 32-byte salt), Ed25519 approvals.
//! No private material is needed by the verifier.
use super::*;

#[test]
fn native_exchange_requires_every_source_in_uuid_order_and_one_acl_cut() {
    fn source(bytes: &mut Vec<u8>, id: u8, acl: u64) {
        bytes.extend(3i64.to_be_bytes());
        bytes.extend(acl.to_be_bytes());
        bytes.extend(2u64.to_be_bytes());
        bytes.extend([id; 16]);
        bytes.extend(4u64.to_be_bytes());
        bytes.extend([4u8; 32]);
        bytes.extend([5u8; 32]);
        for field in ["catalog", "incarnation", "schema", if id == 1 { "a" } else { "b" }] {
            bytes.extend((field.len() as u32).to_be_bytes());
            bytes.extend(field.as_bytes());
        }
    }
    let mut raw = vec![7; 32];
    raw.push(2);
    source(&mut raw, 1, 17);
    assert!(native_exchange_inputs(&mut raw.as_slice()).is_none());
    for (id, revision) in [(1, 17), (0, 17), (2, 18)] {
        let mut bad = raw.clone();
        source(&mut bad, id, revision);
        assert!(native_exchange_inputs(&mut bad.as_slice()).is_none());
    }
    source(&mut raw, 128, 17);
    let mut input = raw.as_slice();
    let (first, more) = native_exchange_inputs(&mut input).unwrap();
    assert!(input.is_empty());
    assert_eq!(first.table, "a");
    assert_eq!(more.len(), 1);
    assert_eq!(more[0].table_uuid, [128; 16]);
    for count in [0, 1, 17] {
        raw[32] = count;
        assert!(native_exchange_inputs(&mut raw.as_slice()).is_none());
    }
}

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

#[test]
fn first_append_cannot_borrow_another_approval_or_an_incomplete_parent() {
    let mut signed = signed().remove(0);
    let intent = task();
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut prefix = vec![1; 64];
    prefix.extend(0u64.to_be_bytes()); // Unpublished native parent, distinct from its ACL revision.
    prefix.extend(3u64.to_be_bytes());
    let push = |buf: &mut Vec<u8>, value: &[u8]| {
        buf.extend((value.len() as u32).to_be_bytes());
        buf.extend(value);
    };
    push(&mut prefix, b"catalog");
    push(&mut prefix, b"incarnation");
    prefix.extend(4u64.to_be_bytes());
    push(&mut prefix, b"schema");
    push(&mut prefix, b"table");
    prefix.extend([1; 16]);
    let at = prefix.len();
    prefix.extend(0u64.to_be_bytes());
    prefix.extend(
        meta_protocol::managed::format::PaimonReferenceRevision::from_sequence(4)
            .unwrap()
            .0,
    );
    prefix.extend([2; 128]);
    let mut raw = prefix.as_slice();
    let target = super::paimon_selection(&mut raw).unwrap();
    assert!(raw.is_empty());
    assert_eq!(target.catalog, "catalog");
    assert_eq!(target.schema_id, 0);
    assert_eq!(target.reference_revision.sequence().unwrap(), Some(4));
    let mut foreign = prefix.clone();
    foreign[at + 8] ^= 1;
    assert!(super::paimon_selection(&mut foreign.as_slice()).is_none());
    for n in 0..prefix.len() {
        assert!(super::paimon_selection(&mut &prefix[..n]).is_none());
    }
    let mut changed = prefix.clone();
    changed[at + 7] = 2;
    assert!(super::paimon_selection(&mut changed.as_slice()).is_none());
    prefix[at + 7] = 1;
    assert_eq!(
        super::paimon_selection(&mut prefix.as_slice())
            .unwrap()
            .schema_id,
        1
    );
    signed.raw = [
        b"\xffPWR".as_slice(),
        prefix.as_slice(),
        signed.raw.as_slice(),
    ]
    .concat();
    assert!(signed.is_paimon());
    assert!(signed.verify(&intent, &provider).is_none());
}

// Java 17 signed an SDK-planned schema-zero INSERT. Only public evidence is retained.
#[test]
fn java_paimon_first_insert_binds_the_original_task_and_sdk_output() {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut lines = include_str!("paimon.hex").lines().map(decode);
    let route = lines.next().unwrap();
    let attempt = lines.next().unwrap();
    let intent = WorkerExecutionProofIntent {
        execution: "query".into(),
        task_id: "paimon-issued".into(),
        owner_id: "coordinator".into(),
        owner_incarnation: "test".into(),
        fencing_token: 1,
        original_control_epoch: 1,
        attempt_sha256: Sha256::digest(&attempt).into(),
        canonical_attempt_body: attempt,
        request_sha256: lines.next().unwrap().try_into().unwrap(),
        seal_sha256: lines.next().unwrap().try_into().unwrap(),
    };
    let uuid: [u8; 16] = lines.next().unwrap().try_into().unwrap();
    let mut next_hash = || -> [u8; 32] { lines.next().unwrap().try_into().unwrap() };
    let declaration = next_hash();
    let schema = next_hash();
    let output = next_hash();
    let authorization = next_hash();
    let acceptance = next_hash();
    let approval = next_hash();
    let mut signed = SignedReadTaskApproval {
        canonical_root_route: route,
        raw: lines.next().unwrap(),
    };
    assert!(lines.next().is_none());
    assert_eq!(approval, <[u8; 32]>::from(Sha256::digest(&signed.raw)));
    let selected = signed.verify(&intent, &provider).unwrap();
    assert_eq!(selected.tenant, "tenant");
    assert_eq!(selected.principal, "writer");
    assert_eq!(selected.worker_id, "worker");
    assert_eq!(selected.acceptance_sha256, acceptance);
    assert_eq!(selected.coordinator_enrollment_revision, 1);
    assert!(selected.iceberg.is_none() && selected.insert.is_none());
    let target = selected.paimon.unwrap();
    assert_eq!(target.reference_revision.sequence().unwrap(), Some(9));
    assert_eq!(target.catalog, "lake");
    assert_eq!(target.catalog_revision, 1);
    assert_eq!(target.schema, "db");
    assert_eq!(target.table, "events");
    assert_eq!(target.uuid, uuid);
    assert_eq!(target.schema_id, 0);
    assert_eq!(target.authorization_revision, 1);
    assert_eq!(target.declaration_sha256, declaration);
    assert_eq!(target.schema_sha256, schema);
    assert_eq!(target.output_sha256, output);
    assert_eq!(target.authorization_sha256, authorization);

    let mut changed = intent.clone();
    changed.task_id.push('2');
    assert!(signed.verify(&changed, &provider).is_none());
    let mut changed = intent.clone();
    changed.request_sha256[0] ^= 1;
    assert!(signed.verify(&changed, &provider).is_none());
    let mut changed = intent.clone();
    changed.seal_sha256[0] ^= 1;
    assert!(signed.verify(&changed, &provider).is_none());
    for value in [declaration, schema, output, authorization, acceptance] {
        let pos = signed.raw.windows(32).position(|b| b == value).unwrap();
        signed.raw[pos] ^= 1;
        assert!(signed.verify(&intent, &provider).is_none());
        signed.raw[pos] ^= 1;
    }
    signed.raw[..4].copy_from_slice(b"\xffIWR");
    assert!(signed.verify(&intent, &provider).is_none());
}

#[test]
fn matched_delete_binds_the_positive_writer_to_every_original_logical_member() {
    let mut body=vec![1;64]; // original input plan / output handle
    body.extend([3;32]); // complete original split roster
    let mut members=b"PANGROVA-PAIMON-LOGICAL-MEMBERS-V1\0".to_vec();
    members.extend(1u32.to_be_bytes());members.extend(2u32.to_be_bytes());members.extend([8;32]);members.extend([9;32]);
    body.extend(meta_common::digest::sha256(&members));
    body.extend([1,4]); let parent=body.len();
    body.extend(7u64.to_be_bytes());body.extend(3u64.to_be_bytes());
    let text=|buf:&mut Vec<u8>,s:&[u8]|{buf.extend((s.len() as u32).to_be_bytes());buf.extend(s);};
    text(&mut body,b"catalog");text(&mut body,b"incarnation");body.extend(4u64.to_be_bytes());
    text(&mut body,b"schema");text(&mut body,b"keys");body.extend([1;16]);body.extend(0u64.to_be_bytes());
    body.extend(meta_protocol::managed::format::PaimonReferenceRevision::from_sequence(8).unwrap().0);
    body.extend([2;128]);body.extend(13u64.to_be_bytes());body.extend([6;32]);body.extend(1u16.to_be_bytes());
    body.extend(2u16.to_be_bytes());body.extend(2u32.to_be_bytes());body.extend([8;32]);let second=body.len();
    body.extend(6u32.to_be_bytes());body.extend([9;32]);
    let mut raw=body.as_slice();let writer=super::paimon_writer(&mut raw,true).unwrap();
    assert!(raw.is_empty());assert!(writer.cohort.is_none());
    let read=writer.mutation_read.as_deref().unwrap();assert_eq!(read.snapshot,writer.parent_snapshot);
    assert_eq!(read.uuid,writer.uuid);assert_eq!(read.head_revision,13);assert_eq!(read.logical_groups,Some(vec![2]));
    assert_eq!(read.members,[(2,[8;32]),(6,[9;32])]);
    let mut merge=body.clone();merge[parent-2..parent].copy_from_slice(&[2,2]);
    let ordered=super::paimon_writer_mode(&mut merge.as_slice(),2).unwrap();
    assert_eq!(ordered.merge_actions,Some(2));assert_eq!(ordered.mutation_read,writer.mutation_read);
    assert!(super::paimon_writer(&mut merge.as_slice(),true).is_none());
    assert!(super::paimon_writer_mode(&mut body.as_slice(),2).is_none());
    merge[parent-2]=4;
    let oss=super::paimon_writer_mode(&mut merge.as_slice(),2).unwrap();assert!(oss.mutation_oss);
    assert!(!ordered.mutation_oss);assert_eq!(oss.merge_actions,Some(2));
    assert!(super::paimon_writer(&mut merge.as_slice(),true).is_none());
    merge[parent-1]=7;assert!(super::paimon_writer_mode(&mut merge.as_slice(),2).is_none());
    let mut newer=body.clone();newer[parent..parent+8].fill(0);
    assert!(super::paimon_writer(&mut newer.as_slice(),true).is_none());
    let mut confused=body.clone();confused[parent-1]=1;
    assert!(super::paimon_writer(&mut confused.as_slice(),true).is_none());
    let mut missing=body.clone();missing[second..second+4].copy_from_slice(&2u32.to_be_bytes());
    assert!(super::paimon_writer(&mut missing.as_slice(),true).is_none());
    let mut wrong=body.clone();*wrong.last_mut().unwrap()^=1;
    assert!(super::paimon_writer(&mut wrong.as_slice(),true).is_none());
    assert!(super::paimon_selection(&mut body.as_slice()).is_none());
}

#[test]
fn materialization_interval_approval_preserves_exact_kind_tags_and_rejects_unknown() {
    use meta_protocol::source::materialization::IntervalKind;
    for (tag, kind) in [
        (1u8, IntervalKind::AppendOnly),
        (2, IntervalKind::PartitionReplace),
        (3, IntervalKind::AffectedKey),
        (4, IntervalKind::Cdc),
    ] {
        assert_eq!(super::interval_kind(tag), Some(kind));
    }
    for invalid in [0u8, 5, 255] {
        assert_eq!(super::interval_kind(invalid), None);
    }
}

#[test]
fn a_read_only_approval_cannot_issue_a_generation_page() {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let intent = task();
    for mut approval in signed() {
        assert!(approval.verify(&intent, &provider).unwrap().generation.is_none());
        let mut selection = SignedReadTaskApproval::GENERATION.to_vec();
        selection.extend_from_slice(b"\0\x03job\0\x01\0\x04page");
        selection.append(&mut approval.raw);
        approval.raw = selection;
        assert!(approval.is_generation());
        assert!(approval.verify(&intent, &provider).is_none());
    }
    for raw in [
        &b"\0\0"[..],
        &b"\0\x02x"[..],
        &b"\0\x02x\0"[..],
        &b"\0\x01 "[..],
        &b"\0\x01\xff"[..],
    ] {
        let mut input = raw;
        assert!(generation_text(&mut input).is_none());
    }
}
