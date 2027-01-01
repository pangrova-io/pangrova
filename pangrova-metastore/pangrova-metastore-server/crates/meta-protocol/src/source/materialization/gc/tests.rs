// SPDX-License-Identifier: Apache-2.0
//! Same transport fixture as MaterializationGcOperationTest. A decoded request
//! still requires the authoritative capture join in the state machine.
use super::*;
use crate::coordinator::CoordinatorIdentity;

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 255,
    }
}
fn command(role: u8) -> Command {
    let mut bytes = b"MGC1".to_vec();
    for s in ["tenant", "catalog", "incarnation"] {
        framed(&mut bytes, s.as_bytes()).unwrap();
    }
    bytes.extend(1u64.to_be_bytes());
    framed(&mut bytes, b"schema").unwrap();
    framed(&mut bytes, b"table").unwrap();
    for id in 1u128..=3 {
        bytes.extend(id.to_be_bytes());
    }
    framed(&mut bytes, b"original-refresh").unwrap();
    framed(&mut bytes, b"s3://bucket/private").unwrap();
    bytes.extend(4u64.to_be_bytes());
    at(100).append(&mut bytes);
    bytes.extend(1u16.to_be_bytes());
    bytes.push(role);
    framed(&mut bytes, b"s3://bucket/private/metadata/seed.json").unwrap();
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [0xab; 32],
        object_key: "private/metadata/seed.json".into(),
        version_id: "original".into(),
        size_bytes: 123,
        content_sha256: [0xef; 32],
    }
    .append(&mut bytes, MAX_NATIVE_METADATA_BYTES)
    .unwrap();
    Command {
        holder: CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "maint".into(),
                incarnation: "one".into(),
            },
            generation: 6,
            token: 8,
        },
        epoch: 7,
        certificate: [b'a'; 32],
        enrollment: 7,
        authorization: 3,
        plan: Plan::parse(bytes).unwrap(),
        ack: None,
    }
}

#[test]
fn exact_version_uses_the_same_original_operation_and_ack_as_the_client() {
    let issue = command(1);
    assert_eq!(
        hex(&issue.operation_id().unwrap().try_into().unwrap()),
        "86fefcbcfb47007048a74868e7c9b7e76a33d22ee2905392caf7e130effe7687"
    );
    assert_eq!(
        hex(&issue.digest().unwrap()),
        "3db10940a3f8d87f8a5ee1d1a19c301e227cbecdf31450fd7bbfd990d5e24fdb"
    );
    assert!(!issue.plan.eligible(InstantValue {
        epoch_second: 86500,
        nano: 254
    }));
    assert!(issue.plan.eligible(at(86500)));
    let record = Record {
        issued: issue.clone(),
        at: at(86500),
        revision: 8,
        finished: None,
    };
    let mut ack = issue;
    ack.ack = Some(record.grant().unwrap());
    assert_eq!(
        hex(&ack.operation_id().unwrap().try_into().unwrap()),
        "285812a7349876fde3a927225ffda6cc5c7435abebb689a53a20834e996b45f6"
    );
    assert_eq!(
        hex(&ack.digest().unwrap()),
        "4a13ab5b94826a44bb4d5d130a8a1ba1a15b89baaa05525884031d6083dfbaa2"
    );
    let mut wire = Vec::new();
    ack.append(&mut wire).unwrap();
    assert_eq!(Command::read(&mut Cursor::new(&wire)).unwrap(), ack);
    *wire.last_mut().unwrap() ^= 1;
    assert!(Command::read(&mut Cursor::new(&wire)).is_err());
}

#[test]
fn recovery_preserves_original_issue_and_rejects_another_object_or_cut() {
    let issued = command(1);
    let mut record = Record {
        issued: issued.clone(),
        at: at(86500),
        revision: 8,
        finished: None,
    };
    let first = MaterializationCell::Collection(Box::new(record.clone()));
    let bytes = first.encode(8).unwrap();
    assert_eq!(MaterializationCell::decode(&bytes).unwrap(), (8, first));
    assert_eq!(issued.plan.page(Some(&record)).unwrap()[0], 2);
    let mut other = command(2);
    assert_ne!(
        issued.operation_id().unwrap(),
        other.operation_id().unwrap()
    );
    other.ack = Some(record.grant().unwrap());
    record.finished = Some((other, at(86501)));
    assert!(
        MaterializationCell::Collection(Box::new(record.clone()))
            .encode(9)
            .is_err()
    );
    let mut ack = issued.clone();
    ack.epoch += 1;
    assert_eq!(ack.operation_id().unwrap(), issued.operation_id().unwrap());
    ack.ack = Some(record.grant().unwrap());
    record.finished = Some((ack.clone(), at(86501)));
    let cell = MaterializationCell::Collection(Box::new(record.clone()));
    let bytes = cell.encode(9).unwrap();
    assert_eq!(MaterializationCell::decode(&bytes).unwrap(), (9, cell.clone()));
    assert!(cell.encode(8).is_err());
    assert!(issued.plan.page(Some(&record)).is_err());
    ack.ack.as_mut().unwrap().revision += 1;
    record.finished = Some((ack, at(86501)));
    assert!(
        MaterializationCell::Collection(Box::new(record))
            .encode(9)
            .is_err()
    );
}
