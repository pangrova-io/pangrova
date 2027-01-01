// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{event::tests::head, publication::SourceCell};

fn sample() -> Selection {
    let h = head(false);
    Selection {
        owner: DdlExecutionOwner {
            execution_id: "merge-test".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "instance".into(),
            fence: 2,
            coordinator_certificate_sha256: [10; 32],
            coordinator_enrollment_revision: 3,
        },
        acceptance: [1; 32],
        revision: 5,
        principal: "alice".into(),
        source: h.source,
        membership: h.membership,
        manifest: h.manifest.content_sha256,
        checkpoint: [8; 16],
        ordinal: 1,
        fingerprint: [6; 32],
        pin: "training-dataset:pin".into(),
        dataset: training::Key {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "sales".into(),
            dataset: "trained".into(),
            version: 3,
        },
        dataset_manifest: [11; 32],
        schema: h.schema,
        stream: "events".into(),
        source_provider: "provider".into(),
        source_incarnation: "instance".into(),
    }
}
fn worker(p: &mut Vec<u8>, id: u8) {
    for value in [
        format!("worker-{id}"),
        "11111111-1111-4111-8111-111111111111".into(),
        format!("22222222-2222-4222-8222-22222222222{id}"),
    ] {
        encode(p, &value).unwrap();
    }
}

fn bytes_for(q: &Selection, step: u8, observer: u8, data_version: &str) -> Vec<u8> {
    let mut p = vec![0, 0, 2];
    q.append(&mut p).unwrap();
    p.extend([1; 32]);
    p.extend([23; 32]);
    encode(&mut p, "12345678-1234-5678-9abc-def123456789").unwrap();
    p.extend(1720000000000u64.to_be_bytes());
    p.extend(3u64.to_be_bytes());
    p.extend([12; 32]);
    worker(&mut p, 1);
    p.push(step);
    p.extend([2; 32]);
    if step >= 2 {
        p.extend([3; 32]);
        p.extend([4; 32]);
        encode(&mut p, "data/base.lance").unwrap();
        for tag in 8..=10 {
            p.extend(67u64.to_be_bytes());
            p.extend([tag; 32]);
        }
    }
    if step >= 3 {
        p.extend([5; 32]);
    }
    if step >= 4 {
        p.extend([6; 32]);
        encode(&mut p, data_version).unwrap();
    }
    if step >= 6 {
        encode(&mut p, "transaction-version").unwrap();
    }
    if step >= 8 {
        encode(&mut p, "manifest-version").unwrap();
    }
    if step >= 9 {
        worker(&mut p, observer);
        p.extend([14; 32]);
    }
    if step >= 10 {
        p.extend([15; 32]);
    }
    if step >= 11 {
        p.extend([16; 32]);
    }
    if step >= 12 {
        p.extend([17; 32]);
    }
    p
}

fn step(n: u8) -> Box<Command> {
    let raw = bytes_for(&sample(), n, 2, "data-version");
    let decoded = publication::Command::decode(&raw).unwrap();
    assert_eq!(decoded.canonical().unwrap(), raw);
    let publication::Command::Merge(m) = decoded else {
        panic!("wrong step")
    };
    m
}

#[test]
fn advance_once_and_preserve_each_exact_version_after_restore() {
    let mut prior = None;
    let base = head(false);
    for n in 1..=13 {
        let m = step(n);
        assert!(m.advances(prior.as_deref()));
        assert!(!m.advances(Some(&m)));
        assert_eq!(m.entered(), matches!(n, 1 | 3 | 5 | 7 | 9 | 11));
        if n < 13 {
            assert!(m.head(&base, 3).is_err());
        }
        if n > 2 {
            assert!(!m.advances(Some(&step(n - 2))));
        }
        for accepted in 1..=n {
            assert!(m.contains(&step(accepted)));
        }
        let row = SourceCell::EventPublication(publication::Row::Merge(Record {
            command: m.clone(),
            template: [55; 32],
        }));
        assert_eq!(
            row.key(2).unwrap(),
            Command::key_for(2, &base.source).unwrap()
        );
        assert_eq!(
            SourceCell::decode(&row.encode(5).unwrap()).unwrap(),
            (5, row)
        );
        prior = Some(m);
    }
    let h = prior.unwrap().head(&base, 3).unwrap();
    assert_eq!(h.version(), 3);
    assert_eq!(h.transaction.version_id, "transaction-version");
    assert_eq!(h.manifest.version_id, "manifest-version");
    assert_eq!(h.data.unwrap().version_id, "data-version");
}

#[test]
fn reject_self_observation_rewritten_receipt_and_rebound_pin() {
    let original = step(8);
    let q = sample();
    assert!(publication::Command::decode(&bytes_for(&q, 9, 1, "data-version")).is_err());
    assert!(publication::Command::decode(&bytes_for(&q, 9, 2, "null")).is_err());
    let mut other = q.clone();
    other.dataset.version += 1;
    for raw in [
        bytes_for(&q, 9, 2, "changed"),
        bytes_for(&other, 9, 2, "data-version"),
    ] {
        let publication::Command::Merge(next) = publication::Command::decode(&raw).unwrap() else {
            panic!()
        };
        assert!(!next.advances(Some(&original)));
        assert!(!next.contains(&original));
    }
    let mut enrolling = q;
    enrolling.dataset_manifest = [0; 32];
    assert!(publication::Command::decode(&bytes_for(&enrolling, 1, 2, "data-version")).is_err());
    let mut read = vec![0, 0, 4];
    enrolling.append(&mut read).unwrap();
    assert_eq!(RetainedRead::decode(&read).unwrap().selection, enrolling);
    read.push(0);
    assert!(RetainedRead::decode(&read).is_err());
    read.pop();
    read[2] = 7;
    for limit in [0_u16, 1025] {
        let mut invalid = read.clone();
        invalid.extend(limit.to_be_bytes());
        invalid.push(0);
        assert!(RetainedRead::decode(&invalid).is_err());
    }
    read.extend(1_u16.to_be_bytes());
    read.push(1);
    assert!(RetainedRead::decode(&read).is_err());
    read.extend([9; 32]);
    let page = RetainedRead::decode(&read).unwrap().page.unwrap();
    assert_eq!(page.limit, 1);
    assert_eq!(page.after, Some([9; 32]));
    assert!(publication::Command::decode(&read).is_err());
    read.push(1);
    assert!(RetainedRead::decode(&read).is_err());
}
