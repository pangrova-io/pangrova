// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::object::{ImmutableObjectRef, ObjectProvider};
use crate::source::ordinary::OrdinaryRoot;

fn source() -> SourceIdentity {
    let id = "aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff";
    SourceIdentity {
        table: TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "sales".into(),
            table: "orders".into(),
        },
        table_id: id.into(),
        dataset_uri: format!("oss://bucket/wh/{id}.lance"),
        deployment_incarnation: "inc-lake".into(),
        generation: 1,
        deployment_revision: 12,
        exact_storage_scope_sha256: [0x17; 32],
    }
}

fn object(s: &SourceIdentity, key: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::Oss,
        scope_sha256: s.exact_storage_scope_sha256,
        object_key: s.source_object_key(key).unwrap(),
        version_id: "rev-a".into(),
        size_bytes: 42,
        content_sha256: Sha256::digest(key.as_bytes()).into(),
    }
}

#[test]
fn indexed_pin_requires_original_version_member_revisions_and_observed_field() {
    let s = source();
    let d = Declaration {
        source: s.clone(),
        schema_sha256: [3; 32],
        declaration_sha256: [4; 32],
        document: vec![],
    };
    let fingerprint = [0x35; 32];
    let name = format!("_pangrova/prepared/{}.manifest", crate::source::publication::hex(&fingerprint));
    let manifest = object(&s, &name);
    let head = SourceHead {
        source: s.clone(),
        head_revision: 3,
        version: 2,
        rows: 8,
        schema_sha256: d.schema_sha256,
        accepted: None,
        ordinary: Some(Box::new(OrdinaryRoot {
            execution: "build".into(),
            fingerprint,
            payload_sha256: [0x25; 32],
            transaction: object(&s, "_transactions/1-original.txn"),
            manifest: manifest.clone(),
        })),
    };
    let mut q = Owner { query: "read".into(), accepted: [2; 32], version: 0, partition_closure: false };
    let mut files = [object(&s, "data/one.lance"), object(&s, "_indices/segment/tree.lance")];
    let idx = Index::new(&s, &files, 7, 1).unwrap();
    let raw = selection(&q, "alice", 6, &d, &head, Some(&idx)).unwrap();
    assert!(raw.starts_with(b"LBP1"));
    assert_eq!(&raw[raw.len() - 32..], &idx.membership);
    assert!(pin(&q, "alice", 6, &d, &head).is_err());
    q.version = 1;
    assert!(selection(&q, "alice", 6, &d, &head, Some(&idx)).is_err());
    q.version = 2;
    assert_eq!(selection(&q, "alice", 6, &d, &head, Some(&idx)).unwrap(), raw);
    let closure = Owner { partition_closure: true, ..q.clone() };
    assert!(closure.valid());
    assert!(selection(&closure, "alice", 6, &d, &head, Some(&idx)).is_err());
    let different = Index::new(&s, &files, 0, 1).unwrap();
    assert_ne!(selection(&q, "alice", 6, &d, &head, Some(&different)).unwrap(), raw);

    let task = Task {
        source: s,
        revision: 6,
        version: 2,
        head_revision: 3,
        pin: Sha256::digest(&raw).into(),
        fingerprint,
        manifest: manifest.content_sha256,
        plan: [6; 32],
        roster: [7; 32],
    };
    let mut signed = task.canonical().unwrap();
    assert!(signed.starts_with(b"LBT1"));
    assert_eq!(Task::decode(&signed).unwrap(), task);
    signed[..4].copy_from_slice(b"LST1");
    assert!(Task::decode(&signed).is_err());
    assert!(task.worker(&head, &files).is_err());
    let proof = task.worker_selection(&head, &files, Some(&idx)).unwrap();
    assert!(proof.starts_with(b"LBW1"));
    assert_eq!(&proof[proof.len() - 12..], &raw[raw.len() - 44..raw.len() - 32]);
    files[1].version_id = "rev-b".into();
    assert!(task.worker_selection(&head, &files, Some(&idx)).is_err());
}

#[test]
fn only_one_complete_segment_in_the_same_scope_is_eligible() {
    let s = source();
    let mut files = vec![object(&s, "data/one.lance")];
    assert!(Index::new(&s, &files, 0, 1).is_none());
    files.push(object(&s, "_indices/first/tree.lance"));
    files.push(object(&s, "_indices/second/tree.lance"));
    assert!(Index::new(&s, &files, 0, 1).is_none());
    files[2] = files[1].clone();
    assert!(Index::new(&s, &files, 0, 1).is_none());
    files[2] = object(&s, "_indices/first/pages.lance");
    assert!(Index::new(&s, &files, 0, 1).is_some());
    files[2].scope_sha256 = [1; 32];
    assert!(Index::new(&s, &files, 0, 1).is_none());
    files.swap(0, 1);
    assert!(Index::new(&s, &files[..2], 0, 1).is_none());
}

#[test]
fn partition_closure_requires_an_explicit_supported_snapshot() {
    let mut q = Owner { query: "read".into(), accepted: [2; 32], version: 0, partition_closure: true };
    assert!(!q.valid());
    q.version = 1;
    assert!(q.valid());
    q.version = 256;
    assert!(q.valid());
    q.version = 257;
    assert!(!q.valid());
    q.partition_closure = false;
    q.version = 0;
    assert!(q.valid());
}
