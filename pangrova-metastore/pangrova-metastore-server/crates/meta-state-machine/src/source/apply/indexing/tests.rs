// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    managed::iceberg::{IcebergSnapshot, ManagedTableTarget},
    source::{
        indexing::Definition,
        publication::{DdlExecutionOwner, SourceIntent},
    },
};
const NOW: InstantValue = InstantValue {
    epoch_second: 100,
    nano: 0,
};

fn create() -> Intent {
    Intent {
        owner: DdlExecutionOwner {
            execution_id: "quality".into(),
            owner_id: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 3,
            coordinator_certificate_sha256: [0x19; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [0x21; 32],
        principal: "alice".into(),
        authorization_revision: 7,
        target: ManagedTableTarget {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "inc-lake".into(),
            schema: "sales".into(),
            table: "orders".into(),
            table_uuid: 0x0123456789abcdef0123456789abcdefu128.to_be_bytes(),
        },
        catalog_revision: 12,
        expected_revision: 0,
        index_id: [0x24; 16],
        generation: 0,
        native: None,
        definition: Some(Definition {
            name: "idx".into(),
            kind: 1,
            columns: vec!["x".into()],
            properties: vec![("a".into(), "b".into())],
            snapshot: IcebergSnapshot {
                head_revision: 5,
                snapshot_id: 6,
                head_sha256: [0x26; 32],
            },
        }),
    }
}
fn first(i: &Intent) -> Directory {
    let empty = Directory {
        target: i.target.clone(),
        root_sha256: [0x32; 32],
        revision: 0,
        rows: vec![],
    };
    transition(empty, i, NOW, 4).expect("create")
}

#[test]
fn index_directory_cas_prevents_lost_updates_and_reuse_after_drop() {
    let mut i = create();
    let d = first(&i);
    let stale = SourceAuthorityRejection::Conflict;
    assert_eq!(transition(d.clone(), &i, NOW, 5), Err(stale));
    i.expected_revision = 4;
    i.index_id = [1; 16];
    assert_eq!(transition(d.clone(), &i, NOW, 5), Err(stale));
    i.index_id = [0x24; 16];
    i.generation = 2;
    assert_eq!(transition(d.clone(), &i, NOW, 5), Err(stale));
    i.generation = 1;
    let rebuilt = transition(d, &i, NOW, 5).expect("rebuild");
    i.expected_revision = 5;
    let def = i.definition.take();
    let dropped = transition(rebuilt, &i, NOW, 6).expect("drop");
    i.expected_revision = 6;
    i.definition = def;
    i.generation = 0;
    assert_eq!(transition(dropped.clone(), &i, NOW, 7), Err(stale));
    i.index_id = [1; 16];
    let recreated = transition(dropped, &i, NOW, 7).expect("recreate under new identity");
    assert_eq!(recreated.rows[0].identity.index_id, [1; 16]);
    assert!(recreated.rows[1].identity.dropped);
    let cell = SourceCell::Index(Box::new(recreated));
    assert!(cell.encode(6).is_err());
    let bytes = cell.encode(7).expect("snapshot");
    assert_eq!(SourceCell::decode(&bytes), Ok((7, cell)));
}
#[test]
fn index_directory_binds_java_statement_and_table_identity() {
    let mut i = create();
    assert_eq!(
        i.statement_sha256().expect("statement"),
        [
            0x43, 0x4a, 0x16, 0x29, 0x60, 0xd0, 0x5c, 0xd0, 0xc3, 0x69, 0xc6, 0x3d, 0xcb, 0x13,
            0x2e, 0x10, 0x11, 0xef, 0x7f, 0xbc, 0xdc, 0xb6, 0x81, 0xe4, 0x1f, 0xf6, 0x2f, 0x92,
            0xf4, 0x6d, 0x67, 0xae
        ]
    );
    let body = SourceIntent::Index(Box::new(i.clone()));
    assert_eq!(
        SourceIntent::decode_body(54, &body.encode_body().expect("encode")),
        Ok(body)
    );
    let key = indexing::key(1, &i.target).expect("key");
    i.target.table = "orders_renamed".into();
    assert_eq!(indexing::key(1, &i.target), Ok(key.clone()));
    i.target.table_uuid = [1; 16];
    assert_ne!(indexing::key(1, &i.target), Ok(key));
}

#[test]
fn native_drop_work_requires_the_exact_signed_generation_and_does_not_authorize_cleanup() {
    use indexing::{drop_work::DropWork,native::Binding};
    let mut i=create();
    i.definition.as_mut().unwrap().kind=2;
    let d=first(&i);
    let b=Binding{declaration:i.clone(),root:d.root_sha256,roster:[0x31;32],protected_until:NOW,
        job:"native-index-job".into(),digest:[0x32;32],statement:[0x33;32],committed:None};
    let mut drop=i.clone();
    drop.owner.execution_id="actual-drop".into();
    drop.definition=None;drop.expected_revision=d.revision;
    let after=transition(d.clone(),&drop,NOW,8).unwrap();
    let w=DropWork::from_drop(&drop,4,&b,&after,8,NOW).unwrap();
    let cell=SourceCell::IndexNativeDrop(Box::new(w.clone()));
    assert_eq!(SourceCell::decode(&cell.encode(8).unwrap()).unwrap(),(8,cell.clone()));
    assert!(cell.encode(9).is_err());
    assert!(DropWork::from_drop(&drop,4,&b,&d,8,NOW).is_err());
    let mut foreign=b.clone();foreign.declaration.target.table_uuid=[0x51;16];
    assert!(!w.matches(&foreign,&after));
    let mut wrong=drop.clone();wrong.owner.execution_id=i.owner.execution_id.clone();
    assert!(DropWork::from_drop(&wrong,4,&b,&after,8,NOW).is_err());
    let mut generation=drop.clone();generation.generation+=1;
    assert!(DropWork::from_drop(&generation,4,&b,&after,8,NOW).is_err());
    let mut wrong=drop.clone();wrong.definition=i.definition.clone();
    assert!(DropWork::from_drop(&wrong,4,&b,&after,8,NOW).is_err());
}

#[test]
fn committed_text_keeps_the_real_creating_statement_and_non_interchangeable_write() {
    use indexing::native::{Binding,committed::Origin};
    let mut creation=create();
    creation.definition.as_mut().unwrap().kind=2;
    let mut write=creation.owner.clone();write.execution_id="separately-admitted-INSERT".into();
    let next=IcebergSnapshot{head_revision:6,snapshot_id:102,head_sha256:[7;32]};
    let base=Binding{declaration:creation.clone(),root:[0x11;32],roster:[0x12;32],protected_until:NOW,job:"fixture".into(),
        digest:[0x13;32],statement:[0x14;32],committed:None};
    let o=Origin{generation:1,predecessor:base.digest,predecessor_issued:7,predecessor_published:8,predecessor_manifest:[21;32],
        predecessor_reports:[22;32],journal_revision:11,proposal:[23;32],commit_fingerprint:[24;32],writer:write,snapshot:next.clone()};
    let candidate=Binding{committed:Some(Box::new(o.clone())),..base.clone()};
    let row=SourceCell::IndexNativeBinding(Box::new(candidate.clone()));
    assert_eq!(SourceCell::decode(&row.encode(13).unwrap()).unwrap(),(13,row));
    assert_eq!(candidate.declaration,creation);assert_eq!(candidate.statement,base.statement);
    assert_ne!(candidate.key(1).unwrap(),base.key(1).unwrap());assert_eq!(candidate.generation(),1);
    assert_eq!(candidate.definition().unwrap().snapshot,next); assert_eq!(base.definition().unwrap().snapshot.head_revision,5);
    let digest=o.attempt(&creation,base.statement).unwrap();
    let mut changed=o.clone();changed.proposal=[91;32];assert_ne!(changed.attempt(&creation,base.statement).unwrap(),digest);
    changed=o.clone();changed.predecessor_reports=[92;32];assert_ne!(changed.attempt(&creation,base.statement).unwrap(),digest);
    changed=o.clone();changed.writer=creation.owner.clone();assert!(changed.attempt(&creation,base.statement).is_err());
    changed=o;changed.journal_revision=changed.predecessor_published;assert!(changed.attempt(&creation,base.statement).is_err());
}
