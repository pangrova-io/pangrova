// SPDX-License-Identifier: Apache-2.0
use super::{advance, training::Hold, Command, Control, InstantValue, Key, Row};

fn create() -> Command {
    Command {
        certificate: [1; 32],
        enrollment: 1,
        coordinator: "coordinator".into(),
        incarnation: "process".into(),
        revision: 0,
        authorization_revision: 0,
        build: None,
        drain: None,
        next: Row {
            id: Key {
                tenant: "team".into(),
                catalog: "lab".into(),
                schema: "measurements".into(),
                dataset: "samples".into(),
                version: 1,
            },
            principal: "owner".into(),
            expires: InstantValue {
                epoch_second: 100,
                nano: 0,
            },
            document: vec![1],
            holds: vec![Hold {
                source: "raw.lab.files".into(),
                identity: [2; 32],
                phase: 0,
                paimon: None, iceberg: None, lance: None, ordinary: None,
            }],
            intent: vec![],
            control: Control::default(),
        },
    }
}

#[test]
fn pin_enters_once_and_requires_its_original_identity() {
    let mut cmd = create();
    assert_eq!(advance(None, &cmd), Some(false));
    let before = (5, cmd.next.clone());
    cmd.revision = 5;
    cmd.authorization_revision = 7;
    cmd.next.intent = vec![3];
    cmd.next.holds[0].phase = 1;
    assert_eq!(advance(Some(&before), &cmd), Some(false));
    let reserved = (6, cmd.next.clone());
    cmd.revision = 6;
    cmd.next.holds[0].phase = 3;
    assert_eq!(advance(Some(&reserved), &cmd), None);
    cmd.next.holds[0].phase = 2;
    assert_eq!(advance(Some(&reserved), &cmd), Some(true));
    let entered = (7, cmd.next.clone());
    cmd.revision = 7;
    assert_eq!(advance(Some(&entered), &cmd), None);
    cmd.next.holds[0].phase = 3;
    assert_eq!(advance(Some(&entered), &cmd), Some(false));
    cmd.next.holds[0].identity = [8; 32];
    assert_eq!(advance(Some(&entered), &cmd), None);
}

#[test]
fn co_located_export_matches_the_full_selection_and_exact_version() {
    use super::{generated::selects_originals, training::{history::dataset_key_digest, LanceHold}};
    use meta_protocol::source::generation::Access;
    let mut row = create().next;
    row.holds[0].phase = 3;
    row.holds[0].lance = Some(LanceHold {
        co_located: true, owner: "dataset-owner".into(), physical_id: "physical-123".into(),
        snapshot: 7, membership: [5; 32], manifest: [6; 32], schema: [8; 32],
    });
    let mut next = row.holds[0].clone();
    next.source = "raw.lab.labels".into();
    next.identity = [9; 32];
    next.lance.as_mut().unwrap().physical_id = "physical-456".into();
    row.holds.push(next);
    let artifact = format!("training-dataset/{}", dataset_key_digest(&row.id).unwrap());
    let select = |t: &str| Access {
        catalog: "raw".into(), schema: "lab".into(), table: t.into(), privilege: "SELECT".into(),
    };
    let mut reads = [Access {
        catalog: row.id.catalog.clone(), schema: row.id.schema.clone(),
        table: row.id.dataset.clone(), privilege: "ALTER".into(),
    }, select("labels"), select("files")];
    assert!(selects_originals(&row, &artifact, &reads));
    assert!(!selects_originals(&row, &artifact, &reads[..2]));
    assert!(!selects_originals(&row, &artifact, &reads[1..]));
    reads[2] = select("labels");
    assert!(!selects_originals(&row, &artifact, &reads));
    reads[2] = select("files");
    row.holds[1].phase = 1;
    assert!(!selects_originals(&row, &artifact, &reads));
    row.holds[1].phase = 3;
    row.id.version += 1;
    assert!(!selects_originals(&row, &artifact, &reads));
}

#[test]
fn ordinary_s3_pin_is_atomic_and_never_resolves_an_entered_external_effect() {
    use super::training::{lance_owner_prefix, LanceHold};
    let mut cmd = create();
    cmd.revision = 5;
    cmd.authorization_revision = 7;
    cmd.next.intent = vec![3];
    cmd.next.holds[0].phase = 1;
    cmd.next.holds[0].lance = Some(LanceHold {
        co_located: false, owner: "dataset-owner".into(), physical_id: "physical-123".into(),
        snapshot: 7, membership: [5; 32], manifest: [6; 32], schema: [8; 32],
    });
    let mut before = (5, cmd.next.clone());
    assert!(before.1.revision_indexes().is_empty());
    cmd.next.holds[0].phase = 3;
    assert_eq!(advance(Some(&before), &cmd), None);
    cmd.next.holds[0].lance.as_mut().unwrap().co_located = true;
    assert_eq!(advance(Some(&before), &cmd), Some(false));
    let index = cmd.next.revision_indexes();
    assert_eq!(index.len(), 1);
    let encoded = index[0].key(1).unwrap();
    assert!(encoded.starts_with(&lance_owner_prefix(1, "team", "raw.lab.files", "physical-123").unwrap()));
    assert!(!encoded.starts_with(&lance_owner_prefix(1, "other", "raw.lab.files", "physical-123").unwrap()));
    assert!(!encoded.starts_with(&lance_owner_prefix(1, "team", "raw.lab.files", "replacement").unwrap()));
    let mut closing = cmd.next.clone();
    closing.control.stage = 5;
    assert_eq!(closing.revision_indexes(), index);
    closing.control.stage = 6;
    assert!(closing.revision_indexes().is_empty());
    before.1.holds[0].phase = 2;
    assert_eq!(advance(Some(&before), &cmd), None);
    before.1.holds[0].phase = 1;
    cmd.next.holds[0].lance.as_mut().unwrap().manifest = [9; 32];
    assert_eq!(advance(Some(&before), &cmd), None);
}

#[test]
fn invisible_build_or_replaced_owner_cannot_acquire_a_version() {
    let mut cmd = create();
    let before = (11, cmd.next.clone());
    cmd.revision = 11;
    cmd.authorization_revision = 2;
    cmd.next.intent = vec![4];
    cmd.next.holds[0].phase = 1;
    cmd.next.principal = "someone-else".into();
    assert_eq!(advance(Some(&before), &cmd), None);
    cmd.next.principal = "owner".into();
    assert_eq!(advance(Some(&(12, before.1)), &cmd), None);
    cmd.next.holds[0].phase = 3;
    let pinned = (11, cmd.next.clone());
    cmd.next.control.records = vec![1];
    cmd.next.control.stage = 2;
    cmd.next.control.job = "unbound".into();
    assert_eq!(advance(Some(&pinned), &cmd), None);
}

#[test]
fn paimon_hold_and_reverse_lookup_remain_bound_across_phase_changes() {
    use super::training::{PaimonHold, Selection};

    let mut command = create();
    let owner = "dataset-42".to_owned();
    command.next.holds[0].paimon = Some(PaimonHold {
        owner: owner.clone(),
        table: [1; 16],
        snapshot: 7,
        reference: [3; 16],
        fingerprint: [4; 32],
    });
    let before = (10, command.next.clone());
    command.next.intent = vec![1];
    command.next.holds[0].phase = 1;
    command.revision = 10;
    command.authorization_revision = 3;
    assert_eq!(advance(Some(&before), &command), Some(false));
    let index = command.next.indexes();
    assert_eq!(index, before.1.indexes());
    assert_eq!(index.len(), 1);
    for generation in [1, 99] {
        assert_eq!(index[0].key(generation), Selection::PaimonOwner(owner.clone()).key(generation));
    }
    let Some(version) = &mut command.next.holds[0].paimon else { panic!("missing hold") };
    version.snapshot = 8;
    assert_eq!(advance(Some(&before), &command), None);
    command.next.holds[0].paimon = None;
    assert_eq!(advance(Some(&before), &command), None);
}

#[test]
fn withdrawal_preserves_history_and_does_not_reopen_an_earlier_approval() {
    use super::training::media::{Input, Media};
    let edge = Input {
        key: create().next.id,
        release: [9; 32],
        required: vec![[2; 32]],
    };
    let original = Media {
        release: edge.release,
        approved: vec![[2; 32]],
        withdrawn: Vec::new(),
        inputs: Vec::new(),
    };
    let mut next = original.clone();
    next.withdrawn.push([2; 32]);
    assert!(original.authorizes(&edge));
    assert!(next.extends(&original));
    assert!(!original.extends(&next));
    assert!(!next.authorizes(&edge));
    let mut correction = next.clone();
    correction.approved.push([3; 32]);
    assert!(correction.extends(&next));
    assert!(!correction.authorizes(&edge));
    assert!(correction.authorizes(&Input { required: vec![[3; 32]], ..edge }));
}
