// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::publication::SourceCell;

// Same V1 vector as MetaStageImportIntentsTest. It targets a valid empty Lance table.
fn command() -> Intent {
    command_for(false)
}

fn command_for(exact: bool) -> Intent {
    command_for_table(exact, [4; 16])
}

fn command_for_table(exact: bool, table_id: [u8; 16]) -> Intent {
    let mut p = vec![1];
    p.extend([1; 16]);
    fn text(p: &mut Vec<u8>, s: &str) {
        p.extend((s.len() as u16).to_be_bytes());
        p.extend(s.as_bytes());
    }
    for s in ["alice", "tenant", "c", "s", "t"] {
        text(&mut p, s);
    }
    p.extend([2; 16]);
    p.extend(5u64.to_be_bytes());
    p.extend(123000u32.to_be_bytes());
    text(&mut p, "profile");
    p.extend([3; 16]);
    p.extend(7u64.to_be_bytes());
    p.extend(table_id);
    text(&mut p, "catalog-instance");
    p.extend(8u64.to_be_bytes());
    p.extend(0u64.to_be_bytes());
    text(&mut p, "physical");
    text(&mut p, "blob");
    p.extend([5; 32]);
    p.extend([u8::from(exact), 1, 0, 1]);
    text(&mut p, "p/a");
    text(&mut p, "v1");
    p.extend(9u64.to_be_bytes());
    Intent {
        certificate: [6; 32],
        enrollment: 11,
        coordinator: "coord".into(),
        incarnation: "process".into(),
        expected: 0,
        change: None,
        original: Submission::decode(p).unwrap(),
    }
}

#[test]
fn request_and_receipt_bind_every_original_byte() {
    let i = command();
    let hash = i.digest().unwrap();
    assert_eq!(
        meta_common::hex::encode_lower(&hash),
        "bc0552286fd208053a4d67a3c9efed529088a23a13e955a89f65bda6bf090e0f"
    );
    let request = SourceIntent::StageImport(Box::new(import::Request::Mutation(i.clone())));
    let mut body = request.encode_body().unwrap();
    assert_eq!(SourceIntent::decode_body(64, &body).unwrap(), request);
    body.push(0);
    assert!(SourceIntent::decode_body(64, &body).is_err());
    request
        .require_outcome(&SourceOutcome::StageImport(hash))
        .unwrap();
    let mut cancel = i.clone();
    cancel.expected = 1;
    assert!(request
        .require_outcome(&SourceOutcome::StageImport(cancel.digest().unwrap()))
        .is_err());
    let mut invalid = i.original.bytes().to_vec();
    let at = invalid.windows(3).position(|x| x == b"p/a").unwrap();
    invalid[at..at + 3].copy_from_slice(b"../");
    assert!(Submission::decode(invalid).is_err());
}

#[test]
fn only_the_current_original_can_cancel_after_an_unrelated_head_advance() {
    let mut i = command();
    assert!(step(None, &i, [7; 32], 1).is_err());
    let Ok(job) = step(None, &i, [7; 32], 0) else {
        panic!("initial request rejected")
    };
    let cell = SourceCell::StageImport(job.clone());
    assert_eq!(
        cell.key(1).unwrap(),
        import::key(1, &i.original.import_id).unwrap()
    );
    assert_eq!(
        SourceCell::decode(&cell.encode(12).unwrap()).unwrap(),
        (12, cell)
    );
    let row = Some((12, job));
    assert!(step(row.clone(), &i, [7; 32], 0).is_err());
    i.expected = 11;
    assert!(step(row.clone(), &i, [7; 32], 1).is_err());
    i.expected = 12;
    assert!(step(row.clone(), &i, [8; 32], 1).is_err());
    let mut changed = i.original.bytes().to_vec();
    *changed.last_mut().unwrap() = 10;
    let mut other = i.clone();
    other.original = Submission::decode(changed).unwrap();
    assert!(step(row.clone(), &other, [7; 32], 1).is_err());
    let Ok(cancelled) = step(row, &i, [7; 32], 1) else {
        panic!("cancel rejected")
    };
    assert!(cancelled.cancelled);
    assert!(step(Some((13, cancelled)), &i, [7; 32], 1).is_err());
}

fn step(
    row: Observation,
    i: &Intent,
    scope: [u8; 32],
    version: u64,
) -> Result<Box<Job>, PlanError> {
    transition(
        row,
        i,
        scope,
        version,
        InstantValue {
            epoch_second: 10,
            nano: 0,
        },
    )
}

#[test]
fn only_ordered_immutable_heads_can_seal_and_cancellation_cannot_publish() {
    use import::{Action, Change, Head};
    let mut i = command();
    let Ok(job) = step(None, &i, [7; 32], 0) else {
        panic!("initial")
    };
    i.expected = 12;
    let advance = |action| {
        let mut x = i.clone();
        x.change = Some(Change { fence: 11, action });
        let owner = x.owner().unwrap();
        assert_eq!(
            owner.execution_id,
            "stage-import:01010101-0101-0101-0101-010101010101"
        );
        let q = SourceIntent::StageImport(Box::new(import::Request::Mutation(x.clone())));
        assert_eq!(
            SourceIntent::decode_body(64, &q.encode_body().unwrap()).unwrap(),
            q
        );
        step(Some((12, job.clone())), &x, [7; 32], 0)
    };
    assert!(advance(Action::Seal).is_err());
    assert!(advance(Action::AbortCancelled).is_err());
    let observe = |ordinal, version: Option<&str>, rejected| Action::Observe {
        ordinal,
        head: Head {
            version: version.map(str::to_string),
            etag: "etag".into(),
            size: 9,
        },
        rejected,
    };
    assert!(advance(observe(1, Some("v1"), false)).is_err());
    assert!(advance(observe(0, Some("v1"), true)).is_err());
    assert!(advance(observe(0, Some("v2"), false)).is_err());
    for version in [None, Some("v2")] {
        let Ok(rejected) = advance(observe(0, version, true)) else {
            panic!("reject")
        };
        assert!(rejected.progress.aborted && rejected.pending(13).is_none());
        let cell = SourceCell::StageImport(rejected);
        assert_eq!(
            SourceCell::decode(&cell.encode(13).unwrap()).unwrap(),
            (13, cell)
        );
    }
    let Ok(found) = advance(observe(0, Some("v1"), false)) else {
        panic!("HEAD")
    };
    i.expected = 13;
    let Ok(cancel) = step(Some((13, found.clone())), &i, [7; 32], 0) else {
        panic!("cancel")
    };
    i.change = Some(Change {
        fence: 11,
        action: Action::Seal,
    });
    let Ok(sealed) = step(Some((13, found)), &i, [7; 32], 0) else {
        panic!("seal")
    };
    assert!(sealed.progress.sealed.is_some());
    i.expected = 14;
    assert!(step(Some((14, cancel.clone())), &i, [7; 32], 0).is_err());
    i.change = Some(Change {
        fence: 11,
        action: Action::AbortCancelled,
    });
    assert!(step(Some((14, sealed)), &i, [7; 32], 0).is_err());
    let Ok(aborted) = step(Some((14, cancel)), &i, [7; 32], 0) else {
        panic!("abort")
    };
    assert!(aborted.progress.aborted && aborted.pending(15).is_none());
}

#[test]
fn frozen_job_keeps_its_queue_entry_until_writer_reconciliation_finishes() {
    use crate::source::table::LogicalRow;
    let Ok(mut job) = step(None, &command_for(true), [7; 32], 0) else {
        panic!("exact job rejected")
    };
    let now = InstantValue {
        epoch_second: 10,
        nano: 0,
    };
    assert!(job.pollable(false) && job.pollable(true));
    job.progress.discovered.push(import::Head {
        version: Some("v1".into()),
        etag: "etag".into(),
        size: 9,
    });
    job.progress.sealed = Some(now);
    job.progress.copied = vec![1];
    job.progress.mark_joined(0).unwrap();
    let freeze = import::Action::Freeze(Box::new(import::exact::Frozen {
        job: job.original.import_id,
        binding: import::Binding {
            child: "11111111-1111-1111-1111-111111111111".into(),
            rows: [3; 32],
            sql: [4; 32],
            base: 0,
        },
        generation: [5; 16],
        locators: vec!["file-reference".into()],
    }));
    assert!(work::advance(&mut job, &freeze, now).is_ok());
    assert!(work::advance(&mut job, &freeze, now).is_err());
    let records = work::Row(13, job).records();
    assert_eq!(records.len(), 2);
    let (13, SourceCell::StageImport(mut restored)) =
        SourceCell::decode(&records[0].encode(13).unwrap()).unwrap()
    else {
        panic!("frozen row did not survive replay")
    };
    assert!(!restored.pollable(false));
    assert!(restored.pollable(true));
    let queue = SourceCell::StagePending(restored.pending(13).unwrap());
    assert_eq!(
        SourceCell::decode(&records[1].encode(13).unwrap()).unwrap(),
        (13, queue)
    );
    restored.cancelled = true;
    assert!(restored.pending(14).is_some() && restored.pollable(true));
    assert!(work::advance(&mut restored, &import::Action::Stop, now).is_ok());
    assert!(restored.pending(15).is_none());
    assert_eq!(work::Row(15, restored).records().len(), 1);
}

#[test]
fn queue_index_moves_with_its_original_or_the_whole_conditional_plan_loses() {
    use crate::source::tests::source_test_db;
    use meta_storage::CommitOutcome;
    let (path, db, limits) = source_test_db("stage-work");
    let mut i = command();
    let Ok(job) = step(None, &i, [7; 32], 0) else {
        panic!("initial")
    };
    let original = work::Row(12, job.clone());
    let before = db.read_view().unwrap();
    let plan = |mut s: Selected<'_, '_>, previous: Option<&work::Row>, next: &work::Row| {
        let changes = s.plan_row(previous, Some(next), next.0).unwrap().unwrap();
        let mut batch = AtomicBatch::new(limits);
        s.compare(&mut batch).unwrap();
        for c in changes {
            match c {
                Change::Put(k, v) => batch.put(Family::State, &k, &v).unwrap(),
                Change::Delete(k) => batch.delete(Family::State, &k).unwrap(),
            }
        }
        batch
    };
    let submit = plan(cut(&before, 11), None, &original);
    let duplicate = plan(cut(&before, 11), None, &original);
    assert_eq!(db.commit(submit).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(duplicate).unwrap(), CommitOutcome::CompareFailed);
    let active = db.read_view().unwrap();
    let pending = job.pending(12).unwrap();
    let key = pending.key(2).unwrap();
    assert_eq!(
        cut(&active, 12).source(key.clone()).unwrap(),
        Some(SourceCell::StagePending(pending))
    );
    i.expected = 12;
    let Ok(cancel) = step(Some((12, job)), &i, [7; 32], 0) else {
        panic!("cancel")
    };
    let move_job = plan(
        cut(&active, 12),
        Some(&original),
        &work::Row(13, cancel.clone()),
    );
    assert_eq!(db.commit(move_job).unwrap(), CommitOutcome::Applied);
    let new = db.read_view().unwrap();
    assert!(cut(&new, 13).source(key).unwrap().is_none());
    let moved = cancel.pending(13).unwrap();
    assert_eq!(
        cut(&new, 13).source(moved.key(2).unwrap()).unwrap(),
        Some(SourceCell::StagePending(moved))
    );
    drop((new, active, before));
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

fn cut<'a, 'b>(view: &'a ReadView<'b>, at: u64) -> Selected<'a, 'b> {
    use meta_protocol::storage::{PersistedMembership, PersistedStoredMembership};
    Selected::at_prior(
        view,
        2,
        PersistedLogId {
            node_id: 1,
            term: 1,
            index: at,
        },
        PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![vec![1]],
                nodes: vec![(1, "node:1".into())],
            },
        },
        crate::ApplyLimits {
            max_anchors: 8,
            max_receipt_bytes: 65536,
            scan_records: 64,
            scan_bytes: 1024 * 1024,
        },
    )
}

#[test]
fn exact_empty_destination_is_distinct_from_revocation_or_same_name_replacement() {
    use crate::source::{publication::tests::lance_fixture, tests::source_test_db};
    use meta_storage::CommitOutcome;
    let (path, db, limits) = source_test_db("stage-base");
    let (catalog, mut head, cells) = lance_fixture();
    let s = &head.source;
    let c = import::Capture {
        principal: "writer".into(),
        acl: 1,
        dataset_uri: s.dataset_uri.clone(),
        target: import::Target {
            table: s.table.clone(),
            table_id: s.table_uuid().unwrap(),
            physical_table_id: s.table_id.clone(),
            catalog_revision: s.deployment_revision,
            catalog_incarnation: s.deployment_incarnation.clone(),
        },
    };
    let mut batch = AtomicBatch::new(limits);
    for cell in cells {
        batch
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(1).unwrap(),
            )
            .unwrap();
    }
    let catalog = CatalogCell::Current(catalog);
    batch
        .put(
            Family::State,
            &catalog.key(2).unwrap(),
            &catalog.encode(2).unwrap(),
        )
        .unwrap();
    let original = SourceCell::Head(head.clone());
    let key = original.key(2).unwrap();
    batch
        .put(Family::State, &key, &original.encode(3).unwrap())
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let view = db.read_view().unwrap();
    let expected = Some(FileRegistryObservation::StageBase(Box::new(c.clone()), 0));
    assert_eq!(work::capture(&mut cut(&view, 3), &c).unwrap(), expected);
    for field in 0..5 {
        let mut mismatch = c.clone();
        match field {
            0 => mismatch.acl = 2,
            1 => mismatch.target.catalog_revision += 1,
            2 => mismatch.dataset_uri.push_str("-other"),
            3 => mismatch.principal = "stranger".into(),
            _ => mismatch.target.physical_table_id.push_str("-other"),
        }
        assert_eq!(work::capture(&mut cut(&view, 3), &mismatch).unwrap(), None);
    }
    let mut revoke = AtomicBatch::new(limits);
    let role = AclCell::RoleGrants(RoleGrants {
        role: "writer-role".into(),
        grants: vec![],
    });
    revoke
        .put(
            Family::State,
            &role.identity().key(2).unwrap(),
            &role.encode(4).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(revoke).unwrap(), CommitOutcome::Applied);
    assert_eq!(
        work::capture(&mut cut(&db.read_view().unwrap(), 4), &c).unwrap(),
        None
    );
    let mut replace = AtomicBatch::new(limits);
    let (_, _, cells) = lance_fixture();
    for cell in cells {
        replace
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(5).unwrap(),
            )
            .unwrap();
    }
    head.source.generation += 1;
    replace
        .put(
            Family::State,
            &key,
            &SourceCell::Head(head).encode(5).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(replace).unwrap(), CommitOutcome::Applied);
    assert_eq!(
        work::capture(&mut cut(&db.read_view().unwrap(), 5), &c).unwrap(),
        None
    );
    assert_eq!(work::capture(&mut cut(&view, 3), &c).unwrap(), expected);
    drop(view);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

// Exact Java StageImportPreparationDispatcher vector. The seal binds both
// the Worker request and the Stage manifest including its sub-millisecond time.
// Exercise the slot codec with the same admitted task identity. The Meta
// integration test supplies the real redeemed successor and predecessor drain.
fn require_exact_resume(mut job: Job, task: &import::Preparation) {
    use import::exact::{Cell, Command, Late, Slot, Step, Target};
    job.original.exact = true;
    let target = Target {
        id: [0x33; 16],
        content: [9; 32],
        provider: 1,
        key: concat!(
            "publications/e9da86d351cf9a7642d8c50195c3f466220911a15c177809bd1161a51e8c5f24/",
            "33333333-3333-3333-3333-333333333333"
        ).into(),
    };
    let mut next = task.clone();
    next.task = "stage-source-55555555-5555-5555-5555-555555555555".into();
    let mut slot = Slot::first(task, &target, [7; 32]).unwrap();
    let command = |action| Command { target: target.clone(), action };
    let resume = command(Step::Resume);
    assert!(slot.advance(&job, &next, &resume).is_err());
    let mut late = slot.clone();
    late.advance(&job, task, &command(Step::Retain(Late::Version("late".into())))).unwrap();
    assert!(late.advance(&job, &next, &resume).is_err());
    slot.advance(&job, task, &command(Step::Ack("original".into()))).unwrap();
    for selected in [false, true] {
        let mut retained = slot.clone();
        if selected {
            retained.advance(&job, task, &command(Step::Select("original".into(), target.content))).unwrap();
        }
        assert!(retained.advance(&job, task, &resume).is_err());
        let mut wrong = resume.clone();
        wrong.target.content = [8; 32];
        assert!(retained.advance(&job, &next, &wrong).is_err());
        retained.advance(&job, &next, &resume).unwrap();
        assert_eq!(retained.predecessors, vec![task.task.clone()]);
        assert_eq!(retained.version.as_deref(), Some("original"));
        assert_eq!(retained.selected, selected);
        assert!(retained.advance(&job, task, &resume).is_err());
        assert!(retained.advance(&job, &next, &command(Step::Ack("other".into()))).is_err());
        let row = SourceCell::StageExact(Box::new(Cell::Slot(retained)));
        assert_eq!(SourceCell::decode(&row.encode(22).unwrap()).unwrap(), (22, row));
    }
}

#[test]
fn preparation_binds_the_original_worker_source_and_committed_endpoint() {
    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }
    let data=hex(concat!(
        "010101010101010101010101010101010100000044444444444444444444444444444444000000000000271000",
        "027731000b776f726b65722d686f73741f9020fb01450a4408021a20f2c3a8c15e062f0d6cb82aaf8d9a575304",
        "0f11fe358a0773b4d90546ddf0ed1d221e61692d6e61746976652d66756e6374696f6e2d7265736f757263652d",
        "723312d2010a3173746167652d696d706f72743a30313031303130312d303130312d303130312d303130312d30",
        "313031303130313031303120013081808080103a3173746167652d736f757263652d31313131313131312d3131",
        "31312d313131312d313131312d31313131313131313131313140064a120a05636f6f7264120770726f63657373",
        "180b524c0a2432323232323232322d323232322d323232322d323232322d323232323232323232323232122433",
        "333333333333332d333333332d333333332d333333332d3333333333333333333333331a2408011220159a160a",
        "a19d5e0543cbc74f4c1e9ba85f3101a30dba2759573f118f4fcd899e20d09d25",
    ));
    let i = command();
    let Ok(mut job) = step(None, &i, [7; 32], 0) else {
        panic!("missing original")
    };
    job.progress.discovered.push(import::Head {
        version: Some("v1".into()),
        etag: "etag".into(),
        size: 9,
    });
    job.progress.sealed = Some(InstantValue {
        epoch_second: 10,
        nano: 0,
    });
    let mut body = SourceIntent::StageImport(Box::new(import::Request::Mutation(i.clone())))
        .encode_body()
        .unwrap();
    let at = body.len() - i.original.bytes().len() - 10;
    body[at..at + 8].copy_from_slice(&((1u64 << 63) | 12).to_be_bytes());
    body.extend(11u64.to_be_bytes());
    body.push(6);
    body.extend((data.len() as u16).to_be_bytes());
    body.extend(data.clone());
    body.extend([7; 32]);
    let decoded = SourceIntent::decode_body(64, &body).unwrap();
    assert_eq!(decoded.encode_body().unwrap(), body);
    let SourceIntent::StageImport(intent) = decoded else {
        panic!("lost original")
    };
    let import::Request::Mutation(intent) = *intent else {
        panic!("lost change")
    };
    let task = preparation(&intent).unwrap();
    assert_eq!(task.require_manifest(&job), Ok(9));
    require_exact_resume((*job).clone(), task);
    assert_eq!(task.bytes(), data);
    let cell = SourceCell::StagePreparation(Box::new(task.clone()));
    assert_eq!(
        SourceCell::decode(&cell.encode(13).unwrap()).unwrap(),
        (13, cell)
    );
    let Ok(issued) = step(Some((12, job.clone())), &intent, [7; 32], 0) else {
        panic!("issue refused")
    };
    assert!(step(Some((12, issued.clone())), &intent, [7; 32], 0).is_err());
    let row = SourceCell::StageImport(issued);
    let (_, SourceCell::StageImport(recovered)) =
        SourceCell::decode(&row.encode(13).unwrap()).unwrap()
    else {
        panic!("open lost")
    };
    let mut redeem = intent.clone();
    redeem.expected = 13;
    let change = |nonce| {
        Some(import::Change {
            fence: 11,
            action: import::Action::Redeem(Box::new(task.clone()), nonce),
        })
    };
    redeem.change = change([8; 32]);
    assert!(step(Some((13, recovered.clone())), &redeem, [7; 32], 0).is_err());
    redeem.change = change([7; 32]);
    let Ok(redeemed) = step(Some((13, recovered)), &redeem, [7; 32], 0) else {
        panic!("redemption refused")
    };
    assert!(redeemed.progress.open.as_ref().unwrap().redeemed);
    redeem.expected = 14;
    assert!(step(Some((14, redeemed.clone())), &redeem, [7; 32], 0).is_err());
    redeem.change = Some(import::Change {
        fence: 11,
        action: import::Action::Finish(Box::new(task.clone()), import::Completion::Drained(vec![])),
    });
    assert!(step(Some((14, redeemed.clone())), &redeem, [7; 32], 0).is_err());

    // Java V2 result generated with the original seal. There is no separate
    // physical "joined" commit to lose between the task row and the job.
    let result=hex(concat!(
        "0ad2010a3173746167652d696d706f72743a30313031303130312d303130312d303130312d303130312d3031303130",
        "3130313031303120013081808080103a3173746167652d736f757263652d31313131313131312d313131312d313131",
        "312d313131312d31313131313131313131313140064a120a05636f6f7264120770726f63657373180b524c0a243232",
        "3232323232322d323232322d323232322d323232322d323232323232323232323232122433333333333333332d3333",
        "33332d333333332d333333332d333333333333333333333333122408011220159a160aa19d5e0543cbc74f4c1e9ba8",
        "5f3101a30dba2759573f118f4fcd899e1a0020012a8d030a027631120f73333a2f2f6275636b65742f6b65791a4061",
        "6261626162616261626162616261626162616261626162616261626162616261626162616261626162616261626162",
        "6162616261626162616261626162616220092a40653964613836643335316366396137363432643863353031393563",
        "3366343636323230393131613135633137373830396264313136316135316538633566323432d50170616e67726f76",
        "612d626c6f623a2f2f76322f6539646138366433353163663961373634326438633530313935633366343636323230",
        "39313161313563313737383039626431313631613531653863356632342f6364636463646364636463646364636463",
        "6463646364636463646364636463646364636463646364636463646364636463646364636463646364636463646364",
        "2f61626162616261626162616261626162616261626162616261626162616261626162616261626162616261626162",
        "6162616261626162616261626162616261623a186170706c69636174696f6e2f6f637465742d73747265616d",

    ));
    let finish = |raw: Vec<u8>| {
        let mut commit = redeem.clone();
        commit.change = Some(import::Change {
            fence: 11,
            action: import::Action::Finish(Box::new(task.clone()), import::Completion::Joined(raw)),
        });
        commit
    };
    let mut changed = result.clone();
    let index = changed.windows(2).position(|w| w == b"v1").unwrap();
    changed[index + 1] = b'2';
    assert!(step(Some((14, redeemed.clone())), &finish(changed), [7; 32], 0).is_err());
    let commit = finish(result.clone());
    assert!(step(Some((14, redeemed.clone())), &commit, [7; 32], 0).is_err());
    let receipt = import::CopyEvidence {
        content: [0xab; 32],
        capability: None,
    };
    let proof = import::CopyEvidence {
        content: [0xab; 32],
        capability: Some([0xcd; 32]),
    };
    let mut page = import::CopyPage::empty(task.import_id, 0);
    assert!(page.record(&task, &proof).is_err());
    let record = |nonce, copy| {
        let mut i = redeem.clone();
        i.change = Some(import::Change {
            fence: 11,
            action: import::Action::Record(Box::new(task.clone()), nonce, copy),
        });
        i
    };
    assert!(step(
        Some((14, redeemed.clone())),
        &record([8; 32], receipt.clone()),
        [7; 32],
        0
    )
    .is_err());
    let prepared = step(
        Some((14, redeemed)),
        &record([7; 32], receipt.clone()),
        [7; 32],
        0,
    )
    .unwrap_or_else(|_| panic!("prepare refused"));
    page.record(&task, &receipt).unwrap();
    page.require_job(&prepared).unwrap();
    let done = import::Completion::Joined(result.clone());
    assert!(page.require_join(&task, &done).is_err());
    let mut altered = proof.clone();
    altered.content = [8; 32];
    assert!(page.record(&task, &altered).is_err());
    page.record(&task, &proof).unwrap();
    altered = proof.clone();
    altered.capability = Some([4; 32]);
    assert!(page.record(&task, &altered).is_err());
    let verified = step(Some((14, prepared)), &record([7; 32], proof), [7; 32], 0)
        .unwrap_or_else(|_| panic!("verify refused"));
    page.require_job(&verified).unwrap();
    page.require_join(&task, &done).unwrap();
    let mut other = task.clone();
    other.task.push('x');
    assert!(page.require_join(&other, &done).is_err());
    let Ok(closed) = step(Some((14, verified)), &commit, [7; 32], 0) else {
        panic!("valid join refused")
    };
    assert!(closed.progress.open.is_none());
    assert_eq!(closed.progress.joined, [1]);
    page.require_job(&closed).unwrap();
    let copies = SourceCell::StageCopyPage(Box::new(page));
    assert_eq!(
        SourceCell::decode(&copies.encode(15).unwrap()).unwrap(),
        (15, copies)
    );
    let binding = import::Binding {
        child: "11111111-1111-1111-1111-111111111111".to_owned(),
        rows: [5; 32],
        sql: [6; 32],
        base: 2,
    };
    let mut delivery = closed.clone();
    let now = InstantValue {
        epoch_second: 21,
        nano: 0,
    };
    let bind = import::Action::Bind(binding);
    assert!(work::advance(&mut delivery, &import::Action::Start, now).is_err());
    assert!(work::advance(&mut delivery, &bind, now).is_ok());
    assert!(work::advance(&mut delivery, &bind, now).is_err());
    assert!(work::advance(&mut delivery, &import::Action::Start, now).is_ok());
    assert!(work::advance(&mut delivery, &import::Action::Start, now).is_err());
    let owner = commit.owner().unwrap();
    let edge = import::ChildOwner::selected(&delivery, owner.clone()).unwrap();
    let mut wrong = owner.clone();
    wrong.execution_id = import::execution(&[3; 16]);
    assert!(import::ChildOwner::selected(&delivery, wrong).is_err());
    let mut changed_rows = delivery.clone();
    changed_rows
        .progress
        .lifecycle
        .binding
        .as_mut()
        .unwrap()
        .rows = [2; 32];
    let changed = import::ChildOwner::selected(&changed_rows, owner).unwrap();
    assert_ne!(edge.request, changed.request);
    assert_eq!(edge.key(1), changed.key(1));
    let cell = SourceCell::StageChild(Box::new(edge));
    assert_eq!(
        SourceCell::decode(&cell.encode(19).unwrap()).unwrap(),
        (19, cell)
    );
    let root = import::Accepted {
        fingerprint: [3; 32],
        snapshot: [8; 32],
    };
    assert!(work::advance(&mut delivery, &import::Action::Publish(root), now).is_ok());
    assert!(delivery.pending(20).is_none());
    let published = SourceCell::StageImport(delivery);
    assert_eq!(
        SourceCell::decode(&published.encode(20).unwrap()).unwrap(),
        (20, published)
    );
    let row = SourceCell::StageImport(closed);
    let (_, SourceCell::StageImport(recovered)) =
        SourceCell::decode(&row.encode(15).unwrap()).unwrap()
    else {
        panic!("lost confirmation")
    };
    assert!(recovered.progress.joined(0));
    let mut retry = intent.clone();
    retry.expected = 15;
    assert!(step(Some((15, recovered.clone())), &retry, [7; 32], 0).is_err());
    assert!(step(Some((15, recovered.clone())), &commit, [7; 32], 0).is_err());
    let mut complete = task.clone();
    complete.completed = Some(import::Completion::Joined(result));
    assert!(complete.require_manifest(&job).is_err());
    assert_eq!(complete.require_manifest(&recovered), Ok(9));
    let row = SourceCell::StagePreparation(Box::new(complete));
    assert_eq!(
        SourceCell::decode(&row.encode(15).unwrap()).unwrap(),
        (15, row)
    );

    let mut worker = registry::WorkerRegistration {
        host: "worker-host".into(),
        identity: task.identity.clone(),
        http_port: 8080,
        copy_tls_port: 8443,
        data_locality: vec![],
        rack_id: None,
        transport_port: 8081,
        protocol_version: 2,
        result_port: 8082,
        shuffle: None,
        cdc_ingest_supported: false,
        stage: Some(registry::StagePreparation {
            mode: registry::StageMode::GovernedContent,
            backend_scope: [5; 32],
            max_source_bytes: 9,
            allowed_mime_types: vec!["application/octet-stream".into()],
        }),
        capability_inventory: hex(concat!(
            "0a4408021a20f2c3a8c15e062f0d6cb82aaf8d9a5753040f11fe358a0773b4d90546ddf0ed",
            "1d221e61692d6e61746976652d66756e6374696f6e2d7265736f757263652d7233"
        )),
    };
    assert!(task.eligible(&job.original, &worker, 9));
    worker.copy_tls_port += 1;
    assert!(!task.eligible(&job.original, &worker, 9));
    worker.copy_tls_port -= 1;
    worker.identity.incarnation_id = "44444444-4444-4444-4444-444444444444".into();
    assert!(!task.eligible(&job.original, &worker, 9));
    job.progress.discovered[0].etag = "different".into();
    assert!(task.require_manifest(&job).is_err());
    job.cancelled = true;
    assert!(step(Some((12, job)), &intent, [7; 32], 0).is_err());
    body.pop();
    assert!(SourceIntent::decode_body(64, &body).is_err());
}

#[test]
fn intake_deadline_and_prefix_survive_replay_without_dispatch() {
    let mut i = command();
    let digest = i.original.selection_digest();
    assert_eq!(
        meta_common::hex::encode_lower(&digest),
        "4c5a4535796bdfa7a881c5d8db484871b66f50e89a7ee5ee89306f4b98b7f493"
    );
    i.change = Some(import::Change {
        fence: 0,
        action: import::Action::Intake(1, digest),
    });
    let req = SourceIntent::StageImport(Box::new(import::Request::Mutation(i.clone())));
    assert_eq!(
        SourceIntent::decode_body(64, &req.encode_body().unwrap()).unwrap(),
        req
    );
    let Ok(row) = step(None, &i, [7; 32], 0) else {
        panic!("draft refused")
    };
    assert!(row.pending(12).is_none());
    let deadline = row.expiration().unwrap();
    assert_eq!(deadline.expires.epoch_second, 86410);
    let expiry = SourceCell::StageExpiration(deadline.clone());
    let cell = SourceCell::StageImport(row.clone());
    for value in [expiry, cell] {
        assert_eq!(
            SourceCell::decode(&value.encode(12).unwrap()).unwrap(),
            (12, value)
        );
    }
    i.expected = 12;
    assert!(step(Some((12, row.clone())), &i, [7; 32], 0).is_err());
    i.change = None;
    assert!(step(Some((12, row.clone())), &i, [7; 32], 0).is_err());
    i.change = Some(import::Change {
        fence: 0,
        action: import::Action::Activate,
    });
    assert!(transition(Some((12, row.clone())), &i, [7; 32], 0, deadline.expires).is_err());
    // Later appends on the same stable target cannot rebase the original intake.
    let advanced = step(Some((12, row.clone())), &i, [7; 32], 2).ok().unwrap();
    assert_eq!(advanced.original.base_version, 0);
    assert!(step(Some((12, row.clone())), &i, [9; 32], 2).is_err());
    let Ok(sealed) = step(Some((12, row)), &i, [7; 32], 0) else {
        panic!("activation refused")
    };
    assert!(sealed.expiration().is_none());
    assert!(sealed.pending(13).is_some());
    let request = SourceIntent::StageImport(Box::new(import::Request::Expire {
        certificate: i.certificate,
        enrollment: i.enrollment,
        coordinator: i.coordinator,
        incarnation: i.incarnation,
        id: i.original.import_id,
    }));
    assert_eq!(
        SourceIntent::decode_body(64, &request.encode_body().unwrap()).unwrap(),
        request
    );
}

#[test]
fn expiration_cannot_commit_with_a_concurrent_seal_or_reuse_the_closed_identity() {
    use crate::source::tests::source_test_db;
    use import::{Action, Change as Step};
    use meta_storage::CommitOutcome;
    let (path, db, limits) = source_test_db("stage-expiry");
    let mut request = command();
    request.change = Some(Step {
        fence: 0,
        action: Action::Intake(1, request.original.selection_digest()),
    });
    let draft = step(None, &request, [7; 32], 0).ok().unwrap();
    let expiry = draft.expiration().unwrap();
    let id = expiry.id;
    let mut previous = expiry.expires;
    previous.epoch_second -= 1;
    let row = work::Row(12, draft.clone());
    let stage = |select: Selected<'_, '_>, changes: Vec<Change>| {
        let mut batch = AtomicBatch::new(limits);
        select.compare(&mut batch).unwrap();
        for change in changes {
            match change {
                Change::Put(k, v) => batch.put(Family::State, &k, &v).unwrap(),
                Change::Delete(k) => batch.delete(Family::State, &k).unwrap(),
            }
        }
        batch
    };
    let before = db.read_view().unwrap();
    let mut selected = cut(&before, 11);
    let create = selected.plan_row(None, Some(&row), 12).unwrap().unwrap();
    assert_eq!(
        db.commit(stage(selected, create)).unwrap(),
        CommitOutcome::Applied
    );
    let view = db.read_view().unwrap();
    assert!(intake::expired_changes(&mut cut(&view, 12), &id, previous, 13).is_err());
    let due = |now| {
        let Some(FileRegistryObservation::StageWork(page)) =
            intake::due(&mut cut(&view, 12), 1, now).unwrap()
        else {
            panic!("missing expiration view")
        };
        page.ids
    };
    assert!(due(previous).is_empty());
    assert_eq!(due(expiry.expires), vec![id]);
    let expire = || {
        let mut selected = cut(&view, 12);
        let changes = intake::expired_changes(&mut selected, &id, expiry.expires, 13)
            .ok()
            .unwrap();
        stage(selected, changes)
    };
    request.expected = 12;
    request.change = Some(Step {
        fence: 0,
        action: Action::Activate,
    });
    let sealed = step(Some((12, draft)), &request, [7; 32], 0).ok().unwrap();
    let mut selected = cut(&view, 12);
    let activation = selected
        .plan_row(Some(&row), Some(&work::Row(13, sealed)), 13)
        .unwrap()
        .unwrap();
    let commit = stage(selected, activation);
    let competing = expire();
    assert_eq!(db.commit(expire()).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(competing).unwrap(), CommitOutcome::CompareFailed);
    assert_eq!(db.commit(commit).unwrap(), CommitOutcome::CompareFailed);
    let after = db.read_view().unwrap();
    let mut selected = cut(&after, 13);
    assert!(current(&mut selected, &id).unwrap().is_none());
    assert!(selected.source(expiry.key(2).unwrap()).unwrap().is_none());
    assert!(intake::expired_changes(&mut selected, &id, expiry.expires, 14).is_err());
    let key = import::key(2, &id).unwrap();
    assert!(matches!(selected.source(key).unwrap(),
        Some(SourceCell::StageExpiration(value)) if value.closed && value.id == id));
    drop(selected);
    drop(after);
    drop(view);
    drop(before);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn displaced_stage_retirement_and_foreign_media_claim_one_version() {
    use crate::source::tests::source_test_db;
    use import::exact::{Cell, Slot, Target, Winner};
    use meta_protocol::source::training;
    use meta_storage::CommitOutcome;
    let (path, db, limits) = source_test_db("stage-retirement");
    let Ok(mut job) = step(None, &command(), [7; 32], 0) else {
        panic!("missing Stage job")
    };
    job.original.exact = true;
    job.progress.sealed = Some(InstantValue {
        epoch_second: 10,
        nano: 0,
    });
    job.progress.discovered.push(import::Head {
        version: Some("src".into()),
        etag: "etag".into(),
        size: 9,
    });
    job.progress.copied = vec![1];
    job.progress.mark_joined(0).unwrap();
    job.progress.lifecycle.stopped = true;
    let root = "publications/e9da86d351cf9a7642d8c50195c3f466220911a15c177809bd1161a51e8c5f24";
    let loser = Slot {
        job: job.original.import_id,
        ordinal: 0,
        task: "stage-source-11111111-1111-1111-1111-111111111111".into(),
        nonce: [4; 32],
        predecessors: vec![],
        target: Target {
            id: [0x33; 16],
            provider: 1,
            content: [8; 32],
            key: format!("{root}/33333333-3333-3333-3333-333333333333"),
        },
        upload: None,
        count: 0,
        pending: false,
        frozen: false,
        version: Some("v2".into()),
        selected: true,
        late: None,
    };
    let candidate = loser.target.id;
    let mut winner = Winner::from_slot(&job, &loser).unwrap();
    let digest = winner.physical(job.original.backend).unwrap();
    assert_eq!(
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>(),
        "4a56b75e84ad79bd40af2be97464e7105fcc317f4a497f8010ed87599eea6baf"
    );
    winner.target.id = [0x22; 16];
    winner.target.key = format!("{root}/22222222-2222-2222-2222-222222222222");
    let mut batch = AtomicBatch::new(limits);
    for cell in [
        Cell::Owner(candidate, loser.job, 0),
        Cell::Slot(loser),
        Cell::Winner(winner),
    ] {
        let k = cell.key(2).unwrap();
        let raw = SourceCell::StageExact(Box::new(cell)).encode(11).unwrap();
        batch.put(Family::State, &k, &raw).unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let id = training::Key {
        tenant: "tenant".into(),
        catalog: "c".into(),
        schema: "s".into(),
        dataset: "media".into(),
        version: 1,
    };
    let pin = training::Cell::Pin(id.clone(), digest);
    let pin_key = pin.key(2).unwrap();
    let marker = training::Cell::Reservation(id, digest).key(2).unwrap();
    let retire = |at| {
        let view = db.read_view().unwrap();
        let mut s = cut(&view, at);
        let mut batch = AtomicBatch::new(limits);
        let result = exact::retire(&mut s, &job, candidate, digest, at + 1);
        s.compare(&mut batch).unwrap();
        if let Ok(Some(Change::Put(key, value))) = result {
            assert_eq!(key, marker);
            batch.put(Family::State, &key, &value).unwrap();
            Some(batch)
        } else {
            None
        }
    };
    // Drop the uncommitted retirement, then let the Dataset pin win.
    drop(retire(11).unwrap());
    let mut pin_batch = AtomicBatch::new(limits);
    pin_batch.compare(Family::State, &marker, None).unwrap();
    let raw = SourceCell::TrainingDataset(Box::new(pin))
        .encode(12)
        .unwrap();
    pin_batch.put(Family::State, &pin_key, &raw).unwrap();
    assert_eq!(db.commit(pin_batch).unwrap(), CommitOutcome::Applied);
    assert!(retire(12).is_none());
    let mut release = AtomicBatch::new(limits);
    release.delete(Family::State, &pin_key).unwrap();
    assert_eq!(db.commit(release).unwrap(), CommitOutcome::Applied);
    // Conversely, a durable handoff rejects a pin prepared against the same old cut.
    let mut stale = AtomicBatch::new(limits);
    stale.compare(Family::State, &marker, None).unwrap();
    stale.put(Family::State, &pin_key, &raw).unwrap();
    assert_eq!(
        db.commit(retire(13).unwrap()).unwrap(),
        CommitOutcome::Applied
    );
    assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
    let view = db.read_view().unwrap();
    let mut s = cut(&view, 14);
    assert!(matches!(
        exact::retire(&mut s, &job, candidate, digest, 15),
        Ok(None)
    ));
    assert!(exact::retire(&mut s, &job, candidate, [8; 32], 15).is_err());
    assert!(exact::retire(&mut s, &job, [0x22; 16], digest, 15).is_err());
    drop(s);
    drop(view);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn retained_file_requires_a_published_exact_member_of_the_original_version() {
    use import::{
        exact::{Frozen, Target, Winner},
        retained::Selection,
        Accepted, Binding, Head,
    };
    use meta_common::hex::encode_lower;
    use meta_protocol::source::publication::{DdlExecutionOwner, SourceIdentity};
    use sha2::{Digest, Sha256};
    let initial = command_for(true).original;
    let source = SourceIdentity {
        table: initial.table,
        table_id: initial.physical_table_id,
        dataset_uri: "s3://bucket/t".into(),
        generation: 1,
        deployment_incarnation: initial.catalog_incarnation,
        deployment_revision: initial.catalog_revision,
        exact_storage_scope_sha256: [6; 32],
    };
    let table = source.table_uuid().unwrap();
    let command = command_for_table(true, table);
    let Ok(mut job) = step(None, &command, source.stable_scope(&[7; 32]).unwrap(), 0) else {
        panic!("initial")
    };
    let mut q = Selection {
        source,
        owner: DdlExecutionOwner {
            execution_id: "foreground".into(),
            owner_id: "coord".into(),
            owner_incarnation: "inc".into(),
            fence: 7,
            coordinator_certificate_sha256: [6; 32],
            coordinator_enrollment_revision: 3,
        },
        version: 1,
        fingerprint: [8; 32],
        manifest: [9; 32],
        schema: [7; 32],
        manifest_bytes: 10,
        field: "blob".into(),
        publication: [0x11; 16],
        expected: None,
    };
    let tenant = encode_lower(&Sha256::digest(b"tenant"));
    let id = "11111111-1111-1111-1111-111111111111";
    let winner = Winner {
        target: Target {
            id: q.publication,
            content: [10; 32],
            provider: 1,
            key: format!("publications/{tenant}/{id}"),
        },
        version: "joined-original".into(),
        scope: [11; 32],
    };
    let locator = format!(
        "pangrova-blob://exact/{tenant}/{id}/22222222-2222-2222-2222-222222222222/{}/{}",
        "bb".repeat(32),
        "0a".repeat(32)
    );
    let frozen = Frozen {
        job: job.original.import_id,
        binding: Binding {
            child: "33333333-3333-3333-3333-333333333333".into(),
            base: 0,
            rows: [1; 32],
            sql: [2; 32],
        },
        generation: [0x22; 16],
        locators: vec![locator],
    };
    // Exercise the bounded member projection in isolation. SQL, ACL and task proofs are verified by its caller.
    job.progress.discovered.push(Head {
        version: Some("v1".into()),
        etag: "etag".into(),
        size: 9,
    });
    job.progress.sealed = Some(InstantValue {
        epoch_second: 10,
        nano: 0,
    });
    job.progress.mark_joined(0).unwrap();
    job.progress.lifecycle.binding = Some(frozen.binding.clone());
    job.progress.lifecycle.started = true;
    assert!(q.resolve(&job, &frozen, 0, winner.clone()).is_none());
    job.progress.lifecycle.published = Some(Accepted {
        fingerprint: q.fingerprint,
        snapshot: q.manifest,
    });
    let held = q.resolve(&job, &frozen, 0, winner.clone()).unwrap();
    assert_eq!(held.bytes, 9);
    assert_eq!(held.winner.version, "joined-original");
    q.expected = Some(held.digest().unwrap());
    require_original_file_witness(&q, &held);
    assert_eq!(q.resolve(&job, &frozen, 0, winner.clone()), Some(held));
    let mut stale = q.clone();
    stale.source.generation += 1;
    assert!(stale.member(&job, &frozen).is_none());
    stale = q.clone();
    stale.publication = [42; 16];
    assert!(stale.member(&job, &frozen).is_none());
    stale = q.clone();
    stale.version += 1;
    assert!(stale.member(&job, &frozen).is_none());
    stale = q.clone();
    stale.field = "other".into();
    assert!(stale.member(&job, &frozen).is_none());
    q.expected = Some([99; 32]);
    assert!(q.resolve(&job, &frozen, 0, winner).is_none());
}

fn require_original_file_witness(q: &import::retained::Selection, held: &import::retained::Root) {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum, ExactObjectRevisionRef,
        OriginalArrowRetainedFileInput,
    };
    use meta_protocol::source::task::retained::{file_hash, matches_file};
    let checksum = |digest: [u8; 32]| Some(Checksum { algorithm: 1, digest: digest.to_vec() });
    let membership = meta_common::hex::encode_lower(&q.fingerprint);
    let src = &q.source;
    let file = OriginalArrowRetainedFileInput {
        source_snapshot: Some(AcceptedSourceSnapshotRef {
            catalog: Some(CatalogExecutionBinding {
                catalog_name: src.table.catalog.clone(), connector_provider: "lance".into(),
                catalog_incarnation_id: src.deployment_incarnation.clone(),
                catalog_revision: src.deployment_revision,
                configuration_fingerprint: checksum([17; 32]), ..Default::default()
            }),
            table_id: src.table_id.clone(), table_generation: src.generation, dataset_uri: src.dataset_uri.clone(),
            tenant_id: src.table.tenant.clone(), version: q.version, accepted_origin_catalog_revision: src.deployment_revision,
            manifest_relative_path: format!("_pangrova/prepared/{membership}.manifest"),
            manifest_sha256: checksum(q.manifest), physical_schema_sha256: checksum(q.schema),
            size_bytes: q.manifest_bytes, naming_scheme: "V2".into(), membership_id: membership,
            exact_revision_scope_sha256: src.exact_storage_scope_sha256.to_vec(), closure_profile: 0,
        }),
        source_schema: src.table.schema.clone(), source_table: src.table.table.clone(), source_column: q.field.clone(),
        destination_column: "copied".into(), exact_locator: held.locator.clone(), mime_type: held.mime.clone(),
        content_sha256: checksum(held.winner.target.content), execution_id: q.owner.execution_id.clone(),
        file_publication_id: meta_protocol::source::compaction::uuid(&q.publication),
        source_hold_id: format!("stage-file-read:{}", q.owner.execution_id),
        revision: Some(ExactObjectRevisionRef {
            provider: 1, scope_sha256: held.backend.to_vec(), object_key: held.winner.target.key.clone(),
            version_id: held.winner.version.clone(), size_bytes: Some(held.bytes),
        }),
    };
    let admitted = |v| matches_file(v, &file_hash(v), q, held, &[17; 32]);
    assert!(admitted(&file));
    let mut stale = file.clone();
    stale.revision.as_mut().unwrap().version_id.push('x');
    assert!(!admitted(&stale));
    let mut substituted = file.clone();
    substituted.source_snapshot.as_mut().unwrap().membership_id = "aa".repeat(32);
    assert!(!admitted(&substituted));
    assert!(!admitted(&OriginalArrowRetainedFileInput { source_column: "other".into(), ..file.clone() }));
    assert!(!matches_file(&file, &file_hash(&file), q, held, &[18;32]));
    assert!(!matches_file(&file, &[1;32], q, held, &[17;32]));
}
