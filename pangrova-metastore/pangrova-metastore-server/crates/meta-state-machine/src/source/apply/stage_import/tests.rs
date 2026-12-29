// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::publication::SourceCell;

// Same V1 vector as MetaStageImportIntentsTest. It targets a valid empty Lance table.
fn command() -> Intent {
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
    p.extend([4; 16]);
    text(&mut p, "catalog-instance");
    p.extend(8u64.to_be_bytes());
    p.extend(0u64.to_be_bytes());
    text(&mut p, "physical");
    text(&mut p, "blob");
    p.extend([5; 32]);
    p.extend([0, 1, 0, 1]);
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
    let request = SourceIntent::StageImport(Box::new(i.clone()));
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
        let q = SourceIntent::StageImport(Box::new(x.clone()));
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
    let mut body = SourceIntent::StageImport(Box::new(i.clone()))
        .encode_body()
        .unwrap();
    let at = body.len() - i.original.bytes().len() - 10;
    body[at..at + 8].copy_from_slice(&((1u64 << 63) | 12).to_be_bytes());
    body.extend(11u64.to_be_bytes());
    body.push(6);
    body.extend((data.len() as u16).to_be_bytes());
    body.extend(data.clone());
    let decoded = SourceIntent::decode_body(64, &body).unwrap();
    assert_eq!(decoded.encode_body().unwrap(), body);
    let SourceIntent::StageImport(intent) = decoded else {
        panic!("lost original")
    };
    let task = preparation(&intent).unwrap();
    assert_eq!(task.require_manifest(&job), Ok(9));
    assert_eq!(task.bytes(), data);
    let cell = SourceCell::StagePreparation(Box::new(task.clone()));
    assert_eq!(
        SourceCell::decode(&cell.encode(13).unwrap()).unwrap(),
        (13, cell)
    );
    let mut worker=registry::WorkerRegistration{
        host:"worker-host".into(),identity:task.identity.clone(),http_port:8080,copy_tls_port:8443,
        data_locality:vec![],rack_id:None,transport_port:8081,protocol_version:2,result_port:8082,
        shuffle:None,cdc_ingest_supported:false,
        stage:Some(registry::StagePreparation{mode:registry::StageMode::GovernedContent,backend_scope:[5;32],max_source_bytes:9,allowed_mime_types:vec!["application/octet-stream".into()]}),
        capability_inventory:hex("0a4408021a20f2c3a8c15e062f0d6cb82aaf8d9a5753040f11fe358a0773b4d90546ddf0ed1d221e61692d6e61746976652d66756e6374696f6e2d7265736f757263652d7233"),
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
