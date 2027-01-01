// SPDX-License-Identifier: Apache-2.0
use super::*;

fn input() -> Submission {
    Submission {
        tenant: "tenant".into(),
        principal: "alice".into(),
        job: "job".into(),
        artifact: "artifact".into(),
        generation: "v1".into(),
        artifact_type: "TABULAR_EXPORT".into(),
        execution_kind: "EXPORT".into(),
        idempotency: "dedup".into(),
        dependency: [1; 32],
        created: 100,
        memory: 8192,
        permissions: [("source", "SELECT"), ("target", "ALTER")]
            .into_iter()
            .map(|(table, privilege)| Access {
                catalog: "catalog".into(),
                schema: "schema".into(),
                table: table.into(),
                privilege: privilege.into(),
            })
            .collect(),
        document: b"job".to_vec(),
        dispatch: b"dispatch".to_vec(),
        pages: vec![Page {
            id: "page".into(),
            stage: 1,
            partition: 2,
            ordinal: 3,
            attempts: 5,
            document: b"page".to_vec(),
        }],
    }
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
#[test]
fn canonical_submission_and_execution_match_java() {
    let v = input();
    let mut bytes = v.canonical().unwrap();
    assert_eq!(
        hex(&sha256(&bytes)),
        "90b691055d55b94fe5b3fb4b25ada6681824dd08848403433009aac8865aec4a"
    );
    assert_eq!(
        hex(&execution_digest(&v.tenant, &v.job)),
        "c1162e643ce574de27cd252009365d6aafbd11d1aa4c96822075ed3d00e9d48c"
    );
    assert_eq!(Submission::decode(&bytes).unwrap(), v);
    bytes.push(1);
    assert!(Submission::decode(&bytes).is_err());
}
#[test]
fn chunked_primary_and_every_owned_index_have_unique_keys() {
    let mut v = input();
    v.dispatch = vec![17; 2 * CHUNK];
    let rows = v.records().unwrap();
    assert_eq!(rows.len(), 7);
    assert_eq!(
        rows.iter()
            .map(|r| r.key(1).unwrap())
            .collect::<BTreeSet<_>>()
            .len(),
        rows.len()
    );
    for row in rows {
        let mut p = Vec::new();
        row.append(&mut p).unwrap();
        assert_eq!(Cell::read(&mut Cursor::new(&p)).unwrap(), row);
    }
}
#[test]
fn conflicts_rejected_before_planning() {
    let mut v = input();
    let mut duplicate = v.pages[0].clone();
    duplicate.id = "another".into();
    v.pages.push(duplicate);
    assert!(v.records().is_err());
    v.pages.clear();
    assert!(v.records().is_err());
    v.execution_kind = "BUILD".into();
    v.artifact_type = "VECTOR_INDEX".into();
    assert!(matches!(
        v.records().unwrap().last().unwrap().record,
        Record::Queue { ready: true, .. }
    ));
    v.permissions[0].table = "*".into();
    assert!(v.records().is_err());
}

#[test]
fn only_the_exact_execution_identity_selects_a_submission() {
    let bytes = execution_digest("tenant", "job");
    let id = format!("artifact:{}", hex(&bytes));
    assert_eq!(execution_selector(&id), Some(bytes));
    assert_eq!(execution_selector(&id.to_uppercase()), None);
    assert_eq!(
        execution_selector(&format!("artifact:{}", "0".repeat(64))),
        None
    );
    assert_eq!(execution_selector(&id[..id.len() - 1]), None);
    assert_ne!(execution_digest("tenan", "tjob"), bytes);
}

#[test]
fn page_receipts_bind_identity_operation_and_unmodified_original() {
    use crate::command::InstantValue;
    let original = input();
    let binding = original.records().unwrap()[0].binding.clone();
    let execution = execution_digest(&binding.tenant, &binding.job);
    let mut request = lease::Request {
        tenant: binding.tenant.clone(),
        job: binding.job.clone(),
        original: binding.digest,
        nonce: [1; 16],
        lease: lease::Lease {
            grant: [7; 32],
            owner: DdlExecutionOwner {
                execution_id: format!("artifact:{}", hex(&execution)),
                owner_id: "coord".into(),
                owner_incarnation: "process-1".into(),
                fence: 1,
                coordinator_certificate_sha256: [5; 32],
                coordinator_enrollment_revision: 2,
            },
            epoch: 4,
            id: original.pages[0].id.clone(),
            position: 0,
            fence: 0,
            until: InstantValue {
                epoch_second: 1000,
                nano: 2,
            },
        },
    };
    let issue = Intent::Page(Box::new(request.clone()));
    let mut bytes = Vec::new();
    issue.append(&mut bytes).unwrap();
    assert_eq!(Intent::read(&mut Cursor::new(&bytes)).unwrap(), issue);
    request.nonce = [2; 16];
    assert_ne!(
        Intent::Page(Box::new(request.clone())).digest().unwrap(),
        issue.digest().unwrap()
    );
    request.tenant = "another".into();
    assert!(Intent::Page(Box::new(request.clone())).digest().is_err());
    request.tenant = binding.tenant.clone();
    let mut issued = request.lease;
    let mut cell = Cell {
        binding: binding.clone(),
        record: Record::Leased(Box::new(issued.clone())),
    };
    assert!(cell.append(&mut vec![]).is_err());
    issued.fence = 4;
    worker_issue(&issued, &original.pages[0]);
    cell.record = Record::Leased(Box::new(issued));
    let mut value = vec![];
    cell.append(&mut value).unwrap();
    assert_eq!(Cell::read(&mut Cursor::new(&value)).unwrap(), cell);
    assert_ne!(
        cell.key(1).unwrap(),
        lease::progress_key(1, &binding.tenant, &binding.job).unwrap()
    );
}

#[test]
fn page_scheduler_respects_the_first_stage_and_its_ordinal_order() {
    let mut input = input();
    let mut next = input.pages[0].clone();
    next.id = "reduce".into();
    next.stage += 1;
    next.ordinal = 0;
    input.pages.insert(0, next);
    let mut first = input.pages[1].clone();
    first.id = "source".into();
    first.partition = 0;
    first.ordinal = 1;
    input.pages.push(first);
    assert_eq!(
        input
            .initial_pages()
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        vec!["source", "page"]
    );
}

#[test]
fn multipart_fences_each_external_step_and_receipt() {
    use multipart::{Phase, State, PART_BYTES};
    let mut draft = State {
        ordinal: 2,
        size: PART_BYTES + 17,
        hash: [9; 32],
        target: "oss://bucket/output".into(),
        phase: Phase::Reserved,
        upload: None,
        parts: 0,
        completion: None,
        verified: false,
    };
    let initiating = State {
        phase: Phase::Initiating,
        ..draft.clone()
    };
    let mut upload = State {
        phase: Phase::Uploading,
        upload: Some("original".into()),
        ..initiating.clone()
    };
    assert!(!draft.accepts(&upload, None));
    assert!(draft.accepts(&initiating, None));
    assert!(initiating.accepts(&upload, None));
    draft.target.push('x');
    assert!(!draft.accepts(&initiating, None));
    assert_eq!(upload.part_size(2), 17);
    for part in 1..=2 {
        let issuing = State {
            phase: Phase::PartIssued,
            ..upload.clone()
        };
        assert!(upload.accepts(&issuing, None));
        upload.parts = part;
        assert!(!issuing.accepts(&upload, None));
        assert!(issuing.accepts(&upload, Some("original-tag")));
        let changed = State {
            upload: Some("other".into()),
            ..upload.clone()
        };
        assert!(!issuing.accepts(&changed, Some("original-tag")));
    }
    let completing = State {
        phase: Phase::Completing,
        ..upload.clone()
    };
    let committed = State {
        phase: Phase::Completed,
        completion: Some(("v1".into(), "etag".into())),
        ..completing.clone()
    };
    let verified = State {
        verified: true,
        ..committed.clone()
    };
    assert!(upload.accepts(&completing, None));
    assert!(!completing.accepts(&verified, None));
    assert!(committed.accepts(&verified, None));
    assert!(!verified.accepts(&committed, None));
}

#[test]
fn sparse_multipart_ledger_and_report_index_roundtrip() {
    use multipart::{Entry, Ledger, PAGE_LEDGER, PART_BYTES};
    let ledger = Ledger(vec![(9, PART_BYTES + 10), (2, PART_BYTES + 20)]);
    assert!(ledger.contains(2, PART_BYTES + 20, ledger.bytes()));
    assert!(!ledger.contains(9, PART_BYTES + 10, ledger.bytes()));
    let binding = input().records().unwrap().remove(0).binding;
    assert_ne!(
        multipart::key(1, &binding, 0, PAGE_LEDGER, 0).unwrap(),
        multipart::key(1, &binding, 0, PAGE_LEDGER - 1, 0).unwrap()
    );
    let mut reported = evidence::Reported {
        created: 100,
        memory: 1,
        total: 2,
        positions: BTreeSet::from([1]),
        last_position: None,
    };
    assert!(!reported.ready());
    let invalid = Cell {binding: binding.clone(), record: Record::Reported(evidence::Reported {
        last_position: Some(0), ..reported.clone()
    })};
    assert!(invalid.append(&mut Vec::new()).is_err());
    assert!(!reported.positions.insert(1));
    assert!(reported.positions.insert(0));
    assert!(reported.ready());
    for record in [
        Record::Reported(reported.clone()), // historical set-only codec
        Record::Reported(evidence::Reported { last_position: Some(0), ..reported.clone() }),
        Record::Multipart(0, Entry::Page(ledger)),
    ] {
        let cell = Cell {
            binding: binding.clone(),
            record,
        };
        let mut buf = Vec::new();
        cell.append(&mut buf).unwrap();
        assert_eq!(Cell::read(&mut Cursor::new(&buf)).unwrap(), cell);
    }
    let mut p = Vec::new();
    assert!(
        Entry::Page(Ledger(vec![(0, PART_BYTES + 10), (0, PART_BYTES + 11)]))
            .append(&mut p)
            .is_err()
    );
}

#[test]
fn only_complete_original_generated_page_reports_seal_a_build() {
    use super::evidence::{verify_reports, Evidence, Issue, Publication};
    use crate::{command::InstantValue, worker::WorkerEndpoint};
    let mut original = input();
    original.execution_kind = "BUILD".into();
    original.artifact_type = "GENERATED_COLUMN_VALUES".into();
    let first = InstantValue {
        epoch_second: 1,
        nano: 0,
    };
    let bytes = vec![4, 7];
    let mut transcript = b"PANGROVA-GENERATION-NATIVE-REPORTS-V1\0".to_vec();
    transcript.extend(sha256(&bytes));
    let published = Publication {
        manifest: [4; 32],
        reports: sha256(&transcript),
        at: first,
    };
    let proof = Evidence {
        position: 0,
        acquired: first,
        issued: first,
        issue: Issue {
            worker: WorkerEndpoint {
                worker_id: "w".into(),
                host: "worker".into(),
                http_port: 8080,
            },
            attempt: vec![1],
            request_sha256: [1; 32],
            seal_sha256: [2; 32],
            deadline_ms: 1000,
        },
        completed: Some((first, bytes)),
    };
    let verify = |job: &Submission, evidence: Option<Evidence>| {
        verify_reports(job, &published, |_| Ok(evidence.clone())).unwrap()
    };
    assert!(verify(&original, Some(proof.clone())));
    assert!(!verify(&original, None));
    let mut changed = proof.clone();
    changed.completed.as_mut().unwrap().1.push(1);
    assert!(!verify(&original, Some(changed)));
    let mut foreign = original.clone();
    foreign.artifact_type = "VECTOR_INDEX".into();
    assert!(!verify(&foreign, Some(proof.clone())));
    let mut next_stage = original.pages[0].clone();
    next_stage.stage += 1;
    next_stage.id = "reduce".into();
    original.pages.push(next_stage);
    assert!(!verify(&original, Some(proof)));
}

#[test]
fn generated_append_slot_is_cross_language_and_cannot_be_borrowed_by_generic_build() {
    use crate::coordinator::{CoordinatorFence, CoordinatorIdentity};
    use crate::storage::Cursor;
    let origin = append::Origin {
        query: "q-42".into(),
        proposal: [7; 32],
        target: "v_embedding".into(),
    };
    assert_eq!(
        origin.slot().unwrap(),
        "generated-append-v17:7ce18bf651e0459c4d2de59a0e8fd2e1f3bdf2f64807adcda81824e1a6be4919"
    );
    let mut other = origin.clone();
    other.query.push('2');
    assert_ne!(other.slot().unwrap(), origin.slot().unwrap());
    other = origin.clone();
    other.target.push('2');
    assert_ne!(other.slot().unwrap(), origin.slot().unwrap());
    let mut submission = input();
    submission.execution_kind = "BUILD".into();
    submission.artifact_type = "GENERATED_COLUMN_VALUES".into();
    submission.idempotency = origin.slot().unwrap();
    let build = append::Build {
        principal: append::Principal {
            certificate: [5; 32],
            enrollment: 2,
            holder: CoordinatorFence {
                identity: CoordinatorIdentity {
                    coordinator_id: "c".into(),
                    incarnation: "i".into(),
                },
                generation: 3,
                token: 5,
            },
            term: 11,
            revision: 42,
        },
        origin,
        definitions: vec![1],
        submission,
    };
    let intent = Intent::GeneratedAppend(Box::new(build.clone()));
    let mut bytes = vec![];
    intent.append(&mut bytes).unwrap();
    assert_eq!(bytes[0], 8);
    assert_eq!(Intent::read(&mut Cursor::new(&bytes)).unwrap(), intent);
    let mut request = planning::Prepare {
        principal: build.principal.clone(),
        origin: build.origin.clone(),
        definitions: build.definitions.clone(),
        tenant: build.submission.tenant.clone(),
        generation: [8; 32],
        phase: 1,
    };
    for phase in [1, 2] {
        request.phase = phase;
        let intent = Intent::PrepareAppend(Box::new(request.clone()));
        let mut canonical = vec![];
        intent.append(&mut canonical).unwrap();
        assert_eq!(canonical[0], 10);
        assert_eq!(Intent::read(&mut Cursor::new(&canonical)).unwrap(), intent);
    }
    request.phase = 3;
    assert!(Intent::PrepareAppend(Box::new(request))
        .append(&mut vec![])
        .is_err());
    let mut bad = build;
    bad.submission.idempotency = "ordinary-ddl".into();
    assert!(Intent::GeneratedAppend(Box::new(bad))
        .append(&mut vec![])
        .is_err());
}

#[test]
fn generated_roster_tracks_each_declared_target_not_the_number_of_models() {
    use crate::managed::iceberg::{GeneratedColumns, PinnedModelRevision};
    use meta_capability::original_v2::pangrova::protocol::v2::{
        ExecutionMode, GeneratedColumnDefinition, GeneratedColumnSet,
    };
    use prost::Message;
    let definition = |name: &str| GeneratedColumnDefinition {
        target_column: name.into(),
        logical_model_name: "embed".into(),
        source_columns: vec!["body".into()],
        execution_mode: ExecutionMode::Async as i32,
        ..Default::default()
    };
    let set = GeneratedColumnSet {
        schema_version: 1,
        definitions: vec![definition("first"), definition("second")],
    };
    let bytes = set.encode_to_vec();
    let mut head = GeneratedColumns {
        metadata: crate::object::ImmutableObjectRef {
            provider: crate::object::ObjectProvider::S3,
            scope_sha256: [3; 32],
            object_key: "table/metadata/v2".into(),
            version_id: "v2".into(),
            size_bytes: 12,
            content_sha256: [4; 32],
        },
        snapshot: Some((5, 2)),
        declaration: sha256(&bytes),
        models: vec![PinnedModelRevision {
            name: "embed".into(),
            incarnation: [1; 16],
            version: 2,
            dimension: 384,
            digest: [8; 32],
        }],
    };
    assert_eq!(
        append::roster(&bytes, &head).unwrap(),
        vec!["first", "second"]
    );
    let mut changed = set;
    changed.definitions[0].target_column = "foreign".into();
    assert!(append::roster(&changed.encode_to_vec(), &head).is_err());
    changed.definitions[0].target_column = "SECOND".into();
    let duplicate = changed.encode_to_vec();
    head.declaration = sha256(&duplicate);
    assert!(append::roster(&duplicate, &head).is_err());
}

#[test]
fn preplanning_tag_binds_the_exact_original_and_is_not_a_runnable_job() {
    let origin = append::Origin {
        query: "original-insert".into(),
        proposal: [7; 32],
        target: "embedding".into(),
    };
    let work = crate::managed::iceberg::GeneratedWork {
        tenant: "tenant".into(),
        table_uuid: [1; 16],
        head_revision: 2,
        owner: DdlExecutionOwner {
            execution_id: origin.query.clone(),
            owner_id: "c".into(),
            owner_incarnation: "i".into(),
            fence: 4,
            coordinator_certificate_sha256: [2; 32],
            coordinator_enrollment_revision: 3,
        },
        proposal_sha256: origin.proposal,
    };
    let mut draft = planning::Planned {
        pin: append::Pin {
            phase: 1,
            origin,
            table: work.table_uuid,
            snapshot: 3,
            metadata: [5; 32],
            owner: [6; 32],
        },
        work,
        job: "real-build".into(),
    };
    let intended = draft.cell().unwrap();
    draft.pin.phase = 2;
    let held = draft.cell().unwrap();
    assert_eq!(intended.binding, held.binding);
    assert_ne!(intended.record, held.record);
    assert_eq!(intended.key(1).unwrap(), held.key(1).unwrap());
    assert_ne!(
        held.key(1).unwrap(),
        row_key(1, "tenant", "real-build", 0).unwrap()
    );
    let mut bytes = vec![];
    held.append(&mut bytes).unwrap();
    assert_eq!(Cell::read(&mut Cursor::new(&bytes)).unwrap(), held);
    draft.pin.origin.proposal = [8; 32];
    assert!(draft.cell().is_err());
}

#[test]
fn foreground_overlay_is_an_original_query_scoped_pair_not_an_artifact_lookup() {
    use crate::{
        command::InstantValue,
        managed::iceberg::GeneratedWork,
        object::{ImmutableObjectRef, ObjectProvider},
        source::{acl::TableIdentity, session::SqlOwner},
    };
    let mut owner = DdlExecutionOwner {
        execution_id: "query-read".into(),
        owner_id: "coordinator".into(),
        owner_incarnation: "first".into(),
        fence: 4,
        coordinator_certificate_sha256: [2; 32],
        coordinator_enrollment_revision: 3,
    };
    let r = reader::Request {
        owner: owner.clone(),
        acceptance: [8; 32],
        subject: SqlOwner {
            tenant: "t".into(),
            principal: "reader".into(),
        },
        authorization_revision: 19,
        table: TableIdentity {
            tenant: "t".into(),
            catalog: "lake".into(),
            schema: "public".into(),
            table: "items".into(),
        },
        incarnation: "inc".into(),
        catalog_revision: 2,
        uuid: [3; 16],
        snapshot: 902,
        declaration: [5; 32],
        target: "embedding".into(),
    };
    let canonical = r.canonical().unwrap();
    assert_eq!(
        hex(&sha256(&canonical)),
        "b1324c23604836baea659fe9355e75965572269dde6034ff24f3ec542ceda10c"
    );
    assert_eq!(reader::Request::decode(&canonical).unwrap(), r);
    let mut selection = vec![2];
    selection.extend(&canonical);
    selection.extend(3u16.to_be_bytes());
    assert_eq!(
        reader::Selection::decode(&selection).unwrap(),
        reader::Selection::Exact {
            request: r.clone(),
            rank: Some(3)
        }
    );
    selection.push(0);
    assert!(reader::Selection::decode(&selection).is_err());
    let mut denied = r.clone();
    denied.table.tenant = "other".into();
    assert!(denied.canonical().is_err());
    owner.execution_id = "original-write".into();
    let b = Binding {
        tenant: "t".into(),
        job: "real-build".into(),
        digest: [1; 32],
        total: 3,
    };
    let h = reader::Hold {
        grant_shape: None,
        request: r,
        work: GeneratedWork {
            tenant: "t".into(),
            table_uuid: [3; 16],
            head_revision: 2,
            owner,
            proposal_sha256: [9; 32],
        },
        source_metadata: [4; 32],
        generation_owner: [6; 32],
        native_manifest: [7; 32],
        reports: [8; 32],
        source_publication_revision: 30,
        native_publication_revision: 29,
        native_published_at: InstantValue {
            epoch_second: 5,
            nano: 20,
        },
        manifest: ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [3; 32],
            object_key: "published/original".into(),
            version_id: "version-1".into(),
            size_bytes: 256,
            content_sha256: [7; 32],
        },
    };
    assert_eq!(
        hex(&sha256(&h.canonical().unwrap())),
        "0b9486635061405b45055cf2d75bd9e4c2bf45c081b37cd0c9d1275d124d2a3b"
    );
    let a = Cell {
        binding: b.clone(),
        record: Record::Reader(false, Box::new(h.clone())),
    };
    let z = Cell {
        binding: b.clone(),
        record: Record::Reader(true, Box::new(h.clone())),
    };
    assert_ne!(a.key(1).unwrap(), z.key(1).unwrap());
    for c in [a, z] {
        let mut p = vec![];
        c.append(&mut p).unwrap();
        assert_eq!(Cell::read(&mut Cursor::new(&p)).unwrap(), c)
    }
    let mut scoped = h.clone();
    scoped.grant_shape = Some([47; 32]);
    // Stored v2 retains the security projection; the observation does not disclose it.
    assert_eq!(scoped.canonical().unwrap(), h.canonical().unwrap());
    for reverse in [false, true] {
        let c = Cell {
            binding: b.clone(),
            record: Record::Reader(reverse, Box::new(scoped.clone())),
        };
        let mut bytes = vec![];
        c.append(&mut bytes).unwrap();
        assert_eq!(Cell::read(&mut Cursor::new(&bytes)).unwrap(), c);
    }
    scoped.grant_shape = Some([0; 32]);
    assert!(scoped.canonical().is_err());
    let mut foreign = h;
    foreign.native_publication_revision = foreign.source_publication_revision;
    assert!(foreign.canonical().is_err());
}

#[test]
fn publication_recovery_never_exposes_arbitrary_native_builds() {
    let mut x = input();
    x.execution_kind = "BUILD".into();
    x.artifact_type = "GENERATED_COLUMN_VALUES".into();
    assert!(!x.recoverable_publication());
    x.idempotency = format!("{}original", append::PREFIX);
    assert!(x.recoverable_publication());
    x.artifact_type = "VECTOR_INDEX".into();
    assert!(!x.recoverable_publication());
}

#[test]
fn failed_unissued_page_is_not_a_legacy_cancel_or_a_native_receipt() {
    use crate::command::InstantValue;
    use control::{Failure,State};
    let input=input();
    let b=input.records().unwrap().remove(0).binding;
    let cancel=State{at:InstantValue{epoch_second:44,nano:4},after:None,returned:0,reason:[9;32],failure:None};
    let legacy=Cell{binding:b.clone(),record:Record::Control(cancel.clone())};
    let failed=Cell{binding:b,record:Record::Control(State{failure:Some(Failure{position:1,fence:9,reported:1}),..cancel})};
    let mut previous=vec![]; legacy.append(&mut previous).unwrap();
    let mut bytes=vec![]; failed.append(&mut bytes).unwrap();
    assert_ne!(previous,bytes);
    assert_eq!(legacy.key(2).unwrap(),failed.key(2).unwrap());
    assert_eq!(Cell::read(&mut Cursor::new(&previous)).unwrap(),legacy);
    assert_eq!(Cell::read(&mut Cursor::new(&bytes)).unwrap(),failed);
    bytes.pop();
    assert!(Cell::read(&mut Cursor::new(&bytes)).is_err());
}

#[test]
fn generated_vector_needs_both_originals_same_source_and_current_model_signature() {
    use crate::source::{acl::TableIdentity, session::SqlOwner};
    use native_reader::generated;
    use serde_json::json;

    fn document(job: &mut Submission, rows: &[(&str, &str, &str)]) {
        let mut frame = Vec::new();
        let mut entries = Vec::new();
        for (kind, id, version) in rows {
            for s in [kind, id, version] {
                frame.extend((s.len() as u32).to_be_bytes());
                frame.extend(s.as_bytes());
            }
            entries.push(json!({"kind":kind,"id":id,"version":version}));
        }
        job.dependency = sha256(&frame);
        job.document = json!({
            "sourceId":"lake.db.t", "sourceSnapshot":"10",
            "dependencySet":{"dependencies":entries,"sha256":hex(&job.dependency)}
        })
        .to_string()
        .into_bytes();
    }
    let mut request = reader::Request {
        owner: DdlExecutionOwner {
            execution_id: "public".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "current".into(),
            fence: 1,
            coordinator_certificate_sha256: [2; 32],
            coordinator_enrollment_revision: 3,
        },
        acceptance: [3; 32],
        subject: SqlOwner { tenant: "tenant".into(), principal: "reader".into() },
        authorization_revision: 42,
        table: TableIdentity {
            tenant: "tenant".into(), catalog: "lake".into(), schema: "db".into(), table: "t".into(),
        },
        incarnation: "inc".into(),
        catalog_revision: 1,
        uuid: [4; 16],
        snapshot: 10,
        declaration: [5; 32],
        target: "vec".into(),
    };
    let mut producer = input();
    producer.execution_kind = "BUILD".into();
    producer.artifact_type = "GENERATED_COLUMN_VALUES".into();
    producer.generation = hex(&[1; 32]);
    let mut build = input();
    build.artifact_type = "VECTOR_INDEX".into();
    build.execution_kind = "BUILD".into();
    let source = "lake.db.t";
    let mut roles: [(&str, &str, &str); 10] = [
        ("GENERATED_VECTOR_ARTIFACT", "artifact", producer.generation.as_str()),
        ("GENERATED_VECTOR_DECLARATION", source, &hex(&[5; 32])),
        ("GENERATED_VECTOR_MANIFEST", "artifact", &hex(&[7; 32])),
        ("GENERATED_VECTOR_MODEL_ARTIFACT", "artifact", &hex(&[8; 32])),
        ("GENERATED_VECTOR_MODEL_SIGNATURE", "artifact", &hex(&[9; 32])),
        ("GENERATED_VECTOR_SCHEMA", source, &hex(&[3; 32])),
        ("GENERATED_VECTOR_TARGET", source, "vec"),
        ("SOURCE_OWNER", source, &hex(&[4; 32])),
        ("SOURCE_SELECTION", source, "source-1"),
        ("SOURCE_SNAPSHOT", source, "10"),
    ];
    let mut values = producer.clone();
    document(&mut values, &roles[7..]);
    document(&mut build, &roles);
    assert!(generated::physical(&values));
    assert!(!generated::physical(&build));
    assert!(generated::matches(&build, &values, &request, &[7; 32], &[[9; 32]]));
    assert!(!generated::matches(&build, &values, &request, &[7; 32], &[[2; 32]]));
    assert!(!generated::matches(&build, &values, &request, &[6; 32], &[[9; 32]]));
    request.target = "other".into();
    assert!(!generated::matches(&build, &values, &request, &[7; 32], &[[9; 32]]));
    request.target = "vec".into();
    roles[8].2 = "same-name-recreated";
    document(&mut build, &roles);
    assert!(!generated::matches(&build, &values, &request, &[7; 32], &[[9; 32]]));
}

#[test]
fn original_lance_pages_bind_the_exact_request_and_never_append_an_empty_tail() {
    use crate::object::{ImmutableObjectRef, ObjectProvider};
    let mut request = dataset::LanceInput {
        page: reader::IndexInput {
            owner: DdlExecutionOwner {
                execution_id: format!("artifact:{}", hex(&execution_digest("tenant", "job"))),
                owner_id: "coordinator".into(), owner_incarnation: "current".into(),
                fence: 1, coordinator_certificate_sha256: [2; 32], coordinator_enrollment_revision: 3,
            },
            tenant: "tenant".into(), job: "job".into(), original: [1; 32], grant: [2; 32],
            position: 2, fence: 10, rank: None,
        },
        source: "lake.db.records".into(), hold: [3; 32],
        selection: dataset::LanceSelection::Originals { after: 0 },
    };
    let manifest = ImmutableObjectRef {
        provider: ObjectProvider::S3, scope_sha256: [4; 32],
        object_key: "db/records/_versions/1.manifest".into(),
        version_id: "initial".into(), size_bytes: 123, content_sha256: [5; 32],
    };
    let mut files: Vec<_> = (0..17).map(|i| ImmutableObjectRef {
        object_key: format!("db/records/data/{i:02}.lance"), ..manifest.clone()
    }).collect();
    for (after, count) in [(0, 16), (16, 1)] {
        request.selection = dataset::LanceSelection::Originals { after };
        let selector = request.canonical().unwrap();
        assert_eq!(dataset::LanceInput::decode(&selector).unwrap(), request);
        let page = request.originals(&manifest, [6; 32], &files).unwrap().unwrap();
        let mut reader = Cursor::new(&page);
        assert_eq!(reader.u8().unwrap(), 0xfd);
        assert_eq!(digest(&mut reader).unwrap(), sha256(&selector));
        assert_eq!(reader.u64().unwrap(), 17);
        assert_eq!(digest(&mut reader).unwrap(), [6; 32]);
        assert_eq!(ImmutableObjectRef::read(&mut reader, 123).unwrap(), manifest);
        assert_eq!(reader.u32().unwrap(), after);
        assert_eq!(reader.u16().unwrap(), count);
        for expected in files.iter().skip(after as usize).take(count as usize) {
            assert_eq!(&ImmutableObjectRef::read(&mut reader, 123).unwrap(), expected);
        }
        reader.finish().unwrap();
    }
    assert!(request.originals(&manifest, [6; 32], &files[..16]).unwrap().is_none());
    request.selection = dataset::LanceSelection::Originals { after: 15 };
    assert!(request.canonical().is_err());
    request.selection = dataset::LanceSelection::Originals { after: 0 };
    assert!(request.originals(&manifest, [6; 32], &[]).unwrap().is_some());
    files[0].scope_sha256 = [7; 32];
    assert!(request.originals(&manifest, [6; 32], &files).unwrap().is_none());
}

#[test]
fn lance_export_selection_requires_the_original_lease_and_bounded_subset() {
    let mut proof = dataset::LanceInput {
        page: reader::IndexInput {
            owner: DdlExecutionOwner {
                execution_id: format!("artifact:{}", hex(&execution_digest("tenant", "job"))),
                owner_id: "coordinator".into(), owner_incarnation: "current".into(),
                fence: 1, coordinator_certificate_sha256: [2; 32], coordinator_enrollment_revision: 3,
            },
            tenant: "tenant".into(), job: "job".into(), original: [1; 32], grant: [2; 32],
            position: 2, fence: 10, rank: None,
        },
        source: "lake.db.records".into(), hold: [3; 32],
        selection: dataset::LanceSelection::Verify {
            manifest: [4; 32], complete: 3, membership: [5; 32], data: vec![[6; 32], [7; 32]],
        },
    };
    let mut wire = proof.canonical().unwrap();
    assert_eq!(dataset::LanceInput::decode(&wire).unwrap(), proof);
    assert!(dataset::Selection::decode(&wire).is_err());
    assert!(dataset::LanceInput::decode(&wire[..wire.len()-1]).is_err());
    wire.push(0);
    assert!(dataset::LanceInput::decode(&wire).is_err());
    if let dataset::LanceSelection::Verify { data, .. } = &mut proof.selection { data[0] = [7; 32]; }
    assert!(proof.canonical().is_err());
    if let dataset::LanceSelection::Verify { data, .. } = &mut proof.selection { data.clear(); }
    assert!(proof.canonical().is_err());
    if let dataset::LanceSelection::Verify { complete, .. } = &mut proof.selection { *complete = 0; }
    assert_eq!(dataset::LanceInput::decode(&proof.canonical().unwrap()).unwrap(), proof);
    proof.page.rank = Some(0);
    assert!(proof.canonical().is_err());
    proof.page.rank = None;
    proof.page.job = "other".into();
    assert!(proof.canonical().is_err());
}

#[test]
fn generated_input_lookup_binds_the_original_index_execution_and_page() {
    let mut request = reader::IndexInput {
        owner: DdlExecutionOwner {
            execution_id: format!("artifact:{}", hex(&execution_digest("tenant", "index"))),
            owner_id: "coordinator".into(),
            owner_incarnation: "current".into(),
            fence: 1,
            coordinator_certificate_sha256: [2; 32],
            coordinator_enrollment_revision: 3,
        },
        tenant: "tenant".into(),
        job: "index".into(),
        original: [1; 32],
        grant: [2; 32],
        position: 2,
        fence: 10,
        rank: None,
    };
    for rank in [None, Some(0), Some(4095)] {
        request.rank = rank;
        let bytes = request.canonical().unwrap();
        assert_eq!(reader::Selection::decode(&bytes).unwrap(), reader::Selection::IndexInput(request.clone()));
        assert!(reader::Selection::decode(&bytes[..bytes.len()-1]).is_err());
        let mut extra = bytes;
        extra.push(0);
        assert!(reader::Selection::decode(&extra).is_err());
    }
    request.rank = Some(4096);
    assert!(request.canonical().is_err());
    request.rank = None;
    request.fence = 0;
    assert!(request.canonical().is_err());
    request.fence = 10;
    request.job = "replacement".into();
    assert!(request.canonical().is_err());
    request.job = "index".into();
    request.tenant = "other".into();
    assert!(request.canonical().is_err());
}

fn worker_issue(lease: &lease::Lease, page: &Page) {
    use meta_capability::original_v2::pangrova::protocol::v2::{
        ExecutionOwnerIdentity, TaskAttemptId, WorkerExecutionIdentity,
    };
    use prost::Message;
    let attempt = TaskAttemptId {
        query_or_job_id: lease.owner.execution_id.clone(),
        task_id: "build".into(),
        stage_id: page.stage as i32,
        partition_id: page.partition as i32,
        plan_epoch: lease.owner.fence as u64,
        fencing_token: lease.fence,
        control_epoch: lease.epoch,
        execution_owner: Some(ExecutionOwnerIdentity {
            owner_id: lease.owner.owner_id.clone(),
            owner_incarnation: lease.owner.owner_incarnation.clone(),
            fencing_token: lease.owner.fence as u64,
        }),
        worker_execution_identity: Some(WorkerExecutionIdentity {
            admission_domain_id: "scope".into(),
            incarnation_id: "worker-process".into(),
        }),
        ..Default::default()
    };
    let issue = evidence::Issue {
        worker: crate::worker::WorkerEndpoint {
            worker_id: "worker".into(),
            host: "worker.test".into(),
            http_port: 8080,
        },
        attempt: attempt.encode_to_vec(),
        request_sha256: [1; 32],
        seal_sha256: [2; 32],
        deadline_ms: 1_000_000,
    };
    issue.verify(lease, page).unwrap();
    let mut p = vec![];
    issue.append(&mut p).unwrap();
    assert_eq!(evidence::Issue::read(&mut Cursor::new(&p)).unwrap(), issue);
    assert!(evidence::Issue::read(&mut Cursor::new(&p[..p.len() - 72])).is_err());
    for invalid in [
        evidence::Issue {
            deadline_ms: 1_000_001,
            ..issue.clone()
        },
        evidence::Issue {
            request_sha256: [0; 32],
            ..issue.clone()
        },
        evidence::Issue {
            seal_sha256: [0; 32],
            ..issue.clone()
        },
    ] {
        assert!(invalid.verify(lease, page).is_err());
    }
    let mut successor = lease.clone();
    successor.fence += 1;
    assert!(issue.verify(&successor, page).is_err());
}
